#!/usr/bin/env python3
"""Per-thread percentage breakdown by component, from folded stacks.

    breakdown.py profile.folded [--top N] [--threads REGEX] [--markdown]

Input is stackcollapse_inline.py output ("thread;root;...;leaf count"),
so the inlined order book code has frames of its own.

Each sample goes to one component: a priority rule matching anywhere in
the stack (waiting for a socket's lock), else the leaf-most frame that
matches one of the specific rules below (in rule order, for a frame that matches several).
Only if no frame in the stack matches a specific rule do the fallback rules
apply (any kernel frame; a libc syscall wrapper; the benchmark harness).
A sample matching nothing is "other", and the most common leaf frames of
"other" are listed, so nothing is dropped silently.

Inlined member functions often appear unqualified in the debug info
(add_limit, match, release), so the book rules match those names too.
"""

import argparse
import collections
import re
import sys

K = r"_\[k\]$"

# Priority rules: a sample whose stack contains a match anywhere goes to
# that component, whatever its leaf. Waiting for a TCP socket's lock (and
# sleeping on it) is the cause of everything under it.
PRIORITY = [
    ("kernel: socket lock wait", r"^__lock_sock" + K),
]

# (component, regex). Specific rules: the leaf-most match wins.
SPECIFIC = [
    ("spin wait (pause)", r"cpu_relax|_mm_pause"),
    ("clock read", r"__vdso_clock_gettime|^clock_gettime|LatencyClock|TscClock|now_ns"),
    ("ring push", r"try_push|push_raw"),
    ("ring pop", r"try_pop"),
    ("ring (other)", r"SpscRing"),
    ("event sink",
     r"RingSink|ShardedSink|LocalCopySink|^on_event_\[i\]$|"
     r"^(begin_command|end_command|end_of_stream|passthrough)_\[i\]$"),
    ("book: order id map", r"OrderIdMap"),
    ("book: matching, levels, pool",
     r"OrderBook|OrderPool|PriceLevel|tachyon::apply|^apply_\[i\]$|"
     r"^(add_limit|add_market|match|release|cancel|reduce|rest|remove|remove_resting|push_back|"
     r"level_emptied|improves_best|crosses_best)_\[i\]$"),
    ("codec", r"write_message|read_message|stamp_header|encode|decode"),
    ("frame assembly", r"FrameAssembler"),
    ("gateway logic",
     r"TcpGateway|handle_frame(_\[i\])?$|backpressure_allows_reading|poll_events|take_writable"),
    ("publisher logic", r"ReportPublisher"),
    ("load client logic", r"LoadClient|send_due|handle_frames"),
    ("command source", r"^(try_)?next_\[i\]$|UnpacedSource|PacedSource|TcpGateway::(try_)?next"),
    ("message handler", r"on_message|LatencyHandler|on_batch_end|on_idle|on_writable"),
    # The stage loops themselves: polling an empty ring, spinning on a
    # full one (only reached when nothing leafward matched). The server's
    # I/O threads run IoLoop::run; its book thread runs
    # ShardedBookStage::run (Phase 7b), DuplexPipeline's BookStage::run
    # before it, Pipeline::run_book before Phase 7; the regex covers all.
    ("stage loop (polling, spinning)", r"run_(gateway|book|publisher)|IoLoop::run|BookStage::run"),
    ("kernel: net rx (loopback delivery)",
     r"^(net_rx_action|__netif_receive_skb\w*|process_backlog|ip_rcv\w*|ip_local_deliver\w*|"
     r"tcp_v4_rcv|tcp_v4_do_rcv|tcp_rcv_established|tcp_data_queue|tcp_ack|sock_def_readable|"
     r"__do_softirq|do_softirq\w*|__local_bh_enable_ip)" + K),
    ("kernel: wakeup, scheduler",
     r"^(try_to_wake_up|__wake_up\w*|ep_poll_callback|schedule\w*|__schedule|"
     r"finish_task_switch\S*|pick_next_task\w*)" + K),
    ("kernel: TCP send",
     r"^(tcp_sendmsg\w*|tcp_write_xmit|__tcp_push_pending_frames|tcp_push|__tcp_transmit_skb|"
     r"\w*ip_queue_xmit|ip_finish_output2?|ip_output|__dev_queue_xmit|dev_hard_start_xmit|"
     r"loopback_xmit|sock_sendmsg|__sys_sendto|__x64_sys_sendto|tcp_stream_alloc_skb|"
     r"skb_do_copy_data_nocache|sk_page_frag_refill)" + K),
    ("kernel: TCP receive",
     r"^(tcp_recvmsg\w*|tcp_cleanup_rbuf|skb_copy_datagram_iter|__skb_datagram_iter|"
     r"sock_recvmsg|__sys_recvfrom|__x64_sys_recvfrom|tcp_rcv_space_adjust|__kfree_skb|"
     r"skb_release_data|kfree_skbmem)" + K),
    ("kernel: epoll", r"^(do_epoll_wait|ep_poll|ep_send_events|ep_item_poll|__x64_sys_epoll_wait)" + K),
    ("kernel: syscall entry/exit",
     r"^(entry_SYSCALL\w*|do_syscall_64|syscall_exit_to_user_mode\w*|"
     r"syscall_enter_from_user_mode\w*|exit_to_user_mode\w*|__fdget|fput)" + K),
    ("kernel: interrupts, timers",
     r"^(asm_sysvec\w*|sysvec\w*|hrtimer\w*|__irq_exit_rcu|irq_exit_rcu|tick_\w*|"
     r"__sysvec_\w*)" + K),
]

# Fallbacks, tried leaf-first only when no specific rule matched anywhere.
FALLBACK = [
    ("kernel: other", K),
    # libc's memcpy/memmove set up no frame, so frame-pointer unwinding
    # loses their caller's frame and the stack shows the caller's caller.
    # In the pipeline these are the ring slot copies (try_pop_batch).
    ("memcpy (libc; caller frame lost)", r"^(__)?mem(cpy|move)"),
    ("libc syscall wrapper", r"^(__libc_)?(send|recv|sendto|recvfrom|epoll_wait|__send|__recv)$"),
    ("benchmark harness", r"^benchmark::|BM_|^main$"),
]


def strip_templates(name):
    """Drops template argument lists, so a rule matches a function's own
    name and class, not a type named in its template arguments
    (Pipeline<UnpacedSource, ...>::run_publisher is not the source)."""
    out = []
    depth = 0
    for ch in name:
        if ch == "<":
            depth += 1
        elif ch == ">" and depth > 0:
            depth -= 1
        elif depth == 0:
            out.append(ch)
    return "".join(out)


def classify(frames, priority, specific, fallback):
    """frames: root first. Returns the component, or None."""
    keys = [strip_templates(frame) for frame in frames]
    for component, pattern in priority:
        if any(pattern.search(key) for key in keys):
            return component
    for rules in (specific, fallback):
        for key in reversed(keys):
            for component, pattern in rules:
                if pattern.search(key):
                    return component
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("folded")
    parser.add_argument("--top", type=int, default=8, help="unmatched leaf frames to list")
    parser.add_argument("--threads", default=".", help="regex of thread names to include")
    parser.add_argument("--merge", action="store_true", help="one table for all threads")
    parser.add_argument("--markdown", action="store_true", help="print markdown tables")
    args = parser.parse_args()

    priority = [(c, re.compile(p)) for c, p in PRIORITY]
    specific = [(c, re.compile(p)) for c, p in SPECIFIC]
    fallback = [(c, re.compile(p)) for c, p in FALLBACK]
    threads = re.compile(args.threads)

    counts = collections.defaultdict(collections.Counter)  # thread -> component -> samples
    unmatched = collections.defaultdict(collections.Counter)
    total = 0
    with open(args.folded, encoding="utf-8") as source:
        for line in source:
            stack, _, count = line.rstrip("\n").rpartition(" ")
            frames = stack.split(";")
            thread = frames[0]
            if not threads.search(thread):
                continue
            if args.merge:
                thread = "all threads"
            samples = int(count)
            component = classify(frames[1:], priority, specific, fallback)
            if component is None:
                component = "other"
                unmatched[thread][frames[-1]] += samples
            counts[thread][component] += samples
            total += samples

    if total == 0:
        print("no samples", file=sys.stderr)
        return 1
    for thread in sorted(counts, key=lambda t: -sum(counts[t].values())):
        thread_total = sum(counts[thread].values())
        share = 100.0 * thread_total / total
        if args.markdown:
            print(f"**{thread}**: {thread_total} samples, {share:.1f}% of all\n")
            print("| Component | % of thread | samples |")
            print("|---|---:|---:|")
        else:
            print(f"{thread}: {thread_total} samples ({share:.1f}% of all)")
        for component, samples in counts[thread].most_common():
            pct = 100.0 * samples / thread_total
            if args.markdown:
                print(f"| {component} | {pct:.1f} | {samples} |")
            else:
                print(f"  {pct:6.1f}%  {samples:8d}  {component}")
        if unmatched[thread]:
            top = ", ".join(f"{name} ({n})" for name, n in unmatched[thread].most_common(args.top))
            print(f"{'' if args.markdown else '  '}other, top leaf frames: {top}")
        print()
    return 0


if __name__ == "__main__":
    sys.exit(main())
