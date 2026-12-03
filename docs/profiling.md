# Profiling: where the time goes

Phase 6 measured, profiled and ranked the engine's bottlenecks; nothing was optimized. It covers single-threaded matching, the three-thread pipeline, and the TCP server under the load client. Flame graphs are in [profiles/](profiles/README.md). Every number here comes from runs in this phase, on the machine described under [Setup](#setup-and-limitations).

**Summary: the ranked bottlenecks** (details in [Top 5 bottlenecks](#top-5-bottlenecks))

**Status after Phases 7 and 7b** ([optimizations.md](optimizations.md), same-session before/after):

| # | Bottleneck | Status |
|---|---|---|
| 1 | Socket lock contention | **Fixed.** One I/O thread owns every socket: 0 voluntary context switches, no `__lock_sock`; one-connection p50 at 300K/s 20.1 → 3.4 µs. |
| 2 | Publisher syscall-bound with many sessions | **Parallelized, not removed (Phase 7b).** Two I/O shards by default: on 64 connections p50 at 400K/s is 10.8 µs (Phase 7: 377 µs in the same session) and 600K/s is sustained at 38 µs; saturated 0.62 → 1.95M/s (4.53M/s with four shards). Reports per `send()` at moderate load are still ~1.3: the same syscalls, on more cores. Next step: a flush deadline. |
| 3 | Event-ring coherence stall | **Fixed.** One `tail_` commit per popped command batch: saturated pipeline 12.6 → 43.6M/s. |
| 4 | Loopback TCP round-trip floor | **Remaining** (out of scope). The one-connection p50 now sits at this floor. |
| 5 | Order id map | **Remaining** (out of scope). Now relevant: the book thread is bound by matching. |

1. **Socket lock contention.** The gateway (`recv`) and the publisher (`send`) use each TCP socket from two threads. When their calls overlap, the kernel puts the loser to sleep in `__lock_sock`.
   - From ~225K orders/s on one connection, both threads sleep ~35K times per second.
   - Order-to-ack p50 steps from 4.4 µs to 18–24 µs as a result. This is the step at ~250K/s.
2. **The publisher is bound by `send()` with many sessions.**
   - Each `send()` costs ~1.8 µs of kernel time, and with 64 sessions it carries only 1.56 reports.
   - With 64 connections the server tops out at ~450–550K commands/s, against 12M/s on one connection.
3. **The event ring's producer stalls on cache coherence.**
   - The book thread costs ~80 ns per command at saturation, ~4× pure matching.
   - The extra ~70 ns is the event-ring push stalling while the publisher polls the same cache lines.
   - When the consumer stops chasing, the same work runs at 41M commands/s instead of 10–12M.
4. **The kernel's loopback TCP path is the round-trip floor.**
   - At 100K/s, about 3.9 of the 4.2–4.5 µs order-to-ack median is two `send()`/`recv()` pairs through the kernel.
   - Our code, including matching, is ~0.3–0.5 µs of it.
5. **The order id map dominates single-threaded matching.**
   - It takes 35% of the time when replaying realistic order flow.
   - The cost is mostly the first probe into the table.

**Investigations:**
- **(a), the book stage's ~4× cost:** it is the event-ring push under coherence traffic, not the command ring and not the lookahead sink.
- **(b), the publisher's syscall cost per report:** ~1.13 µs of kernel time per report on 64 sessions, against ~0.17 µs of user-space work.
- **(c), the latency step:**
  - The cause is socket-lock sleeps.
  - Not Nagle: the client sets `TCP_NODELAY` on every connection, verified at run time.
  - Not the load client running out of capacity.
- **(d), kernel vs our code:** about 88% of the round trip at 100K/s is the kernel.

## Setup and limitations

**Machine:**
- **CPU and VM:** Intel i5-13450HX (6 P-cores and 4 E-cores, 16 threads) under WSL2, kernel `6.6.87.2-microsoft-standard-WSL2`. The VM reports 8 cores × 2 hyperthreads. It does not say which vCPU sits on a P-core or an E-core, and that mapping can change between boots.
- **Clocksource:** `tsc`. The TSC is invariant (`constant_tsc`, `nonstop_tsc`, `tsc_reliable`) on all 16 vCPUs.
- **Builds:**
  - Profiles use the `profile` preset: release flags plus `-fno-omit-frame-pointer -mno-omit-leaf-frame-pointer -g`.
  - Latency sweeps use the `release` preset.
  - The difference between the two is within run-to-run noise: paced 1M/s p50 is 295 ns with `profile` and 289 ns with `release`.
- **CPUs:**
  - The pipeline benchmark pins its three stages with `pick_cpus(3)`.
  - The server runs on CPUs 2, 4 and 6 (gateway, book, publisher), each on its own core.
  - The load client uses CPU 10, or CPUs 10, 12, 14 and 8 when there are several client processes.

**perf on WSL2:**
- **Build:** no distribution package matches Microsoft's kernel, so `tools/profile/build_perf.sh` builds `tools/perf` from `microsoft/WSL2-Linux-Kernel` at tag `linux-msft-wsl-6.6.87.2`.
- **What works,** as recorded by `tools/profile/probe.sh`:

  ```
  hw_counters=no        cycles, instructions, cache-misses, branch-misses: <not supported>
  sw_counters=yes       cpu-clock, task-clock, page-faults, context-switches
  sample_event=cpu-clock
  kernel_samples=yes    with kernel.perf_event_paranoid=-1 (set for this phase, see below)
  kernel_symbols=yes    with kernel.kptr_restrict=0
  fp_callgraph=yes
  ```

**What that rules out, and what replaces it:**
- **No PMU, so no hardware counters.** WSL2 exposes no virtual PMU, so there is no IPC, no cache misses per operation and no branch misses per operation, and none of those appear in this document.
  - Where a counter would have answered a question, a controlled timing experiment does instead.
  - The book-stage decomposition benchmarks replace cache-miss counts for (a).
  - Software counters (task-clock, context switches, page faults) are recorded where they say something. Context switches per second turned out to be the key number for (c).
- **cpu-clock samples skid.**
  - Samples come from a timer interrupt (4999 Hz). The interrupt is taken at the next instruction boundary, so a sample lands on the instruction *after* one that stalled. That is how the book thread's hottest "line" came out as an innocent store (see (a)).
  - Time a thread spends asleep gets no samples at all. That is why (c) uses one sample per context switch.
- **Inlining.** The order book is header-only and is inlined at `-O3`, so frame-pointer stacks end in the stage or benchmark function.
  - The perf built here has no libbfd, and its `--inline` option adds nothing.
  - `tools/profile/stackcollapse_inline.py` therefore expands every sampled address with `addr2line -i`, using the profile build's debug info, so flame graphs and breakdowns show `add_limit → match → OrderIdMap::find`.
  - libc's `memcpy` sets up no frame, so its caller's frame is lost. Those samples get a component of their own.
- **Kernel access.** Kernel samples need two temporary sysctls, `kernel.perf_event_paranoid=-1` and `kernel.kptr_restrict=0`. `tools/profile/kernel_access.sh on|off` prints the sudo commands. Tracepoints such as `sched:sched_switch` still need root (tracefs is mode 0700), so context switches are recorded with the `context-switches` software event at period 1.
- **`/proc` tick accounting is not reliable here.**
  - `utime`/`stime` attribute 10 ms ticks to user or kernel mode. In one run that put the publisher at 3% kernel at 100K/s, while perf's kernel samples showed ~20%.
  - Kernel shares below therefore come from perf samples. `thread_times.sh` is used only for context switches, which are exact counts.
- **The observer effect is small.** With perf sampling four threads at 5 kHz, the 100K/s median was 4.16–4.38 µs; without perf it was 4.38–4.51 µs, the same within noise.
- **Run-to-run noise is real.**
  - Early in this phase, two stray test processes from an earlier hang spun at 100% for ~40 minutes. Paced p50 read 650–870 ns then, against 289–303 ns on a quiet machine.
  - Every comparison below is between runs made close together.

## How to reproduce

```
cmake --preset profile && cmake --build --preset profile
tools/profile/build_perf.sh          # once; prints the apt line if dependencies are missing
tools/profile/kernel_access.sh on    # prints the sudo sysctl commands for kernel samples
tools/profile/probe.sh               # writes build/profile/capabilities.txt

# flame graph + per-thread breakdown of any command
tools/profile/flamegraph.sh NAME [--threads] -- COMMAND ARGS...
# server under the load client: thread times, and --flame / --switches / --stat
tools/profile/server_profile.sh NAME --connections N --rate R --flame --switches
# latency vs rate, with batching counters and context switches
tools/profile/sweep.sh [--connections N] [--clients K] RATE...
# unpaced saturation per connection count (added in Phase 7)
tools/profile/saturate.sh [--reps N] CONNECTIONS...
# all three (Phase 7b): --shards N --cpus IO0,...,BOOK for a sharded server,
# --clients K for K load client processes (needed past ~0.6M/s on 64 connections)
```

Each committed SVG has its exact regeneration command in [profiles/README.md](profiles/README.md). New diagnostics used below:
- `GatewayStats` counts `epoll_wait`/`recv` calls and a log2 histogram of `recv` sizes.
- The load client counts its loop iterations and its `send`/`recv` calls.
- The pipeline threads are named `tachyon-gw`, `tachyon-book` and `tachyon-pub`.
- `pipeline_bench` has `BookStage/*` benchmarks, and `tachyon_loopback_bench` measures the kernel's loopback path.

## Measurement infrastructure

### One latency histogram

Every benchmark and the load client now share `tools/benchsupport/include/bench_support/latency_histogram.hpp`, an HdrHistogram-style log-linear histogram.

**Layout and memory:**
- Values 0–255 ns get a bucket each and are exact.
- Above that, each power of two is split into 128 sub-buckets, so a reported percentile is never below the true value and at most 0.78% above it.
- The range is 2^40 ns (~18 min) in 4352 counters (34 KiB), allocated once.
- Recording does not allocate.
- min, max, count and the mean are exact.
- Tests compare it with exact percentiles computed by sorting, on uniform, log-normal and spiky distributions.

**What changed from before:**
- The benchmarks used 1 ns buckets with an overflow cap (1 ms or 100 µs), so tail values above the cap were reported *as the cap*. They are now reported correctly, within 0.78%.
- The load client's histogram shrank from ~9 MB to 34 KiB.

### Timestamp source

Latency stamps use `LatencyClock`, defined in [clock.hpp](../include/tachyon/clock.hpp):
- It reads the TSC with `lfence; rdtsc` and converts to ns with a 32.32 fixed-point multiply.
- The conversion is calibrated against `steady_clock` over 20 ms at startup.
- It falls back to `steady_clock` when the TSC is not invariant.

Cost per read (`tachyon_clock_bench`, release, pinned). These are medians of consecutive-reading gaps, in ns, from two runs on different days:

| Source | Read cost | Trustworthy across cores? |
|---|---:|---|
| `rdtsc` | 6.9 | **no**: 23–42% of readings came out earlier than another core's earlier reading, by up to 53 ns on one day and 2.4 µs on another |
| `lfence; rdtsc` (raw ticks) | 11.5 | yes (0 in 10⁶) |
| `rdtscp` | 11.5 | yes (0 in 10⁶) |
| `rdtscp; lfence` | 15.4 | yes |
| `TscClock` ordered, ns (what stamps use) | 13–14 | yes (0 in 10⁶) |
| `steady_clock` / `CLOCK_MONOTONIC` (vDSO) | 15.0 | yes (0 in 10⁶) |
| `CLOCK_MONOTONIC_RAW` | 15.0 | yes |

**Caveats:**
- **Why plain `rdtsc` fails:**
  - `rdtsc` is not serializing. It may execute before earlier instructions complete, including the load that received the other core's timestamp. So a stamp taken "after" receiving a message can predate it.
  - `lfence` before it waits for all earlier instructions to complete locally.
  - `rdtscp` waits for earlier instructions too, but not for later ones; an `lfence` after it orders those.
  - Neither fence makes the read a full barrier against stores, which stamping does not need.
- **The gain over `steady_clock` is small:** 1–3 ns per read, against run-to-run noise of about ±3 ns. `steady_clock` reads the same TSC through the vDSO, adding a clocksource check and a sequence-counter loop.
  - The TSC clock is kept because it is never slower, and because it does not depend on the kernel keeping a TSC clocksource. If the clocksource switched to `hyperv_clocksource_msr` or `acpi_pm`, each `steady_clock` read would become a VM exit or a syscall.
- **Calibration:** the clock is calibrated once against `steady_clock`. It tracks it within 0.1% over 50 ms (test), but nothing re-calibrates it over long runs. On a VM the hypervisor can also scale or offset the TSC, and a live migration could change it under a running process.
- **What stays on `steady_clock`:** the gateway's pause accounting and the scheduling-gap benchmark. Neither is a latency stamp.

## Order book, single thread

| Benchmark (profile build, pinned) | Time per op | Breakdown |
|---|---:|---|
| `BM_AddCancel` (add + cancel at the touch) | 10.7 ns | matching, levels, pool 63%; order id map 30%; harness 6% |
| `BM_AddCrossing` (add that fills a resting order) | 7.5 ns | order id map 46%; matching, levels, pool 44%; event sink 6% |
| `Baseline/SingleThread` (2M-command flowgen replay) | 15.4 ns (64.7M/s) | matching, levels, pool 61%; order id map 35%; harness 2% |

**Hot source lines in the flowgen replay** ([book_flowgen.svg](profiles/book_flowgen.svg), share of all samples):

| Line | Share | What it is |
|---|---:|---|
| `order_id_map.hpp:89` | 10.2% | the first slot's `value == nullptr` check: the first touch of a hashed slot, usually a cache miss |
| `order_id_map.hpp:29` | 7.5% | the Fibonacci hash |
| `stl_vector.h:1129/1148` | 12% together | slot and level indexing inside `find`, `match` and `rest` |
| `pipeline_messages.hpp:190–206` | ~12% | `apply`'s switch on the command type |

**Interpretation:**
- **The `apply` switch:** each command's type is close to random in realistic flow, so the switch's indirect branch is probably mispredicted often. Without a branch-miss counter that stays a hypothesis.
- **The id map table:** it is sized `2 × max_live` = 32K slots × 16 B = 512 KiB. That fits in L2, but random ids touch a different line nearly every time.

## Pipeline

Three threads: gateway → command ring → book → event ring → publisher ([pipeline.md](pipeline.md)).

### Saturated vs paced, per thread

**Saturated** (`Throughput/Pipeline`, unpaced, no clock reads): 12.35M commands/s, ~81 ns per command. Book thread from [pipe_saturated.tachyon-book.svg](profiles/pipe_saturated.tachyon-book.svg):

| Thread | Breakdown |
|---|---|
| book | event sink (`RingSink::on_event`) 58%, ring push 30%, matching, levels, pool 6.6%, id map 3.3% |
| gateway | spinning on a full command ring 88%, ring push 6.7% |
| publisher | ring pop 48%, its `memcpy` 22%, polling an empty ring 29% |

**Paced at 1M/s:** p50 295 ns, p99 15.8 µs. Book thread from [pipe_paced_1M.tachyon-book.svg](profiles/pipe_paced_1M.tachyon-book.svg):

| Thread | Breakdown |
|---|---|
| book | polling 82%, ring pop 13%, real work 3.1% (push 1.0, id map 0.9, sink 0.6, matching 0.6) |
| gateway | spinning on the clock for the pacing schedule 96% (a benchmark artifact) |
| publisher | polling 82%, ring pop 14% |

### (a) Why the book stage costs ~4× single-threaded matching

The single-threaded replay costs 15–22 ns per command, varying from run to run. Inside the saturated pipeline the book thread costs ~80 ns.

**The decomposition benchmarks** (`BookStage/*`, release, 5 repetitions, medians) add one piece at a time:

| Benchmark | Rate | ns/cmd | What it adds |
|---|---:|---:|---|
| `Baseline/SingleThread` | 52.4M/s | 19 | matching only |
| `BookStage/PopOnly` | 114.7M/s | 8.7 | the command ring across two cores, no matching |
| `BookStage/PopAndMatch` | 42.2M/s | 23.7 | command ring + matching: **+4.7 ns** |
| `BookStage/MatchAndCopy` | 42.1M/s | 23.8 | matching + RingSink's lookahead and `Outbound` building, into a local array: **+4.8 ns** |
| `BookStage/MatchAndPush/drain_every_ns:0` | 10.0M/s | 100 | matching + the real event ring, consumer polling continuously: **+81 ns** |
| `BookStage/MatchAndPush/drain_every_ns:20000` | 40.8M/s | 24.5 | the same, consumer drains then waits 20 µs: **+5.5 ns** |
| `Throughput/Pipeline` | 12.7M/s | 79 | all of it |

**What this shows:**
- **Where the cost is not:** neither the command ring nor the lookahead sink costs anything worth measuring.
- **Where it is:**
  - The event-ring push costs ~75 ns per command (~65 ns per event, at 1.16 events per command), but only while the consumer chases the producer.
  - The same pushes cost nothing when the consumer stays away from the ring's lines.
- **Which lines collide:**
  - The producer publishes `tail_` after every event.
  - The consumer polls `tail_` whenever it has fewer than 64 items, which is always when it keeps up (0.40 empty polls per command).
  - The slot lines being written are read by the other core moments later, since an `Outbound` is 48 B and slots straddle lines.
  - So nearly every push writes lines that the other core has just pulled into its cache, and each such store needs an ownership request (RFO) round trip.

**The profile agrees:**
- The book thread's hottest line is `pipeline.hpp:205`, `pending_.flags = 0` in `RingSink::on_event`, with 17% of all samples, about half the book thread.
- It is a plain store to the sink's own line. It shows up because it is the first store after the push, waiting for space in a store buffer full of stores to contended ring lines, and because the sample skids past the stalled instruction.

**Coherence check, saturated vs paced:**
- Saturated, push plus sink cost 88% of 81 ns, about **71 ns per command**.
- At 1M/s they cost 1.6% of 1 µs, about **16 ns per command**.
- Sparse stores to contended lines drain from the store buffer in the background. Back-to-back ones fill it and stall the core. So this costs throughput, not handoff latency at moderate load: paced p50 stays at ~0.3 µs.

## Server over TCP

**One connection.** The rate sweep below uses the release build with no perf attached, 5 runs per rate, medians:

| Offered rate | p50 µs | p99 µs | client loops/cmd | client sends/cmd | frames/recv | reports/send | gw voluntary cs/s | pub voluntary cs/s |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 150K | 4.38 | 180 | 21.8 | 0.98 | 1.08 | 1.41 | 2,582 | 2,128 |
| 175K | 4.38 | 241 | 15.6 | 0.96 | 1.13 | 1.49 | 4,578 | 4,195 |
| 200K | 4.58 | 311 | 12.1 | 0.96 | 1.18 | 1.57 | 7,113 | 7,234 |
| 225K | 8.83 | 348 | 8.2 | 0.91 | 1.37 | 1.97 | 17,327 | 18,656 |
| 250K | 18.30 | 319 | 6.1 | 0.85 | 1.82 | 2.82 | 30,931 | 31,801 |
| 275K | 19.97 | 322 | 4.6 | 0.83 | 2.07 | 3.67 | 34,875 | 33,724 |
| 300K | 21.12 | 297 | 3.4 | 0.80 | 2.26 | 4.43 | 34,837 | 34,185 |
| 325K | 22.02 | 360 | 2.7 | 0.77 | 2.33 | 5.01 | 34,460 | 38,008 |
| 350K | 23.55 | 354 | 2.0 | 0.76 | 2.31 | 5.64 | 33,120 | 40,426 |

**Per-thread breakdowns** from perf samples (profile build). The 300K/s rows are from [srv_1c_300k.svg](profiles/srv_1c_300k.svg).

| Thread | 100K/s | 300K/s |
|---|---|---|
| gateway | gateway logic (mostly the poll loop) 61%, syscall entry/exit 29% (`epoll_wait` 7.7M times/s), epoll 5%, TCP receive 4% | gateway logic 29%, TCP receive 25%, syscall entry/exit 15%, wakeup/scheduler 8.5%, epoll 7%, loopback rx 7%, socket lock wait 3%. Only **11,574 of ~15,000** possible samples: asleep 23% of the time |
| publisher | polling 68%, TCP send 10%, loopback rx 8%, ring pop 7%, publisher logic 2.4%, other kernel ~2% | polling 29%, TCP send 26%, loopback rx 15%, wakeup/scheduler 11%, ring pop 4%, publisher logic 3.5%, socket lock wait 2%. **12,833** samples: asleep 14% |
| book | polling 88%, ring pop 10%, matching and id map ~1.5% | the same |
| load client | ~70% kernel: TCP receive 33% (41 `recv` per command, 97.6% empty), syscall entry/exit 17%, TCP send 10%, loopback rx 10%; clock 6%, client logic 4% | ~93% kernel |

### (c) The latency step at ~225–250K/s on one connection

**Hypothesis 0, Nagle in the client: refuted.**
- **Code:** `connect_to()` in the load client sets `TCP_NODELAY` on every socket it opens, as the server does.
- **Run time:** strace is not installed, so an `LD_PRELOAD` shim logged every `setsockopt` during a 4-connection run. Each connection made one `setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, 1)` call, and each returned 0.

**The cause: the gateway and the publisher sleep on each socket's lock.**
- **The stacks:** with one sample per context switch at 300K/s ([srv_1c_300k.switches.svg](profiles/srv_1c_300k.switches.svg)), 99.9% of the publisher's 135K switches and 100% of the gateway's 180K have one of two stacks. Those counts cover 3 s with perf attached, which raises the rate to 45–60K/s from ~35K/s without it:

  ```
  tcp_sendmsg → lock_sock_nested → __lock_sock → schedule      (publisher, in send)
  tcp_recvmsg → lock_sock_nested → __lock_sock → schedule      (gateway, in recv)
  ```

- **Why the waiter sleeps:**
  - A TCP socket's lock is held by the process-context thread that is inside `tcp_sendmsg` or `tcp_recvmsg`. Softirq receive processing uses a different spinlock and, when the socket is owned, queues packets to the socket's backlog instead of waiting.
  - `__lock_sock` *sleeps* until the owner releases the socket. So when the publisher's `send` and the gateway's `recv` on the same socket overlap, one of two busy-polling threads goes to sleep.
- **Why it grows with load:**
  - Packets that arrive while the socket is owned are processed by the owner in `release_sock`, which lengthens the hold time. With loopback, every client `send` delivers into the server socket inline.
  - The waiter wakes several µs later. The blocking ping-pong below puts a sleep and wakeup at ~14 µs per side, and meanwhile reports and orders queue up.
  - That is why frames per `recv` and reports per `send` rise along with the switches. The server is forced into batching mode.
- **Why there is a step:**
  - The switch rate grows faster than the offered rate: 2.6K/s at 150K, 7K/s at 200K, 17K/s at 225K, 31K/s at 250K.
  - It then levels off at ~35K/s, where each thread spends 15–25% of its time asleep.
  - p50 follows the same curve.

**Hypothesis 1, load client saturation: refuted.**

| At 300K/s offered (3 runs each) | p50 µs | client loops/cmd | gw voluntary cs/s |
|---|---:|---:|---:|
| 1 process, 1 connection | 21.1 | 3.4 | 34,837 |
| 1 process, 2 connections | 13.0–13.5 | 1.6–1.8 | ~22,000 |
| 2 processes, 1 connection each | 9.2–13.5 | ~20 | 23,600–34,900 |

- **Not the client:** with two client processes, each still idles ~20 loop iterations per command, yet p50 is 9–14 µs and the gateway still sleeps ~24K–35K times per second.
- **Not purely per socket:** splitting the load over two sockets helps, but not to the 4.4 µs of 150K per socket. The gateway serves both sockets from one thread, and the client's deliveries extend both sockets' lock hold times.

**Hypothesis 2, the server switching to batched mode:** an effect, not the cause. Frames per `recv` and reports per `send` rise *with* the sleeps, as described above.

**Hypothesis 3, TCP autocorking or delayed ACK: not run.**
- Turning autocorking off needs a sudo sysctl.
- The context-switch stacks already account for the sleeps, and nothing in the profiles points to waiting on the network (no idle gaps outside `__lock_sock`).
- It remains an open check, not a refutation.

### (b) The publisher's syscall cost per report with 64 sessions

**At 500K/s on 64 connections** (one client process; [srv_64c_500k.tachyon-pub.svg](profiles/srv_64c_500k.tachyon-pub.svg)):
- The publisher made 2.54M `send()` calls for 3.96M reports, **1.56 reports per send**.
- Its time splits into:
  - kernel 75%: TCP send 40%, loopback rx 25% (delivering into the client's socket inline), TCP receive 6% (ACKs), syscall entry/exit 5%;
  - publisher logic 6%;
  - the resting-order shadow map 2.5%;
  - ring pop and `memcpy` 2.3%;
  - idle polling 13%.

**Per call and per report:**
- **Kernel per `send()`:** 2.24 s of kernel samples over 1.27M sends is **~1.76 µs**.
- **Kernel per report:** **~1.13 µs**.
- **User space per report:** ~0.17 µs.
- So 87% of the publisher's busy time per report is the syscall.

**What a send costs by size:**
- **Fixed per call:** the loopback benchmark puts one `send()` at **2.16 µs** (median) for any size from 32 B to 4 KB, 3.26 µs at 16 KB and 7.8 µs at 64 KB.
- **So batching is almost free per byte:** packing 8 reports (~256 B) into one call costs the same as one report.

**Capacity as a function of reports per send:**
- Per report, the publisher's cost is `1.76 / k + 0.17` µs, where `k` is the number of reports per send.
- There are 1.32 reports per command.

| reports/send k | µs per report | reports/s | commands/s |
|---:|---:|---:|---:|
| 1.56 (now) | 1.30 | 0.77M | 0.58M |
| 2 | 1.05 | 0.95M | 0.72M |
| 4 | 0.61 | 1.6M | 1.24M |
| 8 | 0.39 | 2.6M | 1.9M |

The measured ceiling agrees.
- With four client processes of 16 connections each, p50 is 17–22 µs at 300K/s, 4–175 ms at 450K/s (unstable), and 0.4–1.4 s from 550K/s up (the backlog grows without bound).
- The publisher's projected 0.58M commands/s, less its idle and client contention, matches the observed knee at ~450–550K/s. That also matches Phase 5's 0.54M/s.
- The 64-connection unpaced run with a single client process could not test the server: that client reached only 487K/s.

### (d) Kernel time vs our code in the round trip

**The kernel floor** (`tachyon_loopback_bench`, 32-byte ping-pong on two pinned threads, both busy-polling `recv`):
- Round trip p50 **3.87 µs**, p99 8.7 µs.
- That is two `send`/`recv` pairs and two loopback deliveries, with no server code.
- The same with blocking `recv`: p50 31.7 µs. Each wakeup adds ~14 µs per side.

**The server at 100K/s, one connection:** order-to-ack p50 is 4.16–4.51 µs over five runs. It splits into:

| Part | µs | Share |
|---|---:|---:|
| kernel: client `send` → server `recv`, publisher `send` → client `recv` (loopback floor) | 3.87 | ~88% |
| in-process pipeline: gateway → ring → book → ring → publisher, including matching (paced 1M/s p50) | 0.29 | ~7% |
| the rest: epoll and frame decode in the gateway, report encode, client frame handling | ~0.2 | ~5% |

**Per-thread time agrees.**
- At 100K/s the server's busy work is a few percent of each thread; the rest is polling.
- The load client spends ~70% of its time in the kernel, most of it in empty `recv` polls (41 per command).
- Of the ~4.4 µs median, our code accounts for at most ~0.5 µs. Fixing our code cannot halve this latency; only bypassing or cheapening the kernel's TCP path can.

## Top 5 bottlenecks

Ranked by the end-to-end gain fixing each would bring, estimated from the measurements above.

### 1. Gateway and publisher contend for each socket's lock and sleep

> **Phase 7: fixed** by the single I/O thread ([optimizations.md](optimizations.md#fix-b-one-io-thread-owns-every-socket)). The estimate below held: p50 returned to ~3.4–4.1 µs up to 350K/s. The risk noted below also materialized: the one thread now pays every syscall, see bottleneck 2.

- **Evidence:**
  - The (c) sweep:
    - p50 goes from 4.4–4.6 µs at ≤200K/s to 8.8 µs at 225K/s, then 18–24 µs at 250–350K/s;
    - voluntary context switches go from 2.6K/s to ~35K/s per thread, against zero expected for busy-polling threads.
  - 99.9–100% of those switches are `__lock_sock` sleeps in `tcp_sendmsg` (publisher) or `tcp_recvmsg` (gateway): [srv_1c_300k.switches.svg](profiles/srv_1c_300k.switches.svg).
  - At 300K/s the gateway is asleep 23% of the time and the publisher 14%: [srv_1c_300k.svg](profiles/srv_1c_300k.svg).
- **Estimated gain:**
  - Removing the overlap should return p50 to the ≤200K/s level, ~4.5 µs, from 18–24 µs at 250–350K/s on one connection. That is **4–5×** in that band.
  - It would also remove ~35K sleep/wake cycles per second per thread, where each sleep costs ~14 µs according to the blocking ping-pong.
  - The many-connection case also has some of these sleeps (~2.5K/s on the gateway at 500K/s, 64 connections), so it gains a little too.
- **Proposed fix:** never use one socket from two threads at the same time.
  - The cleanest version: the thread that reads a session also writes it. The publisher stage still turns events into encoded reports, but appends them to a per-session SPSC byte queue instead of calling `send()`.
  - The gateway thread, which already owns epoll and every session's read side, flushes those queues in its loop.
  - At higher scale, shard sessions over several I/O threads, each owning both directions of its sessions.
  - Not a fix: giving the publisher its own `dup()`'d fd. The lock belongs to the socket, not the fd, and a `dup()` shares the socket. Worth stating, because it is the obvious wrong fix.
- **Risk and complexity:** medium–high.
  - It moves write ownership, which the session-lifetime protocol depends on. That protocol (SessionOpen and SessionClose in band, `close(fd)` by the publisher) has to be redone.
  - A slow or full write must not stall reads, so per-session buffering and a flush budget per loop iteration are needed.
  - The gateway thread gains work: ~2 µs per `send`, which caps a single I/O thread near the publisher's current limits. So this probably comes together with fix 2's batching or with sharding.

### 2. The publisher is syscall-bound with many sessions

> **Phase 7: remaining.** Flushing once per I/O loop iteration did not raise reports per `send()` with 64 sessions (1.43 → 1.64 saturated, ~1.4 paced), and the sends now share a thread with the reads, so moderate-load latency got worse ([optimizations.md](optimizations.md#many-connections-64-connections-one-client-process)).
>
> **Phase 7b: parallelized.** Sessions are sharded across I/O threads, two by default ([optimizations.md](optimizations.md#phase-7b-sharded-io)). On 64 connections the p50 at 400K/s fell from 377 to 10.8 µs and saturated throughput tripled, but each command still costs about one `recv` and one `send` (~1.3 reports per `send()` when paced). Fewer syscalls per report still needs a flush deadline.

- **Evidence:**
  - From (b): 1.56 reports per `send`, ~1.76 µs of kernel time per `send`, so ~1.13 µs of kernel per report against 0.17 µs of our code.
  - The publisher is 75% kernel at 500K/s on 64 connections.
  - The server's ceiling with 64 connections is ~450–550K commands/s, against 12M/s with one connection (Phase 5).
  - `send()` costs the same from 32 B to 4 KB.
- **Estimated gain:** from the capacity model, ~2× the 64-connection throughput at 4 reports per send (1.24M commands/s) and ~3× at 8 (1.9M commands/s). At that point the gateway's own per-`recv` kernel cost probably becomes the limit; it was 51% kernel at 500K/s.
- **Proposed fix:** batch more reports per `send` under load without delaying them at low load.
  - **Natural batching:** flush when the event ring runs empty (`on_idle`) instead of after every ring batch, which under load means fewer, larger sends; plus a bound, flushing any session holding ≥ N bytes or older than T µs.
  - **Combine with fix 1:** if writes move to the I/O thread, the same policy applies there.
  - **Not as substitutes:**
    - `io_uring` submission batching saves only syscall entry/exit (~5% of publisher time), not the TCP send path.
    - Sharding the publisher across threads scales out but does not reduce the work.
- **Risk and complexity:** low–medium for the flush policy. A few dozen lines in `ReportPublisher`; per-session ordering is unaffected because each session's buffer stays FIFO. The risk is latency at moderate load if the bound T is set too high, so sweep it. Sharding would be high risk.

### 3. The event-ring push stalls on cache coherence (the book stage's ~4×)

> **Phase 7: fixed** by fix 1 below, taken further: one commit per popped *batch* of commands, not per command, since commands average 1.16 events ([optimizations.md](optimizations.md#fix-a-batched-event-publishing-bottleneck-3)). `MatchAndPush/0` 11.1 → 32.8M/s, `Throughput/Pipeline` 12.6 → 43.6M/s. Fixes 2 and 3 (padding, consumer back-off) were not needed.

- **Evidence:**
  - From (a): pushing to the event ring while the publisher polls costs ~75 ns per command; with a lagging consumer it costs ~1 ns.
  - `BookStage/MatchAndPush` runs at 10.0M/s when chasing and 40.8M/s when lagging. `Throughput/Pipeline` runs at 12.4–12.7M/s, and its gateway spends 88% of its time spinning on a full command ring.
  - The book thread's profile is 88% sink and push ([pipe_saturated.tachyon-book.svg](profiles/pipe_saturated.tachyon-book.svg)).
- **Estimated gain:**
  - In process, saturated throughput could rise up to ~3×: from 12.4M/s toward the ~35–40M/s that matching plus the rings sustain.
  - Over TCP, the one-connection unpaced ceiling (12.0M/s in Phase 5) rises with it, until the gateway's `recv` path limits it.
  - No latency gain at moderate rates: at 1M/s the push costs ~16 ns.
- **Proposed fix:** fewer cache-line handoffs per event.
  1. Publish `tail_` once per command, at `end_command()`, or once per batch of commands, rather than per event: a `try_push_batch` with one release store.
  2. Pad `Outbound` to 64 B, or pack slots so one slot never shares a line with the next one being written.
  3. Have the publisher back off briefly after an empty poll, so it does not re-read `tail_` on every spin.

  Measure each separately with `BookStage/MatchAndPush`; the 20 µs drain variant marks the upper bound.
- **Risk and complexity:**
  - Low–medium. The SPSC ring's ordering argument has to be redone for batch publication; its stress tests and TSan cover that.
  - Padding costs memory: a 16K-slot ring grows from 768 KiB to 1 MiB.
  - Back-off trades a little latency, so it needs a sweep.

### 4. The kernel's loopback TCP path is the round-trip floor

> **Phase 7: remaining, out of scope.** With the lock contention gone, the one-connection p50 (3.0–4.1 µs up to 350K/s) is this floor.

- **Evidence:**
  - From (d): 3.87 µs of the 4.2–4.5 µs order-to-ack median at 100K/s is the kernel, measured without our code; our code is ≤ ~0.5 µs.
  - One `send` costs ~2.2 µs regardless of size.
  - The load client and the network threads spend most of their time in the kernel even when idle: 41 empty `recv` calls per command on the client, 7.7M `epoll_wait` calls per second on the gateway.
- **Estimated gain:**
  - **Kernel bypass,** or shared memory for co-located clients: up to ~3.5 µs of 4.4, roughly a 5–8× lower median.
  - **`io_uring`** with registered buffers and SQPOLL: removes syscall entry/exit, ~5–17% of each network thread's time, so perhaps 0.2–0.5 µs.
  - **Busy-poll socket options** do not apply to loopback.
- **Proposed fix:**
  - For this project, a shared-memory transport (SPSC rings in a shared mapping) as a second gateway for local clients, keeping TCP for remote ones.
  - On real hardware, a kernel-bypass NIC stack.
- **Risk and complexity:** high. It is a new transport with its own protocol and session handling, kernel bypass is unavailable on WSL2, and both are out of scope for small changes. Listed because it is the largest remaining share of latency, not because it is cheap.

### 5. The order id map dominates single-threaded matching

> **Phase 7: remaining, out of scope, and now relevant.** With bottleneck 3 fixed, the saturated pipeline runs at ~85% of `PopAndMatch`: the book thread is bound by matching, of which the map is ~35%.

- **Evidence:**
  - The map takes 35% of `Baseline/SingleThread` (flowgen replay), 30% of `BM_AddCancel` and 46% of `BM_AddCrossing`.
  - The hottest line is the first probe, `order_id_map.hpp:89` (10% of samples), followed by the hash (7.5%) and slot indexing ([book_flowgen.svg](profiles/book_flowgen.svg)).
- **Estimated gain:**
  - In single-threaded matching, up to ~30% of ~15 ns, so ~4–5 ns per command if lookups became nearly free.
  - End to end today it is invisible: matching is ~10% of the book thread at saturation (behind bottleneck 3) and ~7% of the network round trip.
  - It becomes relevant only after 3 is fixed.
- **Proposed fix:**
  - **Prefetch:** the book thread pops up to 64 commands per batch, so it can prefetch the id map slots of cancels and reduces a few commands ahead.
  - **Dense ids:** have the gateway assign internal order ids densely (connection number and a per-session counter already form the id), so that an id indexes a table directly, with no hashing or probing.
  - **Smaller slots:** 32-bit pool indexes instead of 64-bit pointers halve the table.
- **Risk and complexity:**
  - Prefetching is low risk: a few lines, and it is easy to measure with the existing benchmarks.
  - Dense ids are medium risk: they change the id scheme that `order_id_map` and the gateway's id mapping assume, and they need a reuse policy for freed ids.
