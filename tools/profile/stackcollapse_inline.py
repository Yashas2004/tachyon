#!/usr/bin/env python3
"""Folds `perf script` call stacks into flame graph input, expanding the
frames that the compiler inlined.

    perf script --show-mmap-events -F comm,pid,tid,ip,sym,dso -i perf.data \\
        | stackcollapse_inline.py [--expand REGEX] > out.folded

Why not FlameGraph's stackcollapse-perf.pl: the order book is header-only
and fully inlined at -O3, so a frame-pointer stack ends in the benchmark
or stage function itself (BM_AddCrossing, run_book) and a flame graph shows
one flat bar. The perf built here has no libbfd, and its --inline option
adds nothing. The debug info (-g in the profile preset) still records each
inlined call, so this script maps every sampled address in our own binaries
back to its file address (through the process's mmap events) and asks
`addr2line -i` for the inline chain, once per unique address.

Output: one line per distinct stack, "comm;root;...;leaf count", counting
samples. Kernel frames get a "_[k]" suffix and inlined frames "_[i]", which
flamegraph.pl --colors=java draws in orange and aqua.
"""

import argparse
import collections
import re
import subprocess
import sys

MMAP_RE = re.compile(
    r"PERF_RECORD_MMAP2? (\d+)/\d+: \[(0x[0-9a-f]+)\((0x[0-9a-f]+)\) @ (0x[0-9a-f]+|0)"
    r"[^\]]*\]: \S+ (.+)$")
HEADER_RE = re.compile(r"^(\S.*?)\s+(\d+)/(\d+)\s*$")
FRAME_RE = re.compile(r"^\s+([0-9a-f]+) (.*) \((.*)\)$")


def simplify(name):
    """Shortens a demangled C++ name for display: drops the parameter list,
    a trailing const and clone suffixes. Template arguments stay, since
    they tell instantiations apart (OrderBook<RingSink<...>> vs
    OrderBook<CountingSink>)."""
    name = re.sub(r" \[clone [^\]]*\]", "", name)
    name = re.sub(r"\+0x[0-9a-f]+$", "", name)
    name = name.removesuffix(" const")
    # Drop the outermost trailing "(...)", respecting nesting.
    if name.endswith(")"):
        depth = 0
        for i in range(len(name) - 1, -1, -1):
            if name[i] == ")":
                depth += 1
            elif name[i] == "(":
                depth -= 1
                if depth == 0:
                    # "(anonymous namespace)" is not a parameter list.
                    if not name[:i].endswith("::") and i > 0:
                        name = name[:i]
                    break
    return name.replace(";", ":")


def addr2line(dso, addresses):
    """Inline chains for file addresses in `dso`: {address: [innermost, ..., outermost]}."""
    chains = {}
    if not addresses:
        return chains
    ordered = sorted(addresses)
    result = subprocess.run(
        ["addr2line", "-a", "-f", "-i", "-C", "-e", dso],
        input="".join(f"{a:#x}\n" for a in ordered),
        capture_output=True, text=True, check=False)
    current = None
    lines = result.stdout.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        if line.startswith("0x"):
            current = int(line, 16)
            chains[current] = []
            i += 1
            continue
        # Pairs of lines: function, then file:line.
        if current is not None:
            chains[current].append(line)
        i += 2
    return chains


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--expand", default=r"/tachyon/build/",
                        help="regex of DSO paths whose inlined frames to expand "
                             "(default: binaries under tachyon/build/)")
    parser.add_argument("--no-comm", action="store_true",
                        help="do not prefix stacks with the thread name")
    parser.add_argument("input", nargs="?", default="-")
    args = parser.parse_args()
    expand = re.compile(args.expand)

    source = sys.stdin if args.input == "-" else open(args.input, encoding="utf-8")
    maps = collections.defaultdict(list)   # pid -> [(start, end, pgoff, dso)]
    samples = []                           # (comm, [(kind, value)...] leaf first)
    wanted = collections.defaultdict(set)  # dso -> file addresses

    def file_address(pid, ip, dso):
        # The latest mapping of this dso covering ip (perf script is time
        # ordered, so a re-exec's new mapping replaces the old one).
        for start, end, pgoff, mapped in reversed(maps[pid]):
            if mapped == dso and start <= ip < end:
                return ip - start + pgoff
        return None

    comm = pid = None
    frames = []
    for line in source:
        line = line.rstrip("\n")
        if "PERF_RECORD_MMAP" in line:
            m = MMAP_RE.search(line)
            if m:
                start = int(m.group(2), 16)
                maps[int(m.group(1))].append(
                    (start, start + int(m.group(3), 16), int(m.group(4), 16), m.group(5)))
            continue
        if "PERF_RECORD_" in line:
            continue
        if not line.strip():
            if comm is not None:
                samples.append((comm, frames))
            comm, frames = None, []
            continue
        header = HEADER_RE.match(line)
        if header:
            comm, pid = header.group(1), int(header.group(2))
            frames = []
            continue
        frame = FRAME_RE.match(line)
        if not frame or comm is None:
            continue
        ip, sym, dso = int(frame.group(1), 16), frame.group(2), frame.group(3)
        if dso.startswith("[kernel") or ip >= 0xffff800000000000:
            frames.append(("k", simplify(sym)))
            continue
        if expand.search(dso):
            address = file_address(pid, ip, dso)
            if address is not None:
                # Every frame but the sampled one is a return address, the
                # instruction after the call, which may belong to the next
                # inlined statement; the call itself is one byte earlier.
                if frames:
                    address -= 1
                wanted[dso].add(address)
                frames.append(("x", dso, address, simplify(sym)))
                continue
        frames.append(("u", simplify(sym) if sym != "[unknown]" else f"[{dso.rsplit('/', 1)[-1]}]"))
    if comm is not None:
        samples.append((comm, frames))

    chains = {dso: addr2line(dso, addresses) for dso, addresses in wanted.items()}

    folded = collections.Counter()
    for comm, frames in samples:
        stack = []  # leaf first
        for frame in frames:
            if frame[0] == "k":
                stack.append(frame[1] + "_[k]")
            elif frame[0] == "u":
                stack.append(frame[1])
            else:
                _, dso, address, sym = frame
                chain = chains.get(dso, {}).get(address) or []
                chain = [simplify(name) for name in chain if name != "??"]
                if not chain:
                    stack.append(sym)
                    continue
                # Innermost frames are inlined into the outermost, which is
                # the real (symbol) frame; keep perf's name for that one.
                for name in chain[:-1]:
                    stack.append(name + "_[i]")
                stack.append(sym)
        stack.reverse()
        if not args.no_comm:
            stack.insert(0, comm)
        folded[";".join(stack)] += 1

    for stack, count in sorted(folded.items()):
        print(f"{stack} {count}")


if __name__ == "__main__":
    main()
