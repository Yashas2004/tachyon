#!/usr/bin/env bash
# Probes what perf can do on this machine and records it, so the other
# profiling scripts use only what works.
#
#   tools/profile/probe.sh [output]     (default: build/profile/capabilities.txt)
#
# Checks, on a trivial busy loop:
#   hw_counters      perf stat -e cycles,instructions,cache-misses,branch-misses
#                    counts something (a VM without a virtual PMU, such as
#                    WSL2, reports them <not supported>)
#   sw_counters      cpu-clock, task-clock, page-faults, context-switches
#   sample_event     the event perf record samples on: cycles if hardware
#                    counters work, otherwise cpu-clock (a timer interrupt)
#   kernel_samples   samples land in the kernel (needs perf_event_paranoid
#                    <= 1, see kernel_access.sh)
#   kernel_symbols   kernel addresses resolve to names (needs kptr_restrict 0)
#   fp_callgraph     perf record --call-graph fp yields multi-frame stacks
#
# The output is key=value lines, sourced by flamegraph.sh and stat.sh.

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
output="${1:-${repo}/build/profile/capabilities.txt}"
perf="$(command -v perf || true)"
[[ -z "${perf}" && -x "${HOME}/.local/bin/perf" ]] && perf="${HOME}/.local/bin/perf"
if [[ -z "${perf}" ]]; then
    echo "probe.sh: perf not found; run tools/profile/build_perf.sh first" >&2
    exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

# A busy loop with a few call frames, in a shell-free process. dd copies
# from /dev/zero through the kernel (read/write syscalls), so it also
# gives the kernel sampling check something to hit.
load=(dd if=/dev/zero of=/dev/null bs=4k count=400000 status=none)

# Hardware counters: supported if perf prints a number for cycles.
"${perf}" stat -x, -e cycles,instructions,cache-misses,branch-misses -o "${work}/hw.csv" \
    -- "${load[@]}" 2>/dev/null || true
hw=no
if grep -Eq '^[0-9]+,[^,]*,cycles' "${work}/hw.csv" 2>/dev/null; then
    hw=yes
fi

"${perf}" stat -x, -e cpu-clock,task-clock,page-faults,context-switches -o "${work}/sw.csv" \
    -- "${load[@]}" 2>/dev/null || true
sw=no
if grep -Eq '^[0-9.]+,[^,]*,cpu-clock' "${work}/sw.csv" 2>/dev/null; then
    sw=yes
fi

event=cpu-clock
[[ "${hw}" == yes ]] && event=cycles

# Sampling: user and kernel samples, kernel symbols, frame-pointer stacks.
kernel_samples=no
kernel_symbols=no
fp=no
if "${perf}" record -q -e "${event}" -F 999 --call-graph fp -o "${work}/perf.data" \
        -- "${load[@]}" >/dev/null 2>&1; then
    "${perf}" script -i "${work}/perf.data" -F ip,sym,dso 2>/dev/null >"${work}/script.txt" || true
    if grep -q '\[kernel.kallsyms\]' "${work}/script.txt"; then
        kernel_samples=yes
        # Resolved kernel frames have a name, not just [unknown].
        if grep '\[kernel.kallsyms\]' "${work}/script.txt" | grep -vq 'unknown'; then
            kernel_symbols=yes
        fi
    fi
    # A sample with a call chain prints one line per frame, then a blank
    # line; look for any sample with three or more frames.
    if awk 'NF == 0 { if (n >= 3) found = 1; n = 0; next } { n++ }
            END { exit found ? 0 : 1 }' "${work}/script.txt"; then
        fp=yes
    fi
fi

mkdir -p "$(dirname "${output}")"
{
    echo "# perf capabilities, written by tools/profile/probe.sh on $(date -u +%Y-%m-%dT%H:%MZ)"
    echo "# kernel $(uname -r), perf $("${perf}" version | awk '{print $3}')"
    echo "# perf_event_paranoid=$(cat /proc/sys/kernel/perf_event_paranoid)" \
        "kptr_restrict=$(cat /proc/sys/kernel/kptr_restrict)"
    echo "perf=${perf}"
    echo "hw_counters=${hw}"
    echo "sw_counters=${sw}"
    echo "sample_event=${event}"
    echo "kernel_samples=${kernel_samples}"
    echo "kernel_symbols=${kernel_symbols}"
    echo "fp_callgraph=${fp}"
} >"${output}"
cat "${output}"
if [[ "${hw}" == no ]]; then
    echo
    echo "Hardware counter result (perf stat):"
    grep -E 'cycles|instructions|cache-misses|branch-misses' "${work}/hw.csv" | sed 's/^/  /'
fi
