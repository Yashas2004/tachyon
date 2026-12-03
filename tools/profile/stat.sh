#!/usr/bin/env bash
# Counter statistics for a command or a running process, per thread, with
# whatever counters this machine has (tools/profile/probe.sh).
#
#   tools/profile/stat.sh -- COMMAND [ARGS...]
#   tools/profile/stat.sh --pid PID --duration SECONDS
#
# With hardware counters: cycles, instructions (IPC), cache-misses,
# branch-misses. Without (WSL2 has no virtual PMU): task-clock,
# context-switches, cpu-migrations, page-faults. Divide by the operation
# count the program prints to get per-op numbers.

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
caps="${repo}/build/profile/capabilities.txt"
[[ -f "${caps}" ]] || "${repo}/tools/profile/probe.sh" "${caps}" >/dev/null
# shellcheck source=/dev/null
source <(grep -E '^[a-z_]+=' "${caps}")

events=task-clock,context-switches,cpu-migrations,page-faults
if [[ "${hw_counters}" == yes ]]; then
    events="${events},cycles,instructions,cache-misses,branch-misses"
fi

if [[ "${1:-}" == --pid ]]; then
    pid="${2:?--pid PID}"
    duration="${4:-5}"
    exec "${perf}" stat --per-thread -e "${events}" -p "${pid}" -- sleep "${duration}"
fi
[[ "${1:-}" == -- ]] && shift
[[ $# -gt 0 ]] || { sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
exec "${perf}" stat --per-thread -e "${events}" -- "$@"
