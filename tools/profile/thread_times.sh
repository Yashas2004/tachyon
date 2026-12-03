#!/usr/bin/env bash
# Per-thread user and kernel CPU time, and context switches, of a running
# process over an interval. Needs no privileges and no perf, so it is a
# cross-check on what sampling says about kernel time.
#
#   tools/profile/thread_times.sh PID [SECONDS]      (default 5)
#
# Reads utime/stime (fields 14 and 15 of /proc/PID/task/TID/stat, in clock
# ticks) and voluntary/nonvoluntary_ctxt_switches from .../status, before
# and after. Clock ticks are 10 ms (USER_HZ=100) and the kernel attributes
# each tick to user or kernel by where it lands, so shares are estimates:
# use intervals of several seconds.

set -euo pipefail

pid="${1:?usage: thread_times.sh PID [SECONDS]}"
seconds="${2:-5}"
hz="$(getconf CLK_TCK)"

snapshot() {
    for task in /proc/"${pid}"/task/*; do
        tid="${task##*/}"
        [[ -r "${task}/stat" ]] || continue
        # comm may contain spaces; it ends at the last ')'.
        stat="$(cat "${task}/stat" 2>/dev/null)" || continue
        comm="${stat#*(}"
        comm="${comm%)*}"
        rest="${stat##*) }"
        read -r -a fields <<<"${rest}"
        # rest starts at field 3 (state), so utime (14) is index 11.
        utime="${fields[11]}"
        stime="${fields[12]}"
        vol="$(awk '/^voluntary_ctxt_switches/ {print $2}' "${task}/status" 2>/dev/null)"
        invol="$(awk '/^nonvoluntary_ctxt_switches/ {print $2}' "${task}/status" 2>/dev/null)"
        echo "${tid} ${comm// /_} ${utime} ${stime} ${vol:-0} ${invol:-0}"
    done
}

before="$(snapshot)"
sleep "${seconds}"
after="$(snapshot)"

echo "pid ${pid}, ${seconds} s, ${hz} ticks/s"
printf '%-8s %-16s %8s %8s %7s %7s %10s %10s\n' tid thread user_s kern_s user% kern% vol_cs invol_cs
join <(sort <<<"${before}") <(sort <<<"${after}") | awk -v hz="${hz}" -v s="${seconds}" '
{
    # tid comm u0 s0 v0 i0 comm u1 s1 v1 i1
    du = ($8 - $3) / hz; dk = ($9 - $4) / hz
    printf "%-8s %-16s %8.2f %8.2f %6.1f%% %6.1f%% %10d %10d\n", $1, $2, du, dk,
           100 * du / s, 100 * dk / s, $10 - $5, $11 - $6
}'
