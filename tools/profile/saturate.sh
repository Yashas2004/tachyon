#!/usr/bin/env bash
# Saturation: unpaced load clients against tachyon_server, per connection
# count, printed as CSV.
#
#   tools/profile/saturate.sh [options] CONNECTIONS...
#
# Options (defaults in brackets):
#   --reps N           runs per connection count [5]
#   --count C          commands per run [4000000]
#   --cpus LIST        server CPUs, passed to --cpus [server default]
#   --shards N         server I/O shards, passed to its --shards only when
#                      given (servers before Phase 7b have no such option)
#   --clients K        client processes, sharing the connections and the
#                      commands evenly [1]: one process tops out at ~0.6M
#                      commands/s on 64 connections
#   --client-cpu C     load client CPU, for one process [10]
#   --client-cpus LIST client CPUs, one per process [10,14,12,8]
#   --build DIR        build tree with tachyon_server [build/release]
#   --client DIR       build tree with tachyon_loadclient [same as --build]
#
# Columns: connections, rep, commands/s (all processes' commands over the
# longest one's sending time), p50_us (mean of the processes'), p99_us
# (worst), reports per send(), client EAGAIN count (summed), and the
# voluntary context switches per second of every server thread named
# tachyon-*, as name=value pairs separated by spaces (the thread set
# differs between server versions).

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
reps=5
count=4000000
cpus=""
shards=""
clients=1
client_cpus=10,14,12,8
build="${repo}/build/release"
client=""
conns=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --reps) reps="$2"; shift ;;
        --count) count="$2"; shift ;;
        --cpus) cpus="$2"; shift ;;
        --shards) shards="$2"; shift ;;
        --clients) clients="$2"; shift ;;
        --client-cpu) client_cpus="$2"; shift ;;
        --client-cpus) client_cpus="$2"; shift ;;
        --build) build="$2"; shift ;;
        --client) client="$2"; shift ;;
        -*) echo "saturate.sh: unknown option $1" >&2; exit 2 ;;
        *) conns+=("$1") ;;
    esac
    shift
done
[[ ${#conns[@]} -gt 0 ]] || { sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
[[ -n "${client}" ]] || client="${build}"
IFS=, read -r -a client_cpu <<<"${client_cpus}"

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

# name=count for every tachyon-* thread of process $1.
thread_cs() {
    for task in /proc/"$1"/task/*; do
        local name
        name="$(cat "${task}/comm" 2>/dev/null)" || continue
        [[ "${name}" == tachyon-* ]] || continue
        echo "${name}=$(awk '/^voluntary_ctxt_switches/ {print $2}' "${task}/status")"
    done
}

echo "connections,rep,cmd_per_s,p50_us,p99_us,reports_per_send,client_eagain,vol_cs_per_s"
for n in "${conns[@]}"; do
    for rep in $(seq "${reps}"); do
        server_args=(--port 0)
        [[ -n "${cpus}" ]] && server_args+=(--cpus "${cpus}")
        [[ -n "${shards}" ]] && server_args+=(--shards "${shards}")
        "${build}/net/tachyon_server" "${server_args[@]}" >"${work}/server.txt" 2>&1 &
        server=$!
        port=""
        for _ in $(seq 100); do
            port="$(grep -o 'listening on port [0-9]*' "${work}/server.txt" | awk '{print $4}')" || true
            [[ -n "${port}" ]] && break
            sleep 0.05
        done
        [[ -n "${port}" ]] || { echo "server did not start" >&2; cat "${work}/server.txt" >&2; exit 1; }
        before="$(thread_cs "${server}")"
        start_ns="$(date +%s%N)"
        rm -f "${work}"/client.*.csv
        pids=()
        for k in $(seq 0 $((clients - 1))); do
            "${client}/tools/loadclient/tachyon_loadclient" --port "${port}" --csv \
                --connections $((n / clients)) --rate 0 --count $((count / clients)) \
                --seed $((k + 1)) --cpu "${client_cpu[k]}" >"${work}/client.${k}.csv" 2>&1 &
            pids+=($!)
        done
        for pid in "${pids[@]}"; do
            wait "${pid}" || true
        done
        end_ns="$(date +%s%N)"
        after="$(thread_cs "${server}")"
        kill -INT "${server}"
        wait "${server}" || true
        secs="$(awk -v a="${start_ns}" -v b="${end_ns}" 'BEGIN {print (b - a) / 1e9}')"
        cs="$(join -t= <(sort <<<"${before}") <(sort <<<"${after}") |
            awk -F= -v s="${secs}" '{printf "%s%s=%.0f", (NR > 1 ? " " : ""), $1, ($3 - $2) / s}')"
        reports="$(awk '/^publisher reports/ {print $3}' "${work}/server.txt")"
        sends="$(grep '^publisher reports' "${work}/server.txt" | grep -o 'in [0-9]* sends' | awk '{print $2}')"
        # Client CSV: conns,rate,commands,cmd/s,p50,p99,p99.9,max,blocked_ms,eagain,...
        # With one process this prints its own cmd/s, p50 and p99.
        cat "${work}"/client.*.csv | awk -F, -v n="${n}" -v rep="${rep}" \
            -v reports="${reports:-0}" -v sends="${sends:-0}" -v cs="${cs}" '
            NF >= 15 && $4 > 0 {
                cmds += $3; if ($3 / $4 > longest) longest = $3 / $4
                p50 += $5; k++; if ($6 > p99) p99 = $6; eagain += $10
            }
            END {
                if (k == 0) { printf "%s,%s,,,,,,%s\n", n, rep, cs; exit }
                printf "%s,%s,%.0f,%.2f,%.2f,%.2f,%s,%s\n", n, rep, cmds / longest, p50 / k, p99,
                       (sends > 0 ? reports / sends : 0), eagain, cs
            }'
    done
done
