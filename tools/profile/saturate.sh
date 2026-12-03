#!/usr/bin/env bash
# Saturation: one unpaced load client against tachyon_server, per
# connection count, printed as CSV.
#
#   tools/profile/saturate.sh [options] CONNECTIONS...
#
# Options (defaults in brackets):
#   --reps N           runs per connection count [5]
#   --count C          commands per run [4000000]
#   --cpus LIST        server CPUs, passed to --cpus [server default]
#   --client-cpu C     load client CPU [10]
#   --build DIR        build tree with tachyon_server [build/release]
#   --client DIR       build tree with tachyon_loadclient [same as --build]
#
# Columns: connections, rep, commands/s, p50_us, p99_us, reports per
# send(), client EAGAIN count, and the voluntary context switches per
# second of every server thread named tachyon-*, as name=value pairs
# separated by spaces (the thread set differs between server versions).

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
reps=5
count=4000000
cpus=""
client_cpu=10
build="${repo}/build/release"
client=""
conns=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --reps) reps="$2"; shift ;;
        --count) count="$2"; shift ;;
        --cpus) cpus="$2"; shift ;;
        --client-cpu) client_cpu="$2"; shift ;;
        --build) build="$2"; shift ;;
        --client) client="$2"; shift ;;
        -*) echo "saturate.sh: unknown option $1" >&2; exit 2 ;;
        *) conns+=("$1") ;;
    esac
    shift
done
[[ ${#conns[@]} -gt 0 ]] || { sed -n '2,18p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
[[ -n "${client}" ]] || client="${build}"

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
        "${client}/tools/loadclient/tachyon_loadclient" --port "${port}" --csv \
            --connections "${n}" --rate 0 --count "${count}" --seed 1 \
            --cpu "${client_cpu}" >"${work}/client.csv" 2>&1 || true
        end_ns="$(date +%s%N)"
        after="$(thread_cs "${server}")"
        kill -INT "${server}"
        wait "${server}" || true
        secs="$(awk -v a="${start_ns}" -v b="${end_ns}" 'BEGIN {print (b - a) / 1e9}')"
        cs="$(join -t= <(sort <<<"${before}") <(sort <<<"${after}") |
            awk -F= -v s="${secs}" '{printf "%s%s=%.0f", (NR > 1 ? " " : ""), $1, ($3 - $2) / s}')"
        reports="$(awk '/^publisher reports/ {print $3}' "${work}/server.txt")"
        sends="$(grep -o 'in [0-9]* sends' "${work}/server.txt" | awk '{print $2}')"
        # Client CSV: conns,rate,commands,cmd/s,p50,p99,p99.9,max,blocked_ms,eagain,...
        awk -F, -v n="${n}" -v rep="${rep}" -v reports="${reports:-0}" -v sends="${sends:-0}" \
            -v cs="${cs}" '
            NF >= 15 {
                printf "%s,%s,%.0f,%.2f,%.2f,%.2f,%s,%s\n", n, rep, $4, $5, $6,
                       (sends > 0 ? reports / sends : 0), $10, cs
                found = 1
            }
            END { if (!found) printf "%s,%s,,,,,,%s\n", n, rep, cs }' "${work}/client.csv"
    done
done
