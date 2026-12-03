#!/usr/bin/env bash
# Latency and batching against offered rate: one server run per point,
# printed as CSV.
#
#   tools/profile/sweep.sh [options] RATE...
#
# Options (defaults in brackets):
#   --reps N           runs per rate [5]
#   --connections N    connections per client process [1]
#   --clients K        client processes, each sending RATE/K [1]
#   --seconds S        length of each run [2]
#   --cpus G,B,P       server CPUs [2,4,6]
#   --client-cpus LIST client CPUs, one per process [10,12,14,8]
#   --build DIR        build tree [build/release]
#
# Columns: rate, rep, p50_us, p99_us (worst of the client processes),
# client loop iterations / send() / recv() calls per command, server
# frames per data recv, publisher reports per send, and voluntary context
# switches per second of the gateway and publisher threads (a thread that
# busy-polls should have none; each one is a sleep in the kernel).

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
reps=5
connections=1
clients=1
seconds=2
cpus=2,4,6
client_cpus=10,12,14,8
build="${repo}/build/release"
rates=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --reps) reps="$2"; shift ;;
        --connections) connections="$2"; shift ;;
        --clients) clients="$2"; shift ;;
        --seconds) seconds="$2"; shift ;;
        --cpus) cpus="$2"; shift ;;
        --client-cpus) client_cpus="$2"; shift ;;
        --build) build="$2"; shift ;;
        -*) echo "sweep.sh: unknown option $1" >&2; exit 2 ;;
        *) rates+=("$1") ;;
    esac
    shift
done
[[ ${#rates[@]} -gt 0 ]] || { sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
IFS=, read -r -a client_cpu <<<"${client_cpus}"

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

# Voluntary context switches of the server thread named $2.
vol_cs() {
    for task in /proc/"$1"/task/*; do
        if [[ "$(cat "${task}/comm" 2>/dev/null)" == "$2" ]]; then
            awk '/^voluntary_ctxt_switches/ {print $2}' "${task}/status"
            return
        fi
    done
    echo 0
}

echo "rate,rep,p50_us,p99_us,loops_per_cmd,sends_per_cmd,recvs_per_cmd,frames_per_recv,reports_per_send,gw_vol_cs_per_s,pub_vol_cs_per_s"
for rate in "${rates[@]}"; do
    for rep in $(seq "${reps}"); do
        "${build}/net/tachyon_server" --port 0 --cpus "${cpus}" >"${work}/server.txt" 2>&1 &
        server=$!
        port=""
        for _ in $(seq 100); do
            port="$(grep -o 'listening on port [0-9]*' "${work}/server.txt" | awk '{print $4}')" || true
            [[ -n "${port}" ]] && break
            sleep 0.05
        done
        per_client=$((rate / clients))
        count=$((per_client * seconds))
        pids=()
        for k in $(seq 0 $((clients - 1))); do
            "${build}/tools/loadclient/tachyon_loadclient" --port "${port}" --csv \
                --connections "${connections}" --rate "${per_client}" --count "${count}" \
                --seed $((k + 1)) --cpu "${client_cpu[k]}" >"${work}/client.${k}.csv" 2>&1 &
            pids+=($!)
        done
        for pid in "${pids[@]}"; do
            wait "${pid}" || true
        done
        gw_cs="$(vol_cs "${server}" tachyon-gw)"
        pub_cs="$(vol_cs "${server}" tachyon-pub)"
        kill -INT "${server}"
        wait "${server}" || true
        # Client CSV: conns,rate,commands,cmd/s,p50,p99,p99.9,max,blocked_ms,eagain,p99.99,
        #             loops,send_calls,recv_calls,recv_empty
        cat "${work}"/client.*.csv | awk -F, -v rate="${rate}" -v rep="${rep}" \
            -v frames="$(grep -o '[0-9.]* frames per data recv' "${work}/server.txt" | awk '{print $1}')" \
            -v reports="$(awk '/^publisher reports/ {print $3}' "${work}/server.txt")" \
            -v sends="$(grep -o 'in [0-9]* sends' "${work}/server.txt" | awk '{print $2}')" \
            -v gw="${gw_cs}" -v pub="${pub_cs}" -v secs="${seconds}" '
            NF >= 15 {
                cmds += $3; p50 += $5; n++; if ($6 > p99) p99 = $6
                loops += $12; send += $13; recv += $14
            }
            END {
                if (n == 0) { printf "%s,%s,,,,,,,,,\n", rate, rep; exit }
                printf "%s,%s,%.2f,%.2f,%.2f,%.2f,%.2f,%s,%.2f,%.0f,%.0f\n", rate, rep, p50 / n, p99,
                       loops / cmds, send / cmds, recv / cmds, frames,
                       (sends > 0 ? reports / sends : 0), gw / secs, pub / secs
            }'
    done
done
