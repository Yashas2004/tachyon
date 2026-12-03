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
#   --cpus LIST        server CPUs, passed to its --cpus [2,4]: I/O and book;
#                      servers before Phase 7 took three (gateway, book,
#                      publisher), e.g. --cpus 2,4,6; with --shards N, N I/O
#                      CPUs then the book's, e.g. --shards 2 --cpus 2,6,4
#   --shards N         server I/O shards, passed to its --shards only when
#                      given (servers before Phase 7b have no such option)
#   --client-cpus LIST client CPUs, one per process [10,12,14,8]
#   --build DIR        build tree with tachyon_server [build/release]
#   --client DIR       build tree with tachyon_loadclient [same as --build]
#
# Columns: rate, rep, p50_us, p99_us (worst of the client processes),
# client loop iterations / send() / recv() calls per command, server
# frames per data recv, publisher reports per send, and voluntary context
# switches per second of each server thread: gateway, publisher (servers
# before Phase 7), I/O (from Phase 7: the sum over every I/O thread when
# the server has several shards) and book, empty when the server has no
# such thread; then each I/O thread's own count as name=value pairs
# separated by spaces. A thread that busy-polls should have none; each one
# is a sleep in the kernel.

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
reps=5
connections=1
clients=1
seconds=2
cpus=2,4
client_cpus=10,12,14,8
build="${repo}/build/release"
client=""
shards=""
rates=()
while [[ $# -gt 0 ]]; do
    case "$1" in
        --reps) reps="$2"; shift ;;
        --connections) connections="$2"; shift ;;
        --clients) clients="$2"; shift ;;
        --seconds) seconds="$2"; shift ;;
        --cpus) cpus="$2"; shift ;;
        --shards) shards="$2"; shift ;;
        --client-cpus) client_cpus="$2"; shift ;;
        --build) build="$2"; shift ;;
        --client) client="$2"; shift ;;
        -*) echo "sweep.sh: unknown option $1" >&2; exit 2 ;;
        *) rates+=("$1") ;;
    esac
    shift
done
[[ ${#rates[@]} -gt 0 ]] || { sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2; }
[[ -n "${client}" ]] || client="${build}"
IFS=, read -r -a client_cpu <<<"${client_cpus}"

work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT

# Voluntary context switches of the server thread named $2, or nothing if
# the server has no such thread.
vol_cs() {
    for task in /proc/"$1"/task/*; do
        if [[ "$(cat "${task}/comm" 2>/dev/null)" == "$2" ]]; then
            awk '/^voluntary_ctxt_switches/ {print $2}' "${task}/status"
            return
        fi
    done
}

# name=count for each I/O thread (tachyon-io, or tachyon-io0, -io1, ...).
io_threads_cs() {
    for task in /proc/"$1"/task/*; do
        local name
        name="$(cat "${task}/comm" 2>/dev/null)" || continue
        [[ "${name}" == tachyon-io* ]] || continue
        echo "${name}=$(awk '/^voluntary_ctxt_switches/ {print $2}' "${task}/status")"
    done
}

server_args=(--port 0 --cpus "${cpus}")
[[ -n "${shards}" ]] && server_args+=(--shards "${shards}")

echo "rate,rep,p50_us,p99_us,loops_per_cmd,sends_per_cmd,recvs_per_cmd,frames_per_recv,reports_per_send,gw_vol_cs_per_s,pub_vol_cs_per_s,io_vol_cs_per_s,book_vol_cs_per_s,io_threads_vol_cs_per_s"
for rate in "${rates[@]}"; do
    for rep in $(seq "${reps}"); do
        "${build}/net/tachyon_server" "${server_args[@]}" >"${work}/server.txt" 2>&1 &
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
            "${client}/tools/loadclient/tachyon_loadclient" --port "${port}" --csv \
                --connections "${connections}" --rate "${per_client}" --count "${count}" \
                --seed $((k + 1)) --cpu "${client_cpu[k]}" >"${work}/client.${k}.csv" 2>&1 &
            pids+=($!)
        done
        for pid in "${pids[@]}"; do
            wait "${pid}" || true
        done
        gw_cs="$(vol_cs "${server}" tachyon-gw)"
        pub_cs="$(vol_cs "${server}" tachyon-pub)"
        io_each="$(io_threads_cs "${server}")"
        io_cs="$(awk -F= '{sum += $2; n++} END {if (n > 0) print sum}' <<<"${io_each}")"
        io_detail="$(awk -F= -v s="${seconds}" \
            '{printf "%s%s=%.0f", (NR > 1 ? " " : ""), $1, $2 / s}' <<<"${io_each}")"
        book_cs="$(vol_cs "${server}" tachyon-book)"
        kill -INT "${server}"
        wait "${server}" || true
        # Client CSV: conns,rate,commands,cmd/s,p50,p99,p99.9,max,blocked_ms,eagain,p99.99,
        #             loops,send_calls,recv_calls,recv_empty
        cat "${work}"/client.*.csv | awk -F, -v rate="${rate}" -v rep="${rep}" \
            -v frames="$(grep -o '[0-9.]* frames per data recv' "${work}/server.txt" | awk '{print $1}')" \
            -v reports="$(awk '/^publisher reports/ {print $3}' "${work}/server.txt")" \
            -v sends="$(grep '^publisher reports' "${work}/server.txt" | grep -o 'in [0-9]* sends' | awk '{print $2}')" \
            -v gw="${gw_cs}" -v pub="${pub_cs}" -v io="${io_cs}" -v book="${book_cs}" \
            -v io_detail="${io_detail}" \
            -v secs="${seconds}" '
            function per_s(v) { return v == "" ? "" : sprintf("%.0f", v / secs) }
            NF >= 15 {
                cmds += $3; p50 += $5; n++; if ($6 > p99) p99 = $6
                loops += $12; send += $13; recv += $14
            }
            END {
                if (n == 0) { printf "%s,%s,,,,,,,,,,,,\n", rate, rep; exit }
                printf "%s,%s,%.2f,%.2f,%.2f,%.2f,%.2f,%s,%.2f,%s,%s,%s,%s,%s\n", rate, rep, p50 / n, p99,
                       loops / cmds, send / cmds, recv / cmds, frames,
                       (sends > 0 ? reports / sends : 0), per_s(gw), per_s(pub), per_s(io), per_s(book),
                       io_detail
            }'
    done
done
