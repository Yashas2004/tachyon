#!/usr/bin/env bash
# Runs tachyon_server under tachyon_loadclient and measures both while the
# load runs: per-thread user/kernel time always, plus optionally a
# flame graph and counter statistics.
#
#   tools/profile/server_profile.sh NAME [options]
#
# Options (defaults in brackets):
#   --connections N    load client connections [1]
#   --rate R           commands/s, 0 = unpaced (saturation) [100000]
#   --count C          commands to send [rate x 6 s, or 4M unpaced]
#   --cpus LIST        server CPUs, passed to its --cpus [2,4]: I/O and book
#                      (servers before Phase 7: gateway, book, publisher;
#                      with --shards N: N I/O CPUs, then the book's)
#   --shards N         server I/O shards, passed to its --shards only when
#                      given (servers before Phase 7b have no such option)
#   --clients K        load client processes, sharing the connections, the
#                      rate and the commands evenly [1]
#   --client-cpu C     load client CPU, for one process [10]
#   --client-cpus LIST load client CPUs, one per process [10,14,12,8]
#   --warmup S         seconds before measuring [1]
#   --duration S       seconds measured [3]
#   --flame            record a flame graph of both processes (per thread)
#   --stat             perf stat both processes (software counters on WSL2)
#   --switches         record every context switch with the stack that went
#                      to sleep, as NAME.switches.svg (+ per thread)
#   --build DIR        build tree with the binaries [build/profile]
#   --out DIR          output directory [build/profile/profiles]
#
# Writes NAME.server.txt and NAME.client.txt (each program's own output,
# with its counters), NAME.times.txt (thread_times.sh for both), and with
# --flame NAME.svg, NAME.<thread>.svg, NAME.breakdown.txt; with --stat
# NAME.stat.txt. The default CPUs put every thread on its own physical
# core (16 vCPUs = 8 cores x 2 here), away from CPU 0.

set -euo pipefail

repo="$(cd "$(dirname "$0")/../.." && pwd)"
here="${repo}/tools/profile"

name="${1:?usage: server_profile.sh NAME [options]}"
shift
connections=1
rate=100000
count=""
cpus=2,4
shards=""
clients=1
client_cpus=10,14,12,8
warmup=1
duration=3
flame=no
stat=no
switches=no
build="${repo}/build/profile"
out="${repo}/build/profile/profiles"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --connections) connections="$2"; shift ;;
        --rate) rate="$2"; shift ;;
        --count) count="$2"; shift ;;
        --cpus) cpus="$2"; shift ;;
        --shards) shards="$2"; shift ;;
        --clients) clients="$2"; shift ;;
        --client-cpu) client_cpus="$2"; shift ;;
        --client-cpus) client_cpus="$2"; shift ;;
        --warmup) warmup="$2"; shift ;;
        --duration) duration="$2"; shift ;;
        --flame) flame=yes ;;
        --stat) stat=yes ;;
        --switches) switches=yes ;;
        --build) build="$2"; shift ;;
        --out) out="$2"; shift ;;
        *) echo "server_profile.sh: unknown option $1" >&2; exit 2 ;;
    esac
    shift
done
if [[ -z "${count}" ]]; then
    if [[ "${rate}" == 0 ]]; then count=4000000; else count=$((rate * 6)); fi
fi
mkdir -p "${out}"
IFS=, read -r -a client_cpu <<<"${client_cpus}"

server_pid=""
client_pids=()
cleanup() {
    for pid in "${client_pids[@]}"; do
        kill "${pid}" 2>/dev/null || true
    done
    [[ -n "${server_pid}" ]] && kill -INT "${server_pid}" 2>/dev/null || true
}
trap cleanup EXIT

server_args=(--port 0 --cpus "${cpus}")
[[ -n "${shards}" ]] && server_args+=(--shards "${shards}")
"${build}/net/tachyon_server" "${server_args[@]}" >"${out}/${name}.server.txt" 2>&1 &
server_pid=$!
port=""
for _ in $(seq 100); do
    port="$(grep -o 'listening on port [0-9]*' "${out}/${name}.server.txt" | awk '{print $4}')" || true
    [[ -n "${port}" ]] && break
    sleep 0.05
done
[[ -n "${port}" ]] || { echo "server did not start" >&2; cat "${out}/${name}.server.txt" >&2; exit 1; }

# With several processes, client 0's output is NAME.client.txt and client
# k's NAME.client.k.txt; thread times are client 0's.
for k in $(seq 0 $((clients - 1))); do
    suffix=""
    [[ ${k} -gt 0 ]] && suffix=".${k}"
    "${build}/tools/loadclient/tachyon_loadclient" --port "${port}" \
        --connections $((connections / clients)) --rate $((rate / clients)) \
        --count $((count / clients)) --seed $((k + 1)) --cpu "${client_cpu[k]}" \
        >"${out}/${name}.client${suffix}.txt" 2>&1 &
    client_pids+=($!)
done
client_pid="${client_pids[0]}"
all_pids="${server_pid}"
for pid in "${client_pids[@]}"; do
    all_pids="${all_pids},${pid}"
done

sleep "${warmup}"
measurers=()
{
    echo "== server"
    "${here}/thread_times.sh" "${server_pid}" "${duration}"
} >"${out}/${name}.times.server" 2>&1 &
measurers+=($!)
{
    echo "== load client"
    "${here}/thread_times.sh" "${client_pid}" "${duration}"
} >"${out}/${name}.times.client" 2>&1 &
measurers+=($!)
if [[ "${flame}" == yes ]]; then
    "${here}/flamegraph.sh" "${name}" --threads --out "${out}" \
        --pid "${all_pids}" --duration "${duration}" >/dev/null 2>&1 &
    measurers+=($!)
fi
if [[ "${switches}" == yes ]]; then
    "${here}/flamegraph.sh" "${name}.switches" --threads --out "${out}" \
        --event context-switches --period 1 \
        --pid "${all_pids}" --duration "${duration}" >/dev/null 2>&1 &
    measurers+=($!)
fi
if [[ "${stat}" == yes ]]; then
    "${here}/stat.sh" --pid "${all_pids}" --duration "${duration}" \
        >"${out}/${name}.stat.txt" 2>&1 &
    measurers+=($!)
fi
for pid in "${measurers[@]}"; do
    wait "${pid}" || true
done
cat "${out}/${name}.times.server" "${out}/${name}.times.client" >"${out}/${name}.times.txt"
rm -f "${out}/${name}.times.server" "${out}/${name}.times.client"

for pid in "${client_pids[@]}"; do
    if ! kill -0 "${pid}" 2>/dev/null; then
        echo "warning: a load client finished before the measurement did" >&2
    fi
done
for pid in "${client_pids[@]}"; do
    wait "${pid}" || echo "warning: load client exited with $?" >&2
done
client_pids=()
kill -INT "${server_pid}"
wait "${server_pid}" || true
server_pid=""

echo "== ${name}: ${connections} connection(s) in ${clients} client(s), rate ${rate}, ${count} commands"
for file in "${out}/${name}".client*.txt; do
    tail -n +2 "${file}" | grep -E 'sent|p50|loop|backpressure' || true
done
grep -E 'frames|reads|recv sizes|publisher|book|^shard' "${out}/${name}.server.txt" || true
cat "${out}/${name}.times.txt"
[[ "${flame}" == yes ]] && echo "flame graph: ${out}/${name}.svg" && cat "${out}/${name}.breakdown.txt"
[[ "${stat}" == yes ]] && cat "${out}/${name}.stat.txt"
[[ "${switches}" == yes ]] && echo "context switches: ${out}/${name}.switches.svg" \
    && cat "${out}/${name}.switches.breakdown.txt"
exit 0
