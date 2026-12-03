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
#                      (servers before Phase 7: gateway, book, publisher)
#   --client-cpu C     load client CPU [10]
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
client_cpu=10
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
        --client-cpu) client_cpu="$2"; shift ;;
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

server_pid=""
client_pid=""
cleanup() {
    [[ -n "${client_pid}" ]] && kill "${client_pid}" 2>/dev/null || true
    [[ -n "${server_pid}" ]] && kill -INT "${server_pid}" 2>/dev/null || true
}
trap cleanup EXIT

"${build}/net/tachyon_server" --port 0 --cpus "${cpus}" >"${out}/${name}.server.txt" 2>&1 &
server_pid=$!
port=""
for _ in $(seq 100); do
    port="$(grep -o 'listening on port [0-9]*' "${out}/${name}.server.txt" | awk '{print $4}')" || true
    [[ -n "${port}" ]] && break
    sleep 0.05
done
[[ -n "${port}" ]] || { echo "server did not start" >&2; cat "${out}/${name}.server.txt" >&2; exit 1; }

"${build}/tools/loadclient/tachyon_loadclient" --port "${port}" --connections "${connections}" \
    --rate "${rate}" --count "${count}" --cpu "${client_cpu}" >"${out}/${name}.client.txt" 2>&1 &
client_pid=$!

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
        --pid "${server_pid},${client_pid}" --duration "${duration}" >/dev/null 2>&1 &
    measurers+=($!)
fi
if [[ "${switches}" == yes ]]; then
    "${here}/flamegraph.sh" "${name}.switches" --threads --out "${out}" \
        --event context-switches --period 1 \
        --pid "${server_pid},${client_pid}" --duration "${duration}" >/dev/null 2>&1 &
    measurers+=($!)
fi
if [[ "${stat}" == yes ]]; then
    "${here}/stat.sh" --pid "${server_pid},${client_pid}" --duration "${duration}" \
        >"${out}/${name}.stat.txt" 2>&1 &
    measurers+=($!)
fi
for pid in "${measurers[@]}"; do
    wait "${pid}" || true
done
cat "${out}/${name}.times.server" "${out}/${name}.times.client" >"${out}/${name}.times.txt"
rm -f "${out}/${name}.times.server" "${out}/${name}.times.client"

if ! kill -0 "${client_pid}" 2>/dev/null; then
    echo "warning: the load client finished before the measurement did" >&2
fi
wait "${client_pid}" || echo "warning: load client exited with $?" >&2
client_pid=""
kill -INT "${server_pid}"
wait "${server_pid}" || true
server_pid=""

echo "== ${name}: ${connections} connection(s), rate ${rate}, ${count} commands"
tail -n +2 "${out}/${name}.client.txt" | grep -E 'sent|p50|loop|backpressure' || true
grep -E 'frames|reads|recv sizes|publisher|book' "${out}/${name}.server.txt" || true
cat "${out}/${name}.times.txt"
[[ "${flame}" == yes ]] && echo "flame graph: ${out}/${name}.svg" && cat "${out}/${name}.breakdown.txt"
[[ "${stat}" == yes ]] && cat "${out}/${name}.stat.txt"
[[ "${switches}" == yes ]] && echo "context switches: ${out}/${name}.switches.svg" \
    && cat "${out}/${name}.switches.breakdown.txt"
exit 0
