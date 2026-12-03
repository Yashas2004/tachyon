#!/usr/bin/env bash
# Records a CPU profile and renders flame graphs and a component breakdown.
#
#   tools/profile/flamegraph.sh NAME [options] -- COMMAND [ARGS...]
#   tools/profile/flamegraph.sh NAME [options] --pid PID --duration SECONDS
#
# Options:
#   --threads        also write one SVG per thread (pipeline threads name
#                    themselves tachyon-gw / -book / -pub; the server's,
#                    tachyon-io / -book)
#   --freq HZ        sampling frequency (default 4999: odd, so it does not
#                    lock step with periodic work)
#   --user-only      sample user space only (:u)
#   --event EV       sample on EV instead of the probed event; with
#                    --period 1 and EV=context-switches, every switch is
#                    recorded with the stack that went to sleep (works
#                    without root, unlike the sched tracepoints)
#   --period N       sample every N events instead of at --freq
#   --out DIR        where to write (default build/profile/profiles)
#
# Writes DIR/NAME.data (perf record), NAME.folded (stacks, inline frames
# expanded), NAME.svg (+ NAME.<thread>.svg with --threads) and
# NAME.breakdown.txt (tools/profile/breakdown.py).
#
# Adapts to build/profile/capabilities.txt (tools/profile/probe.sh, run
# here if missing): samples on cycles if the machine has hardware
# counters, else on cpu-clock; kernel frames only if kernel samples work.
# Build the binaries with the profile preset (frame pointers + -g): stacks
# are unwound with frame pointers, and inlined frames come from -g.
#
# FlameGraph (Brendan Gregg) is cloned to ~/.cache/tachyon/FlameGraph at
# the pinned commit below; only flamegraph.pl is used. Stack folding is
# tools/profile/stackcollapse_inline.py, which expands inlined frames.

set -euo pipefail

FLAMEGRAPH_COMMIT=41fee1f99f9276008b7cd112fca19dc3ea84ac32

repo="$(cd "$(dirname "$0")/../.." && pwd)"
here="${repo}/tools/profile"
caps="${repo}/build/profile/capabilities.txt"

usage() {
    sed -n '2,12p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

[[ $# -ge 1 ]] || usage
name="$1"
shift
threads=no
freq=4999
user_only=no
event_override=""
period=""
out="${repo}/build/profile/profiles"
pid=""
duration=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --threads) threads=yes ;;
        --freq) freq="$2"; shift ;;
        --user-only) user_only=yes ;;
        --event) event_override="$2"; shift ;;
        --period) period="$2"; shift ;;
        --out) out="$2"; shift ;;
        --pid) pid="$2"; shift ;;
        --duration) duration="$2"; shift ;;
        --) shift; break ;;
        *) usage ;;
    esac
    shift
done
if [[ -z "${pid}" && $# -eq 0 ]]; then
    usage
fi

[[ -f "${caps}" ]] || "${here}/probe.sh" "${caps}" >/dev/null
# shellcheck source=/dev/null
source <(grep -E '^[a-z_]+=' "${caps}")

event="${event_override:-${sample_event}}"
if [[ "${user_only}" == yes || "${kernel_samples}" != yes ]]; then
    event="${event}:u"
fi

flamegraph_dir="${HOME}/.cache/tachyon/FlameGraph"
if [[ ! -d "${flamegraph_dir}/.git" ]]; then
    mkdir -p "$(dirname "${flamegraph_dir}")"
    git clone --quiet https://github.com/brendangregg/FlameGraph "${flamegraph_dir}"
fi
if [[ "$(git -C "${flamegraph_dir}" rev-parse HEAD)" != "${FLAMEGRAPH_COMMIT}" ]]; then
    git -C "${flamegraph_dir}" fetch --quiet origin
    git -C "${flamegraph_dir}" checkout --quiet "${FLAMEGRAPH_COMMIT}"
fi
[[ "$(git -C "${flamegraph_dir}" rev-parse HEAD)" == "${FLAMEGRAPH_COMMIT}" ]] || {
    echo "flamegraph.sh: FlameGraph is not at ${FLAMEGRAPH_COMMIT}" >&2
    exit 1
}

mkdir -p "${out}"
data="${out}/${name}.data"
rate=(-F "${freq}")
rate_label="${freq} Hz"
if [[ -n "${period}" ]]; then
    rate=(-c "${period}")
    rate_label="every ${period}"
fi
record=("${perf}" record -q -e "${event}" "${rate[@]}" --call-graph fp -o "${data}")
if [[ -n "${pid}" ]]; then
    "${record[@]}" -p "${pid}" -- sleep "${duration:-10}"
else
    "${record[@]}" -- "$@"
fi

"${perf}" script --show-mmap-events -F comm,pid,tid,ip,sym,dso -i "${data}" 2>/dev/null \
    | python3 "${here}/stackcollapse_inline.py" >"${out}/${name}.folded"

render() {  # folded-input svg title
    perl "${flamegraph_dir}/flamegraph.pl" --colors=java --hash --width 1600 \
        --countname samples --title "$3" --subtitle "${event}, ${rate_label}, $(uname -r)" \
        "$1" >"$2"
}
render "${out}/${name}.folded" "${out}/${name}.svg" "${name}"
if [[ "${threads}" == yes ]]; then
    cut -d';' -f1 "${out}/${name}.folded" | sort -u | while read -r thread; do
        safe="${thread//[^A-Za-z0-9_.-]/_}"
        grep -F "${thread};" "${out}/${name}.folded" | grep "^${thread};" \
            >"${out}/${name}.${safe}.folded" || true
        if [[ -s "${out}/${name}.${safe}.folded" ]]; then
            render "${out}/${name}.${safe}.folded" "${out}/${name}.${safe}.svg" "${name}: ${thread}"
        fi
        rm -f "${out}/${name}.${safe}.folded"
    done
fi
python3 "${here}/breakdown.py" "${out}/${name}.folded" >"${out}/${name}.breakdown.txt"

echo "wrote ${out}/${name}.svg$([[ "${threads}" == yes ]] && echo " (+ per thread)")"
cat "${out}/${name}.breakdown.txt"
