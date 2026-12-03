#!/usr/bin/env bash
# Prints the sudo commands that let perf sample the kernel, and the ones
# that undo it. Never runs sudo itself.
#
#   tools/profile/kernel_access.sh on     commands to enable
#   tools/profile/kernel_access.sh off    commands to restore the defaults
#   tools/profile/kernel_access.sh        current values
#
# perf_event_paranoid=-1 lets an unprivileged perf sample kernel code and
# other processes' threads; kptr_restrict=0 lets it read kernel symbol
# addresses, so kernel frames get names. Both are sysctls, not persisted:
# `wsl --shutdown` (or a reboot) restores the distribution defaults, which
# on Ubuntu 24.04 are 2 (on newer kernels, 4) and 1.

set -euo pipefail

paranoid="$(cat /proc/sys/kernel/perf_event_paranoid)"
kptr="$(cat /proc/sys/kernel/kptr_restrict)"
echo "now: kernel.perf_event_paranoid=${paranoid} kernel.kptr_restrict=${kptr}"

case "${1:-}" in
    on)
        echo "enable kernel sampling (until wsl --shutdown):"
        echo "    sudo sysctl kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0"
        ;;
    off)
        echo "restore the defaults:"
        echo "    sudo sysctl kernel.perf_event_paranoid=2 kernel.kptr_restrict=1"
        ;;
    "") ;;
    *)
        echo "usage: $0 [on|off]" >&2
        exit 2
        ;;
esac
