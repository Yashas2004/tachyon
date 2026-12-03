#!/usr/bin/env bash
# Builds perf for the running WSL2 kernel and installs it to ~/.local/bin.
#
#   tools/profile/build_perf.sh
#
# WSL2 kernels are Microsoft builds, so Ubuntu's linux-tools packages do
# not match them. perf lives in the kernel tree (tools/perf), so this
# clones microsoft/WSL2-Linux-Kernel at the tag matching `uname -r`
# (shallow, into ~/.cache/tachyon/wsl-kernel) and builds only tools/perf.
# Nothing is installed system-wide and this script never runs sudo: if
# build dependencies are missing it prints the apt command and stops.
#
# Python and Perl scripting support are left out (NO_LIBPYTHON, NO_LIBPERL):
# the flame graph scripts use `perf script` output, not perf's embedded
# interpreters.

set -euo pipefail

cache="${HOME}/.cache/tachyon"
src="${cache}/wsl-kernel"
out="${cache}/perf-build"
prefix="${HOME}/.local"

version="$(uname -r | cut -d- -f1)"
tag="linux-msft-wsl-${version}"

case "$(uname -r)" in
    *microsoft*) ;;
    *)
        echo "build_perf.sh: $(uname -r) is not a WSL2 kernel; install your" >&2
        echo "distribution's linux-tools package instead." >&2
        exit 1
        ;;
esac

# What perf's build needs for the features used here: ELF symbols and DWARF
# (libelf, libdw), tracepoints (libtraceevent), the TUI (slang), demangling
# and disassembly (binutils, libiberty), compressed kernel modules (zstd).
deps=(build-essential flex bison pkg-config libelf-dev libdw-dev libtraceevent-dev
      libunwind-dev libslang2-dev libcap-dev libnuma-dev libzstd-dev libssl-dev
      binutils-dev libiberty-dev)
missing=()
for dep in "${deps[@]}"; do
    if ! dpkg -s "${dep}" >/dev/null 2>&1; then
        missing+=("${dep}")
    fi
done
if ((${#missing[@]} > 0)); then
    echo "Missing build dependencies. Install them, then re-run this script:"
    echo
    echo "    sudo apt-get install -y ${missing[*]}"
    exit 2
fi

if ! git ls-remote --exit-code --tags https://github.com/microsoft/WSL2-Linux-Kernel \
        "refs/tags/${tag}" >/dev/null; then
    echo "build_perf.sh: no tag ${tag} in microsoft/WSL2-Linux-Kernel" >&2
    exit 1
fi

mkdir -p "${cache}"
if [[ -d "${src}/.git" ]] && [[ "$(git -C "${src}" describe --tags 2>/dev/null)" == "${tag}" ]]; then
    echo "Using existing checkout of ${tag} in ${src}"
else
    rm -rf "${src}"
    echo "Cloning ${tag} (shallow) into ${src}"
    git clone --depth 1 --branch "${tag}" https://github.com/microsoft/WSL2-Linux-Kernel "${src}"
fi

mkdir -p "${out}"
make -C "${src}/tools/perf" O="${out}" prefix="${prefix}" \
    NO_LIBPYTHON=1 NO_LIBPERL=1 -j"$(nproc)" install-bin

echo
"${prefix}/bin/perf" version --build-options
case ":${PATH}:" in
    *":${prefix}/bin:"*) ;;
    *) echo "note: ${prefix}/bin is not on PATH" ;;
esac
