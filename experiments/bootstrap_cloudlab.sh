#!/usr/bin/env bash
set -euo pipefail

fail() {
    printf 'Dependency setup: %s\n' "$*" >&2
    exit 1
}

apt_updated=false
apt_update() {
    if "$apt_updated"; then
        return
    fi
    command -v apt-get >/dev/null || fail "missing dependencies require an Ubuntu or Debian image with apt-get"
    apt_root=()
    if [[ $(id -u) != 0 ]]; then
        command -v sudo >/dev/null || fail "installing missing packages requires root or noninteractive sudo"
        apt_root=(sudo -n)
    fi
    "${apt_root[@]}" apt-get -o Acquire::Retries=3 -o DPkg::Lock::Timeout=60 update ||
        fail "apt update failed; check package repositories, connectivity, and sudo access"
    apt_updated=true
}

apt_install() {
    if (( $# == 0 )); then
        return
    fi
    printf 'Installing packages: %s\n' "$*" >&2
    apt_update
    "${apt_root[@]}" env DEBIAN_FRONTEND=noninteractive apt-get \
        -o Acquire::Retries=3 -o DPkg::Lock::Timeout=60 install -y --no-install-recommends "$@"
}

python_ok() {
    python3 -c 'import sys; raise SystemExit(sys.version_info < (3, 8))' >/dev/null 2>&1
}

cmake_ok() {
    local version
    version=$(cmake --version 2>/dev/null) || return 1
    [[ $version =~ cmake\ version\ ([0-9]+)\.([0-9]+) ]] || return 1
    (( BASH_REMATCH[1] > 3 || (BASH_REMATCH[1] == 3 && BASH_REMATCH[2] >= 16) ))
}

find_compiler() {
    local name path
    # Prefer GCC 10 when present, as on the original CloudLab image.
    for name in "$@" g++-10 c++ g++; do
        path=$(command -v "$name") || continue
        if "$path" -std=c++2a -x c++ -fsyntax-only - >/dev/null 2>&1 <<'CPP'
#include <atomic>
#include <map>
#include <span>
#include <string>
int main() {
    int word = 0;
    return std::atomic_ref<int>(word).load() + std::map<int, int>().contains(0)
        + std::span<int>(&word, 1).size() + std::string().starts_with("");
}
CPP
        then
            printf '%s\n' "$path"
            return
        fi
    done
    return 1
}

verbs_ok() {
    # Check headers and linker input, independently of the NIC state.
    local dir rc=0
    dir=$(mktemp -d)
    "$1" -x c++ - -o "$dir/check" -libverbs >/dev/null 2>&1 <<'CPP' || rc=$?
#include <infiniband/verbs.h>
int main() { return ibv_get_device_list(nullptr) == nullptr; }
CPP
    rm -f "$dir/check"
    rmdir "$dir"
    return "$rc"
}

plot_python() {
    local python
    for python in "$1" /usr/bin/python3; do
        if MPLBACKEND=Agg "$python" -c 'import matplotlib.pyplot; import numpy' >/dev/null 2>&1; then
            printf '%s\n' "$python"
            return
        fi
    done
    return 1
}

setup_node() {
    local mode=$1 compiler package
    local missing=()
    command -v rsync >/dev/null || missing+=(rsync)
    command -v prlimit >/dev/null || missing+=(util-linux)
    python_ok || missing+=(python3)
    if [[ $mode == --build ]]; then
        cmake_ok || missing+=(cmake)
        if ! command -v make >/dev/null || ! { command -v c++ || command -v g++-10; } >/dev/null; then
            missing+=(build-essential)
        fi
    fi
    apt_install "${missing[@]}"
    command -v rsync >/dev/null || fail "rsync is still unavailable"
    command -v prlimit >/dev/null || fail "prlimit is still unavailable"
    python_ok || fail "Python 3.8 or later is required"
    if [[ $mode != --build ]]; then
        return
    fi
    cmake_ok || fail "CMake 3.16 or later is required"
    command -v make >/dev/null || fail "make is still unavailable"

    if ! compiler=$(find_compiler); then
        apt_update
        for package in g++-10 g++-11 g++-12 g++-13 g++-14 g++-15; do
            if apt-cache show "$package" >/dev/null 2>&1; then
                apt_install "$package"
                if compiler=$(find_compiler "$package"); then
                    break
                fi
            fi
        done
        [[ -n $compiler ]] || fail "no compiler with the required C++20 support"
    fi
    if ! verbs_ok "$compiler"; then
        apt_install libibverbs-dev ibverbs-providers
        verbs_ok "$compiler" || fail "cannot compile and link an InfiniBand verbs program"
    fi
    printf 'CXX=%s\n' "$compiler"
}

install_sherman_packages() {
    local package
    local missing=()
    for package in "$@"; do
        if ! dpkg-query -W -f='${Status}\n' "$package" 2>/dev/null | grep -qx 'install ok installed'; then
            missing+=("$package")
        fi
    done
    apt_install "${missing[@]}"
}

case "${1:-}" in
    --build|--runtime) setup_node "$1" ;;
    --sherman-build)
        setup_node --build
        install_sherman_packages libmemcached-dev libboost-coroutine-dev libboost-system-dev
        ;;
    --sherman-cache) install_sherman_packages memcached ;;
    --plots)
        if ! python=$(plot_python "$2"); then
            apt_install python3-matplotlib python3-numpy
            python=$(plot_python "$2") || fail "Matplotlib and NumPy could not be imported"
        fi
        printf 'PYTHON=%s\n' "$python"
        ;;
    *) fail "expected --build, --runtime, --sherman-build, --sherman-cache, or --plots PYTHON" ;;
esac
