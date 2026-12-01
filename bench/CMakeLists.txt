include(FetchContent)

# Google Benchmark, pinned the same way as GoogleTest: release tarball plus
# SHA256, and SYSTEM so our warning set doesn't fire inside its headers.
FetchContent_Declare(benchmark
    URL https://github.com/google/benchmark/archive/refs/tags/v1.10.0.tar.gz
    URL_HASH SHA256=acc5c7c0fbed855c4aaa2d7c3c36fb82b0c15c28f4e151e3f679c2fc0aa404af
    SYSTEM)

set(BENCHMARK_ENABLE_TESTING OFF)
set(BENCHMARK_ENABLE_INSTALL OFF)
set(BENCHMARK_INSTALL_DOCS OFF)
# The library defaults to -Werror on its own sources. A newer compiler than
# its CI uses could then break our build over warnings we don't own. Our own
# targets are still governed by TACHYON_WERROR.
set(BENCHMARK_ENABLE_WERROR OFF)
FetchContent_MakeAvailable(benchmark)

# Linked against benchmark::benchmark rather than benchmark_main: the
# executable defines main() itself via BENCHMARK_MAIN(), so that can later be
# swapped for a custom main (e.g. one that pins the thread to a core) without
# changing the link line.
add_executable(tachyon_bench
    placeholder_bench.cpp)
target_link_libraries(tachyon_bench PRIVATE
    tachyon::tachyon
    benchmark::benchmark)
tachyon_set_warnings(tachyon_bench)
