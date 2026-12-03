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
    order_book_bench.cpp)
target_link_libraries(tachyon_bench PRIVATE
    tachyon::tachyon
    benchmark::benchmark)
tachyon_set_warnings(tachyon_bench)

# Order layout experiment (see docs/order-layout.md): the same benchmark
# built once per Order layout. These targets deliberately do not link the
# tachyon library: it is compiled with the default layout, and mixing two
# definitions of Order in one program would be an ODR violation. The book is
# header-only, so the include directory is all they need.
foreach(order_align 40 64)
    set(target tachyon_layout_bench_${order_align})
    add_executable(${target} order_layout_bench.cpp)
    target_include_directories(${target} PRIVATE "${PROJECT_SOURCE_DIR}/include")
    target_link_libraries(${target} PRIVATE benchmark::benchmark)
    if(order_align EQUAL 64)
        target_compile_definitions(${target} PRIVATE TACHYON_ORDER_ALIGN=64)
    endif()
    tachyon_set_warnings(${target})
endforeach()

# SPSC ring throughput and ping-pong latency (see docs/spsc-ring.md). The
# benchmark pins its own threads, so run it without taskset.
add_executable(tachyon_spsc_bench
    spsc_bench.cpp)
target_link_libraries(tachyon_spsc_bench PRIVATE
    tachyon::tachyon
    tachyon::bench_support
    benchmark::benchmark)
tachyon_set_warnings(tachyon_spsc_bench)

# Pipeline throughput and end-to-end latency over flowgen order flow (see
# docs/pipeline.md). Pins its own three threads, so run it without taskset.
add_executable(tachyon_pipeline_bench
    pipeline_bench.cpp)
target_link_libraries(tachyon_pipeline_bench PRIVATE
    tachyon::tachyon
    tachyon::bench_support
    tachyon::flowgen
    benchmark::benchmark)
tachyon_set_warnings(tachyon_pipeline_bench)

# Cost of each way of reading the time, and cross-core ordering of rdtsc
# (see docs/profiling.md, "Timestamp source").
add_executable(tachyon_clock_bench
    clock_bench.cpp)
target_link_libraries(tachyon_clock_bench PRIVATE
    tachyon::tachyon
    tachyon::bench_support
    benchmark::benchmark)
tachyon_set_warnings(tachyon_clock_bench)

# Loopback TCP floor: send() cost by size and round-trip time without the
# server (see docs/profiling.md). Pins its own threads.
add_executable(tachyon_loopback_bench
    loopback_bench.cpp)
target_link_libraries(tachyon_loopback_bench PRIVATE
    tachyon::tachyon
    tachyon::bench_support
    benchmark::benchmark)
tachyon_set_warnings(tachyon_loopback_bench)
