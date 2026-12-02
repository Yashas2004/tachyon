# Support code shared by the benchmarks and the load client: currently the
# log-linear latency histogram (include/bench_support/latency_histogram.hpp).
# Header-only, as an INTERFACE library so consumers just link it. Built in
# every preset (not under bench/, which the sanitizer presets skip), so its
# tests also run under ASan/UBSan and TSan.
add_library(tachyon_bench_support INTERFACE)
add_library(tachyon::bench_support ALIAS tachyon_bench_support)
target_include_directories(tachyon_bench_support INTERFACE
    "${CMAKE_CURRENT_SOURCE_DIR}/include")
