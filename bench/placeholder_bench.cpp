#include "tachyon/version.hpp"

#include <benchmark/benchmark.h>

#include <string_view>

// Placeholder benchmark: proves Google Benchmark is wired up and links
// against the tachyon library. The number itself is meaningless (one call
// returning a string_view). Remove once real benchmarks exist.
static void BM_Version(benchmark::State& state) {
    for (auto _ : state) {
        std::string_view v = tachyon::version();
        // Stops the compiler from proving the result unused and deleting
        // the call, which would make the loop measure nothing.
        benchmark::DoNotOptimize(v);
    }
}
BENCHMARK(BM_Version);

BENCHMARK_MAIN();
