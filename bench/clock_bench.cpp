// What a clock read costs, for each way of reading time on this machine,
// and how far a plain rdtsc can appear out of order across cores.
//
// Read/<source>      back-to-back reads in a loop: the cost of one read
//                    when reads overlap with nothing else (throughput).
//                    The `gap_ns` counter is the median difference between
//                    two consecutive readings (stored raw into an array,
//                    processed afterwards), which is what a measurement
//                    pays per pair of stamps, including whatever the CPU
//                    could not overlap.
// CrossCore/<source> two pinned threads pass readings back and forth (as
//                    in tests/tsc_clock_test.cpp) and count readings that
//                    come out earlier than the one just received.
//
// The benchmark thread is pinned, so reads come from one core.

#include "bench_support/latency_histogram.hpp"
#include "tachyon/clock.hpp"
#include "tachyon/cpu.hpp"

#include <benchmark/benchmark.h>

#include <time.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <vector>

namespace {

using tachyon::TscClock;

std::vector<int> g_cpus;

// Each source returns nanoseconds (or ticks converted to ns afterwards),
// so the gap counter is comparable across sources.
struct Rdtsc {
    static std::uint64_t read() noexcept { return __rdtsc(); }
    static constexpr bool kTicks = true;
};
struct LfenceRdtsc {
    static std::uint64_t read() noexcept {
        _mm_lfence();
        return __rdtsc();
    }
    static constexpr bool kTicks = true;
};
struct Rdtscp {
    static std::uint64_t read() noexcept {
        unsigned aux = 0;
        return __rdtscp(&aux);
    }
    static constexpr bool kTicks = true;
};
struct RdtscpLfence {
    static std::uint64_t read() noexcept {
        unsigned aux = 0;
        const std::uint64_t t = __rdtscp(&aux);
        _mm_lfence();
        return t;
    }
    static constexpr bool kTicks = true;
};
struct SteadyClock {
    static std::uint64_t read() noexcept { return tachyon::now_ns(); }
    static constexpr bool kTicks = false;
};
template <clockid_t Id>
struct ClockGettime {
    static std::uint64_t read() noexcept {
        timespec ts{};
        clock_gettime(Id, &ts);
        return static_cast<std::uint64_t>(ts.tv_sec) * 1'000'000'000ULL +
               static_cast<std::uint64_t>(ts.tv_nsec);
    }
    static constexpr bool kTicks = false;
};
struct TscNs {
    static std::uint64_t read() noexcept { return TscClock::now_ns(); }
    static constexpr bool kTicks = false;
};
struct TscOrderedNs {
    static std::uint64_t read() noexcept {
        return TscClock::ticks_to_ns(TscClock::ordered_ticks());
    }
    static constexpr bool kTicks = false;
};

double to_ns(std::uint64_t value, bool ticks) {
    return ticks ? static_cast<double>(value) / TscClock::ticks_per_ns()
                 : static_cast<double>(value);
}

template <typename Source>
void BM_Read(benchmark::State& state) {
    if (!g_cpus.empty() && !tachyon::pin_current_thread(g_cpus[0])) {
        state.SkipWithError("could not pin");
        return;
    }
    for (auto _ : state) {
        benchmark::DoNotOptimize(Source::read());
    }
    // Consecutive-reading gaps, outside the timed loop: raw readings
    // first (one store each), processed afterwards.
    constexpr std::size_t kReadings = 1'000'000;
    static std::vector<std::uint64_t> readings(kReadings);
    for (std::size_t i = 0; i < kReadings; ++i) {
        readings[i] = Source::read();
    }
    tachyon::bench::LatencyHistogram gaps;
    for (std::size_t i = 1; i < kReadings; ++i) {
        const double gap = to_ns(readings[i] - readings[i - 1], Source::kTicks);
        gaps.record(static_cast<std::uint64_t>(gap * 1000.0));
    }
    // Recorded in thousandths of a ns, for sub-ns resolution.
    state.counters["gap_ns"] = static_cast<double>(gaps.p50()) / 1000.0;
    state.counters["gap_p99_ns"] = static_cast<double>(gaps.p99()) / 1000.0;
}

template <typename Source>
void BM_CrossCore(benchmark::State& state) {
    if (g_cpus.size() < 2) {
        state.SkipWithError("needs two CPUs");
        return;
    }
    const auto read = []() noexcept { return Source::read(); };
    std::uint64_t backwards = 0;
    std::uint64_t worst_ticks = 0;
    std::uint64_t rounds = 0;
    for (auto _ : state) {
        constexpr int kRounds = 100'000;
        std::atomic<std::uint64_t> to_b{0};
        std::atomic<std::uint64_t> to_a{0};
        std::atomic<std::uint64_t> b_backwards{0};
        std::atomic<std::uint64_t> b_worst{0};
        std::thread b([&] {
            tachyon::pin_current_thread(g_cpus[1]);
            std::uint64_t last = 0;
            std::uint64_t worst = 0;
            std::uint64_t count = 0;
            for (int i = 0; i < kRounds; ++i) {
                std::uint64_t from_a = 0;
                while ((from_a = to_b.load(std::memory_order_acquire)) == last) {
                    tachyon::cpu_relax();
                }
                last = from_a;
                const std::uint64_t mine = read();
                if (mine < from_a) {
                    ++count;
                    worst = std::max(worst, from_a - mine);
                }
                to_a.store(mine, std::memory_order_release);
            }
            b_backwards.store(count);
            b_worst.store(worst);
        });
        tachyon::pin_current_thread(g_cpus[0]);
        std::uint64_t last = 0;
        for (int i = 0; i < kRounds; ++i) {
            to_b.store(read(), std::memory_order_release);
            std::uint64_t from_b = 0;
            while ((from_b = to_a.load(std::memory_order_acquire)) == last) {
                tachyon::cpu_relax();
            }
            last = from_b;
            const std::uint64_t mine = read();
            if (mine < from_b) {
                ++backwards;
                worst_ticks = std::max(worst_ticks, from_b - mine);
            }
        }
        b.join();
        backwards += b_backwards.load();
        worst_ticks = std::max(worst_ticks, b_worst.load());
        rounds += 2 * kRounds;
    }
    state.counters["backwards_per_1M"] =
        static_cast<double>(backwards) * 1e6 / static_cast<double>(rounds);
    state.counters["worst_backwards_ns"] = to_ns(worst_ticks, Source::kTicks);
}

}  // namespace

int main(int argc, char** argv) {
    TscClock::calibrate();
    g_cpus = tachyon::pick_cpus(2);
    benchmark::RegisterBenchmark("Read/rdtsc", BM_Read<Rdtsc>);
    benchmark::RegisterBenchmark("Read/lfence+rdtsc", BM_Read<LfenceRdtsc>);
    benchmark::RegisterBenchmark("Read/rdtscp", BM_Read<Rdtscp>);
    benchmark::RegisterBenchmark("Read/rdtscp+lfence", BM_Read<RdtscpLfence>);
    benchmark::RegisterBenchmark("Read/steady_clock", BM_Read<SteadyClock>);
    benchmark::RegisterBenchmark("Read/CLOCK_MONOTONIC", BM_Read<ClockGettime<CLOCK_MONOTONIC>>);
    benchmark::RegisterBenchmark("Read/CLOCK_MONOTONIC_RAW",
                                 BM_Read<ClockGettime<CLOCK_MONOTONIC_RAW>>);
    benchmark::RegisterBenchmark("Read/TscClock::now_ns", BM_Read<TscNs>);
    benchmark::RegisterBenchmark("Read/TscClock::ordered_ns", BM_Read<TscOrderedNs>);
    const auto cross = [](const char* name, auto fn) {
        benchmark::RegisterBenchmark(name, fn)->Iterations(5)->Unit(benchmark::kMillisecond);
    };
    cross("CrossCore/rdtsc", BM_CrossCore<Rdtsc>);
    cross("CrossCore/lfence+rdtsc", BM_CrossCore<LfenceRdtsc>);
    cross("CrossCore/rdtscp", BM_CrossCore<Rdtscp>);
    cross("CrossCore/steady_clock", BM_CrossCore<SteadyClock>);
    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}
