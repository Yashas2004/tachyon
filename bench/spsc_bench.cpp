// SPSC ring benchmarks: throughput and round-trip latency between two
// pinned threads, for the production ring, two variants with one
// optimisation switched off each, and a std::mutex + std::queue baseline.
// Results and discussion: docs/spsc-ring.md.

#include "tachyon/cpu.hpp"
#include "tachyon/events.hpp"
#include "tachyon/spsc_ring.hpp"

#include <benchmark/benchmark.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <queue>
#include <thread>
#include <utility>
#include <vector>

namespace {

using tachyon::SpscRing;
using tachyon::SpscTuning;

constexpr std::size_t kCapacity = 4096;

// Chosen once in main(), before any thread is pinned: the pickers read the
// calling thread's affinity, which shrinks to one CPU once the benchmark
// thread pins itself (and Google Benchmark calls each function repeatedly).
std::vector<int> g_distinct_cpus;
std::optional<std::pair<int, int>> g_sibling_cpus;

template <typename T>
using Ring = SpscRing<T, kCapacity>;
template <typename T>
using RingNoCache = SpscRing<T, kCapacity, SpscTuning{.cache_remote_index = false}>;
template <typename T>
using RingNoPad = SpscRing<T, kCapacity, SpscTuning{.pad = false}>;

// The baseline most code starts with: a bounded queue behind a mutex.
// std::queue (a std::deque) allocates in blocks as it grows, which is part
// of what the comparison shows.
template <typename T>
class MutexQueue {
public:
    bool try_push(const T& item) {
        const std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.size() == kCapacity) {
            return false;
        }
        queue_.push(item);
        return true;
    }
    bool try_pop(T& out) {
        const std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) {
            return false;
        }
        out = queue_.front();
        queue_.pop();
        return true;
    }

private:
    std::mutex mutex_;
    std::queue<T> queue_;
};

template <typename T>
T make_item(std::uint64_t i) {
    if constexpr (std::is_same_v<T, std::uint64_t>) {
        return i;
    } else {
        T event = tachyon::Event::accepted(i, tachyon::Side::Buy, 100, 1);
        return event;
    }
}

// ---- Throughput ----
//
// The benchmark thread produces and a second thread consumes, each pinned to
// its own physical core (as the guest reports it). An iteration pushes
// kItemsPerIteration items, spinning while the queue is full. The consumer
// never reports back during the run, so the only cross-core traffic is the
// queue itself; at the end the producer waits for it to drain the last
// (at most kCapacity) items, outside the timed loop.
//
// BatchPop: the consumer drains with try_pop_batch (up to 64 items per
// call, one head_ store per batch) instead of one try_pop per item.
constexpr std::uint64_t kItemsPerIteration = 1'000'000;
constexpr std::size_t kPopBatch = 64;

template <typename Queue, typename T, bool BatchPop = false>
void BM_Throughput(benchmark::State& state) {
    const std::vector<int>& cpus = g_distinct_cpus;
    if (cpus.size() < 2 || !tachyon::pin_current_thread(cpus[0])) {
        state.SkipWithError("needs two pinnable CPUs");
        return;
    }
    auto queue = std::make_unique<Queue>();
    constexpr std::uint64_t kUnknown = std::numeric_limits<std::uint64_t>::max();
    std::atomic<std::uint64_t> total{kUnknown};  // set once the producer is done
    std::atomic<bool> consumer_pinned{false};

    std::thread consumer([&] {
        consumer_pinned.store(tachyon::pin_current_thread(cpus[1]));
        std::uint64_t received = 0;
        T item{};
        std::array<T, kPopBatch> batch{};
        while (true) {
            std::size_t got = 0;
            if constexpr (BatchPop) {
                got = queue->try_pop_batch(batch);
                benchmark::DoNotOptimize(batch);
            } else if (queue->try_pop(item)) {
                benchmark::DoNotOptimize(item);
                got = 1;
            }
            if (got > 0) {
                received += got;
            } else if (received == total.load(std::memory_order_acquire)) {
                break;
            } else {
                tachyon::cpu_relax();
            }
        }
    });

    std::uint64_t pushed = 0;
    for (auto _ : state) {
        for (std::uint64_t i = 0; i < kItemsPerIteration; ++i) {
            const T item = make_item<T>(pushed + i);
            while (!queue->try_push(item)) {
                tachyon::cpu_relax();
            }
        }
        pushed += kItemsPerIteration;
    }
    total.store(pushed, std::memory_order_release);
    consumer.join();

    if (!consumer_pinned.load()) {
        state.SkipWithError("could not pin the consumer");
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(pushed));
    state.counters["producer_cpu"] = cpus[0];
    state.counters["consumer_cpu"] = cpus[1];
}

// ---- Round-trip latency (ping-pong) ----
//
// Thread A pushes a number into ring 1; thread B pops it and pushes it back
// through ring 2; A times push-to-pop with steady_clock. With one item in
// flight, every round trip moves the data lines and both index lines across
// cores twice, so this measures the handoff latency the throughput test
// amortises away.
//
// Each round trip goes into a histogram with 1 ns buckets up to 100 us
// (plus an overflow bucket), allocated before timing, so recording costs one
// increment and p50/p99 are exact at 1 ns resolution. The reported times
// include two steady_clock::now() calls; clock_ns reports the cost of one.
constexpr std::size_t kHistogramNs = 100'000;
constexpr int kWarmupRoundTrips = 100'000;

enum class Pairing : std::int64_t { DistinctCores = 0, SmtSiblings = 1 };

std::optional<std::pair<int, int>> cpus_for(Pairing pairing) {
    if (pairing == Pairing::SmtSiblings) {
        return g_sibling_cpus;
    }
    if (g_distinct_cpus.size() < 2) {
        return std::nullopt;
    }
    return std::pair<int, int>{g_distinct_cpus[0], g_distinct_cpus[1]};
}

double clock_overhead_ns() {
    constexpr int kCalls = 1'000'000;
    const auto start = std::chrono::steady_clock::now();
    for (int i = 0; i < kCalls; ++i) {
        benchmark::DoNotOptimize(std::chrono::steady_clock::now());
    }
    const auto elapsed = std::chrono::steady_clock::now() - start;
    return static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed).count()) /
           kCalls;
}

double percentile(const std::vector<std::uint64_t>& histogram, std::uint64_t count, double p) {
    const auto rank = static_cast<std::uint64_t>(p * static_cast<double>(count));
    std::uint64_t seen = 0;
    for (std::size_t ns = 0; ns < histogram.size(); ++ns) {
        seen += histogram[ns];
        if (seen > rank) {
            return static_cast<double>(ns);
        }
    }
    return static_cast<double>(histogram.size());
}

template <typename Queue>
void BM_PingPong(benchmark::State& state) {
    const auto pairing = static_cast<Pairing>(state.range(0));
    const auto cpus = cpus_for(pairing);
    if (!cpus || !tachyon::pin_current_thread(cpus->first)) {
        state.SkipWithError("CPU pairing not available");
        return;
    }
    auto ping = std::make_unique<Queue>();
    auto pong = std::make_unique<Queue>();
    constexpr std::uint64_t kStop = std::numeric_limits<std::uint64_t>::max();
    std::atomic<bool> echo_pinned{false};

    std::thread echo([&] {
        echo_pinned.store(tachyon::pin_current_thread(cpus->second));
        std::uint64_t value = 0;
        while (true) {
            while (!ping->try_pop(value)) {
                tachyon::cpu_relax();
            }
            if (value == kStop) {
                break;
            }
            while (!pong->try_push(value)) {
                tachyon::cpu_relax();
            }
        }
    });

    auto round_trip = [&](std::uint64_t value) {
        while (!ping->try_push(value)) {
            tachyon::cpu_relax();
        }
        std::uint64_t back = 0;
        while (!pong->try_pop(back)) {
            tachyon::cpu_relax();
        }
        benchmark::DoNotOptimize(back);
    };

    for (int i = 0; i < kWarmupRoundTrips; ++i) {
        round_trip(static_cast<std::uint64_t>(i));
    }

    std::vector<std::uint64_t> histogram(kHistogramNs + 1, 0);
    std::uint64_t count = 0;
    for (auto _ : state) {
        const auto start = std::chrono::steady_clock::now();
        round_trip(count);
        const auto end = std::chrono::steady_clock::now();
        const auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();
        std::size_t bucket = kHistogramNs;  // overflow
        if (ns >= 0 && static_cast<std::size_t>(ns) < kHistogramNs) {
            bucket = static_cast<std::size_t>(ns);
        }
        ++histogram[bucket];
        ++count;
    }

    while (!ping->try_push(kStop)) {
        tachyon::cpu_relax();
    }
    echo.join();

    if (!echo_pinned.load()) {
        state.SkipWithError("could not pin the echo thread");
    }
    state.counters["p50_ns"] = percentile(histogram, count, 0.50);
    state.counters["p99_ns"] = percentile(histogram, count, 0.99);
    state.counters["overflow"] = static_cast<double>(histogram[kHistogramNs]);
    state.counters["clock_ns"] = clock_overhead_ns();
    state.counters["cpu_a"] = cpus->first;
    state.counters["cpu_b"] = cpus->second;
}

// ---- Registration ----

void register_all() {
    using tachyon::Event;
    using U64 = std::uint64_t;

    auto throughput = [](const char* name, auto fn) {
        benchmark::RegisterBenchmark(name, fn)->UseRealTime()->Unit(benchmark::kMillisecond);
    };
    throughput("Throughput/u64/SpscRing", BM_Throughput<Ring<U64>, U64>);
    throughput("Throughput/u64/SpscRingBatchPop", BM_Throughput<Ring<U64>, U64, true>);
    throughput("Throughput/u64/NoCachedIndex", BM_Throughput<RingNoCache<U64>, U64>);
    throughput("Throughput/u64/NoPadding", BM_Throughput<RingNoPad<U64>, U64>);
    throughput("Throughput/u64/MutexQueue", BM_Throughput<MutexQueue<U64>, U64>);
    throughput("Throughput/Event32/SpscRing", BM_Throughput<Ring<Event>, Event>);
    throughput("Throughput/Event32/SpscRingBatchPop", BM_Throughput<Ring<Event>, Event, true>);
    throughput("Throughput/Event32/NoCachedIndex", BM_Throughput<RingNoCache<Event>, Event>);
    throughput("Throughput/Event32/NoPadding", BM_Throughput<RingNoPad<Event>, Event>);
    throughput("Throughput/Event32/MutexQueue", BM_Throughput<MutexQueue<Event>, Event>);

    // Arg 0: distinct cores. Arg 1: SMT siblings.
    auto ping_pong = [](const char* name, auto fn) {
        benchmark::RegisterBenchmark(name, fn)
            ->ArgName("smt")
            ->Arg(static_cast<std::int64_t>(Pairing::DistinctCores))
            ->Arg(static_cast<std::int64_t>(Pairing::SmtSiblings))
            ->UseRealTime();
    };
    ping_pong("PingPong/SpscRing", BM_PingPong<Ring<U64>>);
    ping_pong("PingPong/NoCachedIndex", BM_PingPong<RingNoCache<U64>>);
    ping_pong("PingPong/NoPadding", BM_PingPong<RingNoPad<U64>>);
    ping_pong("PingPong/MutexQueue", BM_PingPong<MutexQueue<U64>>);
}

}  // namespace

int main(int argc, char** argv) {
    g_distinct_cpus = tachyon::pick_cpus(2);
    g_sibling_cpus = tachyon::pick_sibling_cpus();
    register_all();
    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}
