// Pipeline benchmarks: throughput and end-to-end latency of the three-stage
// pipeline (gateway -> book -> publisher, include/tachyon/pipeline.hpp),
// replaying realistic order flow from tools/flowgen. Results and discussion:
// docs/pipeline.md.
//
// Modes, and which clock reads each one pays for:
//   Baseline/SingleThread   the same stream applied directly to a book on
//                           one thread: the pure matching cost. No clock
//                           reads per command.
//   Throughput/*            unpaced, stamp_every = 0: no clock reads at all
//                           per command, so clock overhead cannot inflate or
//                           cap the throughput figure.
//   Saturated/Sampled1024   unpaced, stamp_every = 1024: latency at
//                           saturation from 1 command in 1024, so clock
//                           reads cost ~2 per 1024 commands.
//   Latency/rate:N          open loop at N commands/s. The source stamps
//                           every command with the time it was *scheduled*
//                           to be sent and the publisher reads the clock on
//                           its last event. Measuring from the scheduled
//                           time rather than the actual send time avoids
//                           coordinated omission: if the pipeline backs up
//                           and the gateway sends late, that delay counts.
//   Stall/*                 Latency at 1M/s, with the publisher busy for
//                           50 us every 10K messages, with default and with
//                           small rings.
//   Environment/SchedulingGaps
//                           no pipeline: a pinned thread on each of the
//                           three CPUs spins reading the clock and counts
//                           the gaps where it did not run. On a shared host
//                           (WSL2) those gaps, not the pipeline, set the
//                           latency tail; this puts a number on them.
//
// Each run (one benchmark iteration) builds a fresh pipeline with an empty
// book, so every repetition replays exactly the same stream. Timing is
// manual: from go() to join(), so construction, thread start and pinning
// are excluded.

#include "flowgen/flowgen.hpp"
#include "tachyon/cpu.hpp"
#include "tachyon/order_book.hpp"
#include "tachyon/pipeline.hpp"
#include "tachyon/pipeline_messages.hpp"

#include <benchmark/benchmark.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <thread>
#include <vector>

namespace {

using tachyon::Command;
using tachyon::now_ns;
using tachyon::Outbound;
using tachyon::Pipeline;
using tachyon::PipelineConfig;

// ---- Workload ----

constexpr std::size_t kStreamCommands = 2'000'000;

const tachyon::flowgen::FlowConfig& flow_config() {
    static const tachyon::flowgen::FlowConfig config = [] {
        tachyon::flowgen::FlowConfig c;
        c.seed = 2026;
        return c;
    }();
    return config;
}

// Generated once, before any timing.
const std::vector<Command>& stream() {
    static const std::vector<Command> commands = [] {
        tachyon::flowgen::FlowGenerator generator(flow_config());
        std::vector<Command> out;
        out.reserve(kStreamCommands);
        for (std::size_t i = 0; i < kStreamCommands; ++i) {
            out.push_back(generator.next());
        }
        return out;
    }();
    return commands;
}

// The generator never lets more than max_live orders rest, so that is the
// peak a replaying book needs (see order_book_bench.cpp on why a book should
// not be oversized).
tachyon::BookConfig book_config() {
    const auto& flow = flow_config();
    return tachyon::BookConfig{flow.min_price, flow.max_price, flow.max_live};
}

// Chosen once in main(), before any thread pins itself.
std::vector<int> g_cpus;

// ---- Sources ----

// Sends as fast as the pipeline accepts.
struct UnpacedSource {
    std::span<const Command> commands;
    std::size_t next_index = 0;

    bool next(Command& out) noexcept {
        if (next_index == commands.size()) {
            return false;
        }
        out = commands[next_index];
        ++next_index;
        return true;
    }
};

// Sends command i at start + i * period (open loop), stamping each command
// with its scheduled time. If the gateway is late (it was blocked on a full
// ring), the command goes out immediately, still stamped with the earlier
// scheduled time, so the backlog shows up as latency.
struct PacedSource {
    std::span<const Command> commands;
    std::uint64_t period_ps = 0;  // picoseconds, so 3M/s is exact enough
    std::size_t next_index = 0;
    std::uint64_t start_ns = 0;

    bool next(Command& out) noexcept {
        if (next_index == commands.size()) {
            return false;
        }
        if (next_index == 0) {
            start_ns = now_ns();
        }
        const std::uint64_t scheduled = start_ns + next_index * period_ps / 1000;
        while (now_ns() < scheduled) {
            tachyon::cpu_relax();
        }
        out = commands[next_index];
        out.ingress_ns = scheduled;
        ++next_index;
        return true;
    }
};

// ---- Publisher ----

// Histogram of ingress -> last event latencies, 1 ns buckets up to 1 ms plus
// an overflow bucket, allocated before timing. The first `skip` commands are
// ignored (warmup: cold caches, the book filling up); "first" is measured
// with seq_distance, never by comparing raw seqs, which wrap.
constexpr std::size_t kHistogramNs = 1'000'000;

struct LatencyHandler {
    std::vector<std::uint64_t> histogram = std::vector<std::uint64_t>(kHistogramNs + 1, 0);
    std::uint64_t recorded = 0;
    std::uint64_t max_ns = 0;
    std::uint64_t messages = 0;
    tachyon::Seq first_seq = 0;  // PipelineConfig::first_seq
    std::uint32_t skip = 0;
    std::uint64_t stall_every = 0;  // 0: never stall
    std::uint64_t stall_ns = 0;

    void on_message(const Outbound& message) noexcept {
        ++messages;
        if (stall_every != 0 && messages % stall_every == 0) {
            // A busy publisher (e.g. a slow downstream socket), not a sleep:
            // the thread stays on its core.
            const std::uint64_t until = now_ns() + stall_ns;
            while (now_ns() < until) {
                tachyon::cpu_relax();
            }
        }
        if (!message.last_of_command() || message.ingress_ns == 0) {
            return;
        }
        if (tachyon::seq_distance(first_seq, message.seq) < skip) {
            return;
        }
        const std::uint64_t latency = now_ns() - message.ingress_ns;
        std::size_t bucket = kHistogramNs;
        if (latency < kHistogramNs) {
            bucket = static_cast<std::size_t>(latency);
        }
        ++histogram[bucket];
        ++recorded;
        if (latency > max_ns) {
            max_ns = latency;
        }
    }

    [[nodiscard]] double percentile(double p) const {
        const auto rank = static_cast<std::uint64_t>(p * static_cast<double>(recorded));
        std::uint64_t seen = 0;
        for (std::size_t ns = 0; ns < histogram.size(); ++ns) {
            seen += histogram[ns];
            if (seen > rank) {
                return static_cast<double>(ns);
            }
        }
        return static_cast<double>(histogram.size());
    }
};

// ---- Runner ----

struct RunSpec {
    std::size_t commands = kStreamCommands;
    std::uint32_t stamp_every = 0;
    std::uint64_t rate = 0;  // commands per second; 0 = unpaced
    std::uint64_t stall_every = 0;
    std::uint64_t stall_ns = 0;
};

// One pipeline run, timed from go() to join().
template <std::size_t CommandCapacity, std::size_t EventCapacity, bool BatchPop, typename Source>
tachyon::PipelineStats run_once(benchmark::State& state, const PipelineConfig& config,
                                Source& source, LatencyHandler& handler) {
    Pipeline<Source, LatencyHandler, CommandCapacity, EventCapacity, BatchPop> pipeline(
        config, source, handler);
    if (!pipeline.start()) {
        state.SkipWithError("could not pin");
    }
    const auto start = std::chrono::steady_clock::now();
    pipeline.go();
    pipeline.join();
    const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
    state.SetIterationTime(elapsed.count());
    return pipeline.stats();
}

template <std::size_t CommandCapacity = 4096, std::size_t EventCapacity = 16384,
          bool BatchPop = true>
void run(benchmark::State& state, const RunSpec& spec) {
    if (g_cpus.size() < 3) {
        state.SkipWithError("needs three CPUs to pin to");
        return;
    }
    const std::span<const Command> commands(stream().data(), spec.commands);
    auto handler = std::make_unique<LatencyHandler>();
    handler->skip = static_cast<std::uint32_t>(spec.commands / 10);
    handler->stall_every = spec.stall_every;
    handler->stall_ns = spec.stall_ns;

    PipelineConfig config;
    config.book = book_config();
    config.gateway_cpu = g_cpus[0];
    config.book_cpu = g_cpus[1];
    config.publisher_cpu = g_cpus[2];
    config.stamp_every = spec.stamp_every;

    tachyon::PipelineStats stats;
    for (auto _ : state) {
        // Iterations accumulate into one histogram rather than allocating
        // 8 MB per iteration; they replay the same stream, so the
        // distribution is the same.
        if (spec.rate == 0) {
            UnpacedSource source{commands};
            stats = run_once<CommandCapacity, EventCapacity, BatchPop>(state, config, source,
                                                                       *handler);
        } else {
            PacedSource source{commands, 1'000'000'000'000ULL / spec.rate};
            stats = run_once<CommandCapacity, EventCapacity, BatchPop>(state, config, source,
                                                                       *handler);
        }
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) *
                            static_cast<std::int64_t>(spec.commands));
    state.counters["events_per_cmd"] =
        static_cast<double>(stats.events) / static_cast<double>(stats.commands);
    state.counters["cmd_full_spins"] = static_cast<double>(stats.cmd_ring_full_spins);
    state.counters["evt_full_spins"] = static_cast<double>(stats.event_ring_full_spins);
    if (handler->recorded > 0) {
        state.counters["p50_ns"] = handler->percentile(0.50);
        state.counters["p99_ns"] = handler->percentile(0.99);
        state.counters["p999_ns"] = handler->percentile(0.999);
        state.counters["max_ns"] = static_cast<double>(handler->max_ns);
        state.counters["timed"] = static_cast<double>(handler->recorded);
    }
}

// The matching cost alone: the same commands, one thread, no rings.
struct CountingSink {
    std::uint64_t events = 0;
    void on_event(const tachyon::Event&) noexcept { ++events; }
};

void BM_SingleThread(benchmark::State& state) {
    const std::vector<Command>& commands = stream();
    for (auto _ : state) {
        CountingSink sink;
        auto book = std::make_unique<tachyon::OrderBook<CountingSink>>(book_config(), sink);
        const auto start = std::chrono::steady_clock::now();
        for (const Command& command : commands) {
            (void)tachyon::apply(*book, command);
        }
        const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
        state.SetIterationTime(elapsed.count());
        benchmark::DoNotOptimize(sink.events);
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()) *
                            static_cast<std::int64_t>(commands.size()));
}

// Spins on each pipeline CPU in turn for 0.5 s, reading the clock in a
// tight loop. Consecutive reads are normally ~20 ns apart; a longer gap
// means the thread was not running (the host or the guest kernel took the
// CPU). Reported per run, summed over the three CPUs.
void BM_SchedulingGaps(benchmark::State& state) {
    if (g_cpus.size() < 3) {
        state.SkipWithError("needs three CPUs to pin to");
        return;
    }
    constexpr std::uint64_t kSpinNs = 500'000'000;
    std::uint64_t over_10us = 0;
    std::uint64_t over_100us = 0;
    std::uint64_t over_1ms = 0;
    std::uint64_t lost_ns = 0;
    std::uint64_t worst_ns = 0;
    for (auto _ : state) {
        const auto start = std::chrono::steady_clock::now();
        for (std::size_t c = 0; c < 3; ++c) {
            std::thread spinner([&, cpu = g_cpus[c]] {
                (void)tachyon::pin_current_thread(cpu);
                std::uint64_t previous = now_ns();
                const std::uint64_t end = previous + kSpinNs;
                while (previous < end) {
                    const std::uint64_t now = now_ns();
                    const std::uint64_t gap = now - previous;
                    if (gap > 10'000) {
                        ++over_10us;
                        lost_ns += gap;
                    }
                    over_100us += gap > 100'000 ? 1 : 0;
                    over_1ms += gap > 1'000'000 ? 1 : 0;
                    worst_ns = gap > worst_ns ? gap : worst_ns;
                    previous = now;
                }
            });
            spinner.join();
        }
        const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
        state.SetIterationTime(elapsed.count());
    }
    const auto runs = static_cast<double>(state.iterations());
    state.counters["gaps_over_10us_per_s"] = static_cast<double>(over_10us) / (1.5 * runs);
    state.counters["gaps_over_100us_per_s"] = static_cast<double>(over_100us) / (1.5 * runs);
    state.counters["gaps_over_1ms_per_s"] = static_cast<double>(over_1ms) / (1.5 * runs);
    state.counters["lost_pct"] = 100.0 * static_cast<double>(lost_ns) / (1.5e9 * runs);
    state.counters["worst_us"] = static_cast<double>(worst_ns) / 1000.0;
}

void register_all() {
    auto add = [](const char* name, auto fn) {
        benchmark::RegisterBenchmark(name, fn)->UseManualTime()->Unit(benchmark::kMillisecond);
    };
    add("Baseline/SingleThread", BM_SingleThread);
    add("Throughput/Pipeline", [](benchmark::State& s) { run(s, RunSpec{}); });
    add("Throughput/PipelineSinglePop",
        [](benchmark::State& s) { run<4096, 16384, false>(s, RunSpec{}); });
    add("Saturated/Sampled1024", [](benchmark::State& s) {
        RunSpec spec;
        spec.stamp_every = 1024;
        run(s, spec);
    });
    // Each paced run lasts ~0.2 s: rate x 0.2 s commands.
    for (const std::uint64_t rate : {1'000'000ULL, 5'000'000ULL, 10'000'000ULL}) {
        benchmark::RegisterBenchmark("Latency", [rate](benchmark::State& s) {
            RunSpec spec;
            spec.rate = rate;
            spec.commands = static_cast<std::size_t>(rate / 5);
            run(s, spec);
        })
            ->Arg(static_cast<std::int64_t>(rate))
            ->ArgName("rate")
            ->UseManualTime()
            ->Unit(benchmark::kMillisecond);
    }
    // 50 us publisher stall every 10K messages at 1M commands/s.
    RunSpec stall;
    stall.rate = 1'000'000;
    stall.commands = 200'000;
    stall.stall_every = 10'000;
    stall.stall_ns = 50'000;
    add("Stall/DefaultRings", [stall](benchmark::State& s) { run(s, stall); });
    add("Stall/SmallRings64", [stall](benchmark::State& s) { run<64, 64>(s, stall); });
    add("Environment/SchedulingGaps", BM_SchedulingGaps);
}

}  // namespace

int main(int argc, char** argv) {
    g_cpus = tachyon::pick_cpus(3);
    (void)stream();  // generate before any benchmark runs
    register_all();
    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}
