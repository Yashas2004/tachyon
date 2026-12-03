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
//   BookStage/*             the book stage taken apart, to see where its
//                           per-command cost goes beyond Baseline's pure
//                           matching. Each adds one piece; all replay the
//                           same stream unpaced, with no clock reads:
//                             PopOnly       a producer thread pushes the
//                                           commands into a command ring;
//                                           the book thread pops batches
//                                           and only reads them (ring and
//                                           cache-line transfer cost)
//                             PopAndMatch   ... and applies them to a book
//                                           with a counting sink (no event
//                                           ring)
//                             MatchAndCopy  one thread: matching through
//                                           the same per-batch staging,
//                                           building the same Outbound
//                                           messages, copied into a local
//                                           array the size of the event
//                                           ring (no ring, no other core)
//                             MatchAndPush  the book thread matches from an
//                                           in-memory array through the
//                                           pipeline's RingSink into an
//                                           event ring that a third thread
//                                           drains (no command ring).
//                                           drain_every_ns:0 drains as the
//                                           publisher does, polling
//                                           continuously; :20000 drains
//                                           everything, then waits 20 us
//                                           without touching the ring, so
//                                           the two cores rarely share the
//                                           ring's lines at the same time
//                           Throughput/Pipeline is all of them at once.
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

#include "bench_support/latency_histogram.hpp"
#include "flowgen/flowgen.hpp"
#include "tachyon/cpu.hpp"
#include "tachyon/order_book.hpp"
#include "tachyon/pipeline.hpp"
#include "tachyon/pipeline_messages.hpp"
#include "tachyon/spsc_ring.hpp"

#include <benchmark/benchmark.h>

#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <thread>
#include <vector>

namespace {

using tachyon::Command;
using tachyon::LatencyClock;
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
            start_ns = LatencyClock::now_ns();
        }
        const std::uint64_t scheduled = start_ns + next_index * period_ps / 1000;
        while (LatencyClock::now_ns() < scheduled) {
            tachyon::cpu_relax();
        }
        out = commands[next_index];
        out.ingress_ns = scheduled;
        ++next_index;
        return true;
    }
};

// ---- Publisher ----

// Ingress -> last event latencies, in a log-linear histogram allocated
// before timing (bench_support/latency_histogram.hpp: <= 0.78% error, no
// range cap). The first `skip` commands are ignored (warmup: cold caches,
// the book filling up); "first" is measured with seq_distance, never by
// comparing raw seqs, which wrap.
struct LatencyHandler {
    tachyon::bench::LatencyHistogram histogram;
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
        histogram.record(LatencyClock::now_ns() - message.ingress_ns);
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
        // one per iteration; they replay the same stream, so the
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
    const tachyon::bench::LatencyHistogram& h = handler->histogram;
    if (h.count() > 0) {
        state.counters["p50_ns"] = static_cast<double>(h.p50());
        state.counters["p99_ns"] = static_cast<double>(h.p99());
        state.counters["p999_ns"] = static_cast<double>(h.p999());
        state.counters["p9999_ns"] = static_cast<double>(h.p9999());
        state.counters["max_ns"] = static_cast<double>(h.max());
        state.counters["timed"] = static_cast<double>(h.count());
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

// ---- Book-stage decomposition ----

// The pipeline's own batch size and ring types, so the pieces are measured
// with what the pipeline runs.
using PipelineType = Pipeline<UnpacedSource, LatencyHandler>;
constexpr std::size_t kBatch = PipelineType::kBatch;
using CommandRing = PipelineType::CommandRing;
using EventRing = PipelineType::EventRing;
using EventSink = PipelineType::Sink;

// Runs `first` and `second` on two pinned threads, released together, and
// returns the seconds from release until both have finished. Thread
// creation and pinning happen before the clock starts.
template <typename First, typename Second>
double run_pair(int first_cpu, int second_cpu, First first, Second second) {
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    const auto stage = [&](int cpu, auto& body) {
        (void)tachyon::pin_current_thread(cpu);
        ready.fetch_add(1, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
            tachyon::cpu_relax();
        }
        body();
    };
    std::thread a([&] { stage(first_cpu, first); });
    std::thread b([&] { stage(second_cpu, second); });
    while (ready.load(std::memory_order_acquire) < 2) {
        std::this_thread::yield();
    }
    const auto start = std::chrono::steady_clock::now();
    go.store(true, std::memory_order_release);
    a.join();
    b.join();
    const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
    return elapsed.count();
}

// Pushes every command into the ring, as the gateway does with an unpaced
// source: spin (with PAUSE) while the ring is full.
void produce_commands(CommandRing& ring, std::span<const Command> commands,
                      std::uint64_t& full_spins) {
    for (const Command& command : commands) {
        while (!ring.try_push(command)) {
            ++full_spins;
            tachyon::cpu_relax();
        }
    }
}

// Pops `count` commands in batches, as run_book does, calling `use` on each.
template <typename Use>
void consume_commands(CommandRing& ring, std::size_t count, std::uint64_t& empty_polls,
                      Use use) {
    std::array<Command, kBatch> batch;
    std::size_t received = 0;
    while (received < count) {
        const std::size_t n = ring.try_pop_batch(batch);
        if (n == 0) {
            ++empty_polls;
            tachyon::cpu_relax();
            continue;
        }
        for (std::size_t i = 0; i < n; ++i) {
            use(batch[i]);
        }
        received += n;
    }
}

void report_book_stage(benchmark::State& state, std::size_t commands, std::uint64_t empty_polls,
                       std::uint64_t full_spins) {
    const auto total = static_cast<double>(state.iterations()) * static_cast<double>(commands);
    state.SetItemsProcessed(static_cast<std::int64_t>(total));
    // Spins of the stage waiting for the other: which side was the bottleneck.
    state.counters["empty_polls_per_cmd"] = static_cast<double>(empty_polls) / total;
    state.counters["full_spins_per_cmd"] = static_cast<double>(full_spins) / total;
}

void BM_BookPopOnly(benchmark::State& state) {
    if (g_cpus.size() < 3) {
        state.SkipWithError("needs three CPUs to pin to");
        return;
    }
    const std::span<const Command> commands(stream());
    std::uint64_t empty_polls = 0;
    std::uint64_t full_spins = 0;
    std::uint64_t checksum = 0;
    for (auto _ : state) {
        auto ring = std::make_unique<CommandRing>();
        const double seconds = run_pair(
            g_cpus[0], g_cpus[1], [&] { produce_commands(*ring, commands, full_spins); },
            [&] {
                consume_commands(*ring, commands.size(), empty_polls,
                                 [&](const Command& c) { checksum += c.id; });
            });
        state.SetIterationTime(seconds);
    }
    benchmark::DoNotOptimize(checksum);
    report_book_stage(state, commands.size(), empty_polls, full_spins);
}

void BM_BookPopAndMatch(benchmark::State& state) {
    if (g_cpus.size() < 3) {
        state.SkipWithError("needs three CPUs to pin to");
        return;
    }
    const std::span<const Command> commands(stream());
    std::uint64_t empty_polls = 0;
    std::uint64_t full_spins = 0;
    for (auto _ : state) {
        auto ring = std::make_unique<CommandRing>();
        CountingSink sink;
        auto book = std::make_unique<tachyon::OrderBook<CountingSink>>(book_config(), sink);
        const double seconds = run_pair(
            g_cpus[0], g_cpus[1], [&] { produce_commands(*ring, commands, full_spins); },
            [&] {
                consume_commands(*ring, commands.size(), empty_polls,
                                 [&](const Command& c) { (void)tachyon::apply(*book, c); });
            });
        state.SetIterationTime(seconds);
        benchmark::DoNotOptimize(sink.events);
    }
    report_book_stage(state, commands.size(), empty_polls, full_spins);
}

// RingSink's lookahead and Outbound construction (pipeline.hpp), copying
// each message into a circular array of the event ring's size instead of
// pushing it to the ring. Kept in step with RingSink by hand: it exists only
// to subtract from BookStage/MatchAndPush.
class LocalCopySink {
public:
    static constexpr std::size_t kStage = EventSink::kStage;

    void begin_command(tachyon::Seq seq, std::uint64_t ingress_ns,
                       tachyon::CommandType type) noexcept {
        seq_ = seq;
        ingress_ns_ = ingress_ns;
        type_ = type;
    }
    void on_event(const tachyon::Event& event) noexcept {
        if (staged_ == kStage) {
            copy(staged_ - 1);
            stage_[0] = stage_[staged_ - 1];
            staged_ = 1;
        }
        Outbound& message = stage_[staged_];
        message.event = event;
        message.ingress_ns = ingress_ns_;
        message.seq = seq_;
        message.flags = 0;
        message.command_type = type_;
        ++staged_;
    }
    void end_command() noexcept { stage_[staged_ - 1].flags = Outbound::kLastOfCommand; }
    void flush() noexcept {
        copy(staged_);
        staged_ = 0;
    }
    [[nodiscard]] std::uint64_t events() const noexcept { return events_; }

private:
    void copy(std::size_t count) noexcept {
        for (std::size_t i = 0; i < count; ++i) {
            slots_[events_ % slots_.size()] = stage_[i];
            ++events_;
        }
    }

    std::vector<Outbound> slots_ = std::vector<Outbound>(EventRing::capacity());
    std::array<Outbound, kStage> stage_{};
    std::size_t staged_ = 0;
    tachyon::Seq seq_ = 0;
    std::uint64_t ingress_ns_ = 0;
    tachyon::CommandType type_ = tachyon::CommandType::AddLimit;
    std::uint64_t events_ = 0;
};

void BM_BookMatchAndCopy(benchmark::State& state) {
    const std::span<const Command> commands(stream());
    std::uint64_t events = 0;
    for (auto _ : state) {
        auto sink = std::make_unique<LocalCopySink>();
        auto book = std::make_unique<tachyon::OrderBook<LocalCopySink>>(book_config(), *sink);
        const auto start = std::chrono::steady_clock::now();
        tachyon::Seq seq = 0;
        for (const Command& command : commands) {
            sink->begin_command(seq, command.ingress_ns, command.type);
            (void)tachyon::apply(*book, command);
            sink->end_command();
            ++seq;
            if (seq % kBatch == 0) {
                sink->flush();  // as a saturated book flushes each full batch
            }
        }
        sink->flush();
        const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
        state.SetIterationTime(elapsed.count());
        events += sink->events();
    }
    const auto total = static_cast<double>(state.iterations()) * static_cast<double>(commands.size());
    state.SetItemsProcessed(static_cast<std::int64_t>(total));
    state.counters["events_per_cmd"] = static_cast<double>(events) / total;
}

void BM_BookMatchAndPush(benchmark::State& state) {
    if (g_cpus.size() < 3) {
        state.SkipWithError("needs three CPUs to pin to");
        return;
    }
    const std::span<const Command> commands(stream());
    const auto drain_every_ns = static_cast<std::uint64_t>(state.range(0));
    std::uint64_t empty_polls = 0;
    std::uint64_t full_spins = 0;
    std::uint64_t events = 0;
    for (auto _ : state) {
        auto ring = std::make_unique<EventRing>();
        auto sink = std::make_unique<EventSink>(*ring);
        auto book = std::make_unique<tachyon::OrderBook<EventSink>>(book_config(), *sink);
        // The book side, as the book stage drives the sink when saturated:
        // a flush after every full batch of kBatch commands.
        const auto match = [&] {
            tachyon::Seq seq = 0;
            for (const Command& command : commands) {
                sink->begin_command(seq, command.ingress_ns, command.type);
                (void)tachyon::apply(*book, command);
                sink->end_command();
                ++seq;
                if (seq % kBatch == 0) {
                    sink->flush();
                }
            }
            sink->end_of_stream(seq);
        };
        // The publisher side with nothing to do but pop. With a drain
        // interval, it waits on its own clock (no shared line) once the
        // ring is empty.
        const auto drain = [&] {
            std::array<Outbound, kBatch> batch;
            while (true) {
                const std::size_t n = ring->try_pop_batch(batch);
                if (n == 0) {
                    ++empty_polls;
                    if (drain_every_ns != 0) {
                        const std::uint64_t until = LatencyClock::now_ns() + drain_every_ns;
                        while (LatencyClock::now_ns() < until) {
                            tachyon::cpu_relax();
                        }
                    }
                    tachyon::cpu_relax();
                    continue;
                }
                if (batch[n - 1].end_of_stream()) {
                    return;
                }
            }
        };
        const double seconds = run_pair(g_cpus[1], g_cpus[2], match, drain);
        state.SetIterationTime(seconds);
        full_spins += sink->full_spins();
        events += sink->events();
    }
    report_book_stage(state, commands.size(), empty_polls, full_spins);
    state.counters["events_per_cmd"] =
        static_cast<double>(events) /
        (static_cast<double>(state.iterations()) * static_cast<double>(commands.size()));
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
    add("BookStage/PopOnly", BM_BookPopOnly);
    add("BookStage/PopAndMatch", BM_BookPopAndMatch);
    add("BookStage/MatchAndCopy", BM_BookMatchAndCopy);
    benchmark::RegisterBenchmark("BookStage/MatchAndPush", BM_BookMatchAndPush)
        ->Arg(0)
        ->Arg(20'000)
        ->ArgName("drain_every_ns")
        ->UseManualTime()
        ->Unit(benchmark::kMillisecond);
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
    // Pipeline::start() also calls it; calibrating here keeps the ~20 ms
    // out of the first benchmark's setup.
    LatencyClock::init();
    // The calibration this run measured with, in the benchmark context:
    // on the console header and in --benchmark_format=json output.
    benchmark::AddCustomContext("latency_clock", LatencyClock::describe());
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
