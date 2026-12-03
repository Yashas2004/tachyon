// Pipeline stress tests: millions of commands through all three threads,
// checked message by message against a single-threaded book. Built into
// tachyon_stress_tests (ctest label "stress"); see tests/CMakeLists.txt.

#include "tachyon/cpu.hpp"
#include "tachyon/pipeline.hpp"

#include "op_generator.hpp"
#include "pipeline_test_support.hpp"
#include "test_support.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <span>
#include <string>
#include <thread>
#include <utility>
#include <vector>

// Commands per equivalence case. Sanitizers slow the three threads down
// roughly 5x (ASan) to 30x (TSan); set from CMake so every preset stays
// within its time budget. TACHYON_PIPELINE_COMMANDS overrides it.
#ifndef TACHYON_PIPELINE_TEST_COMMANDS
#define TACHYON_PIPELINE_TEST_COMMANDS 1'000'000
#endif

namespace tachyon::test {
namespace {

// ---- Equivalence with a single-threaded book ----
//
// The pipeline must be a transparent transport: for any command stream, the
// publisher sees exactly the events a single-threaded book produces for the
// same stream, in the same order, with correct command boundaries. The
// stream comes from the fuzz generator, so it covers every reject, id reuse,
// and a full pool, not just the happy path.

Command to_command(const Op& op) {
    switch (op.kind) {
        case OpKind::Limit: return Command::add_limit(op.id, op.side, op.price, op.qty);
        case OpKind::Market: return Command::add_market(op.id, op.side, op.qty);
        case OpKind::Cancel: return Command::cancel(op.id);
        case OpKind::Reduce: return Command::reduce(op.id, op.qty);
    }
    return Command::cancel(op.id);
}

std::size_t command_count() {
    const char* text = std::getenv("TACHYON_PIPELINE_COMMANDS");
    if (text != nullptr && *text != '\0') {
        return static_cast<std::size_t>(std::strtoull(text, nullptr, 0));
    }
    return TACHYON_PIPELINE_TEST_COMMANDS;
}

// A command stream and the events a single-threaded book produced for it.
struct Expected {
    std::vector<Command> commands;
    std::vector<Event> events;
    std::vector<std::uint32_t> events_per_command;
};

// Runs `commands` through a single-threaded book and records what it
// produced, per command.
Expected replay(std::vector<Command> commands) {
    Expected e;
    e.events_per_command.reserve(commands.size());
    RecordingSink sink;
    TestBook book(BookConfig{kMinPrice, kMaxPrice, kMaxOrders}, sink);
    for (const Command& command : commands) {
        (void)apply(book, command);
        e.events_per_command.push_back(static_cast<std::uint32_t>(sink.events.size()));
        e.events.insert(e.events.end(), sink.events.begin(), sink.events.end());
        sink.events.clear();
    }
    e.commands = std::move(commands);
    return e;
}

// Built once and shared by every case: generating it runs the reference
// book, which costs more than a pipeline run under the sanitizers.
const Expected& expected() {
    static const Expected built = [] {
        Expected e;
        const std::size_t n = command_count();
        e.commands.reserve(n);
        e.events_per_command.reserve(n);
        RecordingSink sink;
        TestBook book(BookConfig{kMinPrice, kMaxPrice, kMaxOrders}, sink);
        OpGenerator generator(0x9199'0004);
        LiveIds live;
        for (std::size_t i = 0; i < n; ++i) {
            const Op op = generator.next(static_cast<int>(i % 1'000'000'000), live);
            const Command command = to_command(op);
            (void)apply(book, command);
            // As in the fuzz test: only the op's own id and the makers it
            // traded with can have changed liveness.
            live.sync(op.id, book.find(op.id) != nullptr);
            for (const Event& event : sink.events) {
                if (event.type == EventType::Fill) {
                    live.sync(event.maker_id, book.find(event.maker_id) != nullptr);
                }
            }
            e.commands.push_back(command);
            e.events_per_command.push_back(static_cast<std::uint32_t>(sink.events.size()));
            e.events.insert(e.events.end(), sink.events.begin(), sink.events.end());
            sink.events.clear();
        }
        return e;
    }();
    return built;
}

// Commands with many events each: rounds of 100 one-lot sells resting over
// 50 levels, then one market buy that sweeps all of them: 101 events
// (accepted and 100 fills) in one command. That is more events than RingSink
// stages (64) and more than a small event ring holds, so every command of
// that kind spills and is committed in pieces. Sized like the main stream.
const Expected& sweep_expected() {
    static const Expected built = [] {
        constexpr std::uint64_t kMakers = 100;
        const std::size_t rounds = std::max<std::size_t>(command_count() / (kMakers + 1), 1);
        std::vector<Command> commands;
        commands.reserve(rounds * (kMakers + 1));
        OrderId id = 1;
        for (std::size_t round = 0; round < rounds; ++round) {
            for (std::uint64_t i = 0; i < kMakers; ++i) {
                commands.push_back(Command::add_limit(
                    id++, Side::Sell, kMinPrice + static_cast<Price>(i % 50), 1));
            }
            commands.push_back(Command::add_market(id++, Side::Buy, kMakers));
        }
        return replay(std::move(commands));
    }();
    return built;
}

// Stores every message in storage reserved up front. Optionally sleeps
// every `stall_every` messages, to back the pipeline up from the far end.
struct RecordingHandler {
    std::vector<Outbound> messages;
    std::size_t stall_every = 0;
    std::chrono::microseconds stall{0};

    void on_message(const Outbound& message) noexcept {
        messages.push_back(message);
        if (stall_every != 0 && messages.size() % stall_every == 0) {
            std::this_thread::sleep_for(stall);
        }
    }
};

struct RunOptions {
    bool pinned = true;
    Seq first_seq = 0;
    std::uint32_t stamp_every = 0;
    std::size_t stall_every = 0;
    std::chrono::microseconds stall{0};
};

struct RunResult {
    PipelineStats stats;
    std::vector<Outbound> messages;
};

template <std::size_t CommandCapacity, std::size_t EventCapacity>
RunResult run_pipeline(const RunOptions& options, const Expected& e = expected()) {
    VectorSource source{e.commands};
    RecordingHandler handler;
    handler.messages.reserve(e.events.size() + 1);
    handler.stall_every = options.stall_every;
    handler.stall = options.stall;

    PipelineConfig config;
    config.book = BookConfig{kMinPrice, kMaxPrice, kMaxOrders};
    config.first_seq = options.first_seq;
    config.stamp_every = options.stamp_every;
    if (options.pinned) {
        const std::vector<int> cpus = pick_cpus(3);
        if (cpus.size() == 3) {
            config.gateway_cpu = cpus[0];
            config.book_cpu = cpus[1];
            config.publisher_cpu = cpus[2];
        }
    }
    Pipeline<VectorSource, RecordingHandler, CommandCapacity, EventCapacity> pipeline(
        config, source, handler);
    EXPECT_TRUE(pipeline.start());
    pipeline.go();
    pipeline.join();
    return RunResult{pipeline.stats(), std::move(handler.messages)};
}

// Checks a run against the single-threaded result. Returns "" on success;
// otherwise a description of the first difference (one message, rather
// than millions of failed expectations).
std::string check(const RunResult& run, const RunOptions& options,
                  const Expected& e = expected()) {
    const std::size_t want_messages = e.events.size() + 1;
    if (run.messages.size() != want_messages) {
        return "got " + std::to_string(run.messages.size()) + " messages, want " +
               std::to_string(want_messages);
    }
    if (run.stats.commands != e.commands.size() || run.stats.events != e.events.size() ||
        run.stats.messages_delivered != want_messages) {
        return "stats disagree with the expected counts";
    }
    std::size_t m = 0;
    for (std::size_t c = 0; c < e.commands.size(); ++c) {
        const std::uint32_t count = e.events_per_command[c];
        const bool stamped = options.stamp_every != 0 && c % options.stamp_every == 0;
        for (std::uint32_t k = 0; k < count; ++k, ++m) {
            const Outbound& message = run.messages[m];
            const std::string where =
                " at message " + std::to_string(m) + " (command " + std::to_string(c) + ")";
            if (!(message.event == e.events[m])) {
                return "event differs" + where;
            }
            if (message.command_type != e.commands[c].type || message.passthrough()) {
                return "wrong command type" + where;
            }
            // Wrap-safe: compare distances from the first seq, never raw
            // seqs, which wrap during the run when first_seq is near max.
            if (seq_distance(options.first_seq, message.seq) != static_cast<Seq>(c)) {
                return "wrong seq" + where;
            }
            if (message.last_of_command() != (k + 1 == count) || message.end_of_stream()) {
                return "wrong flags" + where;
            }
            if ((message.ingress_ns != 0) != stamped) {
                return "wrong stamping" + where;
            }
        }
    }
    const Outbound& end = run.messages.back();
    if (!end.end_of_stream() ||
        seq_distance(options.first_seq, end.seq) != static_cast<Seq>(e.commands.size())) {
        return "bad end-of-stream marker";
    }
    return {};
}

TEST(PipelineEquivalence, GeneratedStreamHasEveryKindOfOutcome) {
    // Guard against the stream degenerating: it must exercise matching and
    // rejects, or "same events" proves little.
    const Expected& e = expected();
    std::size_t fills = 0;
    std::size_t rejects = 0;
    std::size_t multi_event_commands = 0;
    for (const Event& event : e.events) {
        fills += event.type == EventType::Fill ? 1 : 0;
        rejects += event.type == EventType::Rejected ? 1 : 0;
    }
    for (const std::uint32_t count : e.events_per_command) {
        multi_event_commands += count > 1 ? 1 : 0;
    }
    EXPECT_GT(fills, e.commands.size() / 10);
    EXPECT_GT(rejects, e.commands.size() / 100);
    EXPECT_GT(multi_event_commands, e.commands.size() / 10);
}

TEST(PipelineEquivalence, Pinned) {
    const RunOptions options;
    EXPECT_EQ(check(run_pipeline<4096, 16384>(options), options), "");
}

TEST(PipelineEquivalence, Unpinned) {
    RunOptions options;
    options.pinned = false;
    EXPECT_EQ(check(run_pipeline<4096, 16384>(options), options), "");
}

TEST(PipelineEquivalence, TinyRingsApplyBackpressure) {
    // Capacity 2 on both rings: every stage keeps finding its output full
    // and its input empty, so every stall path runs constantly. The spin
    // counters prove the full-ring paths really ran.
    const RunOptions options;
    const RunResult run = run_pipeline<2, 2>(options);
    EXPECT_EQ(check(run, options), "");
    EXPECT_GT(run.stats.cmd_ring_full_spins, 0U);
    EXPECT_GT(run.stats.event_ring_full_spins, 0U);
}

TEST(PipelineEquivalence, SlowPublisherStallsUpstreamWithoutLoss) {
    // The handler sleeps 200 us every 4096 messages: long enough to fill
    // both small rings, so the stall reaches the gateway. Nothing may be
    // lost or reordered.
    RunOptions options;
    options.stall_every = 4096;
    options.stall = std::chrono::microseconds(200);
    const RunResult run = run_pipeline<64, 64>(options);
    EXPECT_EQ(check(run, options), "");
    EXPECT_GT(run.stats.event_ring_full_spins, 0U);
    EXPECT_GT(run.stats.cmd_ring_full_spins, 0U);
}

TEST(PipelineEquivalence, CommandsWithMoreEventsThanTheStageSpill) {
    // Every sweep produces 101 events (accepted, then 100 fills): more than
    // RingSink stages, so each one spills and reaches the ring in more than
    // one commit. With the default rings, and with an event ring smaller
    // than one command's events, where the spill itself has to wait for the
    // publisher.
    const Expected& e = sweep_expected();
    ASSERT_GT(e.events_per_command.back(), 100U) << "the sweep must fill every maker";
    const RunOptions options;
    EXPECT_EQ(check(run_pipeline<4096, 16384>(options, e), options, e), "");
    const RunResult tiny = run_pipeline<16, 16>(options, e);
    EXPECT_EQ(check(tiny, options, e), "");
    EXPECT_GT(tiny.stats.event_ring_full_spins, 0U);
}

// ---- The two-thread pipeline ----
//
// An I/O stage over memory that behaves like the network I/O loop: one
// thread pushes the prepared commands and records every message; it drains
// up to 256 events per iteration, and when the command ring is full it
// holds the command and goes back to draining instead of waiting. With
// tiny rings and commands that produce more events than the event ring
// holds, both rings are full at once again and again: the I/O/book cycle
// that would deadlock if the I/O side waited (see DuplexPipeline).
struct ReplayIo {
    std::span<const Command> commands;
    std::vector<Outbound> messages;  // reserved before the run
    std::size_t stall_every = 0;
    std::chrono::microseconds stall{0};
    std::uint64_t held = 0;  // pushes that found the command ring full

    template <typename CommandRing, typename EventRing>
    void run(CommandRing& ring, EventRing& events) noexcept {
        std::array<Outbound, 64> batch;
        std::size_t next = 0;
        bool shutdown_sent = false;
        while (true) {
            std::size_t drained = 0;
            while (drained < 256) {
                const std::size_t n = events.try_pop_batch(batch);
                if (n == 0) {
                    break;
                }
                for (std::size_t i = 0; i < n; ++i) {
                    messages.push_back(batch[i]);
                    if (stall_every != 0 && messages.size() % stall_every == 0) {
                        std::this_thread::sleep_for(stall);
                    }
                    if (batch[i].end_of_stream()) {
                        return;
                    }
                }
                drained += n;
            }
            for (std::size_t k = 0; k < 64 && !shutdown_sent; ++k) {
                const bool last = next == commands.size();
                const Command command = last ? Command::shutdown() : commands[next];
                if (!ring.try_push(command)) {
                    ++held;  // full: hold it (next is unchanged) and drain
                    break;
                }
                if (last) {
                    shutdown_sent = true;
                } else {
                    ++next;
                }
            }
        }
    }
};

struct DuplexResult {
    RunResult run;
    std::uint64_t held = 0;
};

template <std::size_t CommandCapacity, std::size_t EventCapacity>
DuplexResult run_duplex(const RunOptions& options, const Expected& e) {
    ReplayIo io;
    io.commands = e.commands;
    io.messages.reserve(e.events.size() + 1);
    io.stall_every = options.stall_every;
    io.stall = options.stall;
    DuplexConfig config;
    config.book = BookConfig{kMinPrice, kMaxPrice, kMaxOrders};
    config.first_seq = options.first_seq;
    if (options.pinned) {
        const std::vector<int> cpus = pick_cpus(2);
        if (cpus.size() == 2) {
            config.io_cpu = cpus[0];
            config.book_cpu = cpus[1];
        }
    }
    DuplexPipeline<ReplayIo, CommandCapacity, EventCapacity> pipeline(config, io);
    EXPECT_TRUE(pipeline.start());
    pipeline.go();
    pipeline.join();
    DuplexResult result{RunResult{pipeline.stats(), std::move(io.messages)}, io.held};
    // check() compares this too; the I/O stage is what delivered them.
    result.run.stats.messages_delivered = result.run.messages.size();
    return result;
}

TEST(DuplexEquivalence, MatchesASingleThreadedBook) {
    const RunOptions options;
    EXPECT_EQ(check(run_duplex<4096, 16384>(options, expected()).run, options), "");
}

TEST(DuplexEquivalence, TinyRingsFillBothWaysWithoutDeadlock) {
    // 16-slot rings and sweeps of 101 events per command: the book keeps
    // finding the event ring full while the I/O stage finds the command
    // ring full. Completing at all is the deadlock test; the counters
    // prove both rings really were full.
    const RunOptions options;
    const Expected& sweeps = sweep_expected();
    const DuplexResult sweep = run_duplex<16, 16>(options, sweeps);
    EXPECT_EQ(check(sweep.run, options, sweeps), "");
    EXPECT_GT(sweep.run.stats.event_ring_full_spins, 0U);
    EXPECT_GT(sweep.held, 0U);

    const DuplexResult mixed = run_duplex<16, 16>(options, expected());
    EXPECT_EQ(check(mixed.run, options), "");
    EXPECT_GT(mixed.held, 0U);
}

TEST(DuplexEquivalence, SlowConsumerStallsTheBookWithoutLoss) {
    // The I/O stage sleeps 200 us every 4096 messages: the event ring
    // fills, the book stalls, the command ring fills behind it.
    RunOptions options;
    options.stall_every = 4096;
    options.stall = std::chrono::microseconds(200);
    const DuplexResult result = run_duplex<64, 64>(options, expected());
    EXPECT_EQ(check(result.run, options), "");
    EXPECT_GT(result.run.stats.event_ring_full_spins, 0U);
    EXPECT_GT(result.held, 0U);
}

// ---- Sharded: N I/O stages around one book ----
//
// The stream is split over N shards by order id (id % N, written into the
// id's high bits, so a given order is always one shard's). The book
// interleaves the shards round-robin, so the order it applied commands in
// is only known afterwards: every command's owner shard receives exactly
// one kLastOfCommand message, carrying the command's seq. check_sharded()
// rebuilds the global order from those, replays a single-threaded book in
// that order, and requires each shard's stream to be exactly that book's
// events filtered to "my command's event, or a fill of my resting order",
// with one command boundary per command, on its owner.

constexpr unsigned kShardShift = 40;

std::vector<Command> split_into_shards(const std::vector<Command>& commands, std::size_t shards) {
    std::vector<Command> out = commands;
    for (Command& command : out) {
        command.id |= static_cast<OrderId>(command.id % shards) << kShardShift;
    }
    return out;
}

struct ShardedResult {
    std::vector<std::vector<Outbound>> messages;  // per shard
    std::vector<std::vector<Command>> commands;   // per shard, as sent
    ShardedStats stats;
    std::uint64_t held = 0;
};

template <std::size_t CommandCapacity, std::size_t EventCapacity>
ShardedResult run_sharded(std::size_t shards, const std::vector<Command>& commands,
                          std::size_t expected_events) {
    const ShardRouting routing = ShardRouting::make(shards, kShardShift);
    ShardedResult result;
    result.commands.resize(shards);
    for (const Command& command : commands) {
        result.commands[routing.shard_of(command.id)].push_back(command);
    }
    std::vector<ReplayIo> ios(shards);
    std::vector<ReplayIo*> pointers;
    for (std::size_t s = 0; s < shards; ++s) {
        ReplayIo& io = ios[s];
        io.commands = result.commands[s];
        // Fills can be copied to a second shard, so each shard may see up to
        // twice the events; reserved so the run does not allocate.
        io.messages.reserve(2 * expected_events + 1);
        pointers.push_back(&io);
    }
    ShardedConfig config;
    config.book = BookConfig{kMinPrice, kMaxPrice, kMaxOrders};
    config.routing = routing;
    ShardedPipeline<ReplayIo, CommandCapacity, EventCapacity> pipeline(config, pointers);
    EXPECT_TRUE(pipeline.start());
    pipeline.go();
    pipeline.join();
    result.stats = pipeline.stats();
    for (ReplayIo& io : ios) {
        result.held += io.held;
        result.messages.push_back(std::move(io.messages));
    }
    return result;
}

std::string check_sharded(const ShardedResult& run) {
    const std::size_t shards = run.messages.size();
    const ShardRouting routing = ShardRouting::make(shards, kShardShift);
    // 1. Each shard's command boundaries, in its own order, give each of
    //    its commands the seq the book applied it at.
    std::vector<std::pair<Seq, Command>> applied;
    for (std::size_t s = 0; s < shards; ++s) {
        const std::vector<Outbound>& messages = run.messages[s];
        if (messages.empty() || !messages.back().end_of_stream()) {
            return "shard " + std::to_string(s) + " has no end marker last";
        }
        std::size_t next = 0;
        for (std::size_t i = 0; i + 1 < messages.size(); ++i) {
            if (!messages[i].last_of_command()) {
                continue;
            }
            if (next == run.commands[s].size()) {
                return "shard " + std::to_string(s) + ": more command boundaries than commands";
            }
            applied.emplace_back(messages[i].seq, run.commands[s][next++]);
        }
        if (next != run.commands[s].size()) {
            return "shard " + std::to_string(s) + ": " + std::to_string(next) + " boundaries for " +
                   std::to_string(run.commands[s].size()) + " commands";
        }
    }
    std::sort(applied.begin(), applied.end(),
              [](const auto& a, const auto& b) { return a.first < b.first; });
    for (std::size_t i = 0; i < applied.size(); ++i) {
        if (applied[i].first != static_cast<Seq>(i)) {
            return "seqs are not 0..n-1 (index " + std::to_string(i) + ")";
        }
    }
    // 2. The single-threaded book in that order, filtered per shard.
    std::vector<Command> order;
    order.reserve(applied.size());
    for (const auto& [seq, command] : applied) {
        order.push_back(command);
    }
    const Expected reference = replay(order);
    std::vector<std::vector<Outbound>> want(shards);
    std::size_t event = 0;
    for (std::size_t c = 0; c < order.size(); ++c) {
        const std::size_t owner = routing.shard_of(order[c].id);
        const std::size_t end = event + reference.events_per_command[c];
        for (; event < end; ++event) {
            const Event& e = reference.events[event];
            Outbound message;
            message.event = e;
            message.seq = static_cast<Seq>(c);
            message.command_type = order[c].type;
            if (routing.shard_of(e.order_id) != owner) {
                return "command " + std::to_string(c) + " has an event for another order";
            }
            want[owner].push_back(message);
            if (e.type == EventType::Fill && routing.shard_of(e.maker_id) != owner) {
                want[routing.shard_of(e.maker_id)].push_back(message);
            }
        }
        want[owner].back().flags = Outbound::kLastOfCommand;
    }
    // 3. Message for message.
    for (std::size_t s = 0; s < shards; ++s) {
        const std::vector<Outbound>& got = run.messages[s];
        if (got.size() != want[s].size() + 1) {
            return "shard " + std::to_string(s) + ": " + std::to_string(got.size() - 1) +
                   " messages, expected " + std::to_string(want[s].size());
        }
        for (std::size_t i = 0; i < want[s].size(); ++i) {
            const Outbound& g = got[i];
            const Outbound& w = want[s][i];
            if (!(g.event == w.event) || g.seq != w.seq || g.flags != w.flags ||
                g.command_type != w.command_type) {
                return "shard " + std::to_string(s) + " message " + std::to_string(i) +
                       " differs from the reference";
            }
        }
    }
    return "";
}

TEST(ShardedEquivalence, MatchesASingleThreadedBookWithOneTwoAndFourShards) {
    for (const std::size_t shards : {1U, 2U, 4U}) {
        const std::vector<Command> commands = split_into_shards(expected().commands, shards);
        const ShardedResult run =
            run_sharded<4096, 16384>(shards, commands, expected().events.size());
        EXPECT_EQ(check_sharded(run), "") << shards << " shards";
        if (shards > 1) {
            EXPECT_GT(run.stats.cross_shard_copies, 0U) << "makers and takers on different shards";
        }
    }
}

TEST(ShardedEquivalence, TinyRingsAndCrossShardSweepsWithoutDeadlock) {
    // 16-slot rings, sweeps of 101 events whose makers sit on every shard:
    // the book keeps finding event rings full (with events for two shards
    // per command), the I/O stages keep finding command rings full.
    for (const std::size_t shards : {2U, 4U}) {
        const std::vector<Command> sweeps = split_into_shards(sweep_expected().commands, shards);
        const ShardedResult sweep = run_sharded<16, 16>(shards, sweeps, sweep_expected().events.size());
        EXPECT_EQ(check_sharded(sweep), "") << shards << " shards, sweeps";
        EXPECT_GT(sweep.stats.book.event_ring_full_spins, 0U);
        EXPECT_GT(sweep.held, 0U);

        const std::vector<Command> mixed = split_into_shards(expected().commands, shards);
        const ShardedResult run = run_sharded<16, 16>(shards, mixed, expected().events.size());
        EXPECT_EQ(check_sharded(run), "") << shards << " shards, mixed";
    }
}

TEST(PipelineEquivalence, SeqWrapsAroundUint32) {
    // Start 1000 commands below the top of the range, so the seq wraps
    // early in the run; check() compares seqs only via seq_distance.
    RunOptions options;
    options.first_seq = std::numeric_limits<Seq>::max() - 1000;
    const RunResult run = run_pipeline<4096, 16384>(options);
    EXPECT_EQ(check(run, options), "");
    ASSERT_GT(expected().commands.size(), 1001U) << "too few commands to cross the wrap";
    EXPECT_LT(run.messages.back().seq, options.first_seq) << "the seq did wrap";
}

TEST(PipelineEquivalence, StampsEveryNthCommand) {
    RunOptions options;
    options.stamp_every = 4;
    const RunResult run = run_pipeline<4096, 16384>(options);
    EXPECT_EQ(check(run, options), "");  // check() verifies which are stamped
}

}  // namespace
}  // namespace tachyon::test
