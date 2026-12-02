#include "tachyon/pipeline.hpp"

#include "op_generator.hpp"
#include "test_support.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

// Commands per equivalence case. Sanitizers slow the three threads down
// roughly 5x (ASan) to 30x (TSan); set from CMake so every preset stays
// within its time budget. TACHYON_PIPELINE_COMMANDS overrides it.
#ifndef TACHYON_PIPELINE_TEST_COMMANDS
#define TACHYON_PIPELINE_TEST_COMMANDS 1'000'000
#endif

namespace tachyon::test {
namespace {

// Replays a prepared list of commands. Its storage is allocated before the
// pipeline starts, so next() never allocates.
struct VectorSource {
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

// Keeps every message. Reserve enough before go() for the allocation-free
// claim to hold (here it does not matter).
struct CollectingHandler {
    std::vector<Outbound> messages;
    void on_message(const Outbound& message) noexcept { messages.push_back(message); }
};

static_assert(CommandSource<VectorSource>);
static_assert(MessageHandler<CollectingHandler>);

constexpr BookConfig kBook{100, 200, 64};

TEST(PipelineTest, CarriesACommandThroughAllThreeStages) {
    const std::vector<Command> commands = {
        Command::add_limit(1, Side::Sell, 150, 10),
        Command::add_limit(2, Side::Buy, 150, 4),  // trades 4 with order 1
        Command::cancel(1),
        Command::cancel(1),  // rejected: no longer live
    };
    VectorSource source{commands};
    CollectingHandler handler;
    PipelineConfig config;
    config.book = kBook;
    {
        Pipeline pipeline(config, source, handler);
        ASSERT_TRUE(pipeline.start());
        pipeline.go();
        pipeline.join();
        EXPECT_EQ(pipeline.stats().commands, commands.size());
        EXPECT_EQ(pipeline.stats().events, 5U);
        EXPECT_EQ(pipeline.stats().messages_delivered, 6U);
        EXPECT_EQ(pipeline.book().live_orders(), 0U);
    }

    const std::vector<Event> want = {
        Event::accepted(1, Side::Sell, 150, 10),
        Event::accepted(2, Side::Buy, 150, 4),
        Event::fill(2, 1, Side::Buy, 150, 4),
        Event::cancelled(1, Side::Sell, 150, 6),
        Event::rejected(1, Status::UnknownOrderId, Side::Buy, 0, 0),
    };
    // Five events, then the end marker.
    ASSERT_EQ(handler.messages.size(), 6U);
    std::vector<Event> got;
    for (std::size_t i = 0; i + 1 < handler.messages.size(); ++i) {
        got.push_back(handler.messages[i].event);
    }
    EXPECT_EQ(got, want);

    // Command 1's Accepted and Fill share seq 1; only the Fill is its last.
    const std::vector<Seq> seqs = {0, 1, 1, 2, 3};
    const std::vector<bool> last = {true, false, true, true, true};
    for (std::size_t i = 0; i < seqs.size(); ++i) {
        EXPECT_EQ(handler.messages[i].seq, seqs[i]) << i;
        EXPECT_EQ(handler.messages[i].last_of_command(), last[i]) << i;
        EXPECT_EQ(handler.messages[i].ingress_ns, 0U) << "stamping is off by default";
    }
    EXPECT_TRUE(handler.messages.back().end_of_stream());
    EXPECT_EQ(handler.messages.back().seq, 4U) << "the end marker carries the next seq";
}

TEST(PipelineTest, RejectsStampEveryThatIsNotAPowerOfTwo) {
    VectorSource source;
    CollectingHandler handler;
    PipelineConfig config;
    config.book = kBook;
    config.stamp_every = 3;
    EXPECT_THROW((Pipeline<VectorSource, CollectingHandler>(config, source, handler)),
                 std::invalid_argument);
}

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
RunResult run_pipeline(const RunOptions& options) {
    const Expected& e = expected();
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
std::string check(const RunResult& run, const RunOptions& options) {
    const Expected& e = expected();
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
