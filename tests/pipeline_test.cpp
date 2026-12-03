#include "tachyon/pipeline.hpp"

#include "pipeline_test_support.hpp"
#include "test_support.hpp"

#include <gtest/gtest.h>

#include <pthread.h>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace tachyon::test {
namespace {

// Keeps every message. Reserve enough before go() for the allocation-free
// claim to hold (here it does not matter).
struct CollectingHandler {
    std::vector<Outbound> messages;
    void on_message(const Outbound& message) noexcept { messages.push_back(message); }
};

static_assert(CommandSource<VectorSource>);
static_assert(MessageHandler<CollectingHandler>);

constexpr BookConfig kBook{100, 200, 64};

// ---- RingSink, single-threaded ----

// Pops everything currently visible in the ring.
template <typename Ring>
std::vector<Outbound> drain(Ring& ring) {
    std::vector<Outbound> out;
    Outbound message;
    while (ring.try_pop(message)) {
        out.push_back(message);
    }
    return out;
}

TEST(RingSinkTest, StagesABatchUntilFlush) {
    using Sink = RingSink<1024>;
    auto ring = std::make_unique<Sink::Ring>();
    Sink sink(*ring);
    // Two commands, then a passthrough, all in one batch.
    sink.begin_command(7, 0, CommandType::AddLimit);
    sink.on_event(Event::accepted(1, Side::Buy, 150, 5));
    sink.end_command();
    sink.begin_command(8, 0, CommandType::AddMarket);
    sink.on_event(Event::accepted(2, Side::Sell, 0, 5));
    sink.on_event(Event::fill(2, 1, Side::Sell, 150, 5, OrderType::Market));
    sink.end_command();
    sink.passthrough(9, Command::passthrough(11, 12, 13));
    EXPECT_TRUE(drain(*ring).empty()) << "nothing is published before flush()";

    sink.flush();
    const std::vector<Outbound> got = drain(*ring);
    ASSERT_EQ(got.size(), 4U);
    EXPECT_EQ(got[0].seq, 7U);
    EXPECT_TRUE(got[0].last_of_command());
    EXPECT_EQ(got[1].seq, 8U);
    EXPECT_FALSE(got[1].last_of_command());
    EXPECT_EQ(got[2].event.type, EventType::Fill);
    EXPECT_TRUE(got[2].last_of_command());
    EXPECT_TRUE(got[3].passthrough());
    EXPECT_EQ(got[3].passthrough_a(), 11U);
    EXPECT_EQ(sink.events(), 3U);  // the passthrough is not a book event
    sink.flush();
    EXPECT_TRUE(drain(*ring).empty()) << "an empty flush publishes nothing";
}

TEST(RingSinkTest, SpillKeepsTheNewestEventForItsFlag) {
    // More events in one command than the stage holds: everything but the
    // newest is committed early, and the newest is still the one flagged.
    using Sink = RingSink<1024>;
    auto ring = std::make_unique<Sink::Ring>();
    Sink sink(*ring);
    const std::size_t count = 2 * Sink::kStage + 3;
    sink.begin_command(1, 0, CommandType::AddMarket);
    for (std::size_t i = 0; i < count; ++i) {
        sink.on_event(Event::accepted(i + 1, Side::Buy, 150, 1));
    }
    EXPECT_EQ(drain(*ring).size(), 2 * (Sink::kStage - 1)) << "two spills";
    sink.end_command();
    sink.end_of_stream(2);  // stages the marker and flushes
    const std::vector<Outbound> rest = drain(*ring);
    ASSERT_EQ(rest.size(), count - 2 * (Sink::kStage - 1) + 1);
    for (std::size_t i = 0; i + 2 < rest.size(); ++i) {
        EXPECT_FALSE(rest[i].last_of_command()) << i;
    }
    EXPECT_TRUE(rest[rest.size() - 2].last_of_command());
    EXPECT_EQ(rest[rest.size() - 2].event.order_id, count);
    EXPECT_TRUE(rest.back().end_of_stream());
}

TEST(RingSinkTest, BatchLargerThanTheRingGoesThroughInPieces) {
    // A 4-slot ring and a 4-message stage: the commit has to wait for the
    // consumer, here a second thread.
    using Sink = RingSink<4>;
    auto ring = std::make_unique<Sink::Ring>();
    Sink sink(*ring);
    std::vector<Outbound> got;
    std::thread consumer([&] {
        Outbound message;
        while (got.empty() || !got.back().end_of_stream()) {
            if (ring->try_pop(message)) {
                got.push_back(message);
            }
        }
    });
    for (Seq seq = 0; seq < 100; ++seq) {
        sink.begin_command(seq, 0, CommandType::AddLimit);
        sink.on_event(Event::accepted(seq + 1, Side::Buy, 150, 1));
        sink.end_command();
        if (seq % 10 == 9) {
            sink.flush();
        }
    }
    sink.end_of_stream(100);
    consumer.join();
    ASSERT_EQ(got.size(), 101U);
    for (Seq seq = 0; seq < 100; ++seq) {
        EXPECT_EQ(got[seq].seq, seq);
        EXPECT_TRUE(got[seq].last_of_command());
    }
}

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

TEST(PipelineTest, PassthroughArrivesInOrderWithoutTouchingTheBook) {
    const std::vector<Command> commands = {
        Command::passthrough(1, 10, 100),
        Command::add_limit(7, Side::Sell, 150, 10),
        Command::passthrough(2, 0xFFFF'FFFF'FFFF'FFFFULL, 200),
        Command::cancel(7),
        Command::passthrough(3, 30, 300),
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
        EXPECT_EQ(pipeline.stats().commands, 2U);
        EXPECT_EQ(pipeline.stats().passthroughs, 3U);
        EXPECT_EQ(pipeline.stats().events, 2U) << "passthroughs are not book events";
        EXPECT_EQ(pipeline.book().live_orders(), 0U);
    }

    // passthrough, Accepted, passthrough, Cancelled, passthrough, end.
    ASSERT_EQ(handler.messages.size(), 6U);
    const std::vector<std::size_t> forwarded = {0, 2, 4};
    const std::vector<std::uint64_t> a = {1, 2, 3};
    const std::vector<std::uint64_t> b = {10, 0xFFFF'FFFF'FFFF'FFFFULL, 30};
    const std::vector<std::uint32_t> c = {100, 200, 300};
    for (std::size_t i = 0; i < forwarded.size(); ++i) {
        const Outbound& message = handler.messages[forwarded[i]];
        EXPECT_TRUE(message.passthrough()) << i;
        EXPECT_TRUE(message.last_of_command()) << i;
        EXPECT_EQ(message.command_type, CommandType::Passthrough) << i;
        EXPECT_EQ(message.passthrough_a(), a[i]) << i;
        EXPECT_EQ(message.passthrough_b(), b[i]) << i;
        EXPECT_EQ(message.passthrough_c(), c[i]) << i;
        EXPECT_EQ(message.seq, static_cast<Seq>(forwarded[i])) << "seqs count every command";
    }
    EXPECT_EQ(handler.messages[1].event, Event::accepted(7, Side::Sell, 150, 10));
    EXPECT_EQ(handler.messages[1].command_type, CommandType::AddLimit);
    EXPECT_FALSE(handler.messages[1].passthrough());
    EXPECT_EQ(handler.messages[3].event, Event::cancelled(7, Side::Sell, 150, 10));
    EXPECT_EQ(handler.messages[3].command_type, CommandType::Cancel);
    EXPECT_TRUE(handler.messages[5].end_of_stream());
}

// Samples the command ring's depth through the probe before every
// command it hands out.
struct ProbingSource {
    std::span<const Command> commands;
    std::size_t next_index = 0;
    std::optional<BacklogProbe> probe = std::nullopt;
    std::size_t max_depth = 0;
    std::size_t capacity = 0;

    void attach(const BacklogProbe& p) noexcept {
        probe.emplace(p);
        capacity = p.capacity();
    }
    bool next(Command& out) noexcept {
        if (next_index == commands.size()) {
            return false;
        }
        const std::size_t depth = probe->depth();
        if (depth > max_depth) {
            max_depth = depth;
        }
        out = commands[next_index];
        ++next_index;
        return true;
    }
};

// Slow, and counts the hook calls.
struct HookedHandler {
    std::uint64_t messages = 0;
    std::uint64_t batch_ends = 0;
    std::uint64_t idles = 0;
    std::uint64_t messages_at_last_batch_end = 0;
    bool end_seen_before_batch_end = false;

    void on_message(const Outbound& message) noexcept {
        ++messages;
        if (message.end_of_stream()) {
            end_seen_before_batch_end = true;
        }
        if (messages % 64 == 0) {
            std::this_thread::sleep_for(std::chrono::microseconds(20));
        }
    }
    void on_batch_end() noexcept {
        ++batch_ends;
        messages_at_last_batch_end = messages;
    }
    void on_idle() noexcept { ++idles; }
};

static_assert(AcceptsBacklogProbe<ProbingSource>);
static_assert(HasBatchEnd<HookedHandler>);
static_assert(HasIdle<HookedHandler>);
static_assert(!AcceptsBacklogProbe<VectorSource>);
static_assert(!HasBatchEnd<CollectingHandler>);

std::string current_thread_name() {
    char name[16] = {};
    pthread_getname_np(pthread_self(), name, sizeof(name));
    return name;
}

// Records the name of the thread each stage's callbacks run on.
struct NamingSource {
    VectorSource inner;
    std::string thread_name;
    bool next(Command& out) noexcept {
        thread_name = current_thread_name();
        return inner.next(out);
    }
};
struct NamingHandler {
    std::string thread_name;
    void on_message(const Outbound&) noexcept { thread_name = current_thread_name(); }
};

TEST(PipelineTest, NamesItsThreads) {
    const std::vector<Command> commands = {Command::add_limit(1, Side::Buy, 150, 1)};
    NamingSource source{VectorSource{commands}, {}};
    NamingHandler handler;
    PipelineConfig config;
    config.book = kBook;
    Pipeline pipeline(config, source, handler);
    ASSERT_TRUE(pipeline.start());
    pipeline.go();
    pipeline.join();
    EXPECT_EQ(source.thread_name, kGatewayThreadName);
    EXPECT_EQ(handler.thread_name, kPublisherThreadName);
}

TEST(PipelineTest, ProbeAndHandlerHooks) {
    // Enough orders that a slow handler backs the 16-slot command ring up.
    std::vector<Command> commands;
    for (OrderId id = 1; id <= 20'000; ++id) {
        commands.push_back(Command::add_limit(id, Side::Buy, 100 + static_cast<Price>(id % 50),
                                              1));
        commands.push_back(Command::cancel(id));
    }
    ProbingSource source{commands};
    HookedHandler handler;
    PipelineConfig config;
    config.book = kBook;
    Pipeline<ProbingSource, HookedHandler, 16, 16> pipeline(config, source, handler);
    ASSERT_TRUE(source.probe.has_value()) << "attach() runs in the constructor";
    EXPECT_EQ(source.capacity, 16U);
    EXPECT_EQ(source.probe->depth(), 0U);
    ASSERT_TRUE(pipeline.start());
    pipeline.go();
    pipeline.join();

    EXPECT_GT(source.max_depth, 8U) << "the probe must see the ring back up";
    EXPECT_LE(source.max_depth, 16U);
    EXPECT_GT(handler.batch_ends, 0U);
    EXPECT_TRUE(handler.end_seen_before_batch_end);
    EXPECT_EQ(handler.messages_at_last_batch_end, handler.messages)
        << "the batch holding the end marker gets its on_batch_end too";
    EXPECT_GT(handler.idles, 0U);
}

}  // namespace
}  // namespace tachyon::test
