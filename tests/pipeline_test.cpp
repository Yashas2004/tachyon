#include "tachyon/pipeline.hpp"

#include "pipeline_test_support.hpp"
#include "test_support.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>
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

}  // namespace
}  // namespace tachyon::test
