#include "tachyon/pipeline_messages.hpp"

#include "tachyon/spsc_ring.hpp"

#include "test_support.hpp"

#include <gtest/gtest.h>

#include <bit>
#include <cstdint>
#include <limits>

namespace tachyon::test {
namespace {

static_assert(RingItem<Command>);
static_assert(RingItem<Outbound>);

constexpr BookConfig kConfig{100, 200, 64};

// Each command must do exactly what the corresponding direct call does:
// same status, same events. Two books see the same history, one driven
// directly and one through apply().
class ApplyTest : public ::testing::Test {
protected:
    void expect_same(const Command& command, Status direct_status) {
        const Status via_apply = apply(applied_, command);
        EXPECT_EQ(via_apply, direct_status);
        EXPECT_EQ(applied_sink_.take(), direct_sink_.take());
    }

    RecordingSink direct_sink_;
    RecordingSink applied_sink_;
    TestBook direct_{kConfig, direct_sink_};
    TestBook applied_{kConfig, applied_sink_};
};

TEST_F(ApplyTest, AddLimit) {
    expect_same(Command::add_limit(1, Side::Sell, 150, 10),
                direct_.add_limit(1, Side::Sell, 150, 10));
    expect_same(Command::add_limit(2, Side::Buy, 151, 4),
                direct_.add_limit(2, Side::Buy, 151, 4));
    expect_same(Command::add_limit(3, Side::Buy, 999, 4),
                direct_.add_limit(3, Side::Buy, 999, 4));
}

TEST_F(ApplyTest, AddMarket) {
    expect_same(Command::add_limit(1, Side::Sell, 150, 10),
                direct_.add_limit(1, Side::Sell, 150, 10));
    expect_same(Command::add_market(2, Side::Buy, 25), direct_.add_market(2, Side::Buy, 25));
    expect_same(Command::add_market(3, Side::Sell, 0), direct_.add_market(3, Side::Sell, 0));
}

TEST_F(ApplyTest, CancelAndReduce) {
    expect_same(Command::add_limit(1, Side::Buy, 120, 10),
                direct_.add_limit(1, Side::Buy, 120, 10));
    expect_same(Command::reduce(1, 3), direct_.reduce(1, 3));
    expect_same(Command::reduce(1, 0), direct_.reduce(1, 0));
    expect_same(Command::cancel(1), direct_.cancel(1));
    expect_same(Command::cancel(1), direct_.cancel(1));  // now unknown
    expect_same(Command::reduce(7, 1), direct_.reduce(7, 1));
}

TEST(SeqDistance, CountsForward) {
    EXPECT_EQ(seq_distance(0, 0), 0U);
    EXPECT_EQ(seq_distance(5, 6), 1U);
    EXPECT_EQ(seq_distance(100, 1100), 1000U);
}

TEST(SeqDistance, IsCorrectAcrossTheWrap) {
    constexpr Seq kMax = std::numeric_limits<Seq>::max();
    EXPECT_EQ(seq_distance(kMax, 0), 1U);
    EXPECT_EQ(seq_distance(kMax - 9, 10), 20U);
    // Walking a counter across the wrap one step at a time: every step is
    // distance 1, and the total is the number of steps, even though the raw
    // value went from near-max to near-zero.
    const Seq start = kMax - 500;
    Seq seq = start;
    for (int i = 0; i < 1000; ++i) {
        const Seq next = seq + 1;
        ASSERT_EQ(seq_distance(seq, next), 1U) << "at " << seq;
        seq = next;
    }
    EXPECT_LT(seq, start) << "the counter did wrap";
    EXPECT_EQ(seq_distance(start, seq), 1000U);
}

TEST(CommandTest, PassthroughCarriesItsPayloadUnchanged) {
    // b goes through Command::price (a signed field) by bit_cast, so every
    // bit pattern must survive, including ones that are negative as i64.
    constexpr std::uint64_t kA = 0xFFFF'0000'1234'5678ULL;
    constexpr std::uint64_t kB = 0x8000'0000'0000'0001ULL;
    constexpr std::uint32_t kC = 0xDEAD'BEEFU;
    constexpr Command command = Command::passthrough(kA, kB, kC);
    static_assert(command.type == CommandType::Passthrough);
    EXPECT_EQ(command.id, kA);
    EXPECT_EQ(std::bit_cast<std::uint64_t>(command.price), kB);
    EXPECT_EQ(command.qty, kC);
}

}  // namespace
}  // namespace tachyon::test
