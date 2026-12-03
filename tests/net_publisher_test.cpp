// The report publisher behind the TCP gateway: both in the server's I/O
// loop, with the book on its own thread, and clients on loopback reading
// the reports the publisher writes.

#include "tachyon/net/gateway.hpp"
#include "tachyon/net/io_loop.hpp"
#include "tachyon/net/publisher.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/pipeline.hpp"

#include "net_shards.hpp"
#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <vector>

namespace tachyon::net::test {
namespace {

constexpr std::size_t kMaxOrders = 64;

// One or two shards, each with its own publisher; a test's sessions land
// wherever the kernel puts them, so with two shards a maker and its taker
// may be on different shards (their fills then cross shards) or not.
class PublisherTest : public ShardedServerTest {
protected:
    PublisherTest()
        : harness_(harness_config(shards()), [](SharedSessionState& shared) {
              return ReportPublisher(publisher_config(), shared);
          }) {
        EXPECT_TRUE(harness_.start());
    }
    ~PublisherTest() override { harness_.stop(); }

    static PublisherConfig publisher_config() {
        PublisherConfig c;
        c.max_orders = kMaxOrders;
        return c;
    }
    static HarnessConfig harness_config(std::size_t shards) {
        HarnessConfig c;
        c.shards = shards;
        c.max_sessions = 4;
        c.connection_numbers = 8;
        c.book = BookConfig{0, 1000, kMaxOrders};
        return c;
    }

    [[nodiscard]] std::uint16_t port() const { return harness_.port(); }

    // Logs on and returns the connection number from the LogonAck.
    static std::uint16_t logon(TestClient& client) {
        EXPECT_TRUE(client.connected());
        EXPECT_TRUE(client.logon());
        const std::vector<Report> ack = client.read(1);
        EXPECT_EQ(ack.size(), 1U);
        if (ack.empty()) {
            return 0;
        }
        EXPECT_EQ(ack[0].type, MsgType::LogonAck);
        EXPECT_EQ(ack[0].as<LogonAck>().header.session_seq, 1U);
        return ack[0].as<LogonAck>().session_id;
    }

    static NewLimit limit(std::uint64_t coid, std::uint8_t side, std::int64_t price,
                          std::uint32_t qty) {
        NewLimit m;
        m.coid = coid;
        m.side = side;
        m.price = price;
        m.qty = qty;
        return m;
    }

    // Asks the shard that owns the number.
    bool available(std::uint16_t number) {
        return harness_.shard_of_number(number).shared.number_available(number).load(
            std::memory_order_acquire);
    }

    ShardedHarness<ReportPublisher, 512, 4096> harness_;
};
INSTANTIATE_TEST_SUITE_P(Shards, PublisherTest, kShardCounts, shard_count_name);

TEST_P(PublisherTest, FillReportsReachTakerAndMakerWithTheirOwnIds) {
    TestClient maker(port());
    TestClient taker(port());
    const std::uint16_t maker_number = logon(maker);
    const std::uint16_t taker_number = logon(taker);
    EXPECT_NE(maker_number, taker_number);

    ASSERT_TRUE(maker.send(limit(7, kSideSell, 500, 10)));
    ASSERT_EQ(maker.read(1).size(), 1U);  // Accepted
    ASSERT_TRUE(taker.send(limit(7, kSideBuy, 501, 4)));  // the same coid

    const std::vector<Report> t = taker.read(2);
    ASSERT_EQ(t.size(), 2U);
    ASSERT_EQ(t[0].type, MsgType::Accepted);
    const auto accepted = t[0].as<Accepted>();
    EXPECT_EQ(accepted.header.session_seq, 2U);
    EXPECT_EQ(accepted.coid, 7U);
    EXPECT_EQ(accepted.price, 501);
    EXPECT_EQ(accepted.qty, 4U);
    EXPECT_EQ(accepted.side, kSideBuy);
    EXPECT_EQ(accepted.order_type, kOrderTypeLimit);
    ASSERT_EQ(t[1].type, MsgType::Fill);
    const auto taker_fill = t[1].as<Fill>();
    EXPECT_EQ(taker_fill.header.session_seq, 3U);
    EXPECT_EQ(taker_fill.coid, 7U);
    EXPECT_EQ(taker_fill.price, 500);  // the resting order's price
    EXPECT_EQ(taker_fill.qty, 4U);
    EXPECT_EQ(taker_fill.side, kSideBuy);
    EXPECT_EQ(taker_fill.liquidity, kLiquidityTaker);

    const std::vector<Report> m = maker.read(1);
    ASSERT_EQ(m.size(), 1U);
    ASSERT_EQ(m[0].type, MsgType::Fill);
    const auto maker_fill = m[0].as<Fill>();
    EXPECT_EQ(maker_fill.header.session_seq, 3U);
    EXPECT_EQ(maker_fill.coid, 7U);
    EXPECT_EQ(maker_fill.price, 500);
    EXPECT_EQ(maker_fill.qty, 4U);
    EXPECT_EQ(maker_fill.side, kSideSell);
    EXPECT_EQ(maker_fill.liquidity, kLiquidityMaker);
    EXPECT_EQ(maker_fill.order_type, kOrderTypeLimit);
}

TEST_P(PublisherTest, CancelReduceAndMarketRemainderReports) {
    TestClient client(port());
    logon(client);
    ASSERT_TRUE(client.send(limit(1, kSideBuy, 300, 10)));
    Reduce reduce;
    reduce.coid = 1;
    reduce.reduce_by = 4;
    ASSERT_TRUE(client.send(reduce));
    Cancel cancel;
    cancel.coid = 1;
    ASSERT_TRUE(client.send(cancel));
    NewMarket market;
    market.coid = 2;
    market.qty = 5;
    market.side = kSideSell;
    ASSERT_TRUE(client.send(market));  // empty book: Accepted, Cancelled

    const std::vector<Report> r = client.read(5);
    ASSERT_EQ(r.size(), 5U);
    EXPECT_EQ(r[0].type, MsgType::Accepted);
    ASSERT_EQ(r[1].type, MsgType::Reduced);
    EXPECT_EQ(r[1].as<Reduced>().qty, 6U);
    ASSERT_EQ(r[2].type, MsgType::Cancelled);
    EXPECT_EQ(r[2].as<Cancelled>().coid, 1U);
    EXPECT_EQ(r[2].as<Cancelled>().qty, 6U);
    EXPECT_EQ(r[2].as<Cancelled>().order_type, kOrderTypeLimit);
    ASSERT_EQ(r[3].type, MsgType::Accepted);
    EXPECT_EQ(r[3].as<Accepted>().order_type, kOrderTypeMarket);
    ASSERT_EQ(r[4].type, MsgType::Cancelled);
    EXPECT_EQ(r[4].as<Cancelled>().coid, 2U);
    EXPECT_EQ(r[4].as<Cancelled>().qty, 5U);
    EXPECT_EQ(r[4].as<Cancelled>().order_type, kOrderTypeMarket);
    for (std::size_t i = 0; i < r.size(); ++i) {
        // LogonAck was 1.
        EXPECT_EQ(read_message<Header>(r[i].bytes).session_seq, i + 2);
    }
}

TEST_P(PublisherTest, RejectsNameTheRequestThatFailed) {
    TestClient client(port());
    logon(client);
    ASSERT_TRUE(client.send(limit(1, kSideBuy, 5000, 10)));  // book is 0..1000
    NewMarket market;
    market.coid = 2;  // qty 0
    ASSERT_TRUE(client.send(market));
    Cancel cancel;
    cancel.coid = 3;
    ASSERT_TRUE(client.send(cancel));
    Reduce reduce;
    reduce.coid = 4;
    reduce.reduce_by = 1;
    ASSERT_TRUE(client.send(reduce));
    ASSERT_TRUE(client.send(limit(kMaxClientOrderId + 1, kSideBuy, 100, 1)));  // gateway's

    const std::vector<Report> r = client.read(5);
    ASSERT_EQ(r.size(), 5U);
    struct Expected {
        std::uint64_t coid;
        RejectReason reason;
        MsgType type;
    };
    const Expected expected[] = {
        {1, RejectReason::PriceOutOfRange, MsgType::NewLimit},
        {2, RejectReason::ZeroQuantity, MsgType::NewMarket},
        {3, RejectReason::UnknownOrderId, MsgType::Cancel},
        {4, RejectReason::UnknownOrderId, MsgType::Reduce},
        {kMaxClientOrderId + 1, RejectReason::ClientOrderIdTooLarge, MsgType::NewLimit},
    };
    for (std::size_t i = 0; i < r.size(); ++i) {
        SCOPED_TRACE(i);
        ASSERT_EQ(r[i].type, MsgType::Rejected);
        const auto rejected = r[i].as<Rejected>();
        EXPECT_EQ(rejected.coid, expected[i].coid);
        EXPECT_EQ(rejected.reason, expected[i].reason);
        EXPECT_EQ(rejected.rejected_type, expected[i].type);
    }
}

// Approval fix 1: a closed session's number stays unavailable while any of
// its orders rest, and becomes available when the last one leaves the book.
TEST_P(PublisherTest, ClosedNumberIsReleasedOnlyWhenItsLastOrderLeaves) {
    TestClient survivor(port());
    logon(survivor);
    std::uint16_t number = 0;
    {
        TestClient leaver(port());
        number = logon(leaver);
        ASSERT_TRUE(leaver.send(limit(1, kSideSell, 600, 5)));
        ASSERT_TRUE(leaver.send(limit(2, kSideSell, 601, 5)));
        ASSERT_EQ(leaver.read(2).size(), 2U);
        ASSERT_TRUE(leaver.send(Logout{}));
        ASSERT_TRUE(leaver.wait_for_close());
    }
    EXPECT_FALSE(available(number));

    // Fills order 1 in full and order 2 in part: one still rests.
    ASSERT_TRUE(survivor.send(limit(1, kSideBuy, 601, 7)));
    ASSERT_EQ(survivor.read(3).size(), 3U);  // Accepted, Fill, Fill
    EXPECT_FALSE(available(number));

    // The last of it.
    ASSERT_TRUE(survivor.send(limit(2, kSideBuy, 601, 3)));
    ASSERT_EQ(survivor.read(2).size(), 2U);  // Accepted, Fill
    EXPECT_TRUE(wait_until([&] { return available(number); }));
}

TEST_P(PublisherTest, ClosedNumberIsReleasedWhenItsLastOrderIsCancelledOrNeverRested) {
    std::uint16_t number = 0;
    {
        TestClient client(port());
        number = logon(client);
        NewMarket market;  // never rests
        market.coid = 1;
        market.qty = 5;
        ASSERT_TRUE(client.send(market));
        ASSERT_TRUE(client.send(limit(2, kSideBuy, 100, 5)));
        Cancel cancel;
        cancel.coid = 2;
        ASSERT_TRUE(client.send(cancel));
        ASSERT_EQ(client.read(4).size(), 4U);
        ASSERT_TRUE(client.send(Logout{}));
        ASSERT_TRUE(client.wait_for_close());
    }
    EXPECT_TRUE(wait_until([&] { return available(number); }));
}

}  // namespace
}  // namespace tachyon::net::test
