#include "tachyon/order_book.hpp"

#include "test_support.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <limits>
#include <optional>
#include <stdexcept>
#include <vector>

namespace tachyon::test {
namespace {

using Ids = std::vector<OrderId>;
using Events = std::vector<Event>;

constexpr Price kMinPrice = 100;
constexpr Price kMaxPrice = 199;
constexpr std::size_t kMaxOrders = 64;

class OrderBookTest : public ::testing::Test {
protected:
    // Adds a limit order that must be accepted, then drops its events so
    // each test only sees the events of the step it is checking.
    void place(OrderId id, Side side, Price price, Qty qty) {
        ASSERT_EQ(book.add_limit(id, side, price, qty), Status::Ok);
        sink.events.clear();
    }

    // The live order with `id`. If there is none, the test fails instead of
    // dereferencing a null pointer.
    const Order& live(OrderId id) {
        const Order* order = book.find(id);
        if (order == nullptr) {
            ADD_FAILURE() << "order " << id << " is not live";
            return missing_;
        }
        return *order;
    }

    RecordingSink sink;
    TestBook book{BookConfig{kMinPrice, kMaxPrice, kMaxOrders}, sink};

private:
    Order missing_{};
};

// ---- Resting and matching ----

TEST_F(OrderBookTest, RestsWhenBookIsEmpty) {
    EXPECT_EQ(book.add_limit(1, Side::Buy, 150, 10), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(1, Side::Buy, 150, 10)}));
    EXPECT_EQ(book.best_bid(), 150);
    EXPECT_EQ(book.best_ask(), std::nullopt);
    EXPECT_EQ(book.level(Side::Buy, 150).total_qty, 10U);
    EXPECT_EQ(book.level(Side::Buy, 150).order_count, 1U);
    EXPECT_EQ(live(1).qty, 10U);
    EXPECT_EQ(book.live_orders(), 1U);
}

TEST_F(OrderBookTest, FullyFillsAgainstSingleRestingOrder) {
    place(1, Side::Sell, 150, 10);

    // The buy is willing to pay 155 but trades at the resting order's 150.
    EXPECT_EQ(book.add_limit(2, Side::Buy, 155, 10), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(2, Side::Buy, 155, 10),
                                   Event::fill(2, 1, Side::Buy, 150, 10)}));
    EXPECT_EQ(book.best_bid(), std::nullopt);
    EXPECT_EQ(book.best_ask(), std::nullopt);
    EXPECT_EQ(book.find(1), nullptr);
    EXPECT_EQ(book.find(2), nullptr);
    EXPECT_EQ(book.live_orders(), 0U);
}

TEST_F(OrderBookTest, PartialFillLeavesRemainderResting) {
    place(1, Side::Sell, 150, 4);

    EXPECT_EQ(book.add_limit(2, Side::Buy, 150, 10), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(2, Side::Buy, 150, 10),
                                   Event::fill(2, 1, Side::Buy, 150, 4)}));
    EXPECT_EQ(book.best_ask(), std::nullopt);
    EXPECT_EQ(book.best_bid(), 150);
    EXPECT_EQ(live(2).qty, 6U);
    EXPECT_EQ(book.level(Side::Buy, 150).total_qty, 6U);
}

TEST_F(OrderBookTest, PartialFillOfRestingOrderKeepsItAtHead) {
    place(1, Side::Sell, 150, 10);
    place(2, Side::Sell, 150, 10);

    EXPECT_EQ(book.add_limit(3, Side::Buy, 150, 4), Status::Ok);

    EXPECT_EQ(queue_ids(book, Side::Sell, 150), (Ids{1, 2}));
    EXPECT_EQ(live(1).qty, 6U);
    EXPECT_EQ(book.level(Side::Sell, 150).total_qty, 16U);
    EXPECT_EQ(book.find(3), nullptr);  // fully filled taker never rests
}

TEST_F(OrderBookTest, AggressiveOrderSweepsThreeLevels) {
    // Levels with gaps between them, so the next-best scan has to skip
    // empty levels.
    place(1, Side::Sell, 101, 5);
    place(2, Side::Sell, 103, 5);
    place(3, Side::Sell, 107, 5);
    place(4, Side::Sell, 120, 5);  // beyond the buy's limit: must not trade

    EXPECT_EQ(book.add_limit(9, Side::Buy, 110, 18), Status::Ok);

    // Each fill is at the resting order's price, never the taker's 110.
    EXPECT_EQ(sink.take(), (Events{Event::accepted(9, Side::Buy, 110, 18),
                                   Event::fill(9, 1, Side::Buy, 101, 5),
                                   Event::fill(9, 2, Side::Buy, 103, 5),
                                   Event::fill(9, 3, Side::Buy, 107, 5)}));
    EXPECT_EQ(book.best_ask(), 120);
    EXPECT_EQ(book.best_bid(), 110);
    EXPECT_EQ(live(9).qty, 3U);
    EXPECT_EQ(book.live_orders(), 2U);
}

TEST_F(OrderBookTest, SamePriceFillsInFifoOrder) {
    place(1, Side::Sell, 150, 10);
    place(2, Side::Sell, 150, 10);
    place(3, Side::Sell, 150, 10);

    EXPECT_EQ(book.add_limit(4, Side::Buy, 150, 25), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(4, Side::Buy, 150, 25),
                                   Event::fill(4, 1, Side::Buy, 150, 10),
                                   Event::fill(4, 2, Side::Buy, 150, 10),
                                   Event::fill(4, 3, Side::Buy, 150, 5)}));
    EXPECT_EQ(queue_ids(book, Side::Sell, 150), (Ids{3}));
    EXPECT_EQ(live(3).qty, 5U);
}

TEST_F(OrderBookTest, LimitOrderClearsOppositeSideThenRests) {
    place(1, Side::Sell, 150, 5);
    place(2, Side::Sell, 152, 5);

    // One call empties the whole ask side and makes the remainder the best bid.
    EXPECT_EQ(book.add_limit(3, Side::Buy, 155, 12), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(3, Side::Buy, 155, 12),
                                   Event::fill(3, 1, Side::Buy, 150, 5),
                                   Event::fill(3, 2, Side::Buy, 152, 5)}));
    EXPECT_EQ(book.best_ask(), std::nullopt);
    EXPECT_EQ(book.best_bid(), 155);
    EXPECT_EQ(live(3).qty, 2U);
}

TEST_F(OrderBookTest, MatchesAtRangeEdges) {
    place(1, Side::Buy, kMinPrice, 5);
    place(2, Side::Sell, kMaxPrice, 5);

    EXPECT_EQ(book.add_limit(3, Side::Sell, kMinPrice, 5), Status::Ok);
    EXPECT_EQ(book.add_limit(4, Side::Buy, kMaxPrice, 5), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(3, Side::Sell, kMinPrice, 5),
                                   Event::fill(3, 1, Side::Sell, kMinPrice, 5),
                                   Event::accepted(4, Side::Buy, kMaxPrice, 5),
                                   Event::fill(4, 2, Side::Buy, kMaxPrice, 5)}));
    EXPECT_EQ(book.live_orders(), 0U);
}

// ---- Cancel ----

TEST_F(OrderBookTest, CancelHeadOfLevel) {
    place(1, Side::Buy, 150, 10);
    place(2, Side::Buy, 150, 20);
    place(3, Side::Buy, 150, 30);

    EXPECT_EQ(book.cancel(1), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::cancelled(1, Side::Buy, 150, 10)}));
    EXPECT_EQ(queue_ids(book, Side::Buy, 150), (Ids{2, 3}));
    EXPECT_EQ(book.level(Side::Buy, 150).total_qty, 50U);
    EXPECT_EQ(book.level(Side::Buy, 150).order_count, 2U);
    EXPECT_EQ(book.find(1), nullptr);
}

TEST_F(OrderBookTest, CancelMiddleOfLevel) {
    place(1, Side::Buy, 150, 10);
    place(2, Side::Buy, 150, 20);
    place(3, Side::Buy, 150, 30);

    EXPECT_EQ(book.cancel(2), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::cancelled(2, Side::Buy, 150, 20)}));
    EXPECT_EQ(queue_ids(book, Side::Buy, 150), (Ids{1, 3}));
    EXPECT_EQ(book.level(Side::Buy, 150).total_qty, 40U);
}

TEST_F(OrderBookTest, CancelTailOfLevel) {
    place(1, Side::Buy, 150, 10);
    place(2, Side::Buy, 150, 20);
    place(3, Side::Buy, 150, 30);

    EXPECT_EQ(book.cancel(3), Status::Ok);
    // A new order must append after the new tail, not the cancelled one.
    place(4, Side::Buy, 150, 40);

    EXPECT_EQ(queue_ids(book, Side::Buy, 150), (Ids{1, 2, 4}));
    EXPECT_EQ(book.level(Side::Buy, 150).tail, book.find(4));
    EXPECT_EQ(book.level(Side::Buy, 150).total_qty, 70U);
}

TEST_F(OrderBookTest, CancelLastOrderAtBestBidUpdatesBestBid) {
    place(1, Side::Buy, 150, 10);
    place(2, Side::Buy, 140, 10);

    EXPECT_EQ(book.cancel(1), Status::Ok);
    EXPECT_EQ(book.best_bid(), 140);

    EXPECT_EQ(book.cancel(2), Status::Ok);
    EXPECT_EQ(book.best_bid(), std::nullopt);
}

TEST_F(OrderBookTest, CancelLastOrderAtBestAskUpdatesBestAsk) {
    place(1, Side::Sell, 150, 10);
    place(2, Side::Sell, 160, 10);

    EXPECT_EQ(book.cancel(1), Status::Ok);
    EXPECT_EQ(book.best_ask(), 160);

    EXPECT_EQ(book.cancel(2), Status::Ok);
    EXPECT_EQ(book.best_ask(), std::nullopt);
}

TEST_F(OrderBookTest, CancelAwayFromBestLeavesBestUnchanged) {
    place(1, Side::Buy, 150, 10);
    place(2, Side::Buy, 120, 10);

    EXPECT_EQ(book.cancel(2), Status::Ok);

    EXPECT_EQ(book.best_bid(), 150);
    EXPECT_TRUE(book.level(Side::Buy, 120).empty());
}

// ---- Reduce ----

TEST_F(OrderBookTest, ReduceKeepsQueuePosition) {
    place(1, Side::Sell, 150, 10);
    place(2, Side::Sell, 150, 10);

    EXPECT_EQ(book.reduce(1, 4), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::reduced(1, Side::Sell, 150, 6)}));
    EXPECT_EQ(queue_ids(book, Side::Sell, 150), (Ids{1, 2}));
    EXPECT_EQ(book.level(Side::Sell, 150).total_qty, 16U);

    // Order 1 is still first in line.
    EXPECT_EQ(book.add_limit(3, Side::Buy, 150, 6), Status::Ok);
    EXPECT_EQ(sink.take(), (Events{Event::accepted(3, Side::Buy, 150, 6),
                                   Event::fill(3, 1, Side::Buy, 150, 6)}));
    EXPECT_EQ(queue_ids(book, Side::Sell, 150), (Ids{2}));
}

TEST_F(OrderBookTest, ReduceByRemainingOrMoreRemovesOrder) {
    place(1, Side::Sell, 150, 10);
    place(2, Side::Sell, 160, 10);

    EXPECT_EQ(book.reduce(1, 10), Status::Ok);
    EXPECT_EQ(book.reduce(2, 500), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::cancelled(1, Side::Sell, 150, 10),
                                   Event::cancelled(2, Side::Sell, 160, 10)}));
    EXPECT_EQ(book.best_ask(), std::nullopt);
    EXPECT_EQ(book.live_orders(), 0U);
}

// ---- Market orders ----

TEST_F(OrderBookTest, MarketOrderOnEmptyBookCancelsRemainder) {
    EXPECT_EQ(book.add_market(1, Side::Buy, 10), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted_market(1, Side::Buy, 10),
                                   Event::cancelled_market(1, Side::Buy, 10)}));
    EXPECT_EQ(book.best_bid(), std::nullopt);
    EXPECT_EQ(book.find(1), nullptr);
    EXPECT_EQ(book.live_orders(), 0U);
}

TEST_F(OrderBookTest, MarketOrderOnThinBookFillsAvailableAndCancelsRest) {
    place(1, Side::Buy, 150, 3);
    place(2, Side::Buy, kMinPrice, 4);  // a market order reaches every price in range

    EXPECT_EQ(book.add_market(3, Side::Sell, 10), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted_market(3, Side::Sell, 10),
                                   Event::fill(3, 1, Side::Sell, 150, 3, OrderType::Market),
                                   Event::fill(3, 2, Side::Sell, kMinPrice, 4, OrderType::Market),
                                   Event::cancelled_market(3, Side::Sell, 3)}));
    EXPECT_EQ(book.best_bid(), std::nullopt);
    EXPECT_EQ(book.live_orders(), 0U);
}

TEST_F(OrderBookTest, MarketOrderFullyFilledHasNoCancel) {
    place(1, Side::Sell, kMaxPrice, 5);
    place(2, Side::Sell, kMaxPrice, 5);

    EXPECT_EQ(book.add_market(3, Side::Buy, 5), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted_market(3, Side::Buy, 5),
                                   Event::fill(3, 1, Side::Buy, kMaxPrice, 5, OrderType::Market)}));
    EXPECT_EQ(queue_ids(book, Side::Sell, kMaxPrice), (Ids{2}));
}

// Regression: market order events used to report price 0, which is
// indistinguishable from a limit order at price 0 in a book whose range
// includes 0. order_type now tells them apart.
TEST(OrderBookMarketTypeTest, MarketEventsAreDistinguishableFromLimitAtPriceZero) {
    RecordingSink sink;
    TestBook book(BookConfig{0, 10, 8}, sink);

    ASSERT_EQ(book.add_limit(1, Side::Buy, 0, 5), Status::Ok);
    ASSERT_EQ(book.add_market(2, Side::Sell, 8), Status::Ok);
    ASSERT_EQ(book.add_market(3, Side::Buy, 0), Status::ZeroQuantity);

    const Events events = sink.take();
    ASSERT_EQ(events.size(), 5U);
    // Limit buy at 0.
    EXPECT_EQ(events[0], Event::accepted(1, Side::Buy, 0, 5));
    EXPECT_EQ(events[0].order_type, OrderType::Limit);
    // Market sell: accepted, trades at the limit's price 0, remainder cancelled.
    EXPECT_EQ(events[1], Event::accepted_market(2, Side::Sell, 8));
    EXPECT_EQ(events[1].order_type, OrderType::Market);
    EXPECT_EQ(events[2], Event::fill(2, 1, Side::Sell, 0, 5, OrderType::Market));
    EXPECT_EQ(events[3], Event::cancelled_market(2, Side::Sell, 3));
    EXPECT_EQ(events[3].order_type, OrderType::Market);
    EXPECT_EQ(events[4], Event::rejected_market(3, Status::ZeroQuantity, Side::Buy, 0));
    EXPECT_EQ(events[4].order_type, OrderType::Market);
    // Same fields apart from order_type: the events differ only through it.
    EXPECT_NE(events[1], Event::accepted(2, Side::Sell, 0, 8));
    EXPECT_NE(events[3], Event::cancelled(2, Side::Sell, 0, 3));
}

// ---- Rejects: each returns a code, emits one Rejected event, and leaves the book unchanged ----

TEST_F(OrderBookTest, RejectsZeroQuantity) {
    place(1, Side::Buy, 150, 10);

    EXPECT_EQ(book.add_limit(2, Side::Buy, 150, 0), Status::ZeroQuantity);
    EXPECT_EQ(book.add_market(3, Side::Sell, 0), Status::ZeroQuantity);
    EXPECT_EQ(book.reduce(1, 0), Status::ZeroQuantity);

    EXPECT_EQ(sink.take(), (Events{Event::rejected(2, Status::ZeroQuantity, Side::Buy, 150, 0),
                                   Event::rejected_market(3, Status::ZeroQuantity, Side::Sell, 0),
                                   Event::rejected(1, Status::ZeroQuantity, Side::Buy, 0, 0)}));
    EXPECT_EQ(live(1).qty, 10U);
    EXPECT_EQ(book.live_orders(), 1U);
}

TEST_F(OrderBookTest, RejectsPriceBelowRange) {
    EXPECT_EQ(book.add_limit(1, Side::Buy, kMinPrice - 1, 10), Status::PriceOutOfRange);

    EXPECT_EQ(sink.take(), (Events{Event::rejected(1, Status::PriceOutOfRange, Side::Buy,
                                                   kMinPrice - 1, 10)}));
    EXPECT_EQ(book.live_orders(), 0U);
}

TEST_F(OrderBookTest, RejectsPriceAboveRange) {
    // Even an order that would cross is rejected if its price is out of range.
    place(1, Side::Sell, 150, 10);

    EXPECT_EQ(book.add_limit(2, Side::Buy, kMaxPrice + 1, 10), Status::PriceOutOfRange);

    EXPECT_EQ(sink.take(), (Events{Event::rejected(2, Status::PriceOutOfRange, Side::Buy,
                                                   kMaxPrice + 1, 10)}));
    EXPECT_EQ(book.level(Side::Sell, 150).total_qty, 10U);
}

TEST_F(OrderBookTest, RejectsExtremePrices) {
    constexpr Price kLowest = std::numeric_limits<Price>::min();
    constexpr Price kHighest = std::numeric_limits<Price>::max();

    EXPECT_EQ(book.add_limit(1, Side::Buy, kLowest, 1), Status::PriceOutOfRange);
    EXPECT_EQ(book.add_limit(1, Side::Sell, kHighest, 1), Status::PriceOutOfRange);
}

TEST_F(OrderBookTest, RejectsDuplicateOrderId) {
    place(1, Side::Buy, 150, 10);

    EXPECT_EQ(book.add_limit(1, Side::Sell, 160, 5), Status::DuplicateOrderId);
    EXPECT_EQ(book.add_market(1, Side::Sell, 5), Status::DuplicateOrderId);

    EXPECT_EQ(sink.take(),
              (Events{Event::rejected(1, Status::DuplicateOrderId, Side::Sell, 160, 5),
                      Event::rejected_market(1, Status::DuplicateOrderId, Side::Sell, 5)}));
    // The live order is untouched: the market sell must not have traded.
    EXPECT_EQ(live(1).qty, 10U);
    EXPECT_EQ(live(1).side, Side::Buy);
    EXPECT_EQ(book.best_ask(), std::nullopt);
}

TEST_F(OrderBookTest, RejectsUnknownIdOnCancel) {
    place(1, Side::Buy, 150, 10);
    EXPECT_EQ(book.cancel(1), Status::Ok);
    sink.events.clear();

    EXPECT_EQ(book.cancel(1), Status::UnknownOrderId);           // already cancelled
    EXPECT_EQ(book.cancel(2), Status::UnknownOrderId);           // never existed
    EXPECT_EQ(book.cancel(kMaxOrders), Status::UnknownOrderId);  // never existed either

    EXPECT_EQ(sink.take(), (Events{Event::rejected(1, Status::UnknownOrderId, Side::Buy, 0, 0),
                                   Event::rejected(2, Status::UnknownOrderId, Side::Buy, 0, 0),
                                   Event::rejected(kMaxOrders, Status::UnknownOrderId,
                                                   Side::Buy, 0, 0)}));
}

TEST_F(OrderBookTest, RejectsUnknownIdOnReduce) {
    EXPECT_EQ(book.reduce(5, 1), Status::UnknownOrderId);
    EXPECT_EQ(book.reduce(kMaxOrders, 1), Status::UnknownOrderId);

    EXPECT_EQ(sink.take(), (Events{Event::rejected(5, Status::UnknownOrderId, Side::Buy, 0, 1),
                                   Event::rejected(kMaxOrders, Status::UnknownOrderId,
                                                   Side::Buy, 0, 1)}));
}

TEST_F(OrderBookTest, ReusesIdAfterFillAndAfterCancel) {
    // Reuse after the resting order is filled.
    place(7, Side::Sell, 150, 5);
    place(8, Side::Buy, 150, 5);
    ASSERT_EQ(book.find(7), nullptr);
    EXPECT_EQ(book.add_limit(7, Side::Buy, 140, 3), Status::Ok);
    EXPECT_EQ(live(7).side, Side::Buy);

    // Reuse after cancel.
    EXPECT_EQ(book.cancel(7), Status::Ok);
    EXPECT_EQ(book.add_limit(7, Side::Sell, 160, 4), Status::Ok);
    EXPECT_EQ(live(7).price, 160);
    EXPECT_EQ(live(7).qty, 4U);

    // A taker that filled completely never rested, so its id is free too.
    EXPECT_EQ(book.add_limit(8, Side::Buy, 145, 1), Status::Ok);
    EXPECT_EQ(book.live_orders(), 2U);
}

// ---- Client-chosen ids ----

TEST_F(OrderBookTest, AcceptsArbitrarySparseIds) {
    constexpr OrderId kMax = std::numeric_limits<OrderId>::max();
    constexpr OrderId kHigh = OrderId{1} << 63;
    constexpr OrderId kOdd = 0xDEAD'BEEF'CAFE'F00DULL;

    place(kMax, Side::Sell, 150, 5);
    place(kHigh, Side::Sell, 150, 5);
    place(0, Side::Buy, 140, 7);
    place(kOdd, Side::Buy, 140, 3);
    EXPECT_EQ(book.live_orders(), 4U);
    EXPECT_EQ(queue_ids(book, Side::Sell, 150), (Ids{kMax, kHigh}));
    EXPECT_EQ(queue_ids(book, Side::Buy, 140), (Ids{0, kOdd}));

    // Fills, reduce and cancel all find orders by these ids.
    EXPECT_EQ(book.add_limit(kMax - 1, Side::Buy, 150, 6), Status::Ok);
    EXPECT_EQ(book.reduce(kOdd, 1), Status::Ok);
    EXPECT_EQ(book.cancel(0), Status::Ok);
    EXPECT_EQ(sink.take(), (Events{Event::accepted(kMax - 1, Side::Buy, 150, 6),
                                   Event::fill(kMax - 1, kMax, Side::Buy, 150, 5),
                                   Event::fill(kMax - 1, kHigh, Side::Buy, 150, 1),
                                   Event::reduced(kOdd, Side::Buy, 140, 2),
                                   Event::cancelled(0, Side::Buy, 140, 7)}));
    EXPECT_EQ(book.find(kMax), nullptr);
    EXPECT_EQ(live(kHigh).qty, 4U);
    EXPECT_EQ(book.find(0), nullptr);
    EXPECT_EQ(book.live_orders(), 2U);
}

TEST_F(OrderBookTest, IdsSharingLowBitsFillTheBook) {
    // kMaxOrders ids that differ only in their top 32 bits.
    for (OrderId k = 0; k < kMaxOrders; ++k) {
        place(k << 32, Side::Buy, kMinPrice + static_cast<Price>(k % 10), 1);
    }
    EXPECT_EQ(book.live_orders(), kMaxOrders);
    for (OrderId k = 0; k < kMaxOrders; k += 2) {
        EXPECT_EQ(book.cancel(k << 32), Status::Ok);
    }
    for (OrderId k = 0; k < kMaxOrders; ++k) {
        EXPECT_EQ(book.find(k << 32) != nullptr, k % 2 == 1) << k;
    }
}

// ---- Capacity: BookFull ----

// A 4-order book, filled with two bids at 150 and two asks at 160.
class FullBookTest : public ::testing::Test {
protected:
    static constexpr std::size_t kCapacity = 4;

    void SetUp() override {
        ASSERT_EQ(book.add_limit(1, Side::Buy, 150, 5), Status::Ok);
        ASSERT_EQ(book.add_limit(2, Side::Buy, 150, 5), Status::Ok);
        ASSERT_EQ(book.add_limit(3, Side::Sell, 160, 5), Status::Ok);
        ASSERT_EQ(book.add_limit(4, Side::Sell, 160, 5), Status::Ok);
        ASSERT_EQ(book.live_orders(), kCapacity);
        sink.events.clear();
    }

    RecordingSink sink;
    TestBook book{BookConfig{kMinPrice, kMaxPrice, kCapacity}, sink};
};

TEST_F(FullBookTest, RejectsNonCrossingLimitWithoutSideEffects) {
    EXPECT_EQ(book.add_limit(10, Side::Buy, 155, 1), Status::BookFull);   // inside the spread
    EXPECT_EQ(book.add_limit(11, Side::Buy, 159, 1), Status::BookFull);   // one tick short
    EXPECT_EQ(book.add_limit(12, Side::Sell, 199, 1), Status::BookFull);  // deep on its side
    EXPECT_EQ(book.add_limit(13, Side::Sell, 151, 1), Status::BookFull);

    EXPECT_EQ(sink.take(), (Events{Event::rejected(10, Status::BookFull, Side::Buy, 155, 1),
                                   Event::rejected(11, Status::BookFull, Side::Buy, 159, 1),
                                   Event::rejected(12, Status::BookFull, Side::Sell, 199, 1),
                                   Event::rejected(13, Status::BookFull, Side::Sell, 151, 1)}));
    EXPECT_EQ(book.live_orders(), kCapacity);
    EXPECT_EQ(queue_ids(book, Side::Buy, 150), (Ids{1, 2}));
    EXPECT_EQ(queue_ids(book, Side::Sell, 160), (Ids{3, 4}));
    EXPECT_EQ(book.find(10), nullptr);
}

TEST_F(FullBookTest, DuplicateIdTakesPrecedenceOverBookFull) {
    EXPECT_EQ(book.add_limit(1, Side::Buy, 155, 1), Status::DuplicateOrderId);
}

TEST_F(FullBookTest, CrossingOrderIsAcceptedAndItsRemainderRests) {
    // Crosses the best ask, eats both asks at 160 and rests 2 at 160:
    // the slots the makers released make room for it.
    EXPECT_EQ(book.add_limit(20, Side::Buy, 160, 12), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(20, Side::Buy, 160, 12),
                                   Event::fill(20, 3, Side::Buy, 160, 5),
                                   Event::fill(20, 4, Side::Buy, 160, 5)}));
    EXPECT_EQ(book.live_orders(), 3U);
    const Order* rested = book.find(20);
    ASSERT_NE(rested, nullptr);
    EXPECT_EQ(rested->qty, 2U);
    EXPECT_EQ(book.best_bid(), 160);
    EXPECT_EQ(book.best_ask(), std::nullopt);
}

TEST_F(FullBookTest, CrossingOrderFullyFilledNeedsNoSlot) {
    EXPECT_EQ(book.add_limit(21, Side::Sell, 150, 3), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted(21, Side::Sell, 150, 3),
                                   Event::fill(21, 1, Side::Sell, 150, 3)}));
    EXPECT_EQ(book.live_orders(), kCapacity);
    EXPECT_EQ(book.find(21), nullptr);
}

TEST_F(FullBookTest, MarketOrderIsNeverBookFull) {
    EXPECT_EQ(book.add_market(30, Side::Sell, 2), Status::Ok);

    EXPECT_EQ(sink.take(), (Events{Event::accepted_market(30, Side::Sell, 2),
                                   Event::fill(30, 1, Side::Sell, 150, 2, OrderType::Market)}));
    EXPECT_EQ(book.live_orders(), kCapacity);
}

TEST_F(FullBookTest, CancelFreesASlot) {
    ASSERT_EQ(book.add_limit(40, Side::Buy, 155, 1), Status::BookFull);
    ASSERT_EQ(book.cancel(2), Status::Ok);
    EXPECT_EQ(book.add_limit(40, Side::Buy, 155, 1), Status::Ok);
    EXPECT_EQ(book.best_bid(), 155);
    EXPECT_EQ(book.add_limit(41, Side::Buy, 155, 1), Status::BookFull);
}

// ---- Construction ----

TEST(OrderBookConfigTest, InvalidConfigThrows) {
    RecordingSink sink;
    constexpr Price kLowest = std::numeric_limits<Price>::min();
    constexpr Price kHighest = std::numeric_limits<Price>::max();
    const auto levels = static_cast<Price>(kMaxPriceLevels);

    EXPECT_THROW(TestBook(BookConfig{200, 100, 8}, sink), std::invalid_argument);
    EXPECT_THROW(TestBook(BookConfig{0, levels, 8}, sink), std::invalid_argument);
    // The full int64 range would overflow a signed max - min.
    EXPECT_THROW(TestBook(BookConfig{kLowest, kHighest, 8}, sink), std::invalid_argument);
    EXPECT_THROW(TestBook(BookConfig{0, 10, 0}, sink), std::invalid_argument);

    // Exactly kMaxPriceLevels levels, and a single-price book, are both valid.
    EXPECT_NO_THROW(TestBook(BookConfig{0, levels - 1, 8}, sink));
    EXPECT_NO_THROW(TestBook(BookConfig{-5, -5, 1}, sink));
}

}  // namespace
}  // namespace tachyon::test
