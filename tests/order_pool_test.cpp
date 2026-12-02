#include "tachyon/order_pool.hpp"

#include <gtest/gtest.h>

#include <cstddef>
#include <set>
#include <stdexcept>
#include <vector>

namespace tachyon::test {
namespace {

TEST(OrderPoolTest, HandsOutEverySlotThenReportsEmpty) {
    constexpr std::size_t kCapacity = 16;
    OrderPool pool(kCapacity);
    EXPECT_EQ(pool.capacity(), kCapacity);
    EXPECT_EQ(pool.available(), kCapacity);

    std::set<Order*> seen;
    for (std::size_t i = 0; i < kCapacity; ++i) {
        Order* order = pool.acquire();
        ASSERT_NE(order, nullptr) << "slot " << i;
        EXPECT_TRUE(pool.owns(*order));
        EXPECT_EQ(order->prev, nullptr);
        EXPECT_EQ(order->next, nullptr);
        EXPECT_TRUE(seen.insert(order).second) << "slot handed out twice";
    }
    EXPECT_EQ(pool.available(), 0U);
    EXPECT_TRUE(pool.full());
    EXPECT_EQ(pool.acquire(), nullptr);
    EXPECT_EQ(pool.acquire(), nullptr);  // stays empty, no corruption
}

TEST(OrderPoolTest, FreshPoolFillsSlabInAddressOrder) {
    OrderPool pool(8);
    Order* first = pool.acquire();
    for (std::size_t i = 1; i < 8; ++i) {
        EXPECT_EQ(pool.acquire(), first + i);
    }
}

TEST(OrderPoolTest, ReusesReleasedSlotsLastInFirstOut) {
    OrderPool pool(4);
    Order* a = pool.acquire();
    Order* b = pool.acquire();
    Order* c = pool.acquire();
    Order* d = pool.acquire();
    ASSERT_EQ(pool.acquire(), nullptr);

    pool.release(*b);
    pool.release(*d);
    EXPECT_EQ(pool.available(), 2U);
    EXPECT_FALSE(pool.full());

    EXPECT_EQ(pool.acquire(), d);  // most recently released first
    EXPECT_EQ(pool.acquire(), b);
    EXPECT_EQ(pool.acquire(), nullptr);

    pool.release(*a);
    pool.release(*c);
    EXPECT_EQ(pool.acquire(), c);
    EXPECT_EQ(pool.acquire(), a);
}

TEST(OrderPoolTest, SurvivesManyAcquireReleaseCycles) {
    constexpr std::size_t kCapacity = 32;
    OrderPool pool(kCapacity);
    std::vector<Order*> held;
    for (int round = 0; round < 100; ++round) {
        while (Order* order = pool.acquire()) {
            held.push_back(order);
        }
        ASSERT_EQ(held.size(), kCapacity);
        // Release in a different order each round.
        for (std::size_t i = 0; i < held.size(); ++i) {
            pool.release(*held[(i * 7 + static_cast<std::size_t>(round)) % held.size()]);
        }
        held.clear();
        ASSERT_EQ(pool.available(), kCapacity);
    }
}

TEST(OrderPoolTest, OwnsOnlyItsOwnSlots) {
    OrderPool pool(4);
    Order outside{};
    EXPECT_FALSE(pool.owns(outside));
    Order* inside = pool.acquire();
    EXPECT_TRUE(pool.owns(*inside));
}

TEST(OrderPoolTest, ZeroCapacityThrows) {
    EXPECT_THROW(OrderPool(0), std::invalid_argument);
}

}  // namespace
}  // namespace tachyon::test
