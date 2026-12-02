#include "tachyon/order_id_map.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <stdexcept>
#include <unordered_map>
#include <vector>

namespace tachyon::test {
namespace {

// Home slot = id mod table size. Makes collisions and wraparound exact and
// easy to read in a test: with a 16-slot table, ids 3, 19 and 35 all hash
// to slot 3.
struct IdentityHash {
    static constexpr std::size_t slot(OrderId id, unsigned bits) noexcept {
        return static_cast<std::size_t>(id & ((std::uint64_t{1} << bits) - 1));
    }
};

using IdentityMap = OrderIdMap<IdentityHash>;

// Distinct, stable Order addresses to use as map values.
class OrderIdMapTest : public ::testing::Test {
protected:
    Order* order(std::size_t i) { return &orders_.at(i); }

private:
    std::array<Order, 64> orders_{};
};

TEST_F(OrderIdMapTest, SizesTableToAtMostHalfFull) {
    EXPECT_EQ(IdentityMap(1).table_size(), 2U);
    EXPECT_EQ(IdentityMap(8).table_size(), 16U);
    EXPECT_EQ(IdentityMap(9).table_size(), 32U);
    EXPECT_EQ(IdentityMap(1000).table_size(), 2048U);
    EXPECT_THROW(IdentityMap(0), std::invalid_argument);
}

TEST_F(OrderIdMapTest, InsertFindEraseBasics) {
    OrderIdMap<> map(8);
    EXPECT_EQ(map.find(42), nullptr);
    EXPECT_FALSE(map.erase(42));

    EXPECT_TRUE(map.insert(42, order(0)));
    EXPECT_EQ(map.find(42), order(0));
    EXPECT_FALSE(map.insert(42, order(1))) << "duplicate key must be refused";
    EXPECT_EQ(map.find(42), order(0)) << "refused insert must not overwrite";
    EXPECT_EQ(map.size(), 1U);

    EXPECT_TRUE(map.erase(42));
    EXPECT_EQ(map.find(42), nullptr);
    EXPECT_EQ(map.size(), 0U);
}

TEST_F(OrderIdMapTest, ExtremeIdsAreOrdinaryKeys) {
    // No key value is reserved: 0 and UINT64_MAX are valid ids.
    constexpr OrderId kMax = std::numeric_limits<OrderId>::max();
    OrderIdMap<> map(4);
    EXPECT_EQ(map.find(0), nullptr) << "an empty slot must not look like key 0";
    EXPECT_TRUE(map.insert(0, order(0)));
    EXPECT_TRUE(map.insert(kMax, order(1)));
    EXPECT_EQ(map.find(0), order(0));
    EXPECT_EQ(map.find(kMax), order(1));
    EXPECT_TRUE(map.erase(0));
    EXPECT_EQ(map.find(0), nullptr);
    EXPECT_EQ(map.find(kMax), order(1));
}

TEST_F(OrderIdMapTest, CollidingKeysFormAProbeChain) {
    IdentityMap map(8);  // 16 slots
    ASSERT_EQ(map.table_size(), 16U);
    EXPECT_TRUE(map.insert(3, order(0)));
    EXPECT_TRUE(map.insert(19, order(1)));
    EXPECT_TRUE(map.insert(35, order(2)));

    // Linear probing: home slot 3, then 4, then 5.
    EXPECT_EQ(map.slot_index(3), 3U);
    EXPECT_EQ(map.slot_index(19), 4U);
    EXPECT_EQ(map.slot_index(35), 5U);
    EXPECT_EQ(map.find(3), order(0));
    EXPECT_EQ(map.find(19), order(1));
    EXPECT_EQ(map.find(35), order(2));
    // A key with the same home that was never inserted walks the chain to
    // the empty slot at 6 and misses.
    EXPECT_EQ(map.find(51), nullptr);
}

TEST_F(OrderIdMapTest, ProbeChainWrapsAroundTheEndOfTheTable) {
    IdentityMap map(8);  // 16 slots: indices 0..15
    EXPECT_TRUE(map.insert(14, order(0)));  // home 14 -> 14
    EXPECT_TRUE(map.insert(30, order(1)));  // home 14 -> 15
    EXPECT_TRUE(map.insert(15, order(2)));  // home 15 -> wraps to 0
    EXPECT_TRUE(map.insert(31, order(3)));  // home 15 -> 1

    EXPECT_EQ(map.slot_index(14), 14U);
    EXPECT_EQ(map.slot_index(30), 15U);
    EXPECT_EQ(map.slot_index(15), 0U);
    EXPECT_EQ(map.slot_index(31), 1U);
    EXPECT_EQ(map.find(31), order(3));
    EXPECT_EQ(map.find(47), nullptr);  // home 15, chain ends at slot 2

    // Erasing the head of the wrapped chain shifts every entry back by one,
    // across the end of the table.
    EXPECT_TRUE(map.erase(14));
    EXPECT_EQ(map.slot_index(30), 14U);
    EXPECT_EQ(map.slot_index(15), 15U);
    EXPECT_EQ(map.slot_index(31), 0U);
    EXPECT_EQ(map.find(30), order(1));
    EXPECT_EQ(map.find(15), order(2));
    EXPECT_EQ(map.find(31), order(3));
    EXPECT_EQ(map.size(), 3U);
}

TEST_F(OrderIdMapTest, EraseInMiddleOfChainKeepsLaterKeysReachable) {
    IdentityMap map(8);  // 16 slots
    EXPECT_TRUE(map.insert(3, order(0)));   // home 3 -> 3
    EXPECT_TRUE(map.insert(19, order(1)));  // home 3 -> 4
    EXPECT_TRUE(map.insert(5, order(2)));   // home 5 -> 5
    EXPECT_TRUE(map.insert(35, order(3)));  // home 3 -> 6

    // Erase 19 at slot 4, in the middle of the cluster 3..6. Key 5 sits in
    // its home slot, which is after the hole, so it must stay. Key 35's home
    // (3) is before the hole, so it moves back into slot 4. With tombstones
    // or a plain "clear the slot", 35 would become unreachable from home 3.
    EXPECT_TRUE(map.erase(19));
    EXPECT_EQ(map.find(19), nullptr);
    EXPECT_EQ(map.slot_index(3), 3U);
    EXPECT_EQ(map.slot_index(35), 4U);
    EXPECT_EQ(map.slot_index(5), 5U);
    EXPECT_EQ(map.find(35), order(3));
    EXPECT_EQ(map.find(5), order(2));

    // No tombstone was left behind: slot 6 is truly empty again, so a fresh
    // key with home 6 lands there directly.
    EXPECT_TRUE(map.insert(6, order(4)));
    EXPECT_EQ(map.slot_index(6), 6U);
}

TEST_F(OrderIdMapTest, FillsToCapacityThenRefusesInserts) {
    // Worst case: every key has the same home, so the whole capacity is one
    // probe chain.
    constexpr std::size_t kCapacity = 8;
    IdentityMap map(kCapacity);  // 16 slots
    for (std::size_t i = 0; i < kCapacity; ++i) {
        ASSERT_TRUE(map.insert(i * 16, order(i))) << i;
    }
    EXPECT_EQ(map.size(), kCapacity);
    EXPECT_FALSE(map.insert(kCapacity * 16, order(kCapacity)));
    EXPECT_FALSE(map.insert(7, order(kCapacity))) << "full even for a free home slot";
    for (std::size_t i = 0; i < kCapacity; ++i) {
        EXPECT_EQ(map.find(i * 16), order(i)) << i;
        EXPECT_EQ(map.slot_index(i * 16), i);
    }

    // Free one entry: inserts work again.
    EXPECT_TRUE(map.erase(0));
    EXPECT_TRUE(map.insert(7, order(kCapacity)));
    EXPECT_EQ(map.find(7), order(kCapacity));
    for (std::size_t i = 1; i < kCapacity; ++i) {
        EXPECT_EQ(map.find(i * 16), order(i)) << i;
    }
}

TEST_F(OrderIdMapTest, FillsToCapacityWithRealHash) {
    constexpr std::size_t kCapacity = 1000;
    OrderIdMap<> map(kCapacity);
    std::vector<Order> orders(kCapacity);
    std::mt19937_64 rng(7);
    std::vector<OrderId> ids;
    while (ids.size() < kCapacity) {
        const OrderId id = rng();
        if (map.insert(id, &orders[ids.size()])) {
            ids.push_back(id);
        }
    }
    EXPECT_FALSE(map.insert(rng(), &orders[0]));
    for (std::size_t i = 0; i < kCapacity; ++i) {
        ASSERT_EQ(map.find(ids[i]), &orders[i]);
    }
    for (std::size_t i = 0; i < kCapacity; i += 2) {
        ASSERT_TRUE(map.erase(ids[i]));
    }
    for (std::size_t i = 0; i < kCapacity; ++i) {
        if (i % 2 == 0) {
            ASSERT_EQ(map.find(ids[i]), nullptr);
        } else {
            ASSERT_EQ(map.find(ids[i]), &orders[i]);
        }
    }
}

// Random inserts and erases checked against std::unordered_map after every
// step. Keys come from a small pool so the same ids are reused, and the map
// is kept close to capacity so clusters are long.
template <typename Hash>
void run_differential(std::uint64_t seed, const std::vector<OrderId>& key_pool,
                      std::size_t capacity) {
    OrderIdMap<Hash> map(capacity);
    std::unordered_map<OrderId, Order*> reference;
    std::vector<Order> orders(key_pool.size());
    std::mt19937_64 rng(seed);
    std::uniform_int_distribution<std::size_t> pick(0, key_pool.size() - 1);

    for (int step = 0; step < 200'000; ++step) {
        const std::size_t k = pick(rng);
        const OrderId id = key_pool[k];
        if (rng() % 2 == 0) {
            const bool want = reference.size() < capacity && !reference.contains(id);
            ASSERT_EQ(map.insert(id, &orders[k]), want) << "step " << step;
            if (want) {
                reference.emplace(id, &orders[k]);
            }
        } else {
            ASSERT_EQ(map.erase(id), reference.erase(id) == 1) << "step " << step;
        }
        ASSERT_EQ(map.size(), reference.size());
        if (step % 64 == 0) {
            for (std::size_t i = 0; i < key_pool.size(); ++i) {
                const auto it = reference.find(key_pool[i]);
                Order* want = it == reference.end() ? nullptr : it->second;
                ASSERT_EQ(map.find(key_pool[i]), want) << "step " << step;
            }
        }
    }
}

TEST(OrderIdMapDifferentialTest, RandomIdsWithRealHash) {
    std::mt19937_64 rng(11);
    std::vector<OrderId> keys(600);
    for (OrderId& key : keys) {
        key = rng();
    }
    run_differential<FibonacciHash>(1, keys, 256);
}

TEST(OrderIdMapDifferentialTest, ClusteredIdsWithIdentityHash) {
    // Many keys share a handful of homes, including the last slots of the
    // table, so chains are long and wrap around constantly.
    constexpr std::size_t kCapacity = 64;  // 128 slots
    std::vector<OrderId> keys;
    for (OrderId home : {0U, 1U, 60U, 125U, 126U, 127U}) {
        for (OrderId k = 0; k < 20; ++k) {
            keys.push_back(home + k * 128);
        }
    }
    run_differential<IdentityHash>(2, keys, kCapacity);
}

TEST(OrderIdMapDifferentialTest, StridedIdsWithRealHash) {
    // Multiples of 2^32: identical low bits, the classic failure of a
    // mask-the-low-bits hash.
    std::vector<OrderId> keys;
    for (OrderId k = 0; k < 600; ++k) {
        keys.push_back(k << 32);
    }
    run_differential<FibonacciHash>(3, keys, 256);
}

}  // namespace
}  // namespace tachyon::test
