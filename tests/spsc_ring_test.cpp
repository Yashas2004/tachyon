#include "tachyon/spsc_ring.hpp"

#include "tachyon/events.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

namespace tachyon::test {
namespace {

// Single-threaded tests: one thread plays both producer and consumer, which
// the contract allows as long as calls do not overlap.

static_assert(RingItem<std::uint64_t>);
static_assert(RingItem<Event>);
static_assert(!RingItem<std::string>, "non-trivially-copyable types are rejected");
static_assert(!RingItem<std::unique_ptr<int>>);

// The layout the header promises: whole cache lines, and the slots start
// after the two index lines.
static_assert(alignof(SpscRing<std::uint64_t, 8>) == kCacheLineSize);
static_assert(sizeof(SpscRing<std::uint64_t, 8>) % kCacheLineSize == 0);
static_assert(sizeof(SpscRing<std::uint64_t, 8>) == 3 * kCacheLineSize);

using Ring8 = SpscRing<std::uint64_t, 8>;

TEST(SpscRingTest, NewRingIsEmpty) {
    Ring8 ring;
    std::uint64_t value = 99;
    std::array<std::uint64_t, 4> batch{};
    EXPECT_EQ(ring.size_approx(), 0U);
    EXPECT_FALSE(ring.try_pop(value));
    EXPECT_EQ(value, 99U) << "a failed pop must not write";
    EXPECT_EQ(ring.try_pop_batch(batch), 0U);
}

TEST(SpscRingTest, HoldsExactlyCapacityItems) {
    Ring8 ring;
    for (std::uint64_t i = 0; i < Ring8::capacity(); ++i) {
        ASSERT_TRUE(ring.try_push(i)) << "push " << i << " of " << Ring8::capacity();
    }
    EXPECT_EQ(ring.size_approx(), Ring8::capacity());
    EXPECT_FALSE(ring.try_push(100)) << "no slot is wasted, and none is overcommitted";

    // Freeing one slot makes exactly one push possible.
    std::uint64_t value = 0;
    ASSERT_TRUE(ring.try_pop(value));
    EXPECT_EQ(value, 0U);
    EXPECT_TRUE(ring.try_push(100));
    EXPECT_FALSE(ring.try_push(101));
}

TEST(SpscRingTest, PopsInFifoOrder) {
    Ring8 ring;
    for (std::uint64_t i = 0; i < 5; ++i) {
        ASSERT_TRUE(ring.try_push(i * 10));
    }
    for (std::uint64_t i = 0; i < 5; ++i) {
        std::uint64_t value = 0;
        ASSERT_TRUE(ring.try_pop(value));
        EXPECT_EQ(value, i * 10);
    }
    std::uint64_t value = 0;
    EXPECT_FALSE(ring.try_pop(value));
}

TEST(SpscRingTest, WrapsAroundOverManyCycles) {
    // Fill levels cycle through 1..Capacity, so head and tail land on every
    // slot offset and pass the end of the array tens of thousands of times.
    Ring8 ring;
    std::uint64_t next_push = 0;
    std::uint64_t next_pop = 0;
    for (int cycle = 0; cycle < 50'000; ++cycle) {
        const std::size_t fill = 1 + static_cast<std::size_t>(cycle) % Ring8::capacity();
        for (std::size_t i = 0; i < fill; ++i) {
            ASSERT_TRUE(ring.try_push(next_push++));
        }
        for (std::size_t i = 0; i < fill; ++i) {
            std::uint64_t value = 0;
            ASSERT_TRUE(ring.try_pop(value));
            ASSERT_EQ(value, next_pop++);
        }
    }
    EXPECT_EQ(ring.size_approx(), 0U);
    EXPECT_GT(next_pop, 100 * Ring8::capacity());
}

TEST(SpscRingTest, BatchPopReturnsWhatIsAvailable) {
    Ring8 ring;
    for (std::uint64_t i = 0; i < 3; ++i) {
        ASSERT_TRUE(ring.try_push(i));
    }
    std::array<std::uint64_t, 8> out{};
    ASSERT_EQ(ring.try_pop_batch(out), 3U);  // fewer than asked for
    EXPECT_EQ(out[0], 0U);
    EXPECT_EQ(out[1], 1U);
    EXPECT_EQ(out[2], 2U);
    EXPECT_EQ(ring.try_pop_batch(out), 0U);
}

TEST(SpscRingTest, BatchPopStopsAtSpanSize) {
    Ring8 ring;
    for (std::uint64_t i = 0; i < 8; ++i) {
        ASSERT_TRUE(ring.try_push(i));
    }
    std::array<std::uint64_t, 5> out{};
    ASSERT_EQ(ring.try_pop_batch(out), 5U);
    EXPECT_EQ(out[4], 4U);
    ASSERT_EQ(ring.try_pop_batch(out), 3U);
    EXPECT_EQ(out[0], 5U);
    EXPECT_EQ(out[2], 7U);
}

TEST(SpscRingTest, BatchPopAcrossTheEndOfTheArray) {
    Ring8 ring;
    // Move head and tail to slot 6.
    for (std::uint64_t i = 0; i < 6; ++i) {
        ASSERT_TRUE(ring.try_push(0));
        std::uint64_t ignored = 0;
        ASSERT_TRUE(ring.try_pop(ignored));
    }
    // Items 100..106 occupy slots 6, 7, 0, 1, 2, 3, 4.
    for (std::uint64_t i = 0; i < 7; ++i) {
        ASSERT_TRUE(ring.try_push(100 + i));
    }
    std::array<std::uint64_t, 8> out{};
    ASSERT_EQ(ring.try_pop_batch(out), 7U);
    for (std::uint64_t i = 0; i < 7; ++i) {
        EXPECT_EQ(out[i], 100 + i) << i;
    }
}

TEST(SpscRingTest, BatchPopWithEmptySpanTakesNothing) {
    Ring8 ring;
    ASSERT_TRUE(ring.try_push(1));
    EXPECT_EQ(ring.try_pop_batch(std::span<std::uint64_t>{}), 0U);
    EXPECT_EQ(ring.size_approx(), 1U);
}

TEST(SpscRingTest, BatchAndSinglePopsInterleave) {
    Ring8 ring;
    std::uint64_t next_push = 0;
    std::uint64_t next_pop = 0;
    std::array<std::uint64_t, 3> out{};
    for (int round = 0; round < 10'000; ++round) {
        while (ring.try_push(next_push)) {
            ++next_push;
        }
        std::uint64_t value = 0;
        ASSERT_TRUE(ring.try_pop(value));
        ASSERT_EQ(value, next_pop++);
        const std::size_t got = ring.try_pop_batch(out);
        ASSERT_EQ(got, out.size());
        for (std::size_t i = 0; i < got; ++i) {
            ASSERT_EQ(out[i], next_pop++);
        }
    }
}

TEST(SpscRingTest, CapacityOne) {
    SpscRing<std::uint64_t, 1> ring;
    std::uint64_t value = 0;
    for (std::uint64_t i = 0; i < 100; ++i) {
        ASSERT_TRUE(ring.try_push(i));
        ASSERT_FALSE(ring.try_push(i));
        ASSERT_TRUE(ring.try_pop(value));
        ASSERT_EQ(value, i);
        ASSERT_FALSE(ring.try_pop(value));
    }
}

TEST(SpscRingTest, CapacityTwo) {
    SpscRing<std::uint64_t, 2> ring;
    std::array<std::uint64_t, 2> out{};
    for (std::uint64_t i = 0; i < 100; ++i) {
        ASSERT_TRUE(ring.try_push(2 * i));
        ASSERT_TRUE(ring.try_push(2 * i + 1));
        ASSERT_FALSE(ring.try_push(0));
        ASSERT_EQ(ring.try_pop_batch(out), 2U);
        ASSERT_EQ(out[0], 2 * i);
        ASSERT_EQ(out[1], 2 * i + 1);
    }
}

TEST(SpscRingTest, CarriesEventsByValue) {
    // A large ring belongs on the heap (see the header).
    auto ring = std::make_unique<SpscRing<Event, 1024>>();
    const Event fill = Event::fill(7, 3, Side::Sell, -42, 9, OrderType::Market);
    const Event reject = Event::rejected(8, Status::BookFull, Side::Buy, 100, 5);
    ASSERT_TRUE(ring->try_push(fill));
    ASSERT_TRUE(ring->try_push(reject));
    Event out;
    ASSERT_TRUE(ring->try_pop(out));
    EXPECT_EQ(out, fill);
    ASSERT_TRUE(ring->try_pop(out));
    EXPECT_EQ(out, reject);
}

}  // namespace
}  // namespace tachyon::test
