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
// Unpadded benchmark variant: four 8-byte index fields, then the slots.
static_assert(sizeof(SpscRing<std::uint64_t, 8, SpscTuning{.pad = false}>) == 4 * 8 + 8 * 8);

// Every test runs against the production ring and both benchmark variants,
// which must behave identically; only their speed may differ.
struct Default {
    static constexpr SpscTuning kTuning{};
};
struct NoCachedIndex {
    static constexpr SpscTuning kTuning{.cache_remote_index = false};
};
struct NoPadding {
    static constexpr SpscTuning kTuning{.pad = false};
};

template <typename Variant>
class SpscRingTest : public ::testing::Test {};

using Variants = ::testing::Types<Default, NoCachedIndex, NoPadding>;
TYPED_TEST_SUITE(SpscRingTest, Variants);

template <typename Variant, typename T, std::size_t Capacity>
using RingOf = SpscRing<T, Capacity, Variant::kTuning>;

TYPED_TEST(SpscRingTest, NewRingIsEmpty) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    std::uint64_t value = 99;
    std::array<std::uint64_t, 4> batch{};
    EXPECT_EQ(ring.size_approx(), 0U);
    EXPECT_FALSE(ring.try_pop(value));
    EXPECT_EQ(value, 99U) << "a failed pop must not write";
    EXPECT_EQ(ring.try_pop_batch(batch), 0U);
}

TYPED_TEST(SpscRingTest, HoldsExactlyCapacityItems) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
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

TYPED_TEST(SpscRingTest, PopsInFifoOrder) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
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

TYPED_TEST(SpscRingTest, WrapsAroundOverManyCycles) {
    // Fill levels cycle through 1..Capacity, so head and tail land on every
    // slot offset and pass the end of the array tens of thousands of times.
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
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

TYPED_TEST(SpscRingTest, BatchPopReturnsWhatIsAvailable) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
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

TYPED_TEST(SpscRingTest, BatchPopStopsAtSpanSize) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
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

TYPED_TEST(SpscRingTest, BatchPopAcrossTheEndOfTheArray) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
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

TYPED_TEST(SpscRingTest, BatchPopWithEmptySpanTakesNothing) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    ASSERT_TRUE(ring.try_push(1));
    EXPECT_EQ(ring.try_pop_batch(std::span<std::uint64_t>{}), 0U);
    EXPECT_EQ(ring.size_approx(), 1U);
}

TYPED_TEST(SpscRingTest, BatchAndSinglePopsInterleave) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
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

TYPED_TEST(SpscRingTest, CapacityOne) {
    RingOf<TypeParam, std::uint64_t, 1> ring;
    std::uint64_t value = 0;
    for (std::uint64_t i = 0; i < 100; ++i) {
        ASSERT_TRUE(ring.try_push(i));
        ASSERT_FALSE(ring.try_push(i));
        ASSERT_TRUE(ring.try_pop(value));
        ASSERT_EQ(value, i);
        ASSERT_FALSE(ring.try_pop(value));
    }
}

TYPED_TEST(SpscRingTest, CapacityTwo) {
    RingOf<TypeParam, std::uint64_t, 2> ring;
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

// ---- Batched push ----

TYPED_TEST(SpscRingTest, BatchPushWithEmptySpanPushesNothing) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    EXPECT_EQ(ring.try_push_batch(std::span<const std::uint64_t>{}), 0U);
    EXPECT_EQ(ring.size_approx(), 0U);
    std::uint64_t value = 0;
    EXPECT_FALSE(ring.try_pop(value));
}

TYPED_TEST(SpscRingTest, BatchPushIntoAnEmptyRingKeepsOrder) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    const std::array<std::uint64_t, 5> in{10, 11, 12, 13, 14};
    ASSERT_EQ(ring.try_push_batch(in), 5U);
    EXPECT_EQ(ring.size_approx(), 5U);
    for (const std::uint64_t want : in) {
        std::uint64_t value = 0;
        ASSERT_TRUE(ring.try_pop(value));
        EXPECT_EQ(value, want);
    }
}

TYPED_TEST(SpscRingTest, BatchPushTakesTheLongestPrefixThatFits) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    for (std::uint64_t i = 0; i < 5; ++i) {
        ASSERT_TRUE(ring.try_push(i));
    }
    // Three free slots: the first three of the batch go in, in order.
    const std::array<std::uint64_t, 6> in{5, 6, 7, 8, 9, 10};
    ASSERT_EQ(ring.try_push_batch(in), 3U);
    EXPECT_EQ(ring.size_approx(), 8U);
    std::array<std::uint64_t, 8> out{};
    ASSERT_EQ(ring.try_pop_batch(out), 8U);
    for (std::uint64_t i = 0; i < 8; ++i) {
        EXPECT_EQ(out[i], i) << i;
    }
    // The rest goes in once there is room again.
    ASSERT_EQ(ring.try_push_batch(std::span(in).subspan(3)), 3U);
    ASSERT_EQ(ring.try_pop_batch(out), 3U);
    EXPECT_EQ(out[0], 8U);
    EXPECT_EQ(out[2], 10U);
}

TYPED_TEST(SpscRingTest, BatchPushIntoAFullRingPushesNothing) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    const std::array<std::uint64_t, 8> in{0, 1, 2, 3, 4, 5, 6, 7};
    ASSERT_EQ(ring.try_push_batch(in), 8U);
    EXPECT_EQ(ring.try_push_batch(in), 0U);
    EXPECT_FALSE(ring.try_push(99));
    EXPECT_EQ(ring.size_approx(), 8U);
}

TYPED_TEST(SpscRingTest, BatchPushAcrossTheEndOfTheArray) {
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    // Move head and tail to slot 6.
    for (std::uint64_t i = 0; i < 6; ++i) {
        ASSERT_TRUE(ring.try_push(0));
        std::uint64_t ignored = 0;
        ASSERT_TRUE(ring.try_pop(ignored));
    }
    // Lands in slots 6, 7, 0, 1, 2, 3, 4: two runs.
    const std::array<std::uint64_t, 7> in{100, 101, 102, 103, 104, 105, 106};
    ASSERT_EQ(ring.try_push_batch(in), 7U);
    for (std::uint64_t i = 0; i < 7; ++i) {
        std::uint64_t value = 0;
        ASSERT_TRUE(ring.try_pop(value));
        EXPECT_EQ(value, 100 + i) << i;
    }
}

TYPED_TEST(SpscRingTest, BatchAndSinglePushesAndPopsInterleave) {
    // Every combination of single and batched push and pop, with batch
    // sizes that do not divide the capacity, so the runs start at every
    // offset and wrap at every point. FIFO order must hold throughout.
    using Ring8 = RingOf<TypeParam, std::uint64_t, 8>;
    Ring8 ring;
    std::uint64_t next_push = 0;
    std::uint64_t next_pop = 0;
    std::array<std::uint64_t, 5> in{};
    std::array<std::uint64_t, 3> out{};
    for (int round = 0; round < 10'000; ++round) {
        const std::size_t want = 1 + static_cast<std::size_t>(round) % in.size();
        for (std::size_t i = 0; i < want; ++i) {
            in[i] = next_push + i;
        }
        const std::size_t pushed = ring.try_push_batch(std::span(in).first(want));
        next_push += pushed;
        if (round % 3 == 0 && ring.try_push(next_push)) {
            ++next_push;
        }
        if (round % 2 == 0) {
            std::uint64_t value = 0;
            if (ring.try_pop(value)) {
                ASSERT_EQ(value, next_pop++);
            }
        }
        const std::size_t got = ring.try_pop_batch(out);
        for (std::size_t i = 0; i < got; ++i) {
            ASSERT_EQ(out[i], next_pop++);
        }
        ASSERT_LE(next_push - next_pop, 8U);
    }
    EXPECT_GT(next_pop, 10'000U);
}

TYPED_TEST(SpscRingTest, BatchPushCapacityTwo) {
    RingOf<TypeParam, std::uint64_t, 2> ring;
    std::array<std::uint64_t, 3> in{};
    std::array<std::uint64_t, 2> out{};
    for (std::uint64_t i = 0; i < 100; ++i) {
        in = {3 * i, 3 * i + 1, 3 * i + 2};
        ASSERT_EQ(ring.try_push_batch(in), 2U);
        ASSERT_EQ(ring.try_pop_batch(out), 2U);
        ASSERT_EQ(out[0], 3 * i);
        ASSERT_EQ(out[1], 3 * i + 1);
        ASSERT_EQ(ring.try_push_batch(std::span(in).subspan(2)), 1U);
        std::uint64_t value = 0;
        ASSERT_TRUE(ring.try_pop(value));
        ASSERT_EQ(value, 3 * i + 2);
    }
}

TYPED_TEST(SpscRingTest, CarriesEventsByValue) {
    // A large ring belongs on the heap (see the header).
    auto ring = std::make_unique<RingOf<TypeParam, Event, 1024>>();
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
