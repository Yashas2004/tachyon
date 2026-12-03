// Two-thread stress test for SpscRing: a producer pushes a strictly
// increasing sequence and a consumer checks that it arrives complete, in
// order and intact. Under TSan this also proves the ring is race-free: any
// missing happens-before edge between a slot write and its read is reported
// as a data race on the slot bytes.

#include "tachyon/cpu.hpp"
#include "tachyon/spsc_ring.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <span>
#include <string>
#include <thread>
#include <vector>

#ifndef TACHYON_SPSC_STRESS_ITEMS
#define TACHYON_SPSC_STRESS_ITEMS 100'000'000
#endif

namespace tachyon::test {
namespace {

// 32 bytes, like an Event. All four words derive from the sequence number,
// so a slot read before the producer finished writing it (torn, or mixing
// two items) fails the check, not just a gap or duplicate.
struct Payload {
    std::uint64_t seq;
    std::uint64_t inverted;
    std::uint64_t scaled;
    std::uint64_t mixed;
};
static_assert(sizeof(Payload) == 32);

constexpr std::uint64_t kScale = 0x9E37'79B9'7F4A'7C15ULL;
constexpr std::uint64_t kMix = 0xD1B5'4A32'D192'ED03ULL;

Payload make_payload(std::uint64_t seq) { return Payload{seq, ~seq, seq * kScale, seq ^ kMix}; }

bool is_expected(const Payload& p, std::uint64_t seq) {
    return p.seq == seq && p.inverted == ~seq && p.scaled == seq * kScale && p.mixed == (seq ^ kMix);
}

std::uint64_t item_count() {
    const char* text = std::getenv("TACHYON_SPSC_ITEMS");
    if (text != nullptr && *text != '\0') {
        return std::strtoull(text, nullptr, 0);
    }
    return TACHYON_SPSC_STRESS_ITEMS;
}

struct StressCase {
    std::string name;
    bool pinned;
    bool batch;  // consumer pops batches
    std::size_t capacity;
    SpscTuning tuning{};
    bool batch_push = false;  // producer pushes batches of random size
};

// Batch sizes for the batched producer: 1 to three times the capacity, so
// batches are sometimes partly pushed (the ring fills mid-batch) and their
// runs start at every offset and wrap at every point. xorshift64: cheap and
// deterministic, so a failure reproduces.
std::size_t next_batch_size(std::uint64_t& state, std::size_t capacity) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    return 1 + static_cast<std::size_t>(state % (3 * capacity));
}

// What the consumer saw. Written only by the consumer thread and read after
// join(), so it needs no synchronization of its own.
struct Outcome {
    std::uint64_t received = 0;
    std::uint64_t bad = 0;  // items that were not the expected next one
    std::uint64_t first_bad_index = 0;
    Payload first_bad{};
    bool pinned_ok = true;
};

template <std::size_t Capacity, SpscTuning Tuning = SpscTuning{}>
Outcome run(std::uint64_t items, const StressCase& config, const std::vector<int>& cpus) {
    auto ring = std::make_unique<SpscRing<Payload, Capacity, Tuning>>();
    Outcome outcome;
    bool producer_pinned = true;

    std::thread consumer([&] {
        if (config.pinned) {
            outcome.pinned_ok = pin_current_thread(cpus[1]);
        }
        auto check = [&outcome](const Payload& p) {
            if (!is_expected(p, outcome.received)) {
                if (outcome.bad == 0) {
                    outcome.first_bad_index = outcome.received;
                    outcome.first_bad = p;
                }
                ++outcome.bad;
            }
            ++outcome.received;
        };
        std::array<Payload, 64> buffer{};
        while (outcome.received < items) {
            if (config.batch) {
                const std::size_t got = ring->try_pop_batch(buffer);
                for (std::size_t i = 0; i < got; ++i) {
                    check(buffer[i]);
                }
                if (got == 0) {
                    cpu_relax();
                }
            } else {
                Payload p{};
                if (ring->try_pop(p)) {
                    check(p);
                } else {
                    cpu_relax();
                }
            }
        }
    });

    std::thread producer([&] {
        if (config.pinned) {
            producer_pinned = pin_current_thread(cpus[0]);
        }
        if (!config.batch_push) {
            for (std::uint64_t seq = 0; seq < items; ++seq) {
                const Payload p = make_payload(seq);
                while (!ring->try_push(p)) {
                    cpu_relax();
                }
            }
            return;
        }
        std::vector<Payload> batch(3 * Capacity);
        std::uint64_t state = 0x9E37'79B9'7F4A'7C15ULL;
        std::uint64_t seq = 0;
        while (seq < items) {
            const std::size_t size = static_cast<std::size_t>(
                std::min<std::uint64_t>(next_batch_size(state, Capacity), items - seq));
            for (std::size_t i = 0; i < size; ++i) {
                batch[i] = make_payload(seq + i);
            }
            std::size_t done = 0;
            while (done < size) {
                const std::size_t pushed = ring->try_push_batch(
                    std::span<const Payload>(batch.data() + done, size - done));
                if (pushed == 0) {
                    cpu_relax();
                }
                done += pushed;
            }
            seq += size;
        }
    });

    producer.join();
    consumer.join();
    outcome.pinned_ok = outcome.pinned_ok && producer_pinned;
    return outcome;
}

class SpscRingStressTest : public ::testing::TestWithParam<StressCase> {};

TEST_P(SpscRingStressTest, DeliversEveryItemOnceInOrderAndIntact) {
    const StressCase& config = GetParam();
    const std::vector<int> cpus = pick_cpus(2);
    if (config.pinned && cpus.size() < 2) {
        GTEST_SKIP() << "needs two CPUs to pin to";
    }
    const std::uint64_t items = item_count();
    if (config.pinned) {
        RecordProperty("cpus", std::to_string(cpus[0]) + "," + std::to_string(cpus[1]));
    }
    RecordProperty("items", std::to_string(items));

    Outcome outcome;
    ASSERT_TRUE(config.capacity == 2 || config.capacity == 1024);
    if (config.capacity == 2) {
        outcome = run<2>(items, config, cpus);
    } else if (!config.tuning.cache_remote_index) {
        outcome = run<1024, SpscTuning{.cache_remote_index = false}>(items, config, cpus);
    } else if (!config.tuning.pad) {
        outcome = run<1024, SpscTuning{.pad = false}>(items, config, cpus);
    } else {
        outcome = run<1024>(items, config, cpus);
    }

    EXPECT_TRUE(outcome.pinned_ok);
    EXPECT_EQ(outcome.received, items);
    EXPECT_EQ(outcome.bad, 0U) << "first bad item at index " << outcome.first_bad_index
                               << ": seq=" << outcome.first_bad.seq;
}

INSTANTIATE_TEST_SUITE_P(
    Placement, SpscRingStressTest,
    ::testing::Values(StressCase{"Unpinned", false, false, 1024},
                      StressCase{"PinnedSinglePop", true, false, 1024},
                      StressCase{"PinnedBatchPop", true, true, 1024},
                      // Two slots: the ring flips between full and empty
                      // nearly every operation, so the cached indices are
                      // refreshed constantly and every slot is reused at
                      // maximum rate.
                      StressCase{"PinnedCapacityTwo", true, false, 2},
                      // The benchmark-only variants must be just as correct.
                      StressCase{"PinnedNoCachedIndex", true, false, 1024,
                                 SpscTuning{.cache_remote_index = false}},
                      StressCase{"PinnedNoPadding", true, false, 1024, SpscTuning{.pad = false}},
                      // Batched pushes, against both kinds of pop and every
                      // tuning: one tail_ store per batch must still publish
                      // every slot in it.
                      StressCase{"PinnedBatchPush", true, false, 1024, {}, true},
                      StressCase{"PinnedBatchPushBatchPop", true, true, 1024, {}, true},
                      StressCase{"PinnedBatchPushCapacityTwo", true, true, 2, {}, true},
                      StressCase{"PinnedBatchPushNoCachedIndex", true, true, 1024,
                                 SpscTuning{.cache_remote_index = false}, true},
                      StressCase{"PinnedBatchPushNoPadding", true, true, 1024,
                                 SpscTuning{.pad = false}, true}),
    [](const ::testing::TestParamInfo<StressCase>& param_info) { return param_info.param.name; });

}  // namespace
}  // namespace tachyon::test
