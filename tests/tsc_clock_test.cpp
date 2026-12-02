// TscClock: calibration against steady_clock, monotonicity, and
// consistency across cores (which the hardware and kernel must provide; the
// test checks this machine actually does).

#include "tachyon/clock.hpp"
#include "tachyon/cpu.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <thread>
#include <vector>

#if defined(TACHYON_HAS_TSC)

namespace tachyon::test {
namespace {

class TscClockTest : public ::testing::Test {
protected:
    static void SetUpTestSuite() {
        if (TscClock::invariant()) {
            TscClock::calibrate();
        }
    }
    void SetUp() override {
        if (!TscClock::invariant()) {
            GTEST_SKIP() << "no invariant TSC on this machine";
        }
    }
};

TEST_F(TscClockTest, CalibratesToAPlausibleRate) {
    ASSERT_TRUE(TscClock::calibrated());
    // 0.5 to 6 GHz.
    EXPECT_GT(TscClock::ticks_per_ns(), 0.5);
    EXPECT_LT(TscClock::ticks_per_ns(), 6.0);
}

TEST_F(TscClockTest, TracksSteadyClockWithinPointOnePercent) {
    const std::uint64_t steady_start = now_ns();
    const std::uint64_t tsc_start = TscClock::now_ns();
    while (now_ns() - steady_start < 50'000'000) {
    }
    const std::uint64_t steady_elapsed = now_ns() - steady_start;
    const std::uint64_t tsc_elapsed = TscClock::now_ns() - tsc_start;
    const double ratio = static_cast<double>(tsc_elapsed) / static_cast<double>(steady_elapsed);
    EXPECT_NEAR(ratio, 1.0, 0.001);
    // Same origin at calibration, so the two clocks still nearly agree.
    const auto offset = static_cast<double>(TscClock::now_ns()) - static_cast<double>(now_ns());
    EXPECT_LT(std::abs(offset), 1'000'000.0) << "offset " << offset << " ns";
}

TEST_F(TscClockTest, MonotonicOnOneThread) {
    std::uint64_t previous = TscClock::now_ns();
    std::uint64_t backwards = 0;
    for (int i = 0; i < 1'000'000; ++i) {
        const std::uint64_t now = TscClock::now_ns();
        if (now < previous) {
            ++backwards;
        }
        previous = now;
    }
    EXPECT_EQ(backwards, 0U);
}

// Two threads on different cores pass TSC readings back and forth. A
// reading taken after receiving the other core's reading must not be
// smaller than it; if the cores' TSCs were offset, one direction would show
// it. The readings are ordered (lfence; rdtsc): a plain rdtsc may execute
// before the load that received the other reading, which shows up here as
// a reading from "before" the message (seen under ASan, thousands of times
// per 100K rounds) without any offset between the cores.
TEST_F(TscClockTest, ConsistentAcrossCores) {
    const std::vector<int> cpus = pick_cpus(2);
    if (cpus.size() < 2) {
        GTEST_SKIP() << "needs two CPUs";
    }
    constexpr int kRounds = 100'000;
    std::atomic<std::uint64_t> to_b{0};
    std::atomic<std::uint64_t> to_a{0};
    std::atomic<std::uint64_t> b_backwards{0};
    std::thread b([&] {
        pin_current_thread(cpus[1]);
        std::uint64_t last_seen = 0;
        for (int i = 0; i < kRounds; ++i) {
            std::uint64_t from_a = 0;
            while ((from_a = to_b.load(std::memory_order_acquire)) == last_seen) {
                cpu_relax();
            }
            last_seen = from_a;
            const std::uint64_t mine = TscClock::ordered_ticks();
            if (mine < from_a) {
                b_backwards.fetch_add(1, std::memory_order_relaxed);
            }
            to_a.store(mine, std::memory_order_release);
        }
    });
    pin_current_thread(cpus[0]);
    std::uint64_t a_backwards = 0;
    std::uint64_t last_seen = 0;
    for (int i = 0; i < kRounds; ++i) {
        to_b.store(TscClock::ordered_ticks(), std::memory_order_release);
        std::uint64_t from_b = 0;
        while ((from_b = to_a.load(std::memory_order_acquire)) == last_seen) {
            cpu_relax();
        }
        last_seen = from_b;
        if (TscClock::ordered_ticks() < from_b) {
            ++a_backwards;
        }
    }
    b.join();
    EXPECT_EQ(a_backwards, 0U);
    EXPECT_EQ(b_backwards.load(), 0U);
}

TEST_F(TscClockTest, ConversionIsLinear) {
    const std::uint64_t t = TscClock::ticks();
    const double per_ns = TscClock::ticks_per_ns();
    const auto one_second = static_cast<std::uint64_t>(per_ns * 1e9);
    const std::uint64_t a = TscClock::ticks_to_ns(t);
    const std::uint64_t b = TscClock::ticks_to_ns(t + one_second);
    EXPECT_NEAR(static_cast<double>(b - a), 1e9, 2.0);
}

}  // namespace
}  // namespace tachyon::test

#endif  // TACHYON_HAS_TSC
