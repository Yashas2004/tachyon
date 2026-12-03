// TscClock: calibration against steady_clock, monotonicity, and
// consistency across cores (which the hardware and kernel must provide; the
// test checks this machine actually does).

#include "tachyon/clock.hpp"
#include "tachyon/cpu.hpp"

#include <gtest/gtest.h>

#include <time.h>

#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <string>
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

// Why this test compares against two clocks.
//
// It used to require TscClock to track steady_clock (CLOCK_MONOTONIC) within
// 0.1% over 50 ms, and failed about 1 run in 100 here. The cause is the
// reference, not the TSC: the time-sync daemon disciplines CLOCK_MONOTONIC
// to wall time by retuning the kernel's tick length (adjtimex ADJ_TICK),
// and on this WSL2 guest it keeps retuning it. Measured: CLOCK_MONOTONIC
// runs ~2.8% slower than CLOCK_MONOTONIC_RAW, with tick moving between 9664
// and 9741 (USER_HZ 100), so its rate steps by up to ~0.8%; in 15 s
// samples, 0.1-1.3e-3 of rate deviation per 50 ms window was typical,
// idle or loaded, and one 50 ms window under load was 1.8% off. Against
// CLOCK_MONOTONIC_RAW (the TSC clocksource with a fixed multiplier, never
// adjusted) the TSC's rate varied by at most 3e-5.
// A second, smaller cause: the two clocks were read as two separate calls,
// so a preemption between them (0.1-0.8 ms gaps are routine here) skewed
// the pair.
//
// So the test now checks:
//   - the property latency measurement depends on, precisely: TscClock's
//     rate against CLOCK_MONOTONIC_RAW is the same over two consecutive
//     50 ms windows, within 0.01% (ten times tighter than before);
//   - that TscClock converts ticks at the raw clock's rate, which it is
//     calibrated against (since Phase 8), within 0.01%;
//   - plausibility against steady_clock, whose origin TscClock shares,
//     with the bound the kernel guarantees rather than one tuned
//     to this host: adjtimex accepts a tick within +-10% of nominal (plus
//     +-500 ppm of frequency), so steady_clock may run anywhere from 0.9 to
//     1.1 times its nominal rate, and its rate at calibration and its rate
//     now may sit at opposite ends. The TSC/steady ratio must therefore lie
//     in [0.9 / 1.1, 1.1 / 0.9], about [0.818, 1.222]. A broken conversion
//     (wrong units, a wrong fixed-point shift) is off by a factor of 2 or
//     more, which this still catches.
// Each sample reads the clocks back to back between two steady_clock reads
// and keeps the narrowest of 16 tries, as TscClock::calibrate() does.

std::uint64_t raw_now_ns() noexcept {
    timespec t{};
    clock_gettime(CLOCK_MONOTONIC_RAW, &t);
    return static_cast<std::uint64_t>(t.tv_sec) * 1'000'000'000U +
           static_cast<std::uint64_t>(t.tv_nsec);
}

struct ClockSample {
    std::uint64_t steady_ns = 0;  // midpoint of the bracket
    std::uint64_t raw_ns = 0;
    std::uint64_t tsc_ns = 0;
    std::uint64_t bracket_ns = ~std::uint64_t{0};
};

ClockSample sample_clocks() noexcept {
    ClockSample best;
    for (int i = 0; i < 16; ++i) {
        const std::uint64_t before = now_ns();
        const std::uint64_t raw = raw_now_ns();
        const std::uint64_t tsc = TscClock::now_ns();
        const std::uint64_t after = now_ns();
        if (after - before < best.bracket_ns) {
            best = ClockSample{before + (after - before) / 2, raw, tsc, after - before};
        }
    }
    return best;
}

void spin_for_ns(std::uint64_t ns) noexcept {
    const std::uint64_t start = now_ns();
    while (now_ns() - start < ns) {
    }
}

TEST_F(TscClockTest, RunsAtAConstantRateAgainstTheRawClock) {
    const ClockSample a = sample_clocks();
    spin_for_ns(50'000'000);
    const ClockSample b = sample_clocks();
    spin_for_ns(50'000'000);
    const ClockSample c = sample_clocks();
    const auto rate = [](const ClockSample& from, const ClockSample& to) {
        return static_cast<double>(to.tsc_ns - from.tsc_ns) /
               static_cast<double>(to.raw_ns - from.raw_ns);
    };
    const double first = rate(a, b);
    const double second = rate(b, c);
    EXPECT_NEAR(second / first, 1.0, 1e-4)
        << "rates " << first << " and " << second << "; brackets " << a.bracket_ns << ", "
        << b.bracket_ns << ", " << c.bracket_ns << " ns";
}

TEST_F(TscClockTest, MeasuresDurationsInRawClockNanoseconds) {
    // Calibrated against steady_clock instead, this was off by however much
    // the time-sync daemon was slewing steady_clock during the 20 ms
    // calibration window: 0.3% to 8% on this host.
    TscClock::calibrate();
    const ClockSample start = sample_clocks();
    spin_for_ns(50'000'000);
    const ClockSample end = sample_clocks();
    const double ratio = static_cast<double>(end.tsc_ns - start.tsc_ns) /
                         static_cast<double>(end.raw_ns - start.raw_ns);
    EXPECT_NEAR(ratio, 1.0, 1e-4) << "brackets " << start.bracket_ns << ", " << end.bracket_ns
                                  << " ns";
}

// The recorded slew (the startup log line's number) against the test's own
// measurement of steady_clock's rate over a span enclosing the calibration
// window. The two agree to ~5e-7 (40 runs here). The span is longer than
// the window by the /proc/cpuinfo read and the sampling, about 1 ms of 21,
// and a tick change landing in that extra time could move them apart by
// up to ~5% of its step: so a mismatch is retried, and two tick changes in
// a row inside that millisecond are not plausible. On this host steady_clock
// is slewed by 0.25-10%, so recording 1.0 or the inverse ratio fails every
// attempt; on a host whose clock is not being slewed (|slew| < 1e-4) the
// test cannot tell those bugs apart, and says so in its failure message.
TEST_F(TscClockTest, RecordsSteadyClockRateOverTheCalibrationWindow) {
    constexpr int kAttempts = 3;
    constexpr double kTolerance = 1e-4;
    std::string seen;
    bool matched = false;
    for (int attempt = 0; attempt < kAttempts && !matched; ++attempt) {
        const ClockSample before = sample_clocks();
        TscClock::calibrate();
        const ClockSample after = sample_clocks();
        const double measured = static_cast<double>(after.steady_ns - before.steady_ns) /
                                static_cast<double>(after.raw_ns - before.raw_ns);
        const double recorded = TscClock::steady_per_raw();
        matched = std::abs(recorded - measured) < kTolerance;
        seen += " recorded " + std::to_string(recorded) + " measured " + std::to_string(measured) + ";";
    }
    EXPECT_TRUE(matched) << "over " << kAttempts << " calibrations:" << seen;
    EXPECT_GE(TscClock::window_ns(), 20'000'000U);
    EXPECT_LT(TscClock::window_ns(), 1'000'000'000U);
}

TEST_F(TscClockTest, DescribesTheCalibrationOnOneCommaFreeLine) {
    ASSERT_TRUE(LatencyClock::init());
    const std::string line = LatencyClock::describe();
    EXPECT_EQ(line.rfind("TSC ", 0), 0U) << line;
    EXPECT_NE(line.find("ticks/ns"), std::string::npos) << line;
    EXPECT_NE(line.find("CLOCK_MONOTONIC_RAW"), std::string::npos) << line;
    EXPECT_EQ(line.find(','), std::string::npos) << line;
    EXPECT_EQ(line.find('\n'), std::string::npos) << line;
}

TEST_F(TscClockTest, TracksSteadyClockWithinItsTickAdjustments) {
    // The kernel's limits on steady_clock's rate (see above).
    constexpr double kLow = 0.9 / 1.1;
    constexpr double kHigh = 1.1 / 0.9;
    const std::uint64_t calibrated_at = now_ns();
    TscClock::calibrate();  // fresh: the offset check below is from here
    const ClockSample start = sample_clocks();
    spin_for_ns(50'000'000);
    const ClockSample end = sample_clocks();
    const double ratio = static_cast<double>(end.tsc_ns - start.tsc_ns) /
                         static_cast<double>(end.steady_ns - start.steady_ns);
    EXPECT_GT(ratio, kLow);
    EXPECT_LT(ratio, kHigh);
    // Same origin at calibration, so the clocks can have drifted apart by
    // at most (kHigh - 1) of the time since, plus the sample's bracket.
    const auto since = static_cast<double>(end.steady_ns - calibrated_at);
    const auto offset = static_cast<double>(end.tsc_ns) - static_cast<double>(end.steady_ns);
    EXPECT_LT(std::abs(offset), (kHigh - 1.0) * since + 1'000'000.0) << "offset " << offset << " ns";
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
//
// Both sides run on threads of their own: pinning the test's main thread
// would leave it pinned for every later test in the process (and a
// --gtest_repeat run of this test would then find one allowed CPU and skip).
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
    std::uint64_t a_backwards = 0;
    std::thread a([&] {
        pin_current_thread(cpus[0]);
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
    });
    a.join();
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
