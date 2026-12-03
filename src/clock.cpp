#include "tachyon/clock.hpp"

#include <cstdio>
#include <mutex>

namespace tachyon {

bool LatencyClock::init() {
    static std::once_flag once;
    std::call_once(once, [] {
#if defined(TACHYON_HAS_TSC)
        if (TscClock::invariant()) {
            if (!TscClock::calibrated()) {
                TscClock::calibrate();
            }
            use_tsc_ = true;
        }
#endif
    });
    return use_tsc_;
}

std::string LatencyClock::describe() {
#if defined(TACHYON_HAS_TSC)
    if (use_tsc_) {
        char line[192];
        std::snprintf(line, sizeof line,
                      "TSC %.6f ticks/ns; steady_clock ran at %.5f x "
                      "CLOCK_MONOTONIC_RAW over the %.1f ms calibration window",
                      TscClock::ticks_per_ns(), TscClock::steady_per_raw(),
                      static_cast<double>(TscClock::window_ns()) / 1e6);
        return line;
    }
#endif
    return "steady_clock (no invariant TSC)";
}

}  // namespace tachyon

#if defined(TACHYON_HAS_TSC)

#include <time.h>

#include <cmath>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>

namespace tachyon {

namespace {

// CLOCK_MONOTONIC_RAW in nanoseconds: the kernel's clocksource (the TSC
// here) scaled by its fixed boot-time rate, never slewed. steady_clock
// (CLOCK_MONOTONIC) is slewed by the time-sync daemon through adjtimex:
// measured on this WSL2 host, its tick moved between 9716 and 9967 (10000
// nominal) within a second, so over a 20 ms window it ran up to ~8% slow
// against the raw clock (docs/optimizations.md, Phase 8). A rate taken
// against it carries that error into every TSC duration; one taken against
// the raw clock is stable to a few parts in 1e7.
std::uint64_t raw_now_ns() noexcept {
    timespec t{};
    clock_gettime(CLOCK_MONOTONIC_RAW, &t);
    return static_cast<std::uint64_t>(t.tv_sec) * 1'000'000'000ULL +
           static_cast<std::uint64_t>(t.tv_nsec);
}

// One (clock, TSC) pair. The TSC is read on both sides of the clock read
// and the midpoint taken; the pair with the narrowest window of a few
// attempts is kept, so a preemption between the reads cannot skew the
// calibration.
struct Sample {
    std::uint64_t ns = 0;
    std::uint64_t ticks = 0;
};

template <typename Clock>
Sample sample(Clock clock) noexcept {
    Sample best;
    std::uint64_t best_window = ~std::uint64_t{0};
    for (int i = 0; i < 16; ++i) {
        const std::uint64_t before = __rdtsc();
        const std::uint64_t ns = clock();
        const std::uint64_t after = __rdtsc();
        if (after - before < best_window) {
            best_window = after - before;
            best = Sample{ns, before + (after - before) / 2};
        }
    }
    return best;
}

}  // namespace

bool TscClock::invariant() noexcept {
    std::ifstream cpuinfo("/proc/cpuinfo");
    std::string line;
    while (std::getline(cpuinfo, line)) {
        if (line.rfind("flags", 0) != 0) {
            continue;
        }
        bool constant = false;
        bool nonstop = false;
        std::istringstream flags(line);
        std::string flag;
        while (flags >> flag) {
            constant = constant || flag == "constant_tsc";
            nonstop = nonstop || flag == "nonstop_tsc";
        }
        return constant && nonstop;  // the first CPU's flags; all CPUs match
    }
    return false;
}

void TscClock::calibrate(std::chrono::milliseconds window) {
    if (!invariant()) {
        throw std::runtime_error(
            "TscClock: the TSC is not invariant (constant_tsc and nonstop_tsc required)");
    }
    // The origin: a steady_clock reading, so TscClock and LatencyClock's
    // steady_clock fallback count from the same zero. Qualified: inside
    // TscClock, an unqualified now_ns() would name TscClock::now_ns(),
    // which is not usable before calibration.
    const auto steady = [] { return tachyon::now_ns(); };
    const Sample origin = sample(steady);
    // The rate: against the raw clock, which nothing slews.
    const Sample start = sample(raw_now_ns);
    const std::uint64_t until = start.ns + static_cast<std::uint64_t>(
                                               std::chrono::nanoseconds(window).count());
    while (raw_now_ns() < until) {
    }
    const Sample end = sample(raw_now_ns);
    // steady_clock again, for the record only: its rate over the same span
    // (both rates in ns per TSC tick, so the few microseconds between the
    // origin and start samples cancel out) says how hard the time-sync
    // daemon was slewing it during this window.
    const Sample steady_end = sample(steady);
    const double ticks = static_cast<double>(end.ticks - start.ticks);
    const double ns = static_cast<double>(end.ns - start.ns);
    ticks_per_ns_ = ticks / ns;
    mult_ = static_cast<std::uint64_t>(std::llround(ns / ticks * 4294967296.0));
    const double steady_ns_per_tick = static_cast<double>(steady_end.ns - origin.ns) /
                                      static_cast<double>(steady_end.ticks - origin.ticks);
    steady_per_raw_ = steady_ns_per_tick / (ns / ticks);
    window_ns_ = end.ns - start.ns;
    base_ticks_ = origin.ticks;
    base_ns_ = origin.ns;
}

}  // namespace tachyon

#endif  // TACHYON_HAS_TSC
