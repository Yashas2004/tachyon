#include "tachyon/clock.hpp"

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

}  // namespace tachyon

#if defined(TACHYON_HAS_TSC)

#include <cmath>
#include <fstream>
#include <sstream>
#include <stdexcept>
#include <string>

namespace tachyon {

namespace {

// One (steady_clock, TSC) pair. The TSC is read on both sides of the
// steady_clock read and the midpoint taken; the pair with the narrowest
// window of a few attempts is kept, so a preemption between the reads
// cannot skew the calibration.
struct Sample {
    std::uint64_t ns = 0;
    std::uint64_t ticks = 0;
};

Sample sample() noexcept {
    Sample best;
    std::uint64_t best_window = ~std::uint64_t{0};
    for (int i = 0; i < 16; ++i) {
        const std::uint64_t before = __rdtsc();
        const std::uint64_t ns = tachyon::now_ns();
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
    const Sample start = sample();
    const std::uint64_t until = start.ns + static_cast<std::uint64_t>(
                                               std::chrono::nanoseconds(window).count());
    // Qualified: inside TscClock, an unqualified now_ns() would name
    // TscClock::now_ns(), which is not usable before calibration.
    while (tachyon::now_ns() < until) {
    }
    const Sample end = sample();
    const double ticks = static_cast<double>(end.ticks - start.ticks);
    const double ns = static_cast<double>(end.ns - start.ns);
    ticks_per_ns_ = ticks / ns;
    mult_ = static_cast<std::uint64_t>(std::llround(ns / ticks * 4294967296.0));
    base_ticks_ = start.ticks;
    base_ns_ = start.ns;
}

}  // namespace tachyon

#endif  // TACHYON_HAS_TSC
