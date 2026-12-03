#pragma once

// Clocks for latency stamping.
//
//   now_ns()                steady_clock (CLOCK_MONOTONIC through the vDSO)
//   TscClock::now_ns()      the CPU's time-stamp counter (ordered read),
//                           converted to ns at a rate calibrated against
//                           CLOCK_MONOTONIC_RAW at startup, from an origin
//                           taken from steady_clock
//   LatencyClock::now_ns()  what latency stamps use: TscClock when the TSC
//                           is invariant, steady_clock otherwise
//
// Both read the same hardware counter on this machine (the kernel's
// clocksource is the TSC); the difference is what surrounds the read. The
// vDSO call also checks the clocksource and loops on a sequence counter in
// case the kernel is updating its conversion parameters. TscClock is an
// ordered rdtsc plus a multiply and shift. Measured (bench/clock_bench.cpp,
// docs/profiling.md): 12.5-12.9 ns per read against 14.3-16.0 ns.

#include <chrono>
#include <cstdint>
#include <string>

#if defined(__x86_64__) || defined(__i386__)
#include <x86intrin.h>
#define TACHYON_HAS_TSC 1
#endif

namespace tachyon {

// steady_clock in nanoseconds. On Linux x86 this is a vDSO call that reads
// the TSC: no system call, but ~15-18 ns on this machine (docs/spsc-ring.md),
// which is why the pipeline only reads it when asked to (stamp_every).
// steady_clock is consistent across cores (invariant TSC), so a time taken
// on the gateway's core can be subtracted from one taken on the publisher's.
inline std::uint64_t now_ns() noexcept {
    return static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
                                          std::chrono::steady_clock::now().time_since_epoch())
                                          .count());
}

#if defined(TACHYON_HAS_TSC)

// The time-stamp counter as a clock.
//
// Trustworthy only on an invariant TSC: one that ticks at a constant rate
// regardless of frequency scaling (constant_tsc) and keeps ticking in deep
// idle states (nonstop_tsc), and that the kernel keeps synchronised across
// cores. calibrate() refuses to run without the first two;
// tests/tsc_clock_test.cpp checks cross-core consistency on this machine.
//
// Ordering: rdtsc is not a serializing instruction. The CPU may execute it
// before earlier instructions have completed, including the load that
// received a message from another core. Measured on this machine: a plain
// rdtsc taken just after receiving another core's reading came out earlier
// than it in 23-26% of round trips, by up to 53 ns, against handoffs of
// ~300 ns, so cross-core latencies would read short. now_ns() therefore
// uses ordered_ticks() (lfence; rdtsc): never early in the same test, and
// still cheaper than steady_clock. ticks() stays available for timing
// within one thread where a few cycles of skew do not matter.
//
// Conversion: ns = base_ns + ((ticks - base_ticks) * mult) >> 32, with a
// 128-bit product so it cannot overflow. The rate (mult) is measured
// against CLOCK_MONOTONIC_RAW, which the time-sync daemon never slews, so
// a TSC duration is in unadjusted nanoseconds, to a few parts in 1e7.
// steady_clock is slewed: on this WSL2 host by up to ~8% over a 20 ms
// window, which a rate measured against it carried into every latency
// (docs/optimizations.md, Phase 8). The origin is steady_clock's at
// calibration, so right after calibrate() both clocks agree; they then
// drift apart by however much steady_clock is slewed. So subtract TSC
// times only from TSC times, never from steady_clock times.
class TscClock {
public:
    // True if /proc/cpuinfo reports constant_tsc and nonstop_tsc.
    static bool invariant() noexcept;

    // Measures the TSC rate against CLOCK_MONOTONIC_RAW over about
    // `window`, and takes the origin from steady_clock.
    // Throws std::runtime_error if the TSC is not invariant. Call it before
    // starting any thread that reads the clock: the parameters are plain
    // globals, written here and only read afterwards, so thread creation
    // is what publishes them.
    static void calibrate(std::chrono::milliseconds window = std::chrono::milliseconds(20));

    [[nodiscard]] static bool calibrated() noexcept { return mult_ != 0; }
    [[nodiscard]] static double ticks_per_ns() noexcept { return ticks_per_ns_; }

    // steady_clock's rate against CLOCK_MONOTONIC_RAW over the last
    // calibration window, e.g. 0.966 when the time-sync daemon was slewing
    // steady_clock 3.4% slow. Not used for conversion: recorded so that a
    // run's log says how far steady_clock-timed numbers (and, before the
    // Phase 8 fix, TSC latencies) were off while it ran, and so that runs
    // can be compared knowing their slew (docs/optimizations.md, Phase 8).
    [[nodiscard]] static double steady_per_raw() noexcept { return steady_per_raw_; }
    // The calibration window as measured by CLOCK_MONOTONIC_RAW.
    [[nodiscard]] static std::uint64_t window_ns() noexcept { return window_ns_; }

    [[nodiscard]] static std::uint64_t ticks() noexcept { return __rdtsc(); }

    // A reading that cannot be taken before earlier loads have completed:
    // lfence waits for every earlier instruction to finish locally. Needed
    // when a reading must be ordered after an event observed through
    // memory, e.g. "after I received your timestamp". A plain rdtsc there
    // can execute before the load that received it and so come out
    // earlier: tests/tsc_clock_test.cpp saw this on this machine.
    [[nodiscard]] static std::uint64_t ordered_ticks() noexcept {
        _mm_lfence();
        return __rdtsc();
    }

    [[nodiscard]] static std::uint64_t ticks_to_ns(std::uint64_t ticks) noexcept {
        // Before base_ticks_ only in a misuse (a stamp from before
        // calibration); clamp rather than wrap.
        const std::uint64_t delta = ticks > base_ticks_ ? ticks - base_ticks_ : 0;
        __extension__ using u128 = unsigned __int128;
        return base_ns_ + static_cast<std::uint64_t>((u128{delta} * mult_) >> 32);
    }

    [[nodiscard]] static std::uint64_t now_ns() noexcept {
        return ticks_to_ns(ordered_ticks());
    }

private:
    static inline std::uint64_t base_ticks_ = 0;
    static inline std::uint64_t base_ns_ = 0;
    static inline std::uint64_t mult_ = 0;  // ns per tick, as a 32.32 fixed-point number
    static inline double ticks_per_ns_ = 0.0;
    static inline double steady_per_raw_ = 0.0;
    static inline std::uint64_t window_ns_ = 0;
};

#endif  // TACHYON_HAS_TSC

// The clock for latency stamps: the calibrated, ordered TSC where it is
// trustworthy (invariant), steady_clock elsewhere. Both count ns from the
// same origin (TscClock takes steady_clock's), but stamps from one process
// must all come from this clock, never mixed with now_ns().
//
// init() calibrates once per process (thread-safe; ~20 ms the first time).
// Call it before starting threads that stamp: Pipeline::start() and the
// load client do. now_ns() before init() falls back to steady_clock.
class LatencyClock {
public:
    // True if stamps use the TSC.
    static bool init();

    [[nodiscard]] static std::uint64_t now_ns() noexcept {
#if defined(TACHYON_HAS_TSC)
        if (use_tsc_) {
            return TscClock::now_ns();
        }
#endif
        return tachyon::now_ns();
    }

    [[nodiscard]] static bool uses_tsc() noexcept { return use_tsc_; }

    // The calibration, for a run's log, e.g.
    //   TSC 2.611211 ticks/ns; steady_clock ran at 0.96533 x
    //   CLOCK_MONOTONIC_RAW over the 20.0 ms calibration window
    // or "steady_clock (no invariant TSC)". The server and load client print
    // it after "latency clock: ", the benchmarks under the context key
    // latency_clock. One line without commas, so a CSV consumer that counts
    // fields skips it. Allocates: call it at startup, after init(), never on
    // a hot path.
    static std::string describe();

private:
    static inline bool use_tsc_ = false;
};

}  // namespace tachyon
