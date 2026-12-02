#pragma once

// Clocks for latency stamping.
//
//   now_ns()            steady_clock (CLOCK_MONOTONIC through the vDSO)
//   TscClock::now_ns()  the CPU's time-stamp counter, converted to ns with a
//                       calibration taken against steady_clock at startup
//
// Both read the same hardware counter on this machine (the kernel's
// clocksource is the TSC); the difference is what surrounds the read. The
// vDSO call also checks the clocksource and loops on a sequence counter in
// case the kernel is updating its conversion parameters. TscClock is a bare
// rdtsc plus a multiply and shift. bench/clock_bench.cpp measures both, and
// docs/profiling.md records which one the stamping uses and why.

#include <chrono>
#include <cstdint>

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
// before earlier instructions have completed, or let later ones start
// before it. For stamping a message that is handed to another core, that
// skew is tens of cycles against a handoff of hundreds of ns, so the plain
// rdtsc is used. Timing a short code region exactly would need fences
// (lfence; rdtsc, or rdtscp; lfence); the clock benchmark measures what
// they cost.
//
// Conversion: ns = base_ns + ((ticks - base_ticks) * mult) >> 32, with a
// 128-bit product so it cannot overflow. The origin is steady_clock's at
// calibration, so right after calibrate() both clocks agree. They drift
// apart by the calibration's rate error (about 1e-6, i.e. ~1 us per
// second) plus NTP's slewing of steady_clock. So subtract TSC times only
// from TSC times, never from steady_clock times.
class TscClock {
public:
    // True if /proc/cpuinfo reports constant_tsc and nonstop_tsc.
    static bool invariant() noexcept;

    // Measures the TSC rate against steady_clock over about `window`.
    // Throws std::runtime_error if the TSC is not invariant. Call it before
    // starting any thread that reads the clock: the parameters are plain
    // globals, written here and only read afterwards, so thread creation
    // is what publishes them.
    static void calibrate(std::chrono::milliseconds window = std::chrono::milliseconds(20));

    [[nodiscard]] static bool calibrated() noexcept { return mult_ != 0; }
    [[nodiscard]] static double ticks_per_ns() noexcept { return ticks_per_ns_; }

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

    [[nodiscard]] static std::uint64_t now_ns() noexcept { return ticks_to_ns(ticks()); }

private:
    static inline std::uint64_t base_ticks_ = 0;
    static inline std::uint64_t base_ns_ = 0;
    static inline std::uint64_t mult_ = 0;  // ns per tick, as a 32.32 fixed-point number
    static inline double ticks_per_ns_ = 0.0;
};

#endif  // TACHYON_HAS_TSC

}  // namespace tachyon
