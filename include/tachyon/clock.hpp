#pragma once

// Clocks for latency stamping.

#include <chrono>
#include <cstdint>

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

}  // namespace tachyon
