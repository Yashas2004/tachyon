#pragma once

// The only mutable state the gateway and publisher share outside the
// pipeline's rings: two arrays of flags, each written by one side and read
// by the other.
//
//   slot_released[slot]       publisher stores true (release) once it has
//                             closed the slot's fd after SessionClose; the
//                             gateway reads it (acquire) before reusing the
//                             slot, and stores false (relaxed) when it opens
//                             a session there, before pushing SessionOpen.
//   number_available[number]  publisher stores true (release) once the
//                             connection number's session is closed AND none
//                             of its orders still rest in the book; the
//                             gateway reads it (acquire) when allocating a
//                             number, and stores false (relaxed) when it
//                             takes one.
//
// Neither flag is ever written by both threads at once: the gateway writes
// only flags that are true (free), and the publisher writes them back to
// true only after processing the SessionClose that the gateway sent after
// its own write. The acquire/release pairs make everything the publisher
// did before freeing (closing the fd, clearing its routing entry) visible
// to the gateway before it reuses the slot or number.
//
// In the server both sides run on the one I/O thread (io_loop.hpp), so the
// acquire/release pairs order nothing there; they cost a plain mov on x86,
// on a path taken only at connect and disconnect. The flags stay atomic
// because tests watch them from other threads while the server runs
// (net_publisher_test reads number_available), and because they keep the
// gateway and publisher correct in any composition.
//
// Touched only on connect and disconnect, never per message, so the flags
// are packed together without padding.
//
// Connection-number range: a server with several I/O shards gives each
// shard's gateway its own disjoint range [first_number, first_number +
// numbers) of the global numbers, so no two shards can ever hand out the
// same number and the number alone tells which shard owns an order id.
// Arrays stay indexed by the global number (the publisher's per-number
// arrays are too), which keeps every lookup a plain index; flags outside
// the range start false and are never taken. The default range is every
// number, as with one shard.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>

namespace tachyon::net {

// Connection numbers are the top 16 bits of an internal order id.
inline constexpr std::uint32_t kMaxConnectionNumbers = 1U << 16;

class SharedSessionState {
public:
    // Throws std::invalid_argument for a bad size (setup only).
    SharedSessionState(std::size_t max_sessions, std::uint32_t connection_numbers)
        : SharedSessionState(max_sessions, connection_numbers, 0, connection_numbers) {}

    // Only the numbers in [first_number, first_number + numbers) are ever
    // handed out. Throws std::invalid_argument for a bad size or range.
    SharedSessionState(std::size_t max_sessions, std::uint32_t connection_numbers,
                       std::uint32_t first_number, std::uint32_t numbers)
        : max_sessions_(checked_sessions(max_sessions)),
          connection_numbers_(checked_numbers(connection_numbers)),
          first_number_(first_number),
          numbers_(checked_range(connection_numbers, first_number, numbers)),
          slot_released_(std::make_unique<std::atomic<bool>[]>(max_sessions)),
          number_available_(std::make_unique<std::atomic<bool>[]>(connection_numbers)) {
        for (std::size_t i = 0; i < max_sessions_; ++i) {
            slot_released_[i].store(true, std::memory_order_relaxed);
        }
        for (std::uint32_t n = 0; n < connection_numbers_; ++n) {
            const bool mine = n >= first_number_ && n - first_number_ < numbers_;
            number_available_[n].store(mine, std::memory_order_relaxed);
        }
    }

    [[nodiscard]] std::size_t max_sessions() const noexcept { return max_sessions_; }
    // The size of the global number space (what per-number arrays hold).
    [[nodiscard]] std::uint32_t connection_numbers() const noexcept { return connection_numbers_; }
    // This side's range within it.
    [[nodiscard]] std::uint32_t first_number() const noexcept { return first_number_; }
    [[nodiscard]] std::uint32_t numbers() const noexcept { return numbers_; }

    [[nodiscard]] std::atomic<bool>& slot_released(std::size_t slot) noexcept {
        return slot_released_[slot];
    }
    [[nodiscard]] std::atomic<bool>& number_available(std::uint32_t number) noexcept {
        return number_available_[number];
    }

private:
    static std::size_t checked_sessions(std::size_t n) {
        if (n == 0) {
            throw std::invalid_argument("SharedSessionState: max_sessions must be positive");
        }
        return n;
    }
    static std::uint32_t checked_numbers(std::uint32_t n) {
        if (n == 0 || n > kMaxConnectionNumbers) {
            throw std::invalid_argument("SharedSessionState: connection_numbers must be 1..65536");
        }
        return n;
    }
    static std::uint32_t checked_range(std::uint32_t total, std::uint32_t first, std::uint32_t n) {
        if (n == 0 || first >= total || n > total - first) {
            throw std::invalid_argument(
                "SharedSessionState: the number range must be non-empty and within "
                "connection_numbers");
        }
        return n;
    }

    std::size_t max_sessions_;
    std::uint32_t connection_numbers_;
    std::uint32_t first_number_;
    std::uint32_t numbers_;
    std::unique_ptr<std::atomic<bool>[]> slot_released_;
    std::unique_ptr<std::atomic<bool>[]> number_available_;
};

}  // namespace tachyon::net
