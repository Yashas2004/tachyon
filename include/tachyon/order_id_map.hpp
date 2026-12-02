#pragma once

#include "tachyon/order.hpp"
#include "tachyon/types.hpp"

#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <vector>

namespace tachyon {

// Fibonacci hashing: multiply by 2^64 / golden ratio and keep the top `bits`
// bits. One multiply and one shift. The multiply carries every input bit
// upward, so the top bits depend on the whole id, and sequential or strided
// ids (1, 2, 3... or multiples of 2^k, typical of client id schemes) spread
// evenly over the table rather than clustering.
//
// Tradeoff: this is a fixed, public hash. A client who knows it could pick
// ids that collide and lengthen probe chains, slowing only lookups (never
// correctness). A venue exposed to hostile clients would add a per-process
// random seed, or rely on the gateway to assign internal ids.
struct FibonacciHash {
    [[nodiscard]] static constexpr std::size_t slot(OrderId id, unsigned bits) noexcept {
        constexpr std::uint64_t kGolden = 0x9E37'79B9'7F4A'7C15ULL;
        return static_cast<std::size_t>((id * kGolden) >> (64U - bits));
    }
};

// OrderId -> Order* for every resting order: open addressing with linear
// probing, in one flat pre-sized array. Nothing allocates after construction.
//
// Why not std::unordered_map on the hot path:
//   - Node allocation: every insert allocates a node and every erase frees
//     one, so each add/cancel goes through the general-purpose allocator,
//     with its unpredictable latency.
//   - Pointer chasing: a lookup reads the bucket array, then follows a
//     pointer to a node somewhere else on the heap (and on to further nodes
//     on collision). Each hop is a dependent load, likely a cache miss.
//   - Rehashing: growing past the max load factor allocates a new bucket
//     array and relinks every node: a multi-millisecond stall at a moment
//     nobody chooses.
// Here a lookup hashes to a slot and scans forward through adjacent slots.
// A slot is 16 bytes (4 per cache line) and at load factor <= 0.5 the
// expected probe length is about 1.5 slots, so a lookup is usually a single
// cache miss. Keys are stored in the slots, so probing never dereferences an
// Order.
//
// Capacity: `capacity` is the most entries the map holds at once (the
// book's max resting orders). The table has bit_ceil(2 * capacity) slots, so
// the load factor never exceeds 0.5, where linear probing stays short. The
// power-of-two size turns "mod size" into a mask.
//
// Empty slots: any uint64 is a valid client id, so no key value can mean
// "empty". An empty slot is instead one whose value is nullptr; a live entry
// always points at an Order.
//
// Deletion: backward shift instead of tombstones. A tombstone keeps probe
// chains long after their keys are gone, so lookups slow down over time and
// the table eventually needs a rebuild. Backward shift moves later entries of
// the chain into the hole, leaving the table exactly as if the erased key
// had never been inserted. Cost: erase may move a few entries, all within the
// same short cluster.
//
// `Hash` provides `static std::size_t slot(OrderId, unsigned bits)` returning
// a value in [0, 2^bits). It is a template parameter so tests can substitute
// a trivial hash and build exact collisions.
template <typename Hash = FibonacciHash>
class OrderIdMap {
public:
    static constexpr std::size_t kNotFound = std::numeric_limits<std::size_t>::max();

    // Allocates and zeroes the whole table, so every page is faulted in at
    // startup.
    explicit OrderIdMap(std::size_t capacity)
        : capacity_(checked_capacity(capacity)),
          bits_(static_cast<unsigned>(std::countr_zero(std::bit_ceil(2 * capacity)))),
          mask_(std::bit_ceil(2 * capacity) - 1),
          slots_(std::bit_ceil(2 * capacity)) {}

    // The Order for `id`, or nullptr if `id` is not in the map.
    [[nodiscard]] Order* find(OrderId id) const noexcept {
        std::size_t index = home(id);
        while (true) {
            const Slot& slot = slots_[index];
            if (slot.value == nullptr) {
                return nullptr;  // reached the end of the chain
            }
            if (slot.key == id) {
                return slot.value;
            }
            index = (index + 1) & mask_;
        }
    }

    // Maps `id` to `order` (non-null). Returns false, changing nothing, if
    // `id` is already present or the map already holds capacity() entries.
    [[nodiscard]] bool insert(OrderId id, Order* order) noexcept {
        assert(order != nullptr);
        if (size_ == capacity_) {
            return false;
        }
        std::size_t index = home(id);
        while (slots_[index].value != nullptr) {
            if (slots_[index].key == id) {
                return false;
            }
            index = (index + 1) & mask_;
        }
        slots_[index] = Slot{id, order};
        ++size_;
        return true;
    }

    // Removes `id`. Returns false if it was not present.
    bool erase(OrderId id) noexcept {
        std::size_t hole = slot_index(id);
        if (hole == kNotFound) {
            return false;
        }
        // Backward shift. Walk the rest of the cluster after the hole. An
        // entry may move back into the hole only if its home slot is not in
        // the cyclic range (hole, current]: otherwise moving it would put it
        // before its home, where a lookup would never find it. After a move
        // the entry's old slot becomes the new hole. The first empty slot
        // ends the cluster.
        std::size_t current = hole;
        while (true) {
            current = (current + 1) & mask_;
            const Slot& slot = slots_[current];
            if (slot.value == nullptr) {
                break;
            }
            const std::size_t want = home(slot.key);
            if (in_cyclic_range(want, hole, current)) {
                continue;  // its home is after the hole: it must stay
            }
            slots_[hole] = slot;
            hole = current;
        }
        slots_[hole] = Slot{};
        --size_;
        return true;
    }

    // The table index holding `id`, or kNotFound. For tests and diagnostics.
    [[nodiscard]] std::size_t slot_index(OrderId id) const noexcept {
        std::size_t index = home(id);
        while (slots_[index].value != nullptr) {
            if (slots_[index].key == id) {
                return index;
            }
            index = (index + 1) & mask_;
        }
        return kNotFound;
    }

    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
    [[nodiscard]] std::size_t table_size() const noexcept { return slots_.size(); }

private:
    struct Slot {
        OrderId key = 0;
        Order* value = nullptr;  // nullptr marks an empty slot
    };
    static_assert(sizeof(Slot) == 16, "four slots per cache line");

    static std::size_t checked_capacity(std::size_t capacity) {
        // 2 * capacity must not overflow, and bit_ceil of it must be
        // representable.
        if (capacity == 0 || capacity > (std::numeric_limits<std::size_t>::max() >> 2)) {
            throw std::invalid_argument("OrderIdMap: capacity out of range");
        }
        return capacity;
    }

    [[nodiscard]] std::size_t home(OrderId id) const noexcept {
        const std::size_t index = Hash::slot(id, bits_);
        assert(index <= mask_);
        return index;
    }

    // True if `x` lies in the cyclic interval (after, upto] of table indices.
    static bool in_cyclic_range(std::size_t x, std::size_t after, std::size_t upto) noexcept {
        if (after <= upto) {
            return after < x && x <= upto;
        }
        return after < x || x <= upto;  // the interval wraps past the end
    }

    std::size_t capacity_;
    unsigned bits_;     // log2(table size), >= 1 since the table has >= 2 slots
    std::size_t mask_;  // table size - 1
    std::vector<Slot> slots_;
    std::size_t size_ = 0;
};

}  // namespace tachyon
