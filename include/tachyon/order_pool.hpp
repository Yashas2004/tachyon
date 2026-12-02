#pragma once

#include "tachyon/order.hpp"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace tachyon {

// Fixed-capacity storage for Orders: one contiguous slab, allocated once at
// construction, with an intrusive free list threaded through the free slots.
// acquire() and release() are O(1) and never allocate.
//
// Why not new/delete (or malloc) per order:
//   - The general-purpose allocator has unpredictable latency: it can take a
//     lock, walk size-class bins, or call into the kernel (brk/mmap) and
//     page-fault fresh memory, all on the hot path.
//   - Orders allocated over time scatter across the heap. One slab keeps them
//     in a bounded, contiguous region, which the TLB and prefetchers cover
//     far better.
//   - Capacity becomes an explicit, testable limit (BookFull) instead of an
//     out-of-memory failure somewhere in the middle of matching.
//
// Free list: a free slot's Order::next points to the next free slot. A free
// slot is in no price level, so its link fields are unused, and reusing
// `next` costs no extra memory per order. The list is LIFO: release() pushes
// and acquire() pops the most recently freed slot, which is the one most
// likely to still be in cache. Initially the slots are chained in address
// order, so a fresh book fills the slab sequentially.
//
// Not thread-safe, like the book that owns it.
class OrderPool {
public:
    // Allocates and value-initialises all `capacity` slots. Value
    // initialisation writes every byte, so every page of the slab is faulted
    // in here at startup rather than on the first order that lands on it.
    explicit OrderPool(std::size_t capacity) : slots_(checked_capacity(capacity)) {
        for (std::size_t i = 0; i + 1 < slots_.size(); ++i) {
            slots_[i].next = &slots_[i + 1];
        }
        free_head_ = slots_.data();
        available_ = slots_.size();
    }

    // Orders handed out point into slots_: copying or moving the pool would
    // leave them pointing at the wrong storage.
    OrderPool(const OrderPool&) = delete;
    OrderPool& operator=(const OrderPool&) = delete;
    OrderPool(OrderPool&&) = delete;
    OrderPool& operator=(OrderPool&&) = delete;
    ~OrderPool() = default;

    // A free slot, or nullptr if all `capacity()` slots are in use. The
    // slot's contents are unspecified apart from prev/next, which are null:
    // the caller sets every other field.
    [[nodiscard]] Order* acquire() noexcept {
        Order* order = free_head_;
        if (order == nullptr) {
            return nullptr;
        }
        free_head_ = order->next;
        order->next = nullptr;
        order->prev = nullptr;
        --available_;
        return order;
    }

    // Returns a slot obtained from acquire(). The order must already be
    // unlinked from its price level.
    void release(Order& order) noexcept {
        assert(owns(order));
        assert(available_ < slots_.size());
        order.next = free_head_;
        free_head_ = &order;
        ++available_;
    }

    [[nodiscard]] std::size_t capacity() const noexcept { return slots_.size(); }
    [[nodiscard]] std::size_t available() const noexcept { return available_; }
    [[nodiscard]] bool full() const noexcept { return available_ == 0; }

    // True if `order` is one of this pool's slots.
    [[nodiscard]] bool owns(const Order& order) const noexcept {
        // Compare as integers: relational comparison of pointers into
        // different arrays is unspecified.
        const auto address = reinterpret_cast<std::uintptr_t>(&order);
        const auto begin = reinterpret_cast<std::uintptr_t>(slots_.data());
        const auto end = reinterpret_cast<std::uintptr_t>(slots_.data() + slots_.size());
        return address >= begin && address < end &&
               (address - begin) % sizeof(Order) == 0;
    }

private:
    static std::size_t checked_capacity(std::size_t capacity) {
        if (capacity == 0) {
            throw std::invalid_argument("OrderPool: capacity must be positive");
        }
        return capacity;
    }

    std::vector<Order> slots_;
    Order* free_head_ = nullptr;
    std::size_t available_ = 0;
};

}  // namespace tachyon
