#pragma once

#include "tachyon/order.hpp"
#include "tachyon/types.hpp"

#include <cassert>
#include <cstdint>
#include <type_traits>

namespace tachyon {

// All resting orders at one price on one side, in time priority.
//
// An intrusive doubly-linked FIFO: head is the oldest order (matched first),
// tail is the newest (new orders are appended there). The links live inside
// Order, so nothing here allocates, and remove() unlinks an order from the
// head, middle or tail in O(1) given just the Order&.
//
// total_qty and order_count are maintained on every change, so "size at this
// price" and "orders at this price" (standard market-data fields) are O(1)
// reads instead of a list walk.
//
// alignas(32) with a 32-byte size puts exactly two levels in each cache line
// and never lets a level straddle a line boundary. The order book's
// next-best-level scan walks adjacent levels, so two per line halves the
// number of lines that scan touches.
struct alignas(32) PriceLevel {
    Order* head = nullptr;
    Order* tail = nullptr;
    TotalQty total_qty = 0;
    std::uint32_t order_count = 0;

    [[nodiscard]] bool empty() const noexcept { return head == nullptr; }

    // Appends `order` at the back of the queue: lowest time priority.
    void push_back(Order& order) noexcept {
        order.prev = tail;
        order.next = nullptr;
        if (tail != nullptr) {
            tail->next = &order;
        } else {
            head = &order;
        }
        tail = &order;
        total_qty += order.qty;
        ++order_count;
    }

    // Unlinks `order` (which must belong to this level) from wherever it is
    // in the queue. Its remaining quantity leaves the level's total.
    void remove(Order& order) noexcept {
        assert(order_count > 0);
        if (order.prev != nullptr) {
            order.prev->next = order.next;
        } else {
            head = order.next;
        }
        if (order.next != nullptr) {
            order.next->prev = order.prev;
        } else {
            tail = order.prev;
        }
        order.prev = nullptr;
        order.next = nullptr;
        total_qty -= order.qty;
        --order_count;
    }

    // Lowers `order`'s remaining quantity by `by` without moving it in the
    // queue. Used for partial fills and for reduce: neither one costs the
    // order its time priority. Reducing to exactly 0 is allowed (a maker that
    // is completely filled); the caller then remove()s it.
    void reduce(Order& order, Qty by) noexcept {
        assert(by <= order.qty);
        order.qty -= by;
        total_qty -= by;
    }
};

static_assert(sizeof(PriceLevel) == 32, "PriceLevel layout changed: two per cache line no longer holds");
static_assert(alignof(PriceLevel) == 32);
static_assert(kCacheLineSize % sizeof(PriceLevel) == 0);

}  // namespace tachyon
