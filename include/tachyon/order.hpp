#pragma once

#include "tachyon/types.hpp"

#include <cstddef>
#include <type_traits>

namespace tachyon {

// Cache line size on x86-64 and most ARM64 cores. Hard-coded rather than
// std::hardware_destructive_interference_size, whose value GCC warns may
// differ between translation units compiled with different -march flags.
inline constexpr std::size_t kCacheLineSize = 64;

// A resting order, and at the same time the node of its price level's FIFO
// list. Because prev/next live inside the order (an "intrusive" list),
// linking an order into a level never allocates, and an order can be
// unlinked from anywhere in the queue in O(1) given only its Order*, which is
// what makes cancel O(1).
//
// Layout: 40 bytes, 8-byte aligned (checked by the static_asserts below).
//
//   offset  size  field  used by
//        0     8  prev   cancel: unlink
//        8     8  next   matching: advance the FIFO; cancel: unlink
//       16     8  id     fill events; clearing the id lookup slot
//       24     8  price  cancel: locate the price level
//       32     4  qty    matching: remaining quantity
//       36     1  side   cancel: pick the bid or ask ladder
//       37     3  (padding)
//
// Cache lines: orders are stored contiguously (see OrderBook). With a 40-byte
// stride, 8 orders fill exactly 5 cache lines, and about half of them
// straddle a line boundary, so touching one of those can cost two cache
// misses instead of one. alignas(64) would guarantee one line per order, but
// at 64 B instead of 40 B (60% more memory) fewer orders fit in L1/L2, and the
// book as a whole misses more often. We keep 40 B for now. Phase 2 replaces
// order storage with a pool and revisits this with benchmark data.
struct Order {
    Order* prev = nullptr;
    Order* next = nullptr;
    OrderId id = 0;
    Price price = 0;
    Qty qty = 0;  // remaining, not original, quantity
    Side side = Side::Buy;
};

static_assert(std::is_standard_layout_v<Order>,
              "offsetof below is only well-defined for standard-layout types");
static_assert(std::is_trivially_copyable_v<Order>);

static_assert(sizeof(Order) == 40, "Order layout changed: update the table above");
static_assert(alignof(Order) == 8);
static_assert(offsetof(Order, prev) == 0);
static_assert(offsetof(Order, next) == 8);
static_assert(offsetof(Order, id) == 16);
static_assert(offsetof(Order, price) == 24);
static_assert(offsetof(Order, qty) == 32);
static_assert(offsetof(Order, side) == 36);

// Any object no larger than a cache line spans at most two lines.
static_assert(sizeof(Order) <= kCacheLineSize,
              "an Order must never span more than two cache lines");

}  // namespace tachyon
