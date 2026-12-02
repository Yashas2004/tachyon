#pragma once

#include <cstdint>

namespace tachyon {

// Prices are integer ticks. Floating point is never used for prices or
// quantities: binary floating point cannot represent most decimal prices
// exactly, and an order book must compare prices exactly (a bid and an ask at
// the same price must cross). Tick size and decimal conversion live outside
// the engine.
using Price = std::int64_t;

// Remaining quantity of a single order. 32 bits keeps Order small (see
// order.hpp) and covers any realistic single-order size.
using Qty = std::uint32_t;

// Sum of many orders' quantities, e.g. a price level's total. A sum of 32-bit
// quantities can exceed 32 bits; a 64-bit sum cannot overflow for any
// realistic number of orders.
using TotalQty = std::uint64_t;

// Order ids are chosen by clients: any 64-bit value, with no density or range
// assumption. The book finds orders by id through a hash map (OrderIdMap).
// An id may be reused once its previous order has left the book.
using OrderId = std::uint64_t;

enum class Side : std::uint8_t { Buy, Sell };

// Limit orders carry a price; market orders do not. Events say which kind of
// order they describe explicitly (see Event::order_type) rather than through
// a reserved price value: every price in a book's range, 0 included, is a
// legal limit price, so no value can double as "no price".
enum class OrderType : std::uint8_t { Limit, Market };

[[nodiscard]] constexpr Side opposite(Side side) noexcept {
    if (side == Side::Buy) {
        return Side::Sell;
    }
    return Side::Buy;
}

// Result of every order book operation. Errors are returned as values, never
// thrown: an exception on the hot path costs an unpredictable, very slow
// unwind, and the possibility of one constrains how the compiler can optimize
// the matching loop.
enum class Status : std::uint8_t {
    Ok,
    ZeroQuantity,       // order qty, or the amount to reduce by, was 0
    PriceOutOfRange,    // limit price outside [min_price, max_price]
    DuplicateOrderId,   // id belongs to an order that is still live
    UnknownOrderId,     // cancel or reduce of an id that is not live
    BookFull,           // max_orders orders already rest and this one would too
};

}  // namespace tachyon
