#pragma once

#include "tachyon/types.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <type_traits>

namespace tachyon {

enum class EventType : std::uint8_t {
    Accepted,   // order passed validation
    Fill,       // one match between an incoming (taker) and a resting (maker) order
    Cancelled,  // order removed without trading
    Reduced,    // resting order's quantity lowered in place
    Rejected,   // operation refused; `status` says why
};

// One flat record for every kind of event.
//
// A single trivially copyable struct (rather than a std::variant of per-type
// structs) keeps the sink interface to one function and lets a sink copy an
// event with a plain 32-byte memcpy. At 32 bytes, two events fit in a cache
// line when buffered.
//
// Fields used by each type (unused fields are zero):
//   Accepted   order_id, side, price, qty = original quantity
//   Fill       order_id = taker, maker_id = resting order, side = taker side,
//              price = the resting order's price, qty = filled quantity
//   Cancelled  order_id, side, price, qty = quantity removed
//   Reduced    order_id, side, price, qty = new remaining quantity
//   Rejected   order_id, status = reason, and side/price/qty echoing the
//              request (zero where the request had no such field)
//
// order_type is the type of the order named by order_id, on every event.
// When it is Market, `price` carries no information (it is 0) and must not be
// read as a price: 0 can be a perfectly valid limit price, so only
// order_type tells a market order's events apart from a limit order at 0.
// The exception is Fill, whose price is always the trade price. Cancel and
// reduce only ever touch resting orders, which are always limit orders.
//
// order_type sits in what used to be a padding byte, so Event stays 32 bytes.
struct Event {
    EventType type = EventType::Accepted;
    Side side = Side::Buy;
    Status status = Status::Ok;
    OrderType order_type = OrderType::Limit;
    Qty qty = 0;
    OrderId order_id = 0;
    OrderId maker_id = 0;
    Price price = 0;

    friend bool operator==(const Event&, const Event&) = default;

    [[nodiscard]] static constexpr Event accepted(OrderId id, Side side, Price price,
                                                  Qty qty) noexcept {
        Event e;
        e.type = EventType::Accepted;
        e.order_id = id;
        e.side = side;
        e.price = price;
        e.qty = qty;
        return e;
    }

    // A market order's Accepted event: no price.
    [[nodiscard]] static constexpr Event accepted_market(OrderId id, Side side,
                                                         Qty qty) noexcept {
        Event e = accepted(id, side, 0, qty);
        e.order_type = OrderType::Market;
        return e;
    }

    [[nodiscard]] static constexpr Event fill(OrderId taker_id, OrderId maker_id,
                                              Side taker_side, Price price, Qty qty,
                                              OrderType taker_type = OrderType::Limit) noexcept {
        Event e;
        e.type = EventType::Fill;
        e.order_type = taker_type;
        e.order_id = taker_id;
        e.maker_id = maker_id;
        e.side = taker_side;
        e.price = price;
        e.qty = qty;
        return e;
    }

    [[nodiscard]] static constexpr Event cancelled(OrderId id, Side side, Price price,
                                                   Qty qty_removed) noexcept {
        Event e;
        e.type = EventType::Cancelled;
        e.order_id = id;
        e.side = side;
        e.price = price;
        e.qty = qty_removed;
        return e;
    }

    // The unfilled remainder of a market order, cancelled because a market
    // order never rests.
    [[nodiscard]] static constexpr Event cancelled_market(OrderId id, Side side,
                                                          Qty qty_removed) noexcept {
        Event e = cancelled(id, side, 0, qty_removed);
        e.order_type = OrderType::Market;
        return e;
    }

    [[nodiscard]] static constexpr Event reduced(OrderId id, Side side, Price price,
                                                 Qty new_qty) noexcept {
        Event e;
        e.type = EventType::Reduced;
        e.order_id = id;
        e.side = side;
        e.price = price;
        e.qty = new_qty;
        return e;
    }

    [[nodiscard]] static constexpr Event rejected(OrderId id, Status reason, Side side,
                                                  Price price, Qty qty) noexcept {
        Event e;
        e.type = EventType::Rejected;
        e.order_id = id;
        e.status = reason;
        e.side = side;
        e.price = price;
        e.qty = qty;
        return e;
    }

    // A rejected market order: no price.
    [[nodiscard]] static constexpr Event rejected_market(OrderId id, Status reason, Side side,
                                                         Qty qty) noexcept {
        Event e = rejected(id, reason, side, 0, qty);
        e.order_type = OrderType::Market;
        return e;
    }
};

static_assert(std::is_trivially_copyable_v<Event>);
static_assert(sizeof(Event) == 32, "Event layout changed: two per cache line no longer holds");
static_assert(std::is_standard_layout_v<Event>);
static_assert(offsetof(Event, order_type) == 3, "order_type must stay in the former padding byte");
static_assert(offsetof(Event, qty) == 4);

// Anything with a noexcept on_event(const Event&) can receive events: a
// buffer (SpanSink below), a callback wrapper, a counter in a benchmark.
// The book takes the sink as a template parameter, so delivery is a direct,
// inlinable call: no virtual dispatch and no function pointer.
// Requiring noexcept keeps the "no exceptions on the hot path" rule
// enforceable at compile time.
template <typename S>
concept EventSink = requires(S& sink, const Event& event) {
    { sink.on_event(event) } noexcept;
};

// Writes events into a caller-provided buffer and never allocates.
//
// If the buffer fills up, further events are dropped and counted, never
// written out of bounds. The caller sizes the buffer for its worst case: a
// single add produces at most 2 events plus one per fill. Check overflowed()
// and call clear() between operations.
class SpanSink {
public:
    explicit SpanSink(std::span<Event> buffer) noexcept : buffer_(buffer) {}

    void on_event(const Event& event) noexcept {
        if (size_ < buffer_.size()) {
            buffer_[size_] = event;
            ++size_;
        } else {
            ++dropped_;
        }
    }

    [[nodiscard]] std::span<const Event> events() const noexcept {
        return buffer_.first(size_);
    }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] std::size_t dropped() const noexcept { return dropped_; }
    [[nodiscard]] bool overflowed() const noexcept { return dropped_ != 0; }

    void clear() noexcept {
        size_ = 0;
        dropped_ = 0;
    }

private:
    std::span<Event> buffer_;
    std::size_t size_ = 0;
    std::size_t dropped_ = 0;
};

static_assert(EventSink<SpanSink>);

}  // namespace tachyon
