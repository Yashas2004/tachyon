#pragma once

#include "tachyon/events.hpp"
#include "tachyon/order.hpp"
#include "tachyon/order_book.hpp"
#include "tachyon/types.hpp"

#include <ostream>
#include <utility>
#include <vector>

namespace tachyon {

// GoogleTest printers, found by argument-dependent lookup, so a failing
// expectation shows readable values instead of raw bytes.

inline const char* to_string(Side side) {
    if (side == Side::Buy) {
        return "Buy";
    }
    return "Sell";
}

inline const char* to_string(Status status) {
    switch (status) {
        case Status::Ok: return "Ok";
        case Status::ZeroQuantity: return "ZeroQuantity";
        case Status::PriceOutOfRange: return "PriceOutOfRange";
        case Status::OrderIdOutOfRange: return "OrderIdOutOfRange";
        case Status::DuplicateOrderId: return "DuplicateOrderId";
        case Status::UnknownOrderId: return "UnknownOrderId";
    }
    return "?";
}

inline const char* to_string(EventType type) {
    switch (type) {
        case EventType::Accepted: return "Accepted";
        case EventType::Fill: return "Fill";
        case EventType::Cancelled: return "Cancelled";
        case EventType::Reduced: return "Reduced";
        case EventType::Rejected: return "Rejected";
    }
    return "?";
}

inline const char* to_string(OrderType type) {
    if (type == OrderType::Limit) {
        return "Limit";
    }
    return "Market";
}

inline void PrintTo(Side side, std::ostream* os) { *os << to_string(side); }
inline void PrintTo(Status status, std::ostream* os) { *os << to_string(status); }

inline void PrintTo(const Event& e, std::ostream* os) {
    *os << to_string(e.type) << "{id=" << e.order_id << " " << to_string(e.order_type)
        << " side=" << to_string(e.side) << " price=" << e.price << " qty=" << e.qty;
    if (e.type == EventType::Fill) {
        *os << " maker=" << e.maker_id;
    }
    if (e.type == EventType::Rejected) {
        *os << " status=" << to_string(e.status);
    }
    *os << "}";
}

}  // namespace tachyon

namespace tachyon::test {

// Records every event. It allocates (std::vector), which is fine here: the
// book never allocates, only this test sink does.
struct RecordingSink {
    std::vector<Event> events;

    void on_event(const Event& event) noexcept { events.push_back(event); }

    // Returns everything recorded so far and starts a fresh recording.
    std::vector<Event> take() {
        std::vector<Event> taken = std::move(events);
        events.clear();
        return taken;
    }
};

using TestBook = OrderBook<RecordingSink>;

// Ids at one price level in queue order, head (next to trade) first.
inline std::vector<OrderId> queue_ids(const TestBook& book, Side side, Price price) {
    std::vector<OrderId> ids;
    for (const Order* order = book.level(side, price).head; order != nullptr;
         order = order->next) {
        ids.push_back(order->id);
    }
    return ids;
}

}  // namespace tachyon::test
