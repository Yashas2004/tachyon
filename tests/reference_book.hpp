#pragma once

#include "tachyon/events.hpp"
#include "tachyon/types.hpp"

#include <algorithm>
#include <cstddef>
#include <functional>
#include <list>
#include <map>
#include <optional>
#include <vector>

namespace tachyon::test {

// A deliberately slow, obviously correct order book: the oracle for the
// randomized test.
//
// It shares no code with OrderBook. Price levels are std::map entries, each
// holding a std::list in arrival order, and finding an order by id is a
// linear search over the whole book. A market order has no price limit at
// all here, instead of OrderBook's worst-price-in-range trick. Nothing is
// fast; everything is easy to check by reading. It follows the same
// documented rules: validation order, event order and contents, reduce
// semantics.
class ReferenceBook {
public:
    struct RestingOrder {
        OrderId id = 0;
        Qty qty = 0;
    };
    using Queue = std::list<RestingOrder>;  // front = oldest = next to trade

    ReferenceBook(Price min_price, Price max_price, std::size_t max_orders)
        : min_price_(min_price), max_price_(max_price), max_orders_(max_orders) {}

    // BookFull rule: with max_orders orders resting, a limit order is
    // refused unless it crosses the opposite best (a crossing order frees a
    // slot before it could ever need one).

    Status add_limit(OrderId id, Side side, Price price, Qty qty) {
        Status status = Status::Ok;
        if (qty == 0) {
            status = Status::ZeroQuantity;
        } else if (price < min_price_ || price > max_price_) {
            status = Status::PriceOutOfRange;
        } else if (is_live(id)) {
            status = Status::DuplicateOrderId;
        } else if (live_orders() >= max_orders_ && !crosses_opposite_best(side, price)) {
            status = Status::BookFull;
        }
        if (status != Status::Ok) {
            events.push_back(Event::rejected(id, status, side, price, qty));
            return status;
        }

        events.push_back(Event::accepted(id, side, price, qty));
        const Qty remaining = match(id, side, OrderType::Limit, price, qty);
        if (remaining > 0) {
            if (side == Side::Buy) {
                bids[price].push_back(RestingOrder{id, remaining});
            } else {
                asks[price].push_back(RestingOrder{id, remaining});
            }
        }
        return Status::Ok;
    }

    Status add_market(OrderId id, Side side, Qty qty) {
        Status status = Status::Ok;
        if (qty == 0) {
            status = Status::ZeroQuantity;
        } else if (is_live(id)) {
            status = Status::DuplicateOrderId;
        }
        if (status != Status::Ok) {
            events.push_back(Event::rejected_market(id, status, side, qty));
            return status;
        }

        events.push_back(Event::accepted_market(id, side, qty));
        const Qty remaining = match(id, side, OrderType::Market, std::nullopt, qty);
        if (remaining > 0) {
            events.push_back(Event::cancelled_market(id, side, remaining));
        }
        return Status::Ok;
    }

    Status cancel(OrderId id) {
        Location where;
        const RestingOrder* order = find(id, where);
        if (order == nullptr) {
            events.push_back(Event::rejected(id, Status::UnknownOrderId, Side::Buy, 0, 0));
            return Status::UnknownOrderId;
        }
        events.push_back(Event::cancelled(id, where.side, where.price, order->qty));
        erase(where, id);
        return Status::Ok;
    }

    Status reduce(OrderId id, Qty reduce_by) {
        if (reduce_by == 0) {
            events.push_back(Event::rejected(id, Status::ZeroQuantity, Side::Buy, 0, reduce_by));
            return Status::ZeroQuantity;
        }
        Location where;
        RestingOrder* order = find(id, where);
        if (order == nullptr) {
            events.push_back(Event::rejected(id, Status::UnknownOrderId, Side::Buy, 0, reduce_by));
            return Status::UnknownOrderId;
        }

        if (reduce_by >= order->qty) {
            events.push_back(Event::cancelled(id, where.side, where.price, order->qty));
            erase(where, id);
        } else {
            order->qty -= reduce_by;
            events.push_back(Event::reduced(id, where.side, where.price, order->qty));
        }
        return Status::Ok;
    }

    [[nodiscard]] std::optional<Price> best_bid() const {
        if (bids.empty()) {
            return std::nullopt;
        }
        return bids.begin()->first;
    }

    [[nodiscard]] std::optional<Price> best_ask() const {
        if (asks.empty()) {
            return std::nullopt;
        }
        return asks.begin()->first;
    }

    [[nodiscard]] std::size_t live_orders() const {
        std::size_t count = 0;
        for (const auto& entry : bids) {
            count += entry.second.size();
        }
        for (const auto& entry : asks) {
            count += entry.second.size();
        }
        return count;
    }

    // Every event emitted so far, in order.
    std::vector<Event> events;

    // Best price first on both sides; a price only appears while its queue
    // is non-empty.
    std::map<Price, Queue, std::greater<>> bids;
    std::map<Price, Queue> asks;

private:
    struct Location {
        Side side = Side::Buy;
        Price price = 0;
    };

    // Linear search of the whole book. Returns the resting order with `id`
    // and sets `where`, or returns nullptr if no such order is resting.
    RestingOrder* find(OrderId id, Location& where) {
        for (auto& [price, queue] : bids) {
            for (RestingOrder& order : queue) {
                if (order.id == id) {
                    where = Location{Side::Buy, price};
                    return &order;
                }
            }
        }
        for (auto& [price, queue] : asks) {
            for (RestingOrder& order : queue) {
                if (order.id == id) {
                    where = Location{Side::Sell, price};
                    return &order;
                }
            }
        }
        return nullptr;
    }

    bool is_live(OrderId id) {
        Location ignored;
        return find(id, ignored) != nullptr;
    }

    Queue& queue_at(const Location& where) {
        if (where.side == Side::Buy) {
            return bids.at(where.price);
        }
        return asks.at(where.price);
    }

    void erase(const Location& where, OrderId id) {
        Queue& queue = queue_at(where);
        queue.remove_if([id](const RestingOrder& order) { return order.id == id; });
        if (queue.empty()) {
            if (where.side == Side::Buy) {
                bids.erase(where.price);
            } else {
                asks.erase(where.price);
            }
        }
    }

    // True if a resting order at `maker_price` can trade with an incoming
    // order on `taker_side` limited at `limit`.
    static bool crosses(Side taker_side, Price maker_price, Price limit) {
        if (taker_side == Side::Buy) {
            return maker_price <= limit;
        }
        return maker_price >= limit;
    }

    bool crosses_opposite_best(Side side, Price price) const {
        if (side == Side::Buy) {
            return !asks.empty() && crosses(side, asks.begin()->first, price);
        }
        return !bids.empty() && crosses(side, bids.begin()->first, price);
    }

    // Trades against the best levels of `levels` (the opposite side) until
    // filled or no longer crossing. No limit means a market order.
    template <typename Levels>
    Qty match_against(Levels& levels, OrderId taker_id, Side taker_side, OrderType taker_type,
                      std::optional<Price> limit, Qty qty) {
        while (qty > 0 && !levels.empty()) {
            auto best = levels.begin();
            const Price price = best->first;
            if (limit && !crosses(taker_side, price, *limit)) {
                break;
            }
            Queue& queue = best->second;
            while (qty > 0 && !queue.empty()) {
                RestingOrder& maker = queue.front();
                const Qty fill = std::min(qty, maker.qty);
                events.push_back(Event::fill(taker_id, maker.id, taker_side, price, fill, taker_type));
                maker.qty -= fill;
                qty -= fill;
                if (maker.qty == 0) {
                    queue.pop_front();
                }
            }
            if (queue.empty()) {
                levels.erase(best);
            }
        }
        return qty;
    }

    Qty match(OrderId taker_id, Side taker_side, OrderType taker_type, std::optional<Price> limit,
              Qty qty) {
        if (taker_side == Side::Buy) {
            return match_against(asks, taker_id, taker_side, taker_type, limit, qty);
        }
        return match_against(bids, taker_id, taker_side, taker_type, limit, qty);
    }

    Price min_price_;
    Price max_price_;
    std::size_t max_orders_;
};

}  // namespace tachyon::test
