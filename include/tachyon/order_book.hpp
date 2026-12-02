#pragma once

#include "tachyon/events.hpp"
#include "tachyon/order.hpp"
#include "tachyon/order_id_map.hpp"
#include "tachyon/order_pool.hpp"
#include "tachyon/price_level.hpp"
#include "tachyon/types.hpp"

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <vector>

namespace tachyon {

struct BookConfig {
    Price min_price = 0;         // lowest accepted price, in ticks
    Price max_price = 0;         // highest accepted price, in ticks
    std::size_t max_orders = 0;  // most orders that can rest at once
};

// Upper bound on price levels per side.
// Memory: 2^20 levels x 32 B per PriceLevel = 32 MiB per side, 64 MiB for
// both ladders, allocated up front. That is already well past L3, so a wider
// band would mostly add memory nobody touches. Instruments that need more
// should use a coarser tick or re-centre the band.
inline constexpr std::uint64_t kMaxPriceLevels = std::uint64_t{1} << 20;

// Single-symbol limit order book with price-time priority matching.
//
// Prices map to a flat array of PriceLevels per side, indexed by
// (price - min_price). Each level is an intrusive FIFO of Orders. Every
// operation is O(1) apart from the next-best-level scan (see
// find_next_best()), returns a Status instead of throwing, and reports what
// happened through `Sink` without allocating.
//
// Events for one add: Accepted, then one Fill per match in priority order. A
// rejected operation produces exactly one Rejected event.
//
// Not thread-safe: the book is driven by a single thread by design.
template <EventSink Sink>
class OrderBook {
public:
    // Allocates every structure the book will ever use, so no operation
    // allocates later. Throws std::invalid_argument for an invalid config:
    // construction happens once at startup, never on the hot path.
    OrderBook(const BookConfig& config, Sink& sink)
        : sink_(sink),
          min_price_(config.min_price),
          max_price_(config.max_price),
          num_levels_(checked_level_count(config)),
          by_id_(checked_max_orders(config)),
          pool_(config.max_orders) {
        for (std::vector<PriceLevel>& ladder : ladders_) {
            ladder.assign(static_cast<std::size_t>(num_levels_), PriceLevel{});
        }
    }

    // Orders and levels point into this object's own vectors, and the sink is
    // held by reference: copying or moving the book would alias that state.
    OrderBook(const OrderBook&) = delete;
    OrderBook& operator=(const OrderBook&) = delete;
    OrderBook(OrderBook&&) = delete;
    OrderBook& operator=(OrderBook&&) = delete;
    ~OrderBook() = default;

    // Adds a limit order. It first matches against the opposite side (best
    // price first, FIFO within a price, always at the resting order's price);
    // any remainder rests at `price` behind the orders already there.
    //
    // Checked in this order: ZeroQuantity, PriceOutOfRange,
    // DuplicateOrderId, BookFull.
    //
    // BookFull: only an order that might need to rest needs a free slot.
    // If the pool is full, an order that does not cross the opposite best
    // would rest in full, so it is rejected. An order that does cross is
    // accepted even when the pool is full, because if any of it is left to
    // rest after matching, a slot is guaranteed to be free by then:
    //   - it crosses, so it trades with at least one maker;
    //   - a remainder means it consumed every maker it reached in full (it
    //     only stops early on a maker once its own quantity is exhausted);
    //   - each fully filled maker released its slot.
    // So at least one slot was freed before rest() runs (asserted there).
    // The check needs no lookahead: one comparison against the best price.
    [[nodiscard]] Status add_limit(OrderId id, Side side, Price price, Qty qty) noexcept {
        Status status = Status::Ok;
        if (qty == 0) {
            status = Status::ZeroQuantity;
        } else if (price < min_price_ || price > max_price_) {
            status = Status::PriceOutOfRange;
        } else if (by_id_.find(id) != nullptr) {
            status = Status::DuplicateOrderId;
        } else if (pool_.full() && !crosses_best(side, to_index(price))) {
            status = Status::BookFull;
        }
        if (status != Status::Ok) {
            sink_.on_event(Event::rejected(id, status, side, price, qty));
            return status;
        }

        sink_.on_event(Event::accepted(id, side, price, qty));
        const std::int64_t index = to_index(price);
        const Qty remaining = match(id, side, OrderType::Limit, index, qty);
        if (remaining > 0) {
            rest(id, side, index, remaining);
        }
        return Status::Ok;
    }

    // Adds a market order: it trades against the opposite side at any price
    // and never rests. Whatever cannot be filled is cancelled immediately, so
    // a market order on an empty book produces Accepted followed by
    // Cancelled. Its events carry order_type = Market (see Event).
    //
    // Checked in this order: ZeroQuantity, DuplicateOrderId. Even though a
    // market order never rests, its id must not clash with a live order, or
    // fill events would be ambiguous. It never needs a pool slot, so it is
    // never rejected with BookFull.
    [[nodiscard]] Status add_market(OrderId id, Side side, Qty qty) noexcept {
        Status status = Status::Ok;
        if (qty == 0) {
            status = Status::ZeroQuantity;
        } else if (by_id_.find(id) != nullptr) {
            status = Status::DuplicateOrderId;
        }
        if (status != Status::Ok) {
            sink_.on_event(Event::rejected_market(id, status, side, qty));
            return status;
        }

        sink_.on_event(Event::accepted_market(id, side, qty));
        // A market order is matched as a limit order at the worst price the
        // book can hold, so it may trade at every level in range and the
        // matching loop needs no special case.
        std::int64_t limit_index = 0;  // sell: willing to go down to min_price
        if (side == Side::Buy) {
            limit_index = num_levels_ - 1;  // buy: willing to pay up to max_price
        }
        const Qty remaining = match(id, side, OrderType::Market, limit_index, qty);
        if (remaining > 0) {
            sink_.on_event(Event::cancelled_market(id, side, remaining));
        }
        return Status::Ok;
    }

    // Removes a resting order. O(1): the id lookup finds the order and the
    // intrusive links unlink it from anywhere in its level's queue.
    [[nodiscard]] Status cancel(OrderId id) noexcept {
        Order* order = find_live(id);
        if (order == nullptr) {
            sink_.on_event(Event::rejected(id, Status::UnknownOrderId, Side::Buy, 0, 0));
            return Status::UnknownOrderId;
        }
        sink_.on_event(Event::cancelled(order->id, order->side, order->price, order->qty));
        remove_resting(*order);
        return Status::Ok;
    }

    // Lowers a resting order's quantity by `reduce_by` in place, so it keeps
    // its position in the queue (only a quantity increase would have to lose
    // time priority). Reducing by the whole remaining quantity or more
    // removes the order, as a cancel does.
    //
    // Checked in this order: ZeroQuantity, UnknownOrderId.
    [[nodiscard]] Status reduce(OrderId id, Qty reduce_by) noexcept {
        Order* order = find_live(id);
        Status status = Status::Ok;
        if (reduce_by == 0) {
            status = Status::ZeroQuantity;
        } else if (order == nullptr) {
            status = Status::UnknownOrderId;
        }
        if (status != Status::Ok) {
            sink_.on_event(Event::rejected(id, status, Side::Buy, 0, reduce_by));
            return status;
        }

        if (reduce_by >= order->qty) {
            sink_.on_event(Event::cancelled(order->id, order->side, order->price, order->qty));
            remove_resting(*order);
            return Status::Ok;
        }
        level_at(order->side, to_index(order->price)).reduce(*order, reduce_by);
        sink_.on_event(Event::reduced(order->id, order->side, order->price, order->qty));
        return Status::Ok;
    }

    // ---- Read-only queries (tests, benchmarks, market data) ----

    [[nodiscard]] std::optional<Price> best_bid() const noexcept { return best_price(Side::Buy); }
    [[nodiscard]] std::optional<Price> best_ask() const noexcept { return best_price(Side::Sell); }

    // The level at `price` on `side`. Precondition: price is within
    // [min_price(), max_price()].
    [[nodiscard]] const PriceLevel& level(Side side, Price price) const noexcept {
        assert(price >= min_price_ && price <= max_price_);
        return level_at(side, to_index(price));
    }

    // The live order with this id, or nullptr if there is none.
    [[nodiscard]] const Order* find(OrderId id) const noexcept { return by_id_.find(id); }

    [[nodiscard]] std::size_t live_orders() const noexcept { return live_orders_; }
    [[nodiscard]] Price min_price() const noexcept { return min_price_; }
    [[nodiscard]] Price max_price() const noexcept { return max_price_; }
    [[nodiscard]] std::size_t max_orders() const noexcept { return pool_.capacity(); }

private:
    // Sentinel level index meaning "this side of the book is empty".
    static constexpr std::int64_t kNoLevel = -1;

    static std::int64_t checked_level_count(const BookConfig& config) {
        if (config.max_price < config.min_price) {
            throw std::invalid_argument("BookConfig: max_price is below min_price");
        }
        // max_price - min_price in int64 can overflow (undefined behaviour)
        // for a very wide range. Unsigned subtraction is defined for any two
        // values (it wraps modulo 2^64), and with max >= min the unsigned
        // result is exactly the true distance.
        const std::uint64_t span = static_cast<std::uint64_t>(config.max_price) -
                                   static_cast<std::uint64_t>(config.min_price);
        if (span >= kMaxPriceLevels) {
            throw std::invalid_argument("BookConfig: price range exceeds kMaxPriceLevels");
        }
        return static_cast<std::int64_t>(span + 1);
    }

    static std::size_t checked_max_orders(const BookConfig& config) {
        if (config.max_orders == 0) {
            throw std::invalid_argument("BookConfig: max_orders must be positive");
        }
        return config.max_orders;
    }

    // ---- Index helpers. Level index = price - min_price, in [0, num_levels_).

    static constexpr std::size_t side_slot(Side side) noexcept {
        return static_cast<std::size_t>(side);
    }

    [[nodiscard]] std::int64_t to_index(Price price) const noexcept { return price - min_price_; }
    [[nodiscard]] Price to_price(std::int64_t index) const noexcept { return min_price_ + index; }

    [[nodiscard]] PriceLevel& level_at(Side side, std::int64_t index) noexcept {
        assert(index >= 0 && index < num_levels_);
        return ladders_[side_slot(side)][static_cast<std::size_t>(index)];
    }
    [[nodiscard]] const PriceLevel& level_at(Side side, std::int64_t index) const noexcept {
        assert(index >= 0 && index < num_levels_);
        return ladders_[side_slot(side)][static_cast<std::size_t>(index)];
    }

    [[nodiscard]] std::int64_t& best(Side side) noexcept { return best_[side_slot(side)]; }
    [[nodiscard]] std::int64_t best(Side side) const noexcept { return best_[side_slot(side)]; }

    [[nodiscard]] std::optional<Price> best_price(Side side) const noexcept {
        const std::int64_t index = best(side);
        if (index == kNoLevel) {
            return std::nullopt;
        }
        return to_price(index);
    }

    // True if a resting order at `maker_index` on the opposite side can trade
    // with an incoming order on `taker_side` whose limit is `limit_index`.
    static bool crosses(Side taker_side, std::int64_t maker_index,
                        std::int64_t limit_index) noexcept {
        if (taker_side == Side::Buy) {
            return maker_index <= limit_index;  // ask at or below the buy limit
        }
        return maker_index >= limit_index;  // bid at or above the sell limit
    }

    // True if a new non-empty level at `index` would be better than the
    // current best on `side` (higher for bids, lower for asks).
    [[nodiscard]] bool improves_best(Side side, std::int64_t index) const noexcept {
        const std::int64_t current = best(side);
        if (current == kNoLevel) {
            return true;
        }
        if (side == Side::Buy) {
            return index > current;
        }
        return index < current;
    }

    // True if an incoming order on `taker_side` limited at `limit_index`
    // would trade with the current opposite best.
    [[nodiscard]] bool crosses_best(Side taker_side, std::int64_t limit_index) const noexcept {
        const std::int64_t best_index = best(opposite(taker_side));
        return best_index != kNoLevel && crosses(taker_side, best_index, limit_index);
    }

    [[nodiscard]] Order* find_live(OrderId id) noexcept { return by_id_.find(id); }

    // ---- Matching ----

    // Matches an incoming order against the opposite side: best price first,
    // and FIFO (head of the level first) within a price. Every fill trades at
    // the resting order's price. Stops when the incoming order is filled or
    // the opposite best no longer crosses `limit_index`. Returns the
    // unfilled quantity.
    Qty match(OrderId taker_id, Side taker_side, OrderType taker_type, std::int64_t limit_index,
              Qty qty) noexcept {
        const Side maker_side = opposite(taker_side);
        while (qty > 0) {
            const std::int64_t best_index = best(maker_side);
            if (best_index == kNoLevel || !crosses(taker_side, best_index, limit_index)) {
                break;
            }

            PriceLevel& level = level_at(maker_side, best_index);
            const Price trade_price = to_price(best_index);
            while (qty > 0 && !level.empty()) {
                Order& maker = *level.head;
                const Qty fill = std::min(qty, maker.qty);
                level.reduce(maker, fill);
                qty -= fill;
                sink_.on_event(
                    Event::fill(taker_id, maker.id, taker_side, trade_price, fill, taker_type));
                if (maker.qty == 0) {
                    level.remove(maker);
                    release(maker);
                }
            }

            if (level.empty()) {
                level_emptied(maker_side, best_index);
            }
        }
        return qty;
    }

    // Places the unfilled remainder of an order at the back of its level.
    void rest(OrderId id, Side side, std::int64_t index, Qty qty) noexcept {
        // Storage comes from the pool, independent of the id. add_limit's
        // BookFull check guarantees a free slot here (see the argument
        // there).
        Order* slot = pool_.acquire();
        assert(slot != nullptr);
        Order& order = *slot;
        order.id = id;
        order.side = side;
        order.price = to_price(index);
        order.qty = qty;

        PriceLevel& level = level_at(side, index);
        if (level.empty()) {
            // Only a level that was empty can become the new best: if the
            // level already had orders, best was already at or past it.
            ++nonempty_levels_[side_slot(side)];
            if (improves_best(side, index)) {
                best(side) = index;
            }
        }
        level.push_back(order);
        // Cannot fail: add_limit checked the id is not live, and the map
        // has room for every order the pool can hold.
        [[maybe_unused]] const bool inserted = by_id_.insert(id, &order);
        assert(inserted);
        ++live_orders_;
    }

    // Takes a resting order out of the book (cancel, or reduce to zero),
    // moving the best price if its level empties.
    void remove_resting(Order& order) noexcept {
        const std::int64_t index = to_index(order.price);
        PriceLevel& level = level_at(order.side, index);
        level.remove(order);
        if (level.empty()) {
            level_emptied(order.side, index);
        }
        release(order);
    }

    // Forgets an order that has left the book (filled or cancelled) and
    // returns its slot to the pool. Its id can be reused from now on. The
    // order must already be unlinked from its level.
    void release(Order& order) noexcept {
        [[maybe_unused]] const bool erased = by_id_.erase(order.id);
        assert(erased);
        --live_orders_;
        pool_.release(order);
    }

    // Must be called right after the level at `index` on `side` becomes
    // empty. Only emptying the best level moves the best price.
    void level_emptied(Side side, std::int64_t index) noexcept {
        --nonempty_levels_[side_slot(side)];
        if (index == best(side)) {
            best(side) = find_next_best(side, index);
        }
    }

    // Finds the new best level on `side` after the best level, at `emptied`,
    // became empty.
    //
    // Every other bid is below the old best bid, so the new best bid is the
    // first non-empty level scanning downward from `emptied`; asks scan
    // upward. If the side has no non-empty levels left, the answer is
    // kNoLevel without scanning at all. Otherwise a non-empty level is
    // guaranteed to exist in the scan direction, so the loop needs no bounds
    // check.
    //
    // Cost: O(gap in ticks) to the next non-empty level. Near the top of a
    // liquid book that gap is usually 1-3 ticks; the worst case is a sparse
    // book whose next level is far away. The scan reads adjacent PriceLevels
    // (two per cache line), a sequential pattern the hardware prefetcher
    // handles well.
    //
    // Versus a tree (std::map<Price, Level>): a tree finds the next level in
    // O(1) after an erase (begin()), but every new level costs a heap
    // allocation and O(log n) rebalancing, and every lookup chases pointers
    // through nodes scattered in memory, likely a cache miss per hop. The
    // array gives O(1) access to any price and never allocates. It pays with
    // memory proportional to the price range rather than to the number of
    // live levels, a bounded price band, and this O(gap) scan. A later phase
    // can replace the scan with a hierarchical bitmap of non-empty levels,
    // making it a few tzcnt/lzcnt instructions.
    [[nodiscard]] std::int64_t find_next_best(Side side, std::int64_t emptied) const noexcept {
        if (nonempty_levels_[side_slot(side)] == 0) {
            return kNoLevel;
        }
        std::int64_t step = 1;  // asks: the next best is higher
        if (side == Side::Buy) {
            step = -1;  // bids: the next best is lower
        }
        std::int64_t index = emptied + step;
        while (level_at(side, index).empty()) {
            index += step;
        }
        return index;
    }

    Sink& sink_;
    Price min_price_;
    Price max_price_;
    std::int64_t num_levels_;

    // Indexed by side_slot(): [Buy] = bids, [Sell] = asks.
    std::array<std::vector<PriceLevel>, 2> ladders_{};
    std::array<std::int64_t, 2> best_{kNoLevel, kNoLevel};
    std::array<std::size_t, 2> nonempty_levels_{0, 0};

    // id -> live (resting) order, for cancel, reduce and duplicate checks.
    // Pre-sized for max_orders entries, so it never allocates or rehashes.
    OrderIdMap<> by_id_;
    // Storage for every resting order: max_orders slots, allocated up front.
    OrderPool pool_;
    std::size_t live_orders_ = 0;
};

}  // namespace tachyon
