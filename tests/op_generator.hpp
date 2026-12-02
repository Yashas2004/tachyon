#pragma once

// Random order book operations for tests, shared by the fuzz test (which
// checks the book against a reference after every step) and the pipeline
// test (which checks that the threaded pipeline produces exactly the events
// of a single-threaded book). Deliberately adversarial, not realistic: it
// aims at every reject, id collisions and a full pool. For realistic order
// flow, use tools/flowgen.

#include "tachyon/types.hpp"

#include "test_support.hpp"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <random>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

namespace tachyon::test {

// A narrow band (64 ticks) keeps the book dense enough for lots of matching
// while still leaving gaps for the next-best-level scan to cross. Normally
// the book hovers around kTargetLive resting orders (see OpGenerator::next()).
// Every kFloodPeriod steps a flood of kFloodLength steps stops cancelling and
// piles on resting orders until the book reaches kMaxOrders, so pool
// exhaustion (BookFull, and crossing orders accepted while full) is
// exercised regularly. The small kMaxOrders also keeps the id map's table
// small, so probe chains wrap around its end often.
inline constexpr Price kMinPrice = 1000;
inline constexpr Price kMaxPrice = 1063;
inline constexpr Price kMidPrice = 1031;
inline constexpr std::size_t kMaxOrders = 512;
inline constexpr std::size_t kTargetLive = 300;
inline constexpr int kFloodPeriod = 10'000;
inline constexpr int kFloodLength = 2'000;

// ---- Operations ----

enum class OpKind { Limit, Market, Cancel, Reduce };

struct Op {
    OpKind kind = OpKind::Limit;
    OrderId id = 0;
    Side side = Side::Buy;
    Price price = 0;
    Qty qty = 0;  // order qty, or the amount to reduce by
};

inline std::string describe(int step, const Op& op) {
    std::ostringstream out;
    out << "step " << step << ": ";
    switch (op.kind) {
        case OpKind::Limit:
            out << "add_limit(id=" << op.id << ", " << to_string(op.side)
                << ", price=" << op.price << ", qty=" << op.qty << ")";
            break;
        case OpKind::Market:
            out << "add_market(id=" << op.id << ", " << to_string(op.side) << ", qty=" << op.qty
                << ")";
            break;
        case OpKind::Cancel:
            out << "cancel(id=" << op.id << ")";
            break;
        case OpKind::Reduce:
            out << "reduce(id=" << op.id << ", by=" << op.qty << ")";
            break;
    }
    return out.str();
}

template <typename Book>
Status apply(Book& book, const Op& op) {
    switch (op.kind) {
        case OpKind::Limit: return book.add_limit(op.id, op.side, op.price, op.qty);
        case OpKind::Market: return book.add_market(op.id, op.side, op.qty);
        case OpKind::Cancel: return book.cancel(op.id);
        case OpKind::Reduce: return book.reduce(op.id, op.qty);
    }
    return Status::Ok;
}

// The ids of the orders currently resting in the book, so the generator can
// aim cancels, reduces and duplicate ids at real orders, plus a ring of
// recently dead ids to reuse. The test re-syncs every id an operation could
// have changed, after every step. O(1) add, remove and random pick.
class LiveIds {
public:
    // Records whether `id` is live now.
    void sync(OrderId id, bool live) {
        const auto found = index_.find(id);
        const bool tracked = found != index_.end();
        if (live && !tracked) {
            index_.emplace(id, ids_.size());
            ids_.push_back(id);
        } else if (!live && tracked) {
            // Swap-remove: move the last id into the freed position.
            const std::size_t position = found->second;
            const OrderId last = ids_.back();
            ids_[position] = last;
            index_[last] = position;
            ids_.pop_back();
            index_.erase(id);
            remember_dead(id);
        }
    }

    [[nodiscard]] std::size_t size() const { return ids_.size(); }
    [[nodiscard]] OrderId at(std::size_t index) const { return ids_[index]; }
    [[nodiscard]] const std::vector<OrderId>& dead() const { return dead_; }

private:
    static constexpr std::size_t kDeadRing = 256;

    void remember_dead(OrderId id) {
        if (dead_.size() < kDeadRing) {
            dead_.push_back(id);
        } else {
            dead_[next_dead_] = id;
            next_dead_ = (next_dead_ + 1) % kDeadRing;
        }
    }

    std::vector<OrderId> ids_;
    std::unordered_map<OrderId, std::size_t> index_;  // id -> position in ids_
    std::vector<OrderId> dead_;  // recently dead ids, oldest overwritten first
    std::size_t next_dead_ = 0;
};

// Random operations that hit every path: matching and resting near the
// touch, whole-range prices (gaps and range edges), sparse and colliding
// ids, a full book, and every reject.
class OpGenerator {
public:
    explicit OpGenerator(std::uint64_t seed) : rng_(seed) {}

    Op next(int step, const LiveIds& live) {
        if (step % kFloodPeriod >= kFloodPeriod - kFloodLength) {
            return next_flood(live);
        }

        // Cancels get more likely as the book grows: 5% when empty, 20% at
        // kTargetLive orders, capped at 50%. That pulls the book back toward
        // kTargetLive instead of letting it drift to empty or grow without
        // bound, so matching keeps seeing realistic depth.
        const int cancel_percent =
            5 + static_cast<int>(std::min<std::size_t>(live.size() * 15 / kTargetLive, 45));

        Op op;
        if (uniform(0, 99) < cancel_percent) {
            op.kind = OpKind::Cancel;
            op.id = existing_order_id(live);
            return op;
        }

        // The rest: 70% limit, 12% market, 18% reduce.
        const int roll = uniform(0, 99);
        if (roll < 70) {
            op.kind = OpKind::Limit;
            op.side = random_side();
            op.id = new_order_id(live);
            op.price = limit_price(op.side);
            op.qty = order_qty();
        } else if (roll < 82) {
            op.kind = OpKind::Market;
            op.side = random_side();
            op.id = new_order_id(live);
            op.qty = order_qty();
        } else {
            op.kind = OpKind::Reduce;
            op.id = existing_order_id(live);
            op.qty = order_qty();
        }
        return op;
    }

private:
    // Flood: no cancels or reduces, so the book fills up. Mostly passive
    // limits that rest (BookFull once the pool is exhausted), plus
    // aggressive limits that cross the touch (accepted even when full, and
    // their remainder may rest in a slot a maker just freed) and a few
    // market orders.
    Op next_flood(const LiveIds& live) {
        Op op;
        op.side = random_side();
        op.id = new_order_id(live);
        op.qty = order_qty();
        const int roll = uniform(0, 99);
        if (roll < 5) {
            op.kind = OpKind::Market;
            return op;
        }
        op.kind = OpKind::Limit;
        const bool aggressive = roll < 35;
        if (op.side == Side::Buy) {
            op.price = aggressive ? kMidPrice + uniform(0, 12) : kMidPrice - uniform(2, 31);
        } else {
            op.price = aggressive ? kMidPrice - uniform(0, 12) : kMidPrice + uniform(2, 32);
        }
        return op;
    }

    int uniform(int lo, int hi) { return std::uniform_int_distribution<int>(lo, hi)(rng_); }
    bool percent(int p) { return uniform(0, 99) < p; }
    std::size_t index_below(std::size_t n) {
        return std::uniform_int_distribution<std::size_t>(0, n - 1)(rng_);
    }

    Side random_side() {
        if (uniform(0, 1) == 0) {
            return Side::Buy;
        }
        return Side::Sell;
    }

    OrderId random_live_id(const LiveIds& live) { return live.at(index_below(live.size())); }

    // Ids with a shared structure, likely to collide with each other in the
    // book's id map: equal low 32 bits, or packed against UINT64_MAX.
    OrderId structured_id() {
        const auto k = static_cast<OrderId>(uniform(0, 63));
        if (uniform(0, 1) == 0) {
            return (k << 32) | 0x5EED;
        }
        return std::numeric_limits<OrderId>::max() - k;
    }

    // Any 64-bit value, sparse as real client ids are. Sometimes a
    // structured id, a recently dead id (id reuse), or a live id
    // (DuplicateOrderId).
    OrderId new_order_id(const LiveIds& live) {
        const int roll = uniform(0, 99);
        if (roll < 5 && live.size() > 0) {
            return random_live_id(live);
        }
        if (roll < 15 && !live.dead().empty()) {
            return live.dead()[index_below(live.dead().size())];
        }
        if (roll < 25) {
            return structured_id();
        }
        return rng_();
    }

    // Mostly a live order. Otherwise a recently dead id or a random one,
    // which are (almost always) not live: exercises UnknownOrderId.
    OrderId existing_order_id(const LiveIds& live) {
        const int roll = uniform(0, 99);
        if (live.size() > 0 && roll < 85) {
            return random_live_id(live);
        }
        if (roll < 93 && !live.dead().empty()) {
            return live.dead()[index_below(live.dead().size())];
        }
        if (roll < 96) {
            return structured_id();
        }
        return rng_();
    }

    Price limit_price(Side side) {
        const int roll = uniform(0, 99);
        if (roll < 4) {  // out of range, below or above
            if (uniform(0, 1) == 0) {
                return kMinPrice - uniform(1, 3);
            }
            return kMaxPrice + uniform(1, 3);
        }
        if (roll < 30) {  // anywhere in range, including the edges
            return uniform(static_cast<int>(kMinPrice), static_cast<int>(kMaxPrice));
        }
        // Near the touch: buys mostly below mid, sells mostly above, with
        // enough overlap to cross often.
        if (side == Side::Buy) {
            return kMidPrice + uniform(-12, 3);
        }
        return kMidPrice + uniform(-3, 12);
    }

    Qty order_qty() {
        if (percent(3)) {
            return 0;
        }
        return static_cast<Qty>(uniform(1, 100));
    }

    std::mt19937_64 rng_;
};

}  // namespace tachyon::test
