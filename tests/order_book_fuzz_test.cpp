#include "tachyon/order_book.hpp"

#include "reference_book.hpp"
#include "test_support.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <random>
#include <sstream>
#include <string>
#include <vector>

namespace tachyon::test {
namespace {

// A narrow band (64 ticks) keeps the book dense enough for lots of matching
// while still leaving gaps for the next-best-level scan to cross. The book
// hovers around kTargetLive resting orders (see OpGenerator::next()), far
// below kMaxOrders, so sequential ids wrapping around rarely hit a live order.
constexpr Price kMinPrice = 1000;
constexpr Price kMaxPrice = 1063;
constexpr Price kMidPrice = 1031;
constexpr std::size_t kMaxOrders = 4096;
constexpr std::size_t kTargetLive = 300;
constexpr int kSteps = 100'000;
constexpr std::uint64_t kDefaultSeed = 0x7AC4'0001;

// ---- Operations ----

enum class OpKind { Limit, Market, Cancel, Reduce };

struct Op {
    OpKind kind = OpKind::Limit;
    OrderId id = 0;
    Side side = Side::Buy;
    Price price = 0;
    Qty qty = 0;  // order qty, or the amount to reduce by
};

std::string describe(int step, const Op& op) {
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
// aim cancels, reduces and duplicate ids at real orders. The test re-syncs
// every id an operation could have changed, after every step. O(1) add,
// remove and random pick.
class LiveIds {
public:
    LiveIds() : slot_(kMaxOrders, kAbsent) {}

    // Records whether `id` is live now.
    void sync(OrderId id, bool live) {
        if (id >= kMaxOrders) {
            return;
        }
        const bool tracked = slot_[id] != kAbsent;
        if (live && !tracked) {
            slot_[id] = ids_.size();
            ids_.push_back(id);
        } else if (!live && tracked) {
            // Swap-remove: move the last id into the freed slot.
            const std::size_t index = slot_[id];
            const OrderId last = ids_.back();
            ids_[index] = last;
            slot_[last] = index;
            ids_.pop_back();
            slot_[id] = kAbsent;
        }
    }

    [[nodiscard]] std::size_t size() const { return ids_.size(); }
    [[nodiscard]] OrderId at(std::size_t index) const { return ids_[index]; }

private:
    static constexpr std::size_t kAbsent = static_cast<std::size_t>(-1);
    std::vector<OrderId> ids_;
    std::vector<std::size_t> slot_;  // id -> index in ids_, or kAbsent
};

// Random operations that hit every path: matching and resting near the
// touch, whole-range prices (gaps and range edges), and every reject.
class OpGenerator {
public:
    explicit OpGenerator(std::uint64_t seed) : rng_(seed) {}

    Op next(const LiveIds& live) {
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
    int uniform(int lo, int hi) { return std::uniform_int_distribution<int>(lo, hi)(rng_); }
    bool percent(int p) { return uniform(0, 99) < p; }

    Side random_side() {
        if (uniform(0, 1) == 0) {
            return Side::Buy;
        }
        return Side::Sell;
    }

    OrderId random_live_id(const LiveIds& live) {
        return live.at(static_cast<std::size_t>(uniform(0, static_cast<int>(live.size()) - 1)));
    }

    // Mostly the next id in sequence, wrapping around the id range: an id
    // last used thousands of operations ago is almost always free again,
    // which exercises id reuse. Sometimes a live id (DuplicateOrderId) or one
    // just past the end of the range (OrderIdOutOfRange).
    OrderId new_order_id(const LiveIds& live) {
        const int roll = uniform(0, 99);
        if (roll < 2) {
            return kMaxOrders + static_cast<OrderId>(uniform(0, 3));
        }
        if (roll < 5 && live.size() > 0) {
            return random_live_id(live);
        }
        const OrderId id = next_sequential_id_;
        next_sequential_id_ = (next_sequential_id_ + 1) % kMaxOrders;
        return id;
    }

    // Mostly a live order. Otherwise any id, including a few past the end of
    // the range, which is usually not live: exercises UnknownOrderId.
    OrderId existing_order_id(const LiveIds& live) {
        if (live.size() == 0 || percent(10)) {
            return static_cast<OrderId>(uniform(0, static_cast<int>(kMaxOrders) + 3));
        }
        return random_live_id(live);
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
    OrderId next_sequential_id_ = 0;
};

// ---- Full-depth comparison ----

template <typename... Parts>
std::string text(const Parts&... parts) {
    std::ostringstream out;
    (out << ... << parts);
    return out.str();
}

// Walks one side of both books together, best price first, and returns ""
// if they agree on every non-empty level: its price, total_qty, order_count
// and the exact queue of (id, qty) from head to tail. Along the way it also
// checks OrderBook's own invariants, which the reference has no equivalent
// for: prev links mirror next links, tail is the last order, and the id
// lookup points at each resting order.
//
// It allocates nothing unless it finds a difference. Building per-step
// snapshot vectors instead made the test several times slower under ASan.
template <typename RefLevels>
std::string compare_side(const TestBook& book, const RefLevels& ref_levels, Side side) {
    auto ref_level = ref_levels.begin();

    Price price = book.max_price();  // bids: best is highest
    Price step = -1;
    if (side == Side::Sell) {
        price = book.min_price();  // asks: best is lowest
        step = 1;
    }
    for (; price >= book.min_price() && price <= book.max_price(); price += step) {
        const PriceLevel& level = book.level(side, price);
        if (level.empty()) {
            continue;
        }
        if (ref_level == ref_levels.end()) {
            return text("book has a level at ", price, " that the reference does not");
        }
        if (ref_level->first != price) {
            return text("next level: book ", price, ", reference ", ref_level->first);
        }

        TotalQty ref_total = 0;
        std::uint32_t ref_count = 0;
        const Order* order = level.head;
        const Order* previous = nullptr;
        for (const ReferenceBook::RestingOrder& ref_order : ref_level->second) {
            if (order == nullptr) {
                return text("queue at ", price, " is shorter in the book");
            }
            if (order->id != ref_order.id || order->qty != ref_order.qty) {
                return text("queue at ", price, ": book has ", order->id, ":", order->qty,
                            " where the reference has ", ref_order.id, ":", ref_order.qty);
            }
            if (order->prev != previous) {
                return text("order ", order->id, " has a broken prev link");
            }
            if (book.find(order->id) != order || order->side != side || order->price != price) {
                return text("id lookup is inconsistent for order ", order->id);
            }
            ref_total += ref_order.qty;
            ++ref_count;
            previous = order;
            order = order->next;
        }
        if (order != nullptr) {
            return text("queue at ", price, " is longer in the book");
        }
        if (level.tail != previous) {
            return text("tail at ", price, " is not the last order");
        }
        if (level.total_qty != ref_total || level.order_count != ref_count) {
            return text("level ", price, ": book total/count ", level.total_qty, "/",
                        level.order_count, ", reference ", ref_total, "/", ref_count);
        }
        ++ref_level;
    }
    if (ref_level != ref_levels.end()) {
        return text("reference has a level at ", ref_level->first, " that the book does not");
    }
    return {};
}

std::uint64_t seed_from_env() {
    const char* text = std::getenv("TACHYON_FUZZ_SEED");
    if (text == nullptr || *text == '\0') {
        return kDefaultSeed;
    }
    return std::strtoull(text, nullptr, 0);
}

// ---- The test ----

TEST(OrderBookFuzzTest, MatchesReferenceBookAfterEveryOperation) {
    const std::uint64_t seed = seed_from_env();
    SCOPED_TRACE("seed " + std::to_string(seed) + " (set TACHYON_FUZZ_SEED to reproduce)");

    RecordingSink sink;
    TestBook book(BookConfig{kMinPrice, kMaxPrice, kMaxOrders}, sink);
    ReferenceBook reference(kMinPrice, kMaxPrice, kMaxOrders);
    OpGenerator generator(seed);
    LiveIds live;

    std::size_t fills = 0;
    std::size_t rejects = 0;
    std::size_t max_live = 0;
    std::array<std::size_t, 6> rejects_by_status{};  // indexed by Status

    for (int step = 0; step < kSteps; ++step) {
        const Op op = generator.next(live);
        sink.events.clear();
        reference.events.clear();

        const Status got = apply(book, op);
        const Status want = apply(reference, op);

        // The streamed descriptions are only built when an assertion fails.
        ASSERT_EQ(got, want) << describe(step, op);
        ASSERT_EQ(sink.events, reference.events) << describe(step, op);
        ASSERT_EQ(book.best_bid(), reference.best_bid()) << describe(step, op);
        ASSERT_EQ(book.best_ask(), reference.best_ask()) << describe(step, op);
        ASSERT_EQ(compare_side(book, reference.bids, Side::Buy), "") << describe(step, op);
        ASSERT_EQ(compare_side(book, reference.asks, Side::Sell), "") << describe(step, op);
        ASSERT_EQ(book.live_orders(), reference.live_orders()) << describe(step, op);

        // Only the operation's own id and the makers it traded with can have
        // changed liveness in this step.
        live.sync(op.id, book.find(op.id) != nullptr);
        for (const Event& event : sink.events) {
            if (event.type == EventType::Fill) {
                ++fills;
                live.sync(event.maker_id, book.find(event.maker_id) != nullptr);
            } else if (event.type == EventType::Rejected) {
                ++rejects;
                ++rejects_by_status[static_cast<std::size_t>(event.status)];
            }
        }
        if (book.live_orders() > max_live) {
            max_live = book.live_orders();
        }
    }

    // Guard against a generator that silently stops exercising the book:
    // plenty of fills, real depth, and every reject code at least once.
    EXPECT_GT(fills, static_cast<std::size_t>(kSteps / 10));
    EXPECT_GT(max_live, std::size_t{100});
    RecordProperty("fills", std::to_string(fills));
    RecordProperty("rejects", std::to_string(rejects));
    RecordProperty("max_live_orders", std::to_string(max_live));
    for (std::size_t s = 1; s < rejects_by_status.size(); ++s) {
        const std::string name = to_string(static_cast<Status>(s));
        EXPECT_GT(rejects_by_status[s], std::size_t{0}) << "no " << name << " rejects";
        RecordProperty("rejects_" + name, std::to_string(rejects_by_status[s]));
    }
}

}  // namespace
}  // namespace tachyon::test
