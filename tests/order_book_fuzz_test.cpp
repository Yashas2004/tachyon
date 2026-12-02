#include "tachyon/order_book.hpp"

#include "op_generator.hpp"
#include "reference_book.hpp"
#include "test_support.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

namespace tachyon::test {
namespace {

// The book configuration, the operation mix and the flood schedule live in
// op_generator.hpp.
constexpr int kSteps = 100'000;
constexpr std::uint64_t kDefaultSeed = 0x7AC4'0001;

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
    std::size_t steps_at_capacity = 0;
    std::size_t crossing_accepted_while_full = 0;  // limit accepted with the pool full
    std::size_t rested_while_full = 0;             // ...and part of it rested

    for (int step = 0; step < kSteps; ++step) {
        const Op op = generator.next(step, live);
        const bool was_full = book.live_orders() == kMaxOrders;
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
        ASSERT_LE(book.live_orders(), kMaxOrders) << describe(step, op);
        if (was_full) {
            ++steps_at_capacity;
            if (op.kind == OpKind::Limit && got == Status::Ok) {
                ++crossing_accepted_while_full;
                if (book.find(op.id) != nullptr) {
                    ++rested_while_full;
                }
            }
        }
    }

    // Guard against a generator that silently stops exercising the book:
    // plenty of fills, real depth, a full book that still accepts crossing
    // orders, and every reject code at least once.
    EXPECT_GT(fills, static_cast<std::size_t>(kSteps / 10));
    EXPECT_EQ(max_live, kMaxOrders);
    EXPECT_GT(steps_at_capacity, std::size_t{100});
    EXPECT_GT(crossing_accepted_while_full, std::size_t{0});
    EXPECT_GT(rested_while_full, std::size_t{0});
    RecordProperty("fills", std::to_string(fills));
    RecordProperty("rejects", std::to_string(rejects));
    RecordProperty("max_live_orders", std::to_string(max_live));
    RecordProperty("steps_at_capacity", std::to_string(steps_at_capacity));
    RecordProperty("crossing_accepted_while_full", std::to_string(crossing_accepted_while_full));
    RecordProperty("rested_while_full", std::to_string(rested_while_full));
    for (std::size_t s = 1; s < rejects_by_status.size(); ++s) {
        const std::string name = to_string(static_cast<Status>(s));
        EXPECT_GT(rejects_by_status[s], std::size_t{0}) << "no " << name << " rejects";
        RecordProperty("rejects_" + name, std::to_string(rejects_by_status[s]));
    }
}

}  // namespace
}  // namespace tachyon::test
