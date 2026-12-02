// Order layout experiment: 40-byte Order (natural alignment) versus
// alignas(64) (one cache line per order).
//
// This file is compiled twice, once per layout (see bench/CMakeLists.txt):
// tachyon_layout_bench_40 and tachyon_layout_bench_64. Results and the
// conclusion are in docs/order-layout.md.
//
// Each benchmark takes the number of resting orders as its argument, from a
// book that fits in L2 to one far past L3:
//   resting   Orders at 40 B / 64 B   id map
//     10K        0.4 MB /  0.6 MB     0.5 MB   fits L2 (1.25 MB per P-core)
//    100K          4 MB /  6.4 MB       4 MB   fits L3 (20 MB)
//    300K         12 MB /   19 MB       8 MB   40 B fits L3 together with the map; 64 B doesn't
//      1M         40 MB /   64 MB      32 MB   past L3 either way
// There are about 64 orders per price level at every size. Orders at one
// price arrive at random times, so neighbours in a queue sit far apart in
// the pool, as on a long-lived live book.

#include "tachyon/order_book.hpp"

#include <benchmark/benchmark.h>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <random>
#include <vector>

namespace {

using tachyon::BookConfig;
using tachyon::Event;
using tachyon::OrderId;
using tachyon::Price;
using tachyon::Qty;
using tachyon::Side;

struct CountingSink {
    std::uint64_t fills = 0;
    std::uint64_t rejects = 0;
    void on_event(const Event& event) noexcept {
        if (event.type == tachyon::EventType::Fill) {
            ++fills;
        } else if (event.type == tachyon::EventType::Rejected) {
            ++rejects;
        }
    }
};

using Book = tachyon::OrderBook<CountingSink>;

constexpr Qty kQty = 10;
// Precomputed request pattern, replayed cyclically by the timed loops so
// they do no random number generation.
constexpr std::size_t kPattern = std::size_t{1} << 16;

// Shape of the book for a given number of resting orders. Bids rest in
// [0, split), asks in [split, levels), so populating never crosses.
struct Shape {
    explicit Shape(std::size_t resting_orders)
        : resting(resting_orders),
          capacity(resting_orders + resting_orders / 16 + 64),
          levels(static_cast<Price>(resting_orders / 64 < 256 ? 256 : resting_orders / 64)),
          split(levels / 2) {}

    std::size_t resting;
    std::size_t capacity;  // headroom over `resting`: no BookFull in steady state
    Price levels;
    Price split;

    [[nodiscard]] BookConfig config() const { return BookConfig{0, levels - 1, capacity}; }

    Price random_price(std::mt19937_64& rng, Side side) const {
        if (side == Side::Buy) {
            return std::uniform_int_distribution<Price>(0, split - 1)(rng);
        }
        return std::uniform_int_distribution<Price>(split, levels - 1)(rng);
    }
};

Side random_side(std::mt19937_64& rng) {
    return (rng() & 1U) == 0 ? Side::Buy : Side::Sell;
}

// Fills the book with shape.resting non-crossing orders at random prices
// with random sparse ids. Returns the live ids, in no particular order.
std::vector<OrderId> populate(Book& book, const Shape& shape, std::mt19937_64& rng) {
    std::vector<OrderId> ids;
    ids.reserve(shape.resting);
    while (ids.size() < shape.resting) {
        const OrderId id = rng();
        const Side side = random_side(rng);
        if (book.add_limit(id, side, shape.random_price(rng, side), kQty) ==
            tachyon::Status::Ok) {
            ids.push_back(id);
        }
    }
    return ids;
}

void report_layout(benchmark::State& state) {
    state.counters["order_bytes"] = static_cast<double>(sizeof(tachyon::Order));
}

// Cancel a random resting order, then add a new one at a random price on a
// random side, keeping the book at its resting size. The cancel finds the
// order through the id map (cold slot), reads the order (cold, and for 40 B
// sometimes two lines), and unlinks it from its neighbours (two more cold
// orders). The add reuses the slot just freed (LIFO pool, still in cache)
// but links it behind a cold tail order and inserts into a cold map slot.
// The pair is timed together because pausing the timer around the cancel
// alone costs far more than the cancel.
void BM_RandomCancel(benchmark::State& state) {
    const Shape shape(static_cast<std::size_t>(state.range(0)));
    CountingSink sink;
    auto book = std::make_unique<Book>(shape.config(), sink);
    std::mt19937_64 rng(42);
    std::vector<OrderId> ids = populate(*book, shape, rng);

    struct Request {
        std::size_t victim;  // index into ids
        OrderId new_id;
        Price price;
        Side side;
    };
    std::vector<Request> requests(kPattern);
    for (Request& request : requests) {
        request.victim = std::uniform_int_distribution<std::size_t>(0, shape.resting - 1)(rng);
        request.new_id = rng();
        request.side = random_side(rng);
        request.price = shape.random_price(rng, request.side);
    }

    std::size_t next = 0;
    std::uint64_t round = 0;
    for (auto _ : state) {
        const Request& request = requests[next];
        OrderId& slot = ids[request.victim];
        benchmark::DoNotOptimize(book->cancel(slot));
        // Vary the id per pass over the pattern so a replayed request never
        // collides with an id it added itself.
        const OrderId id = request.new_id + round;
        benchmark::DoNotOptimize(book->add_limit(id, request.side, request.price, kQty));
        slot = id;
        ++next;
        if (next == kPattern) {
            next = 0;
            ++round;
        }
    }
    state.SetItemsProcessed(state.iterations() * 2);
    state.counters["rejects"] = static_cast<double>(sink.rejects);
    report_layout(state);
}
BENCHMARK(BM_RandomCancel)->Arg(10'000)->Arg(100'000)->Arg(300'000)->Arg(1'000'000);

// Market orders sweep the best levels: each takes kSweep resting orders,
// walking the FIFO queue head to tail. Queue order is arrival order, which
// is unrelated to pool address order, so each maker is a cold line. Each
// iteration then re-adds kSweep orders at random prices on the swept side
// to keep the book's size constant; the time is per maker consumed,
// re-add included.
void BM_DeepSweep(benchmark::State& state) {
    constexpr int kSweep = 8;
    const Shape shape(static_cast<std::size_t>(state.range(0)));
    CountingSink sink;
    auto book = std::make_unique<Book>(shape.config(), sink);
    std::mt19937_64 rng(43);
    (void)populate(*book, shape, rng);

    struct Refill {
        OrderId id;
        Price price;
    };
    std::vector<Refill> refills(kPattern);
    for (std::size_t i = 0; i < kPattern; ++i) {
        refills[i].id = rng();
        // The sweeping side alternates each iteration; refill i belongs to
        // iteration i / kSweep, so its side is known up front.
        const Side swept = (i / kSweep) % 2 == 0 ? Side::Sell : Side::Buy;
        refills[i].price = shape.random_price(rng, swept);
    }

    std::size_t next = 0;
    std::uint64_t round = 0;
    OrderId taker = 0;
    for (auto _ : state) {
        // A market buy consumes asks; the next iteration's sell consumes bids.
        const Side swept = (next / kSweep) % 2 == 0 ? Side::Sell : Side::Buy;
        const Side taker_side = tachyon::opposite(swept);
        benchmark::DoNotOptimize(book->add_market(taker, taker_side, kQty * kSweep));
        ++taker;
        for (int i = 0; i < kSweep; ++i) {
            const Refill& refill = refills[next];
            benchmark::DoNotOptimize(
                book->add_limit(refill.id + round, swept, refill.price, kQty));
            ++next;
        }
        if (next == kPattern) {
            next = 0;
            ++round;
        }
    }
    state.SetItemsProcessed(state.iterations() * kSweep);
    state.counters["fills_per_iter"] =
        static_cast<double>(sink.fills) / static_cast<double>(state.iterations());
    state.counters["rejects"] = static_cast<double>(sink.rejects);
    report_layout(state);
}
BENCHMARK(BM_DeepSweep)->Arg(10'000)->Arg(100'000)->Arg(300'000)->Arg(1'000'000);

}  // namespace

BENCHMARK_MAIN();
