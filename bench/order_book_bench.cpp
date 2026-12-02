#include "tachyon/order_book.hpp"

#include <benchmark/benchmark.h>

#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>

namespace {

using tachyon::BookConfig;
using tachyon::Event;
using tachyon::OrderId;
using tachyon::Price;
using tachyon::Qty;
using tachyon::Side;

// Counts events instead of storing them, so the benchmarks time the book
// rather than a buffer. The counts are reported per iteration to prove each
// benchmark does exactly the work it claims.
struct CountingSink {
    std::uint64_t events = 0;
    std::uint64_t fills = 0;
    void on_event(const Event& event) noexcept {
        ++events;
        if (event.type == tachyon::EventType::Fill) {
            ++fills;
        }
    }
};

double per_iteration(std::uint64_t count, const benchmark::State& state) {
    return static_cast<double>(count) / static_cast<double>(state.iterations());
}

using Book = tachyon::OrderBook<CountingSink>;

constexpr Price kMinPrice = 0;
constexpr Price kMaxPrice = 4095;
constexpr Price kMid = 2048;
constexpr int kDepthLevels = 50;
constexpr int kOrdersPerLevel = 5;
constexpr Qty kDepthQty = 100;
constexpr std::size_t kDepthOrders = 2 * kDepthLevels * kOrdersPerLevel;  // 500

// Capacity (max_orders) for a benchmark whose book never holds more than
// `peak` orders at once: a small multiple of the peak, as a production book
// would be sized from its expected maximum.
//
// Why not just a huge capacity: max_orders also sizes the id map, at
// 2 x max_orders slots x 16 bytes. These benchmarks used max_orders = 2^20,
// a 32 MB map for at most ~4.6K live orders. The hash spreads even
// consecutive ids over the whole table, so nearly every lookup touched a
// different cold line: Phase 2 measured BM_AddCrossing at 13.4 ns with the
// 32 MB map versus 7.0 ns with an 8192-order one. An oversized capacity
// benchmarks cache misses that a correctly sized book never has.
constexpr std::size_t capacity_for(std::size_t peak) { return 2 * peak; }

// Background depth: kDepthLevels levels per side with kOrdersPerLevel
// orders each. Bids sit at kMid-1 and below, asks at kMid+1 and above, so
// kMid itself is empty. Returns the first id not used.
OrderId populate(Book& book) {
    OrderId id = 0;
    for (int level = 0; level < kDepthLevels; ++level) {
        for (int i = 0; i < kOrdersPerLevel; ++i) {
            (void)book.add_limit(id, Side::Buy, kMid - 1 - level, kDepthQty);
            ++id;
            (void)book.add_limit(id, Side::Sell, kMid + 1 + level, kDepthQty);
            ++id;
        }
    }
    return id;
}

// Add a non-crossing limit order near the touch, then cancel it.
// This is the most common message pair on a real venue: most orders are
// cancelled, not filled. Each add joins the back of an existing level, and the
// cancel unlinks it from the tail, so no level empties and no scan runs.
void BM_AddCancel(benchmark::State& state) {
    CountingSink sink;
    // Peak: the depth plus the one order added and cancelled each iteration.
    Book book(BookConfig{kMinPrice, kMaxPrice, capacity_for(kDepthOrders + 1)}, sink);
    const OrderId first_id = populate(book);

    // Precomputed requests within the top 10 levels of each side, so the timed
    // loop does no random number generation.
    struct Request {
        OrderId id;
        Side side;
        Price price;
    };
    constexpr std::size_t kPattern = 1024;
    std::vector<Request> requests;
    requests.reserve(kPattern);
    std::mt19937 rng(42);
    std::uniform_int_distribution<int> offset(0, 9);
    for (std::size_t i = 0; i < kPattern; ++i) {
        Request request{first_id + i, Side::Buy, kMid - 1 - offset(rng)};
        if (i % 2 == 1) {
            request.side = Side::Sell;
            request.price = kMid + 1 + offset(rng);
        }
        requests.push_back(request);
    }
    sink.events = 0;  // count only the timed operations

    std::size_t next = 0;
    for (auto _ : state) {
        const Request& request = requests[next];
        benchmark::DoNotOptimize(book.add_limit(request.id, request.side, request.price, 10));
        benchmark::DoNotOptimize(book.cancel(request.id));
        ++next;
        if (next == kPattern) {
            next = 0;
        }
    }
    state.SetItemsProcessed(state.iterations() * 2);  // two operations per iteration
    // Expect exactly 2: Accepted + Cancelled, and no fills.
    state.counters["events_per_iter"] = per_iteration(sink.events, state);
    state.counters["fills_per_iter"] = per_iteration(sink.fills, state);
}
BENCHMARK(BM_AddCancel);

// Latency of an add that crosses: each iteration sends a buy that exactly
// fills the oldest maker at the best ask, producing Accepted plus one Fill.
// The taker never rests.
//
// Makers are added in batches of kBatch at kMid, inside the spread. Refilling
// happens with the timer paused, and the pause/resume cost is spread over
// kBatch timed operations. The last taker of each batch empties the level and
// pays for a one-tick scan to the next best ask, as it would on a live book.
void BM_AddCrossing(benchmark::State& state) {
    constexpr std::size_t kBatch = 4096;
    constexpr Qty kQty = 10;

    CountingSink sink;
    // Peak: the depth plus a full batch of makers. Takers never rest.
    Book book(BookConfig{kMinPrice, kMaxPrice, capacity_for(kDepthOrders + kBatch)}, sink);
    const OrderId maker_base = populate(book);
    const OrderId taker_base = maker_base + kBatch;

    std::size_t makers_left = 0;
    std::size_t taker = 0;
    for (auto _ : state) {
        if (makers_left == 0) {
            state.PauseTiming();
            for (std::size_t i = 0; i < kBatch; ++i) {
                (void)book.add_limit(maker_base + i, Side::Sell, kMid, kQty);
            }
            makers_left = kBatch;
            state.ResumeTiming();
        }

        benchmark::DoNotOptimize(book.add_limit(taker_base + taker, Side::Buy, kMid, kQty));

        --makers_left;
        ++taker;
        if (taker == kBatch) {
            taker = 0;
        }
    }
    state.SetItemsProcessed(state.iterations());
    // Expect exactly 1: each crossing add fills one maker completely.
    state.counters["fills_per_iter"] = per_iteration(sink.fills, state);
}
BENCHMARK(BM_AddCrossing);

}  // namespace

BENCHMARK_MAIN();
