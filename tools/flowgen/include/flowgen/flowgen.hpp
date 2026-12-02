#pragma once

// flowgen: a deterministic generator of realistic order flow.
//
// It produces a stream of Commands that looks like a liquid market rather
// than a fuzzer: a mid price that drifts, mostly passive limit orders resting
// near it, cancels of orders that are actually live, some aggressive limits
// that cross, and a few market orders and reduces. The mix is configurable.
// The pipeline benchmark replays it, and the network load client (Phase 5)
// will reuse it.
//
// Not for correctness tests: it avoids rejects by construction. The tests
// use tests/op_generator.hpp, which aims at every reject on purpose.
//
// Deterministic: the same FlowConfig (seed included) gives the same stream
// on every platform and standard library. That is why it uses its own PRNG
// and integer range reduction instead of std::uniform_int_distribution,
// whose algorithm is implementation-defined: libstdc++ (GCC) and libc++
// (Clang) give different numbers from the same engine and seed.

#include "tachyon/events.hpp"
#include "tachyon/order_book.hpp"
#include "tachyon/pipeline_messages.hpp"
#include "tachyon/types.hpp"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

namespace tachyon::flowgen {

// xoshiro256** (Blackman and Vigna), seeded through splitmix64 so that any
// 64-bit seed, 0 included, gives a well-mixed starting state. Fast (a few
// cycles), 2^256 - 1 period, and fully specified, so its output is the same
// everywhere.
class Rng {
public:
    explicit Rng(std::uint64_t seed) noexcept;

    std::uint64_t next() noexcept;

    // Uniform in [0, n), n > 0. Lemire's multiply-shift: one 64x64->128
    // multiply, no division and no retry loop. Its bias is at most n / 2^64,
    // far below anything a load generator can notice, and in exchange the
    // number of PRNG draws per call is fixed, which keeps streams easy to
    // reason about.
    std::uint64_t below(std::uint64_t n) noexcept;

    // Uniform in [lo, hi], lo <= hi.
    std::int64_t range(std::int64_t lo, std::int64_t hi) noexcept;

private:
    std::uint64_t s_[4];
};

// Relative weights of each kind of command. Only the ratios matter.
//
// The weights set the mix of what is sent, but the book's size is decided
// by conservation: in a steady state, orders that rest = orders cancelled
// + orders fully filled. If the weights add faster than they remove, the
// book grows until it reaches FlowConfig::max_live, and from then on adds
// are sent as cancels, so the realised mix drifts toward balance (the CLI
// prints configured vs actual). The defaults are close to balanced: most
// orders are cancelled rather than filled, as on real venues.
struct MixWeights {
    std::uint32_t passive = 48;     // limit order resting behind the mid
    std::uint32_t cancel = 40;      // cancel of a live order
    std::uint32_t aggressive = 6;   // limit order priced through the mid
    std::uint32_t market = 2;       // market order
    std::uint32_t reduce = 4;       // partial reduce of a live order
};

struct FlowConfig {
    std::uint64_t seed = 1;
    Price min_price = 0;
    Price max_price = 4095;
    Price start_mid = 2048;
    // Passive limits rest 1..passive_depth ticks from the mid, on their own
    // side. Aggressive limits are priced 1..aggressive_depth ticks through it.
    std::int64_t passive_depth = 10;
    std::int64_t aggressive_depth = 3;
    // The mid moves by -1, 0 or +1 tick (equally likely) once every
    // drift_every commands: a random walk, kept inside the band.
    std::uint64_t drift_every = 64;
    Qty min_qty = 1;
    Qty max_qty = 100;
    // Most orders resting at once. When the book reaches it, adds turn into
    // cancels, so the stream never produces BookFull. Also the capacity of
    // the generator's shadow book: size a replaying book at least this big.
    std::size_t max_live = 4096;
    MixWeights mix;
};

// What a generated command was meant to be, for statistics. The Command
// itself cannot tell a passive limit from an aggressive one.
enum class Intent : std::uint8_t { Passive, Cancel, Aggressive, Market, Reduce };

class FlowGenerator {
public:
    // Allocates everything up front (the shadow book and the live-id list),
    // so next() never allocates. Throws std::invalid_argument for an
    // inconsistent config.
    explicit FlowGenerator(const FlowConfig& config);
    ~FlowGenerator();

    FlowGenerator(const FlowGenerator&) = delete;
    FlowGenerator& operator=(const FlowGenerator&) = delete;
    FlowGenerator(FlowGenerator&&) = delete;
    FlowGenerator& operator=(FlowGenerator&&) = delete;

    // The next command. The generator applies it to its own shadow book, so
    // later cancels and reduces only name orders that are still resting.
    Command next() noexcept;

    [[nodiscard]] Intent last_intent() const noexcept { return last_intent_; }
    [[nodiscard]] Price mid() const noexcept { return mid_; }
    [[nodiscard]] std::size_t live_orders() const noexcept;
    [[nodiscard]] const FlowConfig& config() const noexcept { return config_; }

private:
    struct NullSink {
        void on_event(const Event&) noexcept {}
    };
    using ShadowBook = OrderBook<NullSink>;

    void drift() noexcept;
    Side random_side() noexcept;
    Qty random_qty() noexcept;
    Intent pick_intent() noexcept;
    // A random order that is resting in the shadow book, or 0 if none.
    OrderId pick_live() noexcept;
    void compact() noexcept;

    FlowConfig config_;
    Rng rng_;
    NullSink sink_;
    std::unique_ptr<ShadowBook> book_;
    // Ids that were resting when added. Filled orders are dropped lazily:
    // pick_live() discards dead ids it draws, and compact() sweeps them when
    // the list reaches its reserved capacity. That avoids an id -> position
    // map, and the fills that kill orders need no bookkeeping at all.
    std::vector<OrderId> candidates_;
    Price mid_;
    Price mid_lo_;
    Price mid_hi_;
    OrderId next_id_ = 1;
    std::uint64_t count_ = 0;
    std::uint64_t weight_total_ = 0;
    Intent last_intent_ = Intent::Passive;
};

}  // namespace tachyon::flowgen
