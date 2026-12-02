#include "flowgen/flowgen.hpp"

#include <algorithm>
#include <stdexcept>

namespace tachyon::flowgen {

namespace {

std::uint64_t splitmix64(std::uint64_t& state) noexcept {
    state += 0x9E3779B97F4A7C15ULL;
    std::uint64_t z = state;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    return z ^ (z >> 31);
}

// __extension__ keeps -Wpedantic quiet about the non-ISO 128-bit type,
// which both GCC and Clang provide on 64-bit targets.
__extension__ using Uint128 = unsigned __int128;

constexpr std::uint64_t rotl(std::uint64_t x, int k) noexcept {
    return (x << k) | (x >> (64 - k));
}

}  // namespace

Rng::Rng(std::uint64_t seed) noexcept {
    std::uint64_t state = seed;
    for (std::uint64_t& word : s_) {
        word = splitmix64(state);
    }
}

std::uint64_t Rng::next() noexcept {
    const std::uint64_t result = rotl(s_[1] * 5, 7) * 9;
    const std::uint64_t t = s_[1] << 17;
    s_[2] ^= s_[0];
    s_[3] ^= s_[1];
    s_[1] ^= s_[2];
    s_[0] ^= s_[3];
    s_[2] ^= t;
    s_[3] = rotl(s_[3], 45);
    return result;
}

std::uint64_t Rng::below(std::uint64_t n) noexcept {
    const Uint128 product = static_cast<Uint128>(next()) * n;
    return static_cast<std::uint64_t>(product >> 64);
}

std::int64_t Rng::range(std::int64_t lo, std::int64_t hi) noexcept {
    const std::uint64_t span = static_cast<std::uint64_t>(hi) - static_cast<std::uint64_t>(lo) + 1;
    return lo + static_cast<std::int64_t>(below(span));
}

namespace {

FlowConfig validated(const FlowConfig& config) {
    const MixWeights& mix = config.mix;
    if (mix.passive + mix.cancel + mix.aggressive + mix.market + mix.reduce == 0) {
        throw std::invalid_argument("flowgen: all mix weights are zero");
    }
    if (config.passive_depth < 1 || config.aggressive_depth < 1) {
        throw std::invalid_argument("flowgen: passive_depth and aggressive_depth must be >= 1");
    }
    if (config.min_qty == 0 || config.min_qty > config.max_qty) {
        throw std::invalid_argument("flowgen: need 1 <= min_qty <= max_qty");
    }
    if (config.max_live == 0 || config.drift_every == 0) {
        throw std::invalid_argument("flowgen: max_live and drift_every must be positive");
    }
    const std::int64_t margin = std::max(config.passive_depth, config.aggressive_depth);
    if (config.start_mid - margin < config.min_price ||
        config.start_mid + margin > config.max_price) {
        throw std::invalid_argument("flowgen: start_mid too close to the band edge");
    }
    return config;
}

}  // namespace

FlowGenerator::FlowGenerator(const FlowConfig& config)
    : config_(validated(config)),
      rng_(config.seed),
      book_(std::make_unique<ShadowBook>(
          BookConfig{config.min_price, config.max_price, config.max_live}, sink_)),
      mid_(config.start_mid) {
    const std::int64_t margin = std::max(config_.passive_depth, config_.aggressive_depth);
    // Every price the generator quotes (mid +/- depth) stays inside the band.
    mid_lo_ = config_.min_price + margin;
    mid_hi_ = config_.max_price - margin;
    const MixWeights& mix = config_.mix;
    weight_total_ = std::uint64_t{mix.passive} + mix.cancel + mix.aggressive + mix.market +
                    mix.reduce;
    // At most max_live ids are live, so after compact() at most max_live
    // remain, and the list never needs to grow past twice that.
    candidates_.reserve(2 * config_.max_live);
}

FlowGenerator::~FlowGenerator() = default;

std::size_t FlowGenerator::live_orders() const noexcept { return book_->live_orders(); }

void FlowGenerator::drift() noexcept {
    const std::int64_t step = rng_.range(-1, 1);
    mid_ = std::clamp(mid_ + step, mid_lo_, mid_hi_);
}

Side FlowGenerator::random_side() noexcept {
    if (rng_.below(2) == 0) {
        return Side::Buy;
    }
    return Side::Sell;
}

Qty FlowGenerator::random_qty() noexcept {
    return static_cast<Qty>(rng_.range(config_.min_qty, config_.max_qty));
}

Intent FlowGenerator::pick_intent() noexcept {
    const MixWeights& mix = config_.mix;
    std::uint64_t roll = rng_.below(weight_total_);
    if (roll < mix.passive) {
        return Intent::Passive;
    }
    roll -= mix.passive;
    if (roll < mix.cancel) {
        return Intent::Cancel;
    }
    roll -= mix.cancel;
    if (roll < mix.aggressive) {
        return Intent::Aggressive;
    }
    roll -= mix.aggressive;
    if (roll < mix.market) {
        return Intent::Market;
    }
    return Intent::Reduce;
}

void FlowGenerator::compact() noexcept {
    std::size_t kept = 0;
    for (const OrderId id : candidates_) {
        if (book_->find(id) != nullptr) {
            candidates_[kept] = id;
            ++kept;
        }
    }
    candidates_.resize(kept);
}

OrderId FlowGenerator::pick_live() noexcept {
    while (!candidates_.empty()) {
        const std::size_t index = static_cast<std::size_t>(rng_.below(candidates_.size()));
        const OrderId id = candidates_[index];
        if (book_->find(id) != nullptr) {
            return id;
        }
        // Filled or removed since it rested: swap-remove and draw again.
        candidates_[index] = candidates_.back();
        candidates_.pop_back();
    }
    return 0;
}

Command FlowGenerator::next() noexcept {
    if (count_ % config_.drift_every == 0 && count_ != 0) {
        drift();
    }
    ++count_;

    Intent intent = pick_intent();
    // Keep the stream free of rejects: nothing to cancel means add instead,
    // and a full book means cancel instead of adding.
    const bool any_live = book_->live_orders() > 0;
    if ((intent == Intent::Cancel || intent == Intent::Reduce) && !any_live) {
        intent = Intent::Passive;
    }
    if ((intent == Intent::Passive || intent == Intent::Aggressive) &&
        book_->live_orders() >= config_.max_live) {
        intent = Intent::Cancel;
    }

    Command command;
    switch (intent) {
        case Intent::Passive: {
            const Side side = random_side();
            const std::int64_t offset = rng_.range(1, config_.passive_depth);
            const Price price = side == Side::Buy ? mid_ - offset : mid_ + offset;
            const Qty qty = random_qty();
            command = Command::add_limit(next_id_++, side, price, qty);
            break;
        }
        case Intent::Aggressive: {
            const Side side = random_side();
            const std::int64_t offset = rng_.range(1, config_.aggressive_depth);
            const Price price = side == Side::Buy ? mid_ + offset : mid_ - offset;
            const Qty qty = random_qty();
            command = Command::add_limit(next_id_++, side, price, qty);
            break;
        }
        case Intent::Market: {
            // Each draw is its own statement: the order in which function
            // arguments are evaluated is unspecified (GCC and Clang differ),
            // and two draws in one argument list would make the stream
            // compiler-dependent.
            const Side side = random_side();
            const Qty qty = random_qty();
            command = Command::add_market(next_id_++, side, qty);
            break;
        }
        case Intent::Cancel:
            command = Command::cancel(pick_live());
            break;
        case Intent::Reduce: {
            const OrderId id = pick_live();
            // any_live guarantees pick_live() found an order; the null check
            // only keeps the code safe if that ever changes.
            const Order* order = book_->find(id);
            // Mostly a partial reduce; an order of 1 can only be removed.
            Qty by = 1;
            if (order != nullptr && order->qty > 1) {
                by = static_cast<Qty>(rng_.range(1, order->qty - 1));
            }
            command = Command::reduce(id, by);
            break;
        }
    }
    last_intent_ = intent;

    (void)apply(*book_, command);
    if ((command.type == CommandType::AddLimit) && book_->find(command.id) != nullptr) {
        if (candidates_.size() == candidates_.capacity()) {
            compact();
        }
        candidates_.push_back(command.id);
    }
    return command;
}

}  // namespace tachyon::flowgen
