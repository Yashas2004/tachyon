#include "flowgen/flowgen.hpp"

#include "tachyon/order_book.hpp"
#include "tachyon/pipeline_messages.hpp"

#include "test_support.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <stdexcept>
#include <vector>

namespace tachyon::test {
namespace {

using flowgen::FlowConfig;
using flowgen::FlowGenerator;
using flowgen::Intent;
using flowgen::Rng;

constexpr std::size_t kCommands = 200'000;

std::vector<Command> generate(const FlowConfig& config, std::size_t n) {
    FlowGenerator generator(config);
    std::vector<Command> commands;
    commands.reserve(n);
    for (std::size_t i = 0; i < n; ++i) {
        commands.push_back(generator.next());
    }
    return commands;
}

// Pinned outputs. CI builds with both GCC and Clang, so these fail if a
// change makes the stream depend on the compiler or standard library (an
// early version did: two RNG draws in one argument list, which the two
// compilers evaluate in opposite orders). If a deliberate change to the
// generator moves them, every recorded workload changes too: update them
// in the same commit and say so.
TEST(FlowgenRng, MatchesPinnedOutput) {
    Rng rng(0);
    const std::uint64_t first = rng.next();
    const std::uint64_t second = rng.next();
    EXPECT_EQ(first, 0x99ec5f36cb75f2b4ULL);
    EXPECT_EQ(second, 0xbf6e1f784956452aULL);
}

TEST(Flowgen, StreamMatchesPinnedHash) {
    FlowConfig config;
    config.seed = 1;
    FlowGenerator generator(config);
    std::uint64_t hash = 1469598103934665603ULL;  // FNV-1a over the fields
    auto mix = [&hash](std::uint64_t value) {
        hash ^= value;
        hash *= 1099511628211ULL;
    };
    for (int i = 0; i < 100'000; ++i) {
        const Command command = generator.next();
        mix(static_cast<std::uint64_t>(command.type));
        mix(static_cast<std::uint64_t>(command.side));
        mix(command.qty);
        mix(command.id);
        mix(static_cast<std::uint64_t>(command.price));
    }
    EXPECT_EQ(hash, 0x0e51a68261df8955ULL);
}

TEST(FlowgenRng, RangeStaysInBounds) {
    Rng rng(7);
    std::array<int, 7> seen{};
    for (int i = 0; i < 70'000; ++i) {
        const std::int64_t v = rng.range(-3, 3);
        ASSERT_GE(v, -3);
        ASSERT_LE(v, 3);
        ++seen[static_cast<std::size_t>(v + 3)];
    }
    for (const int count : seen) {
        EXPECT_GT(count, 9'000);  // ~10'000 each
        EXPECT_LT(count, 11'000);
    }
}

TEST(Flowgen, SameSeedGivesTheSameStream) {
    FlowConfig config;
    config.seed = 1234;
    EXPECT_EQ(generate(config, kCommands), generate(config, kCommands));
}

TEST(Flowgen, DifferentSeedsGiveDifferentStreams) {
    FlowConfig a;
    a.seed = 1;
    FlowConfig b;
    b.seed = 2;
    EXPECT_NE(generate(a, 1000), generate(b, 1000));
}

TEST(Flowgen, RealisedMixMatchesTheWeights) {
    FlowConfig config;
    config.seed = 99;
    FlowGenerator generator(config);
    std::array<std::size_t, 5> by_intent{};
    for (std::size_t i = 0; i < kCommands; ++i) {
        (void)generator.next();
        ++by_intent[static_cast<std::size_t>(generator.last_intent())];
    }
    const flowgen::MixWeights& mix = config.mix;
    const std::array<std::uint32_t, 5> weights = {mix.passive, mix.cancel, mix.aggressive,
                                                  mix.market, mix.reduce};
    double total = 0;
    for (const std::uint32_t w : weights) {
        total += w;
    }
    // The default weights are close to balanced, so the book stays far below
    // max_live and the fallbacks (add instead of cancel on an empty book,
    // cancel instead of add on a full one) almost never fire. Measured: within
    // 0.1 percentage points; 1.5 leaves room for other seeds.
    for (std::size_t k = 0; k < weights.size(); ++k) {
        const double actual = static_cast<double>(by_intent[k]) / kCommands;
        EXPECT_NEAR(actual, weights[k] / total, 0.015) << "intent " << k;
    }
}

TEST(Flowgen, ReplaysWithoutRejectsAndStaysInTheBand) {
    FlowConfig config;
    config.seed = 5;
    RecordingSink sink;
    TestBook book(BookConfig{config.min_price, config.max_price, config.max_live}, sink);
    FlowGenerator generator(config);
    std::size_t fills = 0;
    for (std::size_t i = 0; i < kCommands; ++i) {
        const Command command = generator.next();
        if (command.type == CommandType::AddLimit) {
            ASSERT_GE(command.price, config.min_price);
            ASSERT_LE(command.price, config.max_price);
        }
        ASSERT_EQ(apply(book, command), Status::Ok) << "command " << i;
        for (const Event& event : sink.take()) {
            if (event.type == EventType::Fill) {
                ++fills;
            }
        }
        // The replayed book tracks the generator's shadow book exactly.
        ASSERT_EQ(book.live_orders(), generator.live_orders());
    }
    EXPECT_GT(fills, kCommands / 50) << "aggressive and market orders should trade";
    EXPECT_GT(book.live_orders(), std::size_t{0});
}

TEST(Flowgen, MidDriftsButStaysInsideTheBand) {
    FlowConfig config;
    config.seed = 11;
    config.min_price = 0;
    config.max_price = 40;
    config.start_mid = 20;
    config.drift_every = 1;  // a step every command: hits both edges
    FlowGenerator generator(config);
    Price lo = generator.mid();
    Price hi = generator.mid();
    for (std::size_t i = 0; i < kCommands; ++i) {
        const Command command = generator.next();
        lo = std::min(lo, generator.mid());
        hi = std::max(hi, generator.mid());
        if (command.type == CommandType::AddLimit) {
            ASSERT_GE(command.price, config.min_price);
            ASSERT_LE(command.price, config.max_price);
        }
    }
    EXPECT_EQ(lo, config.min_price + config.passive_depth);
    EXPECT_EQ(hi, config.max_price - config.passive_depth);
}

TEST(Flowgen, SmallCapNeverProducesBookFull) {
    FlowConfig config;
    config.seed = 3;
    config.max_live = 16;
    config.mix = {.passive = 90, .cancel = 1, .aggressive = 5, .market = 1, .reduce = 3};
    RecordingSink sink;
    TestBook book(BookConfig{config.min_price, config.max_price, config.max_live}, sink);
    FlowGenerator generator(config);
    for (std::size_t i = 0; i < 50'000; ++i) {
        ASSERT_EQ(apply(book, generator.next()), Status::Ok) << "command " << i;
        sink.events.clear();
        ASSERT_LE(book.live_orders(), config.max_live);
    }
}

TEST(Flowgen, RejectsInconsistentConfig) {
    FlowConfig zero_mix;
    zero_mix.mix = {.passive = 0, .cancel = 0, .aggressive = 0, .market = 0, .reduce = 0};
    EXPECT_THROW(FlowGenerator{zero_mix}, std::invalid_argument);
    FlowConfig edge;
    edge.start_mid = edge.min_price;
    EXPECT_THROW(FlowGenerator{edge}, std::invalid_argument);
}

}  // namespace
}  // namespace tachyon::test
