// tachyon_flowgen: generates an order-flow stream and prints summary
// statistics, so a mix can be sanity-checked before it is used as load.
//
//   tachyon_flowgen [--seed S] [--count N] [--mix passive,cancel,aggressive,market,reduce]
//
// The stream is replayed through a fresh book to count what it actually
// does (fills, rejects, depth), independently of the generator's own
// shadow book.

#include "flowgen/flowgen.hpp"

#include "tachyon/order_book.hpp"
#include "tachyon/pipeline_messages.hpp"

#include <algorithm>
#include <array>
#include <cinttypes>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <string>

namespace {

using tachyon::flowgen::FlowConfig;
using tachyon::flowgen::FlowGenerator;
using tachyon::flowgen::Intent;

struct CountingSink {
    std::uint64_t events = 0;
    std::uint64_t fills = 0;
    std::uint64_t filled_qty = 0;
    std::array<std::uint64_t, 6> rejects{};  // indexed by Status

    void on_event(const tachyon::Event& event) noexcept {
        ++events;
        if (event.type == tachyon::EventType::Fill) {
            ++fills;
            filled_qty += event.qty;
        } else if (event.type == tachyon::EventType::Rejected) {
            ++rejects[static_cast<std::size_t>(event.status)];
        }
    }
};

bool parse_mix(const char* text, tachyon::flowgen::MixWeights& mix) {
    std::array<unsigned long, 5> values{};
    int consumed = 0;
    if (std::sscanf(text, "%lu,%lu,%lu,%lu,%lu%n", &values[0], &values[1], &values[2],
                    &values[3], &values[4], &consumed) != 5 ||
        text[consumed] != '\0') {
        return false;
    }
    mix.passive = static_cast<std::uint32_t>(values[0]);
    mix.cancel = static_cast<std::uint32_t>(values[1]);
    mix.aggressive = static_cast<std::uint32_t>(values[2]);
    mix.market = static_cast<std::uint32_t>(values[3]);
    mix.reduce = static_cast<std::uint32_t>(values[4]);
    return true;
}

int usage(const char* program) {
    std::fprintf(stderr,
                 "usage: %s [--seed S] [--count N] "
                 "[--mix passive,cancel,aggressive,market,reduce]\n",
                 program);
    return 2;
}

double percent(std::uint64_t part, std::uint64_t whole) {
    if (whole == 0) {
        return 0.0;
    }
    return 100.0 * static_cast<double>(part) / static_cast<double>(whole);
}

}  // namespace

int main(int argc, char** argv) {
    FlowConfig config;
    std::uint64_t count = 1'000'000;
    for (int i = 1; i < argc; ++i) {
        const bool has_value = i + 1 < argc;
        if (std::strcmp(argv[i], "--seed") == 0 && has_value) {
            config.seed = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--count") == 0 && has_value) {
            count = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--mix") == 0 && has_value) {
            if (!parse_mix(argv[++i], config.mix)) {
                return usage(argv[0]);
            }
        } else {
            return usage(argv[0]);
        }
    }

    try {
        FlowGenerator generator(config);
        CountingSink sink;
        tachyon::OrderBook<CountingSink> book(
            tachyon::BookConfig{config.min_price, config.max_price, config.max_live}, sink);

        std::array<std::uint64_t, 5> by_intent{};  // indexed by Intent
        tachyon::Price price_lo = config.max_price;
        tachyon::Price price_hi = config.min_price;
        tachyon::Price mid_lo = generator.mid();
        tachyon::Price mid_hi = generator.mid();
        std::size_t peak_live = 0;
        for (std::uint64_t n = 0; n < count; ++n) {
            const tachyon::Command command = generator.next();
            ++by_intent[static_cast<std::size_t>(generator.last_intent())];
            if (command.type == tachyon::CommandType::AddLimit) {
                price_lo = std::min(price_lo, command.price);
                price_hi = std::max(price_hi, command.price);
            }
            mid_lo = std::min(mid_lo, generator.mid());
            mid_hi = std::max(mid_hi, generator.mid());
            (void)tachyon::apply(book, command);
            peak_live = std::max(peak_live, book.live_orders());
        }

        static constexpr std::array<const char*, 5> kIntentNames = {
            "passive limit", "cancel", "aggressive limit", "market", "reduce"};
        const tachyon::flowgen::MixWeights& mix = config.mix;
        const std::array<std::uint32_t, 5> weights = {mix.passive, mix.cancel, mix.aggressive,
                                                      mix.market, mix.reduce};
        std::uint64_t weight_total = 0;
        for (const std::uint32_t w : weights) {
            weight_total += w;
        }

        std::printf("seed %" PRIu64 ", %" PRIu64 " commands\n\n", config.seed, count);
        std::printf("%-18s %12s %9s %10s\n", "command", "count", "actual", "configured");
        for (std::size_t k = 0; k < by_intent.size(); ++k) {
            std::printf("%-18s %12" PRIu64 " %8.2f%% %9.2f%%\n", kIntentNames[k], by_intent[k],
                        percent(by_intent[k], count), percent(weights[k], weight_total));
        }
        std::printf("\nlimit prices       %" PRId64 " .. %" PRId64 "\n", price_lo, price_hi);
        std::printf("mid                start %" PRId64 ", end %" PRId64 ", min %" PRId64
                    ", max %" PRId64 "\n",
                    config.start_mid, generator.mid(), mid_lo, mid_hi);
        std::printf("events             %" PRIu64 " (%.2f per command)\n", sink.events,
                    static_cast<double>(sink.events) / static_cast<double>(count ? count : 1));
        std::printf("fills              %" PRIu64 ", %" PRIu64 " lots\n", sink.fills,
                    sink.filled_qty);
        std::uint64_t rejects = 0;
        for (const std::uint64_t r : sink.rejects) {
            rejects += r;
        }
        std::printf("rejects            %" PRIu64 "\n", rejects);
        std::printf("peak live orders   %zu (cap %zu)\n", peak_live, config.max_live);
        std::printf("live at end        %zu\n", book.live_orders());
    } catch (const std::exception& error) {
        std::fprintf(stderr, "%s\n", error.what());
        return 1;
    }
    return 0;
}
