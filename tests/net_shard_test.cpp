// What a second I/O shard must not break (server.hpp, docs/network.md),
// with each client placed on a chosen shard:
//
//   - a taker on one shard trading against a maker on the other: each side
//     gets its own fills on its own connection, quantities balance, and
//     the maker's shard keeps its resting-order count exact from the fill
//     copies the book sends it;
//   - the number-reuse rule across shards: an orphaned order's number
//     comes back exactly when another shard's taker fills its last order;
//   - fairness: a session doing round trips on one shard keeps getting
//     answers while a flood runs on the other.

#include "tachyon/net/server.hpp"

#include "net_shards.hpp"
#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <span>
#include <thread>
#include <vector>

namespace tachyon::net::test {
namespace {

NewLimit limit(std::uint64_t coid, std::uint8_t side, std::int64_t price, std::uint32_t qty) {
    NewLimit m;
    m.coid = coid;
    m.side = side;
    m.price = price;
    m.qty = qty;
    return m;
}

ServerConfig two_shards() {
    ServerConfig config;
    config.shards = 2;
    config.book = BookConfig{0, 1000, 2048};
    config.max_sessions = 8;
    return config;
}

TEST(NetShards, CrossShardFillsReachEachSideAndKeepTheRestingCountExact) {
    Server server(two_shards());
    server.start();
    server.go();
    ShardClient maker = logon_on_shard(server, 0);
    ShardClient taker = logon_on_shard(server, 1);
    ASSERT_TRUE(maker.client && taker.client);

    // 100 resting sells over 20 levels, 1 to 5 lots each.
    constexpr std::uint64_t kMakers = 100;
    std::map<std::uint64_t, std::uint64_t> remaining;  // the maker's own view, by coid
    std::uint64_t offered = 0;
    for (std::uint64_t coid = 1; coid <= kMakers; ++coid) {
        const auto qty = static_cast<std::uint32_t>(coid % 5 + 1);
        ASSERT_TRUE(maker.client->send(limit(coid, kSideSell, 100 + static_cast<std::int64_t>(coid % 20), qty)));
        remaining[coid] = qty;
        offered += qty;
    }
    ASSERT_EQ(maker.client->read(kMakers).size(), kMakers);  // all Accepted

    // The taker buys all but 3 lots in crossing limit orders of 7: each
    // fills in full, so none of the taker's orders rests.
    const std::uint64_t traded = offered - 3;
    std::uint64_t taker_coid = 0;
    std::uint64_t to_buy = traded;
    while (to_buy > 0) {
        const auto qty = static_cast<std::uint32_t>(std::min<std::uint64_t>(7, to_buy));
        ASSERT_TRUE(taker.client->send(limit(++taker_coid, kSideBuy, 1000, qty)));
        to_buy -= qty;
    }

    std::map<std::int64_t, std::uint64_t> taker_qty;  // by price
    std::map<std::int64_t, std::uint64_t> maker_qty;
    std::uint64_t taker_filled = 0;
    std::uint64_t taker_accepted = 0;
    while (taker_filled < traded) {
        const std::vector<Report> r = taker.client->read(1);
        ASSERT_EQ(r.size(), 1U) << "taker stream ended at " << taker_filled << " lots";
        if (r[0].type == MsgType::Accepted) {
            ++taker_accepted;
            continue;
        }
        ASSERT_EQ(r[0].type, MsgType::Fill);
        const auto fill = r[0].as<Fill>();
        EXPECT_EQ(fill.liquidity, kLiquidityTaker) << "a maker fill on the taker's connection";
        EXPECT_LE(fill.coid, taker_coid);
        taker_qty[fill.price] += fill.qty;
        taker_filled += fill.qty;
    }
    std::uint64_t maker_filled = 0;
    std::uint64_t maker_fills = 0;
    while (maker_filled < traded) {
        const std::vector<Report> r = maker.client->read(1);
        ASSERT_EQ(r.size(), 1U) << "maker stream ended at " << maker_filled << " lots";
        ASSERT_EQ(r[0].type, MsgType::Fill);
        const auto fill = r[0].as<Fill>();
        EXPECT_EQ(fill.liquidity, kLiquidityMaker) << "a taker fill on the maker's connection";
        ASSERT_GE(remaining[fill.coid], fill.qty) << "coid " << fill.coid;
        remaining[fill.coid] -= fill.qty;
        maker_qty[fill.price] += fill.qty;
        maker_filled += fill.qty;
        ++maker_fills;
    }
    EXPECT_EQ(taker_accepted, taker_coid);
    EXPECT_EQ(taker_filled, traded);
    EXPECT_EQ(maker_filled, traded);
    EXPECT_EQ(taker_qty, maker_qty);

    server.request_stop();
    server.join();
    // The maker's shard counted every fill of its resting orders, from the
    // copies: exactly the orders the maker still sees with quantity rest.
    const auto still_resting = static_cast<std::size_t>(
        std::count_if(remaining.begin(), remaining.end(), [](const auto& r) { return r.second > 0; }));
    EXPECT_GE(still_resting, 1U);
    EXPECT_EQ(server.publisher(0).resting_orders(maker.number), still_resting);
    EXPECT_EQ(server.publisher(1).resting_orders(taker.number), 0U);
    // Every maker fill crossed shards, and neither side was misrouted.
    EXPECT_EQ(server.sharded_stats().cross_shard_copies, maker_fills);
    EXPECT_EQ(server.publisher_stats().dropped, 0U);
}

TEST(NetShards, OrphanedNumberReturnsWhenAnotherShardFillsItsLastOrder) {
    ServerConfig config = two_shards();
    config.connection_numbers = 4;  // shard 0: {0, 1}, shard 1: {2, 3}
    config.max_sessions = 4;
    Server server(config);
    server.start();
    server.go();

    // A maker on shard 0 rests two orders and leaves.
    ShardClient maker = logon_on_shard(server, 0);
    ASSERT_TRUE(maker.client);
    const std::uint16_t orphan = maker.number;
    ASSERT_TRUE(maker.client->send(limit(1, kSideSell, 500, 5)));
    ASSERT_TRUE(maker.client->send(limit(2, kSideSell, 501, 5)));
    ASSERT_EQ(maker.client->read(2).size(), 2U);
    ASSERT_TRUE(maker.client->send(Logout{}));
    ASSERT_TRUE(maker.client->wait_for_close());
    maker.client.reset();
    EXPECT_FALSE(server.number_available(orphan));

    // A taker on shard 1 fills the first; one still rests.
    ShardClient taker = logon_on_shard(server, 1);
    ASSERT_TRUE(taker.client);
    ASSERT_TRUE(taker.client->send(limit(1, kSideBuy, 501, 5)));
    ASSERT_EQ(taker.client->read(2).size(), 2U);  // Accepted, Fill
    // Give the fill's copy time to reach shard 0: the number must still
    // be held, by the second order.
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_FALSE(server.number_available(orphan));

    // The last of it: shard 0 learns of the fill only from its copy.
    ASSERT_TRUE(taker.client->send(limit(2, kSideBuy, 501, 5)));
    ASSERT_EQ(taker.client->read(2).size(), 2U);
    EXPECT_TRUE(wait_until([&] { return server.number_available(orphan); }))
        << "shard 0 never saw the fill of its orphaned order";

    server.request_stop();
    server.join();
    EXPECT_EQ(server.publisher(0).resting_orders(orphan), 0U);
}

// Encodes `count` Cancels of unknown ids (each earns one Rejected) with
// sequence numbers from `first_seq`, for one send().
std::vector<std::byte> cancel_burst(std::uint64_t count, std::uint32_t first_seq) {
    std::vector<std::byte> bytes(count * sizeof(Cancel));
    for (std::uint64_t i = 0; i < count; ++i) {
        Cancel cancel;
        cancel.coid = 1'000'000 + i;
        stamp_header(cancel, first_seq + static_cast<std::uint32_t>(i));
        (void)write_message(cancel, std::span(bytes).subspan(i * sizeof(Cancel)));
    }
    return bytes;
}

TEST(NetShards, RoundTripsOnOneShardKeepFlowingWhileTheOtherIsFlooded) {
    ServerConfig config = two_shards();
    config.publisher.send_buffer_bytes = std::size_t{8} << 20;
    Server server(config);
    server.start();
    server.go();
    ShardClient flood = logon_on_shard(server, 0);
    ShardClient trickle = logon_on_shard(server, 1);
    ASSERT_TRUE(flood.client && trickle.client);

    // The flood: bursts of 1000 Cancels as fast as its reader keeps up
    // (at most 64K reports outstanding, so it is never a slow consumer).
    constexpr std::uint64_t kBurst = 1000;
    std::atomic<bool> stop{false};
    std::atomic<std::uint64_t> flood_sent{0};
    std::atomic<std::uint64_t> flood_received{0};
    std::thread writer([&] {
        std::uint32_t seq = 2;  // after the Logon
        while (!stop.load(std::memory_order_relaxed)) {
            if (flood_sent.load() - flood_received.load() > 64 * kBurst) {
                std::this_thread::yield();
                continue;
            }
            if (!flood.client->send_bytes(cancel_burst(kBurst, seq))) {
                return;
            }
            seq += kBurst;
            flood_sent.fetch_add(kBurst);
        }
    });
    std::thread reader([&] {
        while (!stop.load(std::memory_order_relaxed) || flood_received.load() < flood_sent.load()) {
            if (flood.client->read(1).empty()) {
                return;
            }
            flood_received.fetch_add(1);
        }
    });
    ASSERT_TRUE(wait_until([&] { return flood_received.load() >= 10 * kBurst; }));

    // 1000 round trips on the other shard, while the flood runs.
    constexpr int kTrips = 1000;
    const std::uint64_t flood_before = flood_received.load();
    std::vector<double> rtt_us;
    rtt_us.reserve(kTrips);
    for (int i = 0; i < kTrips; ++i) {
        Cancel cancel;
        cancel.coid = static_cast<std::uint64_t>(i) + 1;
        const auto start = std::chrono::steady_clock::now();
        ASSERT_TRUE(trickle.client->send(cancel));
        const std::vector<Report> r = trickle.client->read(1);
        ASSERT_EQ(r.size(), 1U) << "round trip " << i;
        rtt_us.push_back(std::chrono::duration<double, std::micro>(
                             std::chrono::steady_clock::now() - start)
                             .count());
    }
    const std::uint64_t flood_during = flood_received.load() - flood_before;
    stop.store(true);
    writer.join();
    reader.join();
    server.request_stop();
    server.join();

    std::sort(rtt_us.begin(), rtt_us.end());
    const double p50 = rtt_us[rtt_us.size() / 2];
    const double p99 = rtt_us[rtt_us.size() * 99 / 100];
    RecordProperty("trickle_p50_us", static_cast<int>(p50));
    RecordProperty("trickle_p99_us", static_cast<int>(p99));
    RecordProperty("flood_reports_during", static_cast<int>(flood_during));
    // The flood really ran alongside: at least two of its reports per round
    // trip (measured: 160 to 270 in release, 30 under TSan).
    EXPECT_GE(flood_during, 2U * kTrips);
    // Generous enough for the sanitizers (measured in release: p50 20 to
    // 50 us, p99 80 to 470 us); a trickle starved behind the flood would
    // wait for whole bursts of it.
    EXPECT_LT(p99, 20'000.0) << "p50 " << p50 << " us";
    EXPECT_EQ(server.publisher_stats().slow_consumer_drops, 0U);
}

}  // namespace
}  // namespace tachyon::net::test
