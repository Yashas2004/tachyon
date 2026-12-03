// Tries to deadlock the server's threads (ShardedPipeline, io_loop.hpp).
//
// Each I/O thread produces into its command ring and consumes its event
// ring; the book does the reverse. That cycle deadlocks if an I/O thread
// ever waits: for room in the command ring while the book waits for room
// in the event ring, or for a client to read while that client waits for
// the server to read. Both tests run 16-slot rings, so both rings are full
// again and again, and each would hang (the watchdog then fails it) if the
// I/O thread waited instead of holding the command and draining.
//
// Each runs with one shard and two, with clients wherever the kernel puts
// them, and again with two shards and the clients forced apart: then the
// fills of one command land in both shards' event rings, and the book's
// wait on one ring stalls the other shard too (server.hpp, docs/network.md).

#include "tachyon/net/server.hpp"

#include "net_shards.hpp"
#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <memory>
#include <span>
#include <thread>
#include <vector>

namespace tachyon::net::test {
namespace {

using TinyServer = BasicServer<16, 16>;

// Fails the whole test binary if the test is still running after
// `timeout`: a deadlocked server would otherwise hang in join() until
// ctest's own timeout, with no message.
class Watchdog {
public:
    Watchdog(std::chrono::seconds timeout, const char* what)
        : thread_([this, timeout, what] {
              std::unique_lock<std::mutex> lock(mutex_);
              if (!done_cv_.wait_for(lock, timeout, [this] { return done_; })) {
                  std::fprintf(stderr, "watchdog: %s still running after %llds: deadlock\n", what,
                               static_cast<long long>(timeout.count()));
                  std::fflush(stderr);
                  std::abort();
              }
          }) {}
    ~Watchdog() {
        {
            const std::lock_guard<std::mutex> lock(mutex_);
            done_ = true;
        }
        done_cv_.notify_one();
        thread_.join();
    }
    Watchdog(const Watchdog&) = delete;
    Watchdog& operator=(const Watchdog&) = delete;
    Watchdog(Watchdog&&) = delete;
    Watchdog& operator=(Watchdog&&) = delete;

private:
    std::mutex mutex_;
    std::condition_variable done_cv_;
    bool done_ = false;
    std::thread thread_;  // last: starts once the members above exist
};

// Encodes `messages` with consecutive sequence numbers from `first_seq`,
// to be written in one send(): the server then finds the whole burst
// waiting, and decodes it as fast as it can, not as fast as the client
// sends.
template <typename M>
std::vector<std::byte> encode_burst(std::span<const M> messages, std::uint32_t first_seq) {
    std::vector<std::byte> bytes(messages.size() * sizeof(M));
    for (std::size_t i = 0; i < messages.size(); ++i) {
        M message = messages[i];
        stamp_header(message, first_seq + static_cast<std::uint32_t>(i));
        (void)write_message(message, std::span(bytes).subspan(i * sizeof(M)));
    }
    return bytes;
}

// Reads until `fills` Fill reports have arrived (or the client times out),
// returning how many did.
std::uint64_t read_fills(TestClient& client, std::uint64_t fills) {
    std::uint64_t seen = 0;
    while (seen < fills) {
        const std::vector<Report> r = client.read(1);
        if (r.empty()) {
            break;
        }
        if (r[0].type == MsgType::Fill) {
            ++seen;
        }
    }
    return seen;
}

// Where a test's clients log on: wherever the kernel's hash puts them, or
// on a given shard (two shards only).
enum class Placement { Anywhere, Apart };

std::unique_ptr<TestClient> connect(const TinyServer& server, Placement placement,
                                    std::size_t shard, int receive_buffer = 0) {
    if (placement == Placement::Apart) {
        return logon_on_shard(server, shard, receive_buffer).client;
    }
    auto client = std::make_unique<TestClient>(server.port(), receive_buffer);
    if (!try_logon(*client).has_value()) {
        return nullptr;
    }
    return client;
}

void full_rings_both_ways(std::size_t shards, Placement placement) {
    // Inbound backpressure off (high-water mark above the ring's size), so
    // the I/O thread really meets a full command ring; aggressive orders
    // that each fill 40 makers, so one command's events are more than the
    // event ring holds and the book waits for the I/O thread mid-command.
    const Watchdog watchdog(std::chrono::seconds(60), "FullRingsBothWays");
    constexpr std::uint64_t kMakers = 1000;
    constexpr std::uint32_t kPerSweep = 40;
    constexpr std::uint64_t kSweeps = kMakers / kPerSweep;

    ServerConfig config;
    config.shards = shards;
    config.book = BookConfig{0, 1000, 2048};
    config.max_sessions = 4;
    config.gateway.high_water = 1000;
    config.gateway.low_water = 4;
    TinyServer server(config);
    server.start();
    server.go();

    const std::unique_ptr<TestClient> maker_client = connect(server, placement, 0);
    const std::unique_ptr<TestClient> taker_client = connect(server, placement, 1);
    ASSERT_TRUE(maker_client && taker_client);
    TestClient& maker = *maker_client;
    TestClient& taker = *taker_client;

    // 1000 one-lot sells over 200 levels, in one burst.
    std::vector<NewLimit> sells(kMakers);
    for (std::uint64_t i = 0; i < kMakers; ++i) {
        sells[i].coid = i + 1;
        sells[i].side = kSideSell;
        sells[i].price = 100 + static_cast<std::int64_t>(i % 200);
        sells[i].qty = 1;
    }
    ASSERT_TRUE(maker.send_bytes(encode_burst<NewLimit>(sells, 2)));
    // Every sell is acknowledged before the sweeps, so they all rest.
    ASSERT_EQ(maker.read(kMakers).size(), kMakers);

    // 25 market buys of 40 each, in one burst: every one fills 40 makers.
    std::vector<NewMarket> buys(kSweeps);
    for (std::uint64_t i = 0; i < kSweeps; ++i) {
        buys[i].coid = i + 1;
        buys[i].side = kSideBuy;
        buys[i].qty = kPerSweep;
    }
    ASSERT_TRUE(taker.send_bytes(encode_burst<NewMarket>(buys, 2)));

    EXPECT_EQ(read_fills(taker, kMakers), kMakers);
    EXPECT_EQ(read_fills(maker, kMakers), kMakers);
    server.request_stop();
    server.join();

    // Both rings were full at some point: the cycle really was exercised.
    EXPECT_GT(server.pipeline_stats().event_ring_full_spins, 0U);
    EXPECT_GT(server.io_stats().held, 0U);
    EXPECT_EQ(server.publisher_stats().slow_consumer_drops, 0U);
    if (placement == Placement::Apart) {
        // The takers' fills filled shard 1's event ring and the makers'
        // copies shard 0's: the book waited on each.
        EXPECT_GT(server.sharded_stats().full_spins[0], 0U);
        EXPECT_GT(server.sharded_stats().full_spins[1], 0U);
        EXPECT_EQ(server.sharded_stats().cross_shard_copies, kMakers);
    }
}

void client_that_writes_everything_before_reading(std::size_t shards, Placement placement) {
    // The classic TCP deadlock: a client writes a large burst before it
    // reads anything, so its reports pile up against a closed 4 KB window
    // while it is still writing. If the I/O thread waited for that client
    // to read, it would stop reading, the client's own send would block,
    // and both would wait forever. Meanwhile a second client must be served
    // normally.
    const Watchdog watchdog(std::chrono::seconds(60), "ClientThatWritesEverything");
    constexpr std::uint64_t kBurst = 200'000;  // ~4.8 MB of reports

    ServerConfig config;
    config.shards = shards;
    config.book = BookConfig{0, 1000, 64};
    config.max_sessions = 4;
    config.publisher.send_buffer_bytes = std::size_t{8} << 20;
    TinyServer server(config);
    server.start();
    server.go();

    const std::unique_ptr<TestClient> writer_client = connect(server, placement, 0, 4096);
    const std::unique_ptr<TestClient> other_client = connect(server, placement, 1);
    ASSERT_TRUE(writer_client && other_client);
    TestClient& writer = *writer_client;
    TestClient& other = *other_client;

    std::vector<Cancel> cancels(kBurst);
    for (std::uint64_t i = 0; i < kBurst; ++i) {
        cancels[i].coid = i + 1;  // unknown: each earns one Rejected
    }
    // The burst ends with a resting sell, so the other client's matching
    // buy fills only once the book has been through the whole burst: then
    // every one of the writer's reports exists, and most are stuck.
    NewLimit barrier;
    barrier.coid = kBurst + 1;
    barrier.side = kSideSell;
    barrier.price = 500;
    barrier.qty = 1;
    std::vector<std::byte> burst = encode_burst<Cancel>(cancels, 2);
    const std::vector<std::byte> tail = encode_burst<NewLimit>(
        std::span(&barrier, 1), static_cast<std::uint32_t>(kBurst + 2));
    burst.insert(burst.end(), tail.begin(), tail.end());
    std::thread write_all([&] { EXPECT_TRUE(writer.send_bytes(burst)); });

    // The other session gets each of its answers while the writer's
    // reports are stuck. (No ASSERT here: returning would leave write_all
    // running; if the server is stuck, the join below hangs and the
    // watchdog reports it.)
    for (std::uint64_t coid = 1; coid <= 1000; ++coid) {
        Cancel cancel;
        cancel.coid = coid;
        if (!other.send(cancel) || other.read(1).size() != 1) {
            ADD_FAILURE() << "no answer to the other client's request " << coid;
            break;
        }
    }
    write_all.join();
    NewLimit buy;
    buy.coid = 1001;
    buy.side = kSideBuy;
    buy.price = 500;
    buy.qty = 1;
    ASSERT_TRUE(other.send(buy));
    ASSERT_EQ(read_fills(other, 1), 1U) << "the barrier never traded";

    // Now the writer reads, slowly at first, and gets everything: the
    // Rejected for each cancel, then the barrier's Accepted and Fill.
    const std::uint64_t expected = kBurst + 2;
    std::uint64_t received = 0;
    while (received < expected) {
        const std::vector<Report> r = writer.read(1);
        if (r.empty()) {
            break;
        }
        ++received;
        if (received % 20'000 == 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    }
    EXPECT_EQ(received, expected);
    server.request_stop();
    server.join();

    const PublisherStats& stats = server.publisher_stats();
    EXPECT_EQ(stats.slow_consumer_drops, 0U);
    EXPECT_GT(stats.would_block, 0U) << "the writer's window never closed";
    EXPECT_GT(stats.writable_wakeups, 0U);
}

class NetDeadlock : public ShardedServerTest {};
INSTANTIATE_TEST_SUITE_P(Shards, NetDeadlock, kShardCounts, shard_count_name);

TEST_P(NetDeadlock, FullRingsBothWaysWithManyFillsPerCommand) {
    full_rings_both_ways(shards(), Placement::Anywhere);
}

TEST_P(NetDeadlock, ClientThatWritesEverythingBeforeReading) {
    client_that_writes_everything_before_reading(shards(), Placement::Anywhere);
}

TEST(NetDeadlockTwoShards, FullRingsInBothShardsWithMakersAndTakersApart) {
    full_rings_both_ways(2, Placement::Apart);
}

TEST(NetDeadlockTwoShards, WriterOnOneShardWhileTheOtherShardIsServed) {
    client_that_writes_everything_before_reading(2, Placement::Apart);
}

}  // namespace
}  // namespace tachyon::net::test
