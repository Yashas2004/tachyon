// Flow control at both ends of the server:
//
//   - outbound: a client that stops reading is disconnected (slow-consumer
//     policy, publisher.hpp), and other sessions are unaffected;
//   - inbound: when the command ring backs up, the gateway stops reading
//     (high/low-water marks, gateway.hpp) instead of spinning on a full
//     ring, and nothing is lost or reordered.

#include "tachyon/net/gateway.hpp"
#include "tachyon/net/io_loop.hpp"
#include "tachyon/net/publisher.hpp"
#include "tachyon/net/server.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/pipeline.hpp"

#include "net_shards.hpp"
#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <span>
#include <thread>
#include <vector>

namespace tachyon::net::test {
namespace {

class NetFlowControl : public ShardedServerTest {};
INSTANTIATE_TEST_SUITE_P(Shards, NetFlowControl, kShardCounts, shard_count_name);

TEST_P(NetFlowControl, ClientThatStopsReadingIsDisconnectedAndOthersCarryOn) {
    ServerConfig config;
    config.shards = shards();
    config.book = BookConfig{0, 1000, 64};
    config.max_sessions = 4;
    config.publisher.send_buffer_bytes = 16 * 1024;
    Server server(config);
    server.start();
    server.go();

    TestClient fast(server.port());
    TestClient slow(server.port(), 4096);  // small receive window
    ASSERT_TRUE(try_logon(fast).has_value());
    ASSERT_TRUE(try_logon(slow).has_value());

    // `slow` keeps sending and never reads: each Cancel of an unknown id
    // earns a 24-byte Rejected. Once its socket buffers and then the
    // publisher's send buffer are full, the publisher drops it; its next
    // sends fail.
    std::atomic<std::uint64_t> slow_sent{0};
    std::thread flood([&] {
        Cancel cancel;
        cancel.coid = 1;
        for (std::uint64_t i = 0; i < 2'000'000; ++i) {
            if (!slow.send(cancel)) {
                return;
            }
            slow_sent.store(i + 1, std::memory_order_relaxed);
        }
    });

    // Meanwhile `fast` gets every one of its reports, in order.
    constexpr std::uint64_t kFast = 2000;
    std::uint64_t in_order = 0;
    for (std::uint64_t coid = 1; coid <= kFast; ++coid) {
        Cancel cancel;
        cancel.coid = coid;
        ASSERT_TRUE(fast.send(cancel));
        const std::vector<Report> r = fast.read(1);
        ASSERT_EQ(r.size(), 1U);
        if (r[0].type == MsgType::Rejected && r[0].as<Rejected>().coid == coid) {
            ++in_order;
        }
    }
    EXPECT_EQ(in_order, kFast);

    flood.join();
    // Measured: ~80K requests (~1.9 MB of reports, nearly all of it held in
    // the two kernel socket buffers) before the drop.
    EXPECT_LT(slow_sent.load(), 2'000'000U) << "never disconnected";
    server.request_stop();
    server.join();
    EXPECT_EQ(server.publisher_stats().slow_consumer_drops, 1U);
}

TEST_P(NetFlowControl, ReaderThatFallsBehindIsResumedByEpollout) {
    // A client writes a whole burst before reading anything, through a 4 KB
    // receive window: its reports back up, the server's send() hits EAGAIN,
    // and the session waits for EPOLLOUT instead of being retried. The send
    // buffer holds every report, so nothing is dropped: once the client
    // reads, each EPOLLOUT edge resumes the session until all have arrived.
    ServerConfig config;
    config.shards = shards();
    config.book = BookConfig{0, 1000, 64};
    config.max_sessions = 2;
    config.publisher.send_buffer_bytes = std::size_t{8} << 20;
    Server server(config);
    server.start();
    server.go();

    TestClient client(server.port(), 4096);
    ASSERT_TRUE(try_logon(client).has_value());
    // ~4.8 MB of Rejected reports: well past the ~2 MB the two kernel
    // socket buffers absorb here (see the test above), so the rest has to
    // wait in the publisher's buffer.
    constexpr std::uint64_t kBurst = 200'000;
    std::vector<std::byte> burst(kBurst * sizeof(Cancel));
    for (std::uint64_t coid = 1; coid <= kBurst; ++coid) {
        Cancel cancel;
        cancel.coid = coid;
        stamp_header(cancel, static_cast<std::uint32_t>(coid + 1));  // Logon was 1
        (void)write_message(cancel, std::span(burst).subspan((coid - 1) * sizeof(Cancel)));
    }
    ASSERT_TRUE(client.send_bytes(burst));
    // Let the reports pile up against the closed window.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::uint64_t in_order = 0;
    std::uint64_t received = 0;
    while (received < kBurst) {
        const std::vector<Report> r = client.read(1);
        if (r.empty()) {
            break;
        }
        ++received;
        if (r[0].type == MsgType::Rejected && r[0].as<Rejected>().coid == received) {
            ++in_order;
        }
    }
    server.request_stop();
    server.join();

    EXPECT_EQ(received, kBurst);
    EXPECT_EQ(in_order, kBurst);
    const PublisherStats& stats = server.publisher_stats();
    EXPECT_EQ(stats.slow_consumer_drops, 0U);
    EXPECT_GT(stats.would_block, 0U) << "the window never closed: the test proves nothing";
    EXPECT_GT(stats.writable_wakeups, 0U);
    // Each EAGAIN is followed by at most one wakeup before the next send:
    // no blind retries in between.
    EXPECT_LE(stats.writable_wakeups, stats.would_block + 1);
}

// The real publisher behind a deliberate delay per message, so the book
// outruns it: the event ring fills, the book stalls, the command ring fills
// behind it, and the gateway has to hold off. 10 us per message keeps the
// publisher the bottleneck by a wide margin even under TSan, where every
// other stage is slowed too. The delay runs on the I/O thread, between
// reads, exactly where the real publisher's encoding and sends run.
class SlowPublisher {
public:
    SlowPublisher(const PublisherConfig& config, SharedSessionState& shared)
        : publisher_(config, shared) {}

    void on_message(const Outbound& message) noexcept {
        const auto until = std::chrono::steady_clock::now() + std::chrono::microseconds(10);
        while (std::chrono::steady_clock::now() < until) {
        }
        publisher_.on_message(message);
    }
    void on_batch_end() noexcept { publisher_.on_batch_end(); }
    void on_writable(std::uint32_t slot) noexcept { publisher_.on_writable(slot); }

private:
    ReportPublisher publisher_;
};

TEST_P(NetFlowControl, BackedUpRingPausesTheGatewayWithoutLossOrReordering) {
    constexpr std::size_t kMaxOrders = 64;
    HarnessConfig config;
    config.shards = shards();
    config.gateway.high_water = 48;  // of a 64-slot command ring
    config.gateway.low_water = 16;
    config.book = BookConfig{0, 1000, kMaxOrders};
    // The slow publisher now runs on the same thread as the reads, so the
    // command ring backs up only if an iteration reads more commands than
    // the loop drains events: with one event per Cancel and the default
    // budgets (256 events drained, 64 commands read) the reads are the
    // slower side and the ring never fills. Draining at most 16 events per
    // iteration against 64 reads makes the backlog structural, as a book
    // slower than the reads would.
    config.io.event_budget = 16;
    PublisherConfig publisher_config;
    publisher_config.max_orders = kMaxOrders;
    publisher_config.send_buffer_bytes = std::size_t{1} << 20;
    ShardedHarness<SlowPublisher, 64, 64> harness(config, [&](SharedSessionState& shared) {
        return SlowPublisher(publisher_config, shared);
    });
    harness.start();

    TestClient client(harness.port());
    ASSERT_TRUE(try_logon(client).has_value());

    // A burst, encoded up front and written in one go from another thread
    // while this one reads. One large write lands in the gateway's socket
    // at once, so the gateway decodes at its own speed rather than the
    // client's: sent as one small send() per request, a client slowed by a
    // sanitizer could fail to outpace the publisher and never fill the ring.
    constexpr std::uint64_t kBurst = 5'000;
    std::vector<std::byte> burst(kBurst * sizeof(Cancel));
    for (std::uint64_t coid = 1; coid <= kBurst; ++coid) {
        Cancel cancel;
        cancel.coid = coid;
        stamp_header(cancel, static_cast<std::uint32_t>(coid + 1));  // Logon was 1
        (void)write_message(cancel, std::span(burst).subspan((coid - 1) * sizeof(Cancel)));
    }
    std::atomic<bool> sent{false};
    std::thread sender([&] { sent.store(client.send_bytes(burst)); });
    std::uint64_t in_order = 0;
    std::uint64_t received = 0;
    while (received < kBurst) {
        const std::vector<Report> r = client.read(1);
        if (r.empty()) {
            break;
        }
        ++received;
        if (r[0].type == MsgType::Rejected && r[0].as<Rejected>().coid == received) {
            ++in_order;
        }
    }
    sender.join();
    harness.stop();

    EXPECT_TRUE(sent.load());
    EXPECT_EQ(received, kBurst);
    EXPECT_EQ(in_order, kBurst);
    GatewayStats gateway;
    IoLoopStats io;
    for (std::size_t s = 0; s < harness.shards(); ++s) {
        gateway += harness.shard(s).gateway.stats();
        io += harness.shard(s).io.stats();
    }
    EXPECT_GT(gateway.pauses, 0U);
    EXPECT_GT(gateway.paused_ns, 0U);
    // The marks kept the gateway off a full ring: no command ever had to
    // be held for room.
    EXPECT_EQ(io.held, 0U);
}

}  // namespace
}  // namespace tachyon::net::test
