// Smoke test of the assembled server: a client logs on, trades with
// another, and the counters add up after a clean stop.

#include "tachyon/net/server.hpp"

#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <cstdint>
#include <stdexcept>
#include <vector>

namespace tachyon::net::test {
namespace {

ServerConfig small_config() {
    ServerConfig config;
    config.book = BookConfig{0, 1000, 64};
    config.max_sessions = 4;
    return config;
}

TEST(ServerTest, ClientsTradeAndTheServerStopsCleanly) {
    Server server(small_config());
    ASSERT_NE(server.port(), 0);
    server.start();
    server.go();
    {
        TestClient seller(server.port());
        TestClient buyer(server.port());
        ASSERT_TRUE(seller.logon());
        ASSERT_EQ(seller.read(1).size(), 1U);  // LogonAck
        ASSERT_TRUE(buyer.logon());
        ASSERT_EQ(buyer.read(1).size(), 1U);

        NewLimit sell;
        sell.coid = 1;
        sell.side = kSideSell;
        sell.price = 100;
        sell.qty = 5;
        ASSERT_TRUE(seller.send(sell));
        ASSERT_EQ(seller.read(1).size(), 1U);  // Accepted
        NewMarket buy;
        buy.coid = 1;
        buy.side = kSideBuy;
        buy.qty = 5;
        ASSERT_TRUE(buyer.send(buy));

        const std::vector<Report> b = buyer.read(2);
        ASSERT_EQ(b.size(), 2U);
        EXPECT_EQ(b[0].type, MsgType::Accepted);
        EXPECT_EQ(b[1].type, MsgType::Fill);
        const std::vector<Report> s = seller.read(1);
        ASSERT_EQ(s.size(), 1U);
        EXPECT_EQ(s[0].type, MsgType::Fill);
    }
    server.request_stop();
    server.join();

    EXPECT_EQ(server.gateway_stats().logons, 2U);
    EXPECT_EQ(server.gateway_stats().commands, 2U);
    EXPECT_EQ(server.pipeline_stats().commands, 2U);
    // 2 LogonAcks, 2 Accepted, 2 Fills.
    EXPECT_EQ(server.publisher_stats().reports, 6U);
    EXPECT_EQ(server.publisher_stats().slow_consumer_drops, 0U);

    // Read diagnostics: every byte sent was received, and each recv() that
    // returned data is in exactly one size bucket. (Some recv() calls may
    // have seen the clients' EOF, which is neither data nor empty.)
    const GatewayStats& g = server.gateway_stats();
    EXPECT_EQ(g.recv_bytes, 2 * sizeof(Logon) + sizeof(NewLimit) + sizeof(NewMarket));
    std::uint64_t sized = 0;
    for (const std::uint64_t calls : g.recv_size_log2) {
        sized += calls;
    }
    EXPECT_GE(sized, 1U);
    EXPECT_LE(sized + g.recv_empty, g.recv_calls);
    EXPECT_GE(g.epoll_ready, 2U) << "at least one readiness event per session";
    EXPECT_GE(g.epoll_waits, 1U);
}

TEST(ServerTest, StopsWithSessionsStillOpen) {
    Server server(small_config());
    server.start();
    server.go();
    TestClient client(server.port());
    ASSERT_TRUE(client.logon());
    ASSERT_EQ(client.read(1).size(), 1U);
    server.request_stop();
    server.join();
    // The stop did not wait for the client to log out; the still-open
    // session's socket is closed when the server is destroyed.
    EXPECT_EQ(server.publisher_stats().sessions_opened, 1U);
}

TEST(ServerTest, DestructorStopsARunningServer) {
    std::uint16_t port = 0;
    {
        Server server(small_config());
        port = server.port();
        server.start();
        server.go();
    }
    // The listener is gone: a new connection is refused.
    TestClient client(port);
    EXPECT_FALSE(client.connected());
}

TEST(ServerTest, ShardCountAndNumberSpaceAreChecked) {
    ServerConfig config;
    config.max_sessions = 2;
    config.book = BookConfig{0, 1000, 64};
    config.shards = 3;  // not a power of two
    EXPECT_THROW(Server{config}, std::invalid_argument);
    config.shards = 16;  // more than kMaxShards
    EXPECT_THROW(Server{config}, std::invalid_argument);
    config.shards = 0;
    EXPECT_THROW(Server{config}, std::invalid_argument);
    config.shards = 2;
    config.connection_numbers = 6;  // not a power of two: no shift and mask
    EXPECT_THROW(Server{config}, std::invalid_argument);
    config.shards = 4;
    config.connection_numbers = 2;  // fewer numbers than shards
    EXPECT_THROW(Server{config}, std::invalid_argument);
}

TEST(ServerTest, ShardsSplitTheNumbersAndShareOnePort) {
    ServerConfig config;
    config.max_sessions = 2;
    config.book = BookConfig{0, 1000, 64};
    config.shards = 4;
    config.connection_numbers = 16;  // 4 per shard
    const Server server(config);
    EXPECT_EQ(server.shards(), 4U);
    EXPECT_NE(server.port(), 0U);
    for (std::uint16_t number = 0; number < 16; ++number) {
        EXPECT_EQ(server.shard_of_number(number), number / 4U) << number;
    }
}

}  // namespace
}  // namespace tachyon::net::test
