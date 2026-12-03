// Short end-to-end cases on the assembled server over loopback: a session
// that sends garbage, and connection-number reuse with an orphaned order.

#include "tachyon/net/server.hpp"

#include "net_shards.hpp"
#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <memory>
#include <optional>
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

class NetIntegration : public ShardedServerTest {};
INSTANTIATE_TEST_SUITE_P(Shards, NetIntegration, kShardCounts, shard_count_name);

TEST_P(NetIntegration, MalformedFrameDropsOnlyThatSession) {
    ServerConfig config;
    config.shards = shards();
    config.book = BookConfig{0, 1000, 64};
    config.max_sessions = 4;
    Server server(config);
    server.start();
    server.go();

    TestClient good(server.port());
    TestClient bad(server.port());
    ASSERT_TRUE(try_logon(good).has_value());
    ASSERT_TRUE(try_logon(bad).has_value());
    ASSERT_TRUE(bad.send(limit(1, kSideSell, 500, 10)));
    ASSERT_EQ(bad.read(1).size(), 1U);  // Accepted: it rests

    // A header claiming a NewLimit of the wrong length.
    std::array<std::byte, 8> garbage{};
    garbage[0] = std::byte{7};
    garbage[2] = std::byte{static_cast<std::uint8_t>(MsgType::NewLimit)};
    garbage[3] = std::byte{kProtocolVersion};
    ASSERT_TRUE(bad.send_bytes(garbage));
    EXPECT_TRUE(bad.wait_for_close());

    // The other session trades on, against the dropped session's order.
    ASSERT_TRUE(good.send(limit(1, kSideBuy, 500, 4)));
    const std::vector<Report> r = good.read(2);
    ASSERT_EQ(r.size(), 2U);
    EXPECT_EQ(r[0].type, MsgType::Accepted);
    EXPECT_EQ(r[1].type, MsgType::Fill);

    server.request_stop();
    server.join();
    EXPECT_EQ(server.gateway_stats().closed_malformed, 1U);
    EXPECT_EQ(server.publisher_stats().dropped, 1U);  // the maker fill to `bad`
}

// Logs on, retrying while the server refuses: a number another session just
// released reaches the gateway a moment after that client saw its close.
std::optional<std::uint16_t> logon_retrying(std::uint16_t port,
                                            std::unique_ptr<TestClient>& client) {
    for (int attempt = 0; attempt < 200; ++attempt) {
        client = std::make_unique<TestClient>(port);
        if (const std::optional<std::uint16_t> number = try_logon(*client)) {
            return number;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return std::nullopt;
}

void logout(std::unique_ptr<TestClient>& client) {
    EXPECT_TRUE(client->send(Logout{}));
    EXPECT_TRUE(client->wait_for_close());
    client.reset();
}

// Approval fix 1. With only 4 connection numbers, sessions cycle through
// them quickly; a number whose closed session left an order resting must
// not come round again until that order is gone, or the new session would
// own (could cancel, and would be sent fills for) the old one's order.
TEST_P(NetIntegration, NumberWithAnOrphanedOrderIsNotReusedUntilTheOrderIsGone) {
    ServerConfig config;
    config.shards = shards();  // two shards: numbers {0, 1} and {2, 3}
    config.book = BookConfig{0, 1000, 64};
    config.max_sessions = 8;  // more slots than numbers: refusals are about numbers
    config.connection_numbers = 4;
    Server server(config);
    server.start();
    server.go();
    const std::uint16_t port = server.port();

    // A rests an order and leaves.
    std::unique_ptr<TestClient> a;
    const std::optional<std::uint16_t> orphan = logon_retrying(port, a);
    ASSERT_TRUE(orphan.has_value());
    ASSERT_TRUE(a->send(limit(1, kSideSell, 700, 5)));
    ASSERT_EQ(a->read(1).size(), 1U);
    logout(a);

    // Cycle sessions through the number space, several times round.
    for (int i = 0; i < 12; ++i) {
        std::unique_ptr<TestClient> c;
        const std::optional<std::uint16_t> number = logon_retrying(port, c);
        ASSERT_TRUE(number.has_value());
        EXPECT_NE(*number, *orphan) << "cycle " << i;
        logout(c);
    }

    // With the other three numbers held, a fourth session is refused.
    std::array<std::unique_ptr<TestClient>, 3> held;
    for (auto& c : held) {
        const std::optional<std::uint16_t> number = logon_retrying(port, c);
        ASSERT_TRUE(number.has_value());
        EXPECT_NE(*number, *orphan);
    }
    {
        TestClient refused(port);
        EXPECT_FALSE(try_logon(refused).has_value());
        EXPECT_TRUE(refused.closed_by_peer());
    }

    // One of them takes the orphaned order out of the book...
    ASSERT_TRUE(held[0]->send(limit(1, kSideBuy, 700, 5)));
    ASSERT_EQ(held[0]->read(2).size(), 2U);  // Accepted, Fill
    for (auto& c : held) {
        logout(c);
    }

    // ...and the number comes round again. With two shards a session lands
    // on the orphan's shard only when the kernel's hash says so, about one
    // try in two, and that shard alternates between its two numbers: 32
    // tries make a miss vanishingly unlikely.
    bool reused = false;
    for (int i = 0; i < 32 && !reused; ++i) {
        std::unique_ptr<TestClient> c;
        const std::optional<std::uint16_t> number = logon_retrying(port, c);
        ASSERT_TRUE(number.has_value());
        reused = *number == *orphan;
        logout(c);
    }
    EXPECT_TRUE(reused);

    server.request_stop();
    server.join();
    EXPECT_GE(server.gateway_stats().refused_no_number, 1U);
    EXPECT_EQ(server.gateway_stats().refused_no_slot, 0U);
}

}  // namespace
}  // namespace tachyon::net::test
