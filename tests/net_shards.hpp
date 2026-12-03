#pragma once

// Runs the server's tests with one I/O shard (the Phase 7 server) and with
// two (server.hpp). Server-level tests derive their fixture from
// ShardedServerTest and set ServerConfig::shards from it; tests that put
// their own handler behind the gateways build the same shape from its
// parts with ShardedHarness.

#include "tachyon/net/control.hpp"
#include "tachyon/net/gateway.hpp"
#include "tachyon/net/io_loop.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/pipeline.hpp"

#include "net_test_client.hpp"

#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>

namespace tachyon::net::test {

// For INSTANTIATE_TEST_SUITE_P(Shards, Suite, kShardCounts, shard_count_name).
inline const auto kShardCounts = ::testing::Values(std::size_t{1}, std::size_t{2});

inline std::string shard_count_name(const ::testing::TestParamInfo<std::size_t>& info) {
    if (info.param == 1) {
        return "OneShard";
    }
    if (info.param == 2) {
        return "TwoShards";
    }
    return std::to_string(info.param) + "Shards";
}

class ShardedServerTest : public ::testing::TestWithParam<std::size_t> {
protected:
    [[nodiscard]] std::size_t shards() const { return GetParam(); }
};

// A logged-on client on a chosen shard of a running server. The kernel's
// SO_REUSEPORT hash decides where a connection lands, so this opens
// connections until one does (the LogonAck's session id is the connection
// number, which names the shard); the others log out at once. A refused
// logon (a number not yet released) is retried too. Empty after 400 tries.
struct ShardClient {
    std::unique_ptr<TestClient> client;
    std::uint16_t number = 0;
};

template <typename Server>
ShardClient logon_on_shard(const Server& server, std::size_t shard, int receive_buffer = 0) {
    for (int attempt = 0; attempt < 400; ++attempt) {
        auto client = std::make_unique<TestClient>(server.port(), receive_buffer);
        const std::optional<std::uint16_t> number = try_logon(*client);
        if (!number) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
        }
        if (server.shard_of_number(*number) == shard) {
            return ShardClient{std::move(client), *number};
        }
        (void)client->send(Logout{});
        (void)client->wait_for_close();
    }
    ADD_FAILURE() << "no connection landed on shard " << shard;
    return {};
}

// The routing BasicServer uses (server.hpp), written out again here so the
// tests check it rather than share it: shard s owns connection numbers
// [s * K, (s + 1) * K), K = numbers / shards.
inline ShardRouting test_routing(std::size_t shards, std::uint32_t numbers) {
    if (shards == 1) {
        return ShardRouting::make(1, kNumberShift);
    }
    const auto per_shard = static_cast<std::uint32_t>(numbers / shards);
    return ShardRouting::make(shards,
                              kNumberShift + static_cast<unsigned>(std::countr_zero(per_shard)));
}

struct HarnessConfig {
    std::size_t shards = 1;
    std::size_t max_sessions = 4;     // per shard
    std::uint32_t connection_numbers = 8;
    GatewayConfig gateway;
    IoLoopConfig io;
    BookConfig book{0, 1000, 64};
};

// N shards of {SharedSessionState, TcpGateway, Handler, IoLoop} on a
// ShardedPipeline, listening on one port: BasicServer with a test's own
// handler. `make(shared)` returns each shard's Handler by value (built in
// place, so the Handler need not be movable).
template <typename Handler, std::size_t CommandCapacity, std::size_t EventCapacity>
class ShardedHarness {
public:
    using Io = IoLoop<Handler>;

    struct Shard {
        template <typename Make>
        Shard(const HarnessConfig& config, std::size_t index, std::uint16_t port, Make& make)
            : shared(config.max_sessions, config.connection_numbers,
                     static_cast<std::uint32_t>(index * numbers_per_shard(config)),
                     numbers_per_shard(config)),
              gateway(gateway_config(config, port), shared),
              handler(make(shared)),
              io(gateway, handler, config.io) {}

        SharedSessionState shared;
        TcpGateway gateway;
        Handler handler;
        Io io;
    };

    template <typename Make>
    ShardedHarness(const HarnessConfig& config, Make make)
        : routing_(test_routing(config.shards, config.connection_numbers)),
          shards_(make_shards(config, make)),
          ios_(io_pointers(shards_, config.shards)),
          pipeline_(pipeline_config(config, routing_), std::span(ios_.data(), config.shards)) {}

    ~ShardedHarness() {
        if (started_ && !stopped_) {
            stop();
        }
    }

    ShardedHarness(const ShardedHarness&) = delete;
    ShardedHarness& operator=(const ShardedHarness&) = delete;
    ShardedHarness(ShardedHarness&&) = delete;
    ShardedHarness& operator=(ShardedHarness&&) = delete;

    bool start() {
        started_ = true;
        const bool pinned = pipeline_.start();
        pipeline_.go();
        return pinned;
    }
    // Stops every I/O thread and joins.
    void stop() {
        for (std::size_t s = 0; s < shards(); ++s) {
            shards_[s]->io.request_stop();
        }
        pipeline_.join();
        stopped_ = true;
    }

    [[nodiscard]] std::uint16_t port() const noexcept { return shards_[0]->gateway.port(); }
    [[nodiscard]] std::size_t shards() const noexcept { return pipeline_.shards(); }
    [[nodiscard]] Shard& shard(std::size_t s) noexcept { return *shards_[s]; }
    [[nodiscard]] Shard& shard_of_number(std::uint16_t number) noexcept {
        return *shards_[routing_.shard_of(internal_order_id(number, 0))];
    }
    // After stop().
    [[nodiscard]] const ShardedStats& stats() const noexcept { return pipeline_.stats(); }

private:
    using Shards = std::array<std::unique_ptr<Shard>, kMaxShards>;

    static std::uint32_t numbers_per_shard(const HarnessConfig& config) noexcept {
        return config.connection_numbers / static_cast<std::uint32_t>(config.shards);
    }
    static GatewayConfig gateway_config(const HarnessConfig& config, std::uint16_t port) {
        GatewayConfig c = config.gateway;
        c.port = port;
        c.reuse_port = config.shards > 1;
        return c;
    }
    template <typename Make>
    static Shards make_shards(const HarnessConfig& config, Make& make) {
        Shards shards;
        shards[0] = std::make_unique<Shard>(config, 0, config.gateway.port, make);
        const std::uint16_t port = shards[0]->gateway.port();
        for (std::size_t s = 1; s < config.shards; ++s) {
            shards[s] = std::make_unique<Shard>(config, s, port, make);
        }
        return shards;
    }
    static std::array<Io*, kMaxShards> io_pointers(const Shards& shards, std::size_t count) {
        std::array<Io*, kMaxShards> ios{};
        for (std::size_t s = 0; s < count; ++s) {
            ios[s] = &shards[s]->io;
        }
        return ios;
    }
    static ShardedConfig pipeline_config(const HarnessConfig& config, ShardRouting routing) {
        ShardedConfig c;
        c.book = config.book;
        c.routing = routing;
        return c;
    }

    ShardRouting routing_;
    Shards shards_;
    std::array<Io*, kMaxShards> ios_;
    ShardedPipeline<Io, CommandCapacity, EventCapacity> pipeline_;
    bool started_ = false;
    bool stopped_ = false;
};

}  // namespace tachyon::net::test
