#pragma once

// The order entry server: the book behind N I/O threads ("shards"), each
// owning its own sessions' sockets in both directions (io_loop.hpp), as a
// ShardedPipeline (pipeline.hpp).
//
//   clients --TCP--> shard 0 I/O thread --Command ring 0--> book
//   clients --TCP--> shard 1 I/O thread --Command ring 1-->  |
//   ...              (gateway:  read, decode)                 |
//   clients <--TCP-- (publisher: encode, send) <--Outbound ring i (owner)
//
// N + 1 threads. Until Phase 7 the gateway and the publisher had a thread
// each; they made system calls on the same sockets and slept on each
// other's socket lock (docs/profiling.md, bottleneck 1). Phase 7 put every
// socket on one I/O thread, which then spent ~90% of its time in the
// kernel at 64 connections. Shards split the sessions so that each socket
// still has exactly one thread, but the system calls run on N cores.
//
// Each shard has its own listener on the same port (SO_REUSEPORT): the
// kernel picks one per connection by a hash of its addresses and ports,
// with no regard for load, and never moves a connection afterwards. With
// one shard the option is not set and the server is the Phase 7 server.
//
// Connection numbers: shard s hands out [s * K, (s + 1) * K), K =
// connection_numbers / N, so the shard of an order id is a shift and mask
// of its number (ShardRouting) and each shard's resting-order counts and
// number reuse stay local to it (docs/network.md).
//
// Each shard gets the full max_sessions slots: the kernel's spread is
// uneven, and a split capacity would refuse connections while another shard
// had room. Each shard's publisher also keeps a shadow sized for every
// resting order, since any shard's sessions may hold all of them.
//
// Command rings: 512 slots each, not Phase 4's 4096. Phase 4 measured that
// at saturation the order-to-event latency is the command ring's depth
// divided by the book's drain rate, so a 4096-deep ring added ~256 us of
// queueing and no throughput. 512 bounds that queueing to ~34 us at 15M/s,
// and is still far more than the book needs to stay busy. The gateway's
// high- and low-water marks (GatewayConfig: 384 / 128) push back on clients
// through TCP before the ring is full, so an I/O thread rarely has to hold
// a command for room.
//
// The ring sizes are template parameters so tests can shrink them (the
// deadlock test runs 16-slot rings); Server is the production size.

#include "tachyon/net/gateway.hpp"
#include "tachyon/net/io_loop.hpp"
#include "tachyon/net/publisher.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/pipeline.hpp"

#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <stdexcept>

namespace tachyon::net {

struct ServerConfig {
    // The book's price band matches flowgen's default (tools/flowgen), so
    // the load client works against a default server. max_orders leaves
    // room for orders left resting by sessions that disconnected.
    BookConfig book{0, 4095, std::size_t{1} << 18};
    GatewayConfig gateway;      // for every shard; shards > 1 add reuse_port
    PublisherConfig publisher;  // its max_orders is taken from `book`
    std::size_t max_sessions = 64;  // per shard
    // Size of the connection-number space (shared_state.hpp), split evenly
    // across the shards. Tests shrink it to force number reuse; servers
    // keep the default. With more than one shard it must be a power of two
    // of at least `shards`.
    std::uint32_t connection_numbers = kMaxConnectionNumbers;
    // I/O threads: a power of two, 1 to kMaxShards. Two by default: at 64
    // connections they sustain 600K commands/s at a p50 of ~38 us where one
    // thread queues for hundreds of ms, and triple saturated throughput,
    // while one connection runs as fast as on one thread
    // (docs/optimizations.md, Phase 7b). One shard is the Phase 7 server.
    std::size_t shards = 2;
    // Logical CPU for each I/O thread and for the book, or -1 for unpinned.
    std::array<int, kMaxShards> io_cpus = {-1, -1, -1, -1, -1, -1, -1, -1};
    int book_cpu = -1;
};

template <std::size_t CommandCapacity = 512, std::size_t EventCapacity = 16384>
class BasicServer {
public:
    static constexpr std::size_t kCommandRing = CommandCapacity;
    static constexpr std::size_t kEventRing = EventCapacity;
    using Io = IoLoop<ReportPublisher>;
    using ServerPipeline = ShardedPipeline<Io, kCommandRing, kEventRing>;

    // Binds and listens on every shard (the port is known from here on)
    // and allocates everything: rings, book, session buffers, the
    // publishers' shadows. Throws on a bad config or a socket setup failure.
    explicit BasicServer(const ServerConfig& config)
        : routing_(routing(config)),
          shards_(make_shards(config)),
          ios_(io_pointers(shards_, config.shards)),
          pipeline_(pipeline_config(config, routing_), std::span(ios_.data(), config.shards)) {}

    // Stops and joins a server that is still running.
    ~BasicServer() {
        if (started_ && !joined_) {
            request_stop();
            go();
            join();
        }
    }

    BasicServer(const BasicServer&) = delete;
    BasicServer& operator=(const BasicServer&) = delete;
    BasicServer(BasicServer&&) = delete;
    BasicServer& operator=(BasicServer&&) = delete;

    // Every shard listens on this port.
    [[nodiscard]] std::uint16_t port() const noexcept { return shards_[0]->gateway.port(); }
    [[nodiscard]] std::size_t shards() const noexcept { return pipeline_.shards(); }
    // The shard that owns a connection number (a LogonAck's session id).
    [[nodiscard]] std::size_t shard_of_number(std::uint16_t number) const noexcept {
        return routing_.shard_of(internal_order_id(number, 0));
    }

    // Whether a connection number can be handed out again (its session
    // closed and none of its orders rest). From any thread: an acquire load
    // of the owning shard's flag (shared_state.hpp).
    [[nodiscard]] bool number_available(std::uint16_t number) const noexcept {
        return shards_[shard_of_number(number)]->shared.number_available(number).load(
            std::memory_order_acquire);
    }

    // Starts and pins the threads; they wait for go(). False if a pin failed.
    bool start() {
        started_ = true;
        return pipeline_.start();
    }
    // Lets the threads run: from here on the server does not allocate.
    void go() noexcept { pipeline_.go(); }
    // From any thread. The I/O threads stop reading; everything already
    // read is matched and published before the threads exit.
    void request_stop() noexcept {
        for (std::size_t s = 0; s < shards(); ++s) {
            shards_[s]->io.request_stop();
        }
    }
    void join() {
        pipeline_.join();
        joined_ = true;
        for (std::size_t s = 0; s < shards(); ++s) {
            gateway_totals_ += shards_[s]->gateway.stats();
            publisher_totals_ += shards_[s]->publisher.stats();
            io_totals_ += shards_[s]->io.stats();
        }
    }

    // After join() only. Without an argument: totals over every shard.
    [[nodiscard]] const GatewayStats& gateway_stats() const noexcept { return gateway_totals_; }
    [[nodiscard]] const PublisherStats& publisher_stats() const noexcept {
        return publisher_totals_;
    }
    [[nodiscard]] const IoLoopStats& io_stats() const noexcept { return io_totals_; }
    [[nodiscard]] const PipelineStats& pipeline_stats() const noexcept {
        return pipeline_.stats().book;
    }
    [[nodiscard]] const ShardedStats& sharded_stats() const noexcept { return pipeline_.stats(); }
    [[nodiscard]] const GatewayStats& gateway_stats(std::size_t shard) const noexcept {
        return shards_[shard]->gateway.stats();
    }
    [[nodiscard]] const PublisherStats& publisher_stats(std::size_t shard) const noexcept {
        return shards_[shard]->publisher.stats();
    }
    [[nodiscard]] const IoLoopStats& io_stats(std::size_t shard) const noexcept {
        return shards_[shard]->io.stats();
    }
    [[nodiscard]] const ReportPublisher& publisher(std::size_t shard = 0) const noexcept {
        return shards_[shard]->publisher;
    }

private:
    // Everything one I/O thread owns.
    struct Shard {
        Shard(const ServerConfig& config, std::size_t index, std::uint16_t port)
            : shared(config.max_sessions, config.connection_numbers,
                     static_cast<std::uint32_t>(index * numbers_per_shard(config)),
                     numbers_per_shard(config)),
              gateway(gateway_config(config, port), shared),
              publisher(publisher_config(config), shared),
              io(gateway, publisher) {}

        SharedSessionState shared;
        TcpGateway gateway;
        ReportPublisher publisher;
        Io io;
    };
    using Shards = std::array<std::unique_ptr<Shard>, kMaxShards>;

    static std::uint32_t numbers_per_shard(const ServerConfig& config) noexcept {
        return config.connection_numbers / static_cast<std::uint32_t>(config.shards);
    }
    // Checks the shard count and number space (setup only).
    static ShardRouting routing(const ServerConfig& config) {
        (void)ShardRouting::make(config.shards, kNumberShift);  // throws for a bad count
        if (config.shards == 1) {
            return ShardRouting::make(1, kNumberShift);  // mask 0: always shard 0
        }
        const std::uint32_t numbers = config.connection_numbers;
        if (!std::has_single_bit(numbers) || numbers < config.shards) {
            throw std::invalid_argument(
                "ServerConfig: with several shards, connection_numbers must be a power of two "
                "of at least shards");
        }
        // Shard s owns numbers [s * K, (s + 1) * K) with K a power of two,
        // so the shard is the number's top log2(N) bits.
        const auto per_shard = static_cast<unsigned>(std::countr_zero(numbers_per_shard(config)));
        return ShardRouting::make(config.shards, kNumberShift + per_shard);
    }
    static Shards make_shards(const ServerConfig& config) {
        Shards shards;
        // Shard 0 binds the configured port (0: an ephemeral one); the
        // others then join that port.
        shards[0] = std::make_unique<Shard>(config, 0, config.gateway.port);
        const std::uint16_t port = shards[0]->gateway.port();
        for (std::size_t s = 1; s < config.shards; ++s) {
            shards[s] = std::make_unique<Shard>(config, s, port);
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
    static GatewayConfig gateway_config(const ServerConfig& config, std::uint16_t port) {
        GatewayConfig c = config.gateway;
        c.port = port;
        c.reuse_port = config.shards > 1;
        return c;
    }
    static PublisherConfig publisher_config(const ServerConfig& config) {
        PublisherConfig c = config.publisher;
        c.max_orders = config.book.max_orders;
        return c;
    }
    static ShardedConfig pipeline_config(const ServerConfig& config, ShardRouting routing) {
        ShardedConfig c;
        c.book = config.book;
        c.routing = routing;
        c.io_cpus = config.io_cpus;
        c.book_cpu = config.book_cpu;
        return c;
    }

    ShardRouting routing_;
    Shards shards_;
    std::array<Io*, kMaxShards> ios_;
    ServerPipeline pipeline_;
    GatewayStats gateway_totals_;
    PublisherStats publisher_totals_;
    IoLoopStats io_totals_;
    bool started_ = false;
    bool joined_ = false;
};

using Server = BasicServer<>;

}  // namespace tachyon::net
