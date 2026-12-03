#pragma once

// The order entry server: the book behind one I/O thread that owns every
// socket (io_loop.hpp), as a two-thread DuplexPipeline (pipeline.hpp).
//
//   clients --TCP--> I/O thread --Command ring (512)--> book
//                    (gateway:  read, decode)              |
//   clients <--TCP-- (publisher: encode, send) <--Outbound ring
//
// Two threads: I/O (epoll, recv and decode, encode and send) and book
// (matching). Until Phase 7 the gateway and the publisher had a thread
// each; they made system calls on the same sockets and slept on each
// other's socket lock (docs/profiling.md, bottleneck 1). The engine
// underneath knows nothing about TCP.
//
// Command ring: 512 slots, not Phase 4's 4096. Phase 4 measured that at
// saturation the order-to-event latency is the command ring's depth divided
// by the book's drain rate, so a 4096-deep ring added ~256 us of queueing
// and no throughput. 512 bounds that queueing to ~34 us at 15M/s, and is
// still far more than the book needs to stay busy. The gateway's high- and
// low-water marks (GatewayConfig: 384 / 128) push back on clients through
// TCP before the ring is full, so the I/O thread rarely has to hold a
// command for room.
//
// The ring sizes are template parameters so tests can shrink them (the
// deadlock test runs 16-slot rings); Server is the production size.

#include "tachyon/net/gateway.hpp"
#include "tachyon/net/io_loop.hpp"
#include "tachyon/net/publisher.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/pipeline.hpp"

#include <cstddef>
#include <cstdint>

namespace tachyon::net {

struct ServerConfig {
    // The book's price band matches flowgen's default (tools/flowgen), so
    // the load client works against a default server. max_orders leaves
    // room for orders left resting by sessions that disconnected.
    BookConfig book{0, 4095, std::size_t{1} << 18};
    GatewayConfig gateway;
    PublisherConfig publisher;  // its max_orders is taken from `book`
    std::size_t max_sessions = 64;
    // Size of the connection-number space (shared_state.hpp). Tests shrink
    // it to force number reuse; servers keep the default.
    std::uint32_t connection_numbers = kMaxConnectionNumbers;
    // Logical CPU for each thread, or -1 for unpinned.
    int io_cpu = -1;
    int book_cpu = -1;
};

template <std::size_t CommandCapacity = 512, std::size_t EventCapacity = 16384>
class BasicServer {
public:
    static constexpr std::size_t kCommandRing = CommandCapacity;
    static constexpr std::size_t kEventRing = EventCapacity;
    using Io = IoLoop<ReportPublisher>;
    using ServerPipeline = DuplexPipeline<Io, kCommandRing, kEventRing>;

    // Binds and listens (the port is known from here on) and allocates
    // everything: rings, book, session buffers, the publisher's shadow.
    // Throws on a bad config or a socket setup failure.
    explicit BasicServer(const ServerConfig& config)
        : shared_(config.max_sessions, config.connection_numbers),
          gateway_(config.gateway, shared_),
          publisher_(publisher_config(config), shared_),
          io_(gateway_, publisher_),
          pipeline_(pipeline_config(config), io_) {}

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

    [[nodiscard]] std::uint16_t port() const noexcept { return gateway_.port(); }

    // Starts and pins the threads; they wait for go(). False if a pin failed.
    bool start() {
        started_ = true;
        return pipeline_.start();
    }
    // Lets the threads run: from here on the server does not allocate.
    void go() noexcept { pipeline_.go(); }
    // From any thread. The I/O thread stops reading; everything already
    // read is matched and published before the threads exit.
    void request_stop() noexcept { io_.request_stop(); }
    void join() {
        pipeline_.join();
        joined_ = true;
    }

    // After join() only.
    [[nodiscard]] const GatewayStats& gateway_stats() const noexcept { return gateway_.stats(); }
    [[nodiscard]] const PublisherStats& publisher_stats() const noexcept {
        return publisher_.stats();
    }
    [[nodiscard]] const IoLoopStats& io_stats() const noexcept { return io_.stats(); }
    [[nodiscard]] const PipelineStats& pipeline_stats() const noexcept {
        return pipeline_.stats();
    }
    [[nodiscard]] const ReportPublisher& publisher() const noexcept { return publisher_; }

private:
    static PublisherConfig publisher_config(const ServerConfig& config) {
        PublisherConfig c = config.publisher;
        c.max_orders = config.book.max_orders;
        return c;
    }
    static DuplexConfig pipeline_config(const ServerConfig& config) {
        DuplexConfig c;
        c.book = config.book;
        c.io_cpu = config.io_cpu;
        c.book_cpu = config.book_cpu;
        return c;
    }

    SharedSessionState shared_;
    TcpGateway gateway_;
    ReportPublisher publisher_;
    Io io_;
    ServerPipeline pipeline_;
    bool started_ = false;
    bool joined_ = false;
};

using Server = BasicServer<>;

}  // namespace tachyon::net
