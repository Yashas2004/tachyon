// tachyon_server: the order entry server (net/include/tachyon/net/server.hpp).
//
//   tachyon_server [--port P] [--any-address] [--sessions N] [--max-orders N]
//                  [--shards N] [--pin | --cpus IO0,...,IO(N-1),BOOK]
//
// Prints the latency clock's calibration (clock.hpp, LatencyClock::
// describe(): the TSC rate and how far steady_clock was being slewed),
// then "listening on port P" once it accepts connections, runs until
// SIGINT or SIGTERM, then drains, joins and prints its counters: totals
// over every shard (the lines the profiling scripts parse), then one line
// per shard.
//
// --shards sets the number of I/O threads (a power of two, at most 8):
// by default one less than the CPUs --cpus names, so --cpus 2,4 still
// means one I/O thread and the book, and otherwise 2. --sessions is per
// shard. --pin picks N + 1 CPUs on distinct physical cores; --cpus names
// them (each I/O thread's, then the book's). Unpinned by default.

#include "tachyon/clock.hpp"
#include "tachyon/cpu.hpp"
#include "tachyon/net/server.hpp"

#include <signal.h>

#include <cinttypes>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <vector>

namespace {

int usage(const char* program) {
    std::fprintf(stderr,
                 "usage: %s [--port P] [--any-address] [--sessions N] [--max-orders N] "
                 "[--shards N] [--pin | --cpus IO0,...,IO(N-1),BOOK]\n",
                 program);
    return 2;
}

void print_stats(const tachyon::net::Server& server) {
    const tachyon::net::GatewayStats& g = server.gateway_stats();
    const tachyon::net::PublisherStats& p = server.publisher_stats();
    const tachyon::PipelineStats& s = server.pipeline_stats();
    const tachyon::net::IoLoopStats& io = server.io_stats();
    std::printf("gateway   accepted %" PRIu64 ", logons %" PRIu64 ", refused (slot %" PRIu64
                ", number %" PRIu64 ")\n",
                g.accepted, g.logons, g.refused_no_slot, g.refused_no_number);
    std::printf("          frames %" PRIu64 ", commands %" PRIu64 ", gateway rejects %" PRIu64
                "\n",
                g.frames, g.commands, g.gateway_rejects);
    std::printf("          closed: logout %" PRIu64 ", eof %" PRIu64 ", malformed %" PRIu64
                ", protocol %" PRIu64 "\n",
                g.closed_logout, g.closed_eof, g.closed_malformed, g.closed_protocol);
    std::printf("          backpressure: %" PRIu64 " pauses, %.3f ms paused\n", g.pauses,
                static_cast<double>(g.paused_ns) / 1e6);
    const std::uint64_t data_recvs = g.recv_calls - g.recv_empty;
    std::printf("          reads: %" PRIu64 " epoll_wait (%" PRIu64 " session events), %" PRIu64
                " recv (%" PRIu64 " empty), %" PRIu64 " bytes, %.2f frames per data recv\n",
                g.epoll_waits, g.epoll_ready, g.recv_calls, g.recv_empty, g.recv_bytes,
                data_recvs == 0 ? 0.0
                                : static_cast<double>(g.frames) / static_cast<double>(data_recvs));
    std::printf("          recv sizes (bytes: calls):");
    for (std::size_t i = 0; i < g.recv_size_log2.size(); ++i) {
        if (g.recv_size_log2[i] != 0) {
            std::printf(" %zu+: %" PRIu64, std::size_t{1} << i, g.recv_size_log2[i]);
        }
    }
    std::printf("\n");
    std::printf("book      commands %" PRIu64 ", events %" PRIu64 ", event ring full spins %" PRIu64
                "\n",
                s.commands, s.events, s.event_ring_full_spins);
    std::printf("io loop   iterations %" PRIu64 " (idle %" PRIu64 "), events drained %" PRIu64
                ", commands pushed %" PRIu64 ", held for ring room %" PRIu64 "\n",
                io.iterations, io.idle_iterations, io.events, io.commands, io.held);
    std::printf("publisher reports %" PRIu64 " (dropped %" PRIu64 "), %" PRIu64 " bytes in %" PRIu64
                " sends, %" PRIu64 " would-block\n",
                p.reports, p.dropped, p.bytes_sent, p.sends, p.would_block);
    std::printf("          sessions opened %" PRIu64 ", closed %" PRIu64
                ", slow-consumer drops %" PRIu64 ", send errors %" PRIu64 "\n",
                p.sessions_opened, p.sessions_closed, p.slow_consumer_drops, p.send_errors);
    // Per shard: how the kernel's SO_REUSEPORT hash spread the sessions,
    // and each I/O thread's share of the work.
    const tachyon::ShardedStats& sharded = server.sharded_stats();
    std::printf("shards    %zu, cross-shard fill copies %" PRIu64 "\n", server.shards(),
                sharded.cross_shard_copies);
    for (std::size_t i = 0; i < server.shards(); ++i) {
        const tachyon::net::GatewayStats& sg = server.gateway_stats(i);
        const tachyon::net::PublisherStats& sp = server.publisher_stats(i);
        std::printf("shard %zu   sessions %" PRIu64 ", commands %" PRIu64 ", %" PRIu64
                    " recv (%" PRIu64 " empty), reports %" PRIu64 " in %" PRIu64
                    " sends, event ring full spins %" PRIu64 "\n",
                    i, sp.sessions_opened, sg.commands, sg.recv_calls, sg.recv_empty, sp.reports,
                    sp.sends, sharded.full_spins[i]);
    }
}

// Parses "a,b,c" into `out`; false on anything else.
bool parse_cpus(const char* text, std::vector<int>& out) {
    out.clear();
    const char* p = text;
    while (true) {
        char* end = nullptr;
        const long cpu = std::strtol(p, &end, 10);
        if (end == p) {
            return false;
        }
        out.push_back(static_cast<int>(cpu));
        if (*end == '\0') {
            return true;
        }
        if (*end != ',') {
            return false;
        }
        p = end + 1;
    }
}

}  // namespace

int main(int argc, char** argv) {
    tachyon::net::ServerConfig config;
    bool pin = false;
    bool shards_given = false;
    std::vector<int> cpus;
    for (int i = 1; i < argc; ++i) {
        const bool has_value = i + 1 < argc;
        if (std::strcmp(argv[i], "--port") == 0 && has_value) {
            config.gateway.port = static_cast<std::uint16_t>(std::strtoul(argv[++i], nullptr, 0));
        } else if (std::strcmp(argv[i], "--any-address") == 0) {
            config.gateway.loopback_only = false;
        } else if (std::strcmp(argv[i], "--sessions") == 0 && has_value) {
            config.max_sessions = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--max-orders") == 0 && has_value) {
            config.book.max_orders = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--shards") == 0 && has_value) {
            config.shards = std::strtoull(argv[++i], nullptr, 0);
            shards_given = true;
        } else if (std::strcmp(argv[i], "--pin") == 0) {
            pin = true;
        } else if (std::strcmp(argv[i], "--cpus") == 0 && has_value) {
            if (!parse_cpus(argv[++i], cpus)) {
                return usage(argv[0]);
            }
        } else {
            return usage(argv[0]);
        }
    }
    if (!shards_given && cpus.size() >= 2) {
        config.shards = cpus.size() - 1;  // each I/O CPU named is a shard
    }
    if (config.shards == 0 || config.shards > tachyon::kMaxShards) {
        return usage(argv[0]);
    }
    const std::size_t threads = config.shards + 1;
    if (pin && cpus.empty()) {
        cpus = tachyon::pick_cpus(threads);
        if (cpus.size() < threads) {
            std::fprintf(stderr, "--pin: fewer than %zu CPUs available\n", threads);
            return 1;
        }
    }
    if (!cpus.empty()) {
        if (cpus.size() != threads) {
            std::fprintf(stderr, "--cpus: give %zu CPUs (each I/O thread's, then the book's)\n",
                         threads);
            return usage(argv[0]);
        }
        for (std::size_t s = 0; s < config.shards; ++s) {
            config.io_cpus[s] = cpus[s];
        }
        config.book_cpu = cpus[config.shards];
    }

    // Block SIGINT and SIGTERM before any thread exists, so every thread
    // inherits the mask and only sigwait() below ever sees them: no signal
    // handler runs on a pipeline thread mid-operation.
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    try {
        tachyon::net::Server server(config);
        if (!server.start()) {
            std::fprintf(stderr, "warning: could not pin every thread\n");
        }
        server.go();
        // start() calibrated the clock (Pipeline::start, LatencyClock::init).
        std::printf("latency clock: %s\n", tachyon::LatencyClock::describe().c_str());
        std::printf("listening on port %u\n", static_cast<unsigned>(server.port()));
        std::fflush(stdout);

        int received = 0;
        sigwait(&signals, &received);
        server.request_stop();
        server.join();
        std::printf("\nstopped by signal %d\n", received);
        print_stats(server);
    } catch (const std::exception& error) {
        std::fprintf(stderr, "tachyon_server: %s\n", error.what());
        return 1;
    }
    return 0;
}
