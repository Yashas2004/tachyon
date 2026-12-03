// tachyon_server: the order entry server (net/include/tachyon/net/server.hpp).
//
//   tachyon_server [--port P] [--any-address] [--sessions N] [--max-orders N]
//                  [--pin | --cpus IO,BOOK]
//
// Prints "listening on port P" once it accepts connections, runs until
// SIGINT or SIGTERM, then drains, joins and prints its counters.
//
// --pin picks two CPUs on distinct physical cores; --cpus names them (the
// I/O thread's, then the book's). Unpinned by default.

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
                 "[--pin | --cpus IO,BOOK]\n",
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
}

}  // namespace

int main(int argc, char** argv) {
    tachyon::net::ServerConfig config;
    bool pin = false;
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
        } else if (std::strcmp(argv[i], "--pin") == 0) {
            pin = true;
        } else if (std::strcmp(argv[i], "--cpus") == 0 && has_value) {
            int io = -1;
            int book = -1;
            if (std::sscanf(argv[++i], "%d,%d", &io, &book) != 2) {
                return usage(argv[0]);
            }
            cpus = {io, book};
        } else {
            return usage(argv[0]);
        }
    }
    if (pin && cpus.empty()) {
        cpus = tachyon::pick_cpus(2);
        if (cpus.size() < 2) {
            std::fprintf(stderr, "--pin: fewer than 2 CPUs available\n");
            return 1;
        }
    }
    if (!cpus.empty()) {
        config.io_cpu = cpus[0];
        config.book_cpu = cpus[1];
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
