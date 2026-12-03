// What the kernel's loopback TCP path costs on its own, without the
// server: the floor under the network numbers (docs/profiling.md).
//
//   Send/bytes:N     one connected loopback pair (TCP_NODELAY, as the
//                    server and the load client set it). A pinned sender
//                    calls send() with N-byte messages while a reader
//                    thread on another core drains the socket. Each
//                    send() call is timed on its own: send_ns_p50/p99 is
//                    the cost of one call, which on loopback includes the
//                    whole transmit path down to queueing the bytes on the
//                    receiving socket (and waking a blocked reader, if
//                    any). Shows the fixed per-call cost against the
//                    per-byte cost, which decides what batching saves.
//   PingPong/spin    two pinned threads pass a 32-byte message back and
//                    forth; each busy-polls recv(MSG_DONTWAIT), as the
//                    gateway and the load client do. The round-trip time
//                    is two sends, two receives and two loopback hops,
//                    with no wakeups.
//   PingPong/block   the same with blocking recv(): adds the scheduler's
//                    wakeup on each side.
//
// Times use LatencyClock (clock.hpp, ~13 ns per read), recorded into the
// shared histogram (<= 0.78% error).

#include "bench_support/latency_histogram.hpp"
#include "tachyon/clock.hpp"
#include "tachyon/cpu.hpp"

#include <benchmark/benchmark.h>

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <thread>
#include <utility>
#include <vector>

namespace {

using tachyon::LatencyClock;

std::vector<int> g_cpus;

// A connected loopback TCP pair, both ends with TCP_NODELAY. Closes both
// on destruction. ok() is false if any step failed.
class SocketPair {
public:
    SocketPair() {
        const int listener = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (listener < 0) {
            return;
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        socklen_t length = sizeof(address);
        auto* generic = reinterpret_cast<sockaddr*>(&address);  // the sockets API's type
        if (bind(listener, generic, length) == 0 && listen(listener, 1) == 0 &&
            getsockname(listener, generic, &length) == 0) {
            a_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
            if (a_ >= 0 && connect(a_, generic, length) == 0) {
                b_ = accept4(listener, nullptr, nullptr, SOCK_CLOEXEC);
            }
        }
        close(listener);
        const int one = 1;
        for (const int fd : {a_, b_}) {
            if (fd >= 0) {
                (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
            }
        }
    }
    ~SocketPair() {
        for (const int fd : {a_, b_}) {
            if (fd >= 0) {
                close(fd);
            }
        }
    }
    SocketPair(const SocketPair&) = delete;
    SocketPair& operator=(const SocketPair&) = delete;
    SocketPair(SocketPair&&) = delete;
    SocketPair& operator=(SocketPair&&) = delete;

    [[nodiscard]] bool ok() const noexcept { return a_ >= 0 && b_ >= 0; }
    [[nodiscard]] int a() const noexcept { return a_; }
    [[nodiscard]] int b() const noexcept { return b_; }

private:
    int a_ = -1;
    int b_ = -1;
};

// Reads exactly `size` bytes into `buffer`. Spins on MSG_DONTWAIT, or
// blocks. False if the peer closed or an error other than EAGAIN/EINTR.
bool recv_exactly(int fd, std::byte* buffer, std::size_t size, bool spin) {
    std::size_t got = 0;
    const int flags = spin ? MSG_DONTWAIT : 0;
    while (got < size) {
        const ssize_t n = recv(fd, buffer + got, size - got, flags);
        if (n > 0) {
            got += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
            continue;
        }
        return false;
    }
    return true;
}

bool send_exactly(int fd, const std::byte* data, std::size_t size) {
    std::size_t sent = 0;
    while (sent < size) {
        const ssize_t n = send(fd, data + sent, size - sent, MSG_NOSIGNAL);
        if (n > 0) {
            sent += static_cast<std::size_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        return false;
    }
    return true;
}

void BM_Send(benchmark::State& state) {
    if (g_cpus.size() < 2) {
        state.SkipWithError("needs two CPUs");
        return;
    }
    const auto size = static_cast<std::size_t>(state.range(0));
    constexpr std::size_t kSendsPerRun = 20'000;
    SocketPair pair;
    if (!pair.ok()) {
        state.SkipWithError("could not open a loopback TCP pair");
        return;
    }
    (void)tachyon::pin_current_thread(g_cpus[0]);
    // The reader drains whatever arrives until told to stop, spinning like
    // the load client, so the sender is rarely held up by a full window.
    std::atomic<bool> stop{false};
    std::thread reader([&] {
        (void)tachyon::pin_current_thread(g_cpus[1]);
        std::vector<std::byte> buffer(256 * 1024);
        while (!stop.load(std::memory_order_relaxed)) {
            (void)recv(pair.b(), buffer.data(), buffer.size(), MSG_DONTWAIT);
        }
    });

    const std::vector<std::byte> message(size, std::byte{0x5a});
    tachyon::bench::LatencyHistogram per_call;
    std::uint64_t calls = 0;
    std::uint64_t eagain = 0;
    std::uint64_t bytes = 0;
    bool failed = false;
    for (auto _ : state) {
        const std::uint64_t start = LatencyClock::now_ns();
        for (std::size_t i = 0; i < kSendsPerRun && !failed; ++i) {
            std::size_t sent = 0;
            while (sent < size && !failed) {
                const std::uint64_t before = LatencyClock::now_ns();
                const ssize_t n = send(pair.a(), message.data() + sent, size - sent,
                                       MSG_NOSIGNAL | MSG_DONTWAIT);
                const std::uint64_t after = LatencyClock::now_ns();
                ++calls;
                if (n > 0) {
                    per_call.record(after - before);
                    sent += static_cast<std::size_t>(n);
                } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                    ++eagain;  // window full: not a send cost, so not recorded
                    tachyon::cpu_relax();
                } else if (n < 0 && errno != EINTR) {
                    failed = true;
                }
            }
        }
        const std::uint64_t end = LatencyClock::now_ns();
        state.SetIterationTime(static_cast<double>(end - start) / 1e9);
        if (failed) {
            state.SkipWithError("send failed");
            break;
        }
        bytes += kSendsPerRun * size;
    }
    stop.store(true, std::memory_order_relaxed);
    reader.join();

    state.SetItemsProcessed(state.iterations() * static_cast<std::int64_t>(kSendsPerRun));
    state.SetBytesProcessed(static_cast<std::int64_t>(bytes));
    state.counters["send_ns_p50"] = static_cast<double>(per_call.p50());
    state.counters["send_ns_p99"] = static_cast<double>(per_call.p99());
    state.counters["send_ns_mean"] = per_call.mean();
    state.counters["eagain_per_send"] =
        static_cast<double>(eagain) / static_cast<double>(calls == 0 ? 1 : calls);
}

void BM_PingPong(benchmark::State& state) {
    if (g_cpus.size() < 2) {
        state.SkipWithError("needs two CPUs");
        return;
    }
    const bool spin = state.range(0) != 0;
    constexpr std::size_t kMessage = 32;
    constexpr std::size_t kRoundsPerRun = 20'000;
    SocketPair pair;
    if (!pair.ok()) {
        state.SkipWithError("could not open a loopback TCP pair");
        return;
    }
    (void)tachyon::pin_current_thread(g_cpus[0]);
    // The echo side runs for as many rounds as the benchmark asks for; it
    // learns the total through `rounds` before each run starts.
    std::atomic<std::uint64_t> rounds{0};
    std::atomic<bool> stop{false};
    std::thread echo([&] {
        (void)tachyon::pin_current_thread(g_cpus[1]);
        std::byte buffer[kMessage];
        std::uint64_t done = 0;
        while (true) {
            while (done == rounds.load(std::memory_order_acquire)) {
                if (stop.load(std::memory_order_acquire)) {
                    return;
                }
                tachyon::cpu_relax();
            }
            if (!recv_exactly(pair.b(), buffer, kMessage, spin) ||
                !send_exactly(pair.b(), buffer, kMessage)) {
                return;
            }
            ++done;
        }
    });

    std::byte buffer[kMessage] = {};
    tachyon::bench::LatencyHistogram rtt;
    std::uint64_t total = 0;
    bool failed = false;
    for (auto _ : state) {
        total += kRoundsPerRun;
        rounds.store(total, std::memory_order_release);
        const std::uint64_t start = LatencyClock::now_ns();
        for (std::size_t i = 0; i < kRoundsPerRun && !failed; ++i) {
            const std::uint64_t before = LatencyClock::now_ns();
            failed = !send_exactly(pair.a(), buffer, kMessage) ||
                     !recv_exactly(pair.a(), buffer, kMessage, spin);
            rtt.record(LatencyClock::now_ns() - before);
        }
        const std::uint64_t end = LatencyClock::now_ns();
        state.SetIterationTime(static_cast<double>(end - start) / 1e9);
        if (failed) {
            state.SkipWithError("loopback round trip failed");
            break;
        }
    }
    stop.store(true, std::memory_order_release);
    if (failed) {
        // The echo thread may be blocked in recv(); closing our end wakes it.
        shutdown(pair.a(), SHUT_RDWR);
    }
    echo.join();

    state.SetItemsProcessed(static_cast<std::int64_t>(total));
    state.counters["rtt_ns_p50"] = static_cast<double>(rtt.p50());
    state.counters["rtt_ns_p99"] = static_cast<double>(rtt.p99());
    state.counters["rtt_ns_p999"] = static_cast<double>(rtt.p999());
    state.counters["rtt_ns_max"] = static_cast<double>(rtt.max());
}

}  // namespace

int main(int argc, char** argv) {
    LatencyClock::init();
    // The calibration this run measured with, in the benchmark context:
    // on the console header and in --benchmark_format=json output.
    benchmark::AddCustomContext("latency_clock", LatencyClock::describe());
    g_cpus = tachyon::pick_cpus(2);
    benchmark::RegisterBenchmark("Send", BM_Send)
        ->ArgName("bytes")
        ->RangeMultiplier(4)
        ->Range(32, 64 * 1024)
        ->UseManualTime()
        ->Unit(benchmark::kMicrosecond);
    benchmark::RegisterBenchmark("PingPong/spin", BM_PingPong)
        ->Arg(1)
        ->UseManualTime()
        ->Unit(benchmark::kMillisecond);
    benchmark::RegisterBenchmark("PingPong/block", BM_PingPong)
        ->Arg(0)
        ->UseManualTime()
        ->Unit(benchmark::kMillisecond);
    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}
