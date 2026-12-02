// tachyon_loadclient: drives tachyon_server over TCP with flowgen order flow
// and measures order-to-ack latency.
//
//   tachyon_loadclient --port P [--connections N] [--rate R] [--count C]
//                      [--warmup W] [--seed S] [--cpu C] [--csv]
//
// One thread, N non-blocking connections. A single flowgen stream is
// sharded across connections by client order id (id % N), so a cancel or
// reduce always goes to the connection that placed the order, and the
// generator's own view of the book stays exact.
//
// Open loop. With --rate R, command i is due at t0 + i/R, whether or not
// earlier commands have been answered, and a new order's latency is
// measured from its scheduled time, not from when the client got round
// to sending it. A closed-loop client (send, wait for the ack, send) slows
// down exactly when the server does and so never records the slow
// periods: coordinated omission. Here a stall in the server, in TCP or in
// this client shows up as latency. --rate 0 sends as fast as the
// connections take bytes (saturation); latency is then measured from the
// moment each order is queued for sending.
//
// Unpaced, each connection gets at most kUnpacedQueueBytes queued in the
// client at a time, so the client's own queue does not dominate what is
// measured; the queueing that remains is TCP's and the server's.
//
// Order-to-ack: from a new order's send time to its Accepted or Rejected,
// in a histogram with 1 ns buckets up to 1 ms and 10 us buckets up to 10 s
// (and the exact max). The send time sits in a table indexed by client
// order id (flowgen's ids are sequential), so recording an ack is one load.
//
// At the end the client keeps reading until the stream has been quiet for
// 50 ms, so maker fills caused by other connections' last orders are
// counted before it logs out.
//
// Client-side backpressure: the time during which some connection had
// bytes the kernel would not take (EAGAIN), i.e. the TCP window pushing
// back. The server's own pause time is printed by tachyon_server.

#include "flowgen/flowgen.hpp"
#include "tachyon/cpu.hpp"
#include "tachyon/net/codec.hpp"
#include "tachyon/net/frame_assembler.hpp"
#include "tachyon/net/protocol.hpp"
#include "tachyon/pipeline.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cinttypes>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>

namespace {

using namespace tachyon;
using namespace tachyon::net;

struct Options {
    std::uint16_t port = 0;
    std::size_t connections = 1;
    std::uint64_t rate = 100'000;  // commands per second; 0 = unpaced
    std::size_t count = 1'000'000;
    std::size_t warmup = 0;  // default: count / 10
    bool warmup_set = false;
    std::uint64_t seed = 1;
    int cpu = -1;
    bool csv = false;
};

// Latency histogram: 1 ns buckets below 1 ms, then 10 us buckets up to
// 10 s; beyond that only the count and the max are kept.
class Histogram {
public:
    static constexpr std::uint64_t kFineLimitNs = 1'000'000;
    static constexpr std::uint64_t kCoarseNs = 10'000;
    static constexpr std::uint64_t kCoarseLimitNs = 10'000'000'000;

    Histogram()
        : fine_(kFineLimitNs, 0), coarse_((kCoarseLimitNs - kFineLimitNs) / kCoarseNs, 0) {}

    void record(std::uint64_t ns) {
        ++total_;
        max_ = std::max(max_, ns);
        if (ns < kFineLimitNs) {
            ++fine_[ns];
        } else if (ns < kCoarseLimitNs) {
            ++coarse_[(ns - kFineLimitNs) / kCoarseNs];
            ++overflow_;
        } else {
            ++overflow_;
        }
    }

    // The smallest bucket value at or below which a fraction `p` of the
    // samples fall (to 10 us above 1 ms; the max beyond 10 s).
    [[nodiscard]] std::uint64_t percentile(double p) const {
        if (total_ == 0) {
            return 0;
        }
        auto target = static_cast<std::uint64_t>(p * static_cast<double>(total_));
        target = std::clamp<std::uint64_t>(target, 1, total_);
        std::uint64_t seen = 0;
        for (std::uint64_t ns = 0; ns < kFineLimitNs; ++ns) {
            seen += fine_[ns];
            if (seen >= target) {
                return ns;
            }
        }
        for (std::size_t i = 0; i < coarse_.size(); ++i) {
            seen += coarse_[i];
            if (seen >= target) {
                // The bucket's upper edge, but never past the true max.
                return std::min(kFineLimitNs + (i + 1) * kCoarseNs, max_);
            }
        }
        return max_;
    }

    [[nodiscard]] std::uint64_t total() const { return total_; }
    [[nodiscard]] std::uint64_t overflow() const { return overflow_; }
    [[nodiscard]] std::uint64_t max() const { return max_; }

private:
    std::vector<std::uint64_t> fine_;
    std::vector<std::uint64_t> coarse_;
    std::uint64_t overflow_ = 0;  // samples of 1 ms or more
    std::uint64_t total_ = 0;
    std::uint64_t max_ = 0;
};

struct Connection {
    static constexpr std::size_t kOutBytes = 1 << 20;
    static constexpr std::size_t kUnpacedQueueBytes = 4096;
    static constexpr std::size_t kInBytes = 1 << 16;

    Connection() : out(kOutBytes), in(kInBytes), assembler(in, Direction::ServerToClient) {}

    int fd = -1;
    std::vector<std::byte> out;
    std::size_t out_begin = 0;
    std::size_t out_end = 0;
    std::vector<std::byte> in;
    FrameAssembler assembler;
    std::uint32_t out_seq = 1;
    std::uint32_t in_seq = 1;
    bool blocked = false;  // holds bytes the kernel would not take
    bool eof = false;

    [[nodiscard]] std::size_t queued() const { return out_end - out_begin; }

    template <typename M>
    bool append(M message) {
        if (out_end + sizeof(M) > out.size()) {
            if (out_begin == 0) {
                return false;  // full
            }
            std::memmove(out.data(), out.data() + out_begin, out_end - out_begin);
            out_end -= out_begin;
            out_begin = 0;
            if (out_end + sizeof(M) > out.size()) {
                return false;
            }
        }
        stamp_header(message, out_seq++);
        (void)write_message(message, std::span(out).subspan(out_end));
        out_end += sizeof(M);
        return true;
    }
};

bool append_command(Connection& c, const Command& command) {
    const std::uint8_t side = command.side == Side::Buy ? kSideBuy : kSideSell;
    switch (command.type) {
        case CommandType::AddLimit: {
            NewLimit m;
            m.coid = command.id;
            m.price = command.price;
            m.qty = command.qty;
            m.side = side;
            return c.append(m);
        }
        case CommandType::AddMarket: {
            NewMarket m;
            m.coid = command.id;
            m.qty = command.qty;
            m.side = side;
            return c.append(m);
        }
        case CommandType::Cancel: {
            Cancel m;
            m.coid = command.id;
            return c.append(m);
        }
        case CommandType::Reduce: {
            Reduce m;
            m.coid = command.id;
            m.reduce_by = command.qty;
            return c.append(m);
        }
        default:
            return true;  // flowgen never produces the others
    }
}

bool is_new_order(const Command& command) {
    return command.type == CommandType::AddLimit || command.type == CommandType::AddMarket;
}

int connect_to(std::uint16_t port) {
    const int fd = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        return -1;
    }
    const int one = 1;
    (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

struct Counters {
    std::uint64_t accepted = 0;
    std::uint64_t rejected_new = 0;    // Rejected for a NewLimit or NewMarket
    std::uint64_t rejected_other = 0;  // for a Cancel or Reduce
    std::uint64_t taker_fills = 0;
    std::uint64_t maker_fills = 0;
    std::uint64_t cancelled = 0;
    std::uint64_t reduced = 0;
    std::uint64_t protocol_errors = 0;  // bad frame or sequence gap
    std::uint64_t eagain = 0;
    std::uint64_t blocked_ns = 0;
    std::uint64_t max_lag_ns = 0;  // furthest the sender fell behind schedule
};

class LoadClient {
public:
    LoadClient(const Options& options, std::vector<Command> commands)
        : options_(options), commands_(std::move(commands)) {
        std::uint64_t max_id = 0;
        for (const Command& c : commands_) {
            max_id = std::max<std::uint64_t>(max_id, c.id);
            if (is_new_order(c)) {
                ++new_orders_;
            }
        }
        send_ns_.assign(max_id + 1, 0);
        for (std::size_t i = 0; i < options_.connections; ++i) {
            connections_.push_back(std::make_unique<Connection>());
        }
    }

    // Connects and logs on every connection; false on any failure.
    bool logon() {
        for (auto& c : connections_) {
            c->fd = connect_to(options_.port);
            if (c->fd < 0 || !c->append(Logon{}) || !flush_blocking(*c)) {
                return false;
            }
        }
        for (auto& c : connections_) {
            if (!await_logon_ack(*c)) {
                return false;
            }
        }
        return true;
    }

    void run() {
        const std::uint64_t t0 = now_ns();
        std::uint64_t blocked_since = 0;
        std::uint64_t last_progress = t0;
        std::uint64_t acked_before = 0;
        std::size_t next = 0;
        bool any_queued = false;
        while (next < commands_.size() || any_queued || acked_ < new_orders_) {
            const std::uint64_t now = now_ns();
            send_due(t0, now, next);
            bool any_blocked = false;
            any_queued = false;
            for (auto& c : connections_) {
                flush(*c);
                any_blocked = any_blocked || c->blocked;
                any_queued = any_queued || (c->queued() > 0 && !c->eof);
            }
            if (any_blocked && blocked_since == 0) {
                blocked_since = now;
            } else if (!any_blocked && blocked_since != 0) {
                counters_.blocked_ns += now - blocked_since;
                blocked_since = 0;
            }
            receive(now);
            if (acked_ != acked_before) {
                acked_before = acked_;
                last_progress = now;
            } else if (now - last_progress > 10'000'000'000ULL) {
                std::fprintf(stderr, "no progress for 10 s: %" PRIu64 " of %" PRIu64
                                     " orders acked\n",
                             acked_, new_orders_);
                break;
            }
            if (eof_count_ == connections_.size()) {
                std::fprintf(stderr, "server closed every connection\n");
                break;
            }
        }
        end_ns_ = now_ns();
        start_ns_ = t0;
        if (blocked_since != 0) {
            counters_.blocked_ns += end_ns_ - blocked_since;
        }
        sent_all_ = next == commands_.size();
        drain();
    }

    void logout() {
        for (auto& c : connections_) {
            if (!c->eof) {
                (void)c->append(Logout{});
                (void)flush_blocking(*c);
            }
            close(c->fd);
        }
    }

    [[nodiscard]] bool ok() const {
        return sent_all_ && acked_ == new_orders_ && counters_.protocol_errors == 0;
    }

    void print(bool csv) const {
        const double seconds = static_cast<double>(end_ns_ - start_ns_) / 1e9;
        const double throughput = static_cast<double>(commands_.size()) / seconds;
        const auto us = [](std::uint64_t ns) { return static_cast<double>(ns) / 1000.0; };
        if (csv) {
            std::printf("%zu,%" PRIu64 ",%zu,%.0f,%.2f,%.2f,%.2f,%.2f,%.3f,%" PRIu64 "\n",
                        options_.connections, options_.rate, commands_.size(), throughput,
                        us(latency_.percentile(0.50)), us(latency_.percentile(0.99)),
                        us(latency_.percentile(0.999)), us(latency_.max()),
                        static_cast<double>(counters_.blocked_ns) / 1e6, counters_.eagain);
            return;
        }
        std::printf("connections %zu, rate %s, %zu commands (%" PRIu64
                    " new orders), seed %" PRIu64 "\n",
                    options_.connections,
                    options_.rate == 0 ? "unpaced"
                                       : (std::to_string(options_.rate) + "/s open loop").c_str(),
                    commands_.size(), new_orders_, options_.seed);
        std::printf("sent      %zu commands in %.3f s: %.0f commands/s, pacer max lag %.1f us\n",
                    commands_.size(), seconds, throughput, us(counters_.max_lag_ns));
        std::printf("acked     %" PRIu64 " of %" PRIu64 " (accepted %" PRIu64 ", rejected %" PRIu64
                    ")\n",
                    acked_, new_orders_, counters_.accepted, counters_.rejected_new);
        std::printf("reports   fills %" PRIu64 " taker / %" PRIu64 " maker, cancelled %" PRIu64
                    ", reduced %" PRIu64 ", cancel/reduce rejected %" PRIu64 "\n",
                    counters_.taker_fills, counters_.maker_fills, counters_.cancelled,
                    counters_.reduced, counters_.rejected_other);
        std::printf("order-to-ack, %" PRIu64 " samples after %zu warmup commands:\n",
                    latency_.total(), options_.warmup);
        std::printf("          p50 %.2f us  p99 %.2f us  p99.9 %.2f us  max %.2f us"
                    "  (1 ms or more: %" PRIu64 ")\n",
                    us(latency_.percentile(0.50)), us(latency_.percentile(0.99)),
                    us(latency_.percentile(0.999)), us(latency_.max()), latency_.overflow());
        std::printf("backpressure (client side): %.3f ms with unsent bytes, %" PRIu64
                    " EAGAIN\n",
                    static_cast<double>(counters_.blocked_ns) / 1e6, counters_.eagain);
        if (counters_.protocol_errors != 0) {
            std::printf("PROTOCOL ERRORS: %" PRIu64 "\n", counters_.protocol_errors);
        }
    }

private:
    // Reads until nothing has arrived for 50 ms.
    void drain() {
        std::uint64_t quiet_since = now_ns();
        std::uint64_t reports = reports_;
        while (eof_count_ < connections_.size()) {
            const std::uint64_t now = now_ns();
            receive(now);
            if (reports_ != reports) {
                reports = reports_;
                quiet_since = now;
            } else if (now - quiet_since > 50'000'000) {
                return;
            }
        }
    }

    // Queues every command whose time has come. A command whose connection
    // buffer is full waits (and everything after it, to keep the stream in
    // order); its latency still counts from its scheduled time.
    void send_due(std::uint64_t t0, std::uint64_t now, std::size_t& next) {
        const std::size_t count = commands_.size();
        std::size_t due = count;
        if (options_.rate != 0) {
            due = std::min<std::size_t>(count, (now - t0) * options_.rate / 1'000'000'000ULL + 1);
        }
        while (next < due) {
            const Command& command = commands_[next];
            Connection& c = *connections_[command.id % connections_.size()];
            if (c.eof) {
                break;
            }
            if (options_.rate == 0 && c.queued() >= Connection::kUnpacedQueueBytes) {
                break;
            }
            if (!append_command(c, command)) {
                break;
            }
            if (is_new_order(command)) {
                const std::uint64_t scheduled =
                    options_.rate == 0 ? now : t0 + next * 1'000'000'000ULL / options_.rate;
                send_ns_[command.id] = scheduled;
                if (next >= options_.warmup && first_measured_id_ == 0) {
                    first_measured_id_ = command.id;
                }
            }
            ++next;
        }
        if (next < due && options_.rate != 0) {
            const std::uint64_t scheduled = t0 + next * 1'000'000'000ULL / options_.rate;
            counters_.max_lag_ns = std::max(counters_.max_lag_ns, now - scheduled);
        }
    }

    void flush(Connection& c) {
        c.blocked = false;
        while (c.out_begin < c.out_end) {
            const ssize_t n = ::send(c.fd, c.out.data() + c.out_begin, c.out_end - c.out_begin,
                                     MSG_NOSIGNAL | MSG_DONTWAIT);
            if (n > 0) {
                c.out_begin += static_cast<std::size_t>(n);
                continue;
            }
            if (n < 0 && errno == EINTR) {
                continue;
            }
            if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
                ++counters_.eagain;
                c.blocked = true;
            }
            return;  // EAGAIN, or the server is gone (seen on the read side)
        }
        c.out_begin = 0;
        c.out_end = 0;
    }

    bool flush_blocking(Connection& c) {
        for (int i = 0; i < 10'000 && c.out_begin < c.out_end; ++i) {
            flush(c);
            if (c.out_begin < c.out_end) {
                pollfd p{c.fd, POLLOUT, 0};
                (void)poll(&p, 1, 1);
            }
        }
        return c.out_begin == c.out_end;
    }

    bool await_logon_ack(Connection& c) {
        for (int i = 0; i < 500; ++i) {
            pollfd p{c.fd, POLLIN, 0};
            if (poll(&p, 1, 10) <= 0) {
                continue;
            }
            const std::span<std::byte> room = c.assembler.writable();
            const ssize_t n = recv(c.fd, room.data(), room.size(), 0);
            if (n <= 0) {
                return false;
            }
            c.assembler.commit(static_cast<std::size_t>(n));
            const FrameAssembler::Next next = c.assembler.next();
            if (next.status == FrameStatus::Complete) {
                c.in_seq = next.session_seq + 1;
                return next.type == MsgType::LogonAck;
            }
            if (next.status == FrameStatus::Malformed) {
                return false;
            }
        }
        return false;
    }

    void receive(std::uint64_t now) {
        for (auto& c : connections_) {
            if (c->eof) {
                continue;
            }
            for (;;) {
                const std::span<std::byte> room = c->assembler.writable();
                const ssize_t n = recv(c->fd, room.data(), room.size(), MSG_DONTWAIT);
                if (n == 0 || (n < 0 && errno != EAGAIN && errno != EINTR)) {
                    c->eof = true;
                    ++eof_count_;
                    break;
                }
                if (n < 0) {
                    break;
                }
                c->assembler.commit(static_cast<std::size_t>(n));
                handle_frames(*c, now);
                if (static_cast<std::size_t>(n) < room.size()) {
                    break;  // drained for now
                }
            }
        }
    }

    void handle_frames(Connection& c, std::uint64_t now) {
        for (;;) {
            const FrameAssembler::Next next = c.assembler.next();
            if (next.status == FrameStatus::Malformed) {
                ++counters_.protocol_errors;
                c.eof = true;
                ++eof_count_;
                return;
            }
            if (next.status != FrameStatus::Complete) {
                break;
            }
            ++reports_;
            if (next.session_seq != c.in_seq) {
                ++counters_.protocol_errors;
            }
            c.in_seq = next.session_seq + 1;
            switch (next.type) {
                case MsgType::Accepted:
                    ++counters_.accepted;
                    ack(read_message<Accepted>(next.frame).coid, now);
                    break;
                case MsgType::Rejected: {
                    const auto m = read_message<Rejected>(next.frame);
                    if (m.rejected_type == MsgType::NewLimit ||
                        m.rejected_type == MsgType::NewMarket) {
                        ++counters_.rejected_new;
                        ack(m.coid, now);
                    } else {
                        ++counters_.rejected_other;
                    }
                    break;
                }
                case MsgType::Fill:
                    if (read_message<Fill>(next.frame).liquidity == kLiquidityTaker) {
                        ++counters_.taker_fills;
                    } else {
                        ++counters_.maker_fills;
                    }
                    break;
                case MsgType::Cancelled:
                    ++counters_.cancelled;
                    break;
                case MsgType::Reduced:
                    ++counters_.reduced;
                    break;
                default:
                    ++counters_.protocol_errors;
                    break;
            }
        }
        c.assembler.compact();
    }

    void ack(std::uint64_t coid, std::uint64_t now) {
        if (coid >= send_ns_.size() || send_ns_[coid] == 0) {
            ++counters_.protocol_errors;  // an ack for nothing outstanding
            return;
        }
        if (first_measured_id_ != 0 && coid >= first_measured_id_) {
            latency_.record(now > send_ns_[coid] ? now - send_ns_[coid] : 0);
        }
        send_ns_[coid] = 0;
        ++acked_;
    }

    Options options_;
    std::vector<Command> commands_;
    std::vector<std::unique_ptr<Connection>> connections_;
    std::vector<std::uint64_t> send_ns_;  // by client order id; 0 = not outstanding
    std::uint64_t new_orders_ = 0;
    std::uint64_t acked_ = 0;
    std::uint64_t first_measured_id_ = 0;
    std::size_t eof_count_ = 0;
    std::uint64_t reports_ = 0;
    std::uint64_t start_ns_ = 0;
    std::uint64_t end_ns_ = 0;
    bool sent_all_ = false;
    Counters counters_;
    Histogram latency_;
};

int usage(const char* program) {
    std::fprintf(stderr,
                 "usage: %s --port P [--connections N] [--rate R (0 = unpaced)] [--count C]\n"
                 "          [--warmup W] [--seed S] [--cpu C] [--csv]\n",
                 program);
    return 2;
}

}  // namespace

int main(int argc, char** argv) {
    Options options;
    for (int i = 1; i < argc; ++i) {
        const bool has_value = i + 1 < argc;
        if (std::strcmp(argv[i], "--port") == 0 && has_value) {
            options.port = static_cast<std::uint16_t>(std::strtoul(argv[++i], nullptr, 0));
        } else if (std::strcmp(argv[i], "--connections") == 0 && has_value) {
            options.connections = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--rate") == 0 && has_value) {
            options.rate = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--count") == 0 && has_value) {
            options.count = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--warmup") == 0 && has_value) {
            options.warmup = std::strtoull(argv[++i], nullptr, 0);
            options.warmup_set = true;
        } else if (std::strcmp(argv[i], "--seed") == 0 && has_value) {
            options.seed = std::strtoull(argv[++i], nullptr, 0);
        } else if (std::strcmp(argv[i], "--cpu") == 0 && has_value) {
            options.cpu = static_cast<int>(std::strtol(argv[++i], nullptr, 0));
        } else if (std::strcmp(argv[i], "--csv") == 0) {
            options.csv = true;
        } else {
            return usage(argv[0]);
        }
    }
    if (options.port == 0 || options.connections == 0 || options.count == 0) {
        return usage(argv[0]);
    }
    if (!options.warmup_set) {
        options.warmup = options.count / 10;
    }
    if (options.cpu >= 0 && !pin_current_thread(options.cpu)) {
        std::fprintf(stderr, "warning: could not pin to CPU %d\n", options.cpu);
    }

    // The whole stream is generated before the clock starts.
    std::vector<Command> commands;
    commands.reserve(options.count);
    {
        flowgen::FlowConfig config;
        config.seed = options.seed;
        flowgen::FlowGenerator generator(config);
        for (std::size_t i = 0; i < options.count; ++i) {
            commands.push_back(generator.next());
        }
    }

    LoadClient client(options, std::move(commands));
    if (!client.logon()) {
        std::fprintf(stderr, "tachyon_loadclient: could not log on to port %u\n",
                     static_cast<unsigned>(options.port));
        return 1;
    }
    client.run();
    client.logout();
    client.print(options.csv);
    return client.ok() ? 0 : 1;
}
