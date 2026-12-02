#pragma once

// A minimal blocking protocol client for tests: connect, send messages with
// automatic sequence numbers, and read reports with a timeout. Allocation
// and blocking are fine here; this is test code, not the load client.

#include "tachyon/net/codec.hpp"
#include "tachyon/net/frame_assembler.hpp"
#include "tachyon/net/protocol.hpp"
#include "tachyon/pipeline_messages.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <optional>
#include <span>
#include <thread>
#include <vector>

namespace tachyon::net::test {

// Polls `done` until it is true or `timeout` passes.
inline bool wait_until(const std::function<bool()>& done,
                       std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (!done()) {
        if (std::chrono::steady_clock::now() > deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(200));
    }
    return true;
}

// One received report: its type and its bytes.
struct Report {
    MsgType type = MsgType::LogonAck;
    std::vector<std::byte> bytes;

    template <typename M>
    [[nodiscard]] M as() const {
        return read_message<M>(bytes);
    }
};

class TestClient {
public:
    explicit TestClient(std::uint16_t port, int receive_buffer = 0)
        : assembler_(storage_, Direction::ServerToClient) {
        fd_ = socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
        if (receive_buffer > 0) {
            // Before connect, so the advertised window starts small.
            (void)setsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &receive_buffer,
                             sizeof(receive_buffer));
        }
        const int one = 1;
        (void)setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(port);
        address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
        connected_ =
            connect(fd_, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) == 0;
    }
    ~TestClient() {
        if (fd_ >= 0) {
            close(fd_);
        }
    }
    TestClient(const TestClient&) = delete;
    TestClient& operator=(const TestClient&) = delete;
    TestClient(TestClient&&) = delete;
    TestClient& operator=(TestClient&&) = delete;

    [[nodiscard]] bool connected() const { return connected_; }

    // Stamps the next sequence number and sends the whole message.
    template <typename M>
    bool send(M message) {
        stamp_header(message, next_seq_++);
        std::array<std::byte, sizeof(M)> bytes{};
        (void)write_message(message, bytes);
        return send_bytes(bytes);
    }

    // Sends raw bytes as they are (for garbage and hand-built frames).
    bool send_bytes(std::span<const std::byte> bytes) {
        std::size_t sent = 0;
        while (sent < bytes.size()) {
            const ssize_t n = ::send(fd_, bytes.data() + sent, bytes.size() - sent, MSG_NOSIGNAL);
            if (n <= 0) {
                if (n < 0 && errno == EINTR) {
                    continue;
                }
                return false;
            }
            sent += static_cast<std::size_t>(n);
        }
        return true;
    }

    bool logon() { return send(Logon{}); }

    // Reads until `count` more reports have arrived, the connection closes,
    // or `timeout` passes without progress. Returns the reports read.
    std::vector<Report> read(std::size_t count,
                             std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
        std::vector<Report> reports;
        while (reports.size() < count) {
            const FrameAssembler::Next next = assembler_.next();
            if (next.status == FrameStatus::Complete) {
                reports.push_back(Report{next.type, {next.frame.begin(), next.frame.end()}});
                continue;
            }
            if (next.status == FrameStatus::Malformed) {
                malformed_ = true;
                break;
            }
            assembler_.compact();
            if (!wait_readable(timeout)) {
                break;
            }
            const std::span<std::byte> room = assembler_.writable();
            const ssize_t n = recv(fd_, room.data(), room.size(), 0);
            if (n <= 0) {
                closed_by_peer_ = true;
                break;
            }
            assembler_.commit(static_cast<std::size_t>(n));
        }
        return reports;
    }

    // True if the server closes the connection within `timeout` (reading
    // and discarding anything it sends first).
    bool wait_for_close(std::chrono::milliseconds timeout = std::chrono::milliseconds(5000)) {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        std::array<std::byte, 4096> sink{};
        while (std::chrono::steady_clock::now() < deadline) {
            if (!wait_readable(std::chrono::milliseconds(50))) {
                continue;
            }
            const ssize_t n = recv(fd_, sink.data(), sink.size(), 0);
            if (n == 0 || (n < 0 && errno != EINTR && errno != EAGAIN)) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] bool closed_by_peer() const { return closed_by_peer_; }
    [[nodiscard]] bool malformed() const { return malformed_; }
    [[nodiscard]] int fd() const { return fd_; }

private:
    bool wait_readable(std::chrono::milliseconds timeout) const {
        pollfd p{};
        p.fd = fd_;
        p.events = POLLIN;
        return ::poll(&p, 1, static_cast<int>(timeout.count())) > 0;
    }

    int fd_ = -1;
    bool connected_ = false;
    bool closed_by_peer_ = false;
    bool malformed_ = false;
    std::uint32_t next_seq_ = 1;
    std::array<std::byte, 1 << 16> storage_{};
    FrameAssembler assembler_;
};

// Sends an engine command (as flowgen produces) as the equivalent request,
// with the command's id as the client order id.
inline bool send_command(TestClient& client, const Command& command) {
    const std::uint8_t side = command.side == Side::Buy ? kSideBuy : kSideSell;
    switch (command.type) {
        case CommandType::AddLimit: {
            NewLimit m;
            m.coid = command.id;
            m.price = command.price;
            m.qty = command.qty;
            m.side = side;
            return client.send(m);
        }
        case CommandType::AddMarket: {
            NewMarket m;
            m.coid = command.id;
            m.qty = command.qty;
            m.side = side;
            return client.send(m);
        }
        case CommandType::Cancel: {
            Cancel m;
            m.coid = command.id;
            return client.send(m);
        }
        case CommandType::Reduce: {
            Reduce m;
            m.coid = command.id;
            m.reduce_by = command.qty;
            return client.send(m);
        }
        case CommandType::Shutdown:
        case CommandType::Passthrough:
            break;
    }
    return false;
}

// Logs on and returns the connection number from the LogonAck, or nullopt
// if the server closed the connection instead (refused).
inline std::optional<std::uint16_t> try_logon(TestClient& client) {
    if (!client.connected() || !client.logon()) {
        return std::nullopt;
    }
    const std::vector<Report> ack = client.read(1);
    if (ack.size() != 1 || ack[0].type != MsgType::LogonAck) {
        return std::nullopt;
    }
    return ack[0].as<LogonAck>().session_id;
}

}  // namespace tachyon::net::test
