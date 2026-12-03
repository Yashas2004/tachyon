#pragma once

// The TCP gateway: the read side of the server's I/O thread (io_loop.hpp).
// It owns the listening socket, the epoll instance and the read side of
// every session.
//
// Each try_next() call returns at most one Command decoded from some
// session's bytes: an order request, or a Passthrough carrying a session
// control message (control.hpp). Nothing blocks. Stopping is the I/O loop's
// business: it simply stops calling try_next().
//
// Writing is the publisher's, but readiness comes from this epoll: every
// session is registered once, at accept, for EPOLLIN and EPOLLOUT, edge-
// triggered. poll_events() collects the slots that reported EPOLLOUT, and
// the I/O loop hands them to the publisher (take_writable()), which retries
// a session whose send() hit EAGAIN only then, never blindly. Registering
// EPOLLOUT once costs no epoll_ctl per blocked episode; the price is that
// an edge-triggered EPOLLOUT is also reported whenever the socket wakes for
// another reason (data arriving), which the publisher ignores for sessions
// with nothing unsent.
//
// Reading: edge-triggered epoll. An edge says "new bytes arrived" once, so
// after one the gateway reads that socket until EAGAIN, or until it decides
// to stop early (backpressure); a session that may still have unread bytes
// stays on a ready list, because no further edge will come for them.
//
// Backpressure: when the command ring passes the high-water mark, the
// gateway stops taking frames from sessions (and so stops reading sockets)
// until the ring drains below the low-water mark. Unread bytes then fill
// the session's socket receive buffer, the kernel shrinks the advertised
// TCP window, and the client's sends block: load pushes back on whoever
// produces it, and nothing is dropped. The ring depth comes from the
// pipeline's BacklogProbe, read only when the gateway's own count of
// commands pushed since the last read says the mark may have been reached.
//
// Ownership of session state (see also shared_state.hpp, docs/network.md):
//   gateway only    epoll, listener, slot state, receive buffer and frame
//                   assembler, expected inbound seq, ready list
//   fd              opened and registered by the gateway; after SessionOpen
//                   the publisher also writes to it and is the one to
//                   close() it, once it has processed SessionClose and sent
//                   every report queued before it. A session that never
//                   logged on is closed by the gateway. Both run on the one
//                   I/O thread, so no other thread can be using an fd
//                   number when it is closed and recycled.
//
// No allocation after construction: slots, buffers and the ready list are
// all sized up front. accept() may only take a free pre-allocated slot.

#include "tachyon/net/control.hpp"
#include "tachyon/net/frame_assembler.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/pipeline.hpp"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <vector>

namespace tachyon::net {

struct GatewayConfig {
    std::uint16_t port = 0;     // 0: an ephemeral port, see TcpGateway::port()
    bool loopback_only = true;  // bind 127.0.0.1 rather than every address
    // Set SO_REUSEPORT so that several gateways (one per I/O shard, see
    // server.hpp) can each listen on the same port; the kernel then spreads
    // incoming connections across them. Off for a lone gateway, so no other
    // socket can join its port.
    bool reuse_port = false;
    std::size_t recv_buffer_bytes = 64 * 1024;
    // Command ring depth at which reading stops, and below which it
    // resumes. Defaults suit the server's 512-slot ring (server.hpp).
    std::size_t high_water = 384;
    std::size_t low_water = 128;
    // While sessions keep it busy, the gateway still checks epoll for new
    // connections and readiness every this many commands.
    std::size_t poll_every = 64;
};

// Counted on the gateway thread; read them only after the pipeline joined.
struct GatewayStats {
    std::uint64_t accepted = 0;            // connections given a slot
    std::uint64_t refused_no_slot = 0;     // closed at accept: all slots busy
    std::uint64_t refused_no_number = 0;   // closed at Logon: no connection number free
    std::uint64_t logons = 0;
    std::uint64_t frames = 0;              // complete frames decoded
    std::uint64_t commands = 0;            // order commands (excl. control)
    std::uint64_t gateway_rejects = 0;     // ClientOrderIdTooLarge, BadSide
    std::uint64_t closed_logout = 0;
    std::uint64_t closed_eof = 0;          // peer closed, or a socket error
    std::uint64_t closed_malformed = 0;    // bad header
    std::uint64_t closed_protocol = 0;     // bad seq, message before Logon, ...
    std::uint64_t pauses = 0;              // high-water mark reached
    std::uint64_t paused_ns = 0;           // time spent not reading

    // Diagnostics (docs/profiling.md): how the gateway's reads batch.
    // Plain increments on the gateway thread, read after join.
    std::uint64_t epoll_waits = 0;      // epoll_wait calls
    std::uint64_t epoll_ready = 0;      // session readiness events returned
    std::uint64_t epoll_writable = 0;   // ... of which EPOLLOUT, for an open session
    std::uint64_t recv_calls = 0;       // every recv() on a session
    std::uint64_t recv_empty = 0;       // ... that returned EAGAIN
    std::uint64_t recv_bytes = 0;
    // recv() calls that returned data, by size: bucket i counts sizes in
    // [2^i, 2^(i+1)), the last bucket everything from 2^(kRecvSizeBuckets-1).
    // Frames are decoded lazily from the buffer, so frames per recv is
    // frames / (recv_calls - recv_empty); the sizes show its spread.
    static constexpr std::size_t kRecvSizeBuckets = 17;
    std::array<std::uint64_t, kRecvSizeBuckets> recv_size_log2{};

    // Totals across shards (server.hpp): every counter is a plain sum.
    GatewayStats& operator+=(const GatewayStats& other) noexcept {
        accepted += other.accepted;
        refused_no_slot += other.refused_no_slot;
        refused_no_number += other.refused_no_number;
        logons += other.logons;
        frames += other.frames;
        commands += other.commands;
        gateway_rejects += other.gateway_rejects;
        closed_logout += other.closed_logout;
        closed_eof += other.closed_eof;
        closed_malformed += other.closed_malformed;
        closed_protocol += other.closed_protocol;
        pauses += other.pauses;
        paused_ns += other.paused_ns;
        epoll_waits += other.epoll_waits;
        epoll_ready += other.epoll_ready;
        epoll_writable += other.epoll_writable;
        recv_calls += other.recv_calls;
        recv_empty += other.recv_empty;
        recv_bytes += other.recv_bytes;
        for (std::size_t i = 0; i < kRecvSizeBuckets; ++i) {
            recv_size_log2[i] += other.recv_size_log2[i];
        }
        return *this;
    }
};

class TcpGateway {
public:
    // Opens, binds and listens, and allocates every slot. Throws
    // std::system_error if the socket setup fails (startup only).
    TcpGateway(const GatewayConfig& config, SharedSessionState& shared);
    // Closes the listener, epoll, and the fds of sessions that never logged
    // on (the publisher owns the others).
    ~TcpGateway();

    TcpGateway(const TcpGateway&) = delete;
    TcpGateway& operator=(const TcpGateway&) = delete;
    TcpGateway(TcpGateway&&) = delete;
    TcpGateway& operator=(TcpGateway&&) = delete;

    // The bound port (useful when the config asked for port 0).
    [[nodiscard]] std::uint16_t port() const noexcept { return port_; }

    // The command ring's depth, for backpressure.
    void attach(const BacklogProbe& probe) noexcept { probe_.emplace(probe); }

    // One bounded step of reading, for a loop that has other work too:
    // polls epoll when due and takes at most one command from the ready
    // sessions. True if it produced `out`; false if there was nothing to
    // take right now (or reading is paused by backpressure). Never waits.
    [[nodiscard]] bool try_next(Command& out) noexcept;

    // Polls epoll now (accepts, readiness), without reading: for a caller
    // that is not reading but must still see EPOLLOUT edges.
    void poll() noexcept { poll_events(); }

    // Calls on_writable(slot) for every slot that reported EPOLLOUT since
    // the last call, once each, and forgets them.
    template <typename OnWritable>
    void take_writable(OnWritable&& on_writable) noexcept {
        for (std::size_t i = 0; i < writable_count_; ++i) {
            const std::uint32_t slot_index = writable_[i];
            slots_[slot_index].in_writable = false;
            on_writable(slot_index);
        }
        writable_count_ = 0;
    }

    [[nodiscard]] const GatewayStats& stats() const noexcept { return stats_; }

private:
    enum class SlotState : std::uint8_t {
        Free,        // unused
        AwaitLogon,  // connected; the gateway owns the fd
        Open,        // logged on; the publisher also writes to the fd
        Releasing,   // SessionClose sent; free once the publisher releases it.
                     // Still registered with epoll (the publisher may need
                     // EPOLLOUT to drain it); its EPOLLIN is ignored.
    };

    struct Slot {
        explicit Slot(std::span<std::byte> buffer) noexcept
            : assembler(buffer, Direction::ClientToServer) {}
        FrameAssembler assembler;
        int fd = -1;
        SlotState state = SlotState::Free;
        std::uint16_t number = 0;
        std::uint32_t expected_seq = 1;
        bool readable = false;  // the socket may hold unread bytes
        bool in_ready = false;
        bool in_writable = false;  // listed in writable_
    };

    bool backpressure_allows_reading() noexcept;
    void poll_events() noexcept;
    void accept_connections() noexcept;
    // Takes at most one command from the slot at the ready list's cursor.
    bool step(Command& out) noexcept;
    // Handles one complete frame; true if it produced `out`.
    bool handle_frame(std::uint32_t slot_index, const FrameAssembler::Next& frame,
                      Command& out) noexcept;
    bool handle_logon(std::uint32_t slot_index, std::span<const std::byte> frame,
                      Command& out) noexcept;
    // Closes the session; true if that produced a SessionClose in `out`.
    bool close_session(std::uint32_t slot_index, std::uint64_t& reason_counter,
                       Command& out) noexcept;
    bool reject(Slot& slot, std::uint32_t slot_index, std::uint64_t coid, RejectReason reason,
                MsgType type, Command& out) noexcept;
    std::optional<std::uint32_t> free_slot() noexcept;
    std::optional<std::uint16_t> take_number() noexcept;
    void mark_ready(std::uint32_t slot_index) noexcept;
    void unmark_ready(std::size_t position) noexcept;

    GatewayConfig config_;
    SharedSessionState& shared_;
    int listen_fd_ = -1;
    int epoll_fd_ = -1;
    std::uint16_t port_ = 0;
    std::optional<BacklogProbe> probe_;

    std::vector<std::byte> buffers_;  // every slot's receive buffer, back to back
    std::vector<Slot> slots_;
    std::vector<std::uint32_t> ready_;  // slots with buffered or unread bytes
    std::size_t ready_count_ = 0;
    std::size_t cursor_ = 0;  // round-robin position in ready_
    std::vector<std::uint32_t> writable_;  // slots that reported EPOLLOUT
    std::size_t writable_count_ = 0;
    std::uint32_t next_number_ = 0;  // offset into shared_'s number range

    // Backpressure: an upper bound on the ring depth, from the last probe
    // reading plus the commands pushed since (the book can only lower it).
    std::size_t last_depth_ = 0;
    std::size_t pushed_since_probe_ = 0;
    bool paused_ = false;
    std::uint64_t pause_started_ns_ = 0;
    std::size_t since_poll_ = 0;

    GatewayStats stats_;
};

}  // namespace tachyon::net
