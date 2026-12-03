#pragma once

// The execution report publisher: the write side of the server's I/O thread
// (io_loop.hpp), a MessageHandler with HasBatchEnd (pipeline.hpp) and
// on_writable(). It owns the write side of every session.
//
// For each book event it encodes the protocol's report(s) into the owning
// session's pre-allocated send buffer (a fill produces two: one to the
// taker's session and one to the maker's), and at the end of each popped
// batch (each I/O loop iteration) it writes every session with pending
// bytes, non-blocking: one send() per session per batch rather than one per
// report. Bytes the kernel would not take stay buffered, and the session is
// not retried until epoll reports it writable again (on_writable(), from
// the gateway's EPOLLOUT edges), rather than on every loop iteration.
//
// Slow consumers are disconnected. If a report does not fit in a session's
// send buffer even after a flush, the client is reading too slowly; the
// publisher drops that session (shutdown(), so the gateway sees EOF and
// closes it in-band) instead of waiting. Waiting would block the I/O
// thread, so every other session's reports and reads, and then the engine
// behind it (the event ring fills, the book stalls): one slow reader would
// stall the market. Exchanges disconnect slow consumers for the same
// reason.
//
// Session lifecycle arrives in-band (control.hpp). SessionOpen hands over
// the socket and gets a LogonAck. SessionClose: the publisher sends what it
// can, closes the fd (it is the fd's only closer once a session opened, so
// the number cannot be recycled under it), and releases the slot.
//
// Connection-number reuse. Orders outlive their session, and an order's id
// carries its session's connection number, so a number may be handed to a
// new session only when its old session is closed AND none of its orders
// still rest; otherwise the new client could cancel, and would receive
// fills for, its predecessor's orders. The publisher sees every event, so
// it keeps an exact count of resting orders per number, from a shadow of
// the resting orders (id -> remaining qty) built from the event stream with
// the engine's own fixed-capacity OrderPool and OrderIdMap, sized like the
// book so it never allocates or overflows. When a closed number's count
// reaches zero it marks the number available (shared_state.hpp).
//
// Ownership (see also gateway.hpp, docs/network.md): send buffers, outbound
// sequence numbers, the number -> slot routing table, the resting-order
// shadow and counts are publisher-only. No allocation after construction.

#include "tachyon/net/codec.hpp"
#include "tachyon/net/control.hpp"
#include "tachyon/net/shared_state.hpp"
#include "tachyon/order_id_map.hpp"
#include "tachyon/order_pool.hpp"
#include "tachyon/pipeline_messages.hpp"

#include <cstddef>
#include <cstdint>
#include <span>
#include <vector>

namespace tachyon::net {

struct PublisherConfig {
    std::size_t send_buffer_bytes = 256 * 1024;
    // The book's max_orders: the most orders that can rest at once, and so
    // the capacity of the resting-order shadow.
    std::size_t max_orders = 0;
};

// Counted on the publisher thread; read them only after the pipeline joined.
struct PublisherStats {
    std::uint64_t reports = 0;               // encoded into a send buffer
    std::uint64_t dropped = 0;               // for a closed or dropped session
    std::uint64_t sends = 0;                 // send() calls
    std::uint64_t bytes_sent = 0;
    std::uint64_t would_block = 0;           // send() hit EAGAIN: wait for EPOLLOUT
    std::uint64_t writable_wakeups = 0;      // EPOLLOUT re-armed a blocked session
    std::uint64_t slow_consumer_drops = 0;   // send buffer full
    std::uint64_t send_errors = 0;           // peer gone
    std::uint64_t sessions_opened = 0;
    std::uint64_t sessions_closed = 0;

    // Totals across shards (server.hpp): every counter is a plain sum.
    PublisherStats& operator+=(const PublisherStats& other) noexcept {
        reports += other.reports;
        dropped += other.dropped;
        sends += other.sends;
        bytes_sent += other.bytes_sent;
        would_block += other.would_block;
        writable_wakeups += other.writable_wakeups;
        slow_consumer_drops += other.slow_consumer_drops;
        send_errors += other.send_errors;
        sessions_opened += other.sessions_opened;
        sessions_closed += other.sessions_closed;
        return *this;
    }
};

class ReportPublisher {
public:
    // Allocates every session's send buffer and the resting-order shadow.
    ReportPublisher(const PublisherConfig& config, SharedSessionState& shared);
    // Closes the fds of sessions still open (call after the pipeline joined).
    ~ReportPublisher();

    ReportPublisher(const ReportPublisher&) = delete;
    ReportPublisher& operator=(const ReportPublisher&) = delete;
    ReportPublisher(ReportPublisher&&) = delete;
    ReportPublisher& operator=(ReportPublisher&&) = delete;

    // MessageHandler and its optional hooks.
    void on_message(const Outbound& message) noexcept;
    void on_batch_end() noexcept;
    // The session in `slot` reported EPOLLOUT: if it was waiting for room,
    // its buffered bytes go out at the next on_batch_end().
    void on_writable(std::uint32_t slot) noexcept;

    [[nodiscard]] const PublisherStats& stats() const noexcept { return stats_; }
    // Orders resting under a connection number (for tests, after join).
    [[nodiscard]] std::uint32_t resting_orders(std::uint16_t number) const noexcept {
        return resting_[number];
    }

private:
    struct Session {
        std::span<std::byte> buffer;
        std::size_t begin = 0;  // first unsent byte
        std::size_t end = 0;    // one past the last buffered byte
        int fd = -1;
        std::uint32_t out_seq = 1;
        std::uint16_t number = 0;
        bool open = false;
        bool dead = false;   // dropped (slow or gone): reports are discarded
        bool dirty = false;  // on the dirty list
        // The last send() hit EAGAIN: off the dirty list until EPOLLOUT.
        bool blocked = false;
    };

    // What the current command did to its own order, to learn whether a
    // limit order is left resting when the command ends.
    struct Pending {
        bool limit_accepted = false;
        OrderId id = 0;
        Qty remaining = 0;  // accepted qty minus this command's taker fills
    };

    void on_event(const Outbound& message) noexcept;
    void on_control(const Outbound& message) noexcept;
    void open_session(const Control& control) noexcept;
    void close_session(const Control& control) noexcept;

    // The session that owns `number`, or nullptr if it is closed or
    // dropped, or if the number belongs to another shard's publisher.
    Session* route(std::uint16_t number) noexcept;
    // Whether `number` is in this publisher's range (shared_state.hpp): with
    // several shards, the other numbers' sessions and orders live elsewhere.
    [[nodiscard]] bool owns(std::uint32_t number) const noexcept {
        return number >= shared_.first_number() &&
               number - shared_.first_number() < shared_.numbers();
    }
    template <typename M>
    void emit(Session& session, M message) noexcept;
    void flush(Session& session) noexcept;
    void drop(Session& session) noexcept;
    void mark_dirty(Session& session) noexcept;

    void rest(OrderId id, Qty qty) noexcept;
    void maker_filled(OrderId id, Qty qty) noexcept;
    void left_book(OrderId id) noexcept;
    void maybe_release_number(std::uint16_t number) noexcept;

    PublisherConfig config_;
    SharedSessionState& shared_;
    std::vector<std::byte> buffers_;
    std::vector<Session> sessions_;
    std::vector<std::uint32_t> dirty_;  // slots with unsent bytes
    std::size_t dirty_count_ = 0;

    static constexpr std::int32_t kNoSlot = -1;
    std::vector<std::int32_t> slot_of_number_;  // routing table
    std::vector<std::uint32_t> resting_;        // resting orders per number
    std::vector<bool> number_closed_;           // its session has closed

    OrderPool shadow_pool_;
    OrderIdMap<> shadow_ids_;
    Pending pending_;

    PublisherStats stats_;
};

}  // namespace tachyon::net
