#include "tachyon/net/publisher.hpp"

#include <sys/socket.h>
#include <unistd.h>

#include <cassert>
#include <cerrno>
#include <cstring>
#include <stdexcept>

namespace tachyon::net {

namespace {

std::uint8_t wire_side(Side side) noexcept {
    return side == Side::Buy ? kSideBuy : kSideSell;
}

std::uint8_t wire_order_type(OrderType type) noexcept {
    return type == OrderType::Limit ? kOrderTypeLimit : kOrderTypeMarket;
}

MsgType request_type(CommandType type) noexcept {
    switch (type) {
        case CommandType::AddLimit: return MsgType::NewLimit;
        case CommandType::AddMarket: return MsgType::NewMarket;
        case CommandType::Cancel: return MsgType::Cancel;
        case CommandType::Reduce: return MsgType::Reduce;
        default: return MsgType::NewLimit;  // not reachable for book events
    }
}

}  // namespace

ReportPublisher::ReportPublisher(const PublisherConfig& config, SharedSessionState& shared)
    : config_(config),
      shared_(shared),
      shadow_pool_(config.max_orders),
      shadow_ids_(config.max_orders) {
    if (config_.send_buffer_bytes < kMaxMessageSize) {
        throw std::invalid_argument("PublisherConfig: send buffer too small");
    }
    const std::size_t slots = shared_.max_sessions();
    buffers_.resize(slots * config_.send_buffer_bytes);
    sessions_.resize(slots);
    for (std::size_t i = 0; i < slots; ++i) {
        sessions_[i].buffer =
            std::span(buffers_).subspan(i * config_.send_buffer_bytes, config_.send_buffer_bytes);
    }
    dirty_.assign(slots, 0);
    slot_of_number_.assign(shared_.connection_numbers(), kNoSlot);
    resting_.assign(shared_.connection_numbers(), 0);
    number_closed_.assign(shared_.connection_numbers(), true);
}

ReportPublisher::~ReportPublisher() {
    for (Session& session : sessions_) {
        if (session.open && session.fd >= 0) {
            close(session.fd);
        }
    }
}

void ReportPublisher::on_message(const Outbound& message) noexcept {
    if (message.end_of_stream()) {
        return;
    }
    if (message.passthrough()) {
        on_control(message);
        return;
    }
    on_event(message);
    if (message.last_of_command()) {
        // The command is complete: if it left its own limit order with
        // quantity, that order is now resting.
        if (pending_.limit_accepted && pending_.remaining > 0) {
            rest(pending_.id, pending_.remaining);
        }
        pending_ = Pending{};
    }
}

void ReportPublisher::on_event(const Outbound& message) noexcept {
    const Event& e = message.event;
    switch (e.type) {
        case EventType::Accepted: {
            if (e.order_type == OrderType::Limit) {
                pending_ = Pending{true, e.order_id, e.qty};
            }
            if (Session* session = route(number_of(e.order_id))) {
                Accepted report;
                report.coid = coid_of(e.order_id);
                report.price = e.price;
                report.qty = e.qty;
                report.side = wire_side(e.side);
                report.order_type = wire_order_type(e.order_type);
                emit(*session, report);
            }
            break;
        }
        case EventType::Fill: {
            if (pending_.limit_accepted && pending_.id == e.order_id) {
                pending_.remaining -= e.qty;
            }
            maker_filled(e.maker_id, e.qty);
            if (Session* taker = route(number_of(e.order_id))) {
                Fill report;
                report.coid = coid_of(e.order_id);
                report.price = e.price;
                report.qty = e.qty;
                report.side = wire_side(e.side);
                report.liquidity = kLiquidityTaker;
                report.order_type = wire_order_type(e.order_type);
                emit(*taker, report);
            }
            if (Session* maker = route(number_of(e.maker_id))) {
                Fill report;
                report.coid = coid_of(e.maker_id);
                report.price = e.price;
                report.qty = e.qty;
                report.side = wire_side(opposite(e.side));
                report.liquidity = kLiquidityMaker;
                report.order_type = kOrderTypeLimit;  // only limit orders rest
                emit(*maker, report);
            }
            break;
        }
        case EventType::Cancelled: {
            // A market order's Cancelled is its unfilled remainder: it never
            // rested. A limit order's means it left the book.
            if (e.order_type == OrderType::Limit) {
                left_book(e.order_id);
            }
            if (Session* session = route(number_of(e.order_id))) {
                Cancelled report;
                report.coid = coid_of(e.order_id);
                report.price = e.price;
                report.qty = e.qty;
                report.order_type = wire_order_type(e.order_type);
                emit(*session, report);
            }
            break;
        }
        case EventType::Reduced: {
            if (Order* order = shadow_ids_.find(e.order_id)) {
                order->qty = e.qty;
            }
            if (Session* session = route(number_of(e.order_id))) {
                Reduced report;
                report.coid = coid_of(e.order_id);
                report.qty = e.qty;
                emit(*session, report);
            }
            break;
        }
        case EventType::Rejected: {
            if (Session* session = route(number_of(e.order_id))) {
                Rejected report;
                report.coid = coid_of(e.order_id);
                report.reason = static_cast<RejectReason>(e.status);
                report.rejected_type = request_type(message.command_type);
                emit(*session, report);
            }
            break;
        }
    }
}

void ReportPublisher::on_control(const Outbound& message) noexcept {
    const Control control = decode_control(message);
    switch (control.kind) {
        case ControlKind::SessionOpen:
            open_session(control);
            break;
        case ControlKind::SessionClose:
            close_session(control);
            break;
        case ControlKind::Reject: {
            Session& session = sessions_[control.slot];
            if (session.open && !session.dead && session.number == control.number) {
                Rejected report;
                report.coid = control.coid;
                report.reason = control.reason;
                report.rejected_type = control.rejected_type;
                emit(session, report);
            } else {
                ++stats_.dropped;
            }
            break;
        }
    }
}

void ReportPublisher::open_session(const Control& control) noexcept {
    Session& session = sessions_[control.slot];
    session.fd = control.fd;
    session.number = control.number;
    session.begin = 0;
    session.end = 0;
    session.out_seq = 1;
    session.open = true;
    session.dead = false;
    session.blocked = false;
    slot_of_number_[control.number] = static_cast<std::int32_t>(control.slot);
    number_closed_[control.number] = false;
    ++stats_.sessions_opened;
    LogonAck ack;
    ack.session_id = control.number;
    emit(session, ack);
}

void ReportPublisher::close_session(const Control& control) noexcept {
    Session& session = sessions_[control.slot];
    if (!session.dead) {
        flush(session);  // one last try for what is already buffered
    }
    // This thread is the fd's only closer once the session opened; the
    // gateway stopped using it before sending SessionClose.
    close(session.fd);
    session.fd = -1;
    session.open = false;
    session.dead = false;
    session.blocked = false;
    session.begin = 0;
    session.end = 0;
    slot_of_number_[control.number] = kNoSlot;
    number_closed_[control.number] = true;
    ++stats_.sessions_closed;
    // release: the close and the routing change above happen-before the
    // gateway's reuse of the slot.
    shared_.slot_released(control.slot).store(true, std::memory_order_release);
    maybe_release_number(control.number);
}

ReportPublisher::Session* ReportPublisher::route(std::uint16_t number) noexcept {
    if (!owns(number)) {
        // The other side of a cross-shard Fill: the shard that owns it gets
        // its own copy and reports it. Not a drop.
        return nullptr;
    }
    const std::int32_t slot = slot_of_number_[number];
    if (slot == kNoSlot) {
        ++stats_.dropped;  // its session has closed; the order outlived it
        return nullptr;
    }
    Session& session = sessions_[static_cast<std::size_t>(slot)];
    if (session.dead) {
        ++stats_.dropped;
        return nullptr;
    }
    return &session;
}

template <typename M>
void ReportPublisher::emit(Session& session, M message) noexcept {
    if (session.end + sizeof(M) > session.buffer.size()) {
        // Out of room: try to hand bytes to the kernel and reclaim the
        // space they used.
        flush(session);
        if (session.dead) {
            return;
        }
        if (session.begin > 0) {
            const std::size_t left = session.end - session.begin;
            std::memmove(session.buffer.data(), session.buffer.data() + session.begin, left);
            session.begin = 0;
            session.end = left;
        }
        if (session.end + sizeof(M) > session.buffer.size()) {
            // The client is not reading fast enough: drop it rather than
            // wait (see the header comment).
            ++stats_.slow_consumer_drops;
            drop(session);
            return;
        }
    }
    stamp_header(message, session.out_seq++);
    (void)write_message(message, session.buffer.subspan(session.end));
    session.end += sizeof(M);
    ++stats_.reports;
    if (!session.blocked) {
        // A blocked session is flushed when EPOLLOUT says it has room, not
        // at the next batch end, where send() would only hit EAGAIN again.
        mark_dirty(session);
    }
}

void ReportPublisher::mark_dirty(Session& session) noexcept {
    if (!session.dirty) {
        session.dirty = true;
        dirty_[dirty_count_] = static_cast<std::uint32_t>(&session - sessions_.data());
        ++dirty_count_;
    }
}

void ReportPublisher::flush(Session& session) noexcept {
    while (session.begin < session.end) {
        // MSG_DONTWAIT: never block this thread on one client.
        // MSG_NOSIGNAL: a peer that went away is an error return, not a
        // SIGPIPE that kills the server.
        const ssize_t n = send(session.fd, session.buffer.data() + session.begin,
                               session.end - session.begin, MSG_DONTWAIT | MSG_NOSIGNAL);
        ++stats_.sends;
        if (n > 0) {
            session.begin += static_cast<std::size_t>(n);
            stats_.bytes_sent += static_cast<std::uint64_t>(n);
            continue;
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            // The socket buffer is full: keep the rest, and wait for the
            // edge-triggered EPOLLOUT that the kernel raises once ACKs free
            // room (the failed send() arms it), rather than retrying.
            ++stats_.would_block;
            session.blocked = true;
            return;
        }
        ++stats_.send_errors;
        drop(session);  // the peer is gone; the gateway will see it too
        return;
    }
    session.begin = 0;
    session.end = 0;
}

void ReportPublisher::drop(Session& session) noexcept {
    session.dead = true;
    session.blocked = false;
    session.begin = 0;
    session.end = 0;
    // Wakes the gateway's side: its next recv() returns 0, and it closes
    // the session in-band. The fd itself stays open until that
    // SessionClose arrives here, so its number cannot be reused meanwhile.
    (void)shutdown(session.fd, SHUT_RDWR);
}

void ReportPublisher::on_batch_end() noexcept {
    std::size_t i = 0;
    while (i < dirty_count_) {
        Session& session = sessions_[dirty_[i]];
        if (session.open && !session.dead && !session.blocked) {
            flush(session);
        }
        // Every session leaves the list: flushed, gone, or blocked until
        // on_writable() puts it back.
        session.dirty = false;
        --dirty_count_;
        dirty_[i] = dirty_[dirty_count_];  // swap-remove
    }
}

void ReportPublisher::on_writable(std::uint32_t slot) noexcept {
    Session& session = sessions_[slot];
    if (!session.open || session.dead || !session.blocked) {
        // Not waiting for room: an EPOLLOUT edge raised by some other wakeup.
        return;
    }
    session.blocked = false;
    ++stats_.writable_wakeups;
    if (session.begin < session.end) {
        mark_dirty(session);
    }
}

// ---- Resting-order shadow ----

void ReportPublisher::rest(OrderId id, Qty qty) noexcept {
    Order* order = shadow_pool_.acquire();
    // The shadow is sized like the book and mirrors it exactly, so it has
    // room whenever the book did.
    assert(order != nullptr);
    if (order == nullptr) {
        return;
    }
    order->id = id;
    order->qty = qty;
    [[maybe_unused]] const bool inserted = shadow_ids_.insert(id, order);
    assert(inserted);
    ++resting_[number_of(id)];
}

void ReportPublisher::maker_filled(OrderId id, Qty qty) noexcept {
    // With several I/O shards (server.hpp) the taker's shard sees the Fill
    // too, but the maker may rest on another shard: that shard gets its own
    // copy of the Fill and updates its shadow. Here a maker from outside
    // this publisher's number range is simply not ours. Inside the range it
    // must be in the shadow: it rested through this publisher.
    if (!owns(number_of(id))) {
        return;
    }
    Order* order = shadow_ids_.find(id);
    assert(order != nullptr);
    if (order == nullptr) {
        return;
    }
    order->qty -= qty;
    if (order->qty == 0) {
        left_book(id);
    }
}

void ReportPublisher::left_book(OrderId id) noexcept {
    Order* order = shadow_ids_.find(id);
    if (order == nullptr) {
        return;
    }
    (void)shadow_ids_.erase(id);
    shadow_pool_.release(*order);
    const std::uint16_t number = number_of(id);
    --resting_[number];
    maybe_release_number(number);
}

void ReportPublisher::maybe_release_number(std::uint16_t number) noexcept {
    if (number_closed_[number] && resting_[number] == 0) {
        // release: pairs with the gateway's acquire when it allocates; the
        // routing entry was cleared before this.
        shared_.number_available(number).store(true, std::memory_order_release);
    }
}

}  // namespace tachyon::net
