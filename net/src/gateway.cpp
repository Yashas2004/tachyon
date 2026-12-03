#include "tachyon/net/gateway.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <stdexcept>
#include <system_error>

namespace tachyon::net {

namespace {

// Marks the listener in epoll's user data; session slots use their index.
constexpr std::uint64_t kListenerTag = ~std::uint64_t{0};

[[noreturn]] void throw_errno(const char* what) {
    throw std::system_error(errno, std::generic_category(), what);
}

void set_nodelay(int fd) noexcept {
    // Order entry messages are small and latency-sensitive: without
    // TCP_NODELAY, Nagle's algorithm holds a small segment back until the
    // previous one is acknowledged, adding up to a round trip (or a delayed
    // ACK timeout, tens of ms) to a report.
    const int one = 1;
    (void)setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
}

}  // namespace

TcpGateway::TcpGateway(const GatewayConfig& config, SharedSessionState& shared)
    : config_(config), shared_(shared) {
    const std::size_t sessions = shared_.max_sessions();
    if (config_.recv_buffer_bytes < kMaxMessageSize) {
        throw std::invalid_argument("GatewayConfig: receive buffer smaller than a message");
    }
    if (config_.low_water >= config_.high_water || config_.poll_every == 0) {
        throw std::invalid_argument("GatewayConfig: need low_water < high_water, poll_every > 0");
    }
    buffers_.resize(sessions * config_.recv_buffer_bytes);
    slots_.reserve(sessions);
    for (std::size_t i = 0; i < sessions; ++i) {
        slots_.emplace_back(
            std::span(buffers_).subspan(i * config_.recv_buffer_bytes, config_.recv_buffer_bytes));
    }
    ready_.assign(sessions, 0);
    writable_.assign(sessions, 0);

    listen_fd_ = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (listen_fd_ < 0) {
        throw_errno("socket");
    }
    const int one = 1;
    (void)setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    // Before bind(): every socket in a reuseport group must set it.
    if (config_.reuse_port &&
        setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEPORT, &one, sizeof(one)) != 0) {
        const int saved = errno;
        close(listen_fd_);
        errno = saved;
        throw_errno("setsockopt(SO_REUSEPORT)");
    }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(config_.port);
    address.sin_addr.s_addr = htonl(config_.loopback_only ? INADDR_LOOPBACK : INADDR_ANY);
    // The sockets API takes every address family through sockaddr*; this
    // cast is its documented calling convention, not a reinterpretation of
    // message bytes.
    if (bind(listen_fd_, reinterpret_cast<const sockaddr*>(&address), sizeof(address)) != 0) {
        const int saved = errno;
        close(listen_fd_);
        errno = saved;
        throw_errno("bind");
    }
    if (listen(listen_fd_, 128) != 0) {
        const int saved = errno;
        close(listen_fd_);
        errno = saved;
        throw_errno("listen");
    }
    socklen_t length = sizeof(address);
    (void)getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&address), &length);
    port_ = ntohs(address.sin_port);

    epoll_fd_ = epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd_ < 0) {
        const int saved = errno;
        close(listen_fd_);
        errno = saved;
        throw_errno("epoll_create1");
    }
    epoll_event event{};
    event.events = EPOLLIN | EPOLLET;
    event.data.u64 = kListenerTag;
    if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listen_fd_, &event) != 0) {
        const int saved = errno;
        close(epoll_fd_);
        close(listen_fd_);
        errno = saved;
        throw_errno("epoll_ctl");
    }
}

TcpGateway::~TcpGateway() {
    for (Slot& slot : slots_) {
        if (slot.state == SlotState::AwaitLogon && slot.fd >= 0) {
            close(slot.fd);
        }
    }
    if (epoll_fd_ >= 0) {
        close(epoll_fd_);
    }
    if (listen_fd_ >= 0) {
        close(listen_fd_);
    }
}

bool TcpGateway::try_next(Command& out) noexcept {
    if (!backpressure_allows_reading()) {
        // Paused: keep accepting and noting readiness, read nothing.
        poll_events();
        return false;
    }
    if (ready_count_ == 0 || since_poll_ >= config_.poll_every) {
        poll_events();
        since_poll_ = 0;
    }
    if (ready_count_ == 0) {
        return false;
    }
    if (step(out)) {
        ++since_poll_;
        ++pushed_since_probe_;
        return true;
    }
    return false;
}

bool TcpGateway::backpressure_allows_reading() noexcept {
    if (!probe_) {
        return true;
    }
    if (paused_) {
        const std::size_t depth = probe_->depth();
        if (depth > config_.low_water) {
            return false;
        }
        paused_ = false;
        stats_.paused_ns += now_ns() - pause_started_ns_;
        last_depth_ = depth;
        pushed_since_probe_ = 0;
        return true;
    }
    // The depth can only have grown by what this thread pushed, so the
    // shared indices are read only once that bound reaches the mark: in
    // normal running, never.
    if (last_depth_ + pushed_since_probe_ < config_.high_water) {
        return true;
    }
    last_depth_ = probe_->depth();
    pushed_since_probe_ = 0;
    if (last_depth_ < config_.high_water) {
        return true;
    }
    paused_ = true;
    pause_started_ns_ = now_ns();
    ++stats_.pauses;
    return false;
}

void TcpGateway::poll_events() noexcept {
    std::array<epoll_event, 64> events;
    // Timeout 0: the gateway owns its core and busy-polls, so a new byte is
    // seen within one loop iteration instead of after a wakeup.
    const int n = epoll_wait(epoll_fd_, events.data(), static_cast<int>(events.size()), 0);
    ++stats_.epoll_waits;
    for (int i = 0; i < n; ++i) {
        const epoll_event& event = events[static_cast<std::size_t>(i)];
        if (event.data.u64 == kListenerTag) {
            accept_connections();
            continue;
        }
        const auto slot_index = static_cast<std::uint32_t>(event.data.u64);
        Slot& slot = slots_[slot_index];
        constexpr std::uint32_t kReadable = EPOLLIN | EPOLLRDHUP | EPOLLHUP | EPOLLERR;
        if ((event.events & kReadable) != 0 &&
            (slot.state == SlotState::AwaitLogon || slot.state == SlotState::Open)) {
            // Readable, hung up or in error: in every case the next recv()
            // says which.
            slot.readable = true;
            mark_ready(slot_index);
            ++stats_.epoll_ready;
        }
        if ((event.events & EPOLLOUT) != 0 && !slot.in_writable &&
            (slot.state == SlotState::Open || slot.state == SlotState::Releasing)) {
            // The publisher writes only to sessions it opened.
            slot.in_writable = true;
            writable_[writable_count_] = slot_index;
            ++writable_count_;
            ++stats_.epoll_writable;
        }
    }
}

void TcpGateway::accept_connections() noexcept {
    while (true) {
        const int fd = accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (fd < 0) {
            return;  // EAGAIN: none left (or a transient error: retry on the next edge)
        }
        const std::optional<std::uint32_t> free = free_slot();
        if (!free) {
            close(fd);
            ++stats_.refused_no_slot;
            continue;
        }
        Slot& slot = slots_[*free];
        set_nodelay(fd);
        epoll_event event{};
        // EPOLLOUT too, once, for the publisher (see gateway.hpp).
        event.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLET;
        event.data.u64 = *free;
        if (epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &event) != 0) {
            close(fd);
            ++stats_.refused_no_slot;
            continue;
        }
        slot.fd = fd;
        slot.state = SlotState::AwaitLogon;
        slot.expected_seq = 1;
        slot.assembler.reset();
        // Bytes may already be waiting; with edge triggering, the edge for
        // them may have come before the registration, so read now.
        slot.readable = true;
        mark_ready(*free);
        ++stats_.accepted;
    }
}

std::optional<std::uint32_t> TcpGateway::free_slot() noexcept {
    for (std::uint32_t i = 0; i < slots_.size(); ++i) {
        Slot& slot = slots_[i];
        if (slot.state == SlotState::Releasing &&
            shared_.slot_released(i).load(std::memory_order_acquire)) {
            // The publisher has closed the fd and forgotten the session.
            slot.state = SlotState::Free;
            slot.fd = -1;
        }
        if (slot.state == SlotState::Free) {
            return i;
        }
    }
    return std::nullopt;
}

std::optional<std::uint16_t> TcpGateway::take_number() noexcept {
    // Round-robin over this gateway's range from where the last search
    // stopped, so a closed number is reused as late as possible.
    // next_number_ is an offset into the range.
    const std::uint32_t first = shared_.first_number();
    const std::uint32_t count = shared_.numbers();
    for (std::uint32_t tried = 0; tried < count; ++tried) {
        const std::uint32_t number = first + next_number_;
        next_number_ = (next_number_ + 1) % count;
        std::atomic<bool>& available = shared_.number_available(number);
        if (available.load(std::memory_order_acquire)) {
            available.store(false, std::memory_order_relaxed);
            return static_cast<std::uint16_t>(number);
        }
    }
    return std::nullopt;
}

void TcpGateway::mark_ready(std::uint32_t slot_index) noexcept {
    Slot& slot = slots_[slot_index];
    if (!slot.in_ready) {
        slot.in_ready = true;
        ready_[ready_count_] = slot_index;
        ++ready_count_;
    }
}

void TcpGateway::unmark_ready(std::size_t position) noexcept {
    slots_[ready_[position]].in_ready = false;
    --ready_count_;
    ready_[position] = ready_[ready_count_];  // swap-remove
}

bool TcpGateway::step(Command& out) noexcept {
    if (cursor_ >= ready_count_) {
        cursor_ = 0;
    }
    const std::size_t position = cursor_;
    const std::uint32_t slot_index = ready_[position];
    Slot& slot = slots_[slot_index];

    while (true) {
        const FrameAssembler::Next frame = slot.assembler.next();
        if (frame.status == FrameStatus::Complete) {
            ++stats_.frames;
            const bool produced = handle_frame(slot_index, frame, out);
            if (slot.state == SlotState::Open || slot.state == SlotState::AwaitLogon) {
                ++cursor_;  // round-robin: the next command comes from the next session
            }
            if (produced) {
                return true;
            }
            if (!slot.in_ready) {
                return false;  // the frame closed the session
            }
            continue;
        }
        if (frame.status == FrameStatus::Malformed) {
            return close_session(slot_index, stats_.closed_malformed, out);
        }
        // NeedMore: read, if the socket may have more.
        slot.assembler.compact();
        if (!slot.readable) {
            unmark_ready(position);
            return false;
        }
        const std::span<std::byte> room = slot.assembler.writable();
        const ssize_t n = recv(slot.fd, room.data(), room.size(), 0);
        ++stats_.recv_calls;
        if (n > 0) {
            const auto size = static_cast<std::size_t>(n);
            slot.assembler.commit(size);
            stats_.recv_bytes += size;
            const auto bucket = static_cast<std::size_t>(std::bit_width(size)) - 1;
            ++stats_.recv_size_log2[std::min(bucket, GatewayStats::kRecvSizeBuckets - 1)];
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            ++stats_.recv_empty;
            slot.readable = false;  // drained: wait for the next edge
            continue;               // (the loop then leaves the ready list)
        }
        if (n < 0 && errno == EINTR) {
            continue;
        }
        return close_session(slot_index, stats_.closed_eof, out);  // EOF or error
    }
}

bool TcpGateway::handle_frame(std::uint32_t slot_index, const FrameAssembler::Next& frame,
                              Command& out) noexcept {
    Slot& slot = slots_[slot_index];
    if (frame.session_seq != slot.expected_seq) {
        return close_session(slot_index, stats_.closed_protocol, out);
    }
    ++slot.expected_seq;
    if (slot.state == SlotState::AwaitLogon) {
        if (frame.type != MsgType::Logon) {
            return close_session(slot_index, stats_.closed_protocol, out);
        }
        return handle_logon(slot_index, frame.frame, out);
    }

    switch (frame.type) {
        case MsgType::NewLimit: {
            const auto m = read_message<NewLimit>(frame.frame);
            if (m.coid > kMaxClientOrderId) {
                return reject(slot, slot_index, m.coid, RejectReason::ClientOrderIdTooLarge,
                              MsgType::NewLimit, out);
            }
            if (m.side != kSideBuy && m.side != kSideSell) {
                return reject(slot, slot_index, m.coid, RejectReason::BadSide, MsgType::NewLimit,
                              out);
            }
            out = Command::add_limit(internal_order_id(slot.number, m.coid),
                                     m.side == kSideBuy ? Side::Buy : Side::Sell, m.price, m.qty);
            break;
        }
        case MsgType::NewMarket: {
            const auto m = read_message<NewMarket>(frame.frame);
            if (m.coid > kMaxClientOrderId) {
                return reject(slot, slot_index, m.coid, RejectReason::ClientOrderIdTooLarge,
                              MsgType::NewMarket, out);
            }
            if (m.side != kSideBuy && m.side != kSideSell) {
                return reject(slot, slot_index, m.coid, RejectReason::BadSide,
                              MsgType::NewMarket, out);
            }
            out = Command::add_market(internal_order_id(slot.number, m.coid),
                                      m.side == kSideBuy ? Side::Buy : Side::Sell, m.qty);
            break;
        }
        case MsgType::Cancel: {
            const auto m = read_message<Cancel>(frame.frame);
            if (m.coid > kMaxClientOrderId) {
                return reject(slot, slot_index, m.coid, RejectReason::ClientOrderIdTooLarge,
                              MsgType::Cancel, out);
            }
            out = Command::cancel(internal_order_id(slot.number, m.coid));
            break;
        }
        case MsgType::Reduce: {
            const auto m = read_message<Reduce>(frame.frame);
            if (m.coid > kMaxClientOrderId) {
                return reject(slot, slot_index, m.coid, RejectReason::ClientOrderIdTooLarge,
                              MsgType::Reduce, out);
            }
            out = Command::reduce(internal_order_id(slot.number, m.coid), m.reduce_by);
            break;
        }
        case MsgType::Logout:
            return close_session(slot_index, stats_.closed_logout, out);
        default:
            // A second Logon: the only other type the decoder lets through.
            return close_session(slot_index, stats_.closed_protocol, out);
    }
    ++stats_.commands;
    return true;
}

bool TcpGateway::handle_logon(std::uint32_t slot_index, std::span<const std::byte> frame,
                              Command& out) noexcept {
    Slot& slot = slots_[slot_index];
    const auto logon = read_message<Logon>(frame);
    if (logon.flags != 0) {
        return close_session(slot_index, stats_.closed_protocol, out);
    }
    const std::optional<std::uint16_t> number = take_number();
    if (!number) {
        // Every connection number is held by an open session or by orders
        // still resting from a closed one: reusing one would hand those
        // orders to this client.
        return close_session(slot_index, stats_.refused_no_number, out);
    }
    slot.number = *number;
    slot.state = SlotState::Open;
    // Before the push (which is a release store): the publisher sets it back
    // to true only after the SessionClose that follows.
    shared_.slot_released(slot_index).store(false, std::memory_order_relaxed);
    Control control;
    control.kind = ControlKind::SessionOpen;
    control.slot = slot_index;
    control.number = slot.number;
    control.fd = slot.fd;
    out = encode_control(control);
    ++stats_.logons;
    return true;
}

bool TcpGateway::reject(Slot& slot, std::uint32_t slot_index, std::uint64_t coid,
                        RejectReason reason, MsgType type, Command& out) noexcept {
    Control control;
    control.kind = ControlKind::Reject;
    control.slot = slot_index;
    control.number = slot.number;
    control.coid = coid;
    control.reason = reason;
    control.rejected_type = type;
    out = encode_control(control);
    ++stats_.gateway_rejects;
    return true;
}

bool TcpGateway::close_session(std::uint32_t slot_index, std::uint64_t& reason_counter,
                               Command& out) noexcept {
    Slot& slot = slots_[slot_index];
    ++reason_counter;
    for (std::size_t i = 0; i < ready_count_; ++i) {
        if (ready_[i] == slot_index) {
            unmark_ready(i);
            break;
        }
    }
    slot.readable = false;
    if (slot.state == SlotState::AwaitLogon) {
        // The publisher never heard of it: the gateway still owns the fd.
        // close() also removes it from epoll (it is never dup'd).
        close(slot.fd);
        slot.fd = -1;
        slot.state = SlotState::Free;
        return false;
    }
    // Open: the publisher owns the fd from here and closes it once it has
    // processed this message, then releases the slot. It stays registered
    // with epoll until then, so EPOLLOUT can still drain what the publisher
    // has queued for it; its EPOLLIN is ignored from here on.
    slot.state = SlotState::Releasing;
    Control control;
    control.kind = ControlKind::SessionClose;
    control.slot = slot_index;
    control.number = slot.number;
    out = encode_control(control);
    return true;
}

}  // namespace tachyon::net
