#pragma once

// Framing, decoding and encoding for the order entry protocol
// (protocol.hpp, docs/protocol.md).
//
// Decoding is two steps. decode_frame() looks only at the 8-byte header and
// decides whether a whole, valid frame is present; only after it says so
// does read_message() memcpy the frame into its struct. Nothing past the
// header is read before the length and type are known to be valid, so a
// hostile or corrupt length can never cause a read past the bytes received.
//
// No allocation, no exceptions, and every function is noexcept: the gateway
// calls these for every frame.

#include "tachyon/net/protocol.hpp"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

namespace tachyon::net {

enum class Direction : std::uint8_t { ClientToServer, ServerToClient };

// The fixed size of a message type in the given direction, or 0 if the
// type does not exist there (a client may not send LogonAck, for one).
[[nodiscard]] constexpr std::size_t message_size(MsgType type, Direction direction) noexcept {
    if (direction == Direction::ClientToServer) {
        switch (type) {
            case MsgType::Logon: return sizeof(Logon);
            case MsgType::NewLimit: return sizeof(NewLimit);
            case MsgType::NewMarket: return sizeof(NewMarket);
            case MsgType::Cancel: return sizeof(Cancel);
            case MsgType::Reduce: return sizeof(Reduce);
            case MsgType::Logout: return sizeof(Logout);
            default: return 0;
        }
    }
    switch (type) {
        case MsgType::LogonAck: return sizeof(LogonAck);
        case MsgType::Accepted: return sizeof(Accepted);
        case MsgType::Fill: return sizeof(Fill);
        case MsgType::Cancelled: return sizeof(Cancelled);
        case MsgType::Reduced: return sizeof(Reduced);
        case MsgType::Rejected: return sizeof(Rejected);
        default: return 0;
    }
}

// The largest message in either direction: a receive buffer must hold at
// least one.
inline constexpr std::size_t kMaxMessageSize = 32;

enum class FrameStatus : std::uint8_t {
    NeedMore,   // valid so far, but the frame is not complete yet
    Complete,   // a whole valid frame is at the start of the bytes
    Malformed,  // unknown type, wrong version or wrong length: unrecoverable
};

struct FrameInfo {
    FrameStatus status = FrameStatus::NeedMore;
    MsgType type = MsgType::Logon;
    std::size_t size = 0;  // frame size when Complete
    std::uint32_t session_seq = 0;
};

// Checks the frame at the start of `bytes`, in the order the protocol
// specifies: header present, type known, version 1, length exact, then the
// whole frame present. A frame that fails a check cannot be resynchronised
// (no later boundary can be trusted), so Malformed means "close the
// connection".
[[nodiscard]] inline FrameInfo decode_frame(std::span<const std::byte> bytes,
                                            Direction direction) noexcept {
    FrameInfo info;
    if (bytes.size() < sizeof(Header)) {
        return info;  // NeedMore
    }
    Header header;
    std::memcpy(&header, bytes.data(), sizeof(header));
    const std::size_t expected = message_size(header.type, direction);
    if (expected == 0 || header.version != kProtocolVersion || header.length != expected) {
        info.status = FrameStatus::Malformed;
        return info;
    }
    if (bytes.size() < expected) {
        return info;  // NeedMore
    }
    info.status = FrameStatus::Complete;
    info.type = header.type;
    info.size = expected;
    info.session_seq = header.session_seq;
    return info;
}

// Copies a frame that decode_frame() reported Complete with type M::kType
// into its struct. Precondition: frame.size() >= sizeof(M).
template <typename M>
[[nodiscard]] M read_message(std::span<const std::byte> frame) noexcept {
    static_assert(kWireSafe<M>);
    M message;
    std::memcpy(&message, frame.data(), sizeof(M));
    return message;
}

// Fills in a message's header: its type, its size and the sequence number.
template <typename M>
void stamp_header(M& message, std::uint32_t session_seq) noexcept {
    message.header.length = static_cast<std::uint16_t>(sizeof(M));
    message.header.type = M::kType;
    message.header.version = kProtocolVersion;
    message.header.session_seq = session_seq;
}

// Writes a message, header already stamped, to the start of `out`. Returns
// the bytes written, or 0 if `out` is too small (nothing is written then).
template <typename M>
[[nodiscard]] std::size_t write_message(const M& message, std::span<std::byte> out) noexcept {
    static_assert(kWireSafe<M>);
    if (out.size() < sizeof(M)) {
        return 0;
    }
    std::memcpy(out.data(), &message, sizeof(M));
    return sizeof(M);
}

}  // namespace tachyon::net
