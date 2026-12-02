#pragma once

// Session control messages from the gateway to the publisher, carried
// through the pipeline as Passthrough commands (pipeline_messages.hpp), so
// the publisher sees each one in its place among the session's events:
//
//   SessionOpen   after a valid Logon. Hands the socket to the publisher,
//                 which answers with LogonAck and from then on owns the
//                 fd's close().
//   SessionClose  after Logout, EOF, an error or a protocol violation. The
//                 gateway has already stopped reading; the publisher sends
//                 what it still has buffered, closes the fd and releases
//                 the slot.
//   Reject        a request the gateway refused itself (client order id too
//                 large, bad side), reported like any other reject.
//
// Packing into the three opaque Passthrough fields:
//   a  SessionOpen: the fd. Reject: the client order id as sent.
//   b  (connection number << 32) | slot
//   c  kind | reason << 8 | rejected type << 16

#include "tachyon/net/protocol.hpp"
#include "tachyon/pipeline_messages.hpp"

#include <cstdint>

namespace tachyon::net {

enum class ControlKind : std::uint8_t { SessionOpen = 1, SessionClose = 2, Reject = 3 };

struct Control {
    ControlKind kind = ControlKind::SessionOpen;
    std::uint32_t slot = 0;
    std::uint16_t number = 0;  // connection number (session_id on the wire)
    int fd = -1;               // SessionOpen only
    std::uint64_t coid = 0;    // Reject only
    RejectReason reason = RejectReason::ZeroQuantity;  // Reject only
    MsgType rejected_type = MsgType::NewLimit;         // Reject only
};

[[nodiscard]] constexpr Command encode_control(const Control& control) noexcept {
    std::uint64_t a = 0;
    if (control.kind == ControlKind::SessionOpen) {
        a = static_cast<std::uint64_t>(static_cast<std::uint32_t>(control.fd));
    } else if (control.kind == ControlKind::Reject) {
        a = control.coid;
    }
    const std::uint64_t b = (std::uint64_t{control.number} << 32) | control.slot;
    const std::uint32_t c = std::uint32_t{static_cast<std::uint8_t>(control.kind)} |
                            (std::uint32_t{static_cast<std::uint8_t>(control.reason)} << 8) |
                            (std::uint32_t{static_cast<std::uint8_t>(control.rejected_type)} << 16);
    return Command::passthrough(a, b, c);
}

[[nodiscard]] inline Control decode_control(const Outbound& message) noexcept {
    Control control;
    const std::uint64_t a = message.passthrough_a();
    const std::uint64_t b = message.passthrough_b();
    const std::uint32_t c = message.passthrough_c();
    control.kind = static_cast<ControlKind>(c & 0xFFU);
    control.reason = static_cast<RejectReason>((c >> 8) & 0xFFU);
    control.rejected_type = static_cast<MsgType>((c >> 16) & 0xFFU);
    control.slot = static_cast<std::uint32_t>(b & 0xFFFF'FFFFU);
    control.number = static_cast<std::uint16_t>(b >> 32);
    if (control.kind == ControlKind::SessionOpen) {
        control.fd = static_cast<int>(static_cast<std::uint32_t>(a));
    } else if (control.kind == ControlKind::Reject) {
        control.coid = a;
    }
    return control;
}

// ---- Internal order ids ----
//
// An order's id inside the engine is (connection number << 48) | client
// order id. Client ids are scoped to their session, so two sessions may
// both use coid 1; prefixing the connection number keeps them apart
// without a lookup table: the book and its OrderIdMap see plain distinct
// 64-bit ids and need no change, and mapping back is a shift and a mask.
//
// It also limits how far a hostile client can steer the book's id hash
// (the Phase 2 hash-flooding concern): it chooses only the low 48 bits and
// the server fixes the top 16. That narrows the attack, but 48 chosen bits
// are still plenty to search for colliding ids against a known, unkeyed
// hash, so this is a mitigation, not a defence; a keyed hash would be.
inline constexpr unsigned kNumberShift = 48;
inline constexpr std::uint64_t kMaxClientOrderId = (std::uint64_t{1} << kNumberShift) - 1;

[[nodiscard]] constexpr OrderId internal_order_id(std::uint16_t number,
                                                  std::uint64_t coid) noexcept {
    return (std::uint64_t{number} << kNumberShift) | coid;
}
[[nodiscard]] constexpr std::uint16_t number_of(OrderId id) noexcept {
    return static_cast<std::uint16_t>(id >> kNumberShift);
}
[[nodiscard]] constexpr std::uint64_t coid_of(OrderId id) noexcept {
    return id & kMaxClientOrderId;
}

}  // namespace tachyon::net
