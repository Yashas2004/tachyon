#pragma once

// Wire messages of the order entry protocol, version 1. The specification
// is docs/protocol.md; this header is its C++ form, and the static_asserts
// below pin every size and offset to the tables there.
//
// Each struct is the exact wire layout: fields at natural alignment, every
// gap an explicit zero-filled padding field. has_unique_object_representations
// fails to compile if the compiler adds hidden padding, which would otherwise
// leak uninitialised bytes onto the wire and make a struct's bytes differ
// from the frame it was decoded from. Structs are copied to and from the
// byte stream with memcpy (codec.hpp), never by casting a buffer pointer:
// that would break strict aliasing and alignment rules.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace tachyon::net {

// Fields are stored in host order, so the host must be little-endian, as
// x86-64 and AArch64 Linux are. A big-endian port would byte-swap in the
// codec's encode and decode functions.
static_assert(std::endian::native == std::endian::little,
              "the wire format is little-endian; add byte swapping to the codec");

inline constexpr std::uint8_t kProtocolVersion = 1;

enum class MsgType : std::uint8_t {
    // Client to server.
    Logon = 1,
    NewLimit = 2,
    NewMarket = 3,
    Cancel = 4,
    Reduce = 5,
    Logout = 6,
    // Server to client.
    LogonAck = 129,
    Accepted = 130,
    Fill = 131,
    Cancelled = 132,
    Reduced = 133,
    Rejected = 134,
};

// Wire values of the Rejected reason. 1-5 are the book's Status values
// (types.hpp); 64 and up are the gateway's own.
enum class RejectReason : std::uint8_t {
    ZeroQuantity = 1,
    PriceOutOfRange = 2,
    DuplicateOrderId = 3,
    UnknownOrderId = 4,
    BookFull = 5,
    ClientOrderIdTooLarge = 64,
    BadSide = 65,
};

inline constexpr std::uint8_t kSideBuy = 0;
inline constexpr std::uint8_t kSideSell = 1;
inline constexpr std::uint8_t kOrderTypeLimit = 0;
inline constexpr std::uint8_t kOrderTypeMarket = 1;
inline constexpr std::uint8_t kLiquidityMaker = 0;
inline constexpr std::uint8_t kLiquidityTaker = 1;

struct Header {
    std::uint16_t length = 0;  // whole frame, header included
    MsgType type = MsgType::Logon;
    std::uint8_t version = kProtocolVersion;
    std::uint32_t session_seq = 0;
};

// ---- Client to server ----

struct Logon {
    static constexpr MsgType kType = MsgType::Logon;
    Header header;
    std::uint32_t flags = 0;
    std::uint32_t reserved = 0;
};

struct NewLimit {
    static constexpr MsgType kType = MsgType::NewLimit;
    Header header;
    std::uint64_t coid = 0;
    std::int64_t price = 0;
    std::uint32_t qty = 0;
    std::uint8_t side = kSideBuy;
    std::uint8_t pad[3] = {};
};

struct NewMarket {
    static constexpr MsgType kType = MsgType::NewMarket;
    Header header;
    std::uint64_t coid = 0;
    std::uint32_t qty = 0;
    std::uint8_t side = kSideBuy;
    std::uint8_t pad[3] = {};
};

struct Cancel {
    static constexpr MsgType kType = MsgType::Cancel;
    Header header;
    std::uint64_t coid = 0;
};

struct Reduce {
    static constexpr MsgType kType = MsgType::Reduce;
    Header header;
    std::uint64_t coid = 0;
    std::uint32_t reduce_by = 0;
    std::uint32_t pad = 0;
};

struct Logout {
    static constexpr MsgType kType = MsgType::Logout;
    Header header;
};

// ---- Server to client ----

struct LogonAck {
    static constexpr MsgType kType = MsgType::LogonAck;
    Header header;
    std::uint16_t session_id = 0;
    std::uint8_t pad[6] = {};
};

struct Accepted {
    static constexpr MsgType kType = MsgType::Accepted;
    Header header;
    std::uint64_t coid = 0;
    std::int64_t price = 0;
    std::uint32_t qty = 0;
    std::uint8_t side = kSideBuy;
    std::uint8_t order_type = kOrderTypeLimit;
    std::uint8_t pad[2] = {};
};

struct Fill {
    static constexpr MsgType kType = MsgType::Fill;
    Header header;
    std::uint64_t coid = 0;
    std::int64_t price = 0;
    std::uint32_t qty = 0;
    std::uint8_t side = kSideBuy;
    std::uint8_t liquidity = kLiquidityMaker;
    std::uint8_t order_type = kOrderTypeLimit;
    std::uint8_t pad = 0;
};

struct Cancelled {
    static constexpr MsgType kType = MsgType::Cancelled;
    Header header;
    std::uint64_t coid = 0;
    std::int64_t price = 0;
    std::uint32_t qty = 0;  // quantity removed
    std::uint8_t order_type = kOrderTypeLimit;
    std::uint8_t pad[3] = {};
};

struct Reduced {
    static constexpr MsgType kType = MsgType::Reduced;
    Header header;
    std::uint64_t coid = 0;
    std::uint32_t qty = 0;  // new remaining quantity
    std::uint32_t pad = 0;
};

struct Rejected {
    static constexpr MsgType kType = MsgType::Rejected;
    Header header;
    std::uint64_t coid = 0;
    RejectReason reason = RejectReason::ZeroQuantity;
    MsgType rejected_type = MsgType::NewLimit;
    std::uint8_t pad[6] = {};
};

// ---- Layout checks: sizes and offsets from docs/protocol.md ----

template <typename M>
inline constexpr bool kWireSafe =
    std::is_trivially_copyable_v<M> && std::is_standard_layout_v<M> &&
    std::has_unique_object_representations_v<M>;

static_assert(sizeof(Header) == 8 && kWireSafe<Header>);
static_assert(offsetof(Header, type) == 2 && offsetof(Header, version) == 3 &&
              offsetof(Header, session_seq) == 4);

static_assert(sizeof(Logon) == 16 && kWireSafe<Logon>);
static_assert(offsetof(Logon, flags) == 8);
static_assert(sizeof(NewLimit) == 32 && kWireSafe<NewLimit>);
static_assert(offsetof(NewLimit, coid) == 8 && offsetof(NewLimit, price) == 16 &&
              offsetof(NewLimit, qty) == 24 && offsetof(NewLimit, side) == 28);
static_assert(sizeof(NewMarket) == 24 && kWireSafe<NewMarket>);
static_assert(offsetof(NewMarket, qty) == 16 && offsetof(NewMarket, side) == 20);
static_assert(sizeof(Cancel) == 16 && kWireSafe<Cancel>);
static_assert(sizeof(Reduce) == 24 && kWireSafe<Reduce>);
static_assert(offsetof(Reduce, reduce_by) == 16);
static_assert(sizeof(Logout) == 8 && kWireSafe<Logout>);

static_assert(sizeof(LogonAck) == 16 && kWireSafe<LogonAck>);
static_assert(offsetof(LogonAck, session_id) == 8);
static_assert(sizeof(Accepted) == 32 && kWireSafe<Accepted>);
static_assert(offsetof(Accepted, qty) == 24 && offsetof(Accepted, side) == 28 &&
              offsetof(Accepted, order_type) == 29);
static_assert(sizeof(Fill) == 32 && kWireSafe<Fill>);
static_assert(offsetof(Fill, side) == 28 && offsetof(Fill, liquidity) == 29 &&
              offsetof(Fill, order_type) == 30);
static_assert(sizeof(Cancelled) == 32 && kWireSafe<Cancelled>);
static_assert(offsetof(Cancelled, qty) == 24 && offsetof(Cancelled, order_type) == 28);
static_assert(sizeof(Reduced) == 24 && kWireSafe<Reduced>);
static_assert(offsetof(Reduced, qty) == 16);
static_assert(sizeof(Rejected) == 24 && kWireSafe<Rejected>);
static_assert(offsetof(Rejected, reason) == 16 && offsetof(Rejected, rejected_type) == 17);

}  // namespace tachyon::net
