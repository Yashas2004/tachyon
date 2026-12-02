#include "tachyon/net/codec.hpp"
#include "tachyon/net/protocol.hpp"

#include <gtest/gtest.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>

namespace tachyon::net {
namespace {

// Encodes, frames and decodes one message, and checks that every byte
// survives. The structs have unique object representations (no padding),
// so equal bytes means equal messages.
template <typename M>
void expect_round_trip(M message, Direction direction, std::uint32_t seq) {
    stamp_header(message, seq);
    std::array<std::byte, 64> buffer{};
    ASSERT_EQ(write_message(message, buffer), sizeof(M));

    const FrameInfo info = decode_frame(std::span(buffer).first(sizeof(M)), direction);
    ASSERT_EQ(info.status, FrameStatus::Complete);
    EXPECT_EQ(info.type, M::kType);
    EXPECT_EQ(info.size, sizeof(M));
    EXPECT_EQ(info.session_seq, seq);

    const M decoded = read_message<M>(buffer);
    EXPECT_EQ(std::memcmp(&decoded, &message, sizeof(M)), 0);
    EXPECT_EQ(decoded.header.length, sizeof(M));
    EXPECT_EQ(decoded.header.version, kProtocolVersion);

    // Every strict prefix is incomplete, never malformed.
    for (std::size_t n = 0; n < sizeof(M); ++n) {
        EXPECT_EQ(decode_frame(std::span(buffer).first(n), direction).status,
                  FrameStatus::NeedMore)
            << n << " bytes";
    }
}

TEST(NetProtocol, InboundMessagesRoundTrip) {
    constexpr auto in = Direction::ClientToServer;
    expect_round_trip(Logon{}, in, 1);
    NewLimit limit;
    limit.coid = (std::uint64_t{1} << 48) - 1;
    limit.price = -12345;
    limit.qty = 0xFFFF'FFFFU;
    limit.side = kSideSell;
    expect_round_trip(limit, in, 2);
    NewMarket market;
    market.coid = 77;
    market.qty = 5;
    market.side = kSideBuy;
    expect_round_trip(market, in, 3);
    Cancel cancel;
    cancel.coid = 0xDEAD'BEEF;
    expect_round_trip(cancel, in, 4);
    Reduce reduce;
    reduce.coid = 9;
    reduce.reduce_by = 3;
    expect_round_trip(reduce, in, 5);
    expect_round_trip(Logout{}, in, 0xFFFF'FFFFU);
}

TEST(NetProtocol, OutboundMessagesRoundTrip) {
    constexpr auto out = Direction::ServerToClient;
    LogonAck ack;
    ack.session_id = 0xBEEF;
    expect_round_trip(ack, out, 1);
    Accepted accepted;
    accepted.coid = 1;
    accepted.price = 100;
    accepted.qty = 10;
    accepted.side = kSideSell;
    accepted.order_type = kOrderTypeMarket;
    expect_round_trip(accepted, out, 2);
    Fill fill;
    fill.coid = 2;
    fill.price = -1;
    fill.qty = 4;
    fill.side = kSideBuy;
    fill.liquidity = kLiquidityTaker;
    fill.order_type = kOrderTypeLimit;
    expect_round_trip(fill, out, 3);
    Cancelled cancelled;
    cancelled.coid = 3;
    cancelled.price = 0;
    cancelled.qty = 6;
    cancelled.order_type = kOrderTypeMarket;
    expect_round_trip(cancelled, out, 4);
    Reduced reduced;
    reduced.coid = 4;
    reduced.qty = 7;
    expect_round_trip(reduced, out, 5);
    Rejected rejected;
    rejected.coid = ~std::uint64_t{0};
    rejected.reason = RejectReason::ClientOrderIdTooLarge;
    rejected.rejected_type = MsgType::NewLimit;
    expect_round_trip(rejected, out, 6);
}

TEST(NetProtocol, WireBytesMatchTheSpec) {
    // Spot-check the documented byte layout directly, independent of the
    // structs: NewLimit, docs/protocol.md.
    NewLimit limit;
    limit.coid = 0x0102030405060708ULL;
    limit.price = 0x1112131415161718LL;
    limit.qty = 0x21222324U;
    limit.side = kSideSell;
    stamp_header(limit, 0x31323334U);
    std::array<std::byte, sizeof(NewLimit)> bytes{};
    ASSERT_EQ(write_message(limit, bytes), 32U);
    const std::array<std::uint8_t, 32> want = {
        32,   0,    2,    1,    0x34, 0x33, 0x32, 0x31,  // length, type, version, seq
        0x08, 0x07, 0x06, 0x05, 0x04, 0x03, 0x02, 0x01,  // coid
        0x18, 0x17, 0x16, 0x15, 0x14, 0x13, 0x12, 0x11,  // price
        0x24, 0x23, 0x22, 0x21, 1,    0,    0,    0,     // qty, side, padding
    };
    for (std::size_t i = 0; i < want.size(); ++i) {
        EXPECT_EQ(std::to_integer<std::uint8_t>(bytes[i]), want[i]) << "byte " << i;
    }
}

std::array<std::byte, 32> cancel_bytes() {
    Cancel cancel;
    cancel.coid = 5;
    stamp_header(cancel, 1);
    std::array<std::byte, 32> bytes{};
    (void)write_message(cancel, bytes);
    return bytes;
}

TEST(NetProtocol, RejectsBadHeaders) {
    constexpr auto in = Direction::ClientToServer;
    {
        auto bytes = cancel_bytes();
        bytes[0] = std::byte{24};  // length of another type
        EXPECT_EQ(decode_frame(bytes, in).status, FrameStatus::Malformed);
    }
    {
        auto bytes = cancel_bytes();
        bytes[0] = std::byte{0xFF};  // absurd length: never waits for it
        bytes[1] = std::byte{0xFF};
        EXPECT_EQ(decode_frame(std::span(bytes).first(8), in).status, FrameStatus::Malformed);
    }
    {
        auto bytes = cancel_bytes();
        bytes[3] = std::byte{2};  // version
        EXPECT_EQ(decode_frame(bytes, in).status, FrameStatus::Malformed);
    }
    {
        auto bytes = cancel_bytes();
        bytes[2] = std::byte{99};  // unknown type
        EXPECT_EQ(decode_frame(bytes, in).status, FrameStatus::Malformed);
    }
    {
        // A valid server message sent by a client is malformed, and vice
        // versa.
        auto bytes = cancel_bytes();
        EXPECT_EQ(decode_frame(bytes, Direction::ServerToClient).status, FrameStatus::Malformed);
        LogonAck ack;
        stamp_header(ack, 1);
        std::array<std::byte, 16> ack_bytes{};
        (void)write_message(ack, ack_bytes);
        EXPECT_EQ(decode_frame(ack_bytes, in).status, FrameStatus::Malformed);
    }
}

TEST(NetProtocol, WriteNeedsRoomForTheWholeMessage) {
    Fill fill;
    stamp_header(fill, 1);
    std::array<std::byte, 31> small{};
    EXPECT_EQ(write_message(fill, small), 0U);
    for (const std::byte b : small) {
        EXPECT_EQ(b, std::byte{0}) << "nothing is written when it does not fit";
    }
}

}  // namespace
}  // namespace tachyon::net
