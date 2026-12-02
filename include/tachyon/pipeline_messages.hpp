#pragma once

// The messages that flow through the matching pipeline (pipeline.hpp):
//
//   gateway --Command--> book --Outbound--> publisher
//
// Both are trivially copyable, fixed-size records so SpscRing can move them
// with a plain memcpy, and neither holds a pointer, so nothing in a message
// refers to memory owned by another thread.

#include "tachyon/events.hpp"
#include "tachyon/order_book.hpp"
#include "tachyon/types.hpp"

#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <type_traits>

namespace tachyon {

enum class CommandType : std::uint8_t {
    AddLimit,
    AddMarket,
    Cancel,
    Reduce,
    // In-band end of stream: the book stage forwards it to the publisher as
    // an Outbound with kEndOfStream and exits. Because it travels through
    // the same FIFO rings as everything else, every command sent before it
    // is fully processed and published first; a separate stop flag could
    // overtake messages still in flight.
    Shutdown,
    // Not a book operation: the book stage forwards it to the publisher
    // unchanged, as an Outbound with kPassthrough, in its place in the
    // stream. It carries three opaque values for whatever drives the
    // pipeline (the network layer uses it for session open and close and
    // for its own rejects), so control messages reach the publisher in
    // order with the events around them, without the engine knowing what
    // they mean.
    Passthrough,
};

// One request to the book.
//
// 32 bytes, so two commands share a cache line: the book stage's batch pop
// of 64 commands touches 32 lines. There is no sequence number: the command
// ring is FIFO and has exactly one producer, so the book stage's own count of
// commands popped is the gateway's count of commands pushed.
//
// Fields by type (unused fields are zero):
//   AddLimit     id, side, price, qty
//   AddMarket    id, side, qty
//   Cancel       id
//   Reduce       id, qty = amount to reduce by
//   Passthrough  id = a, price = b (bit-cast), qty = c: opaque payload
struct Command {
    CommandType type = CommandType::AddLimit;
    Side side = Side::Buy;
    std::uint16_t reserved = 0;  // explicit padding, always zero
    Qty qty = 0;
    OrderId id = 0;
    Price price = 0;
    // When the command entered the system, in steady_clock nanoseconds, or 0
    // if this command is not being timed (see PipelineConfig::stamp_every).
    std::uint64_t ingress_ns = 0;

    friend bool operator==(const Command&, const Command&) = default;

    [[nodiscard]] static constexpr Command add_limit(OrderId id, Side side, Price price,
                                                     Qty qty) noexcept {
        Command c;
        c.type = CommandType::AddLimit;
        c.id = id;
        c.side = side;
        c.price = price;
        c.qty = qty;
        return c;
    }
    [[nodiscard]] static constexpr Command add_market(OrderId id, Side side, Qty qty) noexcept {
        Command c;
        c.type = CommandType::AddMarket;
        c.id = id;
        c.side = side;
        c.qty = qty;
        return c;
    }
    [[nodiscard]] static constexpr Command cancel(OrderId id) noexcept {
        Command c;
        c.type = CommandType::Cancel;
        c.id = id;
        return c;
    }
    [[nodiscard]] static constexpr Command reduce(OrderId id, Qty reduce_by) noexcept {
        Command c;
        c.type = CommandType::Reduce;
        c.id = id;
        c.qty = reduce_by;
        return c;
    }
    [[nodiscard]] static constexpr Command passthrough(std::uint64_t a, std::uint64_t b,
                                                       std::uint32_t c) noexcept {
        Command cmd;
        cmd.type = CommandType::Passthrough;
        cmd.id = a;
        cmd.price = std::bit_cast<Price>(b);
        cmd.qty = c;
        return cmd;
    }
    [[nodiscard]] static constexpr Command shutdown() noexcept {
        Command c;
        c.type = CommandType::Shutdown;
        return c;
    }
};

static_assert(std::is_trivially_copyable_v<Command>);
static_assert(sizeof(Command) == 32, "Command layout changed: two per cache line no longer holds");

// Command sequence numbers, as carried in Outbound::seq.
//
// 32 bits, and they wrap: at 10M commands/s a uint32 wraps after
// 2^32 / 10^7 s, about 7.2 minutes, well within one trading session. So a
// seq must never be compared with < or >. Compare with seq_distance, which
// is unsigned arithmetic modulo 2^32 and therefore correct across the wrap
// as long as the two seqs are less than 2^32 commands apart.
//
// Why not 64 bits: Outbound would grow past 48 bytes (see below) for a field
// whose only use is checking order and boundaries, where a modular distance
// is enough.
using Seq = std::uint32_t;

// How many commands `to` is after `from`, modulo 2^32. Wrap-safe: the
// subtraction is done in unsigned 32-bit arithmetic, so
// seq_distance(0xFFFFFFFF, 0) == 1.
[[nodiscard]] constexpr Seq seq_distance(Seq from, Seq to) noexcept {
    return static_cast<Seq>(to - from);
}

// One event from the book, with the command it belongs to.
//
// 48 bytes: the 32-byte Event plus what the publisher needs to know about
// the command that caused it. 48 does not divide 64, so one slot in four
// straddles two cache lines. Padding to 64 would keep every slot on one line
// but move 33% more bytes through the ring for every event. 48 was chosen
// without measuring the alternative; it is a candidate for a later
// experiment.
struct Outbound {
    // Set on the last event a command produced. Every command produces at
    // least one event, so every command has exactly one such event, and the
    // publisher can tell when a command is complete without an extra message.
    static constexpr std::uint8_t kLastOfCommand = 1U << 0;
    // Set on the single final message, after the book stage saw Shutdown.
    // Its event field is meaningless.
    static constexpr std::uint8_t kEndOfStream = 1U << 1;
    // A forwarded Passthrough command, not a book event (it also has
    // kLastOfCommand: it is its command's only message). Its payload is in
    // passthrough_a/b/c(); the rest of `event` is zero.
    static constexpr std::uint8_t kPassthrough = 1U << 2;

    Event event;
    std::uint64_t ingress_ns = 0;  // copied from the command
    Seq seq = 0;                   // index of the command, wrapping (see Seq)
    std::uint8_t flags = 0;
    // The type of the command that produced this message. The event alone
    // does not always say: a rejected AddLimit at price 0 and a rejected
    // Reduce can carry identical Rejected events.
    CommandType command_type = CommandType::AddLimit;
    std::uint8_t reserved[2] = {};  // explicit padding, always zero

    [[nodiscard]] bool last_of_command() const noexcept { return (flags & kLastOfCommand) != 0; }
    [[nodiscard]] bool end_of_stream() const noexcept { return (flags & kEndOfStream) != 0; }
    [[nodiscard]] bool passthrough() const noexcept { return (flags & kPassthrough) != 0; }

    // The payload of a forwarded Command::passthrough(a, b, c), stored in
    // event fields the book never sets on this message.
    [[nodiscard]] std::uint64_t passthrough_a() const noexcept { return event.order_id; }
    [[nodiscard]] std::uint64_t passthrough_b() const noexcept { return event.maker_id; }
    [[nodiscard]] std::uint32_t passthrough_c() const noexcept { return event.qty; }
};

static_assert(std::is_trivially_copyable_v<Outbound>);
static_assert(sizeof(Outbound) == 48);

// Applies a command to a book. One switch on a one-byte tag: no virtual
// call, and the book's methods inline into each case.
// Shutdown and Passthrough are not book operations; the caller handles them
// before calling.
template <EventSink Sink>
Status apply(OrderBook<Sink>& book, const Command& command) noexcept {
    switch (command.type) {
        case CommandType::AddLimit:
            return book.add_limit(command.id, command.side, command.price, command.qty);
        case CommandType::AddMarket:
            return book.add_market(command.id, command.side, command.qty);
        case CommandType::Cancel:
            return book.cancel(command.id);
        case CommandType::Reduce:
            return book.reduce(command.id, command.qty);
        case CommandType::Shutdown:
        case CommandType::Passthrough:
            break;
    }
    assert(false && "apply() called with a Shutdown or Passthrough command");
    return Status::Ok;
}

}  // namespace tachyon
