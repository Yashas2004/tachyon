# Order entry protocol, version 1

This is the binary protocol clients use to send orders to `tachyon_server` over TCP and to receive execution reports. It is implemented in `net/` (`tachyon::net`); the engine itself knows nothing about it.

## Design goals

- **Fixed-size messages.** Every message type has exactly one size, so a frame is validated by comparing two integers before any payload byte is read, and decoding is a single `memcpy` into a struct.
- **Little-endian, no implicit padding.**
  - Every field is at its natural alignment, and every gap is an explicit, zero-filled padding field.
  - So the C++ structs are the wire layout. Each one is checked with `static_assert`s on its size and on `std::has_unique_object_representations_v`, which fails if the compiler inserts padding.
  - The implementation `static_assert`s a little-endian host. A big-endian port would byte-swap in its encode and decode functions.
- **No variable-length fields,** so there are no length-dependent parsing paths.

## Transport

- **Connection:** one TCP connection is one session. The server sets `TCP_NODELAY`, so small reports are not held back by Nagle's algorithm.
- **Byte stream:** messages are written back to back with no delimiter. A read may return part of a message or several messages; the `length` field frames them.

## Header (8 bytes, at the start of every message)

| Offset | Size | Field | Meaning |
|---:|---:|---|---|
| 0 | 2 | `length` | u16, the size of the whole message including this header |
| 2 | 1 | `type` | u8, message type (below) |
| 3 | 1 | `version` | u8, always 1 |
| 4 | 4 | `session_seq` | u32, per-direction sequence number (below) |

**A receiver validates in this order, before reading anything past the header:**
1. At least 8 bytes are available; otherwise it waits for more.
2. `type` is known for this direction.
3. `version == 1`.
4. `length` equals the fixed size of `type`.
5. The whole message is available; otherwise it waits for more.

The server closes the connection on any failure of checks 2–4. A frame that fails them cannot be resynchronised: once a length is wrong, the stream has no reliable next boundary.

### Sequence numbers

- **Client to server:**
  - Every message after the TCP connect carries `session_seq` = the previous message's value + 1, starting at 1 for Logon.
  - A gap or repeat closes the connection.
  - This catches client bugs; it is not a replay mechanism.
- **Server to client:** the same rule, counted independently. The server's first message is LogonAck with `session_seq = 1`.
- **Wraparound:** both counters are u32 and wrap after 2^32 messages. Comparisons use unsigned modular difference.

## Session lifecycle

1. **Logon.**
   - The client connects and sends Logon. Any other message first closes the connection.
   - The server answers with LogonAck, which carries the `session_id` this session's orders are bound to (see Order ids).
2. **Orders.** The client sends NewLimit, NewMarket, Cancel and Reduce. Every request gets at least one report.
3. **Logout.**
   - The client sends Logout, or simply closes the connection.
   - The server delivers every report already produced for the session, then closes. A slow-consumer disconnect may cut this short (see below).

**Resting orders outlive their session.** Version 1 has no cancel-on-disconnect, no mass cancel and no report replay. An order still resting when its session ends stays in the book and can trade, but its reports go nowhere. A reconnecting client gets a new `session_id` and cannot see or cancel its old orders. Mass cancel and cancel-on-disconnect, plus replay on reconnect, are the production fix (see [network.md](network.md)).

## Order ids

- **Client order ids (`coid`) are u64 values chosen by the client and scoped to its session.**
  - They must be below 2^48; a larger one is rejected with `ClientOrderIdTooLarge`.
  - They may be reused once the previous order with that id has left the book. A new order whose `coid` is still live is rejected with `DuplicateOrderId`.
- **Inside the server, an order's id is `(session_id << 48) | coid`.** So two sessions can use the same `coid` without colliding.
- **Reports name orders by the receiving session's own `coid`,** never by another session's: a fill report does not reveal the counterparty.

## Client to server

All prices are signed integer ticks. All quantities are unsigned integer lots. `side` is 0 = Buy, 1 = Sell; any other value is rejected with `BadSide`.

### Logon (type 1, 16 bytes)

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 4 | `flags`, u32, must be 0 |
| 12 | 4 | reserved, 0 |

### NewLimit (type 2, 32 bytes)

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid`, u64 |
| 16 | 8 | `price`, i64 |
| 24 | 4 | `qty`, u32 |
| 28 | 1 | `side` |
| 29 | 3 | padding, 0 |

### NewMarket (type 3, 24 bytes)

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid`, u64 |
| 16 | 4 | `qty`, u32 |
| 20 | 1 | `side` |
| 21 | 3 | padding, 0 |

### Cancel (type 4, 16 bytes)

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid` of the order to cancel |

### Reduce (type 5, 24 bytes)

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid` of the order to reduce |
| 16 | 4 | `reduce_by`, u32 |
| 20 | 4 | padding, 0 |

- A reduce lowers a resting order's quantity and keeps its queue position.
- Reducing by the whole remaining quantity or more cancels the order.

### Logout (type 6, 8 bytes)

The header alone.

## Server to client

### LogonAck (type 129, 16 bytes)

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 2 | `session_id`, u16 |
| 10 | 6 | padding, 0 |

### Accepted (type 130, 32 bytes)

The order passed validation. A NewLimit or NewMarket gets exactly one Accepted or one Rejected first, then possibly fills.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid` |
| 16 | 8 | `price` (0 for a market order) |
| 24 | 4 | `qty`, the order's quantity |
| 28 | 1 | `side` |
| 29 | 1 | `order_type`, 0 = limit, 1 = market |
| 30 | 2 | padding, 0 |

### Fill (type 131, 32 bytes)

One trade between two orders. Each side's session receives its own Fill, naming its own order.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid` of the receiving session's order |
| 16 | 8 | `price`, the trade price (always the resting order's price) |
| 24 | 4 | `qty` traded |
| 28 | 1 | `side` of the receiving session's order |
| 29 | 1 | `liquidity`: 0 = maker (was resting), 1 = taker (incoming) |
| 30 | 1 | `order_type` of the receiving session's order |
| 31 | 1 | padding, 0 |

### Cancelled (type 132, 32 bytes)

An order left the book without trading its remaining quantity. Causes:
- a Cancel;
- a Reduce by at least the remaining quantity;
- the unfilled remainder of a market order, which never rests.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid` |
| 16 | 8 | `price` (0 for a market order) |
| 24 | 4 | `qty` removed |
| 28 | 1 | `order_type` |
| 29 | 3 | padding, 0 |

### Reduced (type 133, 24 bytes)

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid` |
| 16 | 4 | `qty`, the new remaining quantity |
| 20 | 4 | padding, 0 |

### Rejected (type 134, 24 bytes)

A request was refused and nothing changed.

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | header |
| 8 | 8 | `coid` named in the request (as sent, even if too large) |
| 16 | 1 | `reason` (below) |
| 17 | 1 | `rejected_type`, the type of the request (2–5) |
| 18 | 6 | padding, 0 |

| `reason` | Name | Meaning |
|---:|---|---|
| 1 | `ZeroQuantity` | qty, or `reduce_by`, was 0 |
| 2 | `PriceOutOfRange` | limit price outside the book's band |
| 3 | `DuplicateOrderId` | `coid` belongs to an order of this session that is still live |
| 4 | `UnknownOrderId` | cancel or reduce of a `coid` that is not live in this session |
| 5 | `BookFull` | the book is at capacity and this order would rest |
| 64 | `ClientOrderIdTooLarge` | `coid` >= 2^48 |
| 65 | `BadSide` | `side` was neither 0 nor 1 |

## Flow control

- **Inbound backpressure.**
  - When the server's queue toward the matching engine passes a high-water mark, it stops reading from client sockets until the queue drains below a low-water mark.
  - Unread bytes then fill the client's TCP window, and the client's sends block or return `EAGAIN`.
  - No message is ever dropped or rejected for load.
- **Slow consumers are disconnected.**
  - The server keeps a bounded send buffer per session. If a client reads too slowly and a report does not fit, the server closes that session rather than waiting for it.
  - Waiting would stall report delivery to every other session (one publisher thread serves them all), and eventually the matching engine behind it.
  - The client's resting orders stay in the book (see Session lifecycle).

## Versioning

`version` is 1 for every message in this document. A server that sees another version closes the connection. A future version may add message types or sizes, but never change an existing type's layout under the same version.
