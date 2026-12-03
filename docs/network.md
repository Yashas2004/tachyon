# Network order entry: design and measurements

`tachyon_server` puts the matching pipeline ([pipeline.md](pipeline.md)) behind TCP. Clients connect, log on, send orders in the binary protocol ([protocol.md](protocol.md)) and receive execution reports.

```
clients --TCP--> I/O thread ---Command ring (512)---> book thread
                 TcpGateway: read, decode               | matching
clients <--TCP-- ReportPublisher: encode, send <--Outbound ring (16K)
```

Two threads since Phase 7: one I/O thread owns every socket and runs both
the gateway (the read half) and the publisher (the write half) in one loop
(`net/include/tachyon/net/io_loop.hpp`); the book thread matches. Phase 5
ran the gateway and the publisher on threads of their own, which made both
call into every socket's TCP lock; [optimizations.md](optimizations.md#fix-b-one-io-thread-owns-every-socket)
has the reasons for the change and its before/after measurements.

Everything network-related lives in `net/` (library `tachyon::net`). The engine library does not depend on it, and nothing under `include/tachyon/` includes a net header.

**Summary** (Phase 5, three-thread server; for the two-thread server, see
[optimizations.md](optimizations.md))
- **Latency, one connection, loopback:** order-to-ack median is **3.8 µs at 100K orders/s**, then steps to ~15–25 µs from ~250K/s up to 1M/s. Measured in-process in the same session, Phase 4's pipeline does the matching part in ~0.3 µs; the rest is four syscalls and two trips through the kernel's TCP stack.
- **Tails:** p99 is 100–650 µs and p99.9 is 1.6–3.7 ms at every rate that is sustained.
- **Throughput, one connection:** **12.0M commands/s**, 81% of the in-process pipeline's 14.7M/s measured in the same session.
- **Throughput collapses with many connections:** 3.3M/s with 8 connections and 0.54M/s with 64, so 64 connections cannot sustain even 1M/s.
  - The cause is measured: the publisher makes one `send()` per session with pending reports per batch. With 64 sessions that is 1.4 reports per syscall, and at ~1.8 µs per `send()` the publisher thread is syscall-bound.
  - This is the main finding of the phase; see [Publisher syscalls](#the-publisher-is-syscall-bound-with-many-sessions).
- **At saturation, the queue moves into the kernel.** The 512-slot command ring bounds queueing inside the server to tens of µs. Once the gateway applies backpressure, though, the backlog waits in the TCP socket buffers instead: up to ~10 MB per connection on this kernel. Median latency is then 28 ms with one connection, which is Little's law again.
- **Nothing is lost.** Every run acked every order. The tests check report-for-report equivalence with a single-threaded book, invariants across concurrent sessions, slow-consumer disconnects, backpressure without loss or reordering, and zero allocation after start.

## Threads and ownership

| Thread | Owns | Does |
|---|---|---|
| I/O (`tachyon-io`) | the listening socket, epoll, and every session's fd. Read half (`TcpGateway`): receive buffer, frame assembler, expected inbound seq, slot state. Write half (`ReportPublisher`): send buffer, outbound seq, the connection number → slot routing table, the resting-order shadow | accept, read, decode, validate, backpressure; encode reports, write them, close sockets, release slots and numbers |
| book (`tachyon-book`) | the order book | matching, unchanged from Phase 4 |

The two threads share only the two rings. Inside the I/O thread, the two
halves still talk in-band through the book: SessionOpen, SessionClose and
the gateway's rejects travel as `Passthrough` commands, so they reach the
publisher half in order with the book's events.

| State | Written by | Read by |
|---|---|---|
| A socket fd | the I/O thread: `accept`, `recv`, `send`, `close` | the I/O thread |
| `close(fd)` | the I/O thread: on the read side if the session never logged on; otherwise when it takes SessionClose off the event ring, after flushing every report queued ahead of it | n/a |
| `slot_released[slot]`, `number_available[n]` | the write half frees, the read half takes; both on the I/O thread | the read half, before reusing a slot or allocating a number |
| Session open / close / gateway rejects | read half, as `Passthrough` commands | write half, in order with the book's events |
| Stats | each thread its own | anyone, after join |

**Why the fd-recycling hazard is gone.**
- `close()` frees the fd number, and the next `accept()` may return the same
  number. With two threads using one fd, a close on one thread could
  recycle the number under the other, which would then write one client's
  reports to another client's new connection.
- Phase 5 prevented that with an ordering rule: only the publisher closed an
  open session's fd, and only after SessionClose, which the gateway sent
  after its own last use.
- Now one thread does every `accept`, `recv`, `send` and `close`, so no other
  thread can hold an fd number while it is closed and reused. The ordering
  rule still holds (the fd is closed at SessionClose, so the reports queued
  ahead of it are flushed first), but it is no longer what keeps the fd
  safe.
- A session whose read side has closed stays registered with epoll until
  SessionClose (its slot is `Releasing`), so EPOLLOUT can still drain its
  last reports. `close()` removes the registration; no fd is ever `dup`ed,
  so nothing keeps a closed one registered.

**Why the slot and number flags stay atomic.** Both sides of each flag now
run on the I/O thread, so their acquire/release pairs order nothing in the
server; on x86 they compile to plain `mov`s, on a path taken only at connect
and disconnect. They stay atomic because tests read `number_available` from
another thread while the server runs, and because the gateway and publisher
stay correct in any composition.

## The I/O loop

One iteration, in which no step ever waits:

1. **Drain** up to 256 events from the event ring (four pops of 64) and
   encode each into its session's send buffer.
2. **Flush** each session that got new bytes, with one `send()` each. Under
   load an iteration covers more events, so each `send()` carries more
   reports, with nothing to tune. At low load an iteration drains one
   command's events and flushes them at once, so no report waits for a batch
   to fill.
3. **Read** up to 64 commands (`TcpGateway::try_next`, which polls epoll when
   due and applies the high- and low-water marks) and push each to the
   command ring. A command that finds the ring full is **held** in a
   one-slot buffer, and the loop goes back to draining; it is pushed first
   thing once it fits.
4. **Hand over EPOLLOUT edges** that the poll collected to the publisher.

**EPOLLOUT instead of blind retries.**
- Every session registers once, at accept, for `EPOLLIN | EPOLLOUT |
  EPOLLRDHUP | EPOLLET`. Edge-triggered EPOLLOUT costs no `epoll_ctl` per
  blocked episode.
- A `send()` that returns EAGAIN marks the session `blocked` and takes it off
  the dirty list. Its bytes stay in its send buffer; flushes skip it.
- EPOLLOUT clears `blocked` and puts the session back on the dirty list; the
  next flush retries it. Edge-triggered EPOLLOUT also fires when unrelated
  socket events wake the queue, so a session that is not blocked ignores it.
- Phase 5 instead retried every session with unsent bytes whenever the
  publisher was idle, which cost a `send()` per blocked session per idle
  loop.

## Deadlock freedom

The I/O thread produces into the command ring and consumes the event ring;
the book does the reverse. Each ring is bounded, so this is a cycle, and it
would deadlock if both threads could wait at once: the book for room in the
event ring while the I/O thread waits for room in the command ring.

The waits-for edges:
- **The book** waits in exactly one place: `RingSink`, for room in a full
  event ring. An empty command ring is not a wait on anyone: the book polls
  it and holds nothing while it does.
- **The I/O thread** waits on nothing:
  - a full command ring: the command is held, and the loop goes back to
    draining events;
  - every socket call is non-blocking: `epoll_wait` with timeout 0,
    `MSG_DONTWAIT`, non-blocking fds;
  - a socket that takes no more bytes: the bytes stay in the session's
    buffer until EPOLLOUT, and the session is dropped as a slow consumer
    when that buffer is full;
  - each iteration does bounded work and starts by draining events.

The I/O thread has no outgoing edge, so there is no cycle. The book's one
edge ends at a thread that frees up to 256 slots of the event ring in every
iteration, so the book's wait always ends.

Clients cannot close a cycle through TCP either. A client that writes a
large burst before it reads anything, which deadlocks a naive server (the
server blocks writing to the client, the client blocks writing to the
server), only fills its own send buffer: the I/O thread keeps reading, and
the client either reads in time or is dropped.

One requirement on the sink: a command can produce more events than the
event ring holds (a market order that sweeps many levels). `RingSink`
commits a command's events in pieces as room appears, so the ring needs a
capacity of at least 2 (`static_assert`), not one command's worth.

`tests/net_deadlock_test.cpp` tries to provoke the cycle with 16-slot rings;
see [Tests](#tests).

## Order ids and connection numbers

- **Internal id:** each logged-on session gets a 16-bit connection number, and an order's id in the book is `(number << 48) | client_order_id`.
  - Sessions cannot collide on ids, and the book is unchanged: no per-session id table, no extra lookup.
  - The client chooses only the low 48 bits, which limits how far it can steer the id hash map. That is a mitigation, not a keyed hash.
- **Not the slot index:** slots are reused quickly, and orders outlive their session (there is no cancel-on-disconnect). A reused slot index would hand a new client its predecessor's resting orders: it could cancel them and would receive their fills.
- **Reuse rule:** a number is reusable only when its session is closed AND none of its orders rests in the book.
  - The publisher sees every event. It keeps an exact shadow of the resting orders (id → remaining quantity) with the engine's own fixed-capacity `OrderPool` and `OrderIdMap`, sized like the book, so the shadow never allocates or overflows.
  - It counts resting orders per number. A limit order counts when its command ends with quantity left; it stops counting on its last maker fill or its Cancelled.
  - When a closed number's count reaches zero, the publisher stores `number_available[n] = true`.
  - The gateway allocates round-robin, skips unavailable numbers, and refuses a logon when none is free.
- **Test:** `NetIntegration.NumberWithAnOrphanedOrderIsNotReusedUntilTheOrderIsGone` checks this with a 4-number space and an orphaned order.

## Flow control

**Inbound: backpressure through TCP.**
- When the command ring reaches its high-water mark (384 of 512), the gateway stops decoding, and soon stops reading sockets. It resumes below the low-water mark (128).
- Unread bytes fill the socket's receive buffer, TCP's advertised window shrinks, and the client's `send()` eventually blocks or returns EAGAIN.
- Nothing is dropped, and the I/O thread never spins on a full ring. If the marks are passed anyway (a decode burst between depth checks), the command is held while the loop drains (`IoLoopStats::held`).
- The gateway reads the ring's depth (the book thread's index) only when its own count of commands pushed since the last read says the mark may have been reached. In normal running it never reads it.
- With one thread doing both directions, a slow write half also slows reading. Backpressure then engages once the book, or commands with many events each, outpace what the I/O thread drains per iteration: the event ring fills, the book waits, the command ring fills, and reading pauses. Draining 256 events per 64 commands read keeps up with up to four events per command.

**Outbound: slow consumers are disconnected.**
- Reports go into a 256 KiB per-session buffer and are written with non-blocking `send()` once per I/O loop iteration.
- A session whose `send()` returns EAGAIN waits for EPOLLOUT with its bytes buffered (see [The I/O loop](#the-io-loop)).
- If a report does not fit even after a flush, the client is not keeping up. The publisher shuts the socket down and drops that session's later reports.
- The alternative, waiting, would block the I/O thread, then the book (event ring full), then every other session, reads included. One slow reader would stall the market.
- Measured: a client that never reads is dropped after ~80K reports (~1.9 MB), nearly all of it held in kernel socket buffers.

## Known limitation: orders outlive their session, and nobody can manage them

- There is **no cancel-on-disconnect**: when a session ends, by Logout, a dropped connection or a slow-consumer disconnect, its resting orders stay in the book and can still trade.
- There is **no report replay**, so a reconnecting client:
  - does not learn what happened to its orders while it was away (their fills go nowhere);
  - cannot cancel or reduce them: it gets a new connection number, so its old orders' internal ids are out of its reach.
- Such orders leave the book only by trading. Until they do, they also hold their connection number out of reuse (see above).
- **The production fix:** cancel-on-disconnect as a per-session option (the common default on exchanges), plus a mass-cancel request. Reconnecting clients additionally need a stable identity across connections (a logon id rather than a per-connection number) and report replay from a sequence number. That way they can recover state and manage what is still live.

## Measurements

These are the Phase 5 measurements of the three-thread server. Phase 7
re-measured the latency sweep and the saturation runs on the two-thread
server, interleaved with the Phase 6 binaries:
[optimizations.md](optimizations.md).

### Setup

- **Build:** release preset (GCC 13, `-O3 -march=native`).
- **Server:** `tachyon_server --cpus 2,4,6`, on the same three vCPUs as the Phase 4 measurements (gateway, book, publisher).
  - Default config: book prices 0–4095, `max_orders` 2^18, 64 session slots, command ring 512, event ring 16384.
  - A fresh server for every run.
- **Client:** `tachyon_loadclient --cpu 8`: one thread on a fourth core, N connections, open loop.
- **Workload:** flowgen with the default mix (48% passive limit, 40% cancel, 6% aggressive limit, 2% market, 4% reduce), seed = repetition number.
  - Paced runs last 2 s (`count` = 2 × rate). Saturation runs send 2M commands.
  - The first 10% of commands are warmup, excluded from the latency histogram.
- **Latency:** order-to-ack is measured from a new order's *scheduled* send time to the client reading its Accepted (or Rejected). It includes everything:
  - client queueing and `send()`;
  - loopback TCP;
  - the gateway's `recv()` and decode;
  - both rings and matching;
  - the publisher's encode and `send()`;
  - loopback TCP back, and the client's `recv()`.

  Unpaced, it is measured from when the order was queued; the client queues at most 4 KiB per connection.
- **Repetitions:** 10 per cell, medians reported. "worst" is the largest max of the 10 runs.
  - Above 1 ms the histogram has 10 µs buckets.
- **Same session, in-process reference** (`tachyon_pipeline_bench`, median of 10):
  - throughput 14.7M commands/s;
  - at 1M/s, p50 292 ns, p99 34 µs, p99.9 135 µs;
  - scheduling gaps on the server's CPUs: 2.2% of time lost, worst 328 µs.
- **Machine:** Intel Core i5-13450HX, Windows host, WSL2 guest (kernel 6.6, 16 vCPUs). See [Caveats](#caveats).

### Order-to-ack latency (µs, median of 10)

| Connections | Offered rate | Achieved | p50 | p99 | p99.9 | max | worst |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 100K/s | 100K/s | **3.8** | 125 | 2,440 | 3,838 | 10,430 |
| 1 | 500K/s | 500K/s | 24.4 | 238 | 1,637 | 2,536 | 8,756 |
| 1 | 1M/s | 1M/s | 26.7 | 316 | 2,475 | 3,474 | 10,968 |
| 8 | 100K/s | 100K/s | 4.5 | 104 | 1,975 | 3,734 | 11,648 |
| 8 | 500K/s | 500K/s | 14.9 | 337 | 2,420 | 3,460 | 9,596 |
| 8 | 1M/s | 1M/s | 33.3 | 652 | 3,655 | 4,774 | 7,551 |
| 64 | 100K/s | 100K/s | 9.1 | 216 | 1,620 | 3,333 | 10,061 |
| 64 | 500K/s | 500K/s | 63.8 | 2,025 | 5,390 | 6,060 | 13,066 |
| 64 | 1M/s | **0.53M/s** | 960,375 | 1,772,350 | 1,793,980 | 1,800,773 | 2,068,131 |

- The client was never blocked by TCP (0 EAGAIN) in the paced runs.
- The server's gateway paused a median of 0–10 times per run, for under 1 ms in total. The exception is 64 connections at 1M/s, which is past capacity: there the gateway was paused for 3.3 s of the run.

### Saturation (unpaced, median of 10)

| Connections | Commands/s | p50 | p99 | Gateway paused | Client blocked (EAGAIN) |
|---:|---:|---:|---:|---:|---:|
| 1 | **11.96M** | 28 ms | 31 ms | 5,912 times, 102 ms | 96 ms |
| 8 | 3.29M | 300 ms | 510 ms | 7,682 times, 547 ms | 38 ms |
| 64 | 0.54M | 2.0 s | 3.6 s | 7,754 times, 3.6 s | 0 ms |
| in-process (Phase 4 pipeline, same session) | 14.7M | 298 µs | 471 µs | n/a | n/a |

### The publisher is syscall-bound with many sessions

One unpaced run of 2M commands per row, server counters:

| Connections | Reports | `send()` calls | Reports per `send()` | Commands/s | Gateway paused |
|---:|---:|---:|---:|---:|---:|
| 1 | 2.63M | 36K | 73 | 11.1M | 114 ms of 0.18 s |
| 8 | 2.76M | 297K | 9.3 | 3.2M | 558 ms of 0.62 s |
| 64 | 2.87M | 2.06M | 1.4 | 0.53M | 3.65 s of 3.7 s |

- **One `send()` per session per batch.** The publisher pops up to 64 messages, encodes them, and then calls `send()` once for each session that got a report.
  - With one session, a batch is one syscall for dozens of reports.
  - With 64 sessions, a batch's reports are spread over most of them, so it costs nearly one syscall per report.
- **At ~1.8 µs per `send()` (3.7 s / 2.06M), the publisher tops out near 0.5M reports/s.** Its event ring fills, the book stalls behind it, the command ring fills, and the gateway pauses: backpressure working as designed, all the way to the clients.
- **The book is not the limit.** It ran the same 2M commands at 14.7M/s in-process.
- **The fix belongs in the publisher:**
  - Coalesce across batches: flush a session when its buffer passes a threshold, or when the event ring is empty, rather than at every batch end. This trades a few µs of latency under load for far fewer syscalls.
  - Shard sessions across several publisher threads.
  - Submit many sends per syscall (io_uring).
  - Or bypass the kernel.

  The gateway has the mirror-image cost (one `recv()` per ready session) but did not limit these runs.

  Phase 7 status: the per-iteration flush covers up to 256 events, so `send()`s carry more reports under load, but with 64 sessions the batch is still spread thin. See [optimizations.md](optimizations.md).

### The step at ~250K/s on one connection

Extra runs, 3 per rate, on one connection:

| Rate | 100K | 150K | 200K | 250K | 300K | 400K |
|---|---:|---:|---:|---:|---:|---:|
| p50 (µs) | 4.0 | 4.0–4.2 | 4.2–5.0 | 13–19 | 18–19 | 22.6 |

- The median does not drift up with load. It steps between 200K and 250K/s and then stays at ~20–30 µs up to 1M/s.
- A command every 4–5 µs is about the cost of two syscalls on this host. **The inference** (unverified: hardware counters are unavailable under WSL2):
  - Above that rate, the syscall-bound stages (client loop, gateway `recv`, publisher `send`) stop handling one message per syscall and fall into a batched regime.
  - In that regime a message waits for the in-flight syscall and the rest of its batch.
  - Throughput still scales, since one connection reaches 12M/s; latency settles one step higher.
- Phase 6 profiled the step and found a different cause: the gateway's `recv()` and the publisher's `send()` contending for the socket's lock and sleeping in `__lock_sock` ([profiling.md](profiling.md), bottleneck 1). Phase 7's single I/O thread removes that contention; see [optimizations.md](optimizations.md).

### Conclusions

**On loopback, the network costs ~3.5 µs per order at low load. That is about 10× the in-process pipeline's 0.3 µs median, and it is all kernel.**
- An order makes four syscalls: client `send`, gateway `recv`, publisher `send`, client `recv`. It also makes two trips through the TCP stack.
- At roughly 1–2 µs per syscall on this WSL2 guest, that adds up to the measured 3.8 µs.
- Matching and both rings are noise in comparison. This is the textbook argument for kernel bypass (DPDK, ef_vi, Onload) in production trading systems.

**At saturation, the bounded ring did its job, and the kernel became the queue.**
- Inside the server, latency is bounded: 512 commands ≈ 35 µs.
- But once the gateway pauses, the backlog sits in the socket buffers. On this kernel these autotune up to 4 MB (send) plus 6 MB (receive) per connection.
- With one connection at 12M/s, 28 ms × 12M/s ≈ 340K commands × 28 B ≈ 9.4 MB, which is exactly those buffers.
- The plan's argument (keep queues short so overload shows up as backpressure, not delay) has to extend to the sockets:
  - cap `SO_RCVBUF` on order-entry sockets;
  - and/or enforce a per-session limit on outstanding orders, as exchanges do with throttles.

**Tails come from the host and the kernel path, not the engine.**
- p99.9 is 1.6–3.7 ms in every sustained cell, roughly 10× the worst scheduling gap measured on the server's pinned CPUs (328 µs) in the same session.
- So part of the tail is outside the server's threads: loopback softirq processing, the client thread, and the hypervisor.
- This setup cannot separate those, so none of these tails should be read as properties of tachyon.

**Many sessions need publisher work before anything else.**
- The engine and the gateway have headroom.
- The publisher's one-syscall-per-session-per-batch caps 64 sessions at ~0.5M orders/s. That is the first thing to fix if this phase continues.

## Caveats

- **WSL2:**
  - vCPUs are not physical cores, and pinning pins to a vCPU, which the hypervisor schedules.
  - Syscalls and loopback networking go through a Linux guest kernel on Hyper-V; their costs differ from bare metal.
  - See [spsc-ring.md](spsc-ring.md#caveats-specific-to-wsl2) and the scheduling-gap measurements in [pipeline.md](pipeline.md).
- **Loopback skips the network:**
  - There is no NIC, no driver, no interrupt coalescing, no wire, and no switch.
  - Both ends share one kernel and one memory system.
  - These numbers are a floor for a real network, not an estimate of one.
  - A real network adds a per-direction cost (interrupts, driver, wire) that is not in these numbers.
- **The load client shares the machine:** it runs on a fourth vCPU of the same host. At high rates its own syscalls are part of what is measured, as they would be for a real client.

## Tests

| What | Test |
|---|---|
| Codec round trips, header validation | `tests/net_protocol_test.cpp` |
| Framing under arbitrary splits and garbage | `tests/net_framing_fuzz_test.cpp` (seeded, ASan/UBSan) |
| Gateway decoding, ids, rejects, protocol violations | `tests/net_gateway_test.cpp` |
| Report contents, routing to taker and maker, number release | `tests/net_publisher_test.cpp` |
| Server wiring, clean stop | `tests/net_server_test.cpp` |
| Malformed frame isolation, number reuse with an orphaned order | `tests/net_integration_test.cpp` |
| Slow consumer, backpressure without loss, a blocked reader resumed by EPOLLOUT | `tests/net_flow_control_test.cpp` |
| Deadlock provocation with 16-slot rings: commands with more fills than the event ring holds and inbound backpressure off; a client that writes a 200K-request burst before reading, while another client must still be served (a watchdog fails a hang) | `tests/net_deadlock_test.cpp` |
| The two-thread pipeline against the single-threaded book, with tiny rings | `tests/pipeline_stress_test.cpp`, `DuplexEquivalence*` (label `stress`) |
| Byte-exact equivalence with a single-threaded book; multi-session invariants | `tests/net_loopback_stress_test.cpp` (label `stress`) |
| No allocation for a whole session | `tests/alloc_test.cpp` |
| Server + load client end to end, every preset | `tools/server_smoke.sh` (CI) |
