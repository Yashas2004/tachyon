# Network order entry: design and measurements

`tachyon_server` puts the matching pipeline ([pipeline.md](pipeline.md)) behind TCP. Clients connect, log on, send orders in the binary protocol ([protocol.md](protocol.md)) and receive execution reports.

```
clients --TCP--> I/O shard 0 ---Command ring 0 (512)---> book thread
clients --TCP--> I/O shard 1 ---Command ring 1 (512)--->   | matching
                 TcpGateway: read, decode                   | (round-robin
clients <--TCP-- ReportPublisher: encode, send <--Outbound ring s (16K)
                                                 (to the owner's shard)
```

N + 1 threads since Phase 7b: N I/O threads ("shards", `--shards`, a power of two up to 8). Each owns its own sessions' sockets and runs, in one loop, both
the gateway (the read half) and the publisher (the write half)
(`net/include/tachyon/net/io_loop.hpp`). The book thread matches. Phase 5
ran the gateway and the publisher on threads of their own, which made both
call into every socket's TCP lock. Phase 7 put every socket on one I/O
thread ([optimizations.md](optimizations.md#fix-b-one-io-thread-owns-every-socket)), which then spent most of its time in the kernel with many connections. Phase 7b splits the sessions across N such threads; see
[Sharded I/O](#sharded-io-phase-7b). With one shard the server is the
Phase 7 server.

Everything network-related lives in `net/` (library `tachyon::net`). The engine library does not depend on it, and nothing under `include/tachyon/` includes a net header.

**Summary** (Phase 5, three-thread server; for the one-I/O-thread server of
Phase 7 and the sharded server of Phase 7b, see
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
| I/O shard *s* (`tachyon-io0`, `-io1`, …; `tachyon-io` with one shard) | its own listening socket, epoll, and its sessions' fds. Read half (`TcpGateway`): receive buffers, frame assemblers, expected inbound seqs, slot state, its range of connection numbers. Write half (`ReportPublisher`): send buffers, outbound seqs, the connection number → slot routing table, the shadow of its sessions' resting orders | accept, read, decode, validate, backpressure; encode reports, write them, close sockets, release slots and numbers |
| book (`tachyon-book`) | the order book | matching, unchanged from Phase 4; round-robin over the command rings; each event to its owner's event ring |

The threads share only the rings: one command ring and one event ring per
shard. No two shards share a socket, a session or a connection number.
Inside an I/O thread, the two halves still talk in-band through the book:
SessionOpen, SessionClose and the gateway's rejects travel as
`Passthrough` commands and come back on the same shard's event ring, so
they reach the publisher half in order with the book's events.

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
- Now one thread does every `accept`, `recv`, `send` and `close` of a
  session, so no other thread can hold its fd number while it is closed and
  reused. With several shards, fd numbers are still process-wide, so shard
  1's `accept` may return a number shard 0 just closed. That is safe: a
  shard uses an fd only between its own `accept` and its own `close`, and
  keeps no copy after. The ordering rule still holds (the fd is closed at
  SessionClose, so the reports queued ahead of it are flushed first), but it
  is no longer what keeps the fd safe.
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

Each I/O thread produces into its command ring and consumes its event
ring; the book does the reverse for every shard. Each ring is bounded, so
each shard is a cycle, and it would deadlock if both threads could wait at
once: the book for room in an event ring while that ring's I/O thread waits
for room in its command ring.

The waits-for edges, for any number of shards:
- **The book** waits in exactly one place: the sink (`RingSink`, or
  `ShardedSink` per shard), for room in a full event ring. An empty command
  ring is not a wait on anyone: the book polls each ring in turn and holds
  nothing while it does.
- **Each I/O thread** waits on nothing:
  - a full command ring: the command is held, and the loop goes back to
    draining events;
  - every socket call is non-blocking: `epoll_wait` with timeout 0,
    `MSG_DONTWAIT`, non-blocking fds;
  - a socket that takes no more bytes: the bytes stay in the session's
    buffer until EPOLLOUT, and the session is dropped as a slow consumer
    when that buffer is full;
  - each iteration does bounded work and starts by draining events.

No I/O thread has an outgoing edge, so there is no cycle. The book's one
edge, to the shard whose event ring is full, ends at a thread that frees up
to 256 slots of that ring in every iteration, so the book's wait always
ends. Shards never wait on each other: they share no ring and no lock.

**The cost of sharing one book: cross-shard head-of-line blocking.**
- While the book waits on shard *i*'s full event ring, it matches nothing,
  for any shard: commands queue on every shard, and events already staged
  for other shards wait too (they are committed after the popped batch).
- How long is bounded, because shard *i*'s thread never waits on its
  clients: a client that stops reading costs a buffered `send()`, then a
  slow-consumer drop, never a wait. So the ring stays full only while
  thread *i* is busy with CPU work, at most one iteration: 256 events
  drained and a flush.
- What it is not bounded against: the hypervisor descheduling thread *i*.
  Then every shard stalls for as long as the gap (0.1–0.8 ms gaps are
  routine on this host, [pipeline.md](pipeline.md)).
- The mutation check shows the bound is real: with a publisher that retried
  on EAGAIN instead of waiting for EPOLLOUT, a client that never read on
  shard 0 also starved a client on shard 1
  ([optimizations.md](optimizations.md#phase-7b-sharded-io)).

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

## Sharded I/O (Phase 7b)

`ServerConfig::shards` (`--shards N`) sets the number of I/O threads: a
power of two up to 8, **two by default**. `tachyon_server` without
`--shards` runs one shard per I/O CPU given to `--cpus`, so `--cpus 2,4`
is still one I/O thread. Each shard is a `SharedSessionState`, a
`TcpGateway`, a `ReportPublisher` and an `IoLoop`, owning its sessions in
both directions; `ShardedPipeline` (`include/tachyon/pipeline.hpp`) runs
them around one book. The measurements and the choice of default are in
[optimizations.md](optimizations.md#phase-7b-sharded-io).

### Accept: one listener per shard, `SO_REUSEPORT`

- Shard 0 binds the configured port; shards 1..N−1 bind the same port. All
  of them set `SO_REUSEPORT`, so the kernel keeps them as one group and
  picks a listener for each incoming connection. Each shard accepts from
  its own listener, in its own epoll: no connection is ever handed from
  one thread to another.
- **How the kernel picks:** for TCP it hashes the connection's 4-tuple
  (addresses and ports) and indexes the group with the hash. Nothing else
  goes in: not how many sessions a shard has, not how busy its thread is.
- **What that means:**
  - The spread is random, not even. In the measurements, 64 connections
    split from 29/35 to 31/33 over two shards; 8 split 4/4, 3/5 and 6/2.
    Throughput is bounded by the busier shard: saturated, 4/4 ran at
    ~10M/s and 6/2 at 4.5M/s.
  - It is fixed for the connection's life. Nothing rebalances, so a shard
    can stay hot while another idles.
  - One connection, or one heavy client, is one shard: sharding does
    nothing for a single session.
  - If a listener closes, the connections still in its accept queue are
    reset, unless `net.ipv4.tcp_migrate_req` is set. The server closes its
    listeners only at shutdown.
  - Any socket of the same user that sets `SO_REUSEPORT` can join the
    group. With one shard the option is not set, so that cannot happen.
- **Capacity:** each shard gets the full `max_sessions` slots. Splitting the
  capacity would refuse connections on a full shard while another had room,
  since nobody chooses the shard. Each shard also keeps a resting-order
  shadow sized like the book, since its sessions may hold every resting
  order. That costs N times the session buffers (~20 MiB per shard at the
  defaults: 64 × (256 KiB send + 64 KiB receive)) and the shadows, all
  allocated at startup.

### Connection numbers: a range per shard, counts stay exact

- Shard *s* hands out numbers in [*s*·K, (*s*+1)·K) only, K =
  `connection_numbers` / N (a power of two). So the shard that owns an
  order is a shift and a mask of its id: `(id >> (48 + log2 K)) & (N − 1)`,
  with no table and no division.
- Every rule of [the reuse section](#order-ids-and-connection-numbers)
  holds per shard: a shard's publisher counts its own numbers' resting
  orders and releases its own numbers.
- **Why the counts stay exact.** Every event of a command carries the
  command's own id in `order_id` (Accepted, the taker's side of a Fill,
  Cancelled, Reduced, Rejected); a maker appears only as a Fill's
  `maker_id`. So:
  - the owner shard (the one that sent the command) gets every event of
    it, with `kLastOfCommand` on the last, and decides "rests with quantity
    left" exactly as one shard did;
  - a Fill whose maker rests on another shard is also **copied** to the
    maker's shard, without `kLastOfCommand`. That shard decrements the
    maker's shadow, and releases the maker's number once a closed
    session's last order leaves;
  - a copy never lands inside one of the receiving shard's own commands,
    because the book is sequential, so it cannot disturb that shard's
    pending command;
  - each publisher ignores numbers outside its range: the taker's shard
    neither touches the maker's shadow nor counts the maker's report as
    dropped.

### Fan-in: round-robin with a batch cap

- The book visits the command rings round-robin and pops at most 64
  commands from a ring per visit (`ShardedBookStage`).
- **The bound:** between two visits to ring *i*, the book applies at most
  (N−1)·64 commands from the other rings. So a command at depth *d* in its
  ring is applied within ⌈(*d*+1)/64⌉ visits, after at most
  ⌈(*d*+1)/64⌉·(N−1)·64 commands from other shards.
- **In time,** at ~25 ns per command: a quiet session's command (its ring
  near empty) waits at most 64 foreign commands, ~1.6 µs, with two shards.
  A command at the 384-deep high-water mark is applied within
  ⌈385/64⌉ = 7 visits, so within 7·N·64 = 896 commands of all shards, ~22 µs
  with two shards (alone, its 384 predecessors take ~10 µs).
- Within a shard, fairness is the gateway's round-robin over ready
  sessions, as before.

### Fan-out: each event to its owner's ring

- The sink keeps a 64-message stage per shard. Each event is staged for its
  owner; a cross-shard maker fill is staged twice. After each popped batch
  the sink commits once per shard with something staged (Fix A's rule, per
  shard).
- Passthroughs (SessionOpen, SessionClose, gateway rejects) go back to the
  ring they came from.

### Ordering

- **Per session: book order, as before.** A session's events all go to its
  shard's one ring in book order, and its shard reads that ring in order.
  A maker's fill copies are ordered with that maker's own commands, because
  they enter the same ring in book order.
- **Across sessions:** the interleaving was already up to TCP arrival
  order; now it also depends on the round-robin. Two sessions on different
  shards that send at the same moment may be matched in either order.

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

Every server-level test runs with one shard and with two (`TEST_P`, names
ending in `/OneShard` and `/TwoShards`). The gateway, publisher and
backpressure fixtures build the same shape from its parts
(`tests/net_shards.hpp`).

| What | Test |
|---|---|
| Codec round trips, header validation | `tests/net_protocol_test.cpp` |
| Framing under arbitrary splits and garbage | `tests/net_framing_fuzz_test.cpp` (seeded, ASan/UBSan) |
| Gateway decoding, ids, rejects, protocol violations | `tests/net_gateway_test.cpp` |
| Report contents, routing to taker and maker, number release | `tests/net_publisher_test.cpp` |
| Server wiring, clean stop | `tests/net_server_test.cpp` |
| Malformed frame isolation, number reuse with an orphaned order | `tests/net_integration_test.cpp` |
| Slow consumer, backpressure without loss, a blocked reader resumed by EPOLLOUT | `tests/net_flow_control_test.cpp` |
| Deadlock provocation with 16-slot rings: commands with more fills than the event ring holds and inbound backpressure off; a client that writes a 200K-request burst before reading, while another client must still be served (a watchdog fails a hang). Again with two shards and the clients forced onto different shards, so fills fill both event rings | `tests/net_deadlock_test.cpp` |
| Cross-shard trading (each side's fills on its own connection, balanced quantities, an exact resting count on the maker's shard); an orphaned number returning when the other shard fills its last order; round trips on one shard during a flood on the other | `tests/net_shard_test.cpp` |
| The sharded book stage against the single-threaded book with 1, 2 and 4 shards, default and 16-slot rings; per-ring fairness bound | `tests/pipeline_stress_test.cpp` `ShardedEquivalence*` (label `stress`), `tests/pipeline_test.cpp` `ShardedBookStageTest*` |
| The two-thread pipeline against the single-threaded book, with tiny rings | `tests/pipeline_stress_test.cpp`, `DuplexEquivalence*` (label `stress`) |
| Byte-exact equivalence with a single-threaded book; multi-session invariants | `tests/net_loopback_stress_test.cpp` (label `stress`) |
| No allocation for whole sessions, one per shard at once | `tests/alloc_test.cpp` |
| Server + load client end to end, every preset | `tools/server_smoke.sh` (CI) |
