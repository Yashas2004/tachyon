# tachyon

[![CI](https://github.com/Yashas2004/tachyon/actions/workflows/ci.yml/badge.svg)](https://github.com/Yashas2004/tachyon/actions/workflows/ci.yml)

A single-symbol limit order book and matching engine in C++20, with a
binary TCP order-entry server in front of it.
- **The book** matches a synthetic order flow at **15.4 ns per command** on
  one core.
- **The in-process pipeline** runs the book on its own pinned core between
  two lock-free rings, at **44M commands/s**.
- **The server** shards sessions across I/O threads around that one book.
  - Order-to-ack p50 is **3.4 µs on one connection** at 300K orders/s.
  - It is **10.8 µs across 64 connections** at 400K/s.
- **Nothing allocates after start.** The book, the rings, the gateway and
  the publisher are all fixed-capacity.

**Read the numbers with their qualifiers:**
- Every number was measured on an i5-13450HX under **WSL2**. Its vCPUs are
  scheduled by Hyper-V, not isolated cores, and that host sets the tails.
- The network numbers are **loopback TCP**, with the load client on the
  same machine. They are a floor for a real network, not an estimate of
  one.

## Architecture

```mermaid
flowchart LR
    C["Clients<br/>binary protocol over TCP"]
    subgraph S0["I/O shard 0: one thread owns its sockets"]
        G0["TcpGateway<br/>accept, read, decode, validate"]
        P0["ReportPublisher<br/>encode, send, close"]
    end
    subgraph S1["I/O shard 1"]
        G1["TcpGateway"]
        P1["ReportPublisher"]
    end
    CR0[["command ring 0<br/>SPSC, 512"]]
    CR1[["command ring 1<br/>SPSC, 512"]]
    B["Book thread<br/>price-time matching<br/>round-robin, at most 64 per ring per visit"]
    ER0[["event ring 0<br/>SPSC, 16K"]]
    ER1[["event ring 1<br/>SPSC, 16K"]]

    C -- "SO_REUSEPORT: the kernel picks a shard" --> G0
    C --> G1
    G0 -- "commands, plus SessionOpen, SessionClose, rejects in-band" --> CR0
    G1 --> CR1
    CR0 --> B
    CR1 --> B
    B -- "each event to its owner's shard; maker fills copied to the maker's shard" --> ER0
    B --> ER1
    ER0 -- "reports and session lifecycle, in book order" --> P0
    ER1 --> P1
    P0 -- "execution reports" --> C
    P1 --> C
```

The diagram shows the default of two shards; any power of two up to 8 works.
- **No shared state.** Threads share only the rings: no locks, no shared
  sockets.
- **In-band session lifecycle.** Opening and closing a session travel
  through the book as messages, so the write half sees them in order with
  the book's events. A socket is closed only after every report queued
  ahead of its SessionClose has been flushed.
- More: [network.md](docs/network.md#threads-and-ownership).

## Key results

All rows are medians. Each links to the doc and section it came from,
where the method and the run-to-run ranges are given.

| What | Result | Source |
|---|---:|---|
| Matching, one thread, 2M-command flowgen replay | 15.4 ns per command (64.7M/s) | [profiling.md](docs/profiling.md#order-book-single-thread) |
| Pipeline (book on its own core between two rings), saturated | 44.0M commands/s | [optimizations.md](docs/optimizations.md#phase-7b-sharded-io) |
| Pipeline, paced at 1M/s: p50 / p99 | 297 ns / 42 µs | [optimizations.md](docs/optimizations.md#effect-5-runs-interleaved-median-range) |
| TCP order-to-ack, 1 connection at 300K/s: p50 / p99 | 3.44 µs / 177 µs | [optimizations.md](docs/optimizations.md#latency-sweep-one-connection-µs-median-of-5) |
| TCP order-to-ack, 64 connections at 400K/s, 2 shards: p50 / p99 | 10.8 µs / 189 µs | [optimizations.md](docs/optimizations.md#64-connections-p50-in-µs-p99-median-of-5) |
| TCP saturated, 1 connection / 64 connections | 9.50M / 1.95M commands/s | [optimizations.md](docs/optimizations.md#saturation-unpaced-m-commandss-median-of-5-range) |

What Phases 7 and 7b changed, measured before and after in the same
session:

| Change | Before | After | Source |
|---|---:|---:|---|
| Batched event publication: pipeline, saturated | 12.6M/s | **43.6M/s** (3.4×) | [Fix A](docs/optimizations.md#fix-a-batched-event-publishing-bottleneck-3) |
| One thread owns each socket: 1 connection, p50 at 300K/s | 20.1 µs | **3.44 µs** | [Fix B](docs/optimizations.md#latency-sweep-one-connection-µs-median-of-5) |
| Sessions sharded over 2 I/O threads: 64 connections, p50 at 400K/s | 377 µs | **10.8 µs** | [Phase 7b](docs/optimizations.md#64-connections-p50-in-µs-p99-median-of-5) |
| Sessions sharded: 64 connections, saturated | 0.625M/s | **1.95M/s** (4.53M/s with 4 shards) | [Phase 7b](docs/optimizations.md#saturation-unpaced-m-commandss-median-of-5-range) |

**Two caveats on these numbers:**
- **The 377 µs baseline is not the original.** Fix B had itself raised
  that p50 from 40 µs; sharding took back that regression and more.
- **Latencies measured before Phase 8 may read a few percent off.** Until
  Phase 8 the TSC clock was calibrated against a time-sync-slewed clock, so
  those numbers read short or long by the slew of the process that
  measured them. Only the pipeline's 1M/s row was measured after the fix.
  See [Phase 8](docs/optimizations.md#phase-8-tsc-calibration-against-clock_monotonic_raw).

## Design decisions

- **Integer ticks and a flat price ladder.** Price is an index into a
  pre-sized array of levels per side, with no tree and no floating point;
  only the next-best-level scan is not O(1).
  ([order_book.hpp](include/tachyon/order_book.hpp), [types.hpp](include/tachyon/types.hpp))
- **Intrusive FIFO per level, 40-byte orders.** The links live in the
  order, so cancel is an O(1) unlink. 40 B beat `alignas(64)` by 8–14% on
  random cancels.
  ([order-layout.md](docs/order-layout.md#why-40-b-wins))
- **A slab pool and an open-addressing id map.** A free list and
  linear-probed 16-byte slots at load factor ≤ 0.5, both fixed-size, so
  nothing allocates and a lookup is about one cache miss.
  ([order_id_map.hpp](include/tachyon/order_id_map.hpp), [profiling.md](docs/profiling.md#5-the-order-id-map-dominates-single-threaded-matching))
- **A wait-free SPSC ring.** It uses free-running counters, one
  release/acquire pair per publication, a cached copy of the other side's
  index, and padded indices. The cached index is worth ~78 ns per round
  trip.
  ([spsc_ring.hpp](include/tachyon/spsc_ring.hpp), [spsc-ring.md](docs/spsc-ring.md#conclusions))
- **Batched publication.** The book stages a popped batch's events and
  publishes them with one release store. That removed a cache-coherence
  stall worth 3.4× of throughput.
  ([optimizations.md](docs/optimizations.md#fix-a-batched-event-publishing-bottleneck-3))
- **In-band shutdown and session lifecycle.** SessionOpen, SessionClose and
  Shutdown travel through the rings as messages, so every stage sees them
  in order with the data.
  - A socket closes only after the reports queued ahead of it are flushed.
  - A stop request only tells the I/O threads to stop reading; everything
    already queued drains before the threads exit.
  ([network.md](docs/network.md#threads-and-ownership))
- **Single-owner sockets, sharded with `SO_REUSEPORT`.** Each I/O thread
  owns both directions of its sessions, so no two threads touch a socket
  lock. Shards scale the syscall work, and the book round-robins them
  with a fairness bound.
  ([network.md](docs/network.md#sharded-io-phase-7b))
- **Deadlock freedom by construction.** The book waits in only one place,
  a full event ring.
  - I/O threads never wait: they hold a command when its ring is full, and
    drop a slow consumer instead of blocking on it.
  - So the waits-for graph has no cycle.
  ([network.md](docs/network.md#deadlock-freedom))
- **Connection-tagged order ids.** The internal id is the connection
  number in the top 16 bits and the client's id below it. A number is
  reused only once its session is closed and none of its orders rests.
  ([network.md](docs/network.md#order-ids-and-connection-numbers))
- **Zero allocation after start.** Every structure is sized at
  construction. Errors are returned as values, and there are no
  exceptions or virtual calls on the hot path.
  ([alloc_test.cpp](tests/alloc_test.cpp))

## How I verified it

- **Reference-model fuzzing.**
  - Seeded random operation streams run against a deliberately naive book,
    built on `std::map` and `std::list` and sharing no code with the real
    one. The comparison is full-depth, event for event.
    ([order_book_fuzz_test.cpp](tests/order_book_fuzz_test.cpp), [reference_book.hpp](tests/reference_book.hpp))
  - The threaded pipeline and the TCP server are checked report-for-report
    against the single-threaded book.
    ([network.md](docs/network.md#tests))
- **Mutation checks.** Each concurrency claim was checked by breaking it on
  purpose and watching a test fail:
  - a `relaxed` store where a release store belongs: TSan reports the race;
  - no maker-fill copies: the equivalence test fails;
  - an I/O thread that waits for ring room: the deadlock watchdog fires;
  - a publisher that retries on EAGAIN: a client on the *other* shard
    starves.
  ([Fix A](docs/optimizations.md#tests-and-the-mutation-check), [Phase 7b](docs/optimizations.md#tests-and-mutation-checks-1))
- **Sanitizers in CI.**
  - Every push to `main` and every pull request builds `release` on GCC
    and Clang, `debug` with ASan and UBSan, and `tsan`, all with
    `-Werror`.
  - It runs the full test suite in each, including the stress label, plus
    a server and load-client smoke run under each sanitizer.
  ([ci.yml](.github/workflows/ci.yml))
- **Zero-allocation tests.** They replace the global `operator new` and
  fail on any allocation after start, for the book, the pipeline, and
  whole TCP sessions on every shard at once.
  ([alloc_test.cpp](tests/alloc_test.cpp))
- **Interleaved, frozen-binary benchmarking.**
  - Before each optimization, the old binaries were built and frozen.
  - Old and new then ran alternately, repetition by repetition, on the
    same pinned CPUs. So drift during a session cannot pass for a gain.
  - Medians and ranges are reported, and runs the client could not sustain
    are marked as such.
  ([optimizations.md](docs/optimizations.md#method))

## Build, test, run

Linux x86-64, CMake ≥ 3.25, Ninja, and GCC 13 or Clang 18. GoogleTest and
Google Benchmark are fetched at configure time.

```sh
cmake --preset release           # also: debug (ASan+UBSan), tsan, profile
cmake --build --preset release
ctest --preset release           # everything; -LE stress skips the long concurrency tests
```

Benchmarks (release preset):

```sh
./build/release/bench/tachyon_bench            # the book on one thread
./build/release/bench/tachyon_pipeline_bench   # book between two rings: throughput, latency, stalls
./build/release/bench/tachyon_spsc_bench       # the ring alone
```

The server and the load client:

```sh
# I/O shards on CPUs 2 and 6, the book on 4; prints "listening on port 9000"
./build/release/net/tachyon_server --port 9000 --cpus 2,6,4

# one connection, 300K orders/s open loop; order-to-ack percentiles at the end
./build/release/tools/loadclient/tachyon_loadclient --port 9000 \
    --rate 300000 --count 1500000 --cpu 10
```

`tools/profile/sweep.sh` and `saturate.sh` script whole latency sweeps and
saturation runs ([profiling.md](docs/profiling.md#how-to-reproduce)).
- **Use two client processes for many connections.** One client process
  with 64 connections queues in itself: the 64-connection row above came
  from 2 clients of 32 connections each.

  ```sh
  tools/profile/sweep.sh --shards 2 --cpus 2,6,4 --connections 32 --clients 2 \
      --client-cpus 10,14 400000
  ```
- **Expect the medians to reproduce and the tails to wander.** On WSL2 the
  p99 moves severalfold between sessions. So does the 64-connection p50:
  10.8 µs in Phase 7b, 16–18 µs in a noisier Phase 8 session.

## Repository layout

| Path | What |
|---|---|
| `include/tachyon/`, `src/` | the engine: book, pool, id map, SPSC ring, pipeline, clocks |
| `net/` | the TCP server: protocol codec, gateway, publisher, I/O loop, `tachyon_server` |
| `tests/` | GoogleTest: unit, fuzz, stress (label `stress`), allocation |
| `bench/` | Google Benchmark: book, layout, ring, pipeline, loopback, clock |
| `tools/` | `flowgen` (synthetic order flow), `loadclient`, `profile/` scripts, `check_links.py` |
| `docs/` | design notes and measurements: [start here](docs/README.md) |

## Limitations and future work

- **Single symbol.** One book, one book thread.
- **No persistence or recovery.** There is no journal or snapshot; a
  restart starts from an empty book.
- **No cancel-on-disconnect, no report replay.**
  - A session's resting orders outlive it, and a reconnecting client
    cannot reach them.
  ([network.md](docs/network.md#known-limitation-orders-outlive-their-session-and-nobody-can-manage-them))
- **Measured on WSL2 only.**
  - Its vCPUs are scheduled by Hyper-V, and scheduling gaps of 0.1–0.8 ms
    are routine, which sets every p99.
  - Its syscall and loopback costs differ from bare metal.
  - The tails should be re-measured on bare metal with isolated cores
    (`isolcpus`, `nohz_full`) before they are compared with anything.
  ([network.md](docs/network.md#caveats), [pipeline.md](docs/pipeline.md#conclusions))
- **Kernel bypass or a shared-memory transport.** The loopback round trip
  is about 3.9 µs before any server code runs, which is most of the
  remaining median. ([optimizations.md](docs/optimizations.md#4-kernel-bypass-or-a-shared-memory-transport-not-attempted))
- **A flush deadline.** With many connections a `send()` still carries
  ~1.3 reports. Sharding spread those syscalls over more cores but did not
  reduce them. ([optimizations.md](docs/optimizations.md#flush-deadline-bottleneck-2))
- **Id-map prefetch.** The id map is 35% of single-threaded matching.
  Prefetching the slots for a batch's cancels is the next step.
  ([optimizations.md](docs/optimizations.md#5-the-order-id-map-pinned-by-profiling))

## License

[MIT](LICENSE)
