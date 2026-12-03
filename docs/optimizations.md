# Optimizations: Phases 7, 7b and 8

Phase 7 worked on bottlenecks 1–3 of [profiling.md](profiling.md#top-5-bottlenecks):

- **Fix A** batches the book's event publication.
- **Fix B** moves every socket onto one I/O thread.

Phase 7b ([below](#phase-7b-sharded-io)) splits the sessions across N such
I/O threads, which takes back Fix B's many-connection regression.

Phase 8 ([below](#phase-8-tsc-calibration-against-clock_monotonic_raw))
fixes the latency clock's calibration, which carried the host's clock
slew into every TSC latency in this document.

Bottlenecks 4 and 5 are left as [future work](#future-work), with their evidence.

**Summary**
- **Fix A, the event ring's coherence stall: fixed.**
  - The saturated in-process pipeline runs at **43.6M commands/s, up from 12.6M (3.4×)**. The book stage with a chasing consumer runs at 32.8M/s, up from 11.1M.
  - Over TCP it changes nothing measurable: the server was never limited by the book.
- **Fix B, socket-lock contention: fixed.**
  - On one connection, the latency step at ~250K/s is gone. p50 is **3.0–4.1 µs from 100K to 350K/s** (it was 16–23 µs above 200K/s), and 5.2 µs at 400K/s (was 23 µs).
  - Voluntary context switches fell from ~35–60K/s per network thread to **0**, and no stack sleeps in `__lock_sock`.
- **Fix B made the many-connection case worse at moderate load, and did not fix bottleneck 2.**
  - With 64 connections, each command still costs one `recv` and about one `send`, at ~1.7 µs of kernel time per call. One thread now makes all of those calls, one after another.
  - p50 rises from 40 µs to 270 µs at 400K/s, and from 65 µs to milliseconds at 500K/s.
  - Saturated throughput rises 14% (0.54M → 0.62M/s), but reports per `send()` stay at ~1.4–1.7.
  - On one connection, saturated throughput falls 20% (11.8M → 9.5M/s): the I/O thread now does the publisher's work as well as the gateway's.
  - The fix that keeps both gains is to shard sessions across several I/O threads: done in [Phase 7b](#phase-7b-sharded-io).

| Same-session medians, baseline = Phase 6 binaries (d336ab1) | Before | After | Change |
|---|---:|---:|---:|
| In-process pipeline, saturated (M commands/s) | 12.6 | 43.6 | **3.4×** |
| Book stage, consumer chasing (`MatchAndPush/0`, M/s) | 11.1 | 32.8 | **2.9×** |
| TCP, 1 connection, p50 at 300K/s | 20.1 µs | 3.4 µs | **5.8× lower** |
| TCP, 1 connection, p50 at 400K/s | 23.3 µs | 5.2 µs | **4.5× lower** |
| Voluntary context switches/s per network thread, 1 connection at 300K/s | 44–60K | 0 | gone |
| TCP, 1 connection, saturated (M commands/s) | 11.84 | 9.49 | **−20%** |
| TCP, 8 connections, saturated (M commands/s) | 3.31 | 3.46 | +5% |
| TCP, 64 connections, saturated (M commands/s) | 0.541 | 0.615 | +14% |
| TCP, 64 connections, p50 at 400K/s | 40 µs | 270 µs | **6.8× higher** |
| Reports per `send()`, 64 connections, saturated | 1.43 | 1.64 | bottleneck 2 remains |

## Method

- **Same session, interleaved.** Before any code change, the Phase 6 binaries were built at `d336ab1` and frozen: server, load client, pipeline bench, in both the `release` and `profile` presets.
  - Fix A's server and bench (`afterA`) were frozen the same way.
  - The final numbers come from runs that alternate baseline, afterA and final binaries, repetition by repetition, so drift during the session cannot show up as a gain.
  - Every server run, before and after, used the **baseline load client**.
- **CPUs.** Baseline and afterA servers ran on 2, 4 and 6 (gateway, book, publisher); the final server on 2 and 4 (I/O, book). The load client ran on 10.
- **Tools** (all in `tools/profile/`):

  | Run | Tool | Repetitions |
  |---|---|---|
  | Latency sweep | `sweep.sh` | 5 per rate, 2 s each |
  | Saturation | `saturate.sh` | 5, 4M commands each |
  | Pipeline benchmarks | `tachyon_pipeline_bench` | 10, in two passes |
  | Per-thread profiles | `server_profile.sh` | 3 |

  The profiles used `--switches` (one sample per context switch, with the stack that slept) and `--flame` (cpu-clock samples).
- **Machine:** as in [profiling.md](profiling.md#setup-and-limitations) (i5-13450HX, WSL2, 16 vCPUs). Medians throughout. Ranges are shown where runs disagree.

## Fix A: batched event publishing (bottleneck 3)

### What changed

**`SpscRing::try_push_batch(span)`** ([spsc_ring.hpp](../include/tachyon/spsc_ring.hpp)) pushes the longest prefix of a span that fits. It writes the slots with at most two `memcpy`s (wrapping at the end of the array), then publishes them all with **one** release store of `tail_`.
- It refreshes its cached copy of `head_` (an acquire load) only when the cache shows too little room.
- A partial push lets a batch larger than the ring go through in pieces.
- The memory-ordering argument is written out line by line in the function.

**`RingSink` stages events** ([pipeline.hpp](../include/tachyon/pipeline.hpp)) instead of holding one back as a lookahead.
- Events, passthroughs and the end marker are appended to a 64-entry stage on the sink's own cache lines.
- `end_command()` flags the command's last staged event `kLastOfCommand`.
- The book stage calls `flush()` after each batch of up to 64 commands that it pops from the command ring. So `tail_` moves, and the publisher pulls its cache line, **once per popped batch**, not once per event.
- **Overflow:** a command with more events than the stage holds commits all but its newest event early, so the newest can still be flagged. A command with more events than the ring holds goes through in pieces as room appears.
- **Single message:** a commit of one message uses the inline `try_push`. That avoids a variable-length `memcpy`, which is a libc call.

**Latency tradeoff.**
- At low load, a popped batch is one command, so nothing waits longer than that command's own matching.
- Batches grow only when commands are already queuing, and are capped at 64 commands, about 1.3 µs of matching at saturation.
- The paced 1M/s pipeline p50 moved from 287 ns to 305 ns, inside the run-to-run spread of 275–305 ns.

### Steps, each measured interleaved with the baseline

The steps were committed separately, and each was measured against the frozen baseline as it landed.

| Step | Commit | `MatchAndPush/0` (M/s) | `Throughput/Pipeline` (M/s) | Verdict |
|---|---|---:|---:|---|
| Baseline | `d336ab1` | ~10 | ~12.8 | |
| One ring commit per command | `a02b3f5` | ~10 | ~12.8 | No gain: commands average 1.16 events, so per-command commits remove almost no `tail_` stores. Uncontended cost +3 ns per command (`MatchAndPush/20000` 47.5 → 41.4M/s) from the libc `memcpy`. |
| + single-message commits through `try_push` | `ef38ee9` | ~10 | 13.9 | Recovers the uncontended cost, +8% pipeline. |
| One commit per popped command batch | `3fba335` | 31.2 | 40.7 | The fix. |

The per-command version is what [profiling.md](profiling.md#3-the-event-ring-push-stalls-on-cache-coherence-the-book-stages-4) proposed. It did not help, because almost every command produces one event, so "once per command" is "once per event". Batching across commands is what removes the handoffs. Switching to per-batch commits was approved as a change of scope during the phase.

### Final numbers (M commands/s, median of 10; pass 1 / pass 2)

| Benchmark | Baseline | After Fix A | Final (Fix A + B) |
|---|---:|---:|---:|
| `Baseline/SingleThread` (no rings) | 71.9 / 69.2 | 69.5 / 70.3 | 71.9 / 68.6 |
| `BookStage/PopOnly` | 110.7 / 127.2 | 130.0 / 121.7 | 127.4 / 113.6 |
| `BookStage/PopAndMatch` | 51.1 / 51.4 | 49.5 / 50.3 | 50.5 / 52.6 |
| `BookStage/MatchAndCopy` (sink into local memory) | 61.2 / 58.1 | 54.5 / 52.0 | 50.3 / 53.6 |
| `BookStage/MatchAndPush/drain_every_ns:0` (consumer chasing) | **10.9 / 11.4** | 32.1 / 29.3 | **32.5 / 33.2** |
| `BookStage/MatchAndPush/drain_every_ns:20000` (consumer lagging) | 47.6 / 49.2 | 51.4 / 48.3 | 50.9 / 50.8 |
| `Throughput/Pipeline/` (3 threads, saturated) | **12.5 / 12.8** | 43.1 / 43.4 | **43.9 / 43.4** |

- **Coherence is no longer the bottleneck.**
  - The chasing consumer now costs ~35% instead of ~77% (32.8 vs 50.9M/s lagging, against 11.1 vs 48.4).
  - The pipeline runs at ~85% of `PopAndMatch`. That is the book thread popping commands and matching, with no events published at all.
  - So the book thread is now bound by matching itself, which brings [bottleneck 5](#5-the-order-id-map-pinned-by-profiling) into play.
- **Fix B leaves the in-process pipeline unchanged** (final vs afterA). It only moved `BookStage` out of `Pipeline`.

### What did not improve, and why

- **Per-command commits.** See the steps table above.
- **`MatchAndCopy` is ~10% slower** (59.7 → 52–53M/s).
  - The benchmark's local model of the sink now stages events the way `RingSink` does, then copies them out. The lookahead built each event once.
  - In the real sink the ring push dominates, so the pipeline does not see this cost.
- **The TCP server did not get faster.**
  - afterA against baseline: one-connection saturation 11.5M against 11.8M/s, and the latency sweep is unchanged within noise (one 250K/s cell excepted).
  - The server's ceiling was the gateway's decoding and the sockets, never the book thread.
  - Fix A matters for the in-process pipeline and for the headroom of the book core, not for TCP clients.

### Tests and the mutation check

- **`spsc_ring_test`** (`BatchPush*`), single-threaded for every tuning:
  - an empty span;
  - a prefix push into a nearly full ring;
  - a full ring;
  - a wrap across the end of the array;
  - interleaving with every push and pop.
- **`spsc_ring_stress_test`** (label `stress`): five pinned cases with random batch sizes up to 3× the capacity.
- **`pipeline_test`** (`RingSinkTest`):
  - nothing is visible before `flush()`;
  - flags and order survive a spill;
  - a batch larger than the ring goes through in pieces.
- **`pipeline_stress_test`:** commands that sweep 100 makers (101 events each) against default and 16-slot rings, checked against the single-threaded book.
- **Mutation check:** with `try_push_batch`'s `tail_` store made `relaxed`, the TSan build reports a data race between `try_pop`'s slot read and `try_push_batch`'s `memcpy`.

## Fix B: one I/O thread owns every socket

Fix B targets bottleneck 1 and, through batched flushes, bottleneck 2.

### What changed

- **The server has two threads:** `tachyon-io` and `tachyon-book` (a `DuplexPipeline`).
  - The I/O thread runs `IoLoop` ([io_loop.hpp](../net/include/tachyon/net/io_loop.hpp)). Each iteration drains up to 256 events and encodes them, flushes each dirty session once, then reads up to 64 commands. No step waits.
  - A command that finds the command ring full is held, not spun on.
- **EPOLLOUT.** A session whose `send()` returned EAGAIN waits for EPOLLOUT; it is no longer retried blindly.
- **The gateway** lost its blocking loop.
- **Reference:** [network.md](network.md#threads-and-ownership) has:
  - the ownership table and why the fd-recycling hazard is gone;
  - the EPOLLOUT details;
  - the deadlock-freedom argument.

### Latency sweep, one connection (µs, median of 5)

| Offered rate | Baseline p50 | p99 | After Fix A p50 | **Final p50** | p99 | Reports per `send()`, before → after | Voluntary switches/s, gateway / publisher → I/O / book |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 100K/s | 3.97 | 155 | 3.97 | **3.94** | 71 | 1.31 → 1.35 | 416 / 382 → 0 / 0 |
| 150K/s | 4.08 | 161 | 3.98 | **3.90** | 148 | 1.35 → 1.36 | 2.0K / 1.7K → 0 / 0 |
| 200K/s | 4.19 | 179 | 4.08 | **3.89** | 70 | 1.47 → 1.37 | 6.0K / 6.9K → 0 / 0 |
| 250K/s | 16.38 | 228 | 8.03 | **4.08** | 72 | 2.63 → 1.37 | 29.7K / 36.5K → 0 / 0 |
| 300K/s | 20.09 | 204 | 19.71 | **3.44** | 177 | 4.00 → 1.41 | 37.6K / 38.1K → 0 / 0 |
| 350K/s | 22.66 | 246 | 20.35 | **2.98** | 57 | 5.24 → 1.46 | 35.0K / 43.1K → 0 / 0 |
| 400K/s | 23.30 | 330 | 23.04 | **5.15** | 185 | 6.32 → 2.11 | 32.8K / 47.4K → 0 / 0 |

- **The step is gone.**
  - In the baseline, reports per `send()` rose with load because the publisher batched while it slept on the socket lock.
  - Now a `send()` carries ~1.4 reports up to 350K/s, the latency stays at the loopback floor, and at 400K/s batching starts on its own (2.1 per send).
- **The 300–350K/s medians come out *below* the 100K/s one.** Busier threads probably stay out of idle states. Not investigated.
- **p99 is lower in every row,** though the tails here are still mostly the host ([network.md](network.md#caveats)).

### The socket lock, profiled (300K/s, one connection, `profile` build, 3 runs)

| | Baseline | Final |
|---|---:|---:|
| Voluntary context switches/s | gateway 57.5–60.5K, publisher 43.6–45.9K | I/O 0, book 0 |
| Context-switch stacks in `__lock_sock` | 100% (gateway), 99.9–100% (publisher) | none. In one run the I/O thread was switched out 73 times in 3 s, all involuntarily, in TCP send and wakeup paths. |
| cpu-clock samples in "kernel: socket lock wait" | gateway 2.2–2.4%, publisher 1.3–1.8% | 0 |
| p50 (with perf attached) | 15.6–16.3 µs | 3.46–3.47 µs |
| Network threads' kernel time | gateway 49–53%, publisher 50–51% | I/O 67–79% |

The last row is where the cost went:
- The I/O thread spends 67–79% of its time in the kernel at 300K/s on one connection, so it has less headroom than the two threads had together.
- With perf attached, one of the three runs had a p99 of 8 ms; the other two had 41–64 µs.

### Saturation (unpaced, 4M commands, median of 5)

| Connections | Baseline (M/s) | After Fix A | **Final** | p50, before → after | Reports per `send()`, before → after | Client EAGAIN, before → after |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 11.84 | 11.48 | **9.49** | 30.3 → 27.5 ms | 72.7 → 86.4 | 332K → 552K |
| 8 | 3.31 | 3.26 | **3.46** | 554 → 487 ms | 9.35 → 11.6 | 145K → 189K |
| 64 | 0.541 | 0.544 | **0.615** | 3.98 → 3.49 s | 1.43 → 1.64 | 0 → 0 |

### Many connections (64 connections, one client process)

**Paced sweep, p50 in µs, median of 3** (a separate sweep run after the main measurements, also interleaved):

| Offered rate | 200K/s | 300K/s | 400K/s | 450K/s | 500K/s |
|---|---:|---:|---:|---:|---:|
| Baseline | 11.5 | 20.5 | 39.7 | 51.7 | 65.5 |
| Final | 13.3 | 26.4 | **270** | **573** | **4,178** (2.1–10.7 ms) |
| Final, frames per `recv` | 1.03 | 1.12 | 1.97 | 3.27 | 11.3 |

**At 500K/s, from per-thread times** (3 runs, no perf attached):

| | Baseline | Final |
|---|---:|---:|
| Reports per `send()` | 1.47 | 1.40 |
| `send()` calls in 6 s | 2.66–2.69M | 2.94–2.96M |
| `recv()` calls in 6 s | 4.43–4.52M (half empty) | 0.24–0.38M |
| Kernel time | gateway 1.24–1.41 s + publisher 2.28–2.37 s per 3 s | I/O 2.62–2.75 s per 3 s |
| Kernel time per `send()` | ~1.71 µs (publisher) | ~1.7 µs per syscall (I/O) |
| p50 | 58–62 µs | 2.1–6.7 ms |

- **Why it is worse.** With 64 sessions, each command is about one `recv` and one `send` of its own, at ~1.7 µs of kernel time each, and the I/O thread now pays for both.
  - At 500K/s that thread is ~90% in the kernel.
  - It falls behind, commands queue in the sockets' receive buffers (11 frames per `recv`), and the median becomes queueing delay.
  - The baseline spread the same calls over two threads and stayed at 60 µs.
  - In total the final server spends less kernel time (2.7 s against 3.6 s, with no lock and far fewer empty `recv`s), but on one core.
- **Why bottleneck 2 is not fixed.**
  - The per-iteration flush was meant to batch reports under load. With 64 sessions, though, the events one iteration drains are spread over most sessions, so a `send()` still carries ~1.4 reports.
  - A one-off experiment with 4× and 16× larger budgets (event/read 1024/256 and 4096/1024; 2 runs; not committed):
    - reports per `send()` stayed at 1.5–1.6;
    - p50 at 500K/s became 0.6–0.7 ms instead of tens of ms in that sweep's runs of the default.
  - More batching needs either waiting (a flush deadline, which trades latency) or more threads.

### One connection at saturation: where the 20% went

One run each with `--flame`, 24M commands, perf attached (9.8M → 7.9M/s under perf):

| Thread | Gateway logic | Publisher logic | Loop, polling | Syscall entry/exit | TCP send / receive / loopback |
|---|---:|---:|---:|---:|---:|
| Baseline gateway | 64% | | | 28% | ~1% |
| Baseline publisher | | 14% | 73% (idle) | 1% | 11% |
| Final I/O | 30% | 13% | 23% | 21% | 8% |

- In the baseline, the gateway thread was the one-connection ceiling: decoding and `epoll`/`recv` calls with no idle time. The publisher was 73% idle.
- The I/O thread now runs both stages in series, so the publisher's work, ~13%, comes straight off decoding.
- Per-session send buffering did its job: 86 reports per `send()`.

### Guarantees kept

- **In-band session lifecycle:** SessionOpen, SessionClose and Reject still pass through the book.
- **The connection-number reuse rule:** a number is reused only when its session is closed and none of its orders still rests in the book.
- **Slow-consumer disconnect.**
- **Inbound backpressure** with the 384/128 water marks.
- **No allocation after `go()`:** `alloc_test` covers a whole session on the two-thread server.

All the server, integration, flow-control, slow-consumer, number-reuse and loopback stress tests pass unchanged in their bodies. The gateway, publisher and backpressure fixtures now run their components inside `IoLoop`, since the threads they built no longer exist.

### Tests and mutation checks

**Tests:**
- `DuplexEquivalence*` (`pipeline_stress_test`): an in-memory I/O stage with the same hold-and-drain rule, with 16-slot rings and 101-event commands, against the single-threaded book.
- `NetDeadlock.FullRingsBothWaysWithManyFillsPerCommand`: 16-slot rings with inbound backpressure off, 25 market orders that each fill 40 makers. The counters show both rings full.
- `NetDeadlock.ClientThatWritesEverythingBeforeReading`: a 200K-request burst written before any read, through a 4 KB window, while a second client must still be answered.
- `NetFlowControl.ReaderThatFallsBehindIsResumedByEpollout`.

**Mutation checks, each run by hand against these tests, then reverted:**

| Mutation | Result |
|---|---|
| The in-memory duplex stage waits for room in the command ring | the 16-slot `DuplexEquivalence` case hangs |
| `IoLoop` waits for room in the command ring instead of holding | `FullRingsBothWays` deadlocks; the watchdog aborts at 60 s |
| The publisher's flush spins on EAGAIN | `ClientThatWritesEverythingBeforeReading` fails: no answer to the other client's request 696 |
| `on_writable()` does nothing | the EPOLLOUT test's session is stranded and the test fails |

## Phase 7b: sharded I/O

Fix B put every socket on one I/O thread. With 64 connections each command
costs about one `recv` and one `send` at ~1.7 µs of kernel time each, and
that one thread paid for all of them: ~90% kernel time, and a p50 that
became queueing delay from 400K/s. Phase 7b runs N I/O threads ("shards"),
each owning both directions of its own sessions, around the one book. The
design (accept with `SO_REUSEPORT`, connection-number ranges, round-robin
fan-in with its fairness bound, fan-out to the owner, the N-shard deadlock
argument and its head-of-line cost) is in
[network.md](network.md#sharded-io-phase-7b). The default is **two shards**.

**Summary**
- **64 connections:** two shards keep p50 at **10.8 µs at 400K/s** (HEAD:
  377 µs), **14.9 µs at 500K/s** (HEAD: 68 ms) and **38 µs at 600K/s**, a
  rate HEAD cannot sustain. Saturated throughput rises **0.625 → 1.95M/s
  (3.1×)** with two shards and **4.53M/s (7.3×)** with four.
- **8 connections:** p50 at 400–600K/s falls from 20–39 µs to 8–16 µs;
  saturated throughput rises 3.50 → 7.41M/s, with a range of 4.5–10.8M/s
  that tracks how the kernel happened to split the 8 sessions.
- **1 connection:** no change, by design (one session is one shard), and no
  regression: p50 within 0.1 µs at every rate from 100K to 400K/s, and
  saturated 9.33 → 9.50M/s over 15 interleaved pairs.
- **Bottleneck 2 is parallelized, not fixed.** Reports per `send()` at
  moderate load stay at ~1.3; there are as many syscalls as before, on more
  cores. Under saturation each thread's own backlog batches more (2.06 →
  3.95 reports per `send()` with two shards, 7.81 with four).

| Same-session medians, baseline = HEAD before Phase 7b (9abbaea) | HEAD | 2 shards | 4 shards |
|---|---:|---:|---:|
| 64 connections, p50 at 400K/s | 377 µs | **10.8 µs** | 9.9 µs |
| 64 connections, p50 at 600K/s | not sustained (339 ms) | **38 µs** | 21 µs |
| 64 connections, saturated (M commands/s) | 0.625 | **1.95** | 4.53 |
| 64 connections, saturated, reports per `send()` | 2.06 | 3.95 | 7.81 |
| 64 connections, I/O kernel time per thread at 400K/s | 90% | 67–77% | 54–63% |
| 8 connections, p50 at 600K/s | 38.7 µs | **16.2 µs** | 11.5 µs |
| 8 connections, saturated (M commands/s) | 3.50 | **7.41** | 11.10 |
| 1 connection, p50 at 300K/s | 3.44 µs | 3.44 µs | |
| 1 connection, saturated (M commands/s, 15 pairs) | 9.33 | 9.50 | |
| In-process pipeline, saturated (M commands/s) | 43.2 | 44.0 | |

### Method

As in Phase 7:
- **Frozen binaries.** Before any code change, HEAD (`9abbaea`) was built
  in `release` and `profile` and frozen: server, load client, pipeline
  bench. After the last code commit the final binaries were frozen the same
  way. The load client is byte-identical in both, and every run used the
  baseline's.
- **Interleaved:** each repetition runs HEAD, then the final server with 1,
  2 and 4 shards, so drift cannot show up as a difference.
- **CPUs:** the book on 4; I/O on 2 (HEAD, 1 shard), 2 and 6 (2 shards), or
  2, 6, 8 and 12 (4 shards); load clients on 10 and 14. Even vCPUs are
  distinct physical cores.
- **Two client processes for 64 connections, for every server.** One
  process tops out at ~0.6M commands/s unpaced, which would cap the sharded
  servers and not HEAD. 8 and 1 connections use one process.
- **Achieved rate checked:** at 600K/s on 64 connections, both clients of
  the 2- and 4-shard servers sent exactly 300K/s with zero pacer lag; HEAD's
  sent ~230K/s each, held back by TCP backpressure. HEAD's 500K and 600K/s
  rows are therefore overload, not latency at that rate.
- **Repetitions:** sweeps 5 per rate, 2 s each; saturation 5, 4M commands
  (64 connections: 2 × 2M), plus a 15-pair rerun on one connection; per-thread
  times 3 per cell, from `server_profile.sh` (`thread_times.sh`, no perf
  attached), with the warmup sized to the client's stream generation and
  runs whose client finished early repeated.

### 64 connections: p50 in µs (p99), median of 5

| Offered rate | HEAD | 1 shard | 2 shards | 4 shards |
|---:|---:|---:|---:|---:|
| 100K/s | 8.0 (158) | 4.4 (248) | 4.7 (159) | 5.6 (145) |
| 200K/s | 8.5 (770) | 7.5 (134) | 5.1 (155) | 7.2 (61) |
| 300K/s | 17.3 (1,581) | 16.2 (950) | 9.1 (159) | 8.7 (352) |
| 400K/s | 377 (6,324) | 442 (7,176) | **10.8** (189) | 9.9 (246) |
| 500K/s | 68,000 (overload) | 75,000 (overload) | **14.9** (336) | 13.6 (199) |
| 600K/s | 339,000 (overload) | 414,000 (overload) | **38.0** (1,036) | 21.3 (266) |
| Frames per `recv` at 600K/s | 405 | 452 | 1.22 | 1.16 |

- HEAD's 100K/s median is bimodal across runs (4.3–8.2 µs); the others are not.
- With one shard the final server behaves like HEAD, as it should: it is
  the same single I/O thread.
- The sharded servers keep reads at ~1 frame per `recv` at 600K/s: no
  command waits in a socket buffer. HEAD's I/O thread falls behind from
  ~400K/s and the median becomes queueing in the sockets.

### 8 connections: p50 in µs, median of 5

| Offered rate | HEAD | 1 shard | 2 shards | 4 shards |
|---:|---:|---:|---:|---:|
| 100K/s | 4.61 | 4.61 | 4.58 | 4.86 |
| 200K/s | 4.74 | 4.70 | 4.77 | 5.21 |
| 300K/s | 6.88 | 6.78 | 6.24 | 6.50 |
| 400K/s | 20.0 | 20.1 | **7.7** | 7.7 |
| 500K/s | 31.5 | 31.7 | **13.3** | 9.7 |
| 600K/s | 38.7 | 37.6 | **16.2** | 11.5 |

### Saturation (unpaced; M commands/s, median of 5 [range])

| Connections | HEAD | 1 shard | 2 shards | 4 shards | Reports per `send()`, HEAD → 2 → 4 shards |
|---:|---:|---:|---:|---:|---:|
| 64 | 0.625 [0.615–0.642] | 0.667 | **1.951** [1.664–2.057] | 4.534 [3.54–5.96] | 2.06 → 3.95 → 7.81 |
| 8 | 3.50 [3.38–3.61] | 3.49 | **7.41** [4.47–10.85] | 11.10 [9.29–13.96] | 11.6 → 25.3 → 32.1 |
| 1 | 9.40 [9.11–9.76] | 9.73 | 9.27 [7.90–9.39] | 8.74 [7.25–9.28] | 86.5 → 86.5 → 86.8 |
| 1, rerun with 15 pairs | 9.33 | 9.38 | **9.50** (+1.3% paired, ahead in 12 of 15) | | |

- **The 8-connection range is the kernel's hash.** In the per-thread runs,
  a 4/4 split of the 8 sessions gave ~10M/s, 3/5 gave 7.1–8.0M/s and 6/2
  gave 4.5M/s: throughput is bounded by the busier shard. Nothing can move a
  session once the kernel has placed it ([network.md](network.md#accept-one-listener-per-shard-so_reuseport)).
- **One connection:** the 5-rep medians put 2 shards 1.4% below HEAD with a
  low outlier, so the cell was rerun with 15 interleaved pairs, which put it
  1.3% above. One connection uses one shard; the book's extra visit to an
  empty command ring per round does not show. Four shards' 8.74M/s (5 reps,
  ranges overlapping) was not investigated further; four is not the default.

### Per-thread CPU time (3 runs; kernel % of each I/O thread, range)

| Load | HEAD | 2 shards | 4 shards |
|---|---:|---:|---:|
| 64 connections, 400K/s | 89–90% | 67–77% | 54–63% |
| 64 connections, 600K/s | 89–94% (sustains ~0.45M/s) | 79–90% (0.60M/s) | 57–82% (0.60M/s) |
| 64 connections, saturated | 86–90% (0.62M/s) | 82–88% (1.84M/s) | 63–90% (3.91M/s) |
| 8 connections, saturated | 68–70% (3.41M/s) | 40–62% (4.5–8.0M/s) | 38–56% (9.2–11.3M/s) |
| 1 connection, 300K/s | 66–71% | 77–83% with the session; 33–35% without | |
| 1 connection, saturated | 32–35% | 33–38% | |

- **Read kernel % with care.** Every I/O thread busy-polls, so it is 100%
  busy whatever its load: an idle shard, with no sessions at all, still
  shows ~35% kernel and ~70% user, from `epoll_wait` calls with timeout 0.
  The share of kernel time falls with load spread over more threads, but
  the clearer signal is queueing: frames per `recv` (1.2 against 405 at
  600K/s) and the p50s above.
- **Voluntary context switches:** 0 on every I/O thread in every run, as in
  Phase 7; the book thread is ~100% user throughout.

### The core pipeline did not move

`Throughput/Pipeline` (in-process, saturated; 10 repetitions, two passes):
HEAD 42.3 / 44.1M commands/s, final 44.1 / 43.9M/s. The sharded stage is
new code beside `BookStage`, which the in-process pipeline still uses.

### What did not improve, and why

- **Reports per `send()` at moderate load: still ~1.3.** Sharding spreads
  the syscalls over more cores; it does not remove any. A flush deadline
  would ([future work](#flush-deadline-bottleneck-2)).
- **One connection.** One session is one shard, by construction.
- **Uneven splits.** The kernel's 4-tuple hash places sessions with no
  regard for load, and nothing rebalances them. With few connections the
  split is often lopsided (6/2 of 8 halved the 2-shard throughput).
- **The cost of a shard.** Each I/O thread is a busy-polling core, idle or
  not, plus ~20 MiB of session buffers and a resting-order shadow. Four
  shards beat two at 64 connections (4.53 against 1.95M/s saturated), but
  cost two more cores; the default stays at two.
- **Cross-shard head-of-line blocking** is new: while one shard's event
  ring is full, the book stalls for all of them. It is bounded by one I/O
  iteration because no I/O thread ever waits on a client, and unbounded
  against the hypervisor descheduling a thread ([network.md](network.md#deadlock-freedom)).

### Tests and mutation checks

**Tests** (details in [network.md](network.md#tests)):
- The sharded book stage against the single-threaded book with 1, 2 and 4
  shards, default and 16-slot rings, including 100-maker sweeps across
  shards; a core fairness test of the per-ring bound.
- Every server-level test, run with one shard and two.
- With clients placed on chosen shards: cross-shard trading with exact
  resting counts; number reuse across shards; round trips on one shard
  during a flood on the other (release: p99 80–470 µs); the deadlock tests
  with makers and takers apart.
- `alloc_test`: no allocation with one session per shard running at once.

**Mutation checks, each run by hand, then reverted:**

| Mutation | Result |
|---|---|
| The sink does not copy maker fills to the maker's shard | the sharded equivalence test fails; all three cross-shard server tests fail |
| The book drains a ring until it is empty instead of round-robin | the core fairness test fails. The server-level flood/trickle test **still passes** (trickle p99 58–93 µs): in the server the book is never the bottleneck, so a flooded ring keeps emptying. |
| The in-memory I/O stage waits for room in the command ring | the 16-slot two-shard equivalence case hangs |
| `IoLoop` waits for room in the command ring | the two-shard deadlock test's watchdog aborts at 60 s |
| The publisher's flush retries on EAGAIN | the client on the **other** shard gets no answer: the stuck thread stops draining its event ring and the book stalls for every shard |
| The gateway ignores its number range | the ranged gateway test fails |

### A flaky clock test, fixed on the way

`TscClockTest.TracksSteadyClockWithinPointOnePercent` failed once in a
Phase 7 gate. The cause was not preemption between paired reads, as first
assumed: `steady_clock` (`CLOCK_MONOTONIC`) is slewed by the host's time
sync through `adjtimex` ticks, measured at ~2.8% slower than
`CLOCK_MONOTONIC_RAW` here, with its rate stepping by up to ~1.8% between
50 ms windows, while the TSC tracks `CLOCK_MONOTONIC_RAW` to within 3e-5.
The test now checks the TSC's rate against `CLOCK_MONOTONIC_RAW` to 1e-4,
and against `steady_clock` only within the kernel's ±10% tick bound
(commit `51fd065`). `TscClock` still calibrated against `steady_clock`
here; [Phase 8](#phase-8-tsc-calibration-against-clock_monotonic_raw)
calibrates it against `CLOCK_MONOTONIC_RAW`.

## Phase 8: TSC calibration against `CLOCK_MONOTONIC_RAW`

### What changed

- **The bug.** `TscClock::calibrate()` measured the TSC's rate against
  `steady_clock` over 20 ms. `steady_clock` is `CLOCK_MONOTONIC`, which
  this WSL2 guest's time sync slews by retuning the kernel tick
  (`adjtimex`).
  - Measured: the tick moved between 9716 and 9967 (10000 nominal) within
    seconds, and a 20 ms calibration against `steady_clock` came out
    5.3–8.3% off the raw rate.
  - Every TSC latency was scaled by that process's error. Mostly it read
    short.
- **The fix** (commit `8d09a5e`). The rate is measured against
  `CLOCK_MONOTONIC_RAW`, which nothing slews; it is accurate to ~4e-7. The
  origin is still taken from `steady_clock`, so `LatencyClock`'s fallback
  counts from the same zero.
- **The log line** (commit `ba991bf`). Each process prints its own
  calibration. `tachyon_server` prints it on stdout, `tachyon_loadclient`
  on stderr, and the pipeline, SPSC and loopback benchmarks put it in
  their benchmark context:

  ```
  latency clock: TSC 2.611211 ticks/ns; steady_clock ran at 0.96533 x CLOCK_MONOTONIC_RAW over the 20.0 ms calibration window
  ```

  Within one hour, that ratio took the values 0.918, 0.927, 0.965, 0.989
  and 1.003.
  - Under the old calibration, a TSC duration equalled the raw duration
    times this ratio. So the line also converts a number measured with the
    old clock, given the ratio of the process that measured it.

### Effect (5 runs interleaved, median [range])

HEAD (`699c725`) against the fix. Each server is paired with its own load
client, since the client stamps the latencies.
- **CPUs:** the server ran on 2, 6 and 4 (two I/O shards, then the book).
- **Clients:** one connection used one client on CPU 10. 64 connections
  used 2 clients of 32 connections each, on 10 and 14.

| | HEAD | Fix | Beyond range |
|---|---:|---:|---|
| Pipeline p50 at 1M/s | 287 [269–289] ns | 297 [295–309] ns | yes, +3.5% |
| Pipeline p99 at 1M/s | 17.8 [16.6–144] µs | 42.0 [28.8–110] µs | no |
| Pipeline saturated (`steady_clock`-timed) | 40.9 [40.2–43.6] M/s | 40.0 [37.6–41.4] M/s | no |
| 1 connection, 100K/s: p50 | 4.01 [3.94–4.06] µs | 4.29 [4.16–4.64] µs | **yes, +7%** |
| 1 connection, 100K/s: p99 | 204 [133–214] µs | 220 [130–930] µs | no |
| 1 connection, 300K/s: p50 | 3.46 [3.44–3.49] µs | 3.44 [3.44–3.46] µs | **no, unchanged** |
| 1 connection, 300K/s: p99 | 96 [63–143] µs | 131 [103–195] µs | no |
| 64 connections, 400K/s: p50 | 15.9 [11.9–17.1] µs | 15.6 [14.3–19.2] µs | no |
| 64 connections, 400K/s: p99 | 680 [455–1073] µs | 528 [391–786] µs | no |

**Only the ruler changed.** The server reads the clock only to stamp.

**How large the slew was.** The pipeline bench paces 200 ms of work on the
TSC clock and times it with `steady_clock`:
- with HEAD's calibration it read 200.1 ms;
- with the fix it read 193.8, 193.8, 193.8, 187.4 and 180.1 ms;
- so `steady_clock` ran 3–10% slow during these runs.

**These runs were noisier than Phase 7b's.** At 64 connections HEAD read
15.9/680 µs at 400K/s, against Phase 7b's 10.8/189 µs.

**What it means for the earlier numbers.**
- Every TSC-stamped latency in this document and in the other docs was
  measured with the old calibration. Each read short or long by the slew
  of the process that measured it: typically a few percent, which is
  within run-to-run noise except for tight p50s.
- Rates that the load client measures (saturation commands/s) use the
  same clock, with the same caveat.
- The pipeline bench's throughput is timed by `steady_clock` itself. So it
  carries its run's slew before and after this fix (see the open items
  below).

### Open

- **1 connection, 300K/s: the p50 did not move** (3.46 → 3.44 µs). In the
  same repetitions the pipeline bench measured `steady_clock` at ~0.966×
  raw, which should have raised it ~3.5%.
- **1 connection, 100K/s: the p50 moved +7%** (4.01 → 4.29 µs), about
  twice the slew measured alongside it.
- **Likely cause:** per-process calibration differences.
  - Each load client calibrated once, over its own 20 ms window, and the
    slew steps between ~0.92 and ~1.00 within minutes.
  - A HEAD client whose window saw a ratio near 1.0 reads like the fix; one
    that saw ~0.93 reads 7% short.
  - Those runs did not record their calibration, so this is not settled.
- **Now checkable** through the log line. Rerun the comparison with a
  HEAD-calibration build that prints the same line. Each HEAD run's
  latencies divided by its ratio should then match the fixed runs.
- **The pipeline bench's throughput is timed by `steady_clock`.** Timing it
  with `LatencyClock` would take the slew out of it as well. Its context
  line records the ratio meanwhile.

### Tests and mutation checks

- `MeasuresDurationsInRawClockNanoseconds`: a TSC duration over 50 ms
  matches `CLOCK_MONOTONIC_RAW` within 1e-4.
  - Calibrating against `steady_clock` again fails it 10 runs of 10
    (ratio 0.966).
- `RecordsSteadyClockRateOverTheCalibrationWindow`: the recorded ratio
  matches an independent measurement over a span that encloses the
  window. They agree to ~5e-7; the tolerance is 1e-4, with a retry in case
  a tick change lands in the extra millisecond.
  - Recording 1.0 fails it 10 runs of 10, and so does recording the
    inverse ratio.
- `DescribesTheCalibrationOnOneCommaFreeLine`: the line is a single line
  with no commas, so the scripts' CSV parsers skip it.
- All of them, under 20 busy loops:
  - 200 runs in fresh processes: 0 failures, 0 skips;
  - 200 `--gtest_repeat` runs: 0 failures, 0 skips.

## Future work

### Flush deadline (bottleneck 2)

- **Evidence:** with 64 connections, reports per `send()` stay at ~1.3 at
  every paced rate, before and after sharding; each costs ~1.7 µs of kernel
  time. Sharding put those calls on more cores; it did not make fewer.
- **The idea:** flush a session when its buffer passes a size or its oldest
  report passes an age, instead of after every loop iteration.
- **Risk:** it trades latency at moderate load for fewer syscalls; sweep the
  deadline.

### 4. Kernel bypass or a shared-memory transport (not attempted)

- **Evidence:**
  - The loopback ping-pong round trip is **3.87 µs** p50 with no server code ([profiling.md (d)](profiling.md#d-kernel-time-vs-our-code-in-the-round-trip)).
  - With the step gone, the one-connection p50 is 3.0–4.1 µs from 100K to 350K/s, which is that floor.
  - A `send` costs ~1.7–2.2 µs whatever its size.
  - Our code's share of the round trip was ≤ ~0.5 µs before this phase.
- **What it would buy:** most of the remaining median, and most of the many-connection syscall cost.
- **Why not now:** a new transport with its own session handling; kernel bypass is not available on WSL2.

### 5. The order id map, pinned by profiling

- **Evidence:**
  - The id map is 35% of single-threaded matching ([book_flowgen.svg](profiles/book_flowgen.svg)); the first probe alone is 10% of samples.
  - profiling.md expected this to matter only once bottleneck 3 was fixed, and that is now the case. The saturated pipeline runs at ~85% of `PopAndMatch`, so the book thread is bound by matching.
- **First step:** prefetch the id map slots of the cancels and reduces in each popped batch of up to 64 commands, a few commands ahead. It is low risk, and `Baseline/SingleThread` and `Throughput/Pipeline` measure it directly.
- **Expected gain:** up to ~4–5 ns of the book's ~23 ns per command.
