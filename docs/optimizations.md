# Optimizations: Phase 7

Phase 7 worked on bottlenecks 1–3 of [profiling.md](profiling.md#top-5-bottlenecks):

- **Fix A** batches the book's event publication.
- **Fix B** moves every socket onto one I/O thread.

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
  - The fix that keeps both gains is to shard sessions across several I/O threads; see [Future work](#future-work).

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

## Future work

### Shard sessions across I/O threads (bottleneck 2, and Fix B's regression)

- **The idea:** N I/O threads, each owning both directions of its own sessions. That keeps Fix B's guarantee that no socket is used from two threads, and restores the parallelism the three-thread server had.
- **Evidence:**
  - the I/O thread is ~90% in the kernel at 500K/s on 64 connections, at ~1.7 µs per syscall;
  - the 64-connection p50 at 400K/s rose from 40 to 270 µs;
  - one-connection saturation fell 20% when the publisher's work joined the gateway's.
- **What it needs:** one command ring per I/O thread into the book, or an MPSC ring; the book publishing events to the ring of the thread that owns each session; and a deadlock argument that extends to N cycles.
- **To pair with it:** a flush deadline (flush a session when its buffer passes a size or its oldest report passes an age), to raise reports per `send()` under load. Sweep the deadline, because it trades latency at moderate load.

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
