# Matching pipeline: measurements

`Pipeline` ([include/tachyon/pipeline.hpp](../include/tachyon/pipeline.hpp)) runs the order book on its own pinned thread:

```
gateway --Command ring--> book --Outbound ring--> publisher
```

This note records what the pipeline costs on top of matching alone, the latency it delivers at fixed offered rates, and what happens when a stage stalls.

> **Phase 7 update.** These are the Phase 4 measurements. Phase 7 replaced the sink's one-event lookahead with staging, committed once per popped command batch, and the saturated pipeline now runs at ~43M commands/s, up from ~13M in the same session. See [optimizations.md](optimizations.md#fix-a-batched-event-publishing-bottleneck-3).

**Summary**
- **Throughput:** the pipeline sustains 15–16M commands/s, against 64M/s for the same stream on one thread.
  - The book thread is the bottleneck: on top of matching, it pays for a ring pop per command and a ring push per event.
  - Draining commands in batches of up to 64 is worth +60% (9.3–9.7M/s with single pops).
- **Latency:** paced at 1M, 5M and 10M commands/s, the median end-to-end latency is 300–350 ns. That covers gateway in, book, and publisher out, with 1.16 events per command.
- **Tails:** p99 is tens of µs and p99.9 is 100–500 µs. The pipeline does not cause these. On this WSL2 host, a thread pinned alone on a vCPU still loses 1–2.4% of its time to scheduling gaps of up to ~0.8 ms.
- **At saturation:** latency is set by the command ring, not by matching. Measured: ~250 µs median. That is 4096 queued commands drained at ~16M/s, exactly Little's law.
- **Backpressure:** nothing is ever dropped (the equivalence tests prove it). A 50 µs publisher stall every 10K messages never reaches the book with the default 16K-slot event ring. With 64-slot rings it reaches the gateway, as designed.
- **A layout bug found by this benchmark:** false sharing in the first version cut throughput by more than half (see [The false-sharing fix](#the-false-sharing-fix)).

## Setup

- **Code:** `bench/pipeline_bench.cpp`, target `tachyon_pipeline_bench` (release preset: GCC 13, `-O3 -march=native`).
- **Workload:** 2M commands from `tools/flowgen` (seed 2026, default mix). `tachyon_flowgen --seed 2026 --count 2000000` reports:

  | Command | Share |
  |---|---:|
  | Passive limit (1–10 ticks from the mid) | 48.0% |
  | Cancel of a live order | 40.0% |
  | Aggressive limit (1–3 ticks through the mid) | 6.0% |
  | Market | 2.0% |
  | Reduce of a live order | 4.0% |

  - 1.16 events per command, 315K fills, zero rejects.
  - 400–640 orders resting.
  - The mid drifts over a 158-tick range.
- **Book:** prices 0–4095, `max_orders` 4096 (flowgen's cap, so the id map stays small; see the Phase 2 note in `bench/order_book_bench.cpp`).
- **Rings:** command ring 4096 × 32 B; event ring 16384 × 48 B.
- **CPUs:** three distinct cores as the guest reports them, from `pick_cpus(3)`: gateway on CPU 2, book on CPU 4, publisher on CPU 6.
- **Method:**
  - Each run builds a fresh pipeline with an empty book and replays the same stream. It is timed from `go()` to `join()`, so construction, thread start and pinning are excluded.
  - 10 repetitions per case, medians reported, in two full passes.
- **Machine:** Intel Core i5-13450HX, Windows host, WSL2 guest (kernel 6.6, 16 vCPUs). See the WSL2 caveats in [spsc-ring.md](spsc-ring.md#caveats-specific-to-wsl2): vCPUs are not physical cores, and the reported topology is not the real one.
- **Host speed varied between sessions.** The host ran about 2× faster for these measurements than when the false-sharing fix was measured (single-threaded baseline 64M/s here vs 33M/s then). Compare only numbers taken in the same session.

### What each mode measures, and which clock reads it pays for

| Mode | Pacing | Timestamps | Clock reads per command |
|---|---|---|---|
| `Baseline/SingleThread` | none: one thread applies the stream | none | 0 |
| `Throughput/*` | unpaced | none (`stamp_every = 0`) | 0 |
| `Saturated/Sampled1024` | unpaced | 1 command in 1024 (`stamp_every = 1024`) | ~2/1024 |
| `Latency/rate:N` | open loop at N commands/s | every command: its *scheduled* send time | ~2, plus the pacing loop |
| `Stall/*` | open loop at 1M/s | every command | ~2 |

- **Throughput numbers include no clock overhead at all.** A `steady_clock` read costs 15–18 ns here, which would cap a 16M/s pipeline noticeably if it were paid per command.
- **Latency is measured from the scheduled send time, not the actual one.** This avoids coordinated omission: if the pipeline backs up and the gateway sends late, the delay is counted.
- **Latency ends when the publisher sees the command's last event,** marked with `kLastOfCommand`.
- **The first 10% of commands of each run are not timed** (warmup).

## Results

### Throughput (million commands/s, median of 10; pass 1 / pass 2)

| Configuration | Commands/s | Gateway spins on a full command ring |
|---|---:|---:|
| Single thread, no rings (matching only) | **64.0 / 64.4** | n/a |
| Pipeline, book drains in batches of 64 | 16.0 / 14.8 | 2.7M / 3.0M |
| Pipeline, book pops one command at a time | 9.7 / 9.3 | 3.0M / 3.3M |

The gateway spins millions of times and the event ring never fills (0 spins), so the book thread is the bottleneck in every pipeline run.

### End-to-end latency, open loop (ns, median of 10; pass 1 / pass 2)

| Offered rate | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|
| 1M/s | 320 / 327 | 46K / 29K | 150K / 109K | 315K / 258K |
| 5M/s | 296 / 298 | 75K / 80K | 198K / 305K | 300K / 452K |
| 10M/s | 348 / 353 | 225K / 43K | 507K / 169K | 627K / 272K |
| Saturated (unpaced, 1 in 1024) | 249K / 262K | 461K / 495K | 613K / 732K | 852K / 917K |

### Stalls: a publisher busy for 50 µs every 10K messages, at 1M commands/s

| Rings (command / event) | p50 | p99 | p99.9 | Book spins on full event ring | Gateway spins on full command ring |
|---|---:|---:|---:|---:|---:|
| No stall, 4096 / 16384 (from above) | 320 / 327 | 46K / 29K | 150K / 109K | 0 | 0 |
| 4096 / 16384 | 326 / 332 | 50K / 25K | 179K / 139K | 0 / 0 | 0 / 0 |
| 64 / 64 | 312 / 299 | 50K / 21K | 170K / 86K | 10.7K / 2.1K | 8.0K / 2.4K |

### Scheduling gaps on the three pinned CPUs (no pipeline running)

`Environment/SchedulingGaps` gives each CPU in turn a pinned thread that spins on `steady_clock` for 0.5 s and counts the gaps where it did not run.

| | Pass 1 | Pass 2 |
|---|---:|---:|
| Gaps > 10 µs, per second | 690 | 375 |
| Gaps > 100 µs, per second | 40 | 13 |
| Time lost to gaps > 10 µs | 2.4% | 1.1% |
| Worst gap | 757 µs | 566 µs |

An earlier one-off run of the same meter, at 2 s per CPU, saw gaps of up to 3.85 ms.

## Conclusions

**The pipeline costs about 4× in throughput, by design.**
- On one thread, a command costs ~16 ns of matching. In the pipeline, the book thread also does the following for each command:
  - consumes a 32-byte command from a ring another core is writing;
  - holds each event back one step (to mark the last event of each command);
  - publishes 1.16 48-byte events into a ring a third core is reading.
- At 15–16M/s the book spends ~64 ns per command, so ~48 ns goes to the two ring handoffs.
  - That is the same order as [spsc-ring.md](spsc-ring.md)'s ~35 ns per 32-byte item through one ring.
  - That figure was measured in a different, slower host session, so only the order of magnitude carries over.
- What the split buys is a book core that does nothing but match, and a gateway and publisher that can grow (decoding, risk checks, encoding, sockets) without slowing it.

**Batch draining is worth +60%.**
- With `try_pop_batch`, the book publishes its `head_` once per batch, and the gateway's view of it changes at most once per 64 commands.
- With single pops, every command costs a `head_` store. That store invalidates the line the gateway reloads whenever the ring looks full, and it looks full often, because the book is the bottleneck.
- This explanation is an inference: hardware counters (`perf`) are unavailable under WSL2.

**Below saturation, the median is ~300–350 ns and nearly flat from 1M to 10M commands/s.**
- [spsc-ring.md](spsc-ring.md) measured a ~200 ns ping-pong round trip, which is two one-way handoffs.
- A command here also makes two (gateway → book → publisher), plus matching, the one-event lookahead, and ~30 ns for two clock reads.
- At 10M/s the pipeline runs at ~65% of its capacity, and the median barely moves.

**The tails measure the host, not the pipeline.**
- A thread alone on a pinned vCPU still loses 1–2.4% of its time to gaps of 10 µs to ~1 ms.
- With open-loop accounting, every command scheduled during a gap is late by the rest of the gap.
- So a single 500 µs gap at 1M/s delays ~500 commands by up to 500 µs: 0.3% of a run's 180K timed commands.
- A few such gaps per run set the p99 and p99.9.
- That is also why p99 varies 2–5× between passes while the median varies by 1–3%.
- On bare metal with isolated cores (`isolcpus`, `nohz_full`, no hypervisor), the tail should collapse toward the median. These numbers say nothing about it either way.

**At saturation, latency is the command ring's queueing delay.**
- Unpaced, the gateway keeps the command ring full. A command waits behind ~4096 others, drained at ~16M/s, so ≈ 256 µs. The measured median is 249–262 µs.
- This is Little's law, and it is the argument for not over-sizing the input ring: a bigger ring adds no throughput, only latency, once the book is the bottleneck.
- A real gateway would stop reading from the client long before this point (backpressure). It would not queue 4096 commands.

**Backpressure works as designed, and the 16K event ring absorbs a 50 µs stall entirely.**
- A 50 µs stall at 1M commands/s accumulates ~58 events, far below 16384. Neither the book nor the gateway ever saw a full ring.
- With 64-slot rings the stall propagated all the way back: the book blocked on the event ring, and then the gateway blocked on the command ring. Both spin counters confirm it.
- The equivalence tests check that the delivered stream is still exact under stalls.
- The stall's latency cost (~50 commands delayed by up to 50 µs every ~8.6 ms, about 0.6% of commands) is real but is hidden by the host's own gaps here, so these percentiles cannot separate the two cases.

**What this means for Phase 5 (networking):**
- The book thread has no headroom to spare at 15M/s. Anything added to it (risk checks, more event fields) comes straight off throughput. Work belongs on the gateway and publisher.
- Size the command ring for latency, not throughput: a few hundred slots bound the saturated queueing delay to tens of µs. Then let TCP backpressure hold the client.
- Keep the event ring large: it is what isolates matching from a slow consumer.

## The false-sharing fix

The first version of the pipeline ran at 3.7M commands/s, against 33M/s single-threaded in the same session, with the gateway constantly blocked. The book stage was far slower than matching alone.

- **Cause:** false sharing inside the `Pipeline` object.
  - The book thread writes its event sink on every event, and the sink shared cache lines with the ring pointers and the source and handler references.
  - The gateway and publisher reloaded those members on every iteration, because the compiler cannot assume the ring and handler calls leave `*this` unchanged.
  - So each reload pulled a line the book had just modified.
- **Fix:** `RingSink` is `alignas(64)`, and each stage copies what it uses into locals before its loop.

| Pipeline benchmark, same session, median of 5, two alternating rounds | Before | After |
|---|---:|---:|
| Unpaced throughput (M commands/s) | 3.68 / 3.75 | 8.23 / 7.82 |
| 1M/s paced, p50 (ns) | 1031 / 1253 | 809 / 714 |
| 5M/s paced | not sustained (4.7M/s, p50 > 1 ms) | sustained, p50 730 / 725 ns |

- Aligning the sink alone gave 6.7M/s; hoisting into locals took the rest.
- The host was about 2× slower in that session than for the Results above.
- The layout rationale is recorded at the `Pipeline` members ("Stage-local state").
