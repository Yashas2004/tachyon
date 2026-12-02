# SPSC ring: measurements

`SpscRing` ([include/tachyon/spsc_ring.hpp](../include/tachyon/spsc_ring.hpp)) is a bounded, lock-free, single-producer single-consumer queue. This note records what it costs to move an item between two threads with it, and what each of its two layout optimisations is worth.

**Summary**
- Against a `std::mutex` + `std::queue` baseline, the ring is 3.4–13× faster in throughput (up to 19× with batch pops).
- Its median round-trip latency is about 4.7× lower (204 ns vs 950 ns), and its p99 about 6× lower.
- Caching the remote index and padding the indices onto separate cache lines each cut ~75 ns from the median round trip.
- In streaming throughput, each optimisation helps one payload size clearly and the other only a little or not at all. Details below.

## Setup

- **Code:** `bench/spsc_bench.cpp`, target `tachyon_spsc_bench` (release preset: GCC 13, `-O3 -march=native`). Ring capacity is 4096 for every variant.
- **Implementations:**
  - `SpscRing`: the production ring.
  - `NoCachedIndex`: `SpscTuning{.cache_remote_index = false}`, which loads the other side's index on every operation.
  - `NoPadding`: `SpscTuning{.pad = false}`. Both indices, both cached copies and the first slots share cache lines.
  - `MutexQueue`: `std::mutex` + `std::queue` with the same capacity bound.
- **Throughput:**
  - The benchmark thread produces 1M items per iteration. A second thread consumes them and never reports back during the run.
  - Payloads are `uint64_t` (8 B) and `tachyon::Event` (32 B).
  - `SpscRingBatchPop` consumes with `try_pop_batch` (up to 64 items, one `head_` store per batch).
- **Ping-pong:**
  - Thread A pushes a `uint64_t` into ring 1. Thread B pops it and pushes it back through ring 2. A times each round trip with `steady_clock`.
  - Round trips are binned into a 1 ns histogram, allocated before timing. p50 and p99 are read from it, after 100K warmup round trips.
  - The times include about one `steady_clock::now()` call (measured at 15–18 ns per call).
- **Machine:** Intel Core i5-13450HX (6 P-cores with SMT + 4 E-cores), Windows host, WSL2 guest (kernel 6.6, 16 vCPUs).
- **CPUs, as logical CPU numbers in the guest:**
  - Throughput: producer on CPU 2, consumer on CPU 4.
  - Ping-pong "distinct cores": CPUs 2 and 4.
  - Ping-pong "SMT siblings": CPUs 2 and 3.
  - Per sysfs, the guest reports CPUs 2 and 3 as `core_id` 1 and CPU 4 as `core_id` 2.
- **Method:** 10 repetitions × ≥0.5 s each, medians reported. Throughput was run in two full passes.

### Caveats specific to WSL2

- **vCPUs are not physical cores.** A WSL2 vCPU is a thread that the Hyper-V host schedules wherever it likes, including onto P- or E-cores and different physical cores over time. Pinning fixes the vCPU, not the hardware underneath it.
- **The reported topology is not the real one.** The guest says "8 cores × 2 threads". The physical chip is 6 P-cores × 2 threads + 4 single-threaded E-cores. So the "SMT siblings" result is "siblings as reported by the guest", and nothing guarantees they share a physical core.
- **The data is consistent with that.** Distinct-core and sibling round trips have identical medians (204 ns), whereas a real SMT pair shares L1/L2 and should be clearly faster. A handful of repetitions hit p50 ≈ 71–75 ns, as if the host had briefly placed both vCPUs on one physical core.
- **Run-to-run spread:** individual throughput repetitions vary up to 2–3× (min/max in the raw data). Medians from the two passes agree to within ~25%, so only differences larger than that are treated as real below. Bare-metal numbers with isolated cores (`isolcpus`, no host) would be tighter and probably faster.

## Results

### Throughput (million items per second, median of 10; pass 1 / pass 2)

| Implementation | 8-byte `uint64_t` | 32-byte `Event` |
|---|---:|---:|
| SpscRing | 73.7 / 67.5 | 28.1 / 28.2 |
| SpscRing, batch pop (64) | **102.4 / 101.8** | 23.5 / 28.6 |
| NoCachedIndex | 76.0 / 77.8 | 20.9 / 19.8 |
| NoPadding | 62.7 / 47.4 | 24.0 / 25.3 |
| MutexQueue | 8.5 / 5.3 | 8.3 / 8.0 |

### Ping-pong round trip (ns, median of 10 repetitions)

| Implementation | Distinct cores (2, 4): p50 | p99 | "SMT siblings" (2, 3): p50 | p99 |
|---|---:|---:|---:|---:|
| SpscRing | **204** | **488** | **204** | 516 |
| NoCachedIndex | 282 | 1038 | 281 | 560 |
| NoPadding | 277 | 708 | 274 | **456** |
| MutexQueue | 950 | 3112 | 954 | 3015 |

## Conclusions

**Ring vs mutex.**
- Streaming throughput is 3.4–13× higher with the ring, and up to 19× with batch pops. The gap is largest for small items, where the mutex's lock/unlock pair (two atomic RMWs on a line both threads fight over) dominates the per-item cost.
- Median round-trip latency is 4.7× lower, and p99 6× lower. The mutex's p99 of ~3 µs reflects contention on the lock line and occasional futex sleeps. The ring has no path that sleeps or that can block on the other thread.

**The cached remote index** is worth ~78 ns per round trip (204 vs 282 ns p50), and its p99 is twice as good on distinct cores.
- In ping-pong the ring is never full. So with caching, the producer never touches the consumer's `head_` line. Without it, each push loads `head_`, which the other core has just written: one extra cross-core miss on each hop.
- In streaming it is worth 35–40% for 32-byte events (28 vs 20–21 M/s). For 8-byte items it shows no gain (within noise).
- A plausible reading, not verified with hardware counters (`perf` is unavailable under WSL2): the consumer keeps up and the ring stays nearly empty. The consumer then finds it "empty" and reloads `tail_` on almost every pop, so caching only removes the producer's loads. With 8 items per slot line, the cost is dominated by the slot lines changing hands, not the index loads.

**Padding** (indices on their own lines, separate from the slots) is worth ~73 ns per round trip and 20–40% of 8-byte streaming throughput (67–74 vs 47–63 M/s).
- Without it, every `tail_` store and every `head_` store invalidates the one line holding both indices and the first slots, so the two cores contend for it on every operation.
- For 32-byte events the gain (28 vs 24–25 M/s) is within run-to-run noise.

**Batch pop** gives +40–50% for 8-byte items (102 vs 67–74 M/s).
- One `head_` store per 64 items means the producer's view of `head_` changes 64× less often, and the consumer copies whole runs with `memcpy`.
- For 32-byte events it makes no measurable difference. There the producer, which fills only two items per line, is the bottleneck, and consumer-side batching cannot help it.

**What this means for Phase 4:**
- Use the default ring, sized so it rarely fills.
- Drain with `try_pop_batch` on consumers that process many small messages.
- Measure on bare metal with isolated cores before quoting absolute numbers. On WSL2, only ratios measured in the same session are trustworthy.
