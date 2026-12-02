# Order layout: 40 bytes vs alignas(64)

**Decision: keep the 40-byte `Order`.** It is as fast as or faster than the cache-line-aligned 64-byte variant at every book size measured. It is clearly faster (8–14%) on cancel-heavy work when the book fits in L2 or L3. Past L3 the two layouts tie, within noise.

## The question

`Order` is 40 bytes (`prev`, `next`, `id`, `price`, `qty`, `side` plus padding). The pool stores orders contiguously, so with a 40 B stride half of them (4 of every 8: those starting at offsets 32, 40, 48 and 56 within a line) straddle a 64 B cache-line boundary. Touching one of those can cost two misses instead of one. `alignas(64)` removes every straddle, but it makes each order 60% larger, so fewer orders fit in each cache level and in the TLB.

## Setup

- **Benchmark:** `bench/order_layout_bench.cpp`. It is built twice from the same source: `tachyon_layout_bench_40` (default) and `tachyon_layout_bench_64` (`-DTACHYON_ORDER_ALIGN=64`). Nothing else differs.
- **Book:** sparse random 64-bit ids and random prices, with about 64 orders per price level. Orders at one price arrive at random times, so queue neighbours are far apart in the pool.
- **`BM_RandomCancel/N`:** with N orders resting, cancel a random live order, then add one at a random price. The time is per cancel+add pair.
- **`BM_DeepSweep/N`:** market orders each consume 8 resting orders from the best levels, and 8 orders are re-added at random prices. The time is per iteration.
- **Machine:** Intel Core i5-13450HX under WSL2 (kernel 6.6), GCC 13, `-O3 -march=native`.
  - Caches: 48 KiB L1D and 1.25 MiB L2 per P-core, 20 MiB shared L3.
  - Transparent huge pages are `madvise`, so the slabs use 4 KiB pages.
- **Method:** `taskset -c 2` (a P-core), `--benchmark_repetitions=10 --benchmark_min_time=0.5s`, medians reported. Two full passes, the second with the binaries run in reverse order.

Working set by size:

| Resting orders | Orders (40 B / 64 B) | Id map  | Fits in                                    |
|---------------:|----------------------|---------|--------------------------------------------|
| 10K            | 0.4 / 0.64 MB        | 0.5 MB  | L2 (tight for 64 B)                        |
| 100K           | 4 / 6.4 MB           | 4 MB    | L3                                         |
| 300K           | 12 / 19 MB           | 8 MB    | 40 B + map ≈ L3; 64 B + map does not       |
| 1M             | 40 / 64 MB           | 32 MB   | neither: DRAM                              |

## Results

Median ns per iteration. The ratio is 64 B / 40 B, so above 1.00 means 40 B is faster.

| Benchmark           | Pass 1: 40 B | Pass 1: 64 B | Ratio | Pass 2: 40 B | Pass 2: 64 B | Ratio |
|---------------------|-----:|-----:|------:|-----:|-----:|------:|
| RandomCancel/10K    | 42.9 | 48.4 | 1.13 | 43.7 | 48.1 | 1.10 |
| RandomCancel/100K   | 84.9 | 96.7 | 1.14 | 88.6 | 95.7 | 1.08 |
| RandomCancel/300K   | 139.9 | 143.9 | 1.03 | 140.3 | 142.9 | 1.02 |
| RandomCancel/1M     | 193.3 | 200.7 | 1.04 | 189.8 | 190.4 | 1.00 |
| DeepSweep/10K       | 432.8 | 438.5 | 1.01 | 406.8 | 424.9 | 1.04 |
| DeepSweep/100K      | 797.6 | 774.8 | 0.97 | 765.7 | 727.1 | 0.95 |
| DeepSweep/300K      | 1485.5 | 1507.6 | 1.01 | 1543.6 | 1549.0 | 1.00 |
| DeepSweep/1M        | 2606.6 | 2576.2 | 0.99 | 2440.4 | 2745.5 | 1.13 |

The coefficient of variation is 3–12% per configuration (WSL2, laptop CPU). That makes any difference under about 5% noise.

- The RandomCancel gaps at 10K and 100K are well above that, and they agree across both passes.
- The DeepSweep ratios swing either way between passes (0.95–1.13), so DeepSweep is a tie.

A warning about the method: an earlier unpinned, single-repetition run reported the opposite (64 B ahead by 15–30% at 1M). It did not reproduce. Layout effects of a few percent can only be judged with pinning, repetitions and medians.

## Why 40 B wins

No hardware counters were collected (`perf` is not available under WSL2 here). This is the reading that fits the numbers.

- **When the book fits in cache, size dominates.**
  - At 10K orders, the 64 B layout plus the id map and price levels nearly fill a P-core's 1.25 MiB L2, while 40 B leaves headroom.
  - At 100K orders, both fit in L3, but 40 B keeps more of the hot working set in L2.
  - A cancel touches the victim and both of its queue neighbours. With smaller orders, more of those hit closer to the core.
- **Past L3, both layouts pay DRAM latency, and the straddle penalty is small.**
  - Neighbours are only touched through `prev`/`next` (bytes 0–15), which straddle a line for just one of the eight 40 B offsets.
  - Only the victim order is read in full. When it does straddle, the two line fetches are adjacent and issued together, and the L2 spatial prefetcher pairs 128 B-aligned lines. So the second line rarely adds a full serial miss.
  - Meanwhile, the 64 B slab spans 60% more 4 KiB pages, so it takes more TLB misses, which cancels whatever the alignment saves.
- **Sweeps** walk a FIFO whose orders are scattered in memory. Each maker costs a dependent pointer-chase miss, so the time is set by latency, not bytes, and both layouts take the same number of serial misses.

The alignment would pay off only if the hot fields of every access spanned most of the object and the book lived in DRAM with huge pages, which removes the TLB cost of the larger slab. That is not this engine's access pattern.

## Conclusion

Keep the 40-byte `Order` (`TACHYON_ORDER_ALIGN` defaults to 8). The knob stays, so the experiment can be re-run after future layout changes, such as moving `prev`/`next` next to `qty` or shrinking `price` to 32 bits.
