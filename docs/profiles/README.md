# Flame graphs

The flame graphs that [docs/profiling.md](../profiling.md) cites. Open an SVG
in a browser to zoom and search.

Each one was recorded with cpu-clock sampling at 4999 Hz, or with one sample
per context switch for the `.switches` graph. The recording used the `profile`
build (frame pointers plus `-g`) on WSL2 with no hardware counters. Frames are
coloured by kind:

- orange: kernel;
- aqua: inlined (expanded from debug info by
  `tools/profile/stackcollapse_inline.py`);
- yellow and red: everything else.

## Files

| SVG | What it shows | Cited for |
|---|---|---|
| `book_flowgen.svg` | Matching on one thread, replaying the 2M-command flowgen stream with no rings. Matching, the price levels and the order pool take ~61% of the time; the order id map takes ~35%. | Order book breakdown |
| `pipe_saturated.tachyon-book.svg` | The pipeline's book thread at saturation, about 12.4M commands/s. `RingSink::on_event` and the event-ring push take ~88% of the time; matching takes ~10%. | (a), bottleneck 2 |
| `pipe_paced_1M.tachyon-book.svg` | The same thread at 1M commands/s. It mostly polls an empty ring, and the push is cheap. | (a), the coherence check |
| `srv_1c_100k.svg` | The server and the load client at 100K/s on one connection: all threads, kernel frames included. | (d), round-trip breakdown |
| `srv_1c_300k.svg` | The same at 300K/s, above the latency step. The gateway and publisher show `__lock_sock` and scheduler frames, and fewer samples, because they sleep. | (c), bottleneck 1 |
| `srv_1c_300k.switches.svg` | Every context switch during the 300K/s run, with the stack that went to sleep. Almost all are `tcp_sendmsg` or `tcp_recvmsg` waiting in `__lock_sock`. | (c), bottleneck 1 |
| `srv_64c_500k.tachyon-pub.svg` | The publisher at 500K/s on 64 connections. `tcp_sendmsg`, plus the loopback receive processing it triggers, take ~75% of the time. | (b), bottleneck 3 |

## Regenerating

All commands run from the repository root, after
`cmake --preset profile && cmake --build --preset profile` and
`tools/profile/probe.sh`. Output goes to `build/profile/profiles/`, which is
not committed.

Kernel frames need `kernel.perf_event_paranoid=-1` and `kernel.kptr_restrict=0`.

These SVGs were recorded in Phase 6, against the three-thread server (gateway,
book and publisher threads on CPUs 2, 4 and 6). From Phase 7 on, the server
has two threads (`tachyon-io` and `tachyon-book`, on CPUs 2 and 4 by
default), so the same commands now profile that server. To regenerate the
graphs exactly as committed, build the profile preset at the last Phase 6
commit (`d336ab1`) and add `--cpus 2,4,6`.
Run `tools/profile/kernel_access.sh on` to print the sudo commands that set
them.

| SVG | Command |
|---|---|
| `book_flowgen.svg` | `tools/profile/flamegraph.sh book_flowgen -- build/profile/bench/tachyon_pipeline_bench --benchmark_filter=Baseline/SingleThread --benchmark_repetitions=10` |
| `pipe_saturated.*.svg` | `tools/profile/flamegraph.sh pipe_saturated --threads -- build/profile/bench/tachyon_pipeline_bench --benchmark_filter=Throughput/Pipeline/ --benchmark_repetitions=5` |
| `pipe_paced_1M.*.svg` | `tools/profile/flamegraph.sh pipe_paced_1M --threads -- build/profile/bench/tachyon_pipeline_bench --benchmark_filter=Latency/rate:1000000/ --benchmark_repetitions=5` |
| `srv_1c_100k*.svg` | `tools/profile/server_profile.sh srv_1c_100k --rate 100000 --flame` |
| `srv_1c_300k*.svg` (both) | `tools/profile/server_profile.sh srv_1c_300k --rate 300000 --flame --switches` |
| `srv_64c_500k.*.svg` | `tools/profile/server_profile.sh srv_64c_500k --connections 64 --rate 500000 --flame` |

The same commands also write:

- `NAME.<thread>.svg` for every thread, not only the one committed here;
- `NAME.breakdown.txt`, the per-component percentages;
- `NAME.folded`, for re-rendering or diffing.

For any other benchmark or rate, use the same pattern:

```
tools/profile/flamegraph.sh NAME [--threads] -- COMMAND ARGS...
tools/profile/server_profile.sh NAME --connections N --rate R --flame [--switches]
```
