# Documentation

Design notes and measurements, in reading order. Each one records what was
measured, on which machine, and how to reproduce it; the
[top-level README](../README.md) summarizes them.

1. [protocol.md](protocol.md): the binary order-entry protocol. Framing,
   messages, sequence numbers, and what the server does with bad input.
2. [order-layout.md](order-layout.md): why an `Order` is 40 bytes and not a
   cache line, measured across book sizes.
3. [spsc-ring.md](spsc-ring.md): the lock-free single-producer
   single-consumer ring, measured: what the cached remote index and the
   padding are each worth. Its memory ordering is argued in
   [spsc_ring.hpp](../include/tachyon/spsc_ring.hpp).
4. [pipeline.md](pipeline.md): the order book on its own pinned thread
   between two rings. Throughput, latency, scheduling gaps on this host.
5. [network.md](network.md): the TCP server. Threads and ownership, I/O
   shards, connection numbers, flow control, the deadlock-freedom argument,
   and the tests.
6. [profiling.md](profiling.md): where the time goes, from flame graphs and
   counters, and the five ranked bottlenecks with their current status.
7. [optimizations.md](optimizations.md): the fixes for those bottlenecks
   (batched publication, single-owner sockets, sharded I/O, the clock
   calibration), each measured before and after against frozen binaries.
8. [profiles/README.md](profiles/README.md): the committed flame graphs,
   what each shows, and the command that regenerates it.
