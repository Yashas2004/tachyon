#pragma once

// The server's I/O thread: the gateway (the read side of every session) and
// a report handler (the write side; ReportPublisher in the server) driven
// by one loop on one thread. It is the I/O stage of a DuplexPipeline
// (pipeline.hpp): the book thread is the only other thread.
//
// Why one thread. With the gateway and the publisher on threads of their
// own, both made system calls on every session's TCP socket: recv() on one
// thread, send() on the other. The kernel serializes the two with the
// socket's lock (lock_sock), and a thread that finds it held goes to sleep.
// docs/profiling.md measured ~35K voluntary context switches per second on
// each thread at 250K commands/s or more on one connection, nearly all of
// them asleep in __lock_sock, and median latency stepping from ~4.5 us to
// 16-25 us. A single thread that owns every socket cannot contend with
// itself.
//
// One loop iteration; no step in it ever waits:
//   1. Drain: pop up to event_budget events from the event ring and hand
//      each to the handler, which encodes reports into per-session send
//      buffers.
//   2. Flush: the handler sends each session that got new bytes, once
//      (on_batch_end). Under load an iteration covers more events, so each
//      send() carries more reports with nothing to tune; at low load an
//      iteration drains one command's events and flushes them at once, so
//      no report waits for a batch to fill. A session whose send() hit
//      EAGAIN is not retried here until epoll reports it writable (the
//      gateway's EPOLLOUT edges, handed over in step 3).
//   3. Read: up to read_budget commands from the gateway (which polls epoll
//      when due and applies the high/low-water marks), each pushed to the
//      command ring. A command that finds the ring full is held, and the
//      loop goes back to draining; it is pushed first thing once it fits.
//
// Deadlock freedom: see DuplexPipeline. The I/O side of the cycle must
// never wait, and this loop does not:
//   - it never spins on the command ring: a command that does not fit is
//     held while the loop keeps draining events;
//   - every socket call is non-blocking (epoll_wait with timeout 0,
//     MSG_DONTWAIT, non-blocking fds);
//   - a session whose socket will not take more bytes keeps them in its
//     send buffer, and is dropped as a slow consumer when that fills
//     (publisher.hpp), never waited for;
//   - each iteration does bounded work and starts by draining events.
// So the book, whose only wait is for room in the event ring, always gets
// it within one iteration.
//
// Shutdown: request_stop() (any thread) stops reading; the loop sends
// Shutdown through the book and keeps draining until the end-of-stream
// marker comes back, so every command already read is answered.
//
// No allocation: the loop's state is on its stack and in the gateway and
// handler, which allocate in their constructors.

#include "tachyon/cpu.hpp"
#include "tachyon/net/gateway.hpp"
#include "tachyon/pipeline.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stdexcept>

namespace tachyon::net {

struct IoLoopConfig {
    // Events drained per iteration before the loop flushes and reads. Four
    // ring pops: enough that a burst is flushed in few send()s, small
    // enough that reading is never starved for long (~1 us of encoding).
    std::size_t event_budget = 256;
    // Commands read per iteration before the loop drains again: one ring
    // pop's worth for the book. Draining more events than this per
    // iteration lets the I/O thread keep up with commands that produce
    // several events each (fills).
    std::size_t read_budget = 64;
};

// A handler that writes to the gateway's sessions and wants their EPOLLOUT
// edges (ReportPublisher).
template <typename H>
concept HasWritable = requires(H& handler, std::uint32_t slot) {
    { handler.on_writable(slot) } noexcept;
};

// Counted on the I/O thread; read them only after the pipeline joined.
struct IoLoopStats {
    std::uint64_t iterations = 0;
    std::uint64_t idle_iterations = 0;  // nothing drained and nothing read
    std::uint64_t events = 0;           // messages drained, end marker included
    std::uint64_t commands = 0;         // pushed to the book (Shutdown excluded)
    std::uint64_t held = 0;             // commands that found the ring full

    // Totals across shards (server.hpp): every counter is a plain sum.
    IoLoopStats& operator+=(const IoLoopStats& other) noexcept {
        iterations += other.iterations;
        idle_iterations += other.idle_iterations;
        events += other.events;
        commands += other.commands;
        held += other.held;
        return *this;
    }
};

template <MessageHandler Handler>
class IoLoop {
public:
    // Both are used by reference from the I/O thread and must outlive it.
    // Throws std::invalid_argument for a zero budget (setup only).
    IoLoop(TcpGateway& gateway, Handler& handler, const IoLoopConfig& config = {})
        : gateway_(gateway), handler_(handler), config_(checked(config)) {}

    IoLoop(const IoLoop&) = delete;
    IoLoop& operator=(const IoLoop&) = delete;
    IoLoop(IoLoop&&) = delete;
    IoLoop& operator=(IoLoop&&) = delete;
    ~IoLoop() = default;

    // The gateway's backpressure reads the command ring's depth.
    void attach(const BacklogProbe& probe) noexcept { gateway_.attach(probe); }

    // From any thread: stop reading, answer what was read, then return.
    void request_stop() noexcept { stop_.store(true, std::memory_order_relaxed); }

    // The I/O thread (DuplexStage).
    template <typename CommandRing, typename EventRing>
    void run(CommandRing& commands, EventRing& events) noexcept {
        // Locals inside the loop, as in Pipeline's stages.
        TcpGateway& gateway = gateway_;
        Handler& handler = handler_;
        const std::size_t event_budget = config_.event_budget;
        const std::size_t read_budget = config_.read_budget;
        IoLoopStats stats;
        std::array<Outbound, kBatchPop> batch;
        Command held;
        bool holding = false;
        bool shutdown_sent = false;
        while (true) {
            ++stats.iterations;

            // 1. Drain.
            std::size_t drained = 0;
            while (drained < event_budget) {
                const std::size_t want = std::min(batch.size(), event_budget - drained);
                const std::size_t n = events.try_pop_batch(std::span(batch).first(want));
                if (n == 0) {
                    break;
                }
                for (std::size_t i = 0; i < n; ++i) {
                    handler.on_message(batch[i]);
                    if (batch[i].end_of_stream()) {
                        // Shutdown went through the book: nothing follows.
                        if constexpr (HasBatchEnd<Handler>) {
                            handler.on_batch_end();
                        }
                        stats.events += drained + i + 1;
                        stats_ = stats;
                        return;
                    }
                }
                drained += n;
            }
            stats.events += drained;

            // 2. Flush: whatever is dirty, which is new reports and sessions
            // that EPOLLOUT re-armed in the last iteration.
            if constexpr (HasBatchEnd<Handler>) {
                handler.on_batch_end();
            }

            // 3. Read, and hand EPOLLOUT edges to the handler.
            std::size_t read = 0;
            if (holding) {
                if (commands.try_push(held)) {
                    holding = false;
                    if (!shutdown_sent) {
                        ++stats.commands;
                    }
                }
            }
            if (holding || shutdown_sent) {
                // Not reading (no room, or draining for the end marker),
                // but sessions may still be waiting for EPOLLOUT.
                gateway.poll();
                hand_over_writable(gateway, handler);
                continue;
            }
            if (stop_.load(std::memory_order_relaxed)) {
                held = Command::shutdown();
                shutdown_sent = true;
                holding = !commands.try_push(held);
                continue;
            }
            while (read < read_budget) {
                Command command;
                if (!gateway.try_next(command)) {
                    break;
                }
                ++read;
                if (!commands.try_push(command)) {
                    held = command;
                    holding = true;
                    ++stats.held;
                    break;
                }
                ++stats.commands;
            }
            hand_over_writable(gateway, handler);
            if (drained == 0 && read == 0) {
                ++stats.idle_iterations;
                // Nothing came in either direction: PAUSE before polling
                // again, so the spin does not starve a sibling hyperthread
                // (~40 ns at most before the next look).
                cpu_relax();
            }
        }
    }

    // After the pipeline joined.
    [[nodiscard]] const IoLoopStats& stats() const noexcept { return stats_; }

private:
    static constexpr std::size_t kBatchPop = 64;  // events per ring pop

    static void hand_over_writable(TcpGateway& gateway, Handler& handler) noexcept {
        if constexpr (HasWritable<Handler>) {
            gateway.take_writable([&handler](std::uint32_t slot) { handler.on_writable(slot); });
        } else {
            gateway.take_writable([](std::uint32_t) {});
        }
    }

    static IoLoopConfig checked(const IoLoopConfig& config) {
        if (config.event_budget == 0 || config.read_budget == 0) {
            throw std::invalid_argument("IoLoopConfig: budgets must be positive");
        }
        return config;
    }

    TcpGateway& gateway_;
    Handler& handler_;
    IoLoopConfig config_;
    std::atomic<bool> stop_{false};
    IoLoopStats stats_;  // copied from the loop's locals when it returns
};

}  // namespace tachyon::net
