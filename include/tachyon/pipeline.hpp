#pragma once

// A three-stage matching pipeline, one pinned thread per stage, connected by
// SPSC rings:
//
//   gateway --Command ring--> book --Outbound ring--> publisher
//
//   gateway    pulls commands from a CommandSource, optionally timestamps
//              them, and pushes them to the book.
//   book       applies each command to the OrderBook and pushes every event
//              it produces, tagged with its command (see Outbound).
//   publisher  hands every Outbound to a MessageHandler.
//
// Why split the work this way: the book is the one stage that must be
// single-threaded (price-time priority is a total order), so everything that
// is not matching (decoding and validating input, encoding and sending
// output) moves to other cores, and the book's core does nothing else. The
// price is two cross-core handoffs per command (~100 ns each one way on
// this hardware, docs/spsc-ring.md) and about 4x less throughput than
// matching on one thread (docs/pipeline.md), traded for a book thread whose
// caches hold only the book.
//
// Hot loops: no allocation, no locks, no exceptions, no virtual calls. The
// source and handler are template parameters, so their calls are direct and
// inlinable. Everything is allocated in the constructor and start().
//
// Backpressure: nothing is ever dropped. A stage that finds its output ring
// full spins until there is room, and counts the spins. So a slow publisher
// first fills the event ring, then stalls the book, which stops draining the
// command ring, which fills and stalls the gateway. In a networked gateway
// that stall is "stop reading the socket", and TCP flow control pushes the
// backpressure on to the client. Dropping is never acceptable here: a
// dropped command is a lost order, and a dropped event is a trade the
// client never hears about.

#include "tachyon/clock.hpp"
#include "tachyon/cpu.hpp"
#include "tachyon/events.hpp"
#include "tachyon/order_book.hpp"
#include "tachyon/pipeline_messages.hpp"
#include "tachyon/spsc_ring.hpp"

#include <array>
#include <atomic>
#include <bit>
#include <cassert>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <stdexcept>
#include <thread>

namespace tachyon {

// Thread names of the three stages (cpu.hpp, name_current_thread), for
// per-thread profiles: perf --sort comm, top -H.
inline constexpr const char* kGatewayThreadName = "tachyon-gw";
inline constexpr const char* kBookThreadName = "tachyon-book";
inline constexpr const char* kPublisherThreadName = "tachyon-pub";
// DuplexPipeline's I/O thread: the gateway and the publisher in one.
inline constexpr const char* kIoThreadName = "tachyon-io";

// Where commands come from. next() fills `out` and returns true, or returns
// false once the stream is over (the gateway then sends Shutdown). A source
// may set out.ingress_ns itself (a paced load generator stamps the time it
// was scheduled to send, see PipelineConfig::stamp_every); otherwise it
// leaves it 0.
template <typename S>
concept CommandSource = requires(S& source, Command& out) {
    { source.next(out) } noexcept -> std::same_as<bool>;
};

// Where events go. Receives every Outbound in order, including the final
// one with kEndOfStream set, after which nothing more arrives.
//
// Two optional hooks, used if the handler has them:
//   on_batch_end()  after each batch popped from the event ring (up to
//                   kBatch messages), including the batch holding the end
//                   marker. A handler that writes to sockets flushes here:
//                   one send per batch instead of one per message.
//   on_idle()       each time the publisher finds the event ring empty.
//                   For work that must make progress without new messages,
//                   such as retrying a send that hit EAGAIN.
template <typename H>
concept MessageHandler = requires(H& handler, const Outbound& message) {
    { handler.on_message(message) } noexcept;
};

template <typename H>
concept HasBatchEnd = requires(H& handler) {
    { handler.on_batch_end() } noexcept;
};

template <typename H>
concept HasIdle = requires(H& handler) {
    { handler.on_idle() } noexcept;
};

// How full the command ring is, for a source that applies backpressure
// (the network gateway stops reading sockets above a high-water mark).
//
// A plain view of the ring's two indices rather than a pointer to the ring,
// so it has one type whatever the ring's capacity, and a source can hold it
// without being a template on the pipeline's parameters; depth() inlines to
// two loads. Both are relaxed: the result is only a count, and nothing is
// read through it. Called from the gateway thread (the ring's producer), the
// produced index is its own and exact; the consumed index may be a little
// stale, which can only overstate the depth.
class BacklogProbe {
public:
    BacklogProbe(const std::atomic<std::uint64_t>& produced,
                 const std::atomic<std::uint64_t>& consumed, std::size_t capacity) noexcept
        : produced_(&produced), consumed_(&consumed), capacity_(capacity) {}

    [[nodiscard]] std::size_t depth() const noexcept {
        // consumed first: produced only grows, so the difference cannot go
        // negative.
        const std::uint64_t consumed = consumed_->load(std::memory_order_relaxed);
        const std::uint64_t produced = produced_->load(std::memory_order_relaxed);
        return static_cast<std::size_t>(produced - consumed);
    }
    [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }

private:
    const std::atomic<std::uint64_t>* produced_;
    const std::atomic<std::uint64_t>* consumed_;
    std::size_t capacity_;
};

// A source that wants the probe has attach(const BacklogProbe&); the
// pipeline calls it once, in its constructor.
template <typename S>
concept AcceptsBacklogProbe = requires(S& source, const BacklogProbe& probe) {
    { source.attach(probe) } noexcept;
};

struct PipelineConfig {
    BookConfig book;
    // Logical CPU for each stage's thread, or -1 to leave it unpinned.
    // Choose them before any thread pins itself (see cpu.hpp).
    int gateway_cpu = -1;
    int book_cpu = -1;
    int publisher_cpu = -1;
    // Which commands the gateway timestamps (Command::ingress_ns), for the
    // handler to measure latency:
    //   0  none. No clock reads at all, for pure throughput runs: at ~13 ns
    //      per read (LatencyClock, clock.hpp), stamping every command would
    //      itself cap throughput and inflate every number.
    //   N  every Nth command (N a power of two, so the check is a mask).
    //   1  every command.
    // The gateway never overwrites a stamp the source already set, so a
    // paced source can stamp its scheduled send times instead (see
    // CommandSource).
    std::uint32_t stamp_every = 0;
    // Seq of the first command. Normally 0; tests start near the top of the
    // range to cross the uint32 wrap (see Seq).
    Seq first_seq = 0;
};

// What each stage counted. Each field is written only by its stage's thread
// and must only be read after join(), whose thread joins make those plain
// writes visible to the caller.
struct PipelineStats {
    std::uint64_t commands = 0;              // applied by the book (Shutdown excluded)
    std::uint64_t passthroughs = 0;          // forwarded without touching the book
    std::uint64_t events = 0;                // book events pushed (forwarded and end
                                             // marker messages excluded)
    std::uint64_t cmd_ring_full_spins = 0;   // gateway spins on a full command ring
    std::uint64_t event_ring_full_spins = 0; // book spins on a full event ring
    std::uint64_t messages_delivered = 0;    // handed to the handler, end marker included
};

// The book's EventSink: turns each Event into an Outbound and pushes it to
// the event ring. Written for every event, by the book thread only, so it
// gets cache lines of its own: anything sharing a line with it would be
// invalidated in other cores' caches on every event (see Pipeline's
// "Stage-local state").
//
// One ring commit per batch of commands: events are staged here and go to
// the ring together when the book stage calls flush(), after each batch it
// pops from the command ring, with one SpscRing::try_push_batch. The ring's
// tail_ (and the line holding it, which the publisher polls) then moves
// once per batch instead of once per event. Every tail_ store is a cache
// line the consumer has to pull across; committing once per command was
// not enough, because commands average 1.16 events, so it removed few
// stores (docs/optimizations.md).
//
// Staging also marks command boundaries: at end_command() the last staged
// event is known to be its command's last and gets kLastOfCommand before it
// is published. That costs no extra message per command.
//
// Latency: an event waits in the stage until the rest of its batch has been
// matched. The batch is whatever had queued in the command ring, so at low
// load it is one command and nothing waits longer than its own matching;
// only under load, when commands are already queuing, does a batch grow,
// up to 64 commands (~1.3 us of matching at ~20 ns each). That is the same
// trade the server's I/O thread makes when it flushes once per loop
// iteration: batching appears exactly when there is a queue to amortize.
//
// A batch with more events than the stage holds (commands sweeping many
// levels) spills: everything but the newest staged message is committed
// early, and the newest stays, so it can still be flagged as its command's
// last. The consumer then sees that command in more than one commit, which
// is correct (it acts only on kLastOfCommand).
template <std::size_t EventCapacity>
class alignas(kCacheLineSize) RingSink {
public:
    using Ring = SpscRing<Outbound, EventCapacity>;

    // Events staged per commit. 64 x 48 B = 3 KiB, in L1 next to the code
    // that writes it; a command producing more spills (see above). Never
    // more than the ring holds, so a full stage always fits in an empty ring
    // and a spill can always make progress.
    static constexpr std::size_t kStage = EventCapacity < 64 ? EventCapacity : 64;
    // The spill keeps one event back and commits the rest, so it needs room
    // for at least one more.
    static_assert(EventCapacity >= 2, "RingSink needs an event ring of at least 2 slots");

    explicit RingSink(Ring& ring) noexcept : ring_(ring) {}

    void begin_command(Seq seq, std::uint64_t ingress_ns, CommandType type) noexcept {
        seq_ = seq;
        ingress_ns_ = ingress_ns;
        type_ = type;
    }

    void on_event(const Event& event) noexcept {
        if (staged_ == kStage) {
            spill();
        }
        Outbound& message = stage_[staged_];
        message.event = event;
        message.ingress_ns = ingress_ns_;
        message.seq = seq_;
        message.flags = 0;
        message.command_type = type_;
        ++staged_;
        ++events_;
    }

    // Forwards a Passthrough command as its own single message, in order.
    void passthrough(Seq seq, const Command& command) noexcept {
        if (staged_ == kStage) {
            spill();
        }
        Outbound& message = stage_[staged_];
        message.event = Event{};
        message.event.order_id = command.id;
        message.event.maker_id = std::bit_cast<std::uint64_t>(command.price);
        message.event.qty = command.qty;
        message.ingress_ns = command.ingress_ns;
        message.seq = seq;
        message.flags = Outbound::kPassthrough | Outbound::kLastOfCommand;
        message.command_type = CommandType::Passthrough;
        ++staged_;  // not a book event, so not counted as one
    }

    // Every command produces at least one event (Accepted, Rejected,
    // Cancelled or Reduced), so there is always a staged one here: a spill
    // keeps the newest message back for exactly this.
    void end_command() noexcept {
        assert(staged_ > 0);
        stage_[staged_ - 1].flags = Outbound::kLastOfCommand;
    }

    // Publishes everything staged. The book stage calls it after each batch
    // of commands; the consumer sees nothing staged until then.
    void flush() noexcept {
        if (staged_ > 0) {
            commit(staged_);
            staged_ = 0;
        }
    }

    // Stages the end marker after everything else and publishes it all.
    void end_of_stream(Seq seq) noexcept {
        if (staged_ == kStage) {
            spill();
        }
        Outbound& end = stage_[staged_];
        end = Outbound{};
        end.seq = seq;
        end.flags = Outbound::kEndOfStream;
        end.command_type = CommandType::Shutdown;
        // Not counted as an event, but committed the same way: it must not
        // overtake anything still queued, and it must not be dropped.
        ++staged_;
        flush();
    }

    [[nodiscard]] std::uint64_t events() const noexcept { return events_; }
    [[nodiscard]] std::uint64_t full_spins() const noexcept { return full_spins_; }

private:
    // The stage is full: commit all but the newest message and move that one
    // to the front.
    void spill() noexcept {
        commit(staged_ - 1);
        stage_[0] = stage_[staged_ - 1];
        staged_ = 1;
    }

    // Publishes stage_[0, count) in order. Usually one try_push_batch, so
    // one tail_ store. If the ring has room for only part of it, the part
    // goes now and the rest follows as room appears, never dropped (see the
    // header comment). cpu_relax() keeps the spin on a full ring from
    // flooding the core with loads of the ring's head line, which the
    // publisher is writing.
    void commit(std::size_t count) noexcept {
        if (count == 1) {
            // A batch of one command with one event: the common case at
            // low load. try_push copies a fixed 48 bytes inline, where
            // try_push_batch's variable-length copy is a libc call; it is
            // still one tail_ store.
            while (!ring_.try_push(stage_[0])) {
                ++full_spins_;
                cpu_relax();
            }
            return;
        }
        std::size_t done = 0;
        while (done < count) {
            const std::size_t pushed =
                ring_.try_push_batch(std::span<const Outbound>(stage_.data() + done, count - done));
            if (pushed == 0) {
                ++full_spins_;
                cpu_relax();
            }
            done += pushed;
        }
    }

    Ring& ring_;
    std::size_t staged_ = 0;
    Seq seq_ = 0;
    std::uint64_t ingress_ns_ = 0;
    CommandType type_ = CommandType::AddLimit;
    std::uint64_t events_ = 0;
    std::uint64_t full_spins_ = 0;
    std::array<Outbound, kStage> stage_{};
};

// The start gate shared by a pipeline's stage threads. Each thread names
// and pins itself, checks in, then spins until the gate opens, so thread
// creation and pinning (allocation and system calls) happen before go() and
// never during the run.
class StageGate {
public:
    // Runs on a stage thread: setup, check in, wait for open(), then body().
    template <typename Body>
    void run(const char* name, int cpu, Body body) noexcept {
        // A failed name only costs readability in a profile; ignored.
        (void)name_current_thread(name);
        if (cpu >= 0 && !pin_current_thread(cpu)) {
            pin_failures_.fetch_add(1, std::memory_order_relaxed);
        }
        ready_.fetch_add(1, std::memory_order_release);
        // The gate is a short spin (start() to go()); cpu_relax() keeps it
        // from starving a sibling hyperthread.
        while (!go_.load(std::memory_order_acquire)) {
            cpu_relax();
        }
        body();
    }

    // Waits until `count` threads have checked in. True if every requested
    // pin succeeded.
    bool wait_ready(int count) {
        // acquire: pairs with each stage's release increment, so the pin
        // results they stored before it are visible below.
        while (ready_.load(std::memory_order_acquire) < count) {
            std::this_thread::yield();
        }
        return pin_failures_.load(std::memory_order_relaxed) == 0;
    }

    void open() noexcept {
        // release: everything the caller did before go() (filling a source,
        // arming a counter) happens-before the stages' first steps.
        go_.store(true, std::memory_order_release);
    }

private:
    std::atomic<int> ready_{0};
    std::atomic<int> pin_failures_{0};
    std::atomic<bool> go_{false};
};

// Ring sizes, by default:
//   Commands: 4096 x 32 B = 128 KiB. The book drains commands faster than a
//     gateway produces them in normal running, so this ring only fills when
//     the book is stalled behind the publisher.
//   Events: 16384 x 48 B = 768 KiB. Sized to absorb a publisher stall
//     without stalling the book: a 50 us stall fills it only at more than
//     16384 / 50 us = ~330M events/s, far above what the book produces, so
//     a stall of that length never reaches matching. A ring this size no
//     longer fits in L2 (2 MiB per P-core here, shared with everything
//     else), but in normal running only the few lines around head and tail
//     are hot.
// BatchPop: the book stage drains up to kBatch commands per pop (one head_
//     store per batch, see SpscRing::try_pop_batch); false pops one at a
//     time, for comparison in the benchmark.
//
// BookStage is the middle of every pipeline: the two rings, the book with
// its RingSink, and the loop the book thread runs. Pipeline (three threads)
// and DuplexPipeline (two) differ only in who produces commands and who
// consumes events.
template <std::size_t CommandCapacity = 4096, std::size_t EventCapacity = 16384,
          bool BatchPop = true>
class BookStage {
public:
    using CommandRing = SpscRing<Command, CommandCapacity>;
    using EventRing = SpscRing<Outbound, EventCapacity>;
    using Sink = RingSink<EventCapacity>;
    using Book = OrderBook<Sink>;

    // Most commands taken from the command ring in one pop.
    static constexpr std::size_t kBatch = 64;

    // Allocates the rings and the book. Throws std::invalid_argument for a
    // bad config (as OrderBook does).
    explicit BookStage(const BookConfig& config)
        : commands_(std::make_unique<CommandRing>()),
          events_(std::make_unique<EventRing>()),
          sink_(*events_),
          book_(std::make_unique<Book>(config, sink_)) {}

    BookStage(const BookStage&) = delete;
    BookStage& operator=(const BookStage&) = delete;
    BookStage(BookStage&&) = delete;
    BookStage& operator=(BookStage&&) = delete;
    ~BookStage() = default;

    [[nodiscard]] CommandRing& commands() noexcept { return *commands_; }
    [[nodiscard]] EventRing& events() noexcept { return *events_; }
    // For inspection before the run starts or after it ends only: during
    // the run it belongs to the book thread.
    [[nodiscard]] const Book& book() const noexcept { return *book_; }

    // A probe of the command ring, for a source that applies backpressure.
    [[nodiscard]] BacklogProbe probe() const noexcept {
        return BacklogProbe(commands_->produced(), commands_->consumed(), CommandCapacity);
    }

    // The book thread: applies commands until Shutdown, pushing every event,
    // then pushes the end marker and fills in the book's fields of `stats`.
    void run(Seq first_seq, PipelineStats& stats) noexcept {
        // Locals, not members, inside the loop: see Pipeline's "Stage-local
        // state".
        CommandRing& commands = *commands_;
        Book& book = *book_;
        Sink& sink = sink_;
        std::array<Command, kBatch> batch;
        Seq seq = first_seq;
        std::uint64_t applied = 0;
        std::uint64_t passed = 0;
        while (true) {
            std::size_t n = 0;
            if constexpr (BatchPop) {
                n = commands.try_pop_batch(batch);
            } else if (commands.try_pop(batch[0])) {
                n = 1;
            }
            if (n == 0) {
                // Nothing to do: the book only ever waits for the gateway.
                // PAUSE adds up to ~40 ns before noticing new work, in return
                // for not hammering the ring's tail line while the gateway
                // writes it.
                cpu_relax();
                continue;
            }
            for (std::size_t i = 0; i < n; ++i) {
                const Command& command = batch[i];
                if (command.type == CommandType::Shutdown) {
                    // The gateway sends nothing after Shutdown, so it is the
                    // last command in this batch.
                    sink.end_of_stream(seq);
                    stats.commands = applied;
                    stats.passthroughs = passed;
                    stats.events = sink.events();
                    stats.event_ring_full_spins = sink.full_spins();
                    return;
                }
                if (command.type == CommandType::Passthrough) {
                    sink.passthrough(seq, command);
                    ++seq;
                    ++passed;
                    continue;
                }
                sink.begin_command(seq, command.ingress_ns, command.type);
                (void)apply(book, command);
                sink.end_command();
                ++seq;  // wraps by design (see Seq)
                ++applied;
            }
            // One commit for the whole batch (see RingSink).
            sink.flush();
        }
    }

private:
    std::unique_ptr<CommandRing> commands_;
    std::unique_ptr<EventRing> events_;
    Sink sink_;  // used only by the book thread; on cache lines of its own
    std::unique_ptr<Book> book_;
};

template <CommandSource Source, MessageHandler Handler, std::size_t CommandCapacity = 4096,
          std::size_t EventCapacity = 16384, bool BatchPop = true>
class Pipeline {
public:
    using Stage = BookStage<CommandCapacity, EventCapacity, BatchPop>;
    using CommandRing = typename Stage::CommandRing;
    using EventRing = typename Stage::EventRing;
    using Sink = typename Stage::Sink;
    using Book = typename Stage::Book;

    // Most commands or events taken from a ring in one pop.
    static constexpr std::size_t kBatch = Stage::kBatch;

    // Allocates the rings and the book. Throws std::invalid_argument for a
    // bad config (as OrderBook does): construction is setup, not hot path.
    // The source and handler are used by reference from the stage threads,
    // and must outlive join().
    Pipeline(const PipelineConfig& config, Source& source, Handler& handler)
        : config_(checked(config)), source_(source), handler_(handler), stage_(config.book) {
        if constexpr (AcceptsBacklogProbe<Source>) {
            source_.attach(stage_.probe());
        }
    }

    Pipeline(const Pipeline&) = delete;
    Pipeline& operator=(const Pipeline&) = delete;
    Pipeline(Pipeline&&) = delete;
    Pipeline& operator=(Pipeline&&) = delete;

    // Runs a started pipeline to completion rather than leaving its threads
    // waiting at the start gate forever.
    ~Pipeline() {
        if (started_ && !joined_) {
            go();
            join();
        }
    }

    // Spawns the three threads and returns once each has pinned itself and
    // is waiting at the start gate. Thread creation allocates and pinning
    // makes system calls; doing both here keeps them out of everything that
    // happens after go(). Returns false if any requested pin failed (the
    // pipeline still runs, unpinned there).
    bool start() {
        assert(!started_);
        started_ = true;
        // Calibrates the stamping clock (once per process) before any
        // thread can stamp.
        LatencyClock::init();
        threads_[0] = std::thread([this] {
            gate_.run(kGatewayThreadName, config_.gateway_cpu, [this] { run_gateway(); });
        });
        threads_[1] = std::thread([this] {
            gate_.run(kBookThreadName, config_.book_cpu,
                      [this] { stage_.run(config_.first_seq, stats_); });
        });
        threads_[2] = std::thread([this] {
            gate_.run(kPublisherThreadName, config_.publisher_cpu, [this] { run_publisher(); });
        });
        return gate_.wait_ready(3);
    }

    // Opens the start gate: the gateway starts pulling from the source.
    void go() noexcept { gate_.open(); }

    // Waits for the stream to drain: the source ran dry, Shutdown went
    // through the book, and the publisher delivered the end marker.
    void join() {
        for (std::thread& thread : threads_) {
            thread.join();
        }
        joined_ = true;
    }

    // Valid after join().
    [[nodiscard]] const PipelineStats& stats() const noexcept { return stats_; }
    // The book, for inspection before go() or after join() only: during the
    // run it belongs to the book thread.
    [[nodiscard]] const Book& book() const noexcept { return stage_.book(); }

private:
    static PipelineConfig checked(const PipelineConfig& config) {
        if (config.stamp_every != 0 && !std::has_single_bit(config.stamp_every)) {
            throw std::invalid_argument("PipelineConfig: stamp_every must be 0 or a power of two");
        }
        return config;
    }

    void run_gateway() noexcept {
        // stamp_every is a power of two, so "every Nth" is a mask test, and
        // with stamping off the branch is perfectly predicted.
        const bool stamping = config_.stamp_every != 0;
        const std::uint64_t mask = stamping ? config_.stamp_every - 1 : 0;
        std::uint64_t count = 0;
        std::uint64_t full_spins = 0;
        // Locals, not members, inside the loop: see "Stage-local state"
        // below.
        Source& source = source_;
        CommandRing& commands = stage_.commands();
        Command command;
        while (source.next(command)) {
            if (stamping && (count & mask) == 0 && command.ingress_ns == 0) {
                // Stamped as the command enters, before the push: any time
                // spent waiting for room in the ring counts as latency, which
                // is what a client would see.
                command.ingress_ns = LatencyClock::now_ns();
            }
            ++count;
            while (!commands.try_push(command)) {
                ++full_spins;
                cpu_relax();
            }
        }
        const Command shutdown = Command::shutdown();
        while (!commands.try_push(shutdown)) {
            ++full_spins;
            cpu_relax();
        }
        stats_.cmd_ring_full_spins = full_spins;
    }

    void run_publisher() noexcept {
        EventRing& events = stage_.events();
        Handler& handler = handler_;
        std::array<Outbound, kBatch> batch;
        std::uint64_t delivered = 0;
        while (true) {
            const std::size_t n = events.try_pop_batch(batch);
            if (n == 0) {
                if constexpr (HasIdle<Handler>) {
                    handler.on_idle();
                }
                cpu_relax();
                continue;
            }
            bool ended = false;
            for (std::size_t i = 0; i < n; ++i) {
                handler.on_message(batch[i]);
                ++delivered;
                if (batch[i].end_of_stream()) {
                    ended = true;  // nothing follows it in the batch
                    break;
                }
            }
            if constexpr (HasBatchEnd<Handler>) {
                handler.on_batch_end();
            }
            if (ended) {
                stats_.messages_delivered = delivered;
                return;
            }
        }
    }

    // Stage-local state. Each stage copies the pointers and references it
    // uses into locals before its loop, and the book's sink sits on cache
    // lines of its own (RingSink is alignas(64)). Both matter: the members
    // below share cache lines, and a call the compiler cannot see through
    // (the ring, the source, the handler) forces it to reload members such
    // as commands_ or handler_ from *this on every iteration. While the
    // book thread wrote its sink, which sat next to them, every such reload
    // missed: the gateway and the publisher kept pulling a line the book
    // kept modifying. Measured with the pipeline benchmark: unpaced
    // throughput 3.7M -> 7.8-8.2M commands/s, and 5M commands/s became
    // sustainable (p50 >1 ms -> 0.73 us). See docs/pipeline.md.
    PipelineConfig config_;
    Source& source_;
    Handler& handler_;
    Stage stage_;
    std::array<std::thread, 3> threads_;
    StageGate gate_;
    bool started_ = false;
    bool joined_ = false;
    // Each field written by one stage, read after join() (see PipelineStats).
    PipelineStats stats_;
};

// The I/O stage of a DuplexPipeline: one object that both produces the
// commands and consumes the events. run(commands, events) is the whole I/O
// thread: it pushes commands, then exactly one Shutdown, and drains the
// event ring until the end-of-stream marker, then returns. It must never
// wait on the command ring (see DuplexPipeline).
template <typename Io, typename CommandRing, typename EventRing>
concept DuplexStage = requires(Io& io, CommandRing& commands, EventRing& events) {
    { io.run(commands, events) } noexcept;
};

struct DuplexConfig {
    BookConfig book;
    // Logical CPU for each thread, or -1 to leave it unpinned.
    int io_cpu = -1;
    int book_cpu = -1;
    // Seq of the first command (see PipelineConfig::first_seq).
    Seq first_seq = 0;
};

// Two threads: an I/O stage that is both ends of the book, and the book.
//
//   io --Command ring--> book --Outbound ring--> io
//
// For a networked server the I/O stage owns every socket: it reads and
// decodes requests and writes reports on the same thread, so no two threads
// ever touch one socket (docs/network.md has why that matters). The book
// stage is Pipeline's, unchanged.
//
// Deadlock freedom. The two rings form a cycle: the I/O thread produces
// into the command ring and consumes the event ring, and the book does the
// reverse. Two threads joined by two bounded buffers in a cycle deadlock if
// each waits for room in its output while the other does the same: the I/O
// thread spinning on a full command ring while the book spins on a full
// event ring. Neither would ever drain the other's output.
//
// The book's one wait is that spin (RingSink::commit), and it cannot go:
// the alternative is dropping events. So the rule is on the I/O side: it
// never waits for anything. When the command ring is full it holds the
// command, keeps draining events, and retries later. Then, in the
// waits-for graph, the book's only edge points at a thread with no outgoing
// edge, so there is no cycle:
//   - the book waits only while the event ring is full;
//   - the I/O thread is never waiting, so within one bounded loop iteration
//     it pops events and frees slots;
//   - the book's commit completes, it pops more commands, and the held
//     command fits.
// tests/pipeline_stress_test.cpp drives this with 16-slot rings and
// commands that each produce more events than the event ring holds.
//
// Stats: the book's fields of PipelineStats (commands, passthroughs,
// events, event_ring_full_spins). The I/O stage counts its own side.
template <typename Io, std::size_t CommandCapacity = 4096, std::size_t EventCapacity = 16384>
class DuplexPipeline {
public:
    using Stage = BookStage<CommandCapacity, EventCapacity>;
    using CommandRing = typename Stage::CommandRing;
    using EventRing = typename Stage::EventRing;
    using Book = typename Stage::Book;
    static_assert(DuplexStage<Io, CommandRing, EventRing>,
                  "Io needs: void run(CommandRing&, EventRing&) noexcept");

    // Allocates the rings and the book. The I/O stage is used by reference
    // from the I/O thread and must outlive join().
    DuplexPipeline(const DuplexConfig& config, Io& io)
        : config_(config), io_(io), stage_(config.book) {
        if constexpr (AcceptsBacklogProbe<Io>) {
            io_.attach(stage_.probe());
        }
    }

    DuplexPipeline(const DuplexPipeline&) = delete;
    DuplexPipeline& operator=(const DuplexPipeline&) = delete;
    DuplexPipeline(DuplexPipeline&&) = delete;
    DuplexPipeline& operator=(DuplexPipeline&&) = delete;

    ~DuplexPipeline() {
        if (started_ && !joined_) {
            go();
            join();
        }
    }

    // As Pipeline::start(), with two threads.
    bool start() {
        assert(!started_);
        started_ = true;
        LatencyClock::init();
        threads_[0] = std::thread([this] {
            gate_.run(kIoThreadName, config_.io_cpu,
                      [this] { io_.run(stage_.commands(), stage_.events()); });
        });
        threads_[1] = std::thread([this] {
            gate_.run(kBookThreadName, config_.book_cpu,
                      [this] { stage_.run(config_.first_seq, stats_); });
        });
        return gate_.wait_ready(2);
    }

    void go() noexcept { gate_.open(); }

    // Waits for the I/O stage to send Shutdown and receive the end marker.
    void join() {
        for (std::thread& thread : threads_) {
            thread.join();
        }
        joined_ = true;
    }

    // Valid after join().
    [[nodiscard]] const PipelineStats& stats() const noexcept { return stats_; }
    // Before go() or after join() only.
    [[nodiscard]] const Book& book() const noexcept { return stage_.book(); }

private:
    DuplexConfig config_;
    Io& io_;
    Stage stage_;
    std::array<std::thread, 2> threads_;
    StageGate gate_;
    bool started_ = false;
    bool joined_ = false;
    PipelineStats stats_;  // the book's fields, written by the book thread
};

// ---- Sharded I/O: N I/O stages around one book ----
//
//   io 0 --Command ring 0--\              /--Outbound ring 0--> io 0
//   ...                     >-- book --<   ...
//   io N-1 --Command ring N-1/            \--Outbound ring N-1--> io N-1
//
// The networked server runs one I/O thread per shard of its sessions, each
// owning both directions of its own sockets (docs/network.md). The book
// stays one thread: price-time priority is a total order.
//
// Routing. Every event of a command names that command's own order id in
// order_id (Accepted, Fill as the taker, Cancelled, Reduced, Rejected);
// resting orders appear only as Fill::maker_id. An order id carries its
// shard (ShardRouting), so each event goes to the ring of the shard that
// sent the command, its owner, and a Fill whose maker belongs to another
// shard is also copied to the maker's shard. The owner's copy of the
// command's last event carries kLastOfCommand; maker copies carry no flags.
// So each shard sees every event of its own commands with exactly one
// command boundary each, plus the fills of its resting orders, in book
// order: what a per-shard resting-order count needs to stay exact. Session
// control (Passthrough) goes back to the ring it came from.
//
// Ordering. A session's events all go to one ring, in book order, and its
// I/O stage handles them FIFO, so per-session order is the book's. Order
// across sessions was already decided by TCP arrival; with shards it also
// depends on the round-robin below.

// Most shards a ShardedPipeline runs.
inline constexpr std::size_t kMaxShards = 8;

// Thread names of a sharded pipeline's I/O stages when there are several.
inline constexpr std::array<const char*, kMaxShards> kIoShardThreadNames = {
    "tachyon-io0", "tachyon-io1", "tachyon-io2", "tachyon-io3",
    "tachyon-io4", "tachyon-io5", "tachyon-io6", "tachyon-io7"};

// Which shard an order id belongs to: a shift and a mask, so routing an
// event costs two instructions and no division. The shard count is a power
// of two; with one shard the mask is 0 and every id routes to shard 0.
struct ShardRouting {
    unsigned shift = 0;
    std::uint64_t mask = 0;

    [[nodiscard]] std::size_t shard_of(OrderId id) const noexcept {
        return static_cast<std::size_t>((id >> shift) & mask);
    }

    // Shard = the bits of an id from `shift` up. Throws std::invalid_argument
    // for a shard count that is not a power of two in 1..kMaxShards.
    static ShardRouting make(std::size_t shards, unsigned shift) {
        if (shards == 0 || shards > kMaxShards || !std::has_single_bit(shards) || shift > 63) {
            throw std::invalid_argument("ShardRouting: shards must be a power of two in 1..8");
        }
        return ShardRouting{shift, static_cast<std::uint64_t>(shards - 1)};
    }
};

// RingSink for N event rings: the same staging, once per shard. Each shard's
// staged events go out with one commit per popped command batch (one tail_
// store per ring per batch, the rule RingSink explains). Written by the book
// thread only; each shard's lane is on cache lines of its own.
template <std::size_t EventCapacity>
class ShardedSink {
public:
    using Ring = SpscRing<Outbound, EventCapacity>;
    static constexpr std::size_t kStage = EventCapacity < 64 ? EventCapacity : 64;
    static_assert(EventCapacity >= 2, "ShardedSink needs event rings of at least 2 slots");

    ShardedSink(std::span<Ring* const> rings, ShardRouting routing) noexcept
        : routing_(routing), shards_(rings.size()) {
        for (std::size_t i = 0; i < shards_; ++i) {
            lanes_[i].ring = rings[i];
        }
    }

    void begin_command(Seq seq, std::uint64_t ingress_ns, CommandType type) noexcept {
        seq_ = seq;
        ingress_ns_ = ingress_ns;
        type_ = type;
    }

    void on_event(const Event& event) noexcept {
        const std::size_t owner = routing_.shard_of(event.order_id);
        stage(owner, event);
        owner_ = owner;
        ++events_;
        if (event.type == EventType::Fill) {
            const std::size_t maker = routing_.shard_of(event.maker_id);
            if (maker != owner) {
                // The resting order's shard must see its fill too.
                stage(maker, event);
                ++copies_;
            }
        }
    }

    // A Passthrough goes back to the shard it came from.
    void passthrough(std::size_t shard, Seq seq, const Command& command) noexcept {
        Lane& lane = lanes_[shard];
        if (lane.staged == kStage) {
            spill(lane);
        }
        Outbound& message = lane.stage[lane.staged];
        message.event = Event{};
        message.event.order_id = command.id;
        message.event.maker_id = std::bit_cast<std::uint64_t>(command.price);
        message.event.qty = command.qty;
        message.ingress_ns = command.ingress_ns;
        message.seq = seq;
        message.flags = Outbound::kPassthrough | Outbound::kLastOfCommand;
        message.command_type = CommandType::Passthrough;
        ++lane.staged;
    }

    // Every event of a command has the same owner, and every command
    // produces at least one, so the owner's newest staged message is this
    // command's last event there (a spill keeps the newest back for this).
    void end_command() noexcept {
        Lane& lane = lanes_[owner_];
        assert(lane.staged > 0);
        lane.stage[lane.staged - 1].flags = Outbound::kLastOfCommand;
    }

    // Publishes every shard's staged messages: one commit per shard that
    // has any.
    void flush() noexcept {
        for (std::size_t i = 0; i < shards_; ++i) {
            Lane& lane = lanes_[i];
            if (lane.staged > 0) {
                commit(lane, lane.staged);
                lane.staged = 0;
            }
        }
    }

    // The end marker, after everything else, to every shard.
    void end_of_stream(Seq seq) noexcept {
        for (std::size_t i = 0; i < shards_; ++i) {
            Lane& lane = lanes_[i];
            if (lane.staged == kStage) {
                spill(lane);
            }
            Outbound& end = lane.stage[lane.staged];
            end = Outbound{};
            end.seq = seq;
            end.flags = Outbound::kEndOfStream;
            end.command_type = CommandType::Shutdown;
            ++lane.staged;
        }
        flush();
    }

    [[nodiscard]] std::uint64_t events() const noexcept { return events_; }
    [[nodiscard]] std::uint64_t copies() const noexcept { return copies_; }
    [[nodiscard]] std::uint64_t full_spins(std::size_t shard) const noexcept {
        return lanes_[shard].full_spins;
    }

private:
    struct alignas(kCacheLineSize) Lane {
        Ring* ring = nullptr;
        std::size_t staged = 0;
        std::uint64_t full_spins = 0;
        std::array<Outbound, kStage> stage{};
    };

    void stage(std::size_t shard, const Event& event) noexcept {
        Lane& lane = lanes_[shard];
        if (lane.staged == kStage) {
            spill(lane);
        }
        Outbound& message = lane.stage[lane.staged];
        message.event = event;
        message.ingress_ns = ingress_ns_;
        message.seq = seq_;
        message.flags = 0;
        message.command_type = type_;
        ++lane.staged;
    }

    // As RingSink::spill: commit all but the newest, keep the newest.
    void spill(Lane& lane) noexcept {
        commit(lane, lane.staged - 1);
        lane.stage[0] = lane.stage[lane.staged - 1];
        lane.staged = 1;
    }

    // As RingSink::commit. Spinning here, on shard i's full ring, is the
    // book's only wait, and it stalls every shard: see ShardedPipeline's
    // head-of-line note.
    void commit(Lane& lane, std::size_t count) noexcept {
        Ring& ring = *lane.ring;
        if (count == 1) {
            while (!ring.try_push(lane.stage[0])) {
                ++lane.full_spins;
                cpu_relax();
            }
            return;
        }
        std::size_t done = 0;
        while (done < count) {
            const std::size_t pushed = ring.try_push_batch(
                std::span<const Outbound>(lane.stage.data() + done, count - done));
            if (pushed == 0) {
                ++lane.full_spins;
                cpu_relax();
            }
            done += pushed;
        }
    }

    // Read on every event: first, on a line of their own.
    alignas(kCacheLineSize) ShardRouting routing_;
    std::size_t shards_ = 0;
    std::size_t owner_ = 0;
    Seq seq_ = 0;
    std::uint64_t ingress_ns_ = 0;
    CommandType type_ = CommandType::AddLimit;
    std::uint64_t events_ = 0;
    std::uint64_t copies_ = 0;
    std::array<Lane, kMaxShards> lanes_{};
};

// What a sharded book stage counted, after join.
struct ShardedStats {
    PipelineStats book;  // totals, as for one ring
    std::uint64_t cross_shard_copies = 0;  // maker fills copied to another shard
    std::array<std::uint64_t, kMaxShards> commands{};    // popped from each ring, Shutdown excluded
    std::array<std::uint64_t, kMaxShards> full_spins{};  // book spins on each event ring
};

// The book stage with one command ring and one event ring per shard.
//
// Fan-in fairness: the book visits the command rings round-robin and takes
// at most kBatch (64) commands from a ring per visit. Between two visits to
// ring i it applies at most (N - 1) * 64 commands from the others, so a
// command at depth d in its ring is applied within ceil((d + 1) / 64)
// visits:
//   - a quiet shard's command (its ring nearly empty) waits behind at most
//     (N - 1) * 64 commands of other shards: ~1.6 us at N = 2 and ~25 ns a
//     command, however hard another shard floods;
//   - a shard held at its gateway's high-water mark (384) waits at most
//     ceil(385 / 64) * N * 64 commands, ~22 us at N = 2.
// Fairness between sessions of one shard is that shard's gateway's
// round-robin over its ready sessions.
template <std::size_t CommandCapacity = 4096, std::size_t EventCapacity = 16384>
class ShardedBookStage {
public:
    using CommandRing = SpscRing<Command, CommandCapacity>;
    using EventRing = SpscRing<Outbound, EventCapacity>;
    using Sink = ShardedSink<EventCapacity>;
    using Book = OrderBook<Sink>;
    static constexpr std::size_t kBatch = 64;

    // Throws std::invalid_argument for a bad config or shard count.
    ShardedBookStage(const BookConfig& config, std::size_t shards, ShardRouting routing)
        : shards_(checked(shards, routing)) {
        std::array<EventRing*, kMaxShards> rings{};
        for (std::size_t i = 0; i < shards_; ++i) {
            commands_[i] = std::make_unique<CommandRing>();
            events_[i] = std::make_unique<EventRing>();
            rings[i] = events_[i].get();
        }
        sink_ = std::make_unique<Sink>(std::span<EventRing* const>(rings.data(), shards_), routing);
        book_ = std::make_unique<Book>(config, *sink_);
    }

    [[nodiscard]] std::size_t shards() const noexcept { return shards_; }
    [[nodiscard]] CommandRing& commands(std::size_t shard) noexcept { return *commands_[shard]; }
    [[nodiscard]] EventRing& events(std::size_t shard) noexcept { return *events_[shard]; }
    [[nodiscard]] const Book& book() const noexcept { return *book_; }
    [[nodiscard]] BacklogProbe probe(std::size_t shard) const noexcept {
        return BacklogProbe(commands_[shard]->produced(), commands_[shard]->consumed(),
                            CommandCapacity);
    }

    // The book thread: until every shard has sent Shutdown, then the end
    // marker to every shard.
    void run(Seq first_seq, ShardedStats& stats) noexcept {
        Book& book = *book_;
        Sink& sink = *sink_;
        const std::size_t shards = shards_;
        std::array<CommandRing*, kMaxShards> rings{};
        std::array<bool, kMaxShards> live{};
        for (std::size_t i = 0; i < shards; ++i) {
            rings[i] = commands_[i].get();
            live[i] = true;
        }
        std::size_t live_count = shards;
        std::array<Command, kBatch> batch;
        Seq seq = first_seq;
        std::uint64_t applied = 0;
        std::uint64_t passed = 0;
        std::array<std::uint64_t, kMaxShards> popped{};
        while (live_count > 0) {
            bool any = false;
            for (std::size_t i = 0; i < shards; ++i) {
                if (!live[i]) {
                    continue;  // sent Shutdown: nothing more comes from it
                }
                const std::size_t n = rings[i]->try_pop_batch(batch);
                if (n == 0) {
                    continue;
                }
                any = true;
                for (std::size_t k = 0; k < n; ++k) {
                    const Command& command = batch[k];
                    if (command.type == CommandType::Shutdown) {
                        // Its shard's last command, so the last in this batch.
                        live[i] = false;
                        --live_count;
                        break;
                    }
                    ++popped[i];
                    if (command.type == CommandType::Passthrough) {
                        sink.passthrough(i, seq, command);
                        ++seq;
                        ++passed;
                        continue;
                    }
                    sink.begin_command(seq, command.ingress_ns, command.type);
                    (void)apply(book, command);
                    sink.end_command();
                    ++seq;
                    ++applied;
                }
                // One commit per shard per popped batch (see RingSink).
                sink.flush();
            }
            if (!any) {
                cpu_relax();
            }
        }
        sink.end_of_stream(seq);
        stats.book.commands = applied;
        stats.book.passthroughs = passed;
        stats.book.events = sink.events();
        stats.cross_shard_copies = sink.copies();
        for (std::size_t i = 0; i < shards; ++i) {
            stats.commands[i] = popped[i];
            stats.full_spins[i] = sink.full_spins(i);
            stats.book.event_ring_full_spins += sink.full_spins(i);
        }
    }

private:
    static std::size_t checked(std::size_t shards, ShardRouting routing) {
        if (shards == 0 || shards > kMaxShards || routing.mask != shards - 1) {
            throw std::invalid_argument("ShardedBookStage: shards must match the routing mask");
        }
        return shards;
    }

    std::size_t shards_;
    std::array<std::unique_ptr<CommandRing>, kMaxShards> commands_;
    std::array<std::unique_ptr<EventRing>, kMaxShards> events_;
    std::unique_ptr<Sink> sink_;  // its own allocation: written on every event
    std::unique_ptr<Book> book_;
};

struct ShardedConfig {
    BookConfig book;
    ShardRouting routing;  // its mask sets the shard count (mask + 1)
    // Logical CPU for each I/O thread and for the book, or -1 for unpinned.
    std::array<int, kMaxShards> io_cpus = {-1, -1, -1, -1, -1, -1, -1, -1};
    int book_cpu = -1;
    Seq first_seq = 0;
};

// N I/O stages (DuplexStage each, on rings of their own) and the book.
//
// Deadlock freedom, extended to N shards. The book's only wait is for room
// in a full event ring i (ShardedSink::commit). An I/O stage never waits:
// it holds a command that finds its command ring full and goes back to
// draining (see DuplexPipeline). In the waits-for graph every edge leaves
// the book and ends at an I/O stage, which has no outgoing edge, so there
// is no cycle; within one bounded iteration stage i frees room and the
// book's commit completes.
//
// The cost: cross-shard head-of-line blocking. While the book waits on
// shard i's full event ring, every shard waits: no command is matched, and
// other shards' staged events stay unpublished. It is bounded by how long
// stage i takes to drain, not by its clients: the network I/O stage never
// waits for a client (a session whose socket is full buffers, then is
// dropped as a slow consumer, publisher.hpp), so ring i stays full only
// while stage i itself is busy, at most one loop iteration (256 events and
// one flush). It is not bounded against the hypervisor descheduling stage
// i's thread.
template <typename Io, std::size_t CommandCapacity = 4096, std::size_t EventCapacity = 16384>
class ShardedPipeline {
public:
    using Stage = ShardedBookStage<CommandCapacity, EventCapacity>;
    using CommandRing = typename Stage::CommandRing;
    using EventRing = typename Stage::EventRing;
    using Book = typename Stage::Book;
    static_assert(DuplexStage<Io, CommandRing, EventRing>,
                  "Io needs: void run(CommandRing&, EventRing&) noexcept");

    // One I/O stage per shard, used by reference and outliving join().
    // Throws std::invalid_argument if their count does not match the
    // routing.
    ShardedPipeline(const ShardedConfig& config, std::span<Io* const> ios)
        : config_(config), stage_(config.book, ios.size(), config.routing) {
        for (std::size_t i = 0; i < ios.size(); ++i) {
            ios_[i] = ios[i];
            if constexpr (AcceptsBacklogProbe<Io>) {
                ios_[i]->attach(stage_.probe(i));
            }
        }
    }

    ShardedPipeline(const ShardedPipeline&) = delete;
    ShardedPipeline& operator=(const ShardedPipeline&) = delete;
    ShardedPipeline(ShardedPipeline&&) = delete;
    ShardedPipeline& operator=(ShardedPipeline&&) = delete;

    ~ShardedPipeline() {
        if (started_ && !joined_) {
            go();
            join();
        }
    }

    [[nodiscard]] std::size_t shards() const noexcept { return stage_.shards(); }

    // As Pipeline::start(), with N + 1 threads.
    bool start() {
        assert(!started_);
        started_ = true;
        LatencyClock::init();
        const std::size_t shards = stage_.shards();
        for (std::size_t i = 0; i < shards; ++i) {
            const char* name = shards == 1 ? kIoThreadName : kIoShardThreadNames[i];
            threads_[i] = std::thread([this, i, name] {
                gate_.run(name, config_.io_cpus[i],
                          [this, i] { ios_[i]->run(stage_.commands(i), stage_.events(i)); });
            });
        }
        threads_[shards] = std::thread([this] {
            gate_.run(kBookThreadName, config_.book_cpu,
                      [this] { stage_.run(config_.first_seq, stats_); });
        });
        return gate_.wait_ready(static_cast<int>(shards + 1));
    }

    void go() noexcept { gate_.open(); }

    // Waits for every I/O stage to send Shutdown and receive the end marker.
    void join() {
        for (std::size_t i = 0; i <= stage_.shards(); ++i) {
            threads_[i].join();
        }
        joined_ = true;
    }

    // After join().
    [[nodiscard]] const ShardedStats& stats() const noexcept { return stats_; }
    // Before go() or after join() only.
    [[nodiscard]] const Book& book() const noexcept { return stage_.book(); }

private:
    ShardedConfig config_;
    Stage stage_;
    std::array<Io*, kMaxShards> ios_{};
    std::array<std::thread, kMaxShards + 1> threads_;
    StageGate gate_;
    bool started_ = false;
    bool joined_ = false;
    ShardedStats stats_;  // written by the book thread
};

}  // namespace tachyon
