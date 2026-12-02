// Proves the order book, and the threaded pipeline around it, never
// allocate after construction.
//
// This file replaces the global operator new/delete for the whole test
// executable, which is why it is built as its own executable: the counting
// hooks must not leak into the main test binary. While the counter is armed,
// every heap allocation made through operator new on this thread or any other
// is counted.
//
// What this does not see: direct malloc calls. The book is C++ and its only
// allocations are std::vector storage, which goes through operator new.

#include "tachyon/cpu.hpp"
#include "tachyon/order_book.hpp"
#include "tachyon/pipeline.hpp"
#include "tachyon/pipeline_messages.hpp"

#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <new>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

namespace {

std::atomic<bool> g_armed{false};
std::atomic<std::uint64_t> g_allocations{0};

void note_allocation() noexcept {
    if (g_armed.load(std::memory_order_relaxed)) {
        g_allocations.fetch_add(1, std::memory_order_relaxed);
    }
}

void* allocate(std::size_t size) noexcept {
    note_allocation();
    if (size == 0) {
        size = 1;  // operator new must return a unique non-null pointer
    }
    return std::malloc(size);
}

void* allocate_aligned(std::size_t size, std::align_val_t align) noexcept {
    note_allocation();
    const auto alignment = static_cast<std::size_t>(align);
    // aligned_alloc requires size to be a multiple of the alignment.
    // Round up, and never ask for 0 bytes.
    std::size_t rounded = ((size + alignment - 1) / alignment) * alignment;
    if (rounded == 0) {
        rounded = alignment;
    }
    return std::aligned_alloc(alignment, rounded);
}

void* allocate_or_throw(std::size_t size) {
    void* p = allocate(size);
    if (p == nullptr) {
        throw std::bad_alloc();
    }
    return p;
}

void* allocate_aligned_or_throw(std::size_t size, std::align_val_t align) {
    void* p = allocate_aligned(size, align);
    if (p == nullptr) {
        throw std::bad_alloc();
    }
    return p;
}

// Arms the counter for its lifetime and reports what was counted.
class AllocationCounter {
public:
    AllocationCounter() {
        g_allocations.store(0, std::memory_order_relaxed);
        g_armed.store(true, std::memory_order_seq_cst);
    }
    AllocationCounter(const AllocationCounter&) = delete;
    AllocationCounter& operator=(const AllocationCounter&) = delete;
    AllocationCounter(AllocationCounter&&) = delete;
    AllocationCounter& operator=(AllocationCounter&&) = delete;
    ~AllocationCounter() { stop(); }

    std::uint64_t stop() {
        g_armed.store(false, std::memory_order_seq_cst);
        return g_allocations.load(std::memory_order_relaxed);
    }
};

}  // namespace

// ---- Global replacements: every form of new and delete. ----
// All plain forms use malloc/free and all aligned forms use aligned_alloc/free,
// so the sanitizers see matched pairs.

void* operator new(std::size_t size) { return allocate_or_throw(size); }
void* operator new[](std::size_t size) { return allocate_or_throw(size); }
void* operator new(std::size_t size, const std::nothrow_t&) noexcept { return allocate(size); }
void* operator new[](std::size_t size, const std::nothrow_t&) noexcept { return allocate(size); }
void* operator new(std::size_t size, std::align_val_t align) {
    return allocate_aligned_or_throw(size, align);
}
void* operator new[](std::size_t size, std::align_val_t align) {
    return allocate_aligned_or_throw(size, align);
}
void* operator new(std::size_t size, std::align_val_t align, const std::nothrow_t&) noexcept {
    return allocate_aligned(size, align);
}
void* operator new[](std::size_t size, std::align_val_t align, const std::nothrow_t&) noexcept {
    return allocate_aligned(size, align);
}

void operator delete(void* p) noexcept { std::free(p); }
void operator delete[](void* p) noexcept { std::free(p); }
void operator delete(void* p, std::size_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t) noexcept { std::free(p); }
void operator delete(void* p, const std::nothrow_t&) noexcept { std::free(p); }
void operator delete[](void* p, const std::nothrow_t&) noexcept { std::free(p); }
void operator delete(void* p, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void* p, std::align_val_t) noexcept { std::free(p); }
void operator delete(void* p, std::size_t, std::align_val_t) noexcept { std::free(p); }
void operator delete[](void* p, std::size_t, std::align_val_t) noexcept { std::free(p); }
void operator delete(void* p, std::align_val_t, const std::nothrow_t&) noexcept { std::free(p); }
void operator delete[](void* p, std::align_val_t, const std::nothrow_t&) noexcept {
    std::free(p);
}

namespace tachyon::test {
namespace {

// Counts events by type and rejects by status. Stores nothing, so it never
// allocates.
struct CountingSink {
    std::array<std::uint64_t, 5> by_type{};    // indexed by EventType
    std::array<std::uint64_t, 6> by_status{};  // rejects, indexed by Status
    std::uint64_t market_accepted = 0;

    void on_event(const Event& event) noexcept {
        ++by_type[static_cast<std::size_t>(event.type)];
        if (event.type == EventType::Rejected) {
            ++by_status[static_cast<std::size_t>(event.status)];
        }
        if (event.type == EventType::Accepted && event.order_type == OrderType::Market) {
            ++market_accepted;
        }
    }

    [[nodiscard]] std::uint64_t count(EventType type) const {
        return by_type[static_cast<std::size_t>(type)];
    }
};

using Book = OrderBook<CountingSink>;

// For the generator's shadow book only (allocation is fine there): records
// the makers each operation traded with, whose liveness may have changed.
struct MakerSink {
    std::vector<OrderId> makers;
    void on_event(const Event& event) noexcept {
        if (event.type == EventType::Fill) {
            makers.push_back(event.maker_id);
        }
    }
};

constexpr Price kMinPrice = 0;
constexpr Price kMaxPrice = 1023;
constexpr Price kMid = 512;
constexpr std::size_t kCapacity = 4096;
constexpr std::size_t kWarmupOps = 100'000;
constexpr std::size_t kMeasuredOps = 1'000'000;

enum class OpKind : std::uint8_t { Limit, Market, Cancel, Reduce };

struct Op {
    OpKind kind = OpKind::Limit;
    Side side = Side::Buy;
    Qty qty = 0;
    OrderId id = 0;
    Price price = 0;
};

template <typename AnyBook>
Status apply(AnyBook& book, const Op& op) noexcept {
    switch (op.kind) {
        case OpKind::Limit: return book.add_limit(op.id, op.side, op.price, op.qty);
        case OpKind::Market: return book.add_market(op.id, op.side, op.qty);
        case OpKind::Cancel: return book.cancel(op.id);
        case OpKind::Reduce: return book.reduce(op.id, op.qty);
    }
    return Status::Ok;
}

// Generates the operation stream up front, so the measured loop does no
// work besides calling the book. A shadow book replays every op as it is
// generated, which tells the generator which ids are live so cancels and
// reduces mostly hit real orders. The book is deterministic, so the
// measured book sees exactly the same results.
//
// Mix: passive limits that rest, aggressive limits that cross, cancels,
// reduces and market orders. The book drifts between moderate depth and
// full capacity, so BookFull rejects occur too.
std::vector<Op> generate_ops(std::size_t count) {
    MakerSink shadow_sink;
    OrderBook<MakerSink> shadow(BookConfig{kMinPrice, kMaxPrice, kCapacity}, shadow_sink);
    std::mt19937_64 rng(0xA110C);
    auto uniform = [&rng](int lo, int hi) {
        return std::uniform_int_distribution<int>(lo, hi)(rng);
    };

    std::vector<OrderId> live;
    std::unordered_map<OrderId, std::size_t> position;
    auto sync = [&](OrderId id) {
        const bool is_live = shadow.find(id) != nullptr;
        const auto found = position.find(id);
        if (is_live && found == position.end()) {
            position.emplace(id, live.size());
            live.push_back(id);
        } else if (!is_live && found != position.end()) {
            const std::size_t index = found->second;
            live[index] = live.back();
            position[live[index]] = index;
            live.pop_back();
            position.erase(id);
        }
    };

    std::vector<Op> ops;
    ops.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        Op op;
        op.side = uniform(0, 1) == 0 ? Side::Buy : Side::Sell;
        op.qty = static_cast<Qty>(uniform(1, 100));
        // Cancels are rarer while the book is filling up in the first half
        // of every 200k-op cycle, so it repeatedly reaches capacity.
        const bool filling = (i / 100'000) % 2 == 0;
        const int cancel_percent = filling ? 10 : 35;
        const int roll = uniform(0, 99);
        if (!live.empty() && roll < cancel_percent) {
            op.kind = OpKind::Cancel;
            op.id = live[static_cast<std::size_t>(uniform(0, static_cast<int>(live.size()) - 1))];
        } else if (!live.empty() && roll < cancel_percent + 10) {
            op.kind = OpKind::Reduce;
            op.id = live[static_cast<std::size_t>(uniform(0, static_cast<int>(live.size()) - 1))];
            op.qty = static_cast<Qty>(uniform(1, 60));
        } else if (roll < cancel_percent + 17) {
            op.kind = OpKind::Market;
            op.id = rng();
            op.qty = static_cast<Qty>(uniform(1, 300));
        } else {
            op.kind = OpKind::Limit;
            op.id = rng();
            const bool aggressive = uniform(0, 99) < 30;
            if (op.side == Side::Buy) {
                op.price = aggressive ? kMid + uniform(0, 10) : kMid - uniform(1, 200);
            } else {
                op.price = aggressive ? kMid - uniform(0, 10) : kMid + uniform(1, 200);
            }
        }

        shadow_sink.makers.clear();
        (void)apply(shadow, op);
        // Only the op's own id and the makers it traded with can have
        // changed liveness.
        sync(op.id);
        for (const OrderId maker : shadow_sink.makers) {
            sync(maker);
        }
        ops.push_back(op);
    }
    return ops;
}

TEST(AllocationTest, CounterSeesAllocations) {
    // Proves the replacement operators are really in use, so a zero below
    // means something. volatile keeps the compiler from eliding the
    // new/delete pair.
    static std::size_t volatile size = 16;
    AllocationCounter counter;
    auto plain = std::make_unique<char[]>(size);
    auto* aligned = new (std::align_val_t{64}) std::byte[size];
    const std::uint64_t counted = counter.stop();
    ::operator delete[](aligned, std::align_val_t{64});
    EXPECT_NE(plain.get(), nullptr);
    EXPECT_EQ(counted, 2U);
}

TEST(AllocationTest, MillionMixedOperationsAllocateNothing) {
    const std::vector<Op> ops = generate_ops(kWarmupOps + kMeasuredOps);

    CountingSink sink;
    Book book(BookConfig{kMinPrice, kMaxPrice, kCapacity}, sink);

    for (std::size_t i = 0; i < kWarmupOps; ++i) {
        (void)apply(book, ops[i]);
    }
    const CountingSink before = sink;

    std::uint64_t allocations = 0;
    {
        AllocationCounter counter;
        for (std::size_t i = kWarmupOps; i < ops.size(); ++i) {
            (void)apply(book, ops[i]);
        }
        allocations = counter.stop();
    }
    EXPECT_EQ(allocations, 0U);

    // The measured window really did exercise every path.
    auto delta = [&](EventType type) { return sink.count(type) - before.count(type); };
    auto rejects = [&](Status status) {
        const auto s = static_cast<std::size_t>(status);
        return sink.by_status[s] - before.by_status[s];
    };
    EXPECT_GT(delta(EventType::Accepted), 100'000U);
    EXPECT_GT(delta(EventType::Fill), 100'000U);
    EXPECT_GT(delta(EventType::Cancelled), 100'000U);
    EXPECT_GT(delta(EventType::Reduced), 10'000U);
    EXPECT_GT(sink.market_accepted - before.market_accepted, 10'000U);
    EXPECT_GT(rejects(Status::BookFull), 0U);
    RecordProperty("fills", std::to_string(delta(EventType::Fill)));
    RecordProperty("cancelled", std::to_string(delta(EventType::Cancelled)));
    RecordProperty("reduced", std::to_string(delta(EventType::Reduced)));
    RecordProperty("book_full", std::to_string(rejects(Status::BookFull)));
}

// ---- The pipeline ----

Command to_command(const Op& op) {
    switch (op.kind) {
        case OpKind::Limit: return Command::add_limit(op.id, op.side, op.price, op.qty);
        case OpKind::Market: return Command::add_market(op.id, op.side, op.qty);
        case OpKind::Cancel: return Command::cancel(op.id);
        case OpKind::Reduce: return Command::reduce(op.id, op.qty);
    }
    return Command::cancel(op.id);
}

struct ArraySource {
    const Command* begin = nullptr;
    const Command* end = nullptr;
    bool next(Command& out) noexcept {
        if (begin == end) {
            return false;
        }
        out = *begin;
        ++begin;
        return true;
    }
};

// Counts messages, and closes the counting window the moment the end
// marker arrives: everything all three stages did between go() and here
// is inside the window; thread exit and join() are not.
struct DisarmingHandler {
    std::uint64_t messages = 0;
    std::uint64_t fills = 0;
    std::uint64_t allocations = 0;
    void on_message(const Outbound& message) noexcept {
        ++messages;
        if (message.event.type == EventType::Fill) {
            ++fills;
        }
        if (message.end_of_stream()) {
            g_armed.store(false, std::memory_order_seq_cst);
            allocations = g_allocations.load(std::memory_order_relaxed);
        }
    }
};

TEST(AllocationTest, PipelineAllocatesNothingAfterStart) {
    // The same mixed stream as above, now through all three threads, with
    // every command timestamped so the clock path is covered too.
    std::vector<Command> commands;
    commands.reserve(kMeasuredOps);
    for (const Op& op : generate_ops(kMeasuredOps)) {
        commands.push_back(to_command(op));
    }
    ArraySource source{commands.data(), commands.data() + commands.size()};
    DisarmingHandler handler;

    PipelineConfig config;
    config.book = BookConfig{kMinPrice, kMaxPrice, kCapacity};
    config.stamp_every = 1;
    const std::vector<int> cpus = pick_cpus(3);
    if (cpus.size() == 3) {
        config.gateway_cpu = cpus[0];
        config.book_cpu = cpus[1];
        config.publisher_cpu = cpus[2];
    }
    Pipeline<ArraySource, DisarmingHandler> pipeline(config, source, handler);
    ASSERT_TRUE(pipeline.start());  // threads exist and are pinned

    g_allocations.store(0, std::memory_order_relaxed);
    g_armed.store(true, std::memory_order_seq_cst);
    pipeline.go();
    pipeline.join();
    g_armed.store(false, std::memory_order_seq_cst);  // in case the end never came

    EXPECT_EQ(handler.allocations, 0U);
    EXPECT_EQ(pipeline.stats().commands, kMeasuredOps);
    EXPECT_EQ(handler.messages, pipeline.stats().events + 1);
    EXPECT_GT(handler.fills, 100'000U) << "the stream must exercise matching";
}

}  // namespace
}  // namespace tachyon::test
