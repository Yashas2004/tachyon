#pragma once

#include "tachyon/order.hpp"  // kCacheLineSize

#include <algorithm>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <type_traits>

namespace tachyon {

// Anything a ring can carry: copied in and out with memcpy, so no
// constructor, destructor or copy operator ever runs inside the ring and no
// exception can escape it.
template <typename T>
concept RingItem = std::is_trivially_copyable_v<T>;

// Switches for the two optimisations described below, so
// bench/spsc_bench.cpp can measure what each is worth. Benchmark use only:
// production code takes the default, which enables both.
//   cache_remote_index = false: every operation loads the other side's
//       index, instead of only when the ring looks full or empty.
//   pad = false: the indices and slots are packed together with no
//       cache-line separation (natural alignment only).
struct SpscTuning {
    bool cache_remote_index = true;
    bool pad = true;
};

// Bounded, lock-free, single-producer single-consumer FIFO.
//
// Exactly one thread may call try_push / try_push_batch, and exactly one
// (other) thread may call try_pop / try_pop_batch. Under that contract every
// operation is wait-free: a bounded number of steps, no locks, no CAS loops,
// no allocation (the slots live inside the object) and no exceptions.
//
// ---- Indices ----
//
// tail_ counts items ever pushed and head_ counts items ever popped. Both
// only increase; an item's slot is `counter & kMask`, so Capacity must be a
// power of two and indexing is a mask, never a division.
//
//   size  = tail - head        empty: tail == head
//   free  = Capacity - size    full:  tail - head == Capacity
//
// The classic ring stores wrapped indices in [0, Capacity) instead. Then
// head == tail means either "empty" or "full", and the usual fix is to call
// the ring full one item early, wasting a slot (or to keep a separate count
// that both threads write, which is worse). Free-running counters keep the
// true distance between the two, so all Capacity slots are usable and
// "full" and "empty" are unambiguous.
//
// Wraparound: at 10^9 operations per second a 64-bit counter wraps after
// about 584 years. Even if it did wrap, tail - head is computed modulo 2^64
// and stays exact as long as Capacity <= 2^63.
//
// ---- Layout and false sharing ----
//
// A cache line is the unit of coherence: if two cores touch the same line
// and at least one writes, the line bounces between their caches even when
// they use different bytes of it ("false sharing"). The ring therefore has
// three regions, each starting on its own 64-byte line:
//
//   producer line: tail_ (written by the producer, read by the consumer)
//                  cached_head_ (producer only)
//   consumer line: head_ (written by the consumer, read by the producer)
//                  cached_tail_ (consumer only)
//   slots:         the items
//
//   (a) Producer line apart from consumer line. If tail_ and head_ shared a
//       line, every push (a store to tail_) would invalidate the consumer's
//       copy of the line holding head_ and cached_tail_, and every pop
//       would do the same to the producer. The line would bounce on every
//       operation, even when neither side needs the other's index at all,
//       which is exactly what the cached indices below are meant to avoid.
//   (b) Index lines apart from the slots. Without it, the first slots would
//       share a line with the consumer's head_: the producer writing slot 0
//       would invalidate the line the consumer updates on every pop, and the
//       consumer's head_ store would steal the line the producer is filling.
//   (c) The class itself is alignas(64), so its size is a multiple of 64 and
//       no neighbouring object can share its first or last line.
//
// Some Intel cores' L2 prefetcher fetches lines in 128-byte pairs, which can
// still make adjacent lines interfere a little; 128-byte separation removes
// that too at the cost of more padding. 64 is used here.
//
// ---- Cached remote index ----
//
// The producer must know head_ to check for space, and the consumer must know
// tail_ to check for items. Reading the other side's index on every call
// means a load of a line the other core keeps writing: a coherence miss
// (tens of nanoseconds across cores) on nearly every operation.
//
// Instead each side keeps a private copy of the other's index, which is
// always behind (never ahead of) the true value, so it can only make the ring
// look fuller (producer) or emptier (consumer) than it is, never the other
// way: decisions made from it are always safe. Only when the copy says
// "full" (producer) or "empty" (consumer) does that side reload the real
// index. While the consumer keeps up, the producer reloads about once per
// Capacity pushes instead of once per push; a consumer that drains faster
// than the producer fills still reloads about once per item, but then it is
// idle anyway. bench/spsc_bench.cpp measures the difference.
//
// ---- Memory ordering ----
//
// Each side's own index is only ever written by that side, so it reads it
// with relaxed: it is reading its own last store. All cross-thread
// communication is two release/acquire pairs:
//
//   producer: write slot, tail_.store(release)  -->  consumer: tail_.load(acquire), read slot
//   consumer: read slot,  head_.store(release)  -->  producer: head_.load(acquire), write slot
//
// No seq_cst is needed: nothing requires a store on one index to be ordered
// against a later load of the other index on the same thread (the store->load
// case that only seq_cst or a full fence provides).
//
// x86 vs ARM: x86 (TSO) never reorders load-load, store-store or load-store,
// so on x86 every acquire load and release store here compiles to a plain
// MOV and costs nothing; the orders only stop the compiler from reordering.
// That also means a missing acquire or release usually still "works" on x86
// and fails only on ARM/POWER, whose cores do reorder those pairs; there the
// same code emits LDAR / STLR. Each line below notes what TSO would hide.
//
// ---- Size ----
//
// The slots are stored inline, so sizeof(SpscRing) is about
// Capacity * sizeof(T). Allocate large rings once at startup
// (std::make_unique honours the 64-byte alignment) rather than on a stack.
template <RingItem T, std::size_t Capacity, SpscTuning Tuning = SpscTuning{}>
class alignas(Tuning.pad ? kCacheLineSize : alignof(std::uint64_t)) SpscRing {
    static_assert(Capacity >= 1 && std::has_single_bit(Capacity),
                  "Capacity must be a power of two, so slot = counter & mask");
    static_assert(Capacity <= (std::size_t{1} << 62), "tail - head must stay exact");
    // The ring is lock-free only if its atomics are. Where the hardware has
    // no native 64-bit atomic, std::atomic<uint64_t> silently falls back to
    // a hidden lock in libatomic: then a thread preempted inside an
    // operation could block the other side, and the "lock-free" claim (and
    // its latency) would be false. Refuse to compile instead.
    static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
                  "SpscRing needs native lock-free 64-bit atomics");

public:
    static constexpr std::size_t kCapacity = Capacity;

    SpscRing() noexcept = default;

    // Each thread holds a reference to the ring: it must not move.
    SpscRing(const SpscRing&) = delete;
    SpscRing& operator=(const SpscRing&) = delete;
    SpscRing(SpscRing&&) = delete;
    SpscRing& operator=(SpscRing&&) = delete;
    ~SpscRing() = default;

    [[nodiscard]] static constexpr std::size_t capacity() noexcept { return Capacity; }

    // Producer only. Copies `item` into the ring; false if it is full.
    [[nodiscard]] bool try_push(const T& item) noexcept {
        // relaxed: tail_ is written only by this thread, so this reads our
        // own last store; there is nothing to synchronize with.
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed);

        if (!Tuning.cache_remote_index || tail - cached_head_ == Capacity) {
            // Looks full: refresh the consumer's position.
            //
            // acquire: pairs with the consumer's head_.store(release) in
            // try_pop. Everything the consumer did before that store (its
            // memcpy out of the slot) happens-before our memcpy into it
            // below. If this were relaxed, nothing would order the
            // consumer's read of slot X before our overwrite of slot X: a
            // data race (UB), and on ARM the consumer could still be reading
            // the old bytes when ours land. On ARM the branch on this value
            // would in practice keep our store after the load (stores are not
            // speculated past a control dependency), but C++ does not
            // recognise control dependencies, so the compiler is free to
            // break that; only acquire is correct. x86 TSO never reorders a
            // load with a later store, so it would hide the bug.
            cached_head_ = head_.load(std::memory_order_acquire);
            if (tail - cached_head_ == Capacity) {
                return false;
            }
        }

        // Plain write: the slot is ours until the tail_ store below
        // publishes it.
        std::memcpy(slot(tail), &item, sizeof(T));

        // release: pairs with the consumer's tail_.load(acquire). It makes
        // the memcpy above visible before the new tail_ is. If relaxed, an
        // ARM core may make the tail_ store visible first (store-store
        // reordering), and the consumer would read a stale or half-written
        // slot. x86 TSO never reorders two stores, so the hardware would
        // hide this, but the compiler could still sink the memcpy below the
        // store.
        tail_.store(tail + 1, std::memory_order_release);
        return true;
    }

    // Producer only. Copies the longest prefix of `items` that fits into the
    // ring, in order, and returns how many it copied (0 if the ring is full).
    // One release store publishes the whole batch, so the consumer's view of
    // tail_ (and the line holding it) moves once per batch instead of once
    // per item: the mirror of try_pop_batch. A batch larger than the free
    // space goes in as a prefix, so a caller can feed a batch larger than
    // the ring a piece at a time.
    [[nodiscard]] std::size_t try_push_batch(std::span<const T> items) noexcept {
        if (items.empty()) {
            // Nothing to publish. Returning before any load or store keeps
            // an empty batch from touching either index line, and from
            // publishing a tail_ store that announces nothing.
            return 0;
        }
        // relaxed: tail_ is written only by this thread, as in try_push.
        const std::uint64_t tail = tail_.load(std::memory_order_relaxed);

        std::uint64_t space = Capacity - (tail - cached_head_);
        if (!Tuning.cache_remote_index || space < items.size()) {
            // The cache shows less room than the batch needs: refresh once.
            //
            // acquire: pairs with the consumer's head_.store(release) in
            // try_pop and try_pop_batch. Every slot read the consumer did
            // before that store happens-before our memcpys into those slots
            // below. If this were relaxed, nothing would order the consumer's
            // read of a slot before our overwrite of it: a data race (UB),
            // and on ARM the consumer could still be reading the old bytes
            // when ours land. x86 TSO never reorders a load with a later
            // store, so it would hide the bug (see try_push for why the
            // branch on this value is not enough in C++).
            cached_head_ = head_.load(std::memory_order_acquire);
            space = Capacity - (tail - cached_head_);
            if (space == 0) {
                return 0;
            }
        }
        const std::size_t count =
            static_cast<std::size_t>(std::min<std::uint64_t>(space, items.size()));

        // Plain writes: every slot from tail to tail + count is ours until
        // the tail_ store below publishes them. They occupy at most two
        // contiguous runs: from the tail's slot to the end of the array,
        // then from the start.
        const std::size_t first = index(tail);
        const std::size_t first_run = std::min(count, Capacity - first);
        std::memcpy(slot_at(first), items.data(), first_run * sizeof(T));
        std::memcpy(slot_at(0), items.data() + first_run, (count - first_run) * sizeof(T));

        // release: pairs with the consumer's tail_.load(acquire), as in
        // try_push, and covers every slot written above, not only the last:
        // release orders all of this thread's earlier writes before the
        // store. One store, so the consumer can never see a tail that
        // includes a slot whose bytes are not yet visible, and never sees
        // the batch half-published (it may still pop a prefix, which is
        // fine: each slot it can see is complete). If relaxed, an ARM core
        // may make the tail_ store visible before the memcpys (store-store
        // reordering) and the consumer would read stale or half-written
        // slots; x86 TSO would hide that in hardware, but the compiler could
        // still sink the memcpys below the store.
        tail_.store(tail + count, std::memory_order_release);
        return count;
    }

    // Consumer only. Moves the oldest item into `out`; false if empty.
    [[nodiscard]] bool try_pop(T& out) noexcept {
        // relaxed: head_ is written only by this thread.
        const std::uint64_t head = head_.load(std::memory_order_relaxed);

        if (!Tuning.cache_remote_index || head == cached_tail_) {
            // Looks empty: refresh the producer's position.
            //
            // acquire: pairs with the producer's tail_.store(release); the
            // slot bytes the producer wrote before that store are visible
            // to the memcpy below. If relaxed, ARM may satisfy the slot load
            // before this tail_ load (load-load reordering) and return
            // garbage for a slot it has just been told is full. x86 TSO never
            // reorders two loads, so it would hide this.
            cached_tail_ = tail_.load(std::memory_order_acquire);
            if (head == cached_tail_) {
                return false;
            }
        }

        std::memcpy(&out, slot(head), sizeof(T));

        // release: pairs with the producer's head_.load(acquire). Our read
        // of the slot completes before the producer can see the slot as
        // free and overwrite it. If relaxed, ARM may let the head_ store
        // become visible before the slot load has completed (load-store
        // reordering), so the producer could overwrite the slot while we
        // read it. x86 TSO never reorders a load with a later store.
        head_.store(head + 1, std::memory_order_release);
        return true;
    }

    // Consumer only. Moves up to out.size() of the oldest items into `out`,
    // in order, and returns how many. One release store publishes the whole
    // batch, so the producer's view of head_ (and the line holding it) moves
    // once per batch instead of once per item.
    [[nodiscard]] std::size_t try_pop_batch(std::span<T> out) noexcept {
        if (out.empty()) {
            return 0;
        }
        // relaxed: own index, as in try_pop.
        const std::uint64_t head = head_.load(std::memory_order_relaxed);

        std::uint64_t available = cached_tail_ - head;
        if (!Tuning.cache_remote_index || available < out.size()) {
            // The cache shows fewer items than wanted: refresh once.
            // acquire: as in try_pop; makes every slot up to the new tail
            // visible to the copies below.
            cached_tail_ = tail_.load(std::memory_order_acquire);
            available = cached_tail_ - head;
            if (available == 0) {
                return 0;
            }
        }
        const std::size_t count = static_cast<std::size_t>(
            std::min<std::uint64_t>(available, out.size()));

        // The items occupy at most two contiguous runs: from the head's slot
        // to the end of the array, then from the start.
        const std::size_t first = index(head);
        const std::size_t first_run = std::min(count, Capacity - first);
        std::memcpy(out.data(), slot_at(first), first_run * sizeof(T));
        std::memcpy(out.data() + first_run, slot_at(0), (count - first_run) * sizeof(T));

        // release: as in try_pop, covering every slot read above.
        head_.store(head + count, std::memory_order_release);
        return count;
    }

    // Number of items in the ring. Exact when neither side is running;
    // otherwise a snapshot that may already be stale. Any thread may call it.
    [[nodiscard]] std::size_t size_approx() const noexcept {
        // head first: tail is always >= any head observed earlier, so the
        // difference cannot underflow. Clamped, because the producer may
        // have pushed further between the two loads.
        const std::uint64_t head = head_.load(std::memory_order_acquire);
        const std::uint64_t tail = tail_.load(std::memory_order_acquire);
        return static_cast<std::size_t>(std::min<std::uint64_t>(tail - head, Capacity));
    }

    // The two free-running indices, read-only, for an occupancy probe that
    // must not depend on the ring's type (see BacklogProbe in pipeline.hpp).
    // Occupancy is produced - consumed.
    [[nodiscard]] const std::atomic<std::uint64_t>& produced() const noexcept { return tail_; }
    [[nodiscard]] const std::atomic<std::uint64_t>& consumed() const noexcept { return head_; }

private:
    static constexpr std::size_t kMask = Capacity - 1;
    // Start of each region: its own cache line, unless padding is switched
    // off for the benchmark.
    static constexpr std::size_t kRegionAlign =
        Tuning.pad ? kCacheLineSize : alignof(std::atomic<std::uint64_t>);
    static constexpr std::size_t kSlotAlign = std::max(kRegionAlign, alignof(T));

    static constexpr std::size_t index(std::uint64_t counter) noexcept {
        return static_cast<std::size_t>(counter & kMask);
    }
    std::byte* slot_at(std::size_t i) noexcept { return storage_ + i * sizeof(T); }
    std::byte* slot(std::uint64_t counter) noexcept { return slot_at(index(counter)); }

    // Producer line.
    alignas(kRegionAlign) std::atomic<std::uint64_t> tail_{0};
    std::uint64_t cached_head_ = 0;  // producer's copy of head_, never ahead of it

    // Consumer line.
    alignas(kRegionAlign) std::atomic<std::uint64_t> head_{0};
    std::uint64_t cached_tail_ = 0;  // consumer's copy of tail_, never ahead of it

    // Slots: raw bytes, so T need not be default-constructible. Items are
    // created by memcpy (valid for trivially copyable T).
    alignas(kSlotAlign) std::byte storage_[Capacity * sizeof(T)];
};

}  // namespace tachyon
