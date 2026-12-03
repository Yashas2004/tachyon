#pragma once

// CPU placement helpers for threads that talk through shared memory (the
// SPSC ring and, later, the pipeline stages). Linux only.
//
// Why pin at all: an unpinned thread can be migrated by the scheduler at any
// time. A migration costs microseconds and lands the thread on a core whose
// caches hold none of its data. For two threads exchanging cache lines, it
// also changes how far apart they are (SMT siblings share L1/L2; distinct
// cores only meet in L3), which changes the cost of every handoff. Pinning
// makes both latency and benchmark results repeatable.

#include <sched.h>
#include <pthread.h>

#include <algorithm>
#include <cstddef>
#include <fstream>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#if defined(__x86_64__) || defined(__i386__)
#include <immintrin.h>
#endif

namespace tachyon {

// Hint inside a spin-wait loop. On x86, PAUSE delays the next iteration
// (~100+ cycles on recent Intel cores), which stops the loop from flooding
// the pipeline with speculative loads, gives an SMT sibling the core's
// resources, and avoids the memory-order machine clear when the awaited line
// finally changes. ARM's YIELD is the equivalent hint.
inline void cpu_relax() noexcept {
#if defined(__x86_64__) || defined(__i386__)
    _mm_pause();
#elif defined(__aarch64__) || defined(__arm__)
    asm volatile("yield" ::: "memory");
#endif
}

// Restricts the calling thread to `cpu`. Returns false if the CPU does not
// exist or is not in the process's allowed set.
inline bool pin_current_thread(int cpu) noexcept {
    if (cpu < 0 || cpu >= CPU_SETSIZE) {
        return false;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(static_cast<std::size_t>(cpu), &set);
    return pthread_setaffinity_np(pthread_self(), sizeof(set), &set) == 0;
}

// Names the calling thread, as shown by top -H, perf (--sort comm) and
// /proc/<pid>/task/<tid>/comm, so per-thread profiles can tell the stages
// apart. Linux allows 15 characters; longer names are truncated. Returns
// false if the kernel refused. One prctl at thread start, never on a hot
// path.
inline bool name_current_thread(const char* name) noexcept {
    constexpr std::size_t kMaxLength = 15;
    char truncated[kMaxLength + 1] = {};
    for (std::size_t i = 0; i < kMaxLength && name[i] != '\0'; ++i) {
        truncated[i] = name[i];
    }
    return pthread_setname_np(pthread_self(), truncated) == 0;
}

// The CPUs the calling thread may run on, ascending. This is the calling
// thread's own mask: once a thread has pinned itself, it sees only its CPU.
// So choose CPUs (allowed_cpus, pick_cpus, pick_sibling_cpus) before pinning,
// or from a thread that is not pinned.
inline std::vector<int> allowed_cpus() {
    std::vector<int> cpus;
    cpu_set_t set;
    CPU_ZERO(&set);
    if (sched_getaffinity(0, sizeof(set), &set) != 0) {
        return cpus;
    }
    for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
        if (CPU_ISSET(static_cast<std::size_t>(cpu), &set)) {
            cpus.push_back(cpu);
        }
    }
    return cpus;
}

// Physical core of `cpu` as (package id, core id) from sysfs, or nullopt if
// the topology is not exposed. Under a hypervisor (WSL2 included) this is
// the topology the guest is told, which need not match the real one.
inline std::optional<std::pair<int, int>> core_of(int cpu) {
    const std::string base = "/sys/devices/system/cpu/cpu" + std::to_string(cpu) + "/topology/";
    std::ifstream package_file(base + "physical_package_id");
    std::ifstream core_file(base + "core_id");
    int package = 0;
    int core = 0;
    if (!(package_file >> package) || !(core_file >> core)) {
        return std::nullopt;
    }
    return std::pair<int, int>{package, core};
}

namespace detail {

// Allowed CPUs grouped by physical core, in ascending CPU order. The core
// that holds CPU 0 goes last: CPU 0 typically services the most interrupts
// and housekeeping work, so it is the noisiest place to run.
inline std::vector<std::vector<int>> cpus_by_core() {
    std::vector<std::pair<std::pair<int, int>, std::vector<int>>> cores;
    for (const int cpu : allowed_cpus()) {
        // Unknown topology: treat each CPU as its own core.
        const std::pair<int, int> key = core_of(cpu).value_or(std::pair<int, int>{-1, cpu});
        auto found = std::find_if(cores.begin(), cores.end(),
                                  [&key](const auto& entry) { return entry.first == key; });
        if (found == cores.end()) {
            cores.push_back({key, {cpu}});
        } else {
            found->second.push_back(cpu);
        }
    }
    std::stable_partition(cores.begin(), cores.end(), [](const auto& entry) {
        return std::find(entry.second.begin(), entry.second.end(), 0) == entry.second.end();
    });
    std::vector<std::vector<int>> grouped;
    for (auto& entry : cores) {
        grouped.push_back(std::move(entry.second));
    }
    return grouped;
}

}  // namespace detail

// Up to `n` allowed CPUs, each on a different physical core where possible
// (falling back to SMT siblings only when there are fewer cores than `n`).
// Returns fewer than `n` if fewer CPUs are allowed. Allocates: setup only.
inline std::vector<int> pick_cpus(std::size_t n) {
    const std::vector<std::vector<int>> cores = detail::cpus_by_core();
    std::vector<int> picked;
    // First pass: one CPU per core. Later passes: the cores' other CPUs.
    for (std::size_t round = 0; picked.size() < n; ++round) {
        bool any = false;
        for (const std::vector<int>& core : cores) {
            if (round < core.size()) {
                any = true;
                if (picked.size() < n) {
                    picked.push_back(core[round]);
                }
            }
        }
        if (!any) {
            break;
        }
    }
    return picked;
}

// Two allowed CPUs that are SMT siblings (same physical core, as reported by
// the topology), or nullopt if no core has two allowed CPUs.
inline std::optional<std::pair<int, int>> pick_sibling_cpus() {
    for (const std::vector<int>& core : detail::cpus_by_core()) {
        if (core.size() >= 2) {
            return std::pair<int, int>{core[0], core[1]};
        }
    }
    return std::nullopt;
}

}  // namespace tachyon
