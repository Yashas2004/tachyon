#include "tachyon/cpu.hpp"

#include <gtest/gtest.h>

#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace tachyon::test {
namespace {

TEST(CpuTest, AllowedCpusAreNonEmptyAndAscending) {
    const std::vector<int> cpus = allowed_cpus();
    ASSERT_FALSE(cpus.empty());
    for (std::size_t i = 1; i < cpus.size(); ++i) {
        EXPECT_LT(cpus[i - 1], cpus[i]);
    }
}

TEST(CpuTest, PinnedThreadRunsOnItsCpu) {
    // Pin a separate thread, so the test runner's own affinity is untouched.
    for (const int cpu : pick_cpus(2)) {
        int seen = -1;
        bool pinned = false;
        std::thread worker([&] {
            pinned = pin_current_thread(cpu);
            seen = sched_getcpu();
        });
        worker.join();
        EXPECT_TRUE(pinned) << "cpu " << cpu;
        EXPECT_EQ(seen, cpu);
    }
}

std::string current_thread_name() {
    char name[16] = {};
    pthread_getname_np(pthread_self(), name, sizeof(name));
    return name;
}

TEST(CpuTest, NamesTheCallingThread) {
    std::string seen;
    std::thread worker([&] {
        EXPECT_TRUE(name_current_thread("tachyon-test"));
        seen = current_thread_name();
    });
    worker.join();
    EXPECT_EQ(seen, "tachyon-test");
}

TEST(CpuTest, TruncatesLongThreadNames) {
    std::string seen;
    std::thread worker([&] {
        EXPECT_TRUE(name_current_thread("a-name-longer-than-fifteen"));
        seen = current_thread_name();
    });
    worker.join();
    EXPECT_EQ(seen, "a-name-longer-t");
}

TEST(CpuTest, RejectsInvalidCpu) {
    std::thread worker([] {
        EXPECT_FALSE(pin_current_thread(-1));
        EXPECT_FALSE(pin_current_thread(CPU_SETSIZE));
    });
    worker.join();
}

TEST(CpuTest, PicksDistinctCpusOnDistinctCoresWhenPossible) {
    const std::vector<int> allowed = allowed_cpus();
    const std::vector<int> picked = pick_cpus(2);
    ASSERT_EQ(picked.size(), std::min<std::size_t>(2, allowed.size()));
    if (picked.size() < 2) {
        GTEST_SKIP() << "needs two CPUs";
    }
    EXPECT_NE(picked[0], picked[1]);

    std::set<std::pair<int, int>> cores;
    for (const int cpu : allowed) {
        if (auto core = core_of(cpu)) {
            cores.insert(*core);
        }
    }
    if (cores.size() >= 2) {
        EXPECT_NE(core_of(picked[0]), core_of(picked[1])) << "picked SMT siblings";
    }
}

TEST(CpuTest, SiblingPairSharesACore) {
    const auto pair = pick_sibling_cpus();
    if (!pair) {
        GTEST_SKIP() << "no core with two allowed CPUs";
    }
    EXPECT_NE(pair->first, pair->second);
    EXPECT_EQ(core_of(pair->first), core_of(pair->second));
}

}  // namespace
}  // namespace tachyon::test
