// LatencyHistogram against exact percentiles computed by sorting.

#include "bench_support/latency_histogram.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdint>
#include <random>
#include <vector>

namespace tachyon::bench {
namespace {

constexpr double kPercentiles[] = {0.0, 0.01, 0.25, 0.5, 0.9, 0.99, 0.999, 0.9999, 1.0};

std::uint64_t exact_percentile(const std::vector<std::uint64_t>& sorted, double p) {
    const std::uint64_t rank = LatencyHistogram::rank_of(p, sorted.size());
    return sorted[rank - 1];
}

// Every percentile is in [exact, exact * (1 + 1/128)], and the exact
// statistics are exact.
void expect_matches(std::vector<std::uint64_t> values) {
    LatencyHistogram histogram;
    for (const std::uint64_t v : values) {
        histogram.record(v);
    }
    std::sort(values.begin(), values.end());
    ASSERT_EQ(histogram.count(), values.size());
    EXPECT_EQ(histogram.min(), values.front());
    EXPECT_EQ(histogram.max(), values.back());
    for (const double p : kPercentiles) {
        SCOPED_TRACE(p);
        const std::uint64_t exact = exact_percentile(values, p);
        const std::uint64_t got = histogram.percentile(p);
        EXPECT_GE(got, exact);
        EXPECT_LE(static_cast<double>(got),
                  static_cast<double>(exact) * (1.0 + LatencyHistogram::kMaxRelativeError));
    }
}

TEST(LatencyHistogram, UniformValues) {
    std::mt19937_64 rng(1);
    std::uniform_int_distribution<std::uint64_t> dist(0, 2'000'000);
    std::vector<std::uint64_t> values(200'000);
    for (std::uint64_t& v : values) {
        v = dist(rng);
    }
    expect_matches(values);
}

TEST(LatencyHistogram, LogNormalValues) {
    std::mt19937_64 rng(2);
    std::lognormal_distribution<double> dist(6.0, 1.5);  // median ~400 ns, long tail
    std::vector<std::uint64_t> values(200'000);
    for (std::uint64_t& v : values) {
        v = static_cast<std::uint64_t>(dist(rng));
    }
    expect_matches(values);
}

TEST(LatencyHistogram, FastPathWithRareMillisecondSpikes) {
    std::mt19937_64 rng(3);
    std::uniform_int_distribution<std::uint64_t> fast(250, 400);
    std::uniform_int_distribution<std::uint64_t> spike(1'000'000, 5'000'000);
    std::uniform_int_distribution<int> which(0, 999);
    std::vector<std::uint64_t> values(300'000);
    for (std::uint64_t& v : values) {
        v = which(rng) == 0 ? spike(rng) : fast(rng);
    }
    expect_matches(values);
}

TEST(LatencyHistogram, SmallValuesAreExact) {
    LatencyHistogram histogram;
    for (std::uint64_t v = 0; v < 256; ++v) {
        histogram.record(v);
        EXPECT_EQ(LatencyHistogram::highest_equivalent(LatencyHistogram::index_of(v)), v);
    }
    EXPECT_EQ(histogram.p50(), 127U);
    EXPECT_EQ(histogram.max(), 255U);
}

TEST(LatencyHistogram, BucketsTileTheRangeWithBoundedWidth) {
    // Every bucket's lowest value is one past the previous bucket's highest,
    // and no bucket is wider than 1/128 of its lowest value.
    std::uint64_t next_low = 0;
    for (std::size_t i = 0; i < LatencyHistogram::kBucketCount; ++i) {
        SCOPED_TRACE(i);
        const std::uint64_t high = LatencyHistogram::highest_equivalent(i);
        ASSERT_EQ(LatencyHistogram::index_of(next_low), i);
        ASSERT_EQ(LatencyHistogram::index_of(high), i);
        if (next_low >= 256) {
            ASSERT_LE(static_cast<double>(high - next_low),
                      static_cast<double>(next_low) * LatencyHistogram::kMaxRelativeError);
        }
        next_low = high + 1;
    }
    EXPECT_EQ(next_low - 1, LatencyHistogram::kMaxTrackable);
}

TEST(LatencyHistogram, ConstantValue) {
    LatencyHistogram histogram;
    for (int i = 0; i < 1000; ++i) {
        histogram.record(123'456);
    }
    // Capped at the exact max, so a single repeated value is reported exactly.
    EXPECT_EQ(histogram.p50(), 123'456U);
    EXPECT_EQ(histogram.p9999(), 123'456U);
    EXPECT_DOUBLE_EQ(histogram.mean(), 123'456.0);
}

TEST(LatencyHistogram, EmptyAndSingle) {
    LatencyHistogram histogram;
    EXPECT_EQ(histogram.p50(), 0U);
    EXPECT_EQ(histogram.min(), 0U);
    EXPECT_EQ(histogram.max(), 0U);
    EXPECT_EQ(histogram.mean(), 0.0);
    histogram.record(1'000);
    EXPECT_EQ(histogram.p50(), 1'000U);
    EXPECT_EQ(histogram.percentile(0.0), 1'000U);
    EXPECT_EQ(histogram.percentile(1.0), 1'000U);
}

TEST(LatencyHistogram, SaturatedValuesAreCountedAndMaxIsExact) {
    LatencyHistogram histogram;
    histogram.record(10);
    histogram.record(std::uint64_t{1} << 50);
    EXPECT_EQ(histogram.saturated(), 1U);
    EXPECT_EQ(histogram.max(), std::uint64_t{1} << 50);
    EXPECT_EQ(histogram.percentile(1.0), std::uint64_t{1} << 50);
}

TEST(LatencyHistogram, MergeEqualsTheHistogramOfTheUnion) {
    std::mt19937_64 rng(4);
    std::lognormal_distribution<double> dist(7.0, 2.0);
    LatencyHistogram a;
    LatencyHistogram b;
    LatencyHistogram both;
    for (int i = 0; i < 100'000; ++i) {
        const auto v = static_cast<std::uint64_t>(dist(rng));
        (i % 3 == 0 ? a : b).record(v);
        both.record(v);
    }
    a.merge(b);
    EXPECT_EQ(a.count(), both.count());
    EXPECT_EQ(a.min(), both.min());
    EXPECT_EQ(a.max(), both.max());
    EXPECT_DOUBLE_EQ(a.mean(), both.mean());
    for (const double p : kPercentiles) {
        EXPECT_EQ(a.percentile(p), both.percentile(p)) << p;
    }
}

TEST(LatencyHistogram, ResetEmptiesIt) {
    LatencyHistogram histogram;
    histogram.record(5'000);
    histogram.reset();
    EXPECT_EQ(histogram.count(), 0U);
    EXPECT_EQ(histogram.max(), 0U);
    histogram.record(7);
    EXPECT_EQ(histogram.min(), 7U);
    EXPECT_EQ(histogram.p50(), 7U);
}

}  // namespace
}  // namespace tachyon::bench
