#pragma once

// A latency histogram for benchmarks and load tools: HdrHistogram-style
// log-linear buckets, fixed memory, bounded relative error.
//
// Why not one bucket per nanosecond (what the benchmarks used before):
// that is exact but needs a counter per ns of range, so it either covers a
// short range (1 ms = 8 MB of counters) and lumps everything above into an
// overflow bucket, or gets huge. Tails are exactly where the interesting
// values are, so they must not be clipped.
//
// Layout. Values 0..255 get a bucket each (exact). Above that, every power
// of two [2^k, 2^(k+1)) is split into 128 equal sub-buckets, so a bucket's
// width is at most 1/128 of its lowest value: any reported value is within
// +0.78% of the true one. Range [0, 2^40) ns, about 18 minutes, in 4352
// counters (34 KiB), allocated once by the constructor; record() never
// allocates and is a few instructions (bit_width, shift, add).
//
// Percentiles follow HdrHistogram's convention: the value at rank
// ceil(p * count) is reported as the highest value its bucket can hold
// (capped at the exact max), so a percentile is never below the true one
// and at most 1/128 above it. min, max, count and the mean are exact.

#include <algorithm>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <vector>

namespace tachyon::bench {

class LatencyHistogram {
public:
    // 2^8 sub-buckets per power of two below the exact range, of which the
    // upper 128 are distinct: relative bucket width <= 1/128.
    static constexpr unsigned kSubBucketBits = 8;
    static constexpr std::uint64_t kSubBuckets = std::uint64_t{1} << kSubBucketBits;
    static constexpr std::uint64_t kHalfSubBuckets = kSubBuckets / 2;
    // Values at or above 2^kMaxBits are clamped into the last bucket (and
    // counted in saturated()); max() still reports them exactly.
    static constexpr unsigned kMaxBits = 40;
    static constexpr std::uint64_t kMaxTrackable = (std::uint64_t{1} << kMaxBits) - 1;
    static constexpr std::size_t kBucketCount =
        kSubBuckets + (kMaxBits - kSubBucketBits) * kHalfSubBuckets;
    static constexpr double kMaxRelativeError = 1.0 / static_cast<double>(kHalfSubBuckets);

    LatencyHistogram() : counts_(kBucketCount, 0) {}

    void record(std::uint64_t value) noexcept {
        if (value > kMaxTrackable) {
            ++saturated_;
        }
        ++counts_[index_of(std::min(value, kMaxTrackable))];
        ++count_;
        sum_ += value;
        min_ = std::min(min_, value);
        max_ = std::max(max_, value);
    }

    // Adds another histogram's samples to this one.
    void merge(const LatencyHistogram& other) noexcept {
        for (std::size_t i = 0; i < kBucketCount; ++i) {
            counts_[i] += other.counts_[i];
        }
        count_ += other.count_;
        sum_ += other.sum_;
        saturated_ += other.saturated_;
        min_ = std::min(min_, other.min_);
        max_ = std::max(max_, other.max_);
    }

    void reset() noexcept {
        std::fill(counts_.begin(), counts_.end(), 0);
        count_ = 0;
        sum_ = 0;
        saturated_ = 0;
        min_ = std::numeric_limits<std::uint64_t>::max();
        max_ = 0;
    }

    // The sample rank a percentile refers to: ceil(p * count), at least 1.
    [[nodiscard]] static std::uint64_t rank_of(double p, std::uint64_t count) noexcept {
        const double scaled = std::ceil(p * static_cast<double>(count));
        auto rank = static_cast<std::uint64_t>(std::max(scaled, 1.0));
        return std::min(rank, count);
    }

    // p in [0, 1]. 0 for an empty histogram.
    [[nodiscard]] std::uint64_t percentile(double p) const noexcept {
        if (count_ == 0) {
            return 0;
        }
        const std::uint64_t rank = rank_of(p, count_);
        if (rank == count_) {
            return max_;  // the top rank is the max, known exactly
        }
        std::uint64_t seen = 0;
        for (std::size_t i = 0; i < kBucketCount; ++i) {
            seen += counts_[i];
            if (seen >= rank) {
                return std::min(highest_equivalent(i), max_);
            }
        }
        return max_;
    }

    [[nodiscard]] std::uint64_t p50() const noexcept { return percentile(0.50); }
    [[nodiscard]] std::uint64_t p90() const noexcept { return percentile(0.90); }
    [[nodiscard]] std::uint64_t p99() const noexcept { return percentile(0.99); }
    [[nodiscard]] std::uint64_t p999() const noexcept { return percentile(0.999); }
    [[nodiscard]] std::uint64_t p9999() const noexcept { return percentile(0.9999); }

    [[nodiscard]] std::uint64_t count() const noexcept { return count_; }
    [[nodiscard]] std::uint64_t min() const noexcept { return count_ == 0 ? 0 : min_; }
    [[nodiscard]] std::uint64_t max() const noexcept { return max_; }
    [[nodiscard]] double mean() const noexcept {
        return count_ == 0 ? 0.0 : static_cast<double>(sum_) / static_cast<double>(count_);
    }
    // Samples at or above 2^kMaxBits (clamped into the last bucket).
    [[nodiscard]] std::uint64_t saturated() const noexcept { return saturated_; }

    // Bucket mapping, public for the tests.
    [[nodiscard]] static constexpr std::size_t index_of(std::uint64_t value) noexcept {
        if (value < kSubBuckets) {
            return static_cast<std::size_t>(value);
        }
        // Keep the top kSubBucketBits bits: the shift is the bucket's
        // power-of-two group (1 for [256, 512), ...), and the kept bits are
        // in [128, 256), the sub-bucket within the group's upper half.
        const unsigned shift = static_cast<unsigned>(std::bit_width(value)) - kSubBucketBits;
        const std::uint64_t sub = value >> shift;
        return static_cast<std::size_t>(kSubBuckets + (shift - 1) * kHalfSubBuckets +
                                        (sub - kHalfSubBuckets));
    }

    // The largest value that maps to bucket `index`.
    [[nodiscard]] static constexpr std::uint64_t highest_equivalent(std::size_t index) noexcept {
        if (index < kSubBuckets) {
            return index;
        }
        const std::size_t above = index - kSubBuckets;
        const std::uint64_t shift = above / kHalfSubBuckets + 1;
        const std::uint64_t sub = above % kHalfSubBuckets + kHalfSubBuckets;
        return ((sub + 1) << shift) - 1;
    }

private:
    std::vector<std::uint64_t> counts_;
    std::uint64_t count_ = 0;
    std::uint64_t sum_ = 0;
    std::uint64_t saturated_ = 0;
    std::uint64_t min_ = std::numeric_limits<std::uint64_t>::max();
    std::uint64_t max_ = 0;
};

}  // namespace tachyon::bench
