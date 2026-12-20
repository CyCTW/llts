#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>

#include "llts/common/platform.hpp"

namespace llts::telemetry {

struct LatencySummary {
    uint64_t count{0};
    uint64_t min_ns{0};
    uint64_t p50_ns{0};
    uint64_t p90_ns{0};
    uint64_t p99_ns{0};
    uint64_t p999_ns{0};
    uint64_t p9999_ns{0};
    uint64_t max_ns{0};
    double mean_ns{0.0};
};

// Pre-allocated zero-allocation HDR-style logarithmic-linear histogram.
// - Exact 1-unit resolution for [0, 255].
// - 128 linear sub-buckets per octave above 255 (< 0.8% relative error)
//   up to ~550 seconds (2^39 ns).
class LatencyHistogram {
public:
    static constexpr std::size_t kLinearBuckets = 256;
    static constexpr std::size_t kSubBucketHalf = 128;
    static constexpr std::size_t kMaxOctaves = 32;
    static constexpr std::size_t kTotalBuckets =
        kLinearBuckets + kMaxOctaves * kSubBucketHalf;

    LatencyHistogram() noexcept { reset(); }

    void reset() noexcept {
        buckets_.fill(0);
        count_ = 0;
        min_ = std::numeric_limits<uint64_t>::max();
        max_ = 0;
        sum_ = 0;
    }

    LLTS_FORCE_INLINE void record(uint64_t value_ns) noexcept {
        const std::size_t idx = value_to_index(value_ns);
        ++buckets_[idx];
        ++count_;
        if (value_ns < min_) {
            min_ = value_ns;
        }
        if (value_ns > max_) {
            max_ = value_ns;
        }
        sum_ += static_cast<unsigned __int128>(value_ns);
    }

    void merge_from(const LatencyHistogram& other) noexcept {
        if (other.count_ == 0) {
            return;
        }
        for (std::size_t i = 0; i < kTotalBuckets; ++i) {
            buckets_[i] += other.buckets_[i];
        }
        count_ += other.count_;
        if (other.min_ < min_) {
            min_ = other.min_;
        }
        if (other.max_ > max_) {
            max_ = other.max_;
        }
        sum_ += other.sum_;
    }

    [[nodiscard]] uint64_t count() const noexcept { return count_; }
    [[nodiscard]] uint64_t min_ns() const noexcept { return count_ == 0 ? 0 : min_; }
    [[nodiscard]] uint64_t max_ns() const noexcept { return count_ == 0 ? 0 : max_; }

    [[nodiscard]] double mean_ns() const noexcept {
        if (count_ == 0) {
            return 0.0;
        }
        return static_cast<double>(sum_) / static_cast<double>(count_);
    }

    // p in [0.0, 100.0] (e.g. 50.0, 90.0, 99.0, 99.9, 99.99).
    [[nodiscard]] uint64_t percentile(double p) const noexcept {
        if (count_ == 0) {
            return 0;
        }
        if (p <= 0.0) {
            return min_;
        }
        if (p >= 100.0) {
            return max_;
        }
        const double rank_f = std::ceil((p / 100.0) * static_cast<double>(count_));
        const uint64_t target = std::max<uint64_t>(1ULL, static_cast<uint64_t>(rank_f));
        uint64_t cumulative = 0;
        for (std::size_t i = 0; i < kTotalBuckets; ++i) {
            cumulative += buckets_[i];
            if (cumulative >= target) {
                const uint64_t est = index_to_upper_value(i);
                return std::clamp(est, min_, max_);
            }
        }
        return max_;
    }

    [[nodiscard]] LatencySummary summary() const noexcept {
        return LatencySummary{
            .count = count_,
            .min_ns = min_ns(),
            .p50_ns = percentile(50.0),
            .p90_ns = percentile(90.0),
            .p99_ns = percentile(99.0),
            .p999_ns = percentile(99.9),
            .p9999_ns = percentile(99.99),
            .max_ns = max_ns(),
            .mean_ns = mean_ns(),
        };
    }

    [[nodiscard]] static constexpr std::size_t value_to_index(uint64_t v) noexcept {
        if (v < kLinearBuckets) {
            return static_cast<std::size_t>(v);
        }
        const unsigned msb = 63U - static_cast<unsigned>(std::countl_zero(v));
        const std::size_t octave = static_cast<std::size_t>(msb - 7U);  // >= 1
        if (LLTS_UNLIKELY(octave > kMaxOctaves)) {
            return kTotalBuckets - 1;
        }
        const std::size_t sub = static_cast<std::size_t>((v >> octave) - kSubBucketHalf);
        return kLinearBuckets + (octave - 1) * kSubBucketHalf + sub;
    }

    [[nodiscard]] static constexpr uint64_t index_to_upper_value(std::size_t idx) noexcept {
        if (idx < kLinearBuckets) {
            return static_cast<uint64_t>(idx);
        }
        const std::size_t rel = idx - kLinearBuckets;
        const std::size_t octave = 1U + (rel / kSubBucketHalf);
        const std::size_t sub = rel % kSubBucketHalf;
        const uint64_t upper_excl = (static_cast<uint64_t>(kSubBucketHalf + sub + 1U)) << octave;
        return upper_excl - 1ULL;
    }

private:
    std::array<uint64_t, kTotalBuckets> buckets_{};
    uint64_t count_{0};
    uint64_t min_{std::numeric_limits<uint64_t>::max()};
    uint64_t max_{0};
    unsigned __int128 sum_{0};
};

}  // namespace llts::telemetry
