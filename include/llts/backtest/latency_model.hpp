#pragma once

// Phase 6: own-latency model for the microstructure backtester.
//
// Three one-way paths are modelled independently:
//   md     : exchange publishes a datagram           -> strategy sees it
//   order  : strategy hands an order to the transport -> order reaches the matching engine
//   exec   : exchange emits an execution report       -> strategy sees it
//
// Each path is a LatencyDistribution (constant / uniform / empirical quantile table) plus a
// constant wire component. Sampling is integer-only and driven by a seeded xorshift PRNG, so a
// given (input, config) pair is bit-identical across runs. Each path is FIFO (a TCP session or a
// multicast feed never reorders): arrival = max(previous arrival, send + sample).
//
// The empirical presets are the measured Apple M3 distributions from earlier phases
// (docs/phase3-learning-notes.md, docs/phase4-learning-notes.md), not invented numbers.

#include <array>
#include <cstddef>
#include <cstdint>

#include "llts/sim/exchange_simulator.hpp"

namespace llts::backtest {

enum class LatencyKind : uint8_t { CONSTANT = 0, UNIFORM = 1, EMPIRICAL = 2 };

// Piecewise-linear inverse CDF: points sorted by quantile (parts per million).
struct QuantilePoint {
    uint32_t q_ppm{0};
    uint64_t ns{0};
};

struct LatencyDistribution {
    static constexpr std::size_t kMaxPoints = 12;

    LatencyKind kind{LatencyKind::CONSTANT};
    uint64_t base_ns{0};  // constant component added to every sample (wire / propagation)
    uint64_t lo_ns{0};    // CONSTANT: value; UNIFORM: [lo, hi]
    uint64_t hi_ns{0};
    std::array<QuantilePoint, kMaxPoints> points{};
    std::size_t n_points{0};
    const char* name{"zero"};

    [[nodiscard]] static constexpr LatencyDistribution constant(uint64_t ns, const char* nm = "constant") noexcept {
        LatencyDistribution d{};
        d.kind = LatencyKind::CONSTANT;
        d.lo_ns = ns;
        d.hi_ns = ns;
        d.name = nm;
        return d;
    }

    [[nodiscard]] static constexpr LatencyDistribution uniform(uint64_t lo, uint64_t hi,
                                                               const char* nm = "uniform") noexcept {
        LatencyDistribution d{};
        d.kind = LatencyKind::UNIFORM;
        d.lo_ns = lo;
        d.hi_ns = hi < lo ? lo : hi;
        d.name = nm;
        return d;
    }

    template <std::size_t N>
    [[nodiscard]] static constexpr LatencyDistribution empirical(const QuantilePoint (&pts)[N], uint64_t base,
                                                                 const char* nm) noexcept {
        static_assert(N >= 2 && N <= kMaxPoints);
        LatencyDistribution d{};
        d.kind = LatencyKind::EMPIRICAL;
        d.base_ns = base;
        for (std::size_t i = 0; i < N; ++i) {
            d.points[i] = pts[i];
        }
        d.n_points = N;
        d.name = nm;
        return d;
    }

    [[nodiscard]] constexpr LatencyDistribution with_base(uint64_t base) const noexcept {
        LatencyDistribution d = *this;
        d.base_ns = base;
        return d;
    }

    [[nodiscard]] constexpr bool is_zero() const noexcept {
        return base_ns == 0 && kind == LatencyKind::CONSTANT && lo_ns == 0;
    }

    // Inverse-CDF sample from a uniform u in [0, 1'000'000).
    [[nodiscard]] constexpr uint64_t sample_from_ppm(uint32_t u) const noexcept {
        switch (kind) {
            case LatencyKind::CONSTANT:
                return base_ns + lo_ns;
            case LatencyKind::UNIFORM: {
                const uint64_t span = hi_ns - lo_ns;
                return base_ns + lo_ns + (span * u) / 1'000'000ULL;
            }
            case LatencyKind::EMPIRICAL: {
                if (n_points == 0) {
                    return base_ns;
                }
                if (u <= points[0].q_ppm) {
                    return base_ns + points[0].ns;
                }
                for (std::size_t i = 1; i < n_points; ++i) {
                    if (u <= points[i].q_ppm) {
                        const QuantilePoint a = points[i - 1];
                        const QuantilePoint b = points[i];
                        const uint64_t dq = b.q_ppm - a.q_ppm;
                        if (dq == 0) {
                            return base_ns + b.ns;
                        }
                        const uint64_t off = u - a.q_ppm;
                        // ns is monotone in q, so b.ns >= a.ns.
                        return base_ns + a.ns + ((b.ns - a.ns) * off) / dq;
                    }
                }
                return base_ns + points[n_points - 1].ns;
            }
        }
        return base_ns;
    }
};

// ---- presets measured on Apple M3 in earlier phases ------------------------------------------
namespace presets {

// Phase 4 open-loop md path, scheduled -> applied to book (10 min @ 509k msg/s):
//   P50 1.0 us / P99 29.6 us / P99.9 479 us (max 62 ms was a macOS scheduling outlier; capped).
inline constexpr QuantilePoint kPhase4MdOpenLoop[] = {
    {0, 417}, {500'000, 1'000}, {990'000, 29'600}, {999'000, 479'000}, {1'000'000, 600'000}};

// Phase 3 10-process node tick-to-trade (md-gw rx -> ord-gw tx), --spin mode:
//   P50 2.13 us / P99 0.60 ms / P99.9 3.9 ms.
inline constexpr QuantilePoint kPhase3T2tSpin[] = {
    {0, 1'500}, {500'000, 2'130}, {990'000, 600'000}, {999'000, 3'900'000}, {1'000'000, 4'700'000}};

// Phase 3 10-process node tick-to-trade, default (idle-sleep) mode:
//   P50 44.0 us / P99 84.5 us / P99.9 94 us / max 118 us.
inline constexpr QuantilePoint kPhase3T2tDefault[] = {
    {0, 20'000}, {500'000, 44'000}, {990'000, 84'500}, {999'000, 94'000}, {1'000'000, 118'000}};

// Phase 4 POSIX UDP loopback one-way: P50 10.0 us / P99 16.2 us / P99.9 25.0 us.
inline constexpr QuantilePoint kPhase4PosixLoopback[] = {
    {0, 8'000}, {500'000, 10'000}, {990'000, 16'200}, {999'000, 25'000}, {1'000'000, 40'000}};

[[nodiscard]] constexpr LatencyDistribution zero() noexcept { return LatencyDistribution::constant(0, "zero"); }
[[nodiscard]] constexpr LatencyDistribution md_phase4_open_loop(uint64_t wire_ns = 0) noexcept {
    return LatencyDistribution::empirical(kPhase4MdOpenLoop, wire_ns, "phase4-md-open-loop");
}
[[nodiscard]] constexpr LatencyDistribution t2t_phase3_spin(uint64_t wire_ns = 0) noexcept {
    return LatencyDistribution::empirical(kPhase3T2tSpin, wire_ns, "phase3-t2t-spin");
}
[[nodiscard]] constexpr LatencyDistribution t2t_phase3_default(uint64_t wire_ns = 0) noexcept {
    return LatencyDistribution::empirical(kPhase3T2tDefault, wire_ns, "phase3-t2t-default");
}
[[nodiscard]] constexpr LatencyDistribution posix_loopback(uint64_t wire_ns = 0) noexcept {
    return LatencyDistribution::empirical(kPhase4PosixLoopback, wire_ns, "phase4-posix-loopback");
}

}  // namespace presets

struct LatencyConfig {
    LatencyDistribution md{presets::zero()};
    LatencyDistribution order{presets::zero()};
    LatencyDistribution exec{presets::zero()};
    uint64_t seed{0x6A7E'1A7E'5EEDULL};
};

// One FIFO path: sample, then never deliver before the previous message on the same path.
class LatencyPath {
public:
    void reset(const LatencyDistribution& d, uint64_t seed) noexcept {
        dist_ = d;
        rng_ = sim::FastPrng(seed == 0 ? 0x9E37'79B9'7F4A'7C15ULL : seed);
        last_arrival_ = 0;
        samples_ = 0;
        sum_ns_ = 0;
        max_ns_ = 0;
    }

    [[nodiscard]] uint64_t arrival(uint64_t send_ns) noexcept {
        uint64_t lat = dist_.lo_ns + dist_.base_ns;
        if (dist_.kind != LatencyKind::CONSTANT) {
            lat = dist_.sample_from_ppm(static_cast<uint32_t>(rng_.uniform(1'000'000)));
        }
        ++samples_;
        sum_ns_ += lat;
        max_ns_ = lat > max_ns_ ? lat : max_ns_;
        uint64_t t = send_ns + lat;
        if (t < last_arrival_) {
            t = last_arrival_;  // FIFO: head-of-line blocking behind the previous message
        }
        last_arrival_ = t;
        return t;
    }

    [[nodiscard]] const LatencyDistribution& dist() const noexcept { return dist_; }
    [[nodiscard]] uint64_t samples() const noexcept { return samples_; }
    [[nodiscard]] uint64_t mean_ns() const noexcept { return samples_ == 0 ? 0 : sum_ns_ / samples_; }
    [[nodiscard]] uint64_t max_ns() const noexcept { return max_ns_; }

private:
    LatencyDistribution dist_{};
    sim::FastPrng rng_{1};
    uint64_t last_arrival_{0};
    uint64_t samples_{0};
    uint64_t sum_ns_{0};
    uint64_t max_ns_{0};
};

}  // namespace llts::backtest
