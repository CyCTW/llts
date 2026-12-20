#pragma once

// Phase 4 open-loop load generation (Coordinated-Omission-free measurement).
//
// A closed-loop driver ("send 1, wait for the reply, send the next") stops sending while the
// system under test is stalled, so the stall shows up as ONE slow sample instead of the
// thousands of events that would have queued behind it in a real market (Gil Tene's
// "Coordinated Omission"). Here every event has a precomputed *scheduled* time that never
// depends on how fast the system answers, and latency is measured from that scheduled time:
//
//      latency_i = completion_i - scheduled_i          (queueing delay included)
//      service_i = completion_i - actual_start_i       (what a closed loop would report)
//
// Schedules are deterministic functions of (pattern, rate, seed): the same config always
// produces the same timestamps, so runs are comparable and replayable.
//
// Zero allocation after construction; usable on a measured path.

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/telemetry/latency_histogram.hpp"

namespace llts::loadgen {

enum class ArrivalPattern : uint8_t {
    FIXED_RATE = 0,    // t_i = start + i * 1e9 / rate (integer math, no drift)
    POISSON = 1,       // exponential inter-arrival times with mean 1e9 / rate
    SPARSE_BURST = 2,  // bursts of `burst_size` events `intra_burst_ns` apart, every `burst_gap_ns`
};

[[nodiscard]] constexpr const char* pattern_name(ArrivalPattern p) noexcept {
    switch (p) {
        case ArrivalPattern::FIXED_RATE:
            return "fixed";
        case ArrivalPattern::POISSON:
            return "poisson";
        case ArrivalPattern::SPARSE_BURST:
            return "sparse-burst";
    }
    return "?";
}

struct ScheduleConfig {
    ArrivalPattern pattern{ArrivalPattern::FIXED_RATE};
    uint64_t rate_per_sec{100'000};  // FIXED_RATE / POISSON
    uint64_t start_ns{0};
    uint64_t seed{0x5EED'0000'0004ULL};
    uint32_t burst_size{20};               // SPARSE_BURST
    uint64_t burst_gap_ns{50'000'000};     // SPARSE_BURST: burst start to burst start
    uint64_t intra_burst_ns{0};            // SPARSE_BURST: 0 = all events of a burst due at once
};

// SplitMix64: tiny, fast, statistically solid, fully deterministic.
class SplitMix64 {
public:
    explicit constexpr SplitMix64(uint64_t seed) noexcept : s_(seed) {}
    constexpr uint64_t next() noexcept {
        uint64_t z = (s_ += 0x9E3779B97F4A7C15ULL);
        z = (z ^ (z >> 30U)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27U)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31U);
    }
    // Uniform in (0, 1]: never 0, so -log(u) is finite.
    double next_unit_open0() noexcept {
        return (static_cast<double>(next() >> 11U) + 1.0) * (1.0 / 9007199254740992.0);
    }

private:
    uint64_t s_;
};

class OpenLoopSchedule {
public:
    explicit OpenLoopSchedule(ScheduleConfig cfg) noexcept : cfg_(cfg), rng_(cfg.seed) {
        if (cfg_.rate_per_sec == 0) {
            cfg_.rate_per_sec = 1;
        }
        if (cfg_.burst_size == 0) {
            cfg_.burst_size = 1;
        }
        poisson_t_ = static_cast<double>(cfg_.start_ns);
    }

    // Scheduled time of the next event (monotonically non-decreasing).
    [[nodiscard]] uint64_t next() noexcept {
        const uint64_t i = index_++;
        switch (cfg_.pattern) {
            case ArrivalPattern::FIXED_RATE:
                return cfg_.start_ns + static_cast<uint64_t>((static_cast<unsigned __int128>(i) * 1'000'000'000ULL) /
                                                             cfg_.rate_per_sec);
            case ArrivalPattern::POISSON: {
                if (i == 0) {
                    return cfg_.start_ns;
                }
                const double mean_ns = 1e9 / static_cast<double>(cfg_.rate_per_sec);
                poisson_t_ += -std::log(rng_.next_unit_open0()) * mean_ns;
                return static_cast<uint64_t>(poisson_t_);
            }
            case ArrivalPattern::SPARSE_BURST: {
                const uint64_t b = i / cfg_.burst_size;
                const uint64_t k = i % cfg_.burst_size;
                return cfg_.start_ns + b * cfg_.burst_gap_ns + k * cfg_.intra_burst_ns;
            }
        }
        return cfg_.start_ns;
    }

    // True when the event that next() will return is the first of a sparse burst.
    [[nodiscard]] bool next_is_burst_head() const noexcept {
        return cfg_.pattern == ArrivalPattern::SPARSE_BURST && (index_ % cfg_.burst_size) == 0;
    }

    [[nodiscard]] uint64_t index() const noexcept { return index_; }
    [[nodiscard]] const ScheduleConfig& config() const noexcept { return cfg_; }

private:
    ScheduleConfig cfg_;
    SplitMix64 rng_;
    uint64_t index_{0};
    double poisson_t_{0.0};
};

// HdrHistogram's recordValueWithExpectedInterval: back-fill the samples a closed-loop driver
// silently skipped while one request took `value_ns` with requests due every
// `expected_interval_ns`. Used to show what a closed-loop measurement *should* have reported.
inline void record_with_expected_interval(telemetry::LatencyHistogram& h, uint64_t value_ns,
                                          uint64_t expected_interval_ns) noexcept {
    h.record(value_ns);
    if (expected_interval_ns == 0 || value_ns <= expected_interval_ns) {
        return;
    }
    for (uint64_t missing = value_ns - expected_interval_ns; missing >= expected_interval_ns;
         missing -= expected_interval_ns) {
        h.record(missing);
    }
}

struct OpenLoopStats {
    uint64_t events{0};
    uint64_t late_starts{0};      // events whose actual start was after their scheduled time
    uint64_t max_start_lag_ns{0}; // worst (actual_start - scheduled)
    uint64_t first_sched_ns{0};
    uint64_t last_sched_ns{0};
    uint64_t end_ns{0};
};

// Single-threaded open-loop driver: the generator and the system under test share one thread
// (the classic single-server queue). While event i is being processed, events i+1.. keep their
// scheduled times; when processing finishes late, the next event starts immediately and its
// queueing delay is charged to it.
//
//   wait_until(t)       : called while now < t (spin, sleep, dry_run warming, ...)
//   fire(i, sched_ns)   : process event i
//   on_done(i, sched_ns, start_ns, end_ns) : optional per-event hook
template <typename ClockT, typename WaitFn, typename FireFn, typename DoneFn>
OpenLoopStats run_open_loop(OpenLoopSchedule& sched, uint64_t count, const ClockT& clock, WaitFn&& wait_until,
                            FireFn&& fire, telemetry::LatencyHistogram& latency,
                            telemetry::LatencyHistogram* service, DoneFn&& on_done) noexcept {
    OpenLoopStats st{};
    for (uint64_t i = 0; i < count; ++i) {
        const uint64_t s = sched.next();
        if (i == 0) {
            st.first_sched_ns = s;
        }
        st.last_sched_ns = s;
        uint64_t now = clock.now_ns();
        while (now < s) {
            wait_until(s);
            now = clock.now_ns();
        }
        const uint64_t start = now;
        if (start > s) {
            ++st.late_starts;
            if (start - s > st.max_start_lag_ns) {
                st.max_start_lag_ns = start - s;
            }
        }
        fire(i, s);
        const uint64_t end = clock.now_ns();
        latency.record(end - s);
        if (service != nullptr) {
            service->record(end - start);
        }
        on_done(i, s, start, end);
        st.end_ns = end;
        ++st.events;
    }
    return st;
}

template <typename ClockT, typename WaitFn, typename FireFn>
OpenLoopStats run_open_loop(OpenLoopSchedule& sched, uint64_t count, const ClockT& clock, WaitFn&& wait_until,
                            FireFn&& fire, telemetry::LatencyHistogram& latency,
                            telemetry::LatencyHistogram* service = nullptr) noexcept {
    return run_open_loop(sched, count, clock, wait_until, fire, latency, service,
                         [](uint64_t, uint64_t, uint64_t, uint64_t) noexcept {});
}

// HdrHistogram-style percentile distribution ("Value Percentile TotalCount 1/(1-Percentile)"),
// at the usual halving ticks 0, 50, 75, 87.5, 93.75, ... up to the max.
inline void print_hdr_distribution(std::FILE* out, const telemetry::LatencyHistogram& h, const char* title,
                                   int ticks_per_half = 2) noexcept {
    std::fprintf(out, "  # %s  (count=%llu, mean=%.1f ns, max=%llu ns)\n", title,
                 static_cast<unsigned long long>(h.count()), h.mean_ns(),
                 static_cast<unsigned long long>(h.max_ns()));
    std::fprintf(out, "  %12s %14s %12s %14s\n", "Value(ns)", "Percentile", "TotalCount", "1/(1-Pct)");
    if (h.count() == 0) {
        return;
    }
    const auto n = static_cast<double>(h.count());
    double remaining = 1.0;
    for (int half = 0; half < 40; ++half) {
        for (int t = 0; t < ticks_per_half; ++t) {
            const double frac = 1.0 - remaining * (1.0 - static_cast<double>(t) / static_cast<double>(ticks_per_half));
            const double pct = frac * 100.0;
            const auto total = static_cast<unsigned long long>(std::ceil(frac * n));
            const double inv = frac < 1.0 ? 1.0 / (1.0 - frac) : 0.0;
            std::fprintf(out, "  %12llu %14.6f %12llu %14.2f\n",
                         static_cast<unsigned long long>(h.percentile(pct)), frac, total, inv);
            if (total >= h.count()) {
                std::fprintf(out, "  %12llu %14.6f %12llu %14s\n", static_cast<unsigned long long>(h.max_ns()),
                             1.0, static_cast<unsigned long long>(h.count()), "inf");
                return;
            }
        }
        remaining *= 0.5;
    }
    std::fprintf(out, "  %12llu %14.6f %12llu %14s\n", static_cast<unsigned long long>(h.max_ns()), 1.0,
                 static_cast<unsigned long long>(h.count()), "inf");
}

}  // namespace llts::loadgen
