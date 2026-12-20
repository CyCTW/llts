#include "tests/test_framework.hpp"

#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/loadgen/open_loop.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/telemetry/latency_histogram.hpp"

using namespace llts;
using loadgen::ArrivalPattern;
using loadgen::OpenLoopSchedule;
using loadgen::ScheduleConfig;
using telemetry::LatencyHistogram;

LLTS_TEST(FixedRateScheduleIsExactAndDriftFree) {
    OpenLoopSchedule s(ScheduleConfig{.pattern = ArrivalPattern::FIXED_RATE, .rate_per_sec = 1'000'000,
                                      .start_ns = 5'000});
    for (uint64_t i = 0; i < 100'000; ++i) {
        LLTS_REQUIRE(s.next() == 5'000 + i * 1'000);
    }
    // 3 events/s: the interval is not an integer number of ns; integer math must not drift.
    OpenLoopSchedule t(ScheduleConfig{.pattern = ArrivalPattern::FIXED_RATE, .rate_per_sec = 3, .start_ns = 0});
    LLTS_EXPECT_EQ(t.next(), 0ULL);
    LLTS_EXPECT_EQ(t.next(), 333'333'333ULL);
    LLTS_EXPECT_EQ(t.next(), 666'666'666ULL);
    LLTS_EXPECT_EQ(t.next(), 1'000'000'000ULL);
    // 3M events later still exact
    OpenLoopSchedule u(ScheduleConfig{.pattern = ArrivalPattern::FIXED_RATE, .rate_per_sec = 3, .start_ns = 0});
    uint64_t last = 0;
    for (int i = 0; i <= 3'000'000; ++i) {
        last = u.next();
    }
    LLTS_EXPECT_EQ(last, 1'000'000ULL * 1'000'000'000ULL);
}

LLTS_TEST(PoissonScheduleDeterministicWithCorrectRate) {
    const ScheduleConfig cfg{.pattern = ArrivalPattern::POISSON, .rate_per_sec = 100'000, .start_ns = 0, .seed = 42};
    OpenLoopSchedule a(cfg);
    OpenLoopSchedule b(cfg);
    ScheduleConfig cfg2 = cfg;
    cfg2.seed = 43;
    OpenLoopSchedule c(cfg2);
    constexpr int kN = 400'000;
    uint64_t prev = 0;
    double sum = 0.0;
    double sum_sq = 0.0;
    bool differs = false;
    for (int i = 0; i < kN; ++i) {
        const uint64_t ta = a.next();
        const uint64_t tb = b.next();
        const uint64_t tc = c.next();
        LLTS_REQUIRE(ta == tb);  // same seed -> same schedule
        differs = differs || (ta != tc);
        LLTS_REQUIRE(ta >= prev);  // monotone
        if (i > 0) {
            const auto gap = static_cast<double>(ta - prev);
            sum += gap;
            sum_sq += gap * gap;
        }
        prev = ta;
    }
    LLTS_EXPECT_TRUE(differs);
    const double n = kN - 1;
    const double mean = sum / n;
    const double sd = std::sqrt(sum_sq / n - mean * mean);
    std::printf("  poisson: mean gap %.1f ns (expect 10000), cv %.4f (expect 1)\n", mean, sd / mean);
    LLTS_EXPECT_LT(std::fabs(mean - 10'000.0), 100.0);  // within 1%
    LLTS_EXPECT_LT(std::fabs(sd / mean - 1.0), 0.02);   // exponential: cv == 1
}

LLTS_TEST(SparseBurstScheduleStructure) {
    OpenLoopSchedule s(ScheduleConfig{.pattern = ArrivalPattern::SPARSE_BURST, .start_ns = 1'000, .burst_size = 20,
                                      .burst_gap_ns = 50'000'000, .intra_burst_ns = 500});
    for (uint64_t b = 0; b < 50; ++b) {
        for (uint64_t k = 0; k < 20; ++k) {
            LLTS_REQUIRE(s.next_is_burst_head() == (k == 0));
            LLTS_REQUIRE(s.next() == 1'000 + b * 50'000'000 + k * 500);
        }
    }
}

namespace {

// Simulated single-server system: each event costs `service_ns`, except event `stall_at`
// which stalls for `stall_ns`. Returns open-loop (latency) and closed-loop (service) views.
struct CoRun {
    std::unique_ptr<LatencyHistogram> open = std::make_unique<LatencyHistogram>();
    std::unique_ptr<LatencyHistogram> service = std::make_unique<LatencyHistogram>();
    loadgen::OpenLoopStats st{};
};

CoRun simulate(uint64_t n, uint64_t rate, uint64_t service_ns, uint64_t stall_at, uint64_t stall_ns) {
    CoRun r;
    common::SimulatedClock clock(0);
    OpenLoopSchedule s(ScheduleConfig{.pattern = ArrivalPattern::FIXED_RATE, .rate_per_sec = rate, .start_ns = 0});
    r.st = loadgen::run_open_loop(
        s, n, clock, [&](uint64_t t) noexcept { clock.set_ns(t); },
        [&](uint64_t i, uint64_t) noexcept { clock.advance_ns(i == stall_at ? stall_ns : service_ns); }, *r.open,
        r.service.get());
    return r;
}

uint64_t count_above(const LatencyHistogram& h, uint64_t thr_ns, uint64_t total) {
    // count of samples > thr = total - rank(thr)
    uint64_t lo = 0;
    uint64_t hi = total;
    // binary search on percentile rank using percentile(): find the smallest k with value > thr
    while (lo < hi) {
        const uint64_t mid = (lo + hi) / 2;
        const double p = 100.0 * static_cast<double>(mid + 1) / static_cast<double>(total);
        if (h.percentile(p) > thr_ns) {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    return total - lo;
}

}  // namespace

LLTS_TEST(OpenLoopChargesQueueingDelayCoordinatedOmission) {
    // 10,000 events at 100k/s (10 us apart), 1 us service, one 1 ms stall at event 5,000.
    const CoRun r = simulate(10'000, 100'000, 1'000, 5'000, 1'000'000);
    LLTS_EXPECT_EQ(r.st.events, 10'000ULL);
    // Event 5000+k is due at 50 ms + 10k us and starts at 51 ms + (k-1) us: the backlog drains
    // at 9 us per event, so k = 1..110 start late, the first one by exactly 990 us.
    LLTS_EXPECT_EQ(r.st.late_starts, 110ULL);
    LLTS_EXPECT_EQ(r.st.max_start_lag_ns, 990'000ULL);

    // Closed-loop view (service time): exactly ONE slow sample - the stall is "hidden".
    const uint64_t closed_slow = count_above(*r.service, 500'000, r.service->count());
    // Open-loop view: latency_k = 1000 - 9k us -> the stalled event + k = 1..55 exceed 500 us.
    const uint64_t open_slow = count_above(*r.open, 500'000, r.open->count());
    std::printf("  samples > 500 us: closed-loop %llu, open-loop %llu\n",
                static_cast<unsigned long long>(closed_slow), static_cast<unsigned long long>(open_slow));
    LLTS_EXPECT_EQ(closed_slow, 1ULL);
    LLTS_EXPECT_GE(open_slow, 55ULL);
    LLTS_EXPECT_LE(open_slow, 57ULL);
    // P99.5 differs by orders of magnitude between the two views.
    LLTS_EXPECT_LE(r.service->percentile(99.5), 1'100ULL);
    LLTS_EXPECT_GE(r.open->percentile(99.5), 400'000ULL);

    // Post-hoc correction of the closed-loop data (HdrHistogram recordValueWithExpectedInterval)
    // back-fills 1000, 990, ..., 10 us -> 50 samples above 500 us: same order as the open loop
    // (it ignores the service time of the queued events, hence 50 instead of 56).
    auto corrected = std::make_unique<LatencyHistogram>();
    {
        for (uint64_t i = 0; i < 10'000; ++i) {
            const uint64_t svc = i == 5'000 ? 1'000'000 : 1'000;
            loadgen::record_with_expected_interval(*corrected, svc, 10'000);
        }
    }
    const uint64_t corr_slow = count_above(*corrected, 500'000, corrected->count());
    LLTS_EXPECT_GE(corr_slow, 49ULL);
    LLTS_EXPECT_LE(corr_slow, 51ULL);
}

LLTS_TEST(OpenLoopSaturationGrowsLatencyUnbounded) {
    // Offered load above capacity: 1 us service at 1.25M/s (0.8 us apart) -> queue grows forever.
    const CoRun over = simulate(20'000, 1'250'000, 1'000, ~0ULL, 0);
    const CoRun under = simulate(20'000, 500'000, 1'000, ~0ULL, 0);
    LLTS_EXPECT_EQ(under.open->max_ns(), 1'000ULL);  // never queues
    LLTS_EXPECT_GT(over.open->max_ns(), 3'000'000ULL);  // 20k * 0.2 us backlog = 4 ms at the end
    LLTS_EXPECT_EQ(over.service->max_ns(), 1'000ULL);   // closed-loop view still says "1 us"
}

LLTS_TEST(OpenLoopDriverIsAllocationFree) {
    auto lat = std::make_unique<LatencyHistogram>();
    common::SimulatedClock clock(0);
    OpenLoopSchedule s(ScheduleConfig{.pattern = ArrivalPattern::POISSON, .rate_per_sec = 1'000'000, .seed = 7});
    uint64_t allocs = 0;
    {
        memory::ScopedNoAlloc guard(true);
        (void)loadgen::run_open_loop(
            s, 50'000, clock, [&](uint64_t t) noexcept { clock.set_ns(t); },
            [&](uint64_t, uint64_t) noexcept { clock.advance_ns(300); }, *lat);
        allocs = guard.allocs_since_enter();
    }
    LLTS_EXPECT_EQ(allocs, 0ULL);
    LLTS_EXPECT_EQ(lat->count(), 50'000ULL);
}

LLTS_TEST(OpenLoopOnHardwareClockKeepsSchedule) {
    common::HardwareClock clk;
    auto lat = std::make_unique<LatencyHistogram>();
    OpenLoopSchedule s(ScheduleConfig{.pattern = ArrivalPattern::FIXED_RATE, .rate_per_sec = 200'000,
                                      .start_ns = clk.now_ns() + 1'000'000});
    uint64_t sink = 0;
    const auto st = loadgen::run_open_loop(
        s, 4'000, clk, [&](uint64_t) noexcept { cpu_relax(); },
        [&](uint64_t i, uint64_t) noexcept { sink += i; }, *lat);
    do_not_optimize(sink);
    LLTS_EXPECT_EQ(st.events, 4'000ULL);
    // The run lasts ~20 ms: last scheduled event is 19.995 ms after the first.
    LLTS_EXPECT_EQ(st.last_sched_ns - st.first_sched_ns, 19'995'000ULL);
    LLTS_EXPECT_GE(st.end_ns, st.last_sched_ns);
    LLTS_EXPECT_EQ(lat->count(), 4'000ULL);
}

LLTS_TEST(HdrDistributionOutput) {
    auto h = std::make_unique<LatencyHistogram>();
    for (uint64_t v = 1; v <= 10'000; ++v) {
        h->record(v);
    }
    std::FILE* f = std::tmpfile();
    LLTS_REQUIRE(f != nullptr);
    loadgen::print_hdr_distribution(f, *h, "uniform 1..10000");
    std::fflush(f);
    std::rewind(f);
    char buf[16384];
    const std::size_t n = std::fread(buf, 1, sizeof(buf) - 1, f);
    buf[n] = '\0';
    std::fclose(f);
    LLTS_EXPECT_TRUE(std::strstr(buf, "Percentile") != nullptr);
    LLTS_EXPECT_TRUE(std::strstr(buf, "inf") != nullptr);
    LLTS_EXPECT_EQ(h->percentile(50.0) >= 4'950 && h->percentile(50.0) <= 5'050, true);
}

LLTS_TEST_MAIN()
