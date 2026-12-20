#include "tests/test_framework.hpp"

#include <atomic>
#include <cstdint>
#include <cstring>
#include <limits>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/fixed_point_price.hpp"
#include "llts/common/platform.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/memory/slab_pool.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/telemetry/latency_histogram.hpp"

namespace {

__attribute__((noinline)) void force_heap_alloc(std::vector<int>& v) {
    v.push_back(42);
}

struct TrackedObj {
    static inline int live_instances = 0;
    int id{0};
    uint64_t payload{0};

    TrackedObj(int i, uint64_t p) noexcept : id(i), payload(p) { ++live_instances; }
    ~TrackedObj() noexcept { --live_instances; }
};

}  // namespace

LLTS_TEST(CanonicalSchemaLayoutAndConstants) {
    using namespace llts::protocol;
    LLTS_EXPECT_EQ(kSchemaVersion, 1U);
    LLTS_EXPECT_EQ(kBlockSize, 64U);
    LLTS_EXPECT_NE(kSchemaHash, 0ULL);

    LLTS_EXPECT_EQ(sizeof(EventHeader), 24U);
    LLTS_EXPECT_EQ(sizeof(PriceQty), 16U);
    LLTS_EXPECT_EQ(sizeof(MarketDeltaEvent), 64U);
    LLTS_EXPECT_EQ(sizeof(OrderIntent), 64U);
    LLTS_EXPECT_EQ(sizeof(ExecutionReport), 64U);
    LLTS_EXPECT_EQ(sizeof(ControlCommand), 64U);
    LLTS_EXPECT_EQ(sizeof(HwAuditEvent), 64U);
    LLTS_EXPECT_EQ(sizeof(MarketBook5Snapshot), 256U);
    LLTS_EXPECT_EQ(sizeof(PaddingEvent), 64U);

    const auto hdr = make_header<MarketBook5Snapshot>(
        99, 123456789ULL, 7, FLAG_END_OF_PACKET | FLAG_REPLAY);
    LLTS_EXPECT_EQ(hdr.seq, 99ULL);
    LLTS_EXPECT_EQ(hdr.ts_ns, 123456789ULL);
    LLTS_EXPECT_EQ(hdr.type, static_cast<uint16_t>(EventType::MARKET_BOOK5_SNAPSHOT));
    LLTS_EXPECT_EQ(hdr.flags, static_cast<uint16_t>(FLAG_END_OF_PACKET | FLAG_REPLAY));
    LLTS_EXPECT_EQ(hdr.src_id, 7U);
    LLTS_EXPECT_EQ(hdr.schema_ver, kSchemaVersion);
    LLTS_EXPECT_EQ(hdr.slot_count, 4U);
}

LLTS_TEST(SimulatedAndHardwareClock) {
    llts::common::SimulatedClock sim(1000);
    LLTS_EXPECT_EQ(sim.now_ns(), 1000ULL);
    LLTS_EXPECT_EQ(sim.advance_ns(250), 1250ULL);
    sim.set_ns(99999);
    LLTS_EXPECT_EQ(sim.now_ns(), 99999ULL);

    llts::common::HardwareClock hw;
    LLTS_EXPECT_GT(hw.frequency_hz(), 0ULL);
    LLTS_EXPECT_GT(hw.mult(), 0ULL);

    const uint64_t ref0 = llts::common::HardwareClock::monotonic_ns();
    const uint64_t hw0 = hw.now_ns_serialized();
    uint64_t prev = hw0;
    // Spin ~20ms to verify monotonic behavior and linear calibration drift.
    while ((llts::common::HardwareClock::monotonic_ns() - ref0) < 20'000'000ULL) {
        const uint64_t cur = hw.now_ns();
        LLTS_EXPECT_GE(cur, prev);
        prev = cur;
    }
    const uint64_t ref1 = llts::common::HardwareClock::monotonic_ns();
    const uint64_t hw1 = hw.now_ns_serialized();

    const uint64_t ref_dt = ref1 - ref0;
    const uint64_t hw_dt = hw1 - hw0;
    const uint64_t diff = (hw_dt > ref_dt) ? (hw_dt - ref_dt) : (ref_dt - hw_dt);
    // Calibration drift must be well below 1% (typically < 0.05%).
    LLTS_EXPECT_LT(diff * 100ULL, ref_dt);
}

LLTS_TEST(FixedPointPriceAndOverflowChecks) {
    using llts::common::FixedPointPrice;
    const auto px = FixedPointPrice::from_parts(123, 4500);
    LLTS_REQUIRE(px.has_value());
    LLTS_EXPECT_EQ(px->ticks(), 1'234'500LL);
    LLTS_EXPECT_TRUE(px->is_valid());

    const auto bad_frac = FixedPointPrice::from_parts(10, 10'000);
    LLTS_EXPECT_FALSE(bad_frac.has_value());

    const auto notional = px->checked_notional_ticks(1'000'000LL);
    LLTS_REQUIRE(notional.has_value());
    LLTS_EXPECT_EQ(*notional, 1'234'500'000'000LL);

    // Intermediate int64 overflow that still fits after dividing by scale:
    const FixedPointPrice big_px = FixedPointPrice::from_ticks(1'000'000'000'000LL);
    const int64_t big_qty = 100'000'000LL;  // product = 1e20 > INT64_MAX (~9.22e18)
    LLTS_EXPECT_FALSE(big_px.checked_notional_ticks(big_qty).has_value());
    const auto scaled = big_px.checked_notional_scaled(big_qty, 10'000);
    LLTS_REQUIRE(scaled.has_value());
    LLTS_EXPECT_EQ(*scaled, 10'000'000'000'000'000LL);

    const FixedPointPrice max_px = FixedPointPrice::from_ticks(std::numeric_limits<int64_t>::max());
    LLTS_EXPECT_FALSE(max_px.checked_add(FixedPointPrice::from_ticks(1)).has_value());
}

LLTS_TEST(SlabObjectPoolGenerationAndABA) {
    TrackedObj::live_instances = 0;
    {
        llts::memory::SlabObjectPool<TrackedObj, 4> pool;
        LLTS_EXPECT_EQ(pool.capacity(), 4U);
        LLTS_EXPECT_TRUE(pool.empty());

        auto h0 = pool.allocate(10, 1000);
        auto h1 = pool.allocate(20, 2000);
        auto h2 = pool.allocate(30, 3000);
        auto h3 = pool.allocate(40, 4000);
        auto h4 = pool.allocate(50, 5000);  // full

        LLTS_EXPECT_FALSE(h0.is_null());
        LLTS_EXPECT_FALSE(h2.is_null());
        LLTS_EXPECT_FALSE(h3.is_null());
        LLTS_EXPECT_TRUE(h4.is_null());
        LLTS_EXPECT_TRUE(pool.full());
        LLTS_EXPECT_EQ(TrackedObj::live_instances, 4);
        LLTS_EXPECT_EQ(pool.get(h1)->id, 20);

        // Deallocate h1 and reallocate same slot -> generation must increment (prevents ABA).
        LLTS_EXPECT_TRUE(pool.deallocate(h1));
        LLTS_EXPECT_FALSE(pool.deallocate(h1));  // double free rejected
        LLTS_EXPECT_FALSE(pool.is_valid(h1));
        LLTS_EXPECT_TRUE(pool.get(h1) == nullptr);
        LLTS_EXPECT_EQ(TrackedObj::live_instances, 3);

        auto h1_new = pool.allocate(21, 2100);
        LLTS_EXPECT_EQ(h1_new.index, h1.index);
        LLTS_EXPECT_NE(h1_new.generation, h1.generation);
        LLTS_EXPECT_TRUE(pool.get(h1) == nullptr);  // stale handle still rejected!
        LLTS_EXPECT_EQ(pool.get(h1_new)->id, 21);

        const auto roundtrip = decltype(pool)::Handle::from_raw(h1_new.raw());
        LLTS_EXPECT_EQ(roundtrip, h1_new);
    }
    // Pool destructor must destroy all remaining live objects.
    LLTS_EXPECT_EQ(TrackedObj::live_instances, 0);
}

LLTS_TEST(AllocationGuardInterceptionAndZeroAlloc) {
    llts::memory::AllocationGuard::reset_thread_counters();
    {
        // Soft-armed mode records violations without aborting so we can test interception.
        llts::memory::ScopedNoAlloc guard(/*abort_on_violation=*/false);
        std::vector<int> v;
        force_heap_alloc(v);
        LLTS_EXPECT_GE(guard.allocs_since_enter(), 1ULL);
        LLTS_EXPECT_GE(guard.violations_since_enter(), 1ULL);
    }

    // Strict armed mode (abort_on_violation = true): zero heap allocs on hot-path primitives.
    llts::memory::SlabObjectPool<uint64_t, 64> pool;
    llts::telemetry::LatencyHistogram hist;
    llts::common::SimulatedClock clock(100);
    {
        llts::memory::ScopedNoAlloc strict_guard(/*abort_on_violation=*/true);
        for (int i = 0; i < 1000; ++i) {
            auto h = pool.allocate(static_cast<uint64_t>(i));
            LLTS_EXPECT_FALSE(h.is_null());
            hist.record(clock.advance_ns(17) % 1000);
            LLTS_EXPECT_TRUE(pool.deallocate(h));
        }
        LLTS_EXPECT_EQ(strict_guard.allocs_since_enter(), 0ULL);
        LLTS_EXPECT_EQ(strict_guard.violations_since_enter(), 0ULL);
    }
}

LLTS_TEST(LatencyHistogramAccuracyAndZeroAlloc) {
    llts::telemetry::LatencyHistogram hist;
    {
        llts::memory::ScopedNoAlloc strict_guard(/*abort_on_violation=*/true);
        for (uint64_t v = 1; v <= 10'000; ++v) {
            hist.record(v);
        }
        LLTS_EXPECT_EQ(strict_guard.allocs_since_enter(), 0ULL);
    }

    const auto s = hist.summary();
    LLTS_EXPECT_EQ(s.count, 10'000ULL);
    LLTS_EXPECT_EQ(s.min_ns, 1ULL);
    LLTS_EXPECT_EQ(s.max_ns, 10'000ULL);
    // HDR bucket upper-bound precision < 1% across entire range.
    LLTS_EXPECT_GE(s.p50_ns, 4950ULL);
    LLTS_EXPECT_LE(s.p50_ns, 5100ULL);
    LLTS_EXPECT_GE(s.p90_ns, 8950ULL);
    LLTS_EXPECT_LE(s.p90_ns, 9150ULL);
    LLTS_EXPECT_GE(s.p99_ns, 9850ULL);
    LLTS_EXPECT_LE(s.p99_ns, 10'000ULL);
    LLTS_EXPECT_GE(s.p999_ns, 9950ULL);
    LLTS_EXPECT_LE(s.p999_ns, 10'000ULL);

    // Exact 1ns resolution for [0..255]:
    llts::telemetry::LatencyHistogram fine;
    for (uint64_t v = 1; v <= 100; ++v) {
        fine.record(v);
    }
    LLTS_EXPECT_EQ(fine.percentile(50.0), 50ULL);
    LLTS_EXPECT_EQ(fine.percentile(90.0), 90ULL);
    LLTS_EXPECT_EQ(fine.percentile(99.0), 99ULL);
}

LLTS_TEST_MAIN()
