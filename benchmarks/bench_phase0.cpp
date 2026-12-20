#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <thread>

#include "llts/common/clock.hpp"
#include "llts/common/fixed_point_price.hpp"
#include "llts/common/platform.hpp"
#include "llts/core/book_view.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/memory/slab_pool.hpp"
#include "llts/memory/spmc_ring.hpp"
#include "llts/memory/spsc_ring.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/telemetry/async_binary_logger.hpp"
#include "llts/telemetry/latency_histogram.hpp"

namespace {

using namespace llts::protocol;

// Intentionally naive SPSC ring with write_idx and read_idx packed on the SAME cache line
// and NO cached remote index — used strictly as the False Sharing control baseline.
template <typename T, std::size_t Capacity>
class NaiveFalseSharingSpsc {
public:
    static constexpr std::size_t kMask = Capacity - 1;

    bool try_push(const T& item) noexcept {
        const uint64_t w = write_idx_.load(std::memory_order_relaxed);
        const uint64_t r = read_idx_.load(std::memory_order_acquire);
        if ((w - r) >= Capacity) {
            return false;
        }
        slots_[w & kMask] = item;
        write_idx_.store(w + 1, std::memory_order_release);
        return true;
    }

    bool try_pop(T& out) noexcept {
        const uint64_t r = read_idx_.load(std::memory_order_relaxed);
        const uint64_t w = write_idx_.load(std::memory_order_acquire);
        if (r == w) {
            return false;
        }
        out = slots_[r & kMask];
        read_idx_.store(r + 1, std::memory_order_release);
        return true;
    }

private:
    // Both atomics deliberately adjacent on the exact same cache line!
    std::atomic<uint64_t> write_idx_{0};
    std::atomic<uint64_t> read_idx_{0};
    std::array<T, Capacity> slots_{};
};

MarketBook5Snapshot make_bench_snapshot(uint64_t seq) noexcept {
    MarketBook5Snapshot snap{};
    snap.header = make_header<MarketBook5Snapshot>(seq, seq * 100ULL, 1, FLAG_END_OF_PACKET);
    snap.instrument_id = 1;
    snap.bid_levels = 5;
    snap.ask_levels = 5;
    snap.bid_valid_mask = 0x1F;
    snap.ask_valid_mask = 0x1F;
    snap.exchange_seq = seq;
    snap.exchange_ts_ns = seq * 100ULL;
    snap.last_trade_price_ticks = 1'000'000;
    snap.last_trade_qty = 10;
    snap.total_volume = static_cast<int64_t>(seq * 10);
    for (int i = 0; i < 5; ++i) {
        snap.bids[i] = PriceQty{1'000'000 - (i + 1) * 10, 100 + i * 10};
        snap.asks[i] = PriceQty{1'000'000 + (i + 1) * 10, 100 + i * 10};
    }
    return snap;
}

MarketDeltaEvent make_bench_delta(uint64_t seq) noexcept {
    MarketDeltaEvent d{};
    d.header = make_header<MarketDeltaEvent>(seq, seq * 100ULL, 1, FLAG_END_OF_PACKET);
    d.order_ref = seq;
    d.price_ticks = 1'000'000;
    d.qty = 25;
    d.instrument_id = 1;
    d.side = static_cast<uint8_t>(Side::BUY);
    d.action = static_cast<uint8_t>(MarketDeltaAction::TRADE);
    return d;
}

template <typename RingT>
double bench_spsc_throughput(uint64_t count, const llts::common::HardwareClock& clk) {
    auto ring = std::make_unique<RingT>();
    std::atomic<bool> ready{false};
    std::atomic<bool> go{false};
    uint64_t sink = 0;

    std::thread consumer([&]() {
        MarketDeltaEvent evt{};
        ready.store(true, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
            llts::cpu_relax();
        }
        uint64_t acc = 0;
        for (uint64_t i = 0; i < count; ++i) {
            while (!ring->try_pop(evt)) {
                llts::cpu_relax();
            }
            acc += evt.order_ref;
        }
        sink = acc;
    });

    while (!ready.load(std::memory_order_acquire)) {
        llts::cpu_relax();
    }
    MarketDeltaEvent sample = make_bench_delta(1);
    const uint64_t t0 = clk.now_ns_serialized();
    go.store(true, std::memory_order_release);
    for (uint64_t i = 1; i <= count; ++i) {
        sample.order_ref = i;
        while (!ring->try_push(sample)) {
            llts::cpu_relax();
        }
    }
    consumer.join();
    const uint64_t t1 = clk.now_ns_serialized();
    llts::do_not_optimize(sink);
    const double secs = static_cast<double>(t1 - t0) / 1e9;
    return (static_cast<double>(count) / secs) / 1e6;
}

template <typename RingT>
llts::telemetry::LatencySummary bench_spsc_pingpong_oneway(
    uint64_t warmup, uint64_t samples, const llts::common::HardwareClock& clk) {
    auto req = std::make_unique<RingT>();
    auto rsp = std::make_unique<RingT>();
    std::atomic<bool> ready{false};

    std::thread pong([&]() {
        MarketDeltaEvent evt{};
        ready.store(true, std::memory_order_release);
        const uint64_t total = warmup + samples;
        for (uint64_t i = 0; i < total; ++i) {
            while (!req->try_pop(evt)) {
                llts::cpu_relax();
            }
            while (!rsp->try_push(evt)) {
                llts::cpu_relax();
            }
        }
    });

    while (!ready.load(std::memory_order_acquire)) {
        llts::cpu_relax();
    }

    llts::telemetry::LatencyHistogram hist;
    MarketDeltaEvent msg = make_bench_delta(1);
    MarketDeltaEvent out{};
    const uint64_t total = warmup + samples;

    for (uint64_t i = 0; i < total; ++i) {
        msg.header.seq = i + 1;
        const uint64_t t0 = clk.read_ticks_serialized();
        while (!req->try_push(msg)) {
            llts::cpu_relax();
        }
        while (!rsp->try_pop(out)) {
            llts::cpu_relax();
        }
        const uint64_t t1 = clk.read_ticks_serialized();
        if (i >= warmup) {
            const uint64_t rtt_ns = clk.delta_ticks_to_ns(t1 - t0);
            hist.record(rtt_ns / 2ULL);  // One-way = RTT / 2
        }
    }
    pong.join();
    return hist.summary();
}

template <typename EventT>
void bench_spanning_spsc(const char* label,
                         uint64_t throughput_count,
                         uint64_t pingpong_samples,
                         const llts::common::HardwareClock& clk) {
    // 256 slots = 16KB = exact 1 page on Apple Silicon (Magic Ring active!)
    llts::memory::SpanningSpscRing ring(256, /*prefer_mirrored=*/true);
    std::atomic<bool> ready{false};
    std::atomic<bool> go{false};
    uint64_t sink = 0;

    std::thread consumer([&]() {
        ready.store(true, std::memory_order_release);
        while (!go.load(std::memory_order_acquire)) {
            llts::cpu_relax();
        }
        uint64_t acc = 0;
        for (uint64_t i = 0; i < throughput_count; ++i) {
            const EventHeader* hdr = nullptr;
            while ((hdr = ring.peek()) == nullptr) {
                llts::cpu_relax();
            }
            acc += hdr->seq;
            ring.consume(hdr->slot_count);
        }
        sink = acc;
    });

    while (!ready.load(std::memory_order_acquire)) {
        llts::cpu_relax();
    }

    EventT evt{};
    if constexpr (std::is_same_v<EventT, MarketBook5Snapshot>) {
        evt = make_bench_snapshot(1);
    } else {
        evt = make_bench_delta(1);
    }

    const uint64_t t0 = clk.now_ns_serialized();
    go.store(true, std::memory_order_release);
    for (uint64_t i = 1; i <= throughput_count; ++i) {
        evt.header.seq = i;
        while (!ring.try_push(evt)) {
            llts::cpu_relax();
        }
    }
    consumer.join();
    const uint64_t t1 = clk.now_ns_serialized();
    llts::do_not_optimize(sink);

    const double secs = static_cast<double>(t1 - t0) / 1e9;
    const double mops = (static_cast<double>(throughput_count) / secs) / 1e6;
    const double gbps = (static_cast<double>(throughput_count) * sizeof(EventT) / secs) / 1e9;

    // Ping-pong one-way latency across Magic Ring
    llts::memory::SpanningSpscRing req(256, /*prefer_mirrored=*/true);
    llts::memory::SpanningSpscRing rsp(256, /*prefer_mirrored=*/true);
    std::atomic<bool> pp_ready{false};
    constexpr uint64_t kWarmup = 10'000;

    std::thread pong([&]() {
        pp_ready.store(true, std::memory_order_release);
        for (uint64_t i = 0; i < kWarmup + pingpong_samples; ++i) {
            const EventHeader* hdr = nullptr;
            while ((hdr = req.peek()) == nullptr) {
                llts::cpu_relax();
            }
            const auto* in_evt = reinterpret_cast<const EventT*>(hdr);
            while (!rsp.try_push(*in_evt)) {
                llts::cpu_relax();
            }
            req.consume(hdr->slot_count);
        }
    });

    while (!pp_ready.load(std::memory_order_acquire)) {
        llts::cpu_relax();
    }

    llts::telemetry::LatencyHistogram hist;
    for (uint64_t i = 0; i < kWarmup + pingpong_samples; ++i) {
        evt.header.seq = i + 1;
        const uint64_t s0 = clk.read_ticks_serialized();
        while (!req.try_push(evt)) {
            llts::cpu_relax();
        }
        const EventHeader* hdr = nullptr;
        while ((hdr = rsp.peek()) == nullptr) {
            llts::cpu_relax();
        }
        rsp.consume(hdr->slot_count);
        const uint64_t s1 = clk.read_ticks_serialized();
        if (i >= kWarmup) {
            hist.record(clk.delta_ticks_to_ns(s1 - s0) / 2ULL);
        }
    }
    pong.join();
    const auto st = hist.summary();

    std::printf("  %-34s | mirrored=%d | %6.2f M/s (%5.2f GB/s) | 1-way P50=%4llu ns P99=%4llu ns P99.9=%5llu ns\n",
                label,
                ring.is_mirrored() ? 1 : 0,
                mops,
                gbps,
                static_cast<unsigned long long>(st.p50_ns),
                static_cast<unsigned long long>(st.p99_ns),
                static_cast<unsigned long long>(st.p999_ns));
}

template <typename EventT>
void bench_spmc(const char* label, uint64_t count, const llts::common::HardwareClock& clk) {
    llts::memory::SpmcSequencedRing ring(1024, /*prefer_mirrored=*/true);
    std::atomic<bool> done{false};
    std::atomic<uint64_t> c1_reads{0};
    std::atomic<uint64_t> c2_reads{0};
    std::atomic<uint64_t> c1_overruns{0};
    std::atomic<uint64_t> c2_overruns{0};

    auto reader = [&](std::atomic<uint64_t>& reads, std::atomic<uint64_t>& overruns) {
        auto cur = ring.make_consumer_from_start();
        alignas(64) uint8_t buf[256];
        std::size_t out_bytes = 0;
        uint64_t r = 0;
        uint64_t ov = 0;
        while (true) {
            const auto st = ring.try_read(cur, buf, sizeof(buf), out_bytes);
            if (st == llts::Status::OK) {
                ++r;
            } else if (st == llts::Status::OVERRUN) {
                ++ov;
                ring.seek_to_latest(cur);
            } else {
                if (done.load(std::memory_order_acquire)) {
                    break;
                }
                llts::cpu_relax();
            }
        }
        reads.store(r, std::memory_order_relaxed);
        overruns.store(ov, std::memory_order_relaxed);
    };

    std::thread t1(reader, std::ref(c1_reads), std::ref(c1_overruns));
    std::thread t2(reader, std::ref(c2_reads), std::ref(c2_overruns));

    EventT evt{};
    if constexpr (std::is_same_v<EventT, MarketBook5Snapshot>) {
        evt = make_bench_snapshot(1);
    } else {
        evt = make_bench_delta(1);
    }

    const uint64_t t0 = clk.now_ns_serialized();
    for (uint64_t i = 1; i <= count; ++i) {
        evt.header.seq = i;
        ring.publish(evt);
    }
    const uint64_t t1_pub = clk.now_ns_serialized();
    done.store(true, std::memory_order_release);
    t1.join();
    t2.join();

    const double secs = static_cast<double>(t1_pub - t0) / 1e9;
    const double mops = (static_cast<double>(count) / secs) / 1e6;
    const double gbps = (static_cast<double>(count) * sizeof(EventT) / secs) / 1e9;
    std::printf("  %-34s | pub=%6.2f M/s (%5.2f GB/s) | c1=%llu(ov=%llu) c2=%llu(ov=%llu)\n",
                label,
                mops,
                gbps,
                static_cast<unsigned long long>(c1_reads.load()),
                static_cast<unsigned long long>(c1_overruns.load()),
                static_cast<unsigned long long>(c2_reads.load()),
                static_cast<unsigned long long>(c2_overruns.load()));
}

}  // namespace

int main() {
    llts::common::HardwareClock clk;

    std::printf("==================================================================================\n");
    std::printf(" LLTS Phase 0 Microbenchmarks\n");
    std::printf(" OS Page Size: %zu B | Cache Line Align: %zu B | Clock Freq: %llu Hz\n",
                llts::os_page_size(),
                llts::kCacheLineSize,
                static_cast<unsigned long long>(clk.frequency_hz()));
    std::printf("==================================================================================\n\n");

    // -------------------------------------------------------------------------
    // 1. False Sharing Experiment
    // -------------------------------------------------------------------------
    std::printf("[1] False Sharing Experiment (64B MarketDeltaEvent, Capacity=4096)\n");
    constexpr uint64_t kFsCount = 5'000'000;
    constexpr uint64_t kPpWarmup = 10'000;
    constexpr uint64_t kPpSamples = 200'000;

    const double naive_mops =
        bench_spsc_throughput<NaiveFalseSharingSpsc<MarketDeltaEvent, 4096>>(kFsCount, clk);
    const double opt_mops =
        bench_spsc_throughput<llts::memory::SpscRingBuffer<MarketDeltaEvent, 4096>>(kFsCount, clk);

    const auto naive_lat =
        bench_spsc_pingpong_oneway<NaiveFalseSharingSpsc<MarketDeltaEvent, 4096>>(
            kPpWarmup, kPpSamples, clk);
    const auto opt_lat =
        bench_spsc_pingpong_oneway<llts::memory::SpscRingBuffer<MarketDeltaEvent, 4096>>(
            kPpWarmup, kPpSamples, clk);

    std::printf("  Naive (same cache line, no cache)  | %6.2f M/s | 1-way P50=%4llu ns P90=%4llu ns P99=%4llu ns P99.9=%5llu ns\n",
                naive_mops,
                static_cast<unsigned long long>(naive_lat.p50_ns),
                static_cast<unsigned long long>(naive_lat.p90_ns),
                static_cast<unsigned long long>(naive_lat.p99_ns),
                static_cast<unsigned long long>(naive_lat.p999_ns));
    std::printf("  Optimized (alignas(128) + cached)  | %6.2f M/s | 1-way P50=%4llu ns P90=%4llu ns P99=%4llu ns P99.9=%5llu ns\n",
                opt_mops,
                static_cast<unsigned long long>(opt_lat.p50_ns),
                static_cast<unsigned long long>(opt_lat.p90_ns),
                static_cast<unsigned long long>(opt_lat.p99_ns),
                static_cast<unsigned long long>(opt_lat.p999_ns));
    std::printf("  --> Throughput Speedup: %.2fx | P50 Latency Ratio: %.2fx\n\n",
                opt_mops / (naive_mops > 0.0 ? naive_mops : 1.0),
                static_cast<double>(naive_lat.p50_ns) /
                    static_cast<double>(opt_lat.p50_ns > 0 ? opt_lat.p50_ns : 1));

    // -------------------------------------------------------------------------
    // 2. Spanning SPSC (Magic Ring) & SPMC Benchmarks (64B vs 256B Book5)
    // -------------------------------------------------------------------------
    std::printf("[2] SPSC Spanning (Magic Ring 16KB=256x64B) & SPMC (1P+2C) Benchmarks\n");
    bench_spanning_spsc<MarketDeltaEvent>("SpanningSPSC 64B (1 slot)", 5'000'000, 150'000, clk);
    bench_spanning_spsc<MarketBook5Snapshot>("SpanningSPSC 256B Book5 (4 slots)", 3'000'000, 150'000, clk);
    bench_spmc<MarketDeltaEvent>("SpmcSequencedRing 64B (1P+2C)", 3'000'000, clk);
    bench_spmc<MarketBook5Snapshot>("SpmcSequencedRing 256B Book5", 2'000'000, clk);
    std::printf("\n");

    // -------------------------------------------------------------------------
    // 3. HardwareClock Read Overhead & Calibration + AsyncBinaryLogger Hot Path
    // -------------------------------------------------------------------------
    std::printf("[3] HardwareClock Overhead / Calibration & AsyncBinaryLogger Hot Path\n");
    constexpr uint64_t kClkIters = 10'000'000;
    {
        uint64_t acc = 0;
        const uint64_t t0 = clk.now_ns_serialized();
        for (uint64_t i = 0; i < kClkIters; ++i) {
            acc += llts::common::HardwareClock::read_ticks();
        }
        const uint64_t t1 = clk.now_ns_serialized();
        llts::do_not_optimize(acc);
        std::printf("  cntvct_el0 read_ticks()            | %.2f ns/call (%llu iters)\n",
                    static_cast<double>(t1 - t0) / static_cast<double>(kClkIters),
                    static_cast<unsigned long long>(kClkIters));
    }
    {
        uint64_t acc = 0;
        const uint64_t t0 = clk.now_ns_serialized();
        for (uint64_t i = 0; i < kClkIters; ++i) {
            acc += clk.now_ns();
        }
        const uint64_t t1 = clk.now_ns_serialized();
        llts::do_not_optimize(acc);
        std::printf("  HardwareClock::now_ns() (__u128)   | %.2f ns/call (%llu iters)\n",
                    static_cast<double>(t1 - t0) / static_cast<double>(kClkIters),
                    static_cast<unsigned long long>(kClkIters));
    }
    {
        uint64_t acc = 0;
        constexpr uint64_t kSysIters = 2'000'000;
        const uint64_t t0 = clk.now_ns_serialized();
        for (uint64_t i = 0; i < kSysIters; ++i) {
            acc += llts::common::HardwareClock::monotonic_ns();
        }
        const uint64_t t1 = clk.now_ns_serialized();
        llts::do_not_optimize(acc);
        std::printf("  clock_gettime(CLOCK_MONOTONIC_RAW) | %.2f ns/call (%llu iters)\n",
                    static_cast<double>(t1 - t0) / static_cast<double>(kSysIters),
                    static_cast<unsigned long long>(kSysIters));
    }
    {
        // 50ms calibration drift check vs CLOCK_MONOTONIC_RAW
        const uint64_t ref0 = llts::common::HardwareClock::monotonic_ns();
        const uint64_t hw0 = clk.now_ns_serialized();
        while ((llts::common::HardwareClock::monotonic_ns() - ref0) < 50'000'000ULL) {
            llts::cpu_relax();
        }
        const uint64_t ref1 = llts::common::HardwareClock::monotonic_ns();
        const uint64_t hw1 = clk.now_ns_serialized();
        const int64_t ref_dt = static_cast<int64_t>(ref1 - ref0);
        const int64_t hw_dt = static_cast<int64_t>(hw1 - hw0);
        const double ppm =
            (static_cast<double>(hw_dt - ref_dt) / static_cast<double>(ref_dt)) * 1e6;
        std::printf("  Linear Calibration Accuracy (50ms) | ref=%lld ns, hw=%lld ns, drift=%+.2f ppm\n",
                    static_cast<long long>(ref_dt),
                    static_cast<long long>(hw_dt),
                    ppm);
    }
    {
        // AsyncBinaryLogger hot-path cost
        std::atomic<uint64_t> sink_count{0};
        auto null_sink = [](const llts::telemetry::LogRecord&, void* p) noexcept {
            static_cast<std::atomic<uint64_t>*>(p)->fetch_add(1, std::memory_order_relaxed);
        };
        llts::telemetry::AsyncBinaryLogger<65536> logger(nullptr, null_sink, &sink_count);
        logger.start();

        constexpr uint64_t kLogCount = 2'000'000;
        llts::telemetry::LatencyHistogram log_hist;
        const uint64_t t0 = clk.now_ns_serialized();
        for (uint64_t i = 0; i < kLogCount; ++i) {
            const uint64_t l0 = clk.read_ticks();
            (void)logger.log(llts::telemetry::LogLevel::INFO, 1, l0,
                             "fill_evt", i, 1000000, 10, 0, 4, 0);
            const uint64_t l1 = clk.read_ticks();
            if ((i & 0xF) == 0) {
                log_hist.record(clk.delta_ticks_to_ns(l1 - l0));
            }
        }
        const uint64_t t1 = clk.now_ns_serialized();
        logger.flush_wait();
        logger.stop();

        const double secs = static_cast<double>(t1 - t0) / 1e9;
        const double mlogs = (static_cast<double>(kLogCount) / secs) / 1e6;
        const auto ls = log_hist.summary();
        std::printf("  AsyncBinaryLogger hot-path log()   | %.2f M/s (%.2f ns/call) | P50=%llu ns P99=%llu ns | dropped=%llu\n\n",
                    mlogs,
                    static_cast<double>(t1 - t0) / static_cast<double>(kLogCount),
                    static_cast<unsigned long long>(ls.p50_ns),
                    static_cast<unsigned long long>(ls.p99_ns),
                    static_cast<unsigned long long>(logger.dropped_count()));
    }

    // -------------------------------------------------------------------------
    // 4. 10,000,000-Iteration Hot-Path Zero Dynamic Allocation Verification
    // -------------------------------------------------------------------------
    std::printf("[4] 10,000,000-Iteration Hot-Path Zero Dynamic Allocation Verification\n");
    {
        constexpr uint64_t kZeroAllocIters = 10'000'000;
        llts::memory::SpanningSpscRing ring(256, /*prefer_mirrored=*/true);
        llts::core::BookView book;
        book.reset(1);
        llts::memory::SlabObjectPool<uint64_t, 64> pool;
        llts::telemetry::LatencyHistogram hist;

        MarketBook5Snapshot snap = make_bench_snapshot(1);
        MarketDeltaEvent delta = make_bench_delta(1);
        uint64_t callbacks = 0;
        int64_t notional_acc = 0;

        const uint64_t t0 = clk.now_ns_serialized();
        {
            llts::memory::ScopedNoAlloc strict_guard(/*abort_on_violation=*/true);
            for (uint64_t i = 0; i < kZeroAllocIters; ++i) {
                const uint64_t now = clk.now_ns();
                auto h = pool.allocate(now);
                if ((i & 3U) == 0) {
                    snap.header.seq = i + 1;
                    snap.header.ts_ns = now;
                    (void)ring.try_push(snap);
                    const auto* hdr = ring.peek();
                    book.apply_book5_snapshot(
                        *reinterpret_cast<const MarketBook5Snapshot*>(hdr),
                        [&](const llts::core::BookView& b) noexcept {
                            ++callbacks;
                            const auto n = llts::common::FixedPointPrice::from_ticks(
                                               b.best_bid_price())
                                               .checked_notional_ticks(b.best_bid_qty());
                            if (n.has_value()) {
                                notional_acc ^= *n;
                            }
                        });
                    ring.consume(hdr->slot_count);
                } else {
                    delta.header.seq = i + 1;
                    delta.header.ts_ns = now;
                    (void)ring.try_push(delta);
                    const auto* hdr = ring.peek();
                    book.apply_delta(
                        *reinterpret_cast<const MarketDeltaEvent*>(hdr),
                        [&](const llts::core::BookView&) noexcept { ++callbacks; });
                    ring.consume(hdr->slot_count);
                }
                hist.record(now & 0xFFULL);
                (void)pool.deallocate(h);
            }
            const uint64_t allocs = strict_guard.allocs_since_enter();
            const uint64_t t1 = clk.now_ns_serialized();
            llts::do_not_optimize(notional_acc);
            std::printf("  Iterations: %llu | AllocationGuard new_count=%llu | callbacks=%llu | %.2f ns/iter (%.3f s)\n",
                        static_cast<unsigned long long>(kZeroAllocIters),
                        static_cast<unsigned long long>(allocs),
                        static_cast<unsigned long long>(callbacks),
                        static_cast<double>(t1 - t0) / static_cast<double>(kZeroAllocIters),
                        static_cast<double>(t1 - t0) / 1e9);
            if (allocs != 0) {
                std::fprintf(stderr, "[FAIL] Expected 0 allocations on hot path!\n");
                return 1;
            }
        }
    }

    return 0;
}
