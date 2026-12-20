#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/control/control_plane.hpp"
#include "llts/control/rcu_param_store.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/persistence/reconciler.hpp"
#include "llts/persistence/snapshot_manager.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/kill_switch.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/telemetry/latency_histogram.hpp"

using namespace llts;
using namespace llts::common;
using namespace llts::control;
using namespace llts::core;
using namespace llts::exec;
using namespace llts::md;
using namespace llts::persistence;
using namespace llts::risk;
using namespace llts::sim;
using namespace llts::strategy;
using namespace llts::telemetry;

namespace {

void print_row(const char* label, const LatencySummary& s, double mops = 0.0) {
    if (mops > 0.0) {
        std::printf(
            "  %-42s | %6.2f M/s | min=%4llu P50=%5llu P90=%5llu P99=%6llu P99.9=%7llu max=%8llu ns\n",
            label, mops,
            static_cast<unsigned long long>(s.min_ns),
            static_cast<unsigned long long>(s.p50_ns),
            static_cast<unsigned long long>(s.p90_ns),
            static_cast<unsigned long long>(s.p99_ns),
            static_cast<unsigned long long>(s.p999_ns),
            static_cast<unsigned long long>(s.max_ns));
    } else {
        std::printf(
            "  %-42s |            | min=%4llu P50=%5llu P90=%5llu P99=%6llu P99.9=%7llu max=%8llu ns\n",
            label,
            static_cast<unsigned long long>(s.min_ns),
            static_cast<unsigned long long>(s.p50_ns),
            static_cast<unsigned long long>(s.p90_ns),
            static_cast<unsigned long long>(s.p99_ns),
            static_cast<unsigned long long>(s.p999_ns),
            static_cast<unsigned long long>(s.max_ns));
    }
}

struct LiveStrategyParams {
    int64_t half_spread_ticks{2};
    int64_t quote_qty{10};
    int64_t max_collar_bps{500};
    uint64_t version_tag{1};
};

}  // namespace

int main() {
    HardwareClock clk;

    std::printf("======================================================================================================\n");
    std::printf(" LLTS Phase 2 Microbenchmarks (Apple Silicon / C++23)\n");
    std::printf(" OS Page Size: %zu B | Cache Line: %zu B | Clock Freq: %llu Hz\n",
                os_page_size(), kCacheLineSize,
                static_cast<unsigned long long>(clk.frequency_hz()));
    std::printf("======================================================================================================\n\n");

    // -------------------------------------------------------------------------
    // 1. Tier 1 InlinePreTradeRisk: All 7 Checks Synchronous Latency & Throughput
    // -------------------------------------------------------------------------
    std::printf("[1] Tier 1 InlinePreTradeRisk (7-Check Full Synchronous Validation, Zero Heap Alloc)\n");
    {
        auto risk = std::make_unique<InlinePreTradeRisk<>>();
        risk->configure_instrument(1, InstrumentRiskConfig{
            .lower_limit_ticks = 90'000,
            .upper_limit_ticks = 110'000,
            .max_collar_bps = 500,
            .max_collar_ticks = 5'000,
            .max_order_qty = 1000,
            .max_order_notional_ticks = 100'000'000'000LL,
            .max_long_pos = 1'000'000'000LL,
            .max_short_pos = 1'000'000'000LL,
            .max_md_age_ns = 10'000'000'000ULL,
            .stp_enabled = true,
            .atomic_replace = false,
        });
        risk->configure_throttle(100'000'000ULL, 10'000'000ULL, 100'000'000ULL, 10'000'000ULL);
        risk->set_global_gate(TradingGateState::ACTIVE);
        risk->on_market_data(1, 100'000, 1'000'000'000ULL, MdHealthState::VALID);
        risk->on_own_order_resting(1, 1, 0, 1, protocol::Side::SELL, 100'500);
        risk->on_own_order_resting(2, 1, 0, 1, protocol::Side::BUY, 99'500);

        constexpr uint64_t kWarmup = 100'000;
        constexpr uint64_t kIters = 5'000'000;

        LatencyHistogram hist;
        uint64_t sink = 0;
        uint64_t t0 = 0;
        uint64_t t1 = 0;
        uint64_t allocs = 0;

        {
            memory::ScopedNoAlloc no_alloc(true);
            for (uint64_t i = 0; i < kWarmup; ++i) {
                RiskOrderRequest req{
                    .client_order_id = i + 1,
                    .now_ns = 1'000'000'000ULL + i * 20ULL,
                    .price_ticks = 100'000 + static_cast<int64_t>(i & 7ULL),
                    .qty = 10,
                    .instrument_id = 1,
                    .account_id = 0,
                    .strategy_id = 1,
                    .side = protocol::Side::BUY,
                    .action = protocol::OrderAction::NEW,
                };
                sink += risk->evaluate(req);
            }

            t0 = clk.now_ns_serialized();
            for (uint64_t i = 0; i < kIters; ++i) {
                const bool is_buy = ((i & 1ULL) == 0);
                const RiskOrderRequest req{
                    .client_order_id = i + 1,
                    .now_ns = 1'000'000'000ULL + i * 20ULL,
                    .price_ticks = is_buy ? (99'990 + static_cast<int64_t>(i & 7ULL))
                                          : (100'010 + static_cast<int64_t>(i & 7ULL)),
                    .qty = 10,
                    .instrument_id = 1,
                    .account_id = 0,
                    .strategy_id = 1,
                    .side = is_buy ? protocol::Side::BUY : protocol::Side::SELL,
                    .action = protocol::OrderAction::NEW,
                };
                const bool sample = ((i % 61U) == 0);
                const uint64_t s0 = sample ? clk.read_ticks_serialized() : 0;
                const RiskRejectMask m = risk->check_and_reserve(req);
                if (sample) {
                    const uint64_t s1 = clk.read_ticks_serialized();
                    hist.record(clk.delta_ticks_to_ns(s1 - s0));
                }
                sink += m;
                // Release periodically outside timer so pending stays bounded
                if ((i & 1023U) == 1023U) {
                    risk->set_position_state(1, 0, 0, 0);
                }
            }
            t1 = clk.now_ns_serialized();
            allocs = no_alloc.allocs_since_enter();
        }
        do_not_optimize(sink);

        // Batched pass: the Apple M3 generic timer ticks at 24 MHz (~41.7 ns quantum), so
        // single-shot samples are quantized to 0/42/84 ns. Timing batches of kBatch orders
        // and dividing gives ~1 ns resolution per-order percentiles.
        constexpr uint64_t kBatch = 32;
        LatencyHistogram hist_batch;
        risk->set_position_state(1, 0, 0, 0);
        {
            memory::ScopedNoAlloc no_alloc_b(true);
            for (uint64_t b = 0; b < kIters / kBatch; ++b) {
                const uint64_t s0 = clk.read_ticks_serialized();
                for (uint64_t k = 0; k < kBatch; ++k) {
                    const uint64_t i = b * kBatch + k;
                    const bool is_buy = ((i & 1ULL) == 0);
                    const RiskOrderRequest req{
                        .client_order_id = kIters + i + 1,
                        .now_ns = 1'000'000'000ULL + (kIters + i) * 20ULL,
                        .price_ticks = is_buy ? (99'990 + static_cast<int64_t>(i & 7ULL))
                                              : (100'010 + static_cast<int64_t>(i & 7ULL)),
                        .qty = 10,
                        .instrument_id = 1,
                        .account_id = 0,
                        .strategy_id = 1,
                        .side = is_buy ? protocol::Side::BUY : protocol::Side::SELL,
                        .action = protocol::OrderAction::NEW,
                    };
                    sink += risk->check_and_reserve(req);
                }
                const uint64_t s1 = clk.read_ticks_serialized();
                hist_batch.record(clk.delta_ticks_to_ns(s1 - s0) / kBatch);
                if ((b & 31U) == 31U) {
                    risk->set_position_state(1, 0, 0, 0);
                }
            }
            allocs += no_alloc_b.allocs_since_enter();
        }
        do_not_optimize(sink);

        const double avg_ns = static_cast<double>(t1 - t0) / static_cast<double>(kIters);
        const double mops = (static_cast<double>(kIters) / (static_cast<double>(t1 - t0) / 1e9)) / 1e6;
        print_row("InlinePreTradeRisk single-shot (42ns quantum)", hist.summary(), mops);
        print_row("InlinePreTradeRisk batched/32 (per-order)", hist_batch.summary(), mops);
        std::printf("  --> Avg=%.2f ns/order | Throughput=%.2f M/s | AllocationGuard=%llu\n\n",
                    avg_ns, mops, static_cast<unsigned long long>(allocs));
        if (allocs != 0) {
            return 1;
        }
    }

    // -------------------------------------------------------------------------
    // 2. Control Plane Zero-Interference Experiment:
    //    0 cmd/s Baseline vs 1,000 cmd/s RCU Hot-Param + Control Command Flood
    // -------------------------------------------------------------------------
    std::printf("[2] Control Plane Zero-Interference: 0 cmd/s Baseline vs 1,000 cmd/s RCU Hot-Param Flood\n");
    {
        auto run_t2t_trial = [&](bool enable_flood, LatencySummary& out_sum,
                                 LatencySummary& out_batch_sum, double& out_avg_ns,
                                 uint64_t& out_updates_applied) {
            auto rcu = std::make_unique<RcuParamStore<LiveStrategyParams, 4>>(LiveStrategyParams{2, 10, 500, 1});
            auto cp = std::make_unique<ControlPlane<256, 4096>>();
            auto risk = std::make_unique<InlinePreTradeRisk<>>();
            risk->configure_instrument(1, InstrumentRiskConfig{
                .lower_limit_ticks = 90'000,
                .upper_limit_ticks = 110'000,
                .max_collar_bps = 500,
                .max_order_qty = 1000,
                .max_order_notional_ticks = 100'000'000'000LL,
                .max_long_pos = 1'000'000'000LL,
                .max_short_pos = 1'000'000'000LL,
                .max_md_age_ns = 0,
                .stp_enabled = false,
            });
            risk->set_global_gate(TradingGateState::ACTIVE);
            risk->on_market_data(1, 100'000, 1'000'000ULL, MdHealthState::VALID);

            auto book = std::make_unique<L3OrderBook<65536, 131072>>();
            book->clear(1, 1);
            (void)book->add_order(1, protocol::Side::BUY, 99'998, 100);
            (void)book->add_order(2, protocol::Side::SELL, 100'002, 100);

            OuchEnterOrderTemplate tmpl;
            tmpl.init(1, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 1, 1, 1001);

            std::array<uint8_t, 128> pkt_up{};
            std::array<uint8_t, 128> pkt_dn{};
            std::size_t len_up = 0;
            std::size_t len_dn = 0;
            {
                MoldUdp64PacketBuilder b(pkt_up.data(), pkt_up.size(), "RCUBENCH01", 10);
                ItchOrderReplace r1{1, 0, 100, 1, 1, 100, 100'000};
                ItchOrderReplace r2{1, 0, 101, 2, 2, 100, 100'004};
                (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                    return ItchEncoder::encode_order_replace(r1, p, c);
                });
                (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                    return ItchEncoder::encode_order_replace(r2, p, c);
                });
                len_up = b.finalize();
            }
            {
                MoldUdp64PacketBuilder b(pkt_dn.data(), pkt_dn.size(), "RCUBENCH01", 12);
                ItchOrderReplace r1{1, 0, 102, 1, 1, 100, 99'998};
                ItchOrderReplace r2{1, 0, 103, 2, 2, 100, 100'002};
                (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                    return ItchEncoder::encode_order_replace(r1, p, c);
                });
                (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                    return ItchEncoder::encode_order_replace(r2, p, c);
                });
                len_dn = b.finalize();
            }

            std::atomic<bool> stop_ctrl{false};
            std::atomic<uint64_t> published{0};
            std::thread ctrl_thr;

            rcu->register_reader();
            if (enable_flood) {
                ctrl_thr = std::thread([&]() {
                    uint64_t seq = 2;
                    while (!stop_ctrl.load(std::memory_order_acquire)) {
                        // ~1,000 updates/sec (1 ms cadence)
                        std::this_thread::sleep_for(std::chrono::microseconds(1000));
                        LiveStrategyParams next{
                            .half_spread_ticks = 2 + static_cast<int64_t>(seq & 3ULL),
                            .quote_qty = 10,
                            .max_collar_bps = 500,
                            .version_tag = seq,
                        };
                        const uint64_t ver = rcu->publish(next);
                        if (ver > 0) {
                            (void)cp->submit_command(ControlRequest{
                                .cmd_id = seq,
                                .expected_version = 0,
                                .aux_u64 = ver,
                                .op = ControlOpCode::RCU_SWAP_NOTIFY,
                            });
                            published.fetch_add(1, std::memory_order_relaxed);
                            ++seq;
                        }
                    }
                });
            }

            constexpr uint64_t kWarmup = 100'000;
            constexpr uint64_t kTicks = 2'000'000;
            LatencyHistogram hist;
            LatencyHistogram hist_batch;  // per-tick average over 16-tick batches (~1 ns res)
            constexpr uint64_t kT2tBatch = 16;
            uint64_t batch_ticks = 0;
            uint64_t total_ns = 0;
            uint64_t sink = 0;

            {
                memory::ScopedNoAlloc no_alloc(true);
                for (uint64_t i = 0; i < kWarmup + kTicks; ++i) {
                    const uint8_t* pkt = ((i & 1ULL) == 0) ? pkt_up.data() : pkt_dn.data();
                    const std::size_t plen = ((i & 1ULL) == 0) ? len_up : len_dn;

                    const uint64_t t0 = clk.read_ticks_serialized();
                    // 1. Decode MoldUDP64/ITCH & update L3OrderBook
                    (void)MoldUdp64Decoder::decode_itch_packet(
                        pkt, plen, i, 1,
                        [&](uint64_t, uint16_t, const ItchDecoded& m) noexcept {
                            if (m.type == ItchMsgType::ORDER_REPLACE) {
                                (void)book->replace_order(m.order_replace.orig_order_ref,
                                                          m.order_replace.new_order_ref,
                                                          m.order_replace.price_ticks,
                                                          static_cast<int64_t>(m.order_replace.shares));
                            }
                        });
                    // 2. Read RCU live parameters (zero-lock acquire load!)
                    const LiveStrategyParams& params = rcu->active();
                    const auto tob = book->top_of_book();
                    const int64_t mid = tob.mid_price_ticks();
                    const int64_t bid_px = mid - params.half_spread_ticks;
                    // 3. Inline 7-check Risk Gate
                    const RiskOrderRequest req{
                        .client_order_id = i + 1,
                        .now_ns = 1'000'000ULL + i,
                        .price_ticks = bid_px,
                        .qty = params.quote_qty,
                        .instrument_id = 1,
                        .account_id = 0,
                        .strategy_id = 1,
                        .side = protocol::Side::BUY,
                        .action = protocol::OrderAction::NEW,
                    };
                    if (LLTS_LIKELY(risk->check_and_reserve(req) == kRiskOk)) {
                        const uint8_t* frame = tmpl.patch(i + 1, protocol::Side::BUY,
                                                          static_cast<uint32_t>(params.quote_qty),
                                                          bid_px);
                        sink += frame[11];
                    }
                    // 4. Control plane safepoint poll (1 L1 load when empty!) + RCU quiescent state
                    (void)cp->poll_one(
                        i,
                        [](const ControlRequest&, uint64_t, uint32_t&, uint64_t&) noexcept {
                            return ControlAckStatus::OK;
                        },
                        [](const ControlAppliedRecord&) noexcept {});
                    rcu->quiescent_state();

                    const uint64_t t1 = clk.read_ticks_serialized();
                    if (i >= kWarmup) {
                        const uint64_t dt = clk.delta_ticks_to_ns(t1 - t0);
                        total_ns += dt;
                        hist.record(dt);
                        batch_ticks += (t1 - t0);
                        if (((i - kWarmup) % kT2tBatch) == kT2tBatch - 1U) {
                            hist_batch.record(clk.delta_ticks_to_ns(batch_ticks) / kT2tBatch);
                            batch_ticks = 0;
                        }
                    }
                    if ((i & 4095U) == 4095U) {
                        risk->set_position_state(1, 0, 0, 0);
                    }
                }
            }

            rcu->unregister_reader();
            stop_ctrl.store(true, std::memory_order_release);
            if (ctrl_thr.joinable()) {
                ctrl_thr.join();
            }
            do_not_optimize(sink);
            out_sum = hist.summary();
            out_batch_sum = hist_batch.summary();
            out_avg_ns = static_cast<double>(total_ns) / static_cast<double>(kTicks);
            out_updates_applied = published.load();
        };

        // Alternate baseline / flood trials and report the per-metric MEDIAN across trials, so
        // a single OS scheduling hiccup (thread migration, E-core wake) cannot swing the result.
        constexpr int kTrials = 7;
        std::array<LatencySummary, kTrials> base_s{};
        std::array<LatencySummary, kTrials> base_b{};
        std::array<LatencySummary, kTrials> flood_s{};
        std::array<LatencySummary, kTrials> flood_b{};
        std::array<double, kTrials> base_avg{};
        std::array<double, kTrials> flood_avg{};
        uint64_t flood_upd_total = 0;
        for (int t = 0; t < kTrials; ++t) {
            uint64_t upd = 0;
            run_t2t_trial(false, base_s[static_cast<std::size_t>(t)],
                          base_b[static_cast<std::size_t>(t)],
                          base_avg[static_cast<std::size_t>(t)], upd);
            run_t2t_trial(true, flood_s[static_cast<std::size_t>(t)],
                          flood_b[static_cast<std::size_t>(t)],
                          flood_avg[static_cast<std::size_t>(t)], upd);
            flood_upd_total += upd;
        }
        auto med_u = [](std::array<uint64_t, kTrials> v) {
            std::sort(v.begin(), v.end());
            return v[kTrials / 2];
        };
        auto med_d = [](std::array<double, kTrials> v) {
            std::sort(v.begin(), v.end());
            return v[kTrials / 2];
        };
        auto median_summary = [&](const std::array<LatencySummary, kTrials>& arr) {
            LatencySummary m{};
            std::array<uint64_t, kTrials> v{};
            auto pick = [&](uint64_t LatencySummary::*f) {
                for (std::size_t k = 0; k < kTrials; ++k) {
                    v[k] = arr[k].*f;
                }
                return med_u(v);
            };
            m.min_ns = pick(&LatencySummary::min_ns);
            m.p50_ns = pick(&LatencySummary::p50_ns);
            m.p90_ns = pick(&LatencySummary::p90_ns);
            m.p99_ns = pick(&LatencySummary::p99_ns);
            m.p999_ns = pick(&LatencySummary::p999_ns);
            m.max_ns = pick(&LatencySummary::max_ns);
            return m;
        };
        const LatencySummary bs = median_summary(base_s);
        const LatencySummary bb = median_summary(base_b);
        const LatencySummary fs = median_summary(flood_s);
        const LatencySummary fb = median_summary(flood_b);
        const double b_avg = med_d(base_avg);
        const double f_avg = med_d(flood_avg);

        auto pct = [](uint64_t base, uint64_t flood) {
            return (base > 0) ? (static_cast<double>(static_cast<int64_t>(flood) -
                                                     static_cast<int64_t>(base)) *
                                 100.0 / static_cast<double>(base))
                              : 0.0;
        };

        std::printf("  (median of %d alternating trials x 2,000,000 ticks each)\n", kTrials);
        print_row("Baseline T2T single-shot (0 cmd/s)", bs, 1000.0 / b_avg);
        print_row("RCU Flood T2T single-shot (1,000 cmd/s)", fs, 1000.0 / f_avg);
        print_row("Baseline T2T batched/16 (0 cmd/s)", bb, 1000.0 / b_avg);
        print_row("RCU Flood T2T batched/16 (1,000 cmd/s)", fb, 1000.0 / f_avg);
        std::printf("  --> Avg: Base=%.2f ns vs Flood=%.2f ns (%+.2f%%) | P99.9 Delta single=%+.2f%% "
                    "batched=%+.2f%% | P99 Delta batched=%+.2f%% | RCU Publishes=%llu (%.0f/trial)\n",
                    b_avg, f_avg, (f_avg - b_avg) * 100.0 / b_avg, pct(bs.p999_ns, fs.p999_ns),
                    pct(bb.p999_ns, fb.p999_ns), pct(bb.p99_ns, fb.p99_ns),
                    static_cast<unsigned long long>(flood_upd_total),
                    static_cast<double>(flood_upd_total) / kTrials);
        std::printf("  --> Per-trial batched P99.9 (base/flood ns):");
        for (std::size_t k = 0; k < kTrials; ++k) {
            std::printf(" %llu/%llu", static_cast<unsigned long long>(base_b[k].p999_ns),
                        static_cast<unsigned long long>(flood_b[k].p999_ns));
        }
        std::printf("\n\n");
    }

    // -------------------------------------------------------------------------
    // 3. Persistence Benchmark: AsyncMmap vs StrictWal (msync MS_SYNC)
    // -------------------------------------------------------------------------
    std::printf("[3] MmapSegmentedJournal Durability Comparison: AsyncMmap vs StrictWal (msync MS_SYNC)\n");
    {
        const std::string dir_async =
            "/tmp/llts_p2_bench_async_" + std::to_string(::getpid());
        const std::string dir_wal =
            "/tmp/llts_p2_bench_wal_" + std::to_string(::getpid());
        std::error_code ec;
        std::filesystem::remove_all(dir_async, ec);
        std::filesystem::remove_all(dir_wal, ec);

        WalOrderIntentRecord rec{};
        rec.instrument_id = 1;
        rec.price_ticks = 100'000;
        rec.qty = 10;
        rec.side = static_cast<uint8_t>(protocol::Side::BUY);
        rec.action = static_cast<uint8_t>(protocol::OrderAction::NEW);

        // 3a. AsyncMmap (500,000 records, 64 MB pre-allocated segment)
        {
            MmapSegmentedJournal j;
            (void)j.open({dir_async, 64U * 1024U * 1024U, DurabilityMode::AsyncMmap, false}, 1, 1000ULL);
            constexpr uint64_t kAsyncN = 500'000;
            LatencyHistogram h;
            const uint64_t t0 = clk.now_ns_serialized();
            for (uint64_t i = 1; i <= kAsyncN; ++i) {
                rec.client_order_id = i;
                const bool sample = ((i % 31U) == 0);
                const uint64_t s0 = sample ? clk.read_ticks_serialized() : 0;
                (void)j.append_pod(i, SegmentedRecordKind::ORDER_INTENT_WAL, rec);
                if (sample) {
                    const uint64_t s1 = clk.read_ticks_serialized();
                    h.record(clk.delta_ticks_to_ns(s1 - s0));
                }
            }
            const uint64_t t1 = clk.now_ns_serialized();
            const double avg_ns = static_cast<double>(t1 - t0) / static_cast<double>(kAsyncN);
            const double mops = (static_cast<double>(kAsyncN) / (static_cast<double>(t1 - t0) / 1e9)) / 1e6;
            print_row("AsyncMmap (64B WAL + HW CRC32C)", h.summary(), mops);
            std::printf("  --> Avg=%.2f ns/rec | Unflushed before sync=%llu recs (%.2f MB)\n",
                        avg_ns, static_cast<unsigned long long>(j.unflushed_records()),
                        static_cast<double>(j.unflushed_bytes()) / (1024.0 * 1024.0));
            j.close();
        }

        // 3b. StrictWal (msync MS_SYNC per record, 1,000 records)
        {
            MmapSegmentedJournal j;
            (void)j.open({dir_wal, 4U * 1024U * 1024U, DurabilityMode::StrictWal, false}, 1, 1000ULL);
            constexpr uint64_t kWalN = 1'000;
            LatencyHistogram h;
            const uint64_t t0 = clk.now_ns_serialized();
            for (uint64_t i = 1; i <= kWalN; ++i) {
                rec.client_order_id = i;
                const uint64_t s0 = clk.read_ticks_serialized();
                (void)j.append_pod(i, SegmentedRecordKind::ORDER_INTENT_WAL, rec);
                const uint64_t s1 = clk.read_ticks_serialized();
                h.record(clk.delta_ticks_to_ns(s1 - s0));
            }
            const uint64_t t1 = clk.now_ns_serialized();
            const double avg_us =
                (static_cast<double>(t1 - t0) / static_cast<double>(kWalN)) / 1000.0;
            const auto st = h.summary();
            print_row("StrictWal (msync MS_SYNC per order)", st);
            std::printf("  --> Avg=%.2f us/order | P50=%.2f us | P99=%.2f us | P99.9=%.2f us\n\n",
                        avg_us, static_cast<double>(st.p50_ns) / 1000.0,
                        static_cast<double>(st.p99_ns) / 1000.0,
                        static_cast<double>(st.p999_ns) / 1000.0);
            j.close();
        }

        std::filesystem::remove_all(dir_async, ec);
        std::filesystem::remove_all(dir_wal, ec);
    }

    // -------------------------------------------------------------------------
    // 4. Warm Restart Benchmark:
    //    10,000 Open Orders (Snapshot) + 1,000,000 Tail Journal Events + 3-Way Reconcile
    // -------------------------------------------------------------------------
    std::printf("[4] Warm Restart Speed: 10,000 Open Orders + 1,000,000 Tail Journal Events + 3-Way Reconcile\n");
    {
        const std::string wr_dir =
            "/tmp/llts_p2_bench_warmrestart_" + std::to_string(::getpid());
        const std::string j_dir = wr_dir + "/journal";
        const std::string snap_path = wr_dir + "/snapshot.lltssnp";
        std::error_code ec;
        std::filesystem::remove_all(wr_dir, ec);
        std::filesystem::create_directories(j_dir, ec);

        // Setup: 10,000 open orders in Snapshot at journal_seq = 500,000
        StateSnapshot snap{};
        snap.snapshot_id = 1;
        snap.created_ts_ns = 1'000'000ULL;
        snap.journal_seq = 500'000ULL;
        snap.instruments.push_back(InstrumentLedgerSnap{
            .instrument_id = 1,
            .confirmed_pos = 1'250,
            .pending_buy = 50'000,
            .pending_sell = 50'000,
            .cash_ticks = -125'000'000,
        });
        snap.open_orders.reserve(10'000);

        ExchangeSimulator::VenueOpenOrdersSnapshot venue_open{};
        venue_open.orders.reserve(10'050);

        for (uint64_t i = 1; i <= 10'000; ++i) {
            const protocol::Side side = ((i & 1ULL) == 0) ? protocol::Side::BUY : protocol::Side::SELL;
            const int64_t px = (side == protocol::Side::BUY) ? 99'990 : 100'010;
            snap.open_orders.push_back(OpenOrderSnap{
                .client_order_id = i,
                .exchange_order_ref = 100'000 + i,
                .instrument_id = 1,
                .price_ticks = px,
                .orig_qty = 10,
                .leaves_qty = 10,
                .reserved_qty = 10,
                .side = static_cast<uint8_t>(side),
                .state = static_cast<uint8_t>(OrderState::WORKING),
                .ack_received = 1,
            });
            // Keep 9,950 on venue, turn 50 into ghost orders for reconciler to clean up!
            if (i <= 9'950) {
                venue_open.orders.push_back(ExchangeSimulator::VenueOpenOrder{
                    .client_order_id = i,
                    .exchange_order_ref = 100'000 + i,
                    .instrument_id = 1,
                    .side = side,
                    .price_ticks = px,
                    .orig_qty = 10,
                    .cum_qty = 0,
                    .leaves_qty = 10,
                });
            }
        }
        // Add 50 orphan orders on venue
        for (uint64_t i = 1; i <= 50; ++i) {
            venue_open.orders.push_back(ExchangeSimulator::VenueOpenOrder{
                .client_order_id = 900'000'000ULL + i,
                .exchange_order_ref = 900'000'000ULL + i,
                .instrument_id = 1,
                .side = protocol::Side::BUY,
                .price_ticks = 99'980,
                .orig_qty = 5,
                .cum_qty = 0,
                .leaves_qty = 5,
            });
        }
        // Add 50 missing Drop Copy fills
        std::vector<ExchangeSimulator::DropCopyRecord> drop_copy;
        drop_copy.reserve(50);
        for (uint64_t i = 1; i <= 50; ++i) {
            drop_copy.push_back(ExchangeSimulator::DropCopyRecord{
                .drop_copy_seq = i,
                .ts_ns = 2'000'000ULL + i,
                .client_order_id = 9'950 + i,
                .exchange_order_ref = 109'950 + i,
                .exec_id = 800'000'000ULL + i,
                .instrument_id = 1,
                .side = (((9'950 + i) & 1ULL) == 0) ? protocol::Side::BUY : protocol::Side::SELL,
                .exec_type = protocol::ExecType::FILL,
                .price_ticks = 100'000,
                .exec_qty = 10,
                .leaves_qty = 0,
            });
        }

        (void)SnapshotManager::save_file(snap_path, snap);

        // Write 1,000,000 tail journal events (seq 500,001 .. 1,500,000) into rolling mmap segments!
        {
            MmapSegmentedJournal j;
            (void)j.open({j_dir, 32U * 1024U * 1024U, DurabilityMode::AsyncMmap, false},
                         500'001ULL, 1'000'000ULL);
            // 500,000 New + 500,000 Cancel cycles on rotating ClOrdIDs so OMS replays 1M real ops!
            WalOrderIntentRecord wi{};
            wi.instrument_id = 1;
            wi.price_ticks = 100'000;
            wi.qty = 5;
            wi.side = static_cast<uint8_t>(protocol::Side::BUY);
            wi.action = static_cast<uint8_t>(protocol::OrderAction::NEW);

            WalExecAppliedRecord er{};
            er.instrument_id = 1;
            er.exec_type = static_cast<uint8_t>(protocol::ExecType::CANCELED);
            er.side = static_cast<uint8_t>(protocol::Side::BUY);

            for (uint64_t k = 1; k <= 500'000; ++k) {
                const uint64_t cid = 100'000ULL + k;
                wi.client_order_id = cid;
                (void)j.append_pod(1'000'000ULL + k * 2, SegmentedRecordKind::ORDER_INTENT_WAL, wi);
                er.client_order_id = cid;
                (void)j.append_pod(1'000'000ULL + k * 2 + 1, SegmentedRecordKind::ORDER_EXEC_APPLIED,
                                   er);
            }
            j.close();
        }

        // Timed Warm Restart + 1M Tail Replay + 3-Way Reconciliation!
        auto risk = std::make_unique<InlinePreTradeRisk<>>();
        auto ks = std::make_unique<MultiLayerKillSwitch<>>();
        ReconcilableOmsLedger ledger(1U << 20, 65536);

        const uint64_t w0 = clk.now_ns_serialized();
        const auto rep = ThreeWayReconciler::warm_restart_and_reconcile(
            snap_path, j_dir, 1, venue_open, drop_copy, ledger, *risk, *ks,
            OrphanPolicy::AUTO_CANCEL);
        const uint64_t w1 = clk.now_ns_serialized();

        const double total_ms = static_cast<double>(w1 - w0) / 1e6;
        const double events_per_sec =
            (static_cast<double>(rep.journal_records_replayed) / (total_ms / 1000.0)) / 1e6;

        std::printf(
            "  Warm Restart Total: %.2f ms (Target < 200 ms) | Replay Rate: %.2f M events/s\n",
            total_ms, events_per_sec);
        std::printf(
            "  --> SnapshotOrders=10,000 | JournalReplayed=%llu | MissingFills=%llu | Orphans=%llu | "
            "Ghosts=%llu | Unknown=%u | Clean=%s\n",
            static_cast<unsigned long long>(rep.journal_records_replayed),
            static_cast<unsigned long long>(rep.missing_fills_applied),
            static_cast<unsigned long long>(rep.orphan_orders_detected),
            static_cast<unsigned long long>(rep.ghost_orders_closed),
            rep.remaining_unknown_orders,
            rep.exposure_consistent ? "YES" : "NO");

        std::filesystem::remove_all(wr_dir, ec);
    }

    return 0;
}
