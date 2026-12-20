// LLTS Phase 6 benchmarks (Apple M3): microstructure backtester, markout, chaos suite.
//
//   bench_phase6 [--steps N] [--trials N]
//
//   [1] recording: synthetic L3 tape generation (Phase 1 flow -> ExchangeSimulator -> ITCH)
//   [2] backtest throughput, real MM strategy + OMS + risk, measured latency distributions:
//       queue venue (L3 exact, L2 pro-rata) and full-visibility venue (ExchangeSimulator replay).
//       Reported as market datagram events/s and ITCH messages/s; whole run batch-timed,
//       median of trials. Every trial's SHA-256 must be identical (determinism check).
//   [3] markout: per-fill cost of the 6-horizon mid markout sweep (+ group summary),
//       batch-timed over all fills x repetitions, median of trials
//   [4] chaos suite: wall time of the in-process node scenarios (events/s) and of the full
//       21-scenario llts_chaos run (separate process), median of trials
//
// Timer: steady_clock / cntvct_el0 tick ~41.67 ns on M3: everything here is batch-timed over
// >= 10 ms, so quantisation is irrelevant.

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "llts/backtest/markout.hpp"
#include "llts/backtest/scenarios.hpp"
#include "llts/backtest/study.hpp"
#include "tests/chaos/chaos_node.hpp"

#ifndef LLTS_CHAOS_PATH
#error "LLTS_CHAOS_PATH must point at the llts_chaos binary"
#endif

using namespace llts;
using namespace llts::backtest;

namespace {

uint64_t g_steps = 1'000'000;
int g_trials = 5;

double median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    return v[v.size() / 2];
}

template <typename F>
double secs(F&& f) {
    const auto t0 = std::chrono::steady_clock::now();
    f();
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
}

std::string hex8(const common::Sha256::Digest& d) {
    char b[17];
    for (int i = 0; i < 8; ++i) {
        std::snprintf(b + 2 * i, 3, "%02x", d[static_cast<std::size_t>(i)]);
    }
    return b;
}

}  // namespace

int main(int argc, char** argv) {
    for (int i = 1; i < argc; ++i) {
        if (std::strcmp(argv[i], "--steps") == 0 && i + 1 < argc) {
            g_steps = std::strtoull(argv[++i], nullptr, 10);
        } else if (std::strcmp(argv[i], "--trials") == 0 && i + 1 < argc) {
            g_trials = std::atoi(argv[++i]);
        }
    }
    std::printf("LLTS bench_phase6  steps=%llu trials=%d (median of trials)\n", static_cast<unsigned long long>(g_steps),
                g_trials);

    // [1] recording
    MarketRecording rec;
    std::vector<double> rec_s;
    for (int t = 0; t < g_trials; ++t) {
        rec_s.push_back(secs([&] { rec = record_synthetic_market(phase6_recording(g_steps)); }));
    }
    const double rec_med = median(rec_s);
    std::printf("\n[1] recording: %zu tape ops -> %zu ITCH datagrams / %llu msgs, %.2f s market time\n", rec.tape.size(),
                rec.md.size(), static_cast<unsigned long long>(rec.itch_msgs),
                static_cast<double>(rec.tape.back().ts_ns - rec.tape.front().ts_ns) / 1e9);
    std::printf("    generate+encode: %.3f s  -> %.2f M tape ops/s\n", rec_med, static_cast<double>(rec.tape.size()) / rec_med / 1e6);

    // [2] backtest throughput
    std::printf("\n[2] backtest throughput (MM strategy, measured latency distributions)\n");
    std::printf("    %-12s %10s %12s %12s %8s %10s  %s\n", "venue", "wall s", "events/s", "ITCH msg/s", "fills", "orders",
                "sha (all trials identical?)");
    const auto mm = strategy::InventorySkewedMarketMaker(phase6_mm_config());
    const auto pcfg = phase6_pipeline_config();
    const auto lat = latency_measured();
    RunOutput keep{};
    for (VenueModel vm : {VenueModel::L3, VenueModel::L2_PRORATA, VenueModel::FULL}) {
        std::vector<double> ws;
        std::string sha0;
        bool same = true;
        RunOutput last{};
        for (int t = 0; t < g_trials; ++t) {
            last = run_backtest(rec, "mm", mm, pcfg, vm, lat);
            ws.push_back(static_cast<double>(last.wall_ns) / 1e9);
            const std::string s = hex8(last.digest.sha);
            if (t == 0) {
                sha0 = s;
            } else if (s != sha0) {
                same = false;
            }
        }
        const double w = median(ws);
        std::printf("    %-12s %10.3f %12.3e %12.3e %8llu %10llu  %s %s\n", to_string(vm), w,
                    static_cast<double>(rec.md.size()) / w, static_cast<double>(rec.itch_msgs) / w,
                    static_cast<unsigned long long>(last.fills.size()), static_cast<unsigned long long>(last.orders_sent),
                    sha0.c_str(), same ? "(identical)" : "(MISMATCH!)");
        if (vm == VenueModel::FULL) {
            keep = std::move(last);
        }
    }

    // [3] markout cost
    {
        const std::size_t nf = keep.fills.size();
        const int reps = nf > 0 ? static_cast<int>(std::max<std::size_t>(1, 2'000'000 / nf)) : 1;
        std::vector<double> per_fill;
        std::vector<FillMarkout> m;
        MarkoutSummary sum{};
        for (int t = 0; t < g_trials; ++t) {
            const double s = secs([&] {
                for (int r = 0; r < reps; ++r) {
                    compute_markouts(keep.fills, keep.mids, m);
                    sum = MarkoutSummary{};
                    sum.build(keep.fills, m);
                }
            });
            per_fill.push_back(s * 1e9 / static_cast<double>(nf * static_cast<std::size_t>(reps)));
        }
        std::printf("\n[3] markout: %zu fills x %d horizons over %zu mid changes, %d reps per trial\n", nf,
                    static_cast<int>(kMarkoutHorizons), keep.mids.size(), reps);
        std::printf("    per fill (all horizons + group summary): %.1f ns   (%.1f ns per fill-horizon)\n", median(per_fill),
                    median(per_fill) / static_cast<double>(kMarkoutHorizons));
    }

    // [4] chaos
    {
        std::vector<double> node_s, node_evs, suite_s;
        for (int t = 0; t < g_trials; ++t) {
            chaos::NodeConfig c{};
            c.steps = 50'000;
            c.f.a_drop_ppm = 30'000;
            c.f.b_drop_ppm = 30'000;
            c.f.md_dup_ppm = 50'000;
            c.f.md_jitter_ns = 30'000;
            chaos::NodeReport r{};
            const double s = secs([&] {
                chaos::ChaosNode node(c);
                r = node.run();
            });
            node_s.push_back(s);
            node_evs.push_back(static_cast<double>(r.sim_events) / s);
            const auto t0 = std::chrono::steady_clock::now();
            const int rc = std::system(LLTS_CHAOS_PATH " > /tmp/llts_bench6_chaos.log 2>&1");
            suite_s.push_back(std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count());
            if (rc != 0) {
                std::printf("    chaos suite trial %d FAILED (rc=%d)\n", t, rc);
            }
        }
        std::printf("\n[4] chaos: in-process node (1 s market, 3%%/3%% loss + dups + jitter): %.3f s wall, %.2f M sim events/s\n",
                    median(node_s), median(node_evs) / 1e6);
        std::printf("    full suite (21 scenarios, incl. multi-process + RTL): %.2f s wall (median of %d)\n", median(suite_s),
                    g_trials);
    }
    return 0;
}
