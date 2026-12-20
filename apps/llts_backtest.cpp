// llts_backtest - Phase 6 deterministic microstructure backtester CLI.
//
//   llts_backtest record --out FILE [--steps N] [--seed S]
//   llts_backtest run    [--in FILE | --steps N] [--strategy mm|taker] [--venue full|L3|L2-front|L2-prorata|L2-back]
//                        [--latency zero|measured|<one-way ns>] [--fills-csv PATH]
//   llts_backtest study  [--in FILE | --steps N] [--out-dir DIR]
//
// `study` runs the standard Phase 6 matrix (strategy x queue model x latency, plus an order-latency
// sweep) and writes DIR/fills.csv (one row per fill with markouts) and DIR/runs.csv (one row per
// run); tools/markout/markout_report.py turns them into the website charts and tables.

#include <sys/stat.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "llts/backtest/market_recording.hpp"
#include "llts/backtest/scenarios.hpp"
#include "llts/backtest/study.hpp"

using namespace llts;
using namespace llts::backtest;

namespace {

struct Args {
    std::string cmd;
    std::string in;
    std::string out;
    std::string out_dir{"phase6-study"};
    std::string strategy{"mm"};
    std::string venue{"L3"};
    std::string latency{"measured"};
    std::string fills_csv;
    uint64_t steps{1'000'000};
    uint64_t seed{0x51A7'C0DE'0006ULL};
};

std::string hex(const common::Sha256::Digest& d) {
    char h[65];
    common::Sha256::to_hex(d, h);
    return std::string(h);
}

bool parse_venue(const std::string& s, VenueModel& v) {
    for (VenueModel m : {VenueModel::FULL, VenueModel::L3, VenueModel::L2_FRONT, VenueModel::L2_PRORATA, VenueModel::L2_BACK}) {
        if (s == to_string(m)) {
            v = m;
            return true;
        }
    }
    return false;
}

LatencyScenario parse_latency(const std::string& s) {
    if (s == "zero") {
        return latency_constant("zero", 0);
    }
    if (s == "measured") {
        return latency_measured();
    }
    static std::string name;
    name = s + "ns";
    return latency_constant(name.c_str(), std::strtoull(s.c_str(), nullptr, 10));
}

MarketRecording load_or_record(const Args& a) {
    MarketRecording rec{};
    if (!a.in.empty()) {
        if (!rec.load(a.in)) {
            std::fprintf(stderr, "cannot load %s\n", a.in.c_str());
            std::exit(2);
        }
        return rec;
    }
    return record_synthetic_market(phase6_recording(a.steps, a.seed));
}

void print_header() {
    std::printf("%-6s %-11s %-9s %8s %8s %6s %7s %7s %7s %7s %7s %7s %9s %9s\n", "strat", "venue", "latency",
                "events", "fills", "aggr%", "qty", "edge", "mo1ms", "mo10ms", "mo100ms", "mo1s", "MTM(tk)", "Mev/s");
}

void print_row(const RunOutput& r) {
    const auto& g = r.summary.g[4];
    const double aggr = r.fills.empty() ? 0.0
                                        : 100.0 * static_cast<double>(r.stats.aggressive_fills) /
                                              static_cast<double>(r.fills.size());
    std::printf("%-6s %-11s %-9s %8llu %8zu %5.1f%% %7lld %7.3f %7.3f %7.3f %7.3f %7.3f %9lld %9.2f\n", r.strategy.c_str(),
                r.venue.c_str(), r.latency.c_str(), static_cast<unsigned long long>(r.stats.market_events), r.fills.size(),
                aggr, static_cast<long long>(g.qty), g.edge_ticks(), g.markout_ticks(2), g.markout_ticks(3),
                g.markout_ticks(4), g.markout_ticks(5), static_cast<long long>(r.mtm_pnl_ticks),
                r.wall_ns == 0 ? 0.0 : static_cast<double>(r.stats.market_events) * 1e3 / static_cast<double>(r.wall_ns));
}

template <typename StrategyT>
RunOutput run_named(const MarketRecording& rec, const std::string& strat, const StrategyT& proto,
                    const core::PipelineConfig& pcfg, VenueModel vm, const LatencyScenario& lat) {
    return run_backtest(rec, strat.c_str(), proto, pcfg, vm, lat);
}

RunOutput run_strategy(const MarketRecording& rec, const std::string& strat, VenueModel vm, const LatencyScenario& lat) {
    if (strat == "taker") {
        return run_named(rec, strat, strategy::ImbalanceTaker(phase6_taker_config()),
                         phase6_pipeline_config(2, exec::OuchTif::IOC), vm, lat);
    }
    return run_named(rec, "mm", strategy::InventorySkewedMarketMaker(phase6_mm_config()), phase6_pipeline_config(1), vm,
                     lat);
}

void append_run_csv(const std::string& path, const RunOutput& r, bool first) {
    std::FILE* f = std::fopen(path.c_str(), first ? "wb" : "ab");
    if (f == nullptr) {
        return;
    }
    if (first) {
        std::fprintf(f,
                     "strategy,venue,latency,events,fills,passive,aggressive,qty,orders,position,mtm_pnl_ticks,edge,"
                     "mo_1ms,mo_10ms,mo_100ms,mo_1s,wall_ms,events_per_sec,markout_ns_per_fill,sha256\n");
    }
    const auto& g = r.summary.g[4];
    std::fprintf(f, "%s,%s,%s,%llu,%zu,%llu,%llu,%lld,%llu,%lld,%lld,%.4f,%.4f,%.4f,%.4f,%.4f,%.3f,%.0f,%.2f,%s\n",
                 r.strategy.c_str(), r.venue.c_str(), r.latency.c_str(),
                 static_cast<unsigned long long>(r.stats.market_events), r.fills.size(),
                 static_cast<unsigned long long>(r.stats.passive_fills),
                 static_cast<unsigned long long>(r.stats.aggressive_fills), static_cast<long long>(g.qty),
                 static_cast<unsigned long long>(r.orders_sent), static_cast<long long>(r.digest.position),
                 static_cast<long long>(r.mtm_pnl_ticks), g.edge_ticks(), g.markout_ticks(2), g.markout_ticks(3),
                 g.markout_ticks(4), g.markout_ticks(5), static_cast<double>(r.wall_ns) / 1e6,
                 r.wall_ns == 0 ? 0.0 : static_cast<double>(r.stats.market_events) * 1e9 / static_cast<double>(r.wall_ns),
                 r.fills.empty() ? 0.0 : static_cast<double>(r.markout_ns) / static_cast<double>(r.fills.size()),
                 hex(r.digest.sha).c_str());
    std::fclose(f);
}

int cmd_record(const Args& a) {
    if (a.out.empty()) {
        std::fprintf(stderr, "record: --out FILE required\n");
        return 2;
    }
    const auto rec = record_synthetic_market(phase6_recording(a.steps, a.seed));
    if (!rec.save(a.out)) {
        std::fprintf(stderr, "cannot write %s\n", a.out.c_str());
        return 1;
    }
    std::printf("recorded %zu tape ops, %zu ITCH datagrams (%llu msgs), %.3f s of market, sha256=%s -> %s\n",
                rec.tape.size(), rec.md.size(), static_cast<unsigned long long>(rec.itch_msgs),
                static_cast<double>(rec.last_ts() - rec.first_ts()) / 1e9, hex(rec.digest()).c_str(), a.out.c_str());
    return 0;
}

int cmd_run(const Args& a) {
    VenueModel vm{};
    if (!parse_venue(a.venue, vm)) {
        std::fprintf(stderr, "unknown --venue %s\n", a.venue.c_str());
        return 2;
    }
    const auto rec = load_or_record(a);
    const auto r = run_strategy(rec, a.strategy, vm, parse_latency(a.latency));
    print_header();
    print_row(r);
    std::printf("sha256=%s orders=%llu md_delivered=%llu exec_delivered=%llu wall=%.1f ms\n", hex(r.digest.sha).c_str(),
                static_cast<unsigned long long>(r.orders_sent), static_cast<unsigned long long>(r.stats.md_delivered),
                static_cast<unsigned long long>(r.stats.exec_delivered), static_cast<double>(r.wall_ns) / 1e6);
    if (!a.fills_csv.empty()) {
        (void)write_markout_csv(a.fills_csv, "strategy,venue,latency", r.strategy + "," + r.venue + "," + r.latency,
                                r.fills, r.markouts, false);
    }
    return 0;
}

int cmd_study(const Args& a) {
    ::mkdir(a.out_dir.c_str(), 0755);
    const auto rec = load_or_record(a);
    std::printf("Phase 6 study: %zu tape ops, %zu ITCH datagrams (%llu msgs), %.3f s of market, recording sha256=%s\n",
                rec.tape.size(), rec.md.size(), static_cast<unsigned long long>(rec.itch_msgs),
                static_cast<double>(rec.last_ts() - rec.first_ts()) / 1e9, hex(rec.digest()).c_str());
    const std::string fills_csv = a.out_dir + "/fills.csv";
    const std::string runs_csv = a.out_dir + "/runs.csv";
    bool first = true;
    print_header();
    auto emit = [&](const RunOutput& r) {
        print_row(r);
        (void)write_markout_csv(fills_csv, "strategy,venue,latency", r.strategy + "," + r.venue + "," + r.latency,
                                r.fills, r.markouts, !first);
        append_run_csv(runs_csv, r, first);
        first = false;
    };
    const VenueModel models[] = {VenueModel::FULL, VenueModel::L3, VenueModel::L2_FRONT, VenueModel::L2_PRORATA,
                                 VenueModel::L2_BACK};
    const LatencyScenario lats[] = {latency_constant("zero", 0), latency_measured()};
    for (const char* strat : {"mm", "taker"}) {
        for (const auto& lat : lats) {
            for (VenueModel vm : models) {
                emit(run_strategy(rec, strat, vm, lat));
            }
        }
        // order/md latency sweep (constant one-way on every path) on the full-visibility venue and
        // on the L3 queue model
        const LatencyScenario sweep[] = {latency_constant("1us", 1'000), latency_constant("10us", 10'000),
                                         latency_constant("100us", 100'000), latency_constant("1ms", 1'000'000)};
        for (const auto& lat : sweep) {
            emit(run_strategy(rec, strat, VenueModel::FULL, lat));
            emit(run_strategy(rec, strat, VenueModel::L3, lat));
        }
    }
    std::printf("wrote %s and %s\n", fills_csv.c_str(), runs_csv.c_str());
    return 0;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr,
                     "usage:\n  %s record --out FILE [--steps N] [--seed S]\n"
                     "  %s run [--in FILE|--steps N] [--strategy mm|taker] [--venue full|L3|L2-front|L2-prorata|L2-back]\n"
                     "         [--latency zero|measured|NS] [--fills-csv PATH]\n"
                     "  %s study [--in FILE|--steps N] [--out-dir DIR]\n",
                     argv[0], argv[0], argv[0]);
        return 2;
    }
    Args a{};
    a.cmd = argv[1];
    for (int i = 2; i < argc; ++i) {
        const std::string k = argv[i];
        auto val = [&]() -> std::string { return i + 1 < argc ? std::string(argv[++i]) : std::string(); };
        if (k == "--in") {
            a.in = val();
        } else if (k == "--out") {
            a.out = val();
        } else if (k == "--out-dir") {
            a.out_dir = val();
        } else if (k == "--strategy") {
            a.strategy = val();
        } else if (k == "--venue") {
            a.venue = val();
        } else if (k == "--latency") {
            a.latency = val();
        } else if (k == "--fills-csv") {
            a.fills_csv = val();
        } else if (k == "--steps") {
            a.steps = std::strtoull(val().c_str(), nullptr, 10);
        } else if (k == "--seed") {
            a.seed = std::strtoull(val().c_str(), nullptr, 0);
        } else {
            std::fprintf(stderr, "unknown option %s\n", k.c_str());
            return 2;
        }
    }
    if (a.cmd == "record") {
        return cmd_record(a);
    }
    if (a.cmd == "run") {
        return cmd_run(a);
    }
    if (a.cmd == "study") {
        return cmd_study(a);
    }
    std::fprintf(stderr, "unknown command %s\n", a.cmd.c_str());
    return 2;
}
