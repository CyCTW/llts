// Phase 3 benchmarks (Apple M3, macOS)
//   1. A/B MoldUDP64 arbitration cost per packet (both lines clean / 1% independent loss)
//   2. cross-process SHM SPSC ring: one-way latency P50/P99/P99.9 (64B and 256B frames) and
//      throughput
//   3. FIX 4.4 vs OUCH 4.2-style binary: encode / decode NewOrder
//   4. HA failover time (multi-process, SIGKILL / SIGSTOP of the primary)
//   5. end-to-end multi-process tick-to-trade through the full llts_node (md-gw rx -> ord-gw tx)
//
// Timer notes: the M3 virtual counter advances in 41.67 ns steps (24 MHz). Short operations are
// timed in batches (>= 100k ops) and each figure is the median of several trials. Cross-process
// one-way latencies are single-sample differences of the same counter, so they are quantized to
// ~41.67 ns; they are reported as measured.

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "llts/exec/fix_codec.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/ha_failover_harness.hpp"

using namespace llts;
using Clock = std::chrono::steady_clock;

namespace {

double ns_since(Clock::time_point t0) {
    return std::chrono::duration<double, std::nano>(Clock::now() - t0).count();
}

double median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    return v[v.size() / 2];
}

uint64_t pctl(std::vector<uint64_t>& v, double p) {
    if (v.empty()) {
        return 0;
    }
    const auto idx = static_cast<std::size_t>(p * static_cast<double>(v.size() - 1U));
    std::nth_element(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(idx), v.end());
    return v[idx];
}

volatile uint64_t g_sink = 0;

// ------------------------------------------------------------------------------------------
// 1. A/B arbitration
// ------------------------------------------------------------------------------------------
void bench_ab() {
    std::printf("\n[1] A/B MoldUDP64 arbitration (in-process, per packet, median of 7 trials)\n");
    auto ex = std::make_unique<sim::ExchangeSimulator>(1);
    sim::SyntheticFlowGenerator flow(sim::SyntheticFlowConfig{1, 100'000, 1, 99});
    std::vector<std::vector<uint8_t>> pkts;
    ex->set_sinks([&](const uint8_t* d, std::size_t n) { pkts.emplace_back(d, d + n); }, [](const uint8_t*, std::size_t) {});
    uint64_t now = 1;
    flow.seed_initial_book(*ex, now);
    while (pkts.size() < 200'000) {
        flow.step(*ex, ++now);
    }
    const std::size_t n = pkts.size();
    for (int scenario = 0; scenario < 2; ++scenario) {
        const uint32_t drop_ppm = scenario == 0 ? 0 : 10'000;
        sim::FastPrng rng(7);
        std::vector<uint8_t> drop_a(n), drop_b(n);
        for (std::size_t i = 0; i < n; ++i) {
            drop_a[i] = rng.uniform(1'000'000) < drop_ppm ? 1 : 0;
            drop_b[i] = rng.uniform(1'000'000) < drop_ppm ? 1 : 0;
        }
        std::vector<double> trials;
        uint64_t fwd = 0, deliveries = 0;
        for (int t = 0; t < 7; ++t) {
            auto arb = std::make_unique<md::AbFeedArbiter<>>(md::AbArbiterConfig{});
            fwd = 0;
            deliveries = 0;
            auto on_fwd = [&](const uint8_t*, std::size_t len) { fwd += len; };
            const auto t0 = Clock::now();
            uint64_t ts = 1000;
            for (std::size_t i = 0; i < n; ++i) {
                ts += 1000;
                if (drop_a[i] == 0) {
                    arb->on_packet(md::FeedLine::A, pkts[i].data(), pkts[i].size(), ts, on_fwd);
                    ++deliveries;
                }
                if (drop_b[i] == 0) {
                    arb->on_packet(md::FeedLine::B, pkts[i].data(), pkts[i].size(), ts + 300, on_fwd);
                    ++deliveries;
                }
            }
            arb->poll(ts + 10'000'000, on_fwd);
            trials.push_back(ns_since(t0) / static_cast<double>(deliveries));
            g_sink = g_sink + fwd;
        }
        std::printf("  %-34s %7.1f ns per received packet (%zu packets x 2 lines, %llu deliveries)\n",
                    scenario == 0 ? "both lines clean" : "1% independent loss per line", median(trials), n,
                    static_cast<unsigned long long>(deliveries));
    }
}

// ------------------------------------------------------------------------------------------
// 2. cross-process SHM ring
// ------------------------------------------------------------------------------------------
int child_ring_producer(const char* name, uint64_t count, uint64_t pace_ns, int big) {
    ipc::ShmSpscRing ring;
    if (ring.attach(name) != ipc::AttachStatus::OK || !ring.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 2;
    }
    protocol::OrderIntent small{};
    protocol::MarketBook5Snapshot snap{};
    uint64_t next = sup::xproc_now_ns();
    for (uint64_t i = 1; i <= count; ++i) {
        if (pace_ns != 0) {
            while (sup::xproc_now_ns() < next) {
                cpu_relax();
            }
            next += pace_ns;
        }
        bool ok = false;
        while (!ok) {
            const uint64_t ts = sup::xproc_now_ns();
            if (big != 0) {
                snap.header = protocol::make_header<protocol::MarketBook5Snapshot>(i, ts);
                ok = ring.try_push(snap);
            } else {
                small.header = protocol::make_header<protocol::OrderIntent>(i, ts);
                ok = ring.try_push(small);
            }
            if (!ok) {
                cpu_relax();
            }
        }
    }
    return 0;
}

void bench_ring(const std::string& self) {
    std::printf("\n[2] cross-process SHM SPSC ring (producer and consumer are separate processes)\n");
    for (int big = 0; big < 2; ++big) {
        // latency: paced at 1 event / 2 us
        {
            char name[32];
            std::snprintf(name, sizeof(name), "/lb%05xr%d", static_cast<unsigned>(::getpid()) & 0xFFFFFU, big);
            ipc::ShmSpscRing ring;
            if (!ring.create(name, 1U << 14, 1)) {
                std::printf("  ring create failed\n");
                return;
            }
            ring.consumer_bind(static_cast<int32_t>(::getpid()));
            const uint64_t count = 300'000;
            const pid_t pid = test::spawn_exe(self, {"--ring-producer", name, std::to_string(count), "2000", std::to_string(big)});
            std::vector<uint64_t> lat;
            lat.reserve(count);
            alignas(64) uint8_t buf[256];
            std::size_t got = 0;
            while (lat.size() < count) {
                if (ring.try_pop_copy(buf, sizeof(buf), got)) {
                    const uint64_t now = sup::xproc_now_ns();
                    protocol::EventHeader h{};
                    std::memcpy(&h, buf, sizeof(h));
                    lat.push_back(now - h.ts_ns);
                } else {
                    cpu_relax();
                }
            }
            (void)test::wait_exit(pid);
            ipc::ShmRegion::unlink(name);
            // drop warm-up
            std::vector<uint64_t> v(lat.begin() + 10'000, lat.end());
            const uint64_t p50 = pctl(v, 0.5), p99 = pctl(v, 0.99), p999 = pctl(v, 0.999), mx = pctl(v, 1.0);
            std::printf("  one-way %3dB frame (paced 500k/s) P50=%4llu P99=%5llu P99.9=%6llu max=%8llu ns  (n=%zu)\n",
                        big != 0 ? 256 : 64, static_cast<unsigned long long>(p50), static_cast<unsigned long long>(p99),
                        static_cast<unsigned long long>(p999), static_cast<unsigned long long>(mx), v.size());
        }
        // throughput: unpaced, median of 3
        std::vector<double> mps;
        for (int t = 0; t < 3; ++t) {
            char name[32];
            std::snprintf(name, sizeof(name), "/lb%05xt%d", static_cast<unsigned>(::getpid()) & 0xFFFFFU, big);
            ipc::ShmSpscRing ring;
            if (!ring.create(name, 1U << 14, 1)) {
                return;
            }
            ring.consumer_bind(static_cast<int32_t>(::getpid()));
            const uint64_t count = big != 0 ? 5'000'000 : 20'000'000;
            const pid_t pid = test::spawn_exe(self, {"--ring-producer", name, std::to_string(count), "0", std::to_string(big)});
            uint64_t n = 0;
            alignas(64) uint8_t buf[256];
            std::size_t got = 0;
            Clock::time_point t0{};
            while (n < count) {
                if (ring.try_pop_copy(buf, sizeof(buf), got)) {
                    if (n == 0) {
                        t0 = Clock::now();
                    }
                    ++n;
                } else {
                    cpu_relax();
                }
            }
            const double ns = ns_since(t0);
            (void)test::wait_exit(pid);
            ipc::ShmRegion::unlink(name);
            mps.push_back(static_cast<double>(count - 1) / ns * 1e3);
        }
        const double m = median(mps);
        std::printf("  throughput %3dB frame: %7.2f M events/s (%6.2f GB/s payload), median of 3\n", big != 0 ? 256 : 64, m,
                    m * 1e6 * (big != 0 ? 256.0 : 64.0) / 1e9);
    }
}

// ------------------------------------------------------------------------------------------
// 3. FIX vs OUCH
// ------------------------------------------------------------------------------------------
void bench_codecs() {
    std::printf("\n[3] NewOrder encode / decode: FIX 4.4 tag=value vs OUCH binary (ns/op, median of 7 x 200k)\n");
    std::printf("    decode rotates over 1024 distinct pre-encoded messages so nothing is loop-invariant\n");
    constexpr int kN = 200'000;
    constexpr std::size_t kVariants = 1024;
    // pre-encoded inputs
    std::vector<std::string> fix_msgs;
    std::vector<std::array<uint8_t, 64>> ouch_msgs(kVariants);
    std::size_t fix_len = 0;
    {
        exec::fix::FixWriter w;
        for (std::size_t i = 0; i < kVariants; ++i) {
            w.begin(exec::fix::msg_type::NewOrderSingle, "LLTS", "VENUE", 100'000 + i, 1'700'000'000'000'000'000ULL + i);
            w.add_u64(exec::fix::tag::ClOrdID, 987'654'321ULL + i * 7919U);
            w.add_u64(exec::fix::tag::Symbol, 1);
            w.add_char(exec::fix::tag::Side, (i & 1U) != 0 ? '2' : '1');
            w.add_i64(exec::fix::tag::OrderQty, static_cast<int64_t>(100 + i % 7));
            w.add_char(exec::fix::tag::OrdType, '2');
            w.add_price(exec::fix::tag::Price, 1'002'500 + static_cast<int64_t>(i % 50));
            w.add_char(exec::fix::tag::TimeInForce, '0');
            fix_msgs.emplace_back(w.finish());
            fix_len = fix_msgs.back().size();
            exec::OuchEnterOrder e{};
            e.client_order_id = 987'654'321ULL + i * 7919U;
            e.side = (i & 1U) != 0 ? protocol::Side::SELL : protocol::Side::BUY;
            e.qty = static_cast<uint32_t>(100 + i % 7);
            e.instrument_id = 1;
            e.price_ticks = 1'002'500 + static_cast<int64_t>(i % 50);
            (void)exec::OuchCodec::encode_enter(e, ouch_msgs[i].data(), ouch_msgs[i].size());
        }
    }
    std::vector<double> fe, fd, oe, od;
    for (int t = 0; t < 7; ++t) {
        exec::fix::FixWriter w;
        auto t0 = Clock::now();
        for (int i = 0; i < kN; ++i) {
            w.begin(exec::fix::msg_type::NewOrderSingle, "LLTS", "VENUE", static_cast<uint64_t>(i + 1), 1'700'000'000'000'000'000ULL);
            w.add_u64(exec::fix::tag::ClOrdID, static_cast<uint64_t>(i) * 7919U);
            w.add_u64(exec::fix::tag::Symbol, 1);
            w.add_char(exec::fix::tag::Side, '1');
            w.add_i64(exec::fix::tag::OrderQty, 100);
            w.add_char(exec::fix::tag::OrdType, '2');
            w.add_price(exec::fix::tag::Price, 1'002'500 + i % 50);
            w.add_char(exec::fix::tag::TimeInForce, '0');
            const auto m = w.finish();
            g_sink = g_sink + m.size() + static_cast<uint8_t>(m[m.size() - 2]);
        }
        fe.push_back(ns_since(t0) / kN);

        exec::fix::FixMessageView v{};
        t0 = Clock::now();
        for (int i = 0; i < kN; ++i) {
            const std::string& msg = fix_msgs[static_cast<std::size_t>(i) & (kVariants - 1U)];
            std::size_t used = 0;
            (void)exec::fix::FixCodec::parse(msg.data(), msg.size(), v, used);
            int64_t px = 0;
            uint64_t id = 0;
            (void)v.get_price(exec::fix::tag::Price, px);
            (void)v.get_u64(exec::fix::tag::ClOrdID, id);
            g_sink = g_sink + static_cast<uint64_t>(px) + id;
        }
        fd.push_back(ns_since(t0) / kN);

        uint8_t buf[64];
        exec::OuchEnterOrder e{};
        e.side = protocol::Side::BUY;
        e.qty = 100;
        e.instrument_id = 1;
        t0 = Clock::now();
        for (int i = 0; i < kN; ++i) {
            e.client_order_id = static_cast<uint64_t>(i) * 7919U;
            e.price_ticks = 1'002'500 + i % 50;
            g_sink = g_sink + exec::OuchCodec::encode_enter(e, buf, sizeof(buf)) + buf[static_cast<std::size_t>(i) & 31U];
        }
        oe.push_back(ns_since(t0) / kN);
        exec::OuchInboundDecoded d{};
        t0 = Clock::now();
        for (int i = 0; i < kN; ++i) {
            const auto& m = ouch_msgs[static_cast<std::size_t>(i) & (kVariants - 1U)];
            (void)exec::OuchCodec::decode_inbound(m.data(), exec::kOuchEnterOrderSize, d);
            g_sink = g_sink + d.enter.client_order_id + static_cast<uint64_t>(d.enter.price_ticks);
        }
        od.push_back(ns_since(t0) / kN);
    }
    std::printf("  FIX  encode %6.1f ns  decode(+2 field lookups) %6.1f ns  (%zu bytes on the wire)\n", median(fe), median(fd),
                fix_len);
    std::printf("  OUCH encode %6.1f ns  decode                   %6.1f ns  (%zu bytes on the wire)\n", median(oe), median(od),
                exec::kOuchEnterOrderSize);
}

// ------------------------------------------------------------------------------------------
// 4. failover
// ------------------------------------------------------------------------------------------
void bench_failover(const std::string& self) {
    std::printf("\n[4] HA failover (2 core processes, gateway fencing, SIGKILL/SIGSTOP of primary)\n");
    for (uint64_t hb : {2'000'000ULL, 5'000'000ULL}) {
        test::ha::ChaosConfig cfg{};
        cfg.failovers = 40;
        cfg.hb_timeout_ns = hb;
        cfg.self_exe = self;
        auto r = test::ha::run_chaos(cfg);
        std::printf("  hb timeout %.0f ms: %u failovers, dup=%llu missing=%llu | fault->takeover P50=%.2f P99=%.2f max=%.2f ms | "
                    "fault->first new-epoch order P50=%.2f P99=%.2f max=%.2f ms\n",
                    static_cast<double>(hb) / 1e6, r.failovers_injected, static_cast<unsigned long long>(r.duplicates),
                    static_cast<unsigned long long>(r.missing), static_cast<double>(test::ha::pct(r.takeover_ns, 0.5)) / 1e6,
                    static_cast<double>(test::ha::pct(r.takeover_ns, 0.99)) / 1e6,
                    static_cast<double>(test::ha::pct(r.takeover_ns, 1.0)) / 1e6,
                    static_cast<double>(test::ha::pct(r.first_order_ns, 0.5)) / 1e6,
                    static_cast<double>(test::ha::pct(r.first_order_ns, 0.99)) / 1e6,
                    static_cast<double>(test::ha::pct(r.first_order_ns, 1.0)) / 1e6);
    }
}

// ------------------------------------------------------------------------------------------
// 5. full node end to end
// ------------------------------------------------------------------------------------------
void bench_node(bool spin) {
    char tag[16];
    std::snprintf(tag, sizeof(tag), "%06x", (static_cast<unsigned>(::getpid()) + (spin ? 1U : 0U)) & 0xFFFFFFU);
    const std::string run_dir = test::run_dir(std::string("node-") + tag);
    (void)std::system(("rm -rf " + run_dir).c_str());
    std::vector<std::string> args{"supervisor", "--tag", tag, "--run-dir", run_dir};
    if (spin) {
        args.emplace_back("--spin");
    }
    // silence the supervisor log
    std::fflush(stdout);
    const pid_t pid = test::spawn_exe(LLTS_NODE_PATH, args);
    char ctl_name[32];
    std::snprintf(ctl_name, sizeof(ctl_name), "/l%s_ctl", tag);
    ipc::ShmRegion ctl;
    sup::NodeControl* nc = nullptr;
    for (int i = 0; i < 60'000 && nc == nullptr; ++i) {
        if (ctl.valid() || ctl.attach(ctl_name, sizeof(sup::NodeControl), false)) {
            auto* p = reinterpret_cast<sup::NodeControl*>(ctl.header());
            if (p->magic.load() == sup::kNodeMagic) {
                nc = p;
                break;
            }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    if (nc == nullptr) {
        std::printf("  node did not come up\n");
        ::kill(pid, SIGKILL);
        (void)test::wait_exit(pid);
        return;
    }
    for (int i = 0; i < 60'000 && nc->stage.load() != 5; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    const double boot_ms = static_cast<double>(nc->stage_ts_ns[5].load() - nc->stage_ts_ns[0].load()) / 1e6;
    std::this_thread::sleep_for(std::chrono::seconds(6));
    const auto& g0 = nc->procs[sup::kSlotOrdGw0];
    const auto& g1 = nc->procs[sup::kSlotOrdGw1];
    std::printf("  %-9s boot Stage0->5 %.1f ms | OUCH gw T2T P50=%llu P99=%llu P99.9=%llu ns (orders %llu) | "
                "FIX gw T2T P50=%llu P99=%llu P99.9=%llu ns (orders %llu)\n",
                spin ? "--spin" : "default", boot_ms, static_cast<unsigned long long>(g0.stat[sup::stat::kGwT2tP50].load()),
                static_cast<unsigned long long>(g0.stat[sup::stat::kGwT2tP99].load()),
                static_cast<unsigned long long>(g0.stat[sup::stat::kGwT2tP999].load()),
                static_cast<unsigned long long>(g0.stat[sup::stat::kGwOrdersSent].load()),
                static_cast<unsigned long long>(g1.stat[sup::stat::kGwT2tP50].load()),
                static_cast<unsigned long long>(g1.stat[sup::stat::kGwT2tP99].load()),
                static_cast<unsigned long long>(g1.stat[sup::stat::kGwT2tP999].load()),
                static_cast<unsigned long long>(g1.stat[sup::stat::kGwOrdersSent].load()));
    nc->shutdown.store(1);
    (void)test::wait_exit(pid);
    (void)std::system(("rm -rf " + run_dir).c_str());
}

}  // namespace

int main(int argc, char** argv) {
    if (argc >= 6 && std::strcmp(argv[1], "--ring-producer") == 0) {
        return child_ring_producer(argv[2], std::strtoull(argv[3], nullptr, 10), std::strtoull(argv[4], nullptr, 10),
                                   std::atoi(argv[5]));
    }
    if (argc >= 5 && std::strcmp(argv[1], "--ha-core") == 0) {
        return test::ha::core_node_main(static_cast<unsigned>(std::strtoul(argv[2], nullptr, 10)), std::atoi(argv[3]),
                                        std::strtoull(argv[4], nullptr, 10));
    }
    const std::string self = test::self_path();
    const bool only_node = argc >= 2 && std::strcmp(argv[1], "--node-only") == 0;
    std::printf("LLTS Phase 3 benchmarks (hw.ncpu=%u)\n", std::thread::hardware_concurrency());
    if (!only_node) {
        bench_ab();
        bench_ring(self);
        bench_codecs();
        bench_failover(self);
    }
    std::printf("\n[5] full multi-process node (10 processes), tick-to-trade = md-gw receive -> ord-gw wire send\n");
    std::printf("    (supervisor log lines below are the node's own output)\n");
    bench_node(false);
    bench_node(true);
    std::printf("\n(sink %llu)\n", static_cast<unsigned long long>(g_sink));
    test::Leftovers::get().finish(true);
    return 0;
}
