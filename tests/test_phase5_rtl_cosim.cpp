// Phase 5 — Stage C: Verilator cycle-accurate co-simulation of rtl/llts_hw_top.sv through the
// HAL. Zero difference vs golden / SwMock / ShmDevice(process) over 1M packets, cut-through
// latency in cycles, mid-packet bank flips, back-to-back streaming, watchdog, cross stress.

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <unistd.h>

#include "llts/hal/hal_device_model.hpp"
#include "llts/hal/shm_device.hpp"
#include "tests/phase5_harness.hpp"
#include "tests/phase5_quota_harness.hpp"
#include "tests/test_framework.hpp"
#include "verilator_device.hpp"

using namespace llts;
using namespace llts::hal;
using namespace llts::p5;

namespace {

uint64_t env_u64(const char* name, uint64_t def) {
    if (const char* e = std::getenv(name)) {
        return std::strtoull(e, nullptr, 10);
    }
    return def;
}

TraceHasher::Result run_dev(HalDevice& dev, const ScenarioConfig& cfg, HalControlRegisters* st) {
    TraceHasher h;
    dev.set_sink(&h);
    DeviceTarget t(dev);
    ScenarioGen gen(cfg);
    (void)gen.run(t);
    dev.sync();
    if (st != nullptr) {
        *st = dev.read_status();
    }
    return h.finish();
}

void print(const char* who, const TraceHasher::Result& r, double s) {
    std::printf("  %-20s tx=%llu audits=%llu fired=%llu blocked=%llu  tx_sha=%.16s audit_sha=%.16s (%.2f s)\n", who,
                static_cast<unsigned long long>(r.tx_count), static_cast<unsigned long long>(r.audit_count),
                static_cast<unsigned long long>(r.per_code[1]), static_cast<unsigned long long>(r.per_code[2]),
                hex(r.tx).c_str(), hex(r.audit).c_str(), s);
}

double since(std::chrono::steady_clock::time_point t0) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
}

}  // namespace

LLTS_TEST(rtl_zero_difference_vs_golden_swmock_shm_1m_packets) {
    ScenarioConfig cfg;
    cfg.seed = 20261221;
    cfg.packets = env_u64("LLTS_P5_PACKETS", 1'000'000);

    auto t0 = std::chrono::steady_clock::now();
    TraceHasher hg;
    GoldenTarget g(&hg);
    ScenarioGen gen(cfg);
    const ScenarioStats st = gen.run(g);
    const auto golden = hg.finish();
    print("golden", golden, since(t0));
    LLTS_EXPECT_GE(st.packets, cfg.packets);

    SwMockDevice sw;
    HalControlRegisters sw_st{};
    t0 = std::chrono::steady_clock::now();
    const auto swr = run_dev(sw, cfg, &sw_st);
    print("SwMock", swr, since(t0));
    LLTS_EXPECT_TRUE(swr == golden);

    {
        ShmDevice shm;
        char prefix[24];
        std::snprintf(prefix, sizeof(prefix), "/p5r%d", static_cast<int>(::getpid()));
        LLTS_REQUIRE(shm.open(prefix, ShmDevice::Mode::PROCESS, LLTS_NODE_PATH));
        HalControlRegisters shm_st{};
        t0 = std::chrono::steady_clock::now();
        const auto r = run_dev(shm, cfg, &shm_st);
        print("ShmDevice(process)", r, since(t0));
        LLTS_EXPECT_TRUE(r == golden);
        LLTS_EXPECT_TRUE(same_status(shm_st, sw_st));
        LLTS_EXPECT_EQ(shm.close(), 0);
    }

    VerilatorDevice rtl;
    HalControlRegisters rtl_st{};
    t0 = std::chrono::steady_clock::now();
    const auto rr = run_dev(rtl, cfg, &rtl_st);
    const double secs = since(t0);
    print("VerilatorRTL", rr, secs);
    LLTS_EXPECT_TRUE(rr == golden);
    LLTS_EXPECT_TRUE(same_status(rtl_st, sw_st));
    if (!same_status(rtl_st, sw_st)) {
        const auto* a = reinterpret_cast<const uint64_t*>(&rtl_st);
        const auto* b = reinterpret_cast<const uint64_t*>(&sw_st);
        for (int i = 0; i < 16; ++i) {
            if (a[i] != b[i]) {
                std::printf("    status qword %d: rtl=%016llx sw=%016llx\n", i, static_cast<unsigned long long>(a[i]),
                            static_cast<unsigned long long>(b[i]));
            }
        }
    }
    const auto& lat = rtl.fire_latency_cycles();
    LLTS_REQUIRE(!lat.empty());
    const auto [mn, mx] = std::minmax_element(lat.begin(), lat.end());
    std::printf("  RTL: %llu cycles simulated, %.2f M cycles/s, %.0f packets/s; first-byte-in -> first-byte-out "
                "min=%u max=%u cycles over %zu fired orders\n",
                static_cast<unsigned long long>(rtl.cycles()), static_cast<double>(rtl.cycles()) / secs / 1e6,
                static_cast<double>(st.packets) / secs, *mn, *mx, lat.size());
    LLTS_EXPECT_LE(*mx, 35U);
    std::printf("  golden tx_sha256=%s\n  golden audit_sha256=%s\n", hex(golden.tx).c_str(), hex(golden.audit).c_str());
}

LLTS_TEST(rtl_streaming_back_to_back_matches_golden) {
    // Line-rate: next frame starts on the cycle after the previous tlast.
    ScenarioConfig cfg;
    cfg.seed = 77;
    cfg.packets = env_u64("LLTS_P5_PACKETS", 1'000'000) / 5;
    TraceHasher hg;
    GoldenTarget g(&hg);
    ScenarioGen gen(cfg);
    (void)gen.run(g);
    const auto golden = hg.finish();
    VerilatorDevice rtl;
    rtl.set_streaming(true);
    const auto rr = run_dev(rtl, cfg, nullptr);
    print("RTL streaming", rr, 0.0);
    LLTS_EXPECT_TRUE(rr == golden);
}

LLTS_TEST(rtl_bank_flip_injected_mid_packet_lands_on_boundary) {
    // A flip asserted while beat k (0..12) of a triggering frame is on the bus must not tear
    // the rule set: the in-flight packet completes on the old bank, then the flip commits.
    const auto decls = scenario_templates();
    uint64_t cases = 0;
    for (std::size_t k = 0; k <= 12; ++k) {
        for (int variant = 0; variant < 2; ++variant) {
            TraceHasher hr(64);
            TraceHasher hs(64);
            VerilatorDevice rtl;
            SwMockDevice sw;
            rtl.set_sink(&hr);
            sw.set_sink(&hs);
            HalDriver dr(rtl);
            HalDriver ds(sw);
            for (HalDriver* d : {&dr, &ds}) {
                d->configure(5000, 7, static_cast<uint16_t>(kIngUdpPortDefault));
                for (const auto& t : decls) {
                    d->write_template(make_order_template(t.spec));
                }
            }
            RuleProgram prog;
            prog.templates = decls;
            RuleSpec r;
            r.name = "a";
            r.instrument_id = 1;
            r.watch = WatchSide::ASK;
            r.op = CompareOp::LE;
            r.trigger_price = 1000;
            r.order_qty = 3;
            r.quota = 3;
            r.tmpl = "buy1";
            r.clordid_base = 0x77;
            prog.rules.push_back(r);
            CompiledBank bank;
            std::vector<CompileError> errs;
            LLTS_REQUIRE(RuleCompiler::compile(prog, bank, errs));
            std::array<HalTriggerRule, kRulesPerBank> empty{};
            for (HalDriver* d : {&dr, &ds}) {
                d->stage_and_flip(variant == 0 ? bank.rules : empty);  // old bank
                d->stage(d->inactive_bank(), variant == 0 ? empty : bank.rules);  // new bank (staged)
                d->heartbeat();
                d->set_arm(true);
            }
            md::ItchAddOrder a;
            a.side = protocol::Side::SELL;
            a.shares = 10;
            a.instrument_id = 1;
            a.price_ticks = 990;
            uint8_t itch[64];
            uint8_t f[256];
            const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
            const std::size_t fl = build_ingress_frame(IngressHeader{}, itch, il, f, sizeof(f));
            // RTL: flip asserted at beat k. SwMock reference: packet, then flip.
            const uint64_t flip = (static_cast<uint64_t>(2) << 32) | dr.inactive_bank();
            rtl.rx_frame_inject(f, fl, k, kHalAddrBankSelect, flip);
            sw.rx_frame(f, fl);
            sw.mmio_write(kHalAddrBankSelect, flip);
            // second packet sees the new bank on both
            rtl.rx_frame(f, fl);
            sw.rx_frame(f, fl);
            rtl.sync();
            const auto x = hr.finish();
            const auto y = hs.finish();
            LLTS_EXPECT_TRUE(x == y);
            LLTS_EXPECT_EQ(x.tx_count, 1ULL);  // exactly one order: old bank (variant 0) or new bank (variant 1)
            LLTS_EXPECT_TRUE(same_status(rtl.read_status(), sw.read_status()));
            // audit order: the fire of the old bank precedes BANK_COMMIT
            if (variant == 0) {
                const auto& au = hr.audits;
                LLTS_REQUIRE(au.size() >= 2);
                LLTS_EXPECT_EQ(au[au.size() - 2].audit_code, static_cast<uint8_t>(protocol::HwAuditCode::RULE_FIRED));
                LLTS_EXPECT_EQ(au.back().audit_code, static_cast<uint8_t>(protocol::HwAuditCode::BANK_COMMIT));
            }
            ++cases;
        }
    }
    std::printf("  %llu mid-packet flip injections (beats 0..12, fire on old / new bank): 0 torn, 0 diffs\n",
                static_cast<unsigned long long>(cases));
}

LLTS_TEST(rtl_watchdog_locks_tx_at_5ms) {
    VerilatorDevice rtl;
    TraceHasher h(4096);
    rtl.set_sink(&h);
    HalDriver drv(rtl);
    const auto decls = scenario_templates();
    for (const auto& t : decls) {
        drv.write_template(make_order_template(t.spec));
    }
    drv.heartbeat();
    drv.set_arm(true);
    Rng rng(3);
    uint64_t trips = 0;
    uint64_t expect = 0;
    for (int i = 0; i < 200; ++i) {
        const uint32_t gap = 4950 + rng.below(100);
        const std::size_t before = h.audits.size();
        rtl.tick(gap);
        rtl.sync();
        const bool trip = gap >= 5000;
        expect += trip ? 1 : 0;
        LLTS_EXPECT_EQ((rtl.read_status().hw_status_flags & kHalStatusWdTripped) != 0, trip);
        if (trip) {
            LLTS_REQUIRE(h.audits.size() == before + 1);
            ++trips;
            drv.heartbeat();
            drv.set_arm(false);
            drv.set_arm(true);
        } else {
            drv.heartbeat();
        }
    }
    LLTS_EXPECT_EQ(trips, expect);
    std::printf("  RTL watchdog: %llu/%llu over-5ms gaps tripped exactly at tick 5000, 0 false trips\n",
                static_cast<unsigned long long>(trips), static_cast<unsigned long long>(expect));
}

LLTS_TEST(rtl_cross_stress_quota_protocol) {
    VerilatorDevice rtl;
    CrossConfig cfg;
    cfg.seed = 11;
    cfg.steps = env_u64("LLTS_P5_STEPS", 100'000);
    const CrossResult r = run_cross_stress(rtl, cfg);
    print_cross("VerilatorRTL+delay", r);
    LLTS_EXPECT_EQ(r.over_limit_events, 0ULL);
    LLTS_EXPECT_EQ(r.ledger_violations, 0ULL);
    LLTS_EXPECT_EQ(r.duplicate_clordid, 0ULL);
    LLTS_EXPECT_EQ(r.double_signal, 0ULL);
    LLTS_EXPECT_EQ(r.unknown_fires, 0ULL);
    LLTS_EXPECT_EQ(r.fired_while_tripped, 0ULL);
    LLTS_EXPECT_GT(r.hw_orders, 100ULL);
    // identical outcome to the software model for the same seed
    SwMockDevice sw;
    const CrossResult s = run_cross_stress(sw, cfg);
    LLTS_EXPECT_EQ(s.hw_orders, r.hw_orders);
    LLTS_EXPECT_EQ(s.sw_orders, r.sw_orders);
    LLTS_EXPECT_EQ(s.hw_blocked, r.hw_blocked);
}

LLTS_TEST_MAIN()
