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

// ---------------------------------------------------------------------------------------------
// HAL-04 / C01: continuous back-to-back RX (100 x 100 B packets, 13 beats each, 0 idle beats)
// must never starve emergency kill MMIO or the hardware watchdog time base.
// ---------------------------------------------------------------------------------------------
LLTS_TEST(rtl_continuous_rx_kill_and_watchdog_c01) {
    const auto decls = scenario_templates();
    auto make_armed_rtl = [&](VerilatorDevice& rtl, TraceHasher& h, uint32_t wd_timeout) {
        rtl.set_sink(&h);
        HalDriver drv(rtl);
        drv.configure(wd_timeout, 0x1000, static_cast<uint16_t>(kIngUdpPortDefault));
        for (const auto& t : decls) {
            drv.write_template(make_order_template(t.spec));
        }
        RuleProgram prog;
        prog.templates = decls;
        RuleSpec r;
        r.name = "c01";
        r.instrument_id = 1;
        r.watch = WatchSide::ASK;
        r.op = CompareOp::LE;
        r.trigger_price = 1000;
        r.order_qty = 1;
        r.quota = 200;
        r.one_shot = false;
        r.allow_repeat = true;
        r.tmpl = "buy1";
        r.clordid_base = 0xC01000ULL;
        prog.rules.push_back(r);
        CompiledBank bank;
        std::vector<CompileError> errs;
        LLTS_REQUIRE(RuleCompiler::compile(prog, bank, errs));
        drv.stage_and_flip(bank.rules);
        drv.heartbeat();
        drv.set_arm(true);
        rtl.sync();
    };
    // Build 100 consecutive 100 B triggering packets (13 beats each, 1300 beats total, 0 idle beats).
    std::vector<std::vector<uint8_t>> frames;
    frames.reserve(100);
    for (uint64_t i = 1; i <= 100; ++i) {
        md::ItchAddOrder a;
        a.side = protocol::Side::SELL;
        a.shares = 10;
        a.instrument_id = 1;
        a.price_ticks = 990;
        uint8_t itch[64], f[256];
        const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
        IngressHeader ih;
        ih.mold_seq = i;
        const std::size_t fl = build_ingress_frame(ih, itch, il, f, sizeof(f));
        LLTS_REQUIRE(fl == 100U);
        frames.emplace_back(f, f + fl);
    }

    // Round 1a: hold kill MMIO from beat 0 during continuous RX -> immediate latch, 0 fires.
    {
        VerilatorDevice rtl;
        TraceHasher h(512);
        make_armed_rtl(rtl, h, 2);
        const uint64_t kill_val = (1ULL << 32) | 1ULL;  // arm=1, kill=1
        const auto st = rtl.run_continuous_rx_burst(frames, false, 0, true, 0, kHalAddrArmKill, kill_val);
        LLTS_EXPECT_EQ(st.total_beats, 1300ULL);
        LLTS_EXPECT_EQ(st.mmio_wait_cycles, 0ULL);
        LLTS_EXPECT_EQ(st.kill_latch_beat, 0ULL);
        LLTS_EXPECT_EQ(st.fired_before_gate, 0ULL);
        LLTS_EXPECT_EQ(st.fired_after_gate, 0ULL);
        LLTS_EXPECT_EQ(st.tx_frames_total, 0ULL);
        const auto regs = rtl.read_status();
        LLTS_EXPECT_NE(regs.hw_status_flags & kHalStatusKilled, 0U);
        const auto res = h.finish();
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::KILL_ASSERTED)], 1ULL);
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::RISK_BLOCKED)], 100ULL);
    }

    // Round 1b: assert kill at beat 16 (packet 0 already approved at beat 15 and in TX patcher).
    {
        VerilatorDevice rtl;
        TraceHasher h(512);
        make_armed_rtl(rtl, h, 2);
        const uint64_t kill_val = (1ULL << 32) | 1ULL;
        const auto st = rtl.run_continuous_rx_burst(frames, false, 0, true, 16, kHalAddrArmKill, kill_val);
        LLTS_EXPECT_EQ(st.mmio_wait_cycles, 0ULL);
        LLTS_EXPECT_EQ(st.kill_latch_beat, 16ULL);
        LLTS_EXPECT_EQ(st.fired_before_gate, 1ULL);
        LLTS_EXPECT_EQ(st.fired_after_gate, 0ULL);
        LLTS_EXPECT_EQ(st.tx_frames_total, 1ULL);  // already-approved TX finishes cleanly; 0 new orders
        const auto res = h.finish();
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::KILL_ASSERTED)], 1ULL);
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::RULE_FIRED)], 1ULL);
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::RISK_BLOCKED)], 99ULL);
    }

    // Round 2a: continuous tick from beat 0 with wd_timeout=2 during continuous RX -> trips on tick 2 (beat 1).
    {
        VerilatorDevice rtl;
        TraceHasher h(512);
        make_armed_rtl(rtl, h, 2);
        const auto st = rtl.run_continuous_rx_burst(frames, true, 0, false, 0, 0, 0);
        LLTS_EXPECT_EQ(st.total_beats, 1300ULL);
        LLTS_EXPECT_EQ(st.wd_trip_beat, 1ULL);  // beat 0 = tick 1, beat 1 = tick 2 -> trip
        LLTS_EXPECT_EQ(st.fired_before_gate, 0ULL);
        LLTS_EXPECT_EQ(st.fired_after_gate, 0ULL);
        LLTS_EXPECT_EQ(st.tx_frames_total, 0ULL);
        const auto regs = rtl.read_status();
        LLTS_EXPECT_NE(regs.hw_status_flags & kHalStatusWdTripped, 0U);
        const auto res = h.finish();
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::WATCHDOG_TRIP)], 1ULL);
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::RISK_BLOCKED)], 100ULL);
    }

    // Round 2b: continuous tick from beat 15 (packet 0 approved at beat 15) -> trips on beat 16, 1 TX total.
    {
        VerilatorDevice rtl;
        TraceHasher h(512);
        make_armed_rtl(rtl, h, 2);
        const auto st = rtl.run_continuous_rx_burst(frames, true, 15, false, 0, 0, 0);
        LLTS_EXPECT_EQ(st.wd_trip_beat, 16ULL);
        LLTS_EXPECT_EQ(st.fired_before_gate, 1ULL);
        LLTS_EXPECT_EQ(st.fired_after_gate, 0ULL);
        LLTS_EXPECT_EQ(st.tx_frames_total, 1ULL);
        const auto res = h.finish();
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::WATCHDOG_TRIP)], 1ULL);
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::RULE_FIRED)], 1ULL);
        LLTS_EXPECT_EQ(res.per_code[static_cast<std::size_t>(protocol::HwAuditCode::RISK_BLOCKED)], 99ULL);
    }
    std::printf("  C01 continuous RX (100 x 13 beats, 0 idle): kill wait=0 cyc, wd trip@tick2, 0 post-gate fires\n");
}

// ---------------------------------------------------------------------------------------------
// C02: unrelated packets (wrong port / ethertype / IP proto / MoldUDP64 session), retransmits,
// and old sequences must never clobber or regress BANK_COMMIT watermarks; lagging CPU must
// never double-send the same signal (verified on both SwMockDevice and VerilatorDevice).
// ---------------------------------------------------------------------------------------------
namespace {

void run_c02_regression(HalDevice& dev) {
    BufferSink sink;
    dev.set_sink(&sink);
    HalDriver drv(dev);
    QuotaRisk risk;
    risk.reset();
    risk.set_global_gate(risk::TradingGateState::ACTIVE);
    risk.configure_throttle(0, 0, 0, 0);
    risk::InstrumentRiskConfig rc;
    rc.max_collar_bps = 0;
    rc.max_order_qty = 100;
    rc.max_long_pos = 100;
    rc.max_short_pos = 100;
    rc.max_md_age_ns = 0;
    risk.configure_instrument(1, rc);
    risk.on_market_data(1, 1000, 1);

    auto templates = scenario_templates();
    HwQuotaCoordinator coord(drv, risk, templates);
    drv.configure(kHalWdTimeoutDefault, 0x30000000U, static_cast<uint16_t>(kIngUdpPortDefault));
    for (const auto& t : templates) {
        drv.write_template(make_order_template(t.spec));
    }
    drv.heartbeat();
    drv.set_arm(true);
    dev.sync();

    auto drain_audits = [&]() {
        std::vector<protocol::HwAuditEvent> all;
        while (!sink.audits.empty()) {
            auto batch = std::move(sink.audits);
            sink.audits.clear();
            for (const auto& a : batch) {
                all.push_back(a);
                coord.on_audit(a);
            }
            dev.sync();
        }
        return all;
    };
    auto send_pkt = [&](const IngressHeader& ih, protocol::Side side, int64_t price) {
        md::ItchAddOrder a;
        a.side = side;
        a.shares = 50;
        a.instrument_id = 1;
        a.price_ticks = price;
        uint8_t itch[64], f[256];
        const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
        const std::size_t fl = build_ingress_frame(ih, itch, il, f, sizeof(f));
        dev.rx_frame(f, fl);
        dev.sync();
    };

    // Subtest A: exact C02 scenario (HW fires on seq=5 -> unrelated wrong-port / wrong-session /
    // old retransmit seq=2 -> disarm + BANK_COMMIT -> lagging CPU decides on seq=5).
    RuleSpec s;
    s.name = "c02a";
    s.instrument_id = 1;
    s.watch = WatchSide::ASK;
    s.op = CompareOp::LE;
    s.trigger_price = 1000;
    s.order_qty = 10;
    s.quota = 20;
    s.one_shot = true;
    s.tmpl = "buy1";
    s.clordid_base = 0xC02000ULL;
    const int h1 = coord.arm(s);
    LLTS_REQUIRE(h1 >= 0);
    dev.sync();
    (void)drain_audits();

    // 1. Valid feed packet seq=5 triggers HW order.
    IngressHeader valid5;
    valid5.mold_seq = 5;
    send_pkt(valid5, protocol::Side::SELL, 990);
    LLTS_EXPECT_EQ(sink.tx.size(), 1U);

    // 2. Unrelated packets with seq=2 (wrong UDP port, wrong ethertype, wrong IP proto, wrong MoldUDP64 session)
    //    AND valid-channel old retransmit seq=2: NONE may overwrite or regress commit watermark (5)!
    IngressHeader wrong_port;
    wrong_port.udp_dst_port = 26401;
    wrong_port.mold_seq = 2;
    send_pkt(wrong_port, protocol::Side::SELL, 990);

    IngressHeader wrong_eth;
    wrong_eth.ethertype = 0x86DD;
    wrong_eth.mold_seq = 2;
    send_pkt(wrong_eth, protocol::Side::SELL, 990);

    IngressHeader wrong_proto;
    wrong_proto.ip_proto = 6;
    wrong_proto.mold_seq = 2;
    send_pkt(wrong_proto, protocol::Side::SELL, 990);

    IngressHeader wrong_sess;
    wrong_sess.mold_session = {'O', 'T', 'H', 'E', 'R', 'S', 'E', 'S', 'S', '9'};
    wrong_sess.mold_seq = 2;
    send_pkt(wrong_sess, protocol::Side::SELL, 990);

    IngressHeader old_retrans;
    old_retrans.mold_seq = 2;
    send_pkt(old_retrans, protocol::Side::SELL, 1050);  // non-triggering retransmit of old seq=2

    // 3. Disarm rule and drain BANK_COMMIT (note: one_shot fire already scheduled a retire flip;
    //    check every BANK_COMMIT emitted after seq=5 reports watermark == 5, never 2!).
    coord.disarm(h1);
    dev.sync();
    const auto auds_a = drain_audits();
    uint64_t commit_seen = 0;
    for (const auto& a : auds_a) {
        if (static_cast<protocol::HwAuditCode>(a.audit_code) == protocol::HwAuditCode::BANK_COMMIT) {
            LLTS_EXPECT_EQ(a.client_order_id, 5ULL);
            ++commit_seen;
        }
    }
    LLTS_EXPECT_GT(commit_seen, 0ULL);

    // 4. Lagging CPU now evaluates seq=5: MUST be SKIPPED_HW_OWNS_SIGNAL (0 double-send!).
    const auto sw5 = coord.sw_order(1, WatchSide::ASK, 990, 5, protocol::Side::BUY, 10, 990, 0x53570005ULL, 100);
    LLTS_EXPECT_TRUE(sw5 == HwQuotaCoordinator::SwResult::SKIPPED_HW_OWNS_SIGNAL);
    LLTS_EXPECT_EQ(sink.tx.size(), 1U);  // exactly 1 order total for seq=5

    // Subtest B: gap / out-of-order across bank flip!
    // Feed saw seq=5 (gap at 1..4 -> contig_seq == 0, high_seq == 5). Now arm a NEW rule in
    // the next bank -> live_from must be contig_seq (0), NOT high_seq (5), so delayed seq=4
    // hitting the new bank is STILL owned by hardware when lagging CPU evaluates seq=4!
    sink.tx.clear();
    RuleSpec s2 = s;
    s2.name = "c02b";
    s2.clordid_base = 0xC02100ULL;
    const int h2 = coord.arm(s2);
    LLTS_REQUIRE(h2 >= 0);
    dev.sync();
    const auto auds_b = drain_audits();
    bool saw_b_commit = false;
    for (const auto& a : auds_b) {
        if (static_cast<protocol::HwAuditCode>(a.audit_code) == protocol::HwAuditCode::BANK_COMMIT) {
            LLTS_EXPECT_EQ(a.client_order_id, 5ULL);  // high_seq == 5
            LLTS_EXPECT_EQ(a.price_ticks, 0LL);       // contig_seq == 0 (gap 1..4 unresolved!)
            saw_b_commit = true;
        }
    }
    LLTS_EXPECT_TRUE(saw_b_commit);

    // Delayed packet seq=4 arrives out-of-order and triggers the NEW bank!
    IngressHeader delayed4;
    delayed4.mold_seq = 4;
    send_pkt(delayed4, protocol::Side::SELL, 990);
    LLTS_EXPECT_EQ(sink.tx.size(), 1U);
    (void)drain_audits();

    // Lagging CPU evaluates seq=4: MUST be SKIPPED_HW_OWNS_SIGNAL (0 double-send across gap!).
    const auto sw4 = coord.sw_order(1, WatchSide::ASK, 990, 4, protocol::Side::BUY, 10, 990, 0x53570004ULL, 200);
    LLTS_EXPECT_TRUE(sw4 == HwQuotaCoordinator::SwResult::SKIPPED_HW_OWNS_SIGNAL);
}

struct AuditSink final : HalOutputSink {
    std::vector<protocol::HwAuditEvent> audits;
    void on_tx_frame(const uint8_t*, std::size_t) noexcept override {}
    void on_audit(const protocol::HwAuditEvent& e) noexcept override { audits.push_back(e); }
};

// The port is written again (core does that when the feed starts over): the watermarks start over too,
// whether the feed comes back in the same session or in another one.
template <typename Device>
void run_watermark_restart(Device& dev) {
    AuditSink sink;
    dev.set_sink(&sink);
    uint32_t version = 0;
    const auto commit = [&](uint64_t high, int64_t contiguous) {
        sink.audits.clear();
        ++version;
        dev.mmio_write(kHalAddrBankSelect, (static_cast<uint64_t>(version) << 32) | (version & 1U));
        dev.sync();
        LLTS_REQUIRE(sink.audits.size() == 1U);
        LLTS_EXPECT_EQ(sink.audits[0].client_order_id, high);
        LLTS_EXPECT_EQ(sink.audits[0].price_ticks, contiguous);
    };
    const auto packets = [&](uint64_t from, uint64_t to, char session) {
        for (uint64_t i = from; i <= to; ++i) {
            IngressHeader ih;
            ih.mold_seq = i;
            ih.mold_session.back() = session;
            md::ItchAddOrder a;
            a.side = protocol::Side::SELL;
            a.shares = 50;
            a.instrument_id = 1;
            a.price_ticks = 990;
            uint8_t itch[64], f[256];
            const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
            dev.rx_frame(f, build_ingress_frame(ih, itch, il, f, sizeof(f)));
        }
    };
    packets(1, 40, '1');
    commit(40, 40);
    packets(1, 3, '1');  // repeated packets: nothing goes back
    commit(40, 40);
    dev.mmio_write(kHalAddrUdpPort, kIngUdpPortDefault);
    commit(0, 0);
    packets(1, 5, '1');
    commit(5, 5);
    dev.mmio_write(kHalAddrUdpPort, kIngUdpPortDefault);
    packets(1, 2, '2');
    commit(2, 2);
}

}  // namespace

LLTS_TEST(rtl_and_swmock_watermarks_start_over_with_the_feed) {
    SwMockDevice sw;
    run_watermark_restart(sw);
    VerilatorDevice rtl;
    run_watermark_restart(rtl);
}

LLTS_TEST(rtl_and_swmock_c02_commit_watermark_immune_to_unrelated_and_retransmits) {
    {
        SwMockDevice sw;
        run_c02_regression(sw);
    }
    {
        VerilatorDevice rtl;
        run_c02_regression(rtl);
    }
    std::printf("  C02 SwMock + VerilatorRTL: unrelated/wrong-session/retransmit/OOO preserve watermark, 0 double-send\n");
}

LLTS_TEST_MAIN()
