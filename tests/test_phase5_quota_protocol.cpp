// Phase 5 — CPU/FPGA anti-double-spend: hard quota partition, Freeze->Drain->Reconcile->Reclaim,
// one-shot self-lock, 5 ms watchdog, signal ownership. 100k-step cross stress on SwMock (with
// posted-write delay) + ShmDevice, and negative controls proving the checks have teeth.

#include <cstdio>
#include <unistd.h>

#include "llts/hal/hal_device_model.hpp"
#include "llts/hal/quota_protocol.hpp"
#include "llts/hal/shm_device.hpp"
#include "tests/phase5_quota_harness.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::hal;
using namespace llts::p5;

namespace {

void expect_safe(const CrossResult& r) {
    LLTS_EXPECT_EQ(r.over_limit_events, 0ULL);
    LLTS_EXPECT_EQ(r.ledger_violations, 0ULL);
    LLTS_EXPECT_EQ(r.duplicate_clordid, 0ULL);
    LLTS_EXPECT_EQ(r.double_signal, 0ULL);
    LLTS_EXPECT_EQ(r.unknown_fires, 0ULL);
    LLTS_EXPECT_EQ(r.fired_while_tripped, 0ULL);
    LLTS_EXPECT_GT(r.hw_orders, 100ULL);
    LLTS_EXPECT_GT(r.sw_orders, 100ULL);
    LLTS_EXPECT_GT(r.reclaims, 100ULL);
    LLTS_EXPECT_GT(r.wd_trips, 0ULL);
    LLTS_EXPECT_EQ(r.hw_orders, r.hw_fire_audits);  // every wire order has its audit
}

uint64_t env_steps(uint64_t def) {
    if (const char* e = std::getenv("LLTS_P5_STEPS")) {
        return std::strtoull(e, nullptr, 10);
    }
    return def;
}

}  // namespace

LLTS_TEST(cross_stress_swmock_100k_with_posted_write_delay) {
    SwMockDevice dev;
    CrossConfig cfg;
    cfg.seed = 5;
    cfg.steps = env_steps(100'000);
    const CrossResult r = run_cross_stress(dev, cfg);
    print_cross("SwMock+delay", r);
    expect_safe(r);
    LLTS_EXPECT_GE(r.peak_long, 90);  // the limit is actually being pushed
}

LLTS_TEST(cross_stress_swmock_100k_no_delay) {
    SwMockDevice dev;
    CrossConfig cfg;
    cfg.seed = 6;
    cfg.steps = env_steps(100'000);
    cfg.delay_mmio = false;
    const CrossResult r = run_cross_stress(dev, cfg);
    print_cross("SwMock", r);
    expect_safe(r);
}

LLTS_TEST(cross_stress_shm_device_thread_20k) {
    ShmDevice shm;
    char prefix[24];
    std::snprintf(prefix, sizeof(prefix), "/p5q%d", static_cast<int>(::getpid()));
    LLTS_REQUIRE(shm.open(prefix, ShmDevice::Mode::THREAD));
    CrossConfig cfg;
    cfg.seed = 7;
    cfg.steps = env_steps(100'000) / 5;
    const CrossResult r = run_cross_stress(shm, cfg);
    print_cross("ShmDevice+delay", r);
    expect_safe(r);
    LLTS_EXPECT_EQ(shm.close(), 0);
}

namespace {

// The website's example: MaxLong = 100; CPU and FPGA both see position 0.
struct SpendOutcome {
    int64_t exchange_buy_qty;
    bool sw_accepted;
};

SpendOutcome spend_race(bool naive) {
    SwMockDevice dev;
    BufferSink sink;
    dev.set_sink(&sink);
    HalDriver drv(dev);
    QuotaRisk risk;
    risk.reset();
    risk.set_global_gate(risk::TradingGateState::ACTIVE);
    risk::InstrumentRiskConfig rc;
    rc.max_collar_bps = 0;
    rc.max_order_qty = 100;
    rc.max_long_pos = 100;
    rc.max_short_pos = 100;
    rc.max_md_age_ns = 0;
    risk.configure_instrument(1, rc);
    risk.on_market_data(1, 1000, 1);
    auto templates = scenario_templates();
    HwQuotaOptions opt;
    opt.naive_shared_quota = naive;
    HwQuotaCoordinator coord(drv, risk, templates, opt);
    for (const auto& t : templates) {
        drv.write_template(make_order_template(t.spec));
    }
    drv.heartbeat();
    drv.set_arm(true);
    RuleSpec s;
    s.instrument_id = 1;
    s.watch = WatchSide::ASK;
    s.op = CompareOp::LE;
    s.trigger_price = 900;
    s.order_qty = 100;
    s.quota = 100;
    s.tmpl = "buy1";
    s.clordid_base = 0x100;
    const int h = coord.arm(s);
    for (const auto& a : sink.audits) {
        coord.on_audit(a);
    }
    sink.audits.clear();
    // CPU: a different signal (ask 950, outside the HW region) -> buy 100
    const auto r = coord.sw_order(1, WatchSide::ASK, 950, 1, protocol::Side::BUY, 100, 950, 0x777, 2);
    int64_t exch = r == HwQuotaCoordinator::SwResult::SENT ? 100 : 0;
    // FPGA: ask 890 hits the armed rule in the same microsecond
    md::ItchAddOrder a;
    a.side = protocol::Side::SELL;
    a.shares = 100;
    a.instrument_id = 1;
    a.price_ticks = 890;
    uint8_t itch[64];
    uint8_t f[256];
    IngressHeader ih;
    ih.mold_seq = 2;
    const std::size_t fl = build_ingress_frame(ih, itch, md::ItchEncoder::encode_add_order(a, itch, sizeof(itch)), f, sizeof(f));
    dev.rx_frame(f, fl);
    for (const auto& fr : sink.tx) {
        exch += common::load_be32(fr.data() + kOrderPayloadOff + exec::kSoupHeaderSize + exec::OuchEnterOffsets::kQty);
    }
    (void)h;
    return SpendOutcome{exch, r == HwQuotaCoordinator::SwResult::SENT};
}

}  // namespace

LLTS_TEST(negative_control_shared_floating_quota_overspends) {
    const SpendOutcome naive = spend_race(true);
    const SpendOutcome safe = spend_race(false);
    std::printf("  MaxLong=100: shared floating quota -> exchange buys %lld (CPU %s + FPGA); hard partition -> %lld (CPU %s)\n",
                static_cast<long long>(naive.exchange_buy_qty), naive.sw_accepted ? "accepted" : "rejected",
                static_cast<long long>(safe.exchange_buy_qty), safe.sw_accepted ? "accepted" : "rejected");
    LLTS_EXPECT_EQ(naive.exchange_buy_qty, 200);  // the double spend the protocol exists to prevent
    LLTS_EXPECT_EQ(safe.exchange_buy_qty, 100);
    LLTS_EXPECT_FALSE(safe.sw_accepted);           // CPU sees 100 reserved for the FPGA
}

LLTS_TEST(negative_control_no_signal_ownership_double_sends) {
    SwMockDevice dev;
    CrossConfig cfg;
    cfg.seed = 9;
    cfg.steps = 20'000;
    cfg.opt.naive_no_ownership = true;
    const CrossResult r = run_cross_stress(dev, cfg);
    print_cross("NAIVE no ownership", r);
    LLTS_EXPECT_GT(r.double_signal, 0ULL);
    LLTS_EXPECT_EQ(r.over_limit_events, 0ULL);  // quota partition still holds the limit
}

LLTS_TEST(four_step_reclaim_waits_for_bank_commit) {
    // Deterministic walk-through: an in-flight fire on the frozen bank (posted flip still on the
    // way) must be reconciled before the remainder is released.
    SwMockDevice inner;
    BufferSink sink;
    inner.set_sink(&sink);
    DelayedDevice dev(inner, 1, false);
    HalDriver drv(dev);
    QuotaRisk risk;
    risk.reset();
    risk.set_global_gate(risk::TradingGateState::ACTIVE);
    risk::InstrumentRiskConfig rc;
    rc.max_collar_bps = 0;
    rc.max_long_pos = 100;
    rc.max_short_pos = 100;
    rc.max_md_age_ns = 0;
    risk.configure_instrument(1, rc);
    auto templates = scenario_templates();
    HwQuotaCoordinator coord(drv, risk, templates);
    drv.configure(kHalWdTimeoutDefault, 0, static_cast<uint16_t>(kIngUdpPortDefault));
    for (const auto& t : templates) {
        drv.write_template(make_order_template(t.spec));
    }
    drv.heartbeat();
    drv.set_arm(true);
    auto drain = [&] {
        for (const auto& a : sink.audits) {
            coord.on_audit(a);
        }
        sink.audits.clear();
    };
    RuleSpec s;
    s.instrument_id = 1;
    s.watch = WatchSide::ASK;
    s.op = CompareOp::LE;
    s.trigger_price = 1000;
    s.order_qty = 10;
    s.quota = 40;
    s.one_shot = false;
    s.allow_repeat = true;
    s.tmpl = "buy1";
    s.clordid_base = 0x100;
    const int h = coord.arm(s);
    LLTS_REQUIRE(h >= 0);
    drain();
    LLTS_EXPECT_EQ(risk.slot(1).hw_reserved_buy, 40);
    LLTS_EXPECT_EQ(coord.headroom(1, protocol::Side::BUY), 60);
    auto fire = [&] {
        md::ItchAddOrder a;
        a.side = protocol::Side::SELL;
        a.shares = 10;
        a.instrument_id = 1;
        a.price_ticks = 990;
        uint8_t itch[64];
        uint8_t f[256];
        const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
        const std::size_t fl = build_ingress_frame(IngressHeader{}, itch, il, f, sizeof(f));
        dev.rx_frame(f, fl);
    };
    fire();
    drain();
    LLTS_EXPECT_EQ(risk.slot(1).hw_reserved_buy, 30);
    LLTS_EXPECT_EQ(risk.slot(1).pending_buy, 10);
    // Freeze: disarm -> flip staged. Hold the audits (DMA not yet consumed) and let one more
    // trigger race ahead of our view of the commit.
    coord.disarm(h);
    LLTS_EXPECT_TRUE(coord.publish_pending());
    LLTS_EXPECT_EQ(risk.slot(1).hw_reserved_buy, 30);  // nothing released before the drain
    fire();                                             // new bank: no rule -> no order
    drain();                                            // Drain + Reconcile + Reclaim
    LLTS_EXPECT_FALSE(coord.publish_pending());
    LLTS_EXPECT_EQ(risk.slot(1).hw_reserved_buy, 0);
    LLTS_EXPECT_EQ(risk.slot(1).pending_buy, 10);
    LLTS_EXPECT_EQ(coord.live_instances(), 0U);
    LLTS_EXPECT_EQ(coord.headroom(1, protocol::Side::BUY), 90);
}

LLTS_TEST(c02_swmock_unrelated_and_retransmit_do_not_clobber_commit_watermark) {
    SwMockDevice dev;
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

    auto drain_audits = [&]() {
        std::vector<protocol::HwAuditEvent> all;
        while (!sink.audits.empty()) {
            auto batch = std::move(sink.audits);
            sink.audits.clear();
            for (const auto& a : batch) {
                all.push_back(a);
                coord.on_audit(a);
            }
        }
        return all;
    };
    auto send_pkt = [&](const IngressHeader& ih, int64_t price) {
        md::ItchAddOrder a;
        a.side = protocol::Side::SELL;
        a.shares = 50;
        a.instrument_id = 1;
        a.price_ticks = price;
        uint8_t itch[64], f[256];
        const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
        const std::size_t fl = build_ingress_frame(ih, itch, il, f, sizeof(f));
        dev.rx_frame(f, fl);
    };

    RuleSpec s;
    s.name = "c02sw";
    s.instrument_id = 1;
    s.watch = WatchSide::ASK;
    s.op = CompareOp::LE;
    s.trigger_price = 1000;
    s.order_qty = 10;
    s.quota = 20;
    s.one_shot = true;
    s.tmpl = "buy1";
    s.clordid_base = 0xC02500ULL;
    const int h1 = coord.arm(s);
    LLTS_REQUIRE(h1 >= 0);
    (void)drain_audits();

    IngressHeader v5;
    v5.mold_seq = 5;
    send_pkt(v5, 990);
    LLTS_EXPECT_EQ(sink.tx.size(), 1U);

    // Unrelated port, wrong session, and old retransmit with seq=2 must not clobber commit watermark 5.
    IngressHeader bad_port;
    bad_port.udp_dst_port = 26401;
    bad_port.mold_seq = 2;
    send_pkt(bad_port, 990);
    IngressHeader bad_sess;
    bad_sess.mold_session = {'O', 'T', 'H', 'E', 'R', 'S', 'E', 'S', 'S', '9'};
    bad_sess.mold_seq = 2;
    send_pkt(bad_sess, 990);
    IngressHeader old2;
    old2.mold_seq = 2;
    send_pkt(old2, 1050);

    coord.disarm(h1);
    const auto auds = drain_audits();
    uint64_t commits = 0;
    for (const auto& a : auds) {
        if (static_cast<protocol::HwAuditCode>(a.audit_code) == protocol::HwAuditCode::BANK_COMMIT) {
            LLTS_EXPECT_EQ(a.client_order_id, 5ULL);
            ++commits;
        }
    }
    LLTS_EXPECT_GT(commits, 0ULL);
    LLTS_EXPECT_TRUE(coord.sw_order(1, WatchSide::ASK, 990, 5, protocol::Side::BUY, 10, 990, 0x53570005ULL, 100) ==
                     HwQuotaCoordinator::SwResult::SKIPPED_HW_OWNS_SIGNAL);
}

LLTS_TEST_MAIN()
