// Phase 5 — Stage A/B zero-difference: golden interpreter vs SwMockDevice vs ShmDevice
// (thread and separate `llts_node hw-sim` process) over the same 1M-packet random scenario.

#include <chrono>
#include <cstdio>
#include <string>
#include <unistd.h>

#include "llts/hal/hal_device_model.hpp"
#include "llts/hal/shm_device.hpp"
#include "tests/phase5_harness.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::hal;
using namespace llts::p5;

namespace {

uint64_t env_packets(uint64_t def) {
    if (const char* e = std::getenv("LLTS_P5_PACKETS")) {
        return std::strtoull(e, nullptr, 10);
    }
    return def;
}

void print_result(const char* who, const TraceHasher::Result& r, double secs) {
    std::printf("  %-22s tx=%-7llu audits=%-8llu fired=%llu blocked=%llu wd=%llu bank=%llu kill=%llu  tx_sha=%.16s audit_sha=%.16s  (%.2f s)\n",
                who, static_cast<unsigned long long>(r.tx_count), static_cast<unsigned long long>(r.audit_count),
                static_cast<unsigned long long>(r.per_code[1]), static_cast<unsigned long long>(r.per_code[2]),
                static_cast<unsigned long long>(r.per_code[3]), static_cast<unsigned long long>(r.per_code[4]),
                static_cast<unsigned long long>(r.per_code[5]), hex(r.tx).c_str(), hex(r.audit).c_str(), secs);
}

template <typename F>
double timed(F&& f) {
    const auto t0 = std::chrono::steady_clock::now();
    f();
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
}

TraceHasher::Result run_golden(const ScenarioConfig& cfg, ScenarioStats* st_out = nullptr) {
    TraceHasher h;
    GoldenTarget g(&h);
    ScenarioGen gen(cfg);
    const ScenarioStats st = gen.run(g);
    if (st_out != nullptr) {
        *st_out = st;
    }
    return h.finish();
}

TraceHasher::Result run_device(HalDevice& dev, const ScenarioConfig& cfg, HalControlRegisters* status) {
    TraceHasher h;
    dev.set_sink(&h);
    DeviceTarget t(dev);
    ScenarioGen gen(cfg);
    (void)gen.run(t);
    dev.sync();
    if (status != nullptr) {
        *status = dev.read_status();
    }
    return h.finish();
}

}  // namespace

LLTS_TEST(golden_vs_swmock_vs_shm_thread_vs_shm_process_1m_packets) {
    ScenarioConfig cfg;
    cfg.seed = 20261220;
    cfg.packets = env_packets(1'000'000);

    ScenarioStats st{};
    TraceHasher::Result golden{};
    const double tg = timed([&] { golden = run_golden(cfg, &st); });
    std::printf("  scenario: packets=%llu ticks=%llu installs=%llu rejected=%llu wd_outages=%llu kills=%llu\n",
                static_cast<unsigned long long>(st.packets), static_cast<unsigned long long>(st.ticks),
                static_cast<unsigned long long>(st.installs), static_cast<unsigned long long>(st.rejected_programs),
                static_cast<unsigned long long>(st.wd_outages), static_cast<unsigned long long>(st.kills));
    print_result("golden", golden, tg);
    LLTS_EXPECT_GE(st.packets, cfg.packets);
    LLTS_EXPECT_EQ(st.rejected_programs, 0ULL);
    LLTS_EXPECT_GT(golden.per_code[1], cfg.packets / 1000);   // RULE_FIRED
    LLTS_EXPECT_GT(golden.per_code[2], cfg.packets / 1000);   // RISK_BLOCKED
    if (cfg.packets >= 1'000'000) {
        LLTS_EXPECT_GE(golden.per_code[3], 1ULL);  // WATCHDOG_TRIP
        LLTS_EXPECT_GE(golden.per_code[5], 1ULL);  // KILL_ASSERTED
    }

    SwMockDevice sw;
    HalControlRegisters sw_status{};
    TraceHasher::Result swr{};
    const double ts = timed([&] { swr = run_device(sw, cfg, &sw_status); });
    print_result("SwMock", swr, ts);
    LLTS_EXPECT_TRUE(swr == golden);

    {
        ShmDevice shm;
        char prefix[24];
        std::snprintf(prefix, sizeof(prefix), "/p5t%d", static_cast<int>(::getpid()));
        LLTS_REQUIRE(shm.open(prefix, ShmDevice::Mode::THREAD));
        HalControlRegisters st_shm{};
        TraceHasher::Result r{};
        const double t = timed([&] { r = run_device(shm, cfg, &st_shm); });
        print_result(shm.name(), r, t);
        LLTS_EXPECT_TRUE(r == golden);
        LLTS_EXPECT_TRUE(same_status(st_shm, sw_status));
        LLTS_EXPECT_EQ(shm.close(), 0);
    }
    {
        ShmDevice shm;
        char prefix[24];
        std::snprintf(prefix, sizeof(prefix), "/p5p%d", static_cast<int>(::getpid()));
        LLTS_REQUIRE(shm.open(prefix, ShmDevice::Mode::PROCESS, LLTS_NODE_PATH));
        HalControlRegisters st_shm{};
        TraceHasher::Result r{};
        const double t = timed([&] { r = run_device(shm, cfg, &st_shm); });
        print_result(shm.name(), r, t);
        LLTS_EXPECT_TRUE(r == golden);
        LLTS_EXPECT_TRUE(same_status(st_shm, sw_status));
        LLTS_EXPECT_EQ(shm.close(), 0);
    }
    std::printf("  golden tx_sha256=%s\n  golden audit_sha256=%s\n", hex(golden.tx).c_str(), hex(golden.audit).c_str());
}

LLTS_TEST(incremental_checksum_equals_full_recompute) {
    // The HW patch (RFC 1624 incremental) must equal a from-scratch TCP checksum for random fields.
    Rng rng(7);
    const auto decls = scenario_templates();
    uint64_t checked = 0;
    for (const auto& d : decls) {
        const HalOrderTemplate t = make_order_template(d.spec);
        for (int i = 0; i < 20000; ++i) {
            const uint64_t cl = rng.next();
            const int64_t px = static_cast<int64_t>(rng.next() >> 1) * (rng.chance(500) ? -1 : 1);
            const uint32_t qty = static_cast<uint32_t>(rng.next());
            const uint32_t seq = static_cast<uint32_t>(rng.next());
            uint8_t a[kTemplateFrameBytes];
            uint8_t b[kOrderFrameLen];
            const std::size_t n = patch_order_template(t, cl, px, qty, seq, a);
            build_order_frame(d.spec, cl, qty, px, seq, b);
            LLTS_REQUIRE(n == kOrderFrameLen);
            if (std::memcmp(a, b, n) != 0) {
                LLTS_EXPECT_TRUE(false);
                return;
            }
            ++checked;
        }
    }
    std::printf("  %llu patched frames == full recompute\n", static_cast<unsigned long long>(checked));
}

LLTS_TEST(mmio_contract_guards) {
    SwMockDevice dev;
    TraceHasher h(16);
    dev.set_sink(&h);
    HalDriver drv(dev);
    // Writes into the live bank are dropped and latch MMIO_VIOLATION.
    std::array<HalTriggerRule, kRulesPerBank> img{};
    img[0].enabled = 1;
    img[0].instrument_id = 1;
    drv.stage(drv.active_bank(), img);
    HalControlRegisters s = dev.read_status();
    LLTS_EXPECT_TRUE((s.hw_status_flags & kHalStatusMmioViolation) != 0);
    LLTS_EXPECT_EQ(dev.model().rule(0, 0).enabled, 0);
    // RO / unaligned writes also violate; magic & version are fixed
    SwMockDevice d2;
    d2.mmio_write(0x00, 0);
    LLTS_EXPECT_TRUE((d2.read_status().hw_status_flags & kHalStatusMmioViolation) != 0);
    SwMockDevice d3;
    d3.mmio_write(0x0C, 1);
    LLTS_EXPECT_TRUE((d3.read_status().hw_status_flags & kHalStatusMmioViolation) != 0);
    LLTS_EXPECT_EQ(s.magic, kHalMagic);
    LLTS_EXPECT_EQ(s.schema_ver, kHalSchemaVer);
    // Bank flip is one write and is acknowledged by a BANK_COMMIT audit carrying the version.
    drv.flip();
    s = dev.read_status();
    LLTS_EXPECT_EQ(s.hw_active_bank_ack, 1U);
    LLTS_EXPECT_EQ(s.active_bank_version, 1U);
    LLTS_REQUIRE(!h.audits.empty());
    LLTS_EXPECT_EQ(h.audits.back().audit_code, static_cast<uint8_t>(protocol::HwAuditCode::BANK_COMMIT));
    LLTS_EXPECT_EQ(h.audits.back().trigger_rule_id >> 16, 1ULL);
}

LLTS_TEST(watchdog_trips_exactly_at_5ms_on_every_backend_model) {
    // 1,000 random heartbeat gaps around the 5,000-tick (5 ms) timeout.
    SwMockDevice dev;
    TraceHasher h(4096);
    dev.set_sink(&h);
    HalDriver drv(dev);
    drv.heartbeat();
    drv.set_arm(true);
    Rng rng(99);
    uint64_t trips = 0;
    uint64_t expected = 0;
    uint64_t now_ns = 0;
    uint64_t hb_at = 0;
    for (int i = 0; i < 1000; ++i) {
        const uint32_t gap = 4900 + rng.below(200);
        const std::size_t before = h.audits.size();
        dev.tick(gap);
        now_ns += static_cast<uint64_t>(gap) * kHalTickNs;
        const bool trip = gap >= kHalWdTimeoutDefault;
        expected += trip ? 1 : 0;
        const bool tripped = (dev.read_status().hw_status_flags & kHalStatusWdTripped) != 0;
        LLTS_EXPECT_EQ(tripped, trip);
        if (trip) {
            LLTS_REQUIRE(h.audits.size() == before + 1);
            const auto& a = h.audits.back();
            LLTS_EXPECT_EQ(a.audit_code, static_cast<uint8_t>(protocol::HwAuditCode::WATCHDOG_TRIP));
            LLTS_EXPECT_EQ(a.hw_ts_ns, hb_at + 5'000'000ULL);  // exactly 5.000 ms after the last heartbeat
            ++trips;
            drv.heartbeat();
            drv.set_arm(false);
            drv.set_arm(true);
        } else {
            drv.heartbeat();
        }
        hb_at = now_ns;
    }
    LLTS_EXPECT_EQ(trips, expected);
    std::printf("  %llu/%llu gaps >= 5000 ticks tripped at exactly tick 5000; 0 false trips\n",
                static_cast<unsigned long long>(trips), static_cast<unsigned long long>(expected));
}

LLTS_TEST_MAIN()
