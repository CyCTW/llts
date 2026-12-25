// LLTS Phase 5 benchmarks (Apple M3): HAL software backends.
//
//   bench_phase5 [--packets N] [--trials N] [--rtt N]
//
//   [1] per-op cost of the same 1M-packet scenario tape on golden / SwMock / ShmDevice(thread,
//       process): whole-tape batch timing, median of trials
//   [2] SwMock hot paths: non-matching frame vs triggering frame (fires every time)
//   [3] ShmDevice round trip: host posts a triggering frame -> device fires -> host receives the
//       TX frame (thread and separate llts_node hw-sim process), per-sample cntvct timing
//   [4] Rule compiler: parse+validate+compile of a 16-rule program, disassemble
//
// Timer: cntvct_el0 ticks every ~41.67 ns on M3. Short operations are batch-timed; percentiles
// below ~100 ns would be quantised to multiples of 41.67 ns.

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/hal/hal_device_model.hpp"
#include "llts/hal/rule_compiler.hpp"
#include "llts/hal/shm_device.hpp"
#include "tests/leftovers.hpp"
#include "tests/phase5_harness.hpp"

using namespace llts;
using namespace llts::hal;
using namespace llts::p5;

namespace {

uint64_t g_packets = 1'000'000;
int g_trials = 7;
uint64_t g_rtt = 100'000;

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

class CountSink final : public HalOutputSink {
public:
    void on_tx_frame(const uint8_t*, std::size_t) noexcept override { ++tx; }
    void on_audit(const protocol::HwAuditEvent&) noexcept override { ++audits; }
    uint64_t tx{0};
    uint64_t audits{0};
};

void section_tape() {
    std::printf("\n[1] Same scenario tape (%llu packets) on each backend, batch-timed, median of %d trials\n",
                static_cast<unsigned long long>(g_packets), g_trials);
    ScenarioConfig cfg;
    cfg.seed = 1234;
    cfg.packets = g_packets;
    RecorderDevice tape;
    {
        DeviceTarget t(tape);
        ScenarioGen gen(cfg);
        (void)gen.run(t);
    }
    uint64_t frames = 0;
    for (const auto& o : tape.ops) {
        frames += o.kind == HalOpKind::RX_FRAME ? 1 : 0;
    }
    std::printf("    tape: %zu ops (%llu frames, rest MMIO/tick)\n", tape.ops.size(), static_cast<unsigned long long>(frames));
    {
        std::vector<double> t;
        for (int i = 0; i < g_trials; ++i) {
            CountSink s;
            GoldenTarget g(&s);
            ScenarioGen gen(cfg);
            t.push_back(secs([&] { (void)gen.run(g); }));
        }
        std::printf("    %-24s %8.1f ns/op   (includes scenario generation + compile)\n", "golden interpreter",
                    median(t) * 1e9 / static_cast<double>(tape.ops.size()));
    }
    {
        std::vector<double> t;
        for (int i = 0; i < g_trials; ++i) {
            SwMockDevice d;
            CountSink s;
            d.set_sink(&s);
            t.push_back(secs([&] { tape.replay(d); }));
        }
        std::printf("    %-24s %8.1f ns/op   %.2f M ops/s\n", "SwMock", median(t) * 1e9 / static_cast<double>(tape.ops.size()),
                    static_cast<double>(tape.ops.size()) / median(t) / 1e6);
    }
    for (int mode = 0; mode < 2; ++mode) {
        std::vector<double> t;
        for (int i = 0; i < std::max(3, g_trials / 2); ++i) {
            ShmDevice d;
            char prefix[24];
            std::snprintf(prefix, sizeof(prefix), "/p5b%d%d", static_cast<int>(::getpid()), i);
            if (!d.open(prefix, mode == 0 ? ShmDevice::Mode::THREAD : ShmDevice::Mode::PROCESS, LLTS_NODE_PATH)) {
                std::printf("    ShmDevice open failed\n");
                return;
            }
            CountSink s;
            d.set_sink(&s);
            t.push_back(secs([&] { tape.replay(d); }));
            (void)d.close();
        }
        std::printf("    %-24s %8.1f ns/op   %.2f M ops/s (posted, pipelined)\n",
                    mode == 0 ? "ShmDevice(thread)" : "ShmDevice(process)",
                    median(t) * 1e9 / static_cast<double>(tape.ops.size()),
                    static_cast<double>(tape.ops.size()) / median(t) / 1e6);
    }
}

struct HotSetup {
    std::array<uint8_t, 128> fire_frame{};
    std::size_t fire_len{0};
    std::array<uint8_t, 128> miss_frame{};
    std::size_t miss_len{0};
};

HotSetup setup_hot(HalDevice& dev) {
    HalDriver drv(dev);
    const auto decls = scenario_templates();
    for (const auto& t : decls) {
        drv.write_template(make_order_template(t.spec));
    }
    RuleProgram prog;
    prog.templates = decls;
    RuleSpec r;
    r.name = "hot";
    r.instrument_id = 1;
    r.watch = WatchSide::ASK;
    r.op = CompareOp::LE;
    r.trigger_price = 1'000'000;
    r.order_qty = 1;
    r.quota = 2'000'000'000;
    r.one_shot = false;
    r.allow_repeat = true;
    r.tmpl = "buy1";
    r.clordid_base = 1;
    prog.rules.push_back(r);
    CompiledBank bank;
    std::vector<CompileError> errs;
    (void)RuleCompiler::compile(prog, bank, errs);
    drv.stage_and_flip(bank.rules);
    drv.configure(0, 0, static_cast<uint16_t>(kIngUdpPortDefault));  // watchdog off for the bench
    drv.heartbeat();
    drv.set_arm(true);
    HotSetup h;
    md::ItchAddOrder a;
    a.side = protocol::Side::SELL;
    a.shares = 100;
    a.instrument_id = 1;
    a.price_ticks = 999'000;
    uint8_t itch[64];
    std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
    h.fire_len = build_ingress_frame(IngressHeader{}, itch, il, h.fire_frame.data(), h.fire_frame.size());
    a.price_ticks = 1'000'500;
    il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
    h.miss_len = build_ingress_frame(IngressHeader{}, itch, il, h.miss_frame.data(), h.miss_frame.size());
    return h;
}

void section_swmock_hot() {
    std::printf("\n[2] SwMock hot paths (batch of 1M frames, median of %d trials)\n", g_trials);
    for (int fire = 0; fire < 2; ++fire) {
        std::vector<double> t;
        for (int i = 0; i < g_trials; ++i) {
            SwMockDevice d;
            CountSink s;
            d.set_sink(&s);
            const HotSetup h = setup_hot(d);
            const uint8_t* f = fire ? h.fire_frame.data() : h.miss_frame.data();
            const std::size_t n = fire ? h.fire_len : h.miss_len;
            t.push_back(secs([&] {
                for (int k = 0; k < 1'000'000; ++k) {
                    d.rx_frame(f, n);
                }
            }));
            if (fire && s.tx < 1'000'000) {
                std::printf("    unexpected: only %llu fires\n", static_cast<unsigned long long>(s.tx));
            }
        }
        std::printf("    %-34s %6.1f ns/frame\n", fire ? "trigger -> gate -> patch -> audit" : "parse + 16-slot CAM miss",
                    median(t) * 1e9 / 1e6);
    }
}

void section_rtt() {
    std::printf("\n[3] ShmDevice round trip: post trigger frame -> device fires -> host has TX frame (%llu samples)\n",
                static_cast<unsigned long long>(g_rtt));
    common::HardwareClock clk;
    for (int mode = 0; mode < 2; ++mode) {
        ShmDevice d;
        char prefix[24];
        std::snprintf(prefix, sizeof(prefix), "/p5r%d%d", static_cast<int>(::getpid()), mode);
        if (!d.open(prefix, mode == 0 ? ShmDevice::Mode::THREAD : ShmDevice::Mode::PROCESS, LLTS_NODE_PATH)) {
            std::printf("    open failed\n");
            return;
        }
        CountSink s;
        d.set_sink(&s);
        const HotSetup h = setup_hot(d);
        d.sync();
        std::vector<uint64_t> lat;
        lat.reserve(g_rtt);
        for (uint64_t i = 0; i < g_rtt + 10'000; ++i) {
            const uint64_t before = s.tx;
            const uint64_t t0 = clk.now_ns();
            d.rx_frame(h.fire_frame.data(), h.fire_len);
            while (s.tx == before) {
                (void)d.poll();
            }
            const uint64_t t1 = clk.now_ns();
            if (i >= 10'000) {
                lat.push_back(t1 - t0);
            }
        }
        d.sync();
        (void)d.close();
        std::sort(lat.begin(), lat.end());
        auto pct = [&](double p) { return lat[static_cast<std::size_t>(p * static_cast<double>(lat.size() - 1))]; };
        std::printf("    %-20s P50 %6llu ns  P90 %6llu ns  P99 %6llu ns  P99.9 %7llu ns  max %8llu ns\n",
                    mode == 0 ? "thread" : "process (llts_node)", static_cast<unsigned long long>(pct(0.5)),
                    static_cast<unsigned long long>(pct(0.9)), static_cast<unsigned long long>(pct(0.99)),
                    static_cast<unsigned long long>(pct(0.999)), static_cast<unsigned long long>(lat.back()));
    }
}

void section_compiler() {
    std::printf("\n[4] Rule compiler (16-rule program, median of 2,000 runs)\n");
    std::string text;
    for (uint32_t i = 1; i <= 4; ++i) {
        text += "template buy" + std::to_string(i) + " instrument=" + std::to_string(i) + " side=BUY tif=IOC firm=1 account=2\n";
        text += "template sell" + std::to_string(i) + " instrument=" + std::to_string(i) + " side=SELL tif=IOC firm=1 account=2\n";
        text += "risk instrument=" + std::to_string(i) + " max_order_qty=100 band=1..10000000 buy_headroom=1000 sell_headroom=1000\n";
    }
    int k = 0;
    for (uint32_t i = 1; i <= 4; ++i) {
        for (int w = 0; w < 2; ++w) {
            for (int op = 0; op < 2; ++op) {
                text += "rule r" + std::to_string(k) + " instrument=" + std::to_string(i) + (w ? " watch=bid" : " watch=ask") +
                        (op ? " op=>= trigger=1000100" : " op=<= trigger=999900") + " order_qty=5 quota=10 template=" +
                        (w ? "sell" : "buy") + std::to_string(i) + " clordid=" + std::to_string(1000 + k * 10) + "\n";
                ++k;
            }
        }
    }
    std::vector<double> tc;
    std::vector<double> td;
    for (int i = 0; i < 2000; ++i) {
        RuleProgram prog;
        CompiledBank bank;
        std::vector<CompileError> errs;
        tc.push_back(secs([&] { (void)RuleCompiler::compile_text(text, prog, bank, errs); }));
        std::string out;
        td.push_back(secs([&] { out = RuleCompiler::disassemble(bank); }));
        if (!errs.empty()) {
            std::printf("    compile error: %s\n", errs[0].msg.c_str());
            return;
        }
    }
    std::printf("    compile (parse+validate+encode) %.1f us,  disassemble %.1f us,  bank image = %zu B rules + %zu B templates\n",
                median(tc) * 1e6, median(td) * 1e6, sizeof(HalTriggerRule) * kRulesPerBank,
                sizeof(HalOrderTemplate) * kNumTemplates);
}

}  // namespace

int main(int argc, char** argv) {
    test::Leftovers::nodes_follow_me();
    std::string sections = "1234";
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--packets" && i + 1 < argc) {
            g_packets = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--trials" && i + 1 < argc) {
            g_trials = std::atoi(argv[++i]);
        } else if (a == "--rtt" && i + 1 < argc) {
            g_rtt = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--sections" && i + 1 < argc) {
            sections = argv[++i];
        }
    }
    std::printf("LLTS Phase 5 bench — HAL software backends (Apple M3, cntvct 41.67 ns tick)\n");
    if (sections.find('1') != std::string::npos) section_tape();
    if (sections.find('2') != std::string::npos) section_swmock_hot();
    if (sections.find('3') != std::string::npos) section_rtt();
    if (sections.find('4') != std::string::npos) section_compiler();
    return 0;
}
