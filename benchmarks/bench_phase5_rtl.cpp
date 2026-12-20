// LLTS Phase 5 RTL benchmark: Verilator cycle-accurate model of rtl/llts_hw_top.sv.
//
//   bench_phase5_rtl [--packets N] [--waveform FILE] [--vcd FILE]
//
//   [1] cut-through latency in clock cycles (first RX byte -> first TX byte), converted at the
//       ASSUMED clocks 250 MHz and 322.26 MHz (Verilator is cycle-accurate, not timing-accurate:
//       no synthesis / place & route was run, so the frequencies are assumptions)
//   [2] watchdog: ticks without heartbeat until the TX gate locks
//   [3] simulation speed (one packet in flight vs back-to-back streaming)
//   [4] ASCII waveform of one triggering packet (pipeline occupancy per cycle)

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>

#include "llts/hal/hal_device_model.hpp"
#include "tests/phase5_harness.hpp"
#include "verilator_device.hpp"

using namespace llts;
using namespace llts::hal;
using namespace llts::p5;

namespace {

class CountSink final : public HalOutputSink {
public:
    void on_tx_frame(const uint8_t*, std::size_t) noexcept override { ++tx; }
    void on_audit(const protocol::HwAuditEvent& e) noexcept override {
        ++audits;
        last = e;
    }
    uint64_t tx{0};
    uint64_t audits{0};
    protocol::HwAuditEvent last{};
};

void arm_hot(HalDriver& drv) {
    const auto decls = scenario_templates();
    for (const auto& t : decls) {
        drv.write_template(make_order_template(t.spec));
    }
    // Full 16-slot bank; the only rule that matches the hot packet sits in the LAST slot so the
    // priority encoder sees all 16 comparators (worst case). Every other rule is disjoint.
    RuleProgram prog;
    prog.templates = decls;
    int slot = 0;
    int k = 0;
    for (uint32_t inst = 1; inst <= 4; ++inst) {
        for (int w = 0; w < 2; ++w) {
            for (int op = 0; op < 2; ++op) {
                RuleSpec r;
                r.instrument_id = inst;
                r.watch = w == 0 ? WatchSide::ASK : WatchSide::BID;
                r.op = op == 0 ? CompareOp::LE : CompareOp::GE;
                const bool hot = inst == 1 && w == 0 && op == 0;
                r.trigger_price = op == 0 ? (hot ? 1'000'000 : 10) : 50'000'000;
                r.order_qty = 1;
                r.quota = 2'000'000'000;
                r.one_shot = false;
                r.allow_repeat = true;
                r.tmpl = (w == 0 ? "buy" : "sell") + std::to_string(inst);
                r.clordid_base = 1 + static_cast<uint64_t>(k) * 0x100000000ULL;
                r.slot = hot ? 15 : slot++;
                r.name = "r" + std::to_string(k++);
                prog.rules.push_back(r);
            }
        }
    }
    CompiledBank bank;
    std::vector<CompileError> errs;
    if (!RuleCompiler::compile(prog, bank, errs)) {
        std::printf("    compile failed: %s\n", errs.empty() ? "?" : errs[0].msg.c_str());
        std::exit(1);
    }
    drv.stage_and_flip(bank.rules);
    drv.configure(0, 0, static_cast<uint16_t>(kIngUdpPortDefault));
    drv.heartbeat();
    drv.set_arm(true);
}

std::size_t hot_frame(uint8_t* f, std::size_t cap, int64_t px) {
    md::ItchAddOrder a;
    a.side = protocol::Side::SELL;
    a.shares = 100;
    a.instrument_id = 1;
    a.price_ticks = px;
    uint8_t itch[64];
    const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
    return build_ingress_frame(IngressHeader{}, itch, il, f, cap);
}

}  // namespace

int main(int argc, char** argv) {
    uint64_t packets = 1'000'000;
    const char* wave = nullptr;
    const char* vcd = nullptr;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--packets" && i + 1 < argc) {
            packets = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--waveform" && i + 1 < argc) {
            wave = argv[++i];
        } else if (a == "--vcd" && i + 1 < argc) {
            vcd = argv[++i];
        }
    }
    std::printf("LLTS Phase 5 RTL bench — Verilator cycle-accurate model of llts_hw_top\n");

    // [1] latency
    {
        VerilatorDevice rtl;
        CountSink s;
        rtl.set_sink(&s);
        HalDriver drv(rtl);
        arm_hot(drv);
        uint8_t f[256];
        const std::size_t n = hot_frame(f, sizeof(f), 999'000);
        rtl.clear_latency();
        for (int i = 0; i < 10'000; ++i) {
            rtl.rx_frame(f, n);
        }
        rtl.sync();
        const auto& lat = rtl.fire_latency_cycles();
        const auto [mn, mx] = std::minmax_element(lat.begin(), lat.end());
        const double c = static_cast<double>(*mx);
        const uint32_t in_beats = static_cast<uint32_t>((n + 7) / 8);
        std::printf("\n[1] Cut-through latency (%zu fired orders, ingress frame %zu B = %u beats, order frame %zu B = 13 beats)\n",
                    lat.size(), n, in_beats, kOrderFrameLen);
        std::printf("    first RX byte -> first TX byte : min %u / max %u cycles\n", *mn, *mx);
        std::printf("      @250 MHz (ASSUMED)    : %.1f ns\n", c * 4.0);
        std::printf("      @322.26 MHz (ASSUMED) : %.1f ns\n", c * 1e3 / 322.26);
        std::printf("    last key byte (price, beat 12) -> first TX byte : %u cycles (%.1f ns @322.26 MHz)\n", *mx - 12,
                    (c - 12.0) * 1e3 / 322.26);
        std::printf("    first RX byte -> last TX byte : %u cycles\n", *mx + 12);
        std::printf("    stage map: beats 0..12 RX (13) | parser reg +0 | CAM C1 +1 | CAM C2 +1 | gate G1 +1 | patcher P1 +1 | P2 +1 | TX reg +1\n");
    }
    // [2] watchdog
    {
        VerilatorDevice rtl;
        CountSink s;
        rtl.set_sink(&s);
        HalDriver drv(rtl);
        drv.heartbeat();
        drv.set_arm(true);
        uint32_t ticks = 0;
        while (s.audits == 0 && ticks < 10'000) {
            rtl.tick(1);
            ++ticks;
        }
        std::printf("\n[2] Watchdog: TX gate locked after %u ticks without heartbeat = %.3f ms (1 us time base); trip audit ts=%llu ns\n",
                    ticks, ticks / 1000.0, static_cast<unsigned long long>(s.last.hw_ts_ns));
        std::printf("    in clock cycles @322.26 MHz the 5 ms window is %llu cycles; the trip itself is 1 cycle after the 5000th tick\n",
                    static_cast<unsigned long long>(5'000'000ULL * 32226 / 100000));
    }
    // [3] simulation speed
    {
        ScenarioConfig cfg;
        cfg.seed = 31;
        cfg.packets = packets;
        RecorderDevice tape;
        {
            DeviceTarget t(tape);
            ScenarioGen gen(cfg);
            (void)gen.run(t);
        }
        std::printf("\n[3] Verilator simulation speed (Release build, single thread, scenario tape of %llu packets, %zu ops)\n",
                    static_cast<unsigned long long>(packets), tape.ops.size());
        for (int streaming = 0; streaming < 2; ++streaming) {
            VerilatorDevice rtl;
            rtl.set_streaming(streaming != 0);
            CountSink s;
            rtl.set_sink(&s);
            const auto t0 = std::chrono::steady_clock::now();
            tape.replay(rtl);
            const double sec = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
            std::printf("    %-26s %.2f s, %llu cycles, %.2f M cycles/s, %.0f k packets/s, %.1f cycles/packet (orders %llu)\n",
                        streaming ? "back-to-back streaming" : "one packet in flight", sec,
                        static_cast<unsigned long long>(rtl.cycles()), static_cast<double>(rtl.cycles()) / sec / 1e6,
                        static_cast<double>(packets) / sec / 1e3, static_cast<double>(rtl.cycles()) / static_cast<double>(packets),
                        static_cast<unsigned long long>(s.tx));
        }
    }
    // [4] waveform
    {
        VerilatorDevice rtl;
        CountSink s;
        rtl.set_sink(&s);
        HalDriver drv(rtl);
        arm_hot(drv);
        rtl.sync();
        std::FILE* f = wave != nullptr ? std::fopen(wave, "w") : stdout;
        if (vcd != nullptr && !rtl.open_vcd(vcd)) {
            std::printf("    VCD open failed\n");
        }
        std::printf("\n[4] Waveform of one triggering packet (cycle 0 = RX beat 0 on the bus)\n");
        rtl.set_cycle_log(f);
        uint8_t fr[256];
        const std::size_t n = hot_frame(fr, sizeof(fr), 999'000);
        rtl.rx_frame(fr, n);
        rtl.sync();
        rtl.idle_cycles(1);
        rtl.set_cycle_log(nullptr);
        rtl.close_vcd();
        if (f != stdout) {
            std::fclose(f);
            std::printf("    written to %s\n", wave);
        }
    }
    return 0;
}
