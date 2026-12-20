// Phase 5 — Rule Compiler: parse / validate / compile / disassemble round trip, illegal rules,
// bit layout and the golden interpreter on a hand-written program.

#include <cstdio>
#include <cstring>
#include <string>

#include "llts/hal/hal_device_model.hpp"
#include "llts/hal/rule_compiler.hpp"
#include "tests/phase5_harness.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::hal;

namespace {

const char* kProgram = R"(# two instruments, buy-on-ask snipers + one repeatable sell rule
template buy7  id=0 instrument=7 side=BUY  tif=IOC firm=1 account=42 strategy=3 src_port=40001 tcp_ack=99
template sell7 id=1 instrument=7 side=SELL tif=IOC firm=1 account=42 strategy=3
template buy8  instrument=8 side=BUY tif=DAY firm=1 account=43 dst_ip=10.1.2.3 dst_mac=02:aa:bb:cc:dd:ee
risk instrument=7 max_order_qty=50 band=900000..1100000 buy_headroom=100 sell_headroom=100
rule snipe7 slot=0 instrument=7 watch=ask op=<= trigger=1000000 min_qty=100 order_qty=10 \
     offset=0 quota=40 template=buy7 one_shot=1 clordid=0x5000 epoch=1
rule fade7  instrument=7 watch=bid op=>= trigger=1000500 min_qty=0 order_qty=5 offset=-1 quota=15 \
     template=sell7 one_shot=0 allow_repeat=1 clordid=0x6000 epoch=1
rule snipe8 instrument=8 watch=ask op=<= trigger=2000 order_qty=1 quota=1 template=buy8 clordid=0x7000
)";

bool compile_ok(const std::string& text, CompiledBank& bank, std::vector<CompileError>& errs) {
    RuleProgram prog;
    return RuleCompiler::compile_text(text, prog, bank, errs);
}

bool rejects(const std::string& text, const char* needle) {
    CompiledBank bank;
    std::vector<CompileError> errs;
    if (compile_ok(text, bank, errs)) {
        std::printf("    expected rejection containing '%s' but program compiled\n", needle);
        return false;
    }
    for (const auto& e : errs) {
        if (e.msg.find(needle) != std::string::npos) {
            return true;
        }
    }
    std::printf("    rejection did not mention '%s':\n", needle);
    for (const auto& e : errs) {
        std::printf("      line %d: %s\n", e.line, e.msg.c_str());
    }
    return false;
}

}  // namespace

LLTS_TEST(compile_layout_and_slots) {
    CompiledBank bank;
    std::vector<CompileError> errs;
    LLTS_REQUIRE(compile_ok(kProgram, bank, errs));
    LLTS_EXPECT_EQ(bank.rule_count, 3U);
    const HalTriggerRule& r0 = bank.rules[0];
    LLTS_EXPECT_EQ(r0.instrument_id, 7U);
    LLTS_EXPECT_EQ(r0.trigger_price_ticks, 1000000);
    LLTS_EXPECT_EQ(r0.compare_op, 0);
    LLTS_EXPECT_EQ(r0.trigger_side, 1);
    LLTS_EXPECT_EQ(r0.one_shot, 1);
    LLTS_EXPECT_EQ(r0.enabled, 1);
    LLTS_EXPECT_EQ(r0.allocated_qty_quota, 40);
    LLTS_EXPECT_EQ(r0.base_client_order_id, 0x5000ULL);
    const HalTriggerRule& r1 = bank.rules[1];  // auto-assigned slot
    LLTS_EXPECT_EQ(r1.compare_op, 1);
    LLTS_EXPECT_EQ(r1.trigger_side, 0);
    LLTS_EXPECT_EQ(r1.one_shot, 0);
    LLTS_EXPECT_EQ(r1.order_price_offset, -1);
    LLTS_EXPECT_EQ(r1.template_id, 1);
    LLTS_EXPECT_EQ(bank.rules[2].template_id, 2);  // buy8 got the first free id
    // qword layout matches the MMIO map (q3 = consumed | enabled | op | side | one_shot)
    const uint64_t q3 = qword_of(r0, 3);
    LLTS_EXPECT_EQ((q3 >> 32) & 0xFF, 1ULL);
    LLTS_EXPECT_EQ((q3 >> 48) & 0xFF, 1ULL);
    LLTS_EXPECT_EQ((q3 >> 56) & 0xFF, 1ULL);
    // templates: OUCH bytes come from the Phase 1 pre-built template
    const HalOrderTemplate& t0 = bank.templates[0];
    LLTS_EXPECT_EQ(t0.frame_length, kOrderFrameLen);
    LLTS_EXPECT_EQ(t0.clordid_offset, 58);
    LLTS_EXPECT_EQ(t0.qty_offset, 67);
    LLTS_EXPECT_EQ(t0.price_offset, 75);
    LLTS_EXPECT_EQ(t0.tcp_seq_offset, 38);
    LLTS_EXPECT_EQ(t0.frame_bytes[kOrderPayloadOff + 3], 'O');
    LLTS_EXPECT_EQ(t0.frame_bytes[kOrderPayloadOff + 3 + exec::OuchEnterOffsets::kSide], 'B');
    LLTS_EXPECT_EQ(bank.templates[1].frame_bytes[kOrderPayloadOff + 3 + exec::OuchEnterOffsets::kSide], 'S');
    LLTS_EXPECT_EQ(tcp_checksum_full(t0.frame_bytes, kOrderFrameLen), common::load_be16(t0.frame_bytes + 50));
}

LLTS_TEST(disassemble_round_trip_is_bit_identical) {
    CompiledBank a;
    std::vector<CompileError> errs;
    LLTS_REQUIRE(compile_ok(kProgram, a, errs));
    const std::string text = RuleCompiler::disassemble(a);
    CompiledBank b;
    std::vector<CompileError> errs2;
    const bool ok = compile_ok(text, b, errs2);
    if (!ok) {
        std::printf("%s\n", text.c_str());
        for (const auto& e : errs2) {
            std::printf("  line %d: %s\n", e.line, e.msg.c_str());
        }
    }
    LLTS_REQUIRE(ok);
    LLTS_EXPECT_EQ(std::memcmp(a.rules.data(), b.rules.data(), sizeof(a.rules)), 0);
    LLTS_EXPECT_EQ(std::memcmp(a.templates.data(), b.templates.data(), sizeof(a.templates)), 0);
    // and the text is a fixed point
    LLTS_EXPECT_TRUE(RuleCompiler::disassemble(b) == text);
    std::printf("%s", text.c_str());

    // Random programs from the scenario generator also round-trip.
    uint64_t trips = 0;
    for (uint64_t seed = 1; seed <= 300; ++seed) {
        RuleProgram prog;
        prog.templates = p5::scenario_templates();
        p5::Rng rng(seed);
        int slot = 0;
        for (uint32_t inst = 1; inst <= 4; ++inst) {
            for (int w = 0; w < 2; ++w) {
                RuleSpec r;
                r.name = "x" + std::to_string(slot);
                r.slot = slot;
                r.instrument_id = inst;
                r.watch = w == 0 ? WatchSide::ASK : WatchSide::BID;
                r.op = rng.chance(500) ? CompareOp::LE : CompareOp::GE;
                r.trigger_price = 1000 + rng.below(100000);
                r.min_qty = static_cast<int32_t>(rng.below(1000));
                r.order_qty = 1 + static_cast<int32_t>(rng.below(100));
                r.price_offset = static_cast<int32_t>(rng.below(21)) - 10;
                r.quota = r.order_qty * (1 + static_cast<int32_t>(rng.below(5)));
                r.one_shot = rng.chance(700);
                r.allow_repeat = !r.one_shot;
                r.tmpl = (w == 0 ? "buy" : "sell") + std::to_string(inst);
                r.clordid_base = 0x100000ULL * static_cast<uint64_t>(slot + 1) + rng.below(1000);
                r.epoch = seed;
                prog.rules.push_back(r);
                ++slot;
            }
        }
        CompiledBank x;
        std::vector<CompileError> e1;
        LLTS_REQUIRE(RuleCompiler::compile(prog, x, e1));
        CompiledBank y;
        std::vector<CompileError> e2;
        LLTS_REQUIRE(compile_ok(RuleCompiler::disassemble(x), y, e2));
        LLTS_EXPECT_EQ(std::memcmp(x.rules.data(), y.rules.data(), sizeof(x.rules)), 0);
        LLTS_EXPECT_EQ(std::memcmp(x.templates.data(), y.templates.data(), sizeof(x.templates)), 0);
        ++trips;
    }
    std::printf("  %llu random programs: compile -> disassemble -> compile bit-identical\n",
                static_cast<unsigned long long>(trips));
}

LLTS_TEST(illegal_rules_are_rejected) {
    const std::string hdr = "template b id=0 instrument=7 side=BUY\ntemplate s id=1 instrument=7 side=SELL\n";
    const std::string ok_rule = "rule a instrument=7 watch=ask op=<= trigger=1000 order_qty=10 quota=10 template=b clordid=1\n";
    CompiledBank bank;
    std::vector<CompileError> errs;
    LLTS_EXPECT_TRUE(compile_ok(hdr + ok_rule, bank, errs));

    int n = 0;
    auto check = [&](const std::string& prog, const char* needle) {
        ++n;
        LLTS_EXPECT_TRUE(rejects(prog, needle));
    };
    // ranges
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=0 order_qty=10 quota=10 template=b clordid=1\n", "trigger price");
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=10 order_qty=0 quota=10 template=b clordid=1\n", "order_qty must be");
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=10 order_qty=10 quota=5 template=b clordid=1\n", "cannot cover");
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=10 min_qty=-1 order_qty=1 quota=5 template=b clordid=1\n", "min_qty");
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=10 order_qty=1 offset=-20 quota=5 template=b clordid=1\n", "<= 0");
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=10 order_qty=1 quota=5 template=b clordid=0\n", "clordid base");
    // anti-runaway default
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=10 order_qty=1 quota=5 template=b one_shot=0 clordid=1\n", "allow_repeat");
    // references / consistency
    check(hdr + "rule a instrument=7 watch=ask op=<= trigger=10 order_qty=1 quota=5 template=zz clordid=1\n", "unknown template");
    check(hdr + "rule a instrument=8 watch=ask op=<= trigger=10 order_qty=1 quota=5 template=b clordid=1\n", "instrument 8");
    check(hdr + ok_rule + ok_rule, "duplicate rule name");
    check(hdr + "template b id=2 instrument=7 side=BUY\n" + ok_rule, "duplicate template name");
    check(hdr + "template c id=1 instrument=7 side=BUY\n" + ok_rule, "duplicate id");
    // risk: size, band, headroom
    check(hdr + "risk instrument=7 max_order_qty=5\n" + ok_rule, "max_order_qty");
    check(hdr + "risk instrument=7 band=2000..3000\n" + ok_rule, "outside band");
    check(hdr + "risk instrument=7 band=900..1000\nrule a instrument=7 watch=ask op=<= trigger=1000 order_qty=1 offset=5 quota=1 template=b clordid=1\n",
          "worst-case order price");
    check(hdr + "risk instrument=7 buy_headroom=15\n" + ok_rule +
              "rule a2 instrument=7 watch=bid op=<= trigger=500 order_qty=10 quota=10 template=b clordid=100\n",
          "exceeds risk headroom");
    // conflicts
    check(hdr + ok_rule + "rule c instrument=7 watch=ask op=<= trigger=900 order_qty=1 quota=1 template=b clordid=50\n", "overlapping price");
    check(hdr + ok_rule + "rule c instrument=7 watch=ask op=>= trigger=999 order_qty=1 quota=1 template=b clordid=50\n", "overlapping price");
    check(hdr + ok_rule + "rule c instrument=7 watch=ask op=>= trigger=1001 order_qty=1 quota=1 template=b clordid=1\n", "ClOrdID");
    // capacity
    {
        std::string p = hdr;
        for (int i = 0; i < 17; ++i) {
            p += "rule r" + std::to_string(i) + " instrument=7 watch=ask op=<= trigger=10 order_qty=1 quota=1 template=b clordid=" +
                 std::to_string(1000 + i * 10) + "\n";
        }
        check(p, "bank capacity");
    }
    check(hdr + "rule a slot=16 instrument=7 watch=ask op=<= trigger=10 order_qty=1 quota=1 template=b clordid=1\n", "out of range");
    // syntax
    check(hdr + "rule a instrument=7 watch=up op=<= trigger=10 order_qty=1 quota=1 template=b clordid=1\n", "bad value");
    check(hdr + "rule a instrument=7 watch=ask op=< trigger=10 order_qty=1 quota=1 template=b clordid=1\n", "bad value");
    check(hdr + "frobnicate x=1\n", "unknown statement");
    check("template t id=0 instrument=7 side=BUY dst_ip=10.0.0.300\n", "bad value");
    std::printf("  %d illegal programs rejected with the expected diagnostic\n", n);
}

LLTS_TEST(golden_interpreter_matches_device_on_hand_program) {
    RuleProgram prog;
    CompiledBank bank;
    std::vector<CompileError> errs;
    LLTS_REQUIRE(RuleCompiler::compile_text(kProgram, prog, bank, errs));

    p5::TraceHasher hg(64);
    GoldenInterpreter g(&hg);
    g.set_templates(prog.templates);
    g.configure(5000, 1000, static_cast<uint16_t>(kIngUdpPortDefault));
    g.install(prog);
    g.heartbeat();
    g.set_arm(true);

    p5::TraceHasher hd(64);
    SwMockDevice dev;
    dev.set_sink(&hd);
    HalDriver drv(dev);
    drv.configure(5000, 1000, static_cast<uint16_t>(kIngUdpPortDefault));
    for (std::size_t i = 0; i < kNumTemplates; ++i) {
        if (bank.template_used[i]) {
            drv.write_template(bank.templates[i]);
        }
    }
    drv.stage_and_flip(bank.rules);
    drv.heartbeat();
    drv.set_arm(true);

    auto send = [&](uint32_t inst, protocol::Side side, int64_t px, uint32_t shares) {
        md::ItchAddOrder a;
        a.side = side;
        a.shares = shares;
        a.instrument_id = inst;
        a.price_ticks = px;
        uint8_t itch[64];
        uint8_t f[256];
        const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
        const std::size_t fl = build_ingress_frame(IngressHeader{}, itch, il, f, sizeof(f));
        g.on_frame(f, fl);
        dev.rx_frame(f, fl);
    };
    send(7, protocol::Side::SELL, 1000001, 500);  // above trigger: no hit
    send(7, protocol::Side::SELL, 999990, 50);    // below min_qty: no hit
    send(7, protocol::Side::SELL, 999990, 100);   // FIRE snipe7 (one-shot)
    send(7, protocol::Side::SELL, 999000, 900);   // snipe7 self-locked: nothing
    for (int i = 0; i < 4; ++i) {
        send(7, protocol::Side::BUY, 1000600, 1);  // fade7 fires 3x then quota-blocked
    }
    send(8, protocol::Side::SELL, 1999, 1);        // snipe8
    const auto rg = hg.finish();
    const auto rd = hd.finish();
    LLTS_EXPECT_TRUE(rg == rd);
    LLTS_EXPECT_EQ(rg.per_code[1], 5ULL);  // 1 + 3 + 1 fired
    LLTS_EXPECT_EQ(rg.per_code[2], 1ULL);  // 1 quota block
    LLTS_REQUIRE(hd.audits.size() >= 6);
    // fade7: ClOrdID = base + fired_count, price = market + offset
    LLTS_EXPECT_EQ(hd.audits[2].client_order_id, 0x6000ULL);
    LLTS_EXPECT_EQ(hd.audits[4].client_order_id, 0x6002ULL);
    LLTS_EXPECT_EQ(hd.audits[2].price_ticks, 1000599);
    LLTS_EXPECT_EQ(hd.audits[5].audit_code, static_cast<uint8_t>(protocol::HwAuditCode::RISK_BLOCKED));
    LLTS_EXPECT_EQ(hd.audits[5].hw_flags, kHalBlockQuota);
    // TCP sequence advances by the 47 B SoupBinTCP+OUCH payload per order
    LLTS_REQUIRE(hd.frames.size() == 5);
    LLTS_EXPECT_EQ(common::load_be32(hd.frames[0].data() + kTcpSeqOff), 1000U);
    LLTS_EXPECT_EQ(common::load_be32(hd.frames[1].data() + kTcpSeqOff), 1047U);
    LLTS_EXPECT_EQ(dev.read_status().cfg_tcp_seq_next, 1000ULL + 5 * 47);
}

LLTS_TEST_MAIN()
