#pragma once

// Phase 5 shared harness: deterministic HAL scenario generator, golden/device targets and an
// order-preserving SHA-256 trace of everything a device emits.

#include <array>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "llts/common/sha256.hpp"
#include "llts/hal/hal_contract.hpp"
#include "llts/hal/hal_device_model.hpp"
#include "llts/hal/hal_frames.hpp"
#include "llts/hal/rule_compiler.hpp"
#include "llts/md/itch_codec.hpp"

namespace llts::p5 {

using namespace llts::hal;

// --------------------------------------------------------------------------------------------
// Trace: SHA-256 over TX frames ([u16 len BE][bytes]) and audits (64 B), separately.
// --------------------------------------------------------------------------------------------
class TraceHasher final : public HalOutputSink {
public:
    explicit TraceHasher(std::size_t keep_first = 0) : keep_(keep_first) {}

    void on_tx_frame(const uint8_t* data, std::size_t len) noexcept override {
        uint8_t l[2];
        common::store_be16(l, static_cast<uint16_t>(len));
        tx_.update(l, 2);
        tx_.update(data, len);
        ++tx_count_;
        if (frames.size() < keep_) {
            frames.emplace_back(data, data + len);
        }
    }
    void on_audit(const protocol::HwAuditEvent& e) noexcept override {
        audit_.update(reinterpret_cast<const uint8_t*>(&e), sizeof(e));
        ++audit_count_;
        ++per_code_[e.audit_code < 8 ? e.audit_code : 7];
        if (audits.size() < keep_) {
            audits.push_back(e);
        }
    }

    struct Result {
        common::Sha256::Digest tx;
        common::Sha256::Digest audit;
        uint64_t tx_count;
        uint64_t audit_count;
        std::array<uint64_t, 8> per_code;
        bool operator==(const Result& o) const {
            return tx == o.tx && audit == o.audit && tx_count == o.tx_count && audit_count == o.audit_count;
        }
    };
    Result finish() {
        return Result{tx_.finalize(), audit_.finalize(), tx_count_, audit_count_, per_code_};
    }

    std::vector<std::vector<uint8_t>> frames;
    std::vector<protocol::HwAuditEvent> audits;

private:
    common::Sha256 tx_;
    common::Sha256 audit_;
    uint64_t tx_count_{0};
    uint64_t audit_count_{0};
    std::array<uint64_t, 8> per_code_{};
    std::size_t keep_;
};

inline std::string hex(const common::Sha256::Digest& d) {
    char buf[65];
    common::Sha256::to_hex(d, buf);
    return std::string(buf);
}

// --------------------------------------------------------------------------------------------
// Targets: the generator speaks this vocabulary; devices lower it to MMIO, golden interprets.
// --------------------------------------------------------------------------------------------
struct DeviceTarget {
    HalDriver drv;
    explicit DeviceTarget(HalDevice& dev) : drv(dev) {}
    void configure(uint32_t wd, uint32_t seq, uint16_t port) { drv.configure(wd, seq, port); }
    void templates(const std::vector<TemplateDecl>& t) {
        for (const auto& d : t) {
            HalOrderTemplate ht = make_order_template(d.spec);
            drv.write_template(ht);
        }
    }
    void arm(bool a) { drv.set_arm(a); }
    void kill(bool k) { drv.set_kill(k); }
    void heartbeat() { drv.heartbeat(); }
    void tick(uint32_t n) { drv.device().tick(n); }
    void install(RuleProgram& prog, const CompiledBank& bank) {
        (void)prog;
        drv.stage_and_flip(bank.rules);
    }
    void frame(const uint8_t* p, std::size_t n) { drv.device().rx_frame(p, n); }
};

struct GoldenTarget {
    GoldenInterpreter g;
    explicit GoldenTarget(HalOutputSink* s) : g(s) {}
    void configure(uint32_t wd, uint32_t seq, uint16_t port) { g.configure(wd, seq, port); }
    void templates(const std::vector<TemplateDecl>& t) { g.set_templates(t); }
    void arm(bool a) { g.set_arm(a); }
    void kill(bool k) { g.set_kill(k); }
    void heartbeat() { g.heartbeat(); }
    void tick(uint32_t n) { g.tick(n); }
    void install(RuleProgram& prog, const CompiledBank&) { g.install(prog); }
    void frame(const uint8_t* p, std::size_t n) { g.on_frame(p, n); }
};

// --------------------------------------------------------------------------------------------
// Deterministic random scenario.
// --------------------------------------------------------------------------------------------
struct Rng {
    uint64_t s;
    explicit Rng(uint64_t seed) : s(seed * 0x9E3779B97F4A7C15ULL + 1) {}
    uint64_t next() {
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        return s;
    }
    uint32_t below(uint32_t n) { return static_cast<uint32_t>(next() % n); }
    bool chance(uint32_t per_mille) { return below(1000) < per_mille; }
};

inline constexpr uint32_t kNumInstruments = 4;
inline constexpr int64_t kMid0 = 1'000'000;

inline std::vector<TemplateDecl> scenario_templates() {
    std::vector<TemplateDecl> t;
    for (uint32_t i = 0; i < kNumInstruments; ++i) {
        for (int s = 0; s < 2; ++s) {
            TemplateDecl d;
            d.name = std::string(s == 0 ? "buy" : "sell") + std::to_string(i + 1);
            d.id = static_cast<int>(i * 2 + static_cast<uint32_t>(s));
            d.spec.template_id = static_cast<uint16_t>(d.id);
            d.spec.instrument_id = i + 1;
            d.spec.side = s == 0 ? protocol::Side::BUY : protocol::Side::SELL;
            d.spec.tif = exec::OuchTif::IOC;
            d.spec.strategy_id = 5;
            d.spec.firm_id = 77;
            d.spec.account_id = 4242;
            d.spec.net.src_port = static_cast<uint16_t>(40000 + d.id);
            d.spec.net.tcp_ack = 0x1000U * (i + 1);
            t.push_back(d);
        }
    }
    return t;
}

struct ScenarioConfig {
    uint64_t seed{1};
    uint64_t packets{100'000};
    uint32_t reprogram_every{2500};
    uint32_t wd_outage_every{120'000};   // packets
    uint32_t kill_every{90'000};
    bool verbose{false};
};

struct ScenarioStats {
    uint64_t packets{0};
    uint64_t ticks{0};
    uint64_t installs{0};
    uint64_t rejected_programs{0};
    uint64_t wd_outages{0};
    uint64_t kills{0};
};

class ScenarioGen {
public:
    explicit ScenarioGen(const ScenarioConfig& c) : cfg_(c), rng_(c.seed) {
        mids_.fill(kMid0);
        templates_ = scenario_templates();
    }

    template <typename Target>
    ScenarioStats run(Target& t) {
        ScenarioStats st;
        t.configure(kHalWdTimeoutDefault, 0x10000000U, static_cast<uint16_t>(kIngUdpPortDefault));
        t.templates(templates_);
        install_new(t, st);
        t.heartbeat();
        t.arm(true);
        uint32_t ticks_since_hb = 0;
        uint32_t hb_period = 800;
        uint64_t outage_until = 0;
        uint64_t kill_until = 0;
        uint64_t rearm_at = 0;
        for (uint64_t i = 0; i < cfg_.packets; ++i) {
            emit_packet(t);
            ++st.packets;
            if (rng_.chance(450)) {
                const uint32_t n = rng_.chance(20) ? 1 + rng_.below(40) : 1;
                t.tick(n);
                st.ticks += n;
                ticks_since_hb += n;
            }
            const bool in_outage = i < outage_until;
            if (!in_outage && ticks_since_hb >= hb_period) {
                t.heartbeat();
                ticks_since_hb = 0;
                hb_period = 600 + rng_.below(400);
            }
            if (cfg_.wd_outage_every != 0 && i % cfg_.wd_outage_every == cfg_.wd_outage_every / 2) {
                // software stalls: no heartbeat for >5 ms of ticks -> HW must lock the gate
                outage_until = i + 2000;
                const uint32_t gap = 4990 + rng_.below(40);  // straddles the 5000-tick timeout
                t.tick(gap);
                st.ticks += gap;
                ticks_since_hb += gap;
                ++st.wd_outages;
                rearm_at = i + 2500;
            }
            if (rearm_at != 0 && i == rearm_at) {
                t.heartbeat();
                ticks_since_hb = 0;
                t.arm(false);
                t.arm(true);
                rearm_at = 0;
            }
            if (cfg_.kill_every != 0 && i % cfg_.kill_every == cfg_.kill_every / 3) {
                t.kill(true);
                kill_until = i + 800;
                ++st.kills;
            }
            if (kill_until != 0 && i == kill_until) {
                t.kill(false);
                kill_until = 0;
            }
            if (i % cfg_.reprogram_every == cfg_.reprogram_every - 1) {
                install_new(t, st);
            }
            if (rng_.chance(2)) {
                t.arm(false);  // short disarm window: matches must be RISK_BLOCKED(disarmed)
                emit_packet(t);
                ++st.packets;
                t.arm(true);
            }
        }
        return st;
    }

private:
    template <typename Target>
    void install_new(Target& t, ScenarioStats& st) {
        RuleProgram prog;
        prog.templates = templates_;
        int slot = 0;
        for (uint32_t inst = 1; inst <= kNumInstruments; ++inst) {
            const int64_t mid = mids_[inst - 1];
            for (int watch = 0; watch < 2; ++watch) {
                // LE rule + disjoint GE rule per (instrument, watched side)
                for (int k = 0; k < 2; ++k) {
                    if (rng_.chance(150)) {
                        continue;  // leave some slots empty
                    }
                    RuleSpec r;
                    r.name = "r" + std::to_string(slot);
                    r.slot = slot;
                    r.instrument_id = inst;
                    r.watch = watch == 0 ? WatchSide::ASK : WatchSide::BID;
                    r.op = k == 0 ? CompareOp::LE : CompareOp::GE;
                    const int64_t dist = 5 + static_cast<int64_t>(rng_.below(60));
                    r.trigger_price = k == 0 ? mid - dist : mid + dist;
                    r.min_qty = static_cast<int32_t>(rng_.below(300));
                    r.order_qty = 1 + static_cast<int32_t>(rng_.below(20));
                    r.price_offset = static_cast<int32_t>(rng_.below(5)) - 2;
                    const bool repeat = rng_.chance(300);
                    r.one_shot = !repeat;
                    r.allow_repeat = repeat;
                    r.quota = r.order_qty * (repeat ? 2 + static_cast<int32_t>(rng_.below(4)) : 1 + static_cast<int32_t>(rng_.below(3)));
                    // buy on asks, sell on bids
                    r.tmpl = (watch == 0 ? "buy" : "sell") + std::to_string(inst);
                    r.clordid_base = next_clordid_;
                    next_clordid_ += static_cast<uint64_t>(r.quota / r.order_qty) + 1;
                    r.epoch = st.installs + 1;
                    prog.rules.push_back(r);
                    ++slot;
                }
            }
        }
        std::vector<CompileError> errs;
        CompiledBank bank;
        if (!RuleCompiler::compile(prog, bank, errs)) {
            ++st.rejected_programs;
            if (cfg_.verbose) {
                for (const auto& e : errs) {
                    std::fprintf(stderr, "compile: %s\n", e.msg.c_str());
                }
            }
            return;
        }
        t.install(prog, bank);
        ++st.installs;
    }

    template <typename Target>
    void emit_packet(Target& t) {
        uint8_t itch[64];
        uint8_t frame[256];
        const uint32_t kind = rng_.below(1000);
        const uint32_t inst = rng_.chance(30) ? 9 : 1 + rng_.below(kNumInstruments);
        int64_t& mid = mids_[(inst - 1) % kNumInstruments];
        if (rng_.chance(50)) {
            mid += static_cast<int64_t>(rng_.below(21)) - 10;
        }
        IngressHeader h;
        h.mold_seq = ++mold_seq_;
        std::size_t ilen = 0;
        if (kind < 880) {
            md::ItchAddOrder a;
            a.timestamp_ns = mold_seq_ * 1000;
            a.order_ref = mold_seq_;
            a.side = rng_.chance(500) ? protocol::Side::BUY : protocol::Side::SELL;
            a.shares = 1 + rng_.below(1000);
            a.instrument_id = inst;
            a.price_ticks = mid + static_cast<int64_t>(rng_.below(161)) - 80;
            ilen = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
            if (rng_.chance(5)) {
                itch[19] = 'X';  // invalid side byte: never triggers
            }
        } else if (kind < 930) {
            const uint32_t sub = rng_.below(4);
            if (sub == 0) {
                ilen = md::ItchEncoder::encode_order_delete(md::ItchOrderDelete{0, 0, mold_seq_, mold_seq_ - 1}, itch, sizeof(itch));
            } else if (sub == 1) {
                ilen = md::ItchEncoder::encode_order_executed(md::ItchOrderExecuted{0, 0, mold_seq_, mold_seq_ - 1, 10, mold_seq_}, itch,
                                                              sizeof(itch));
            } else if (sub == 2) {
                ilen = md::ItchEncoder::encode_order_cancel(md::ItchOrderCancel{0, 0, mold_seq_, mold_seq_ - 1, 5}, itch, sizeof(itch));
            } else {
                ilen = md::ItchEncoder::encode_system_event(md::ItchSystemEvent{0, 0, mold_seq_, 'O'}, itch, sizeof(itch));
            }
        } else {
            md::ItchAddOrder a;
            a.side = protocol::Side::SELL;
            a.shares = 500;
            a.instrument_id = inst;
            a.price_ticks = mid - 100;  // would trigger LE ask rules if accepted
            ilen = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
            const uint32_t sub = rng_.below(6);
            if (sub == 0) {
                h.udp_dst_port = 26401;
            } else if (sub == 1) {
                h.ethertype = 0x86DD;
            } else if (sub == 2) {
                h.ip_proto = 6;
            } else if (sub == 3) {
                h.mold_count = 2;
            }
            std::size_t flen = build_ingress_frame(h, itch, ilen, frame, sizeof(frame));
            if (sub == 4) {
                flen -= 1 + rng_.below(8);  // truncated: last price bytes missing
            } else if (sub == 5) {
                const std::size_t pad = 1 + rng_.below(40);  // trailing bytes (still triggers)
                for (std::size_t k = 0; k < pad; ++k) {
                    frame[flen + k] = static_cast<uint8_t>(rng_.next());
                }
                flen += pad;
            }
            t.frame(frame, flen);
            return;
        }
        const std::size_t flen = build_ingress_frame(h, itch, ilen, frame, sizeof(frame));
        t.frame(frame, flen);
    }

    ScenarioConfig cfg_;
    Rng rng_;
    std::array<int64_t, kNumInstruments> mids_{};
    std::vector<TemplateDecl> templates_;
    uint64_t mold_seq_{0};
    uint64_t next_clordid_{0x4C4C000000000000ULL};
};

// Records the exact op stream a driver produces, for replay timing (benchmarks).
class RecorderDevice final : public HalDevice {
public:
    struct Op {
        HalOpKind kind;
        uint32_t a;      // addr / tick count / byte offset
        uint64_t v;      // mmio value / frame length
    };
    void mmio_write(uint32_t addr, uint64_t value) noexcept override { ops.push_back({HalOpKind::MMIO_WRITE, addr, value}); }
    void rx_frame(const uint8_t* d, std::size_t n) noexcept override {
        ops.push_back({HalOpKind::RX_FRAME, static_cast<uint32_t>(bytes.size()), n});
        bytes.insert(bytes.end(), d, d + n);
    }
    void tick(uint32_t n) noexcept override { ops.push_back({HalOpKind::TICK, n, 0}); }
    void sync() noexcept override {}
    std::size_t poll() noexcept override { return 0; }
    [[nodiscard]] HalControlRegisters read_status() noexcept override { return HalControlRegisters{}; }
    [[nodiscard]] const char* name() const noexcept override { return "Recorder"; }

    void replay(HalDevice& dev) const {
        for (const Op& o : ops) {
            switch (o.kind) {
                case HalOpKind::MMIO_WRITE: dev.mmio_write(o.a, o.v); break;
                case HalOpKind::RX_FRAME: dev.rx_frame(bytes.data() + o.a, static_cast<std::size_t>(o.v)); break;
                case HalOpKind::TICK: dev.tick(o.a); break;
                default: break;
            }
        }
        dev.sync();
    }
    std::vector<Op> ops;
    std::vector<uint8_t> bytes;
};

inline bool same_status(const HalControlRegisters& a, const HalControlRegisters& b) {
    return std::memcmp(&a, &b, sizeof(a)) == 0;
}

}  // namespace llts::p5
