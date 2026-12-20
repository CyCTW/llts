#pragma once

// Phase 5 CPU/FPGA cross stress: a software strategy and the hardware rules react to the same
// market events while an exchange model checks the *real* exposure after every order.
//
// Injected: PCIe-style posted-write delay (MMIO lands 0..3 packets late, so flips land while
// triggers are firing), watchdog outages (> 5 ms without heartbeat), kill switch pulses,
// quota exhaustion of repeatable rules, random rule arm/disarm (bank flips) and fills.

#include <cstdint>
#include <cstdio>
#include <deque>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "llts/hal/quota_protocol.hpp"
#include "tests/phase5_harness.hpp"

namespace llts::p5 {

// Holds MMIO writes back for a random number of RX frames (posted-write latency); ticks and
// frames pass straight through. MMIO order is preserved (PCIe posted-write ordering).
class DelayedDevice final : public HalDevice {
public:
    DelayedDevice(HalDevice& inner, uint64_t seed, bool enabled) : in_(inner), rng_(seed), enabled_(enabled) {}
    void mmio_write(uint32_t addr, uint64_t value) noexcept override {
        if (!enabled_) {
            in_.mmio_write(addr, value);
            return;
        }
        q_.push_back({addr, value, rng_.below(4)});
    }
    void rx_frame(const uint8_t* d, std::size_t n) noexcept override {
        in_.rx_frame(d, n);
        for (auto& m : q_) {
            if (m.frames_left > 0) {
                --m.frames_left;
            }
        }
        flush_ready();
    }
    void tick(uint32_t n) noexcept override { in_.tick(n); }
    void sync() noexcept override { in_.sync(); }
    std::size_t poll() noexcept override { return in_.poll(); }
    [[nodiscard]] HalControlRegisters read_status() noexcept override { return in_.read_status(); }
    [[nodiscard]] const char* name() const noexcept override { return in_.name(); }
    void flush_all() {
        while (!q_.empty()) {
            in_.mmio_write(q_.front().addr, q_.front().value);
            q_.pop_front();
        }
    }

private:
    void flush_ready() {
        while (!q_.empty() && q_.front().frames_left == 0) {
            in_.mmio_write(q_.front().addr, q_.front().value);
            q_.pop_front();
        }
    }
    struct M {
        uint32_t addr;
        uint64_t value;
        uint32_t frames_left;
    };
    HalDevice& in_;
    Rng rng_;
    bool enabled_;
    std::deque<M> q_;
};

// Buffers device outputs like a DMA ring that software polls after each op.
class BufferSink final : public HalOutputSink {
public:
    void on_tx_frame(const uint8_t* data, std::size_t len) noexcept override { tx.emplace_back(data, data + len); }
    void on_audit(const protocol::HwAuditEvent& e) noexcept override { audits.push_back(e); }
    std::vector<std::vector<uint8_t>> tx;
    std::vector<protocol::HwAuditEvent> audits;
};

struct CrossConfig {
    uint64_t seed{1};
    uint64_t steps{100'000};
    bool delay_mmio{true};
    HwQuotaCoordinator::Options opt{};
    int64_t max_pos{100};
};

struct CrossResult {
    uint64_t steps{0};
    uint64_t sw_orders{0};
    uint64_t hw_orders{0};
    uint64_t hw_fire_audits{0};
    uint64_t hw_blocked{0};
    uint64_t over_limit_events{0};      // exchange exposure > max (must be 0)
    uint64_t ledger_violations{0};      // pos + pending + reserved > max (must be 0)
    uint64_t duplicate_clordid{0};
    uint64_t double_signal{0};          // >1 order (CPU+FPGA) for one market event
    uint64_t unknown_fires{0};
    uint64_t wd_outages{0};
    uint64_t wd_trips{0};
    uint64_t blocked_while_tripped{0};
    uint64_t fired_while_tripped{0};
    uint64_t kills{0};
    uint64_t flips{0};
    uint64_t reclaims{0};
    uint64_t oneshot_releases{0};
    uint64_t sw_skipped_owned{0};
    int64_t peak_long{0};
    int64_t peak_short{0};
    HwQuotaCoordinator::Stats coord{};
};

inline CrossResult run_cross_stress(HalDevice& base_dev, const CrossConfig& cfg) {
    CrossResult res;
    Rng rng(cfg.seed);
    BufferSink sink;
    base_dev.set_sink(&sink);
    DelayedDevice dev(base_dev, cfg.seed ^ 0xABCDEF, cfg.delay_mmio);
    HalDriver drv(dev);

    QuotaRisk risk;
    risk.reset();
    risk.set_global_gate(risk::TradingGateState::ACTIVE);
    risk.configure_throttle(0, 0, 0, 0);
    constexpr uint32_t kInst = 2;
    for (uint32_t i = 1; i <= kInst; ++i) {
        risk::InstrumentRiskConfig rc;
        rc.max_collar_bps = 0;
        rc.max_order_qty = 50;
        rc.max_long_pos = cfg.max_pos;
        rc.max_short_pos = cfg.max_pos;
        rc.max_md_age_ns = 0;
        rc.stp_enabled = false;
        risk.configure_instrument(i, rc);
        risk.on_market_data(i, kMid0, 1);
    }
    auto templates = scenario_templates();
    HwQuotaCoordinator coord(drv, risk, templates, cfg.opt);

    drv.configure(kHalWdTimeoutDefault, 0x20000000U, static_cast<uint16_t>(kIngUdpPortDefault));
    for (const auto& t : templates) {
        drv.write_template(make_order_template(t.spec));
    }
    drv.heartbeat();
    drv.set_arm(true);

    struct ExOrder {
        uint32_t inst;
        protocol::Side side;
        int64_t qty;
        bool hw;
    };
    std::unordered_map<uint64_t, ExOrder> open;
    std::unordered_set<uint64_t> seen_ids;
    std::array<int64_t, kInst + 1> pos{};
    std::array<int64_t, kInst + 1> open_buy{};
    std::array<int64_t, kInst + 1> open_sell{};
    std::array<int64_t, kInst + 1> mid{};
    mid.fill(kMid0);
    uint64_t sw_clordid = 0x5357000000000000ULL;
    uint64_t rule_clordid = 0x4857000000000000ULL;
    uint64_t now_ns = 1;
    uint32_t ticks_since_hb = 0;
    uint64_t outage_until = 0;
    bool tripped_known = false;

    auto check_exposure = [&](uint32_t inst) {
        const int64_t worst_long = pos[inst] + open_buy[inst];
        const int64_t worst_short = pos[inst] - open_sell[inst];
        res.peak_long = std::max(res.peak_long, worst_long);
        res.peak_short = std::min(res.peak_short, worst_short);
        if (worst_long > cfg.max_pos || worst_short < -cfg.max_pos) {
            ++res.over_limit_events;
        }
        const auto& s = risk.slot(inst);
        if (!cfg.opt.naive_shared_quota &&
            (s.confirmed_pos + s.pending_buy + s.hw_reserved_buy > cfg.max_pos ||
             s.confirmed_pos - s.pending_sell - s.hw_reserved_sell < -cfg.max_pos)) {
            ++res.ledger_violations;
        }
    };
    auto exchange_new = [&](uint64_t id, uint32_t inst, protocol::Side side, int64_t qty, bool hw) {
        if (!seen_ids.insert(id).second) {
            ++res.duplicate_clordid;
        }
        open[id] = ExOrder{inst, side, qty, hw};
        (side == protocol::Side::BUY ? open_buy : open_sell)[inst] += qty;
        check_exposure(inst);
    };
    std::vector<std::vector<uint8_t>> txs;
    std::vector<protocol::HwAuditEvent> auds;
    auto drain = [&](uint64_t signal_orders_before, uint64_t& signal_orders) {
        (void)signal_orders_before;
        // The coordinator may publish (MMIO) while consuming audits, which can make the device
        // emit more audits: consume batches until the ring is empty.
        while (!sink.tx.empty() || !sink.audits.empty()) {
        txs.clear();
        auds.clear();
        txs.swap(sink.tx);
        auds.swap(sink.audits);
        for (const auto& f : txs) {
            const uint8_t* o = f.data() + kOrderPayloadOff + exec::kSoupHeaderSize;
            const uint64_t id = common::load_be64(o + exec::OuchEnterOffsets::kClOrdId);
            const protocol::Side side = md::wire_to_side(o[exec::OuchEnterOffsets::kSide]);
            const int64_t qty = common::load_be32(o + exec::OuchEnterOffsets::kQty);
            const uint32_t inst = common::load_be32(o + exec::OuchEnterOffsets::kInstrumentId);
            exchange_new(id, inst, side, qty, true);
            ++res.hw_orders;
            ++signal_orders;
            if (tripped_known) {
                ++res.fired_while_tripped;
            }
        }
        for (const auto& a : auds) {
            const auto code = static_cast<protocol::HwAuditCode>(a.audit_code);
            if (code == protocol::HwAuditCode::WATCHDOG_TRIP) {
                tripped_known = true;
                ++res.wd_trips;
            }
            if (code == protocol::HwAuditCode::RISK_BLOCKED && (a.hw_flags & kHalBlockWatchdog) != 0) {
                ++res.blocked_while_tripped;
            }
            coord.on_audit(a);
        }
        }
    };

    uint64_t dummy = 0;
    uint64_t mseq = 0;
    for (uint64_t step = 0; step < cfg.steps; ++step) {
        ++res.steps;
        now_ns += 1000;
        // ---- control-plane activity ----
        const uint32_t r = rng.below(1000);
        if (r < 30) {
            RuleSpec s;
            const uint32_t inst = 1 + rng.below(kInst);
            const bool ask = rng.chance(500);
            s.instrument_id = inst;
            s.watch = ask ? WatchSide::ASK : WatchSide::BID;
            s.op = ask ? CompareOp::LE : CompareOp::GE;
            s.trigger_price = ask ? mid[inst] - static_cast<int64_t>(rng.below(30)) : mid[inst] + static_cast<int64_t>(rng.below(30));
            s.order_qty = 1 + static_cast<int32_t>(rng.below(15));
            s.one_shot = rng.chance(750);
            s.allow_repeat = !s.one_shot;
            s.quota = s.order_qty * (1 + static_cast<int32_t>(rng.below(s.one_shot ? 2 : 5)));
            s.tmpl = (ask ? "buy" : "sell") + std::to_string(inst);
            s.clordid_base = rule_clordid;
            rule_clordid += 1ULL << 24;
            s.name = "x";
            (void)coord.arm(s);
        } else if (r < 33) {
            coord.disarm(static_cast<int>(rng.below(1u << 16)) % 64);
        } else if (r < 34 && step > outage_until + 6000) {
            // watchdog outage: software stalls for > 5 ms
            outage_until = step + 30;
            ++res.wd_outages;
        } else if (r < 35) {
            drv.set_kill(true);
            ++res.kills;
            drain(0, dummy);
            uint64_t sig = 0;
            for (int k = 0; k < 5; ++k) {  // packets during kill: matches must be blocked
                md::ItchAddOrder a;
                a.side = protocol::Side::SELL;
                a.shares = 1000;
                a.instrument_id = 1;
                a.price_ticks = mid[1] - 40;
                uint8_t itch[64];
                uint8_t f[256];
                const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
                IngressHeader kh;
                kh.mold_seq = ++mseq;
                const std::size_t fl = build_ingress_frame(kh, itch, il, f, sizeof(f));
                dev.rx_frame(f, fl);
                dev.sync();
                drain(0, sig);
            }
            drv.set_kill(false);
        }
        // ---- time base & heartbeat ----
        const bool in_outage = step < outage_until;
        const uint32_t nt = in_outage ? 200 : 1 + rng.below(3);
        dev.tick(nt);
        ticks_since_hb += nt;
        if (!in_outage && ticks_since_hb >= 900) {
            drv.heartbeat();
            ticks_since_hb = 0;
            if (tripped_known) {
                drv.set_arm(false);
                drv.set_arm(true);
                tripped_known = false;
            }
        }
        // ---- market event: CPU and FPGA see the same signal ----
        const uint32_t inst = 1 + rng.below(kInst);
        if (rng.chance(80)) {
            mid[inst] += static_cast<int64_t>(rng.below(11)) - 5;
        }
        const bool ask = rng.chance(500);
        md::ItchAddOrder a;
        a.side = ask ? protocol::Side::SELL : protocol::Side::BUY;
        a.shares = 1 + rng.below(800);
        a.instrument_id = inst;
        a.price_ticks = mid[inst] + static_cast<int64_t>(rng.below(81)) - 40;
        uint8_t itch[64];
        uint8_t f[256];
        const std::size_t il = md::ItchEncoder::encode_add_order(a, itch, sizeof(itch));
        IngressHeader h;
        h.mold_seq = ++mseq;
        const std::size_t fl = build_ingress_frame(h, itch, il, f, sizeof(f));
        uint64_t signal_orders = 0;
        dev.rx_frame(f, fl);
        dev.sync();
        drain(0, signal_orders);
        risk.on_market_data(inst, mid[inst], now_ns);
        // software strategy: same thresholds region as the HW rules
        const bool sw_buy = ask && a.price_ticks <= mid[inst] - 10;
        const bool sw_sell = !ask && a.price_ticks >= mid[inst] + 10;
        if (sw_buy || sw_sell) {
            const int64_t q = 1 + rng.below(20);
            const auto rr = coord.sw_order(inst, ask ? WatchSide::ASK : WatchSide::BID, a.price_ticks, h.mold_seq,
                                           sw_buy ? protocol::Side::BUY : protocol::Side::SELL, q, a.price_ticks, ++sw_clordid,
                                           now_ns);
            if (rr == HwQuotaCoordinator::SwResult::SENT) {
                exchange_new(sw_clordid, inst, sw_buy ? protocol::Side::BUY : protocol::Side::SELL, q, false);
                ++res.sw_orders;
                ++signal_orders;
            }
        }
        if (signal_orders > 1) {
            ++res.double_signal;
        }
        // ---- exchange: fills and cancels ----
        for (auto it = open.begin(); it != open.end();) {
            const uint32_t roll = rng.below(100);
            if (roll < 20) {
                ExOrder& o = it->second;
                const bool fill = roll < 12;
                (o.side == protocol::Side::BUY ? open_buy : open_sell)[o.inst] -= o.qty;
                if (fill) {
                    pos[o.inst] += o.side == protocol::Side::BUY ? o.qty : -o.qty;
                    risk.on_fill(o.inst, o.side, o.qty);
                } else {
                    risk.on_release(o.inst, o.side, o.qty);
                }
                check_exposure(o.inst);
                it = open.erase(it);
            } else {
                ++it;
            }
        }
        // flatten the book now and then so the limits are exercised repeatedly
        for (uint32_t i = 1; i <= kInst; ++i) {
            if (std::abs(pos[i]) > 60 && rng.chance(100)) {
                const int64_t q = pos[i];
                pos[i] = 0;
                risk.on_fill(i, q > 0 ? protocol::Side::SELL : protocol::Side::BUY, std::abs(q), 0);
            }
        }
    }
    dev.flush_all();
    dev.sync();
    drain(0, dummy);
    res.unknown_fires = coord.unknown_fires();
    res.coord = coord.stats();
    res.hw_fire_audits = res.coord.hw_fires;
    res.hw_blocked = res.coord.hw_blocked;
    res.flips = res.coord.publishes;
    res.reclaims = res.coord.reclaims;
    res.oneshot_releases = res.coord.oneshot_releases;
    res.sw_skipped_owned = res.coord.sw_skipped_owned;
    return res;
}

inline void print_cross(const char* who, const CrossResult& r) {
    std::printf("  [%s] steps=%llu sw=%llu hw=%llu (fire audits %llu, blocked %llu) flips=%llu reclaims=%llu oneshot_rel=%llu "
                "sw_skipped_owned=%llu wd_outages=%llu trips=%llu wd_blocked=%llu kills=%llu peak_long=%lld peak_short=%lld | "
                "OVER=%llu LEDGER=%llu DUP=%llu DOUBLE=%llu UNKNOWN=%llu FIRED_TRIPPED=%llu\n",
                who, static_cast<unsigned long long>(r.steps), static_cast<unsigned long long>(r.sw_orders),
                static_cast<unsigned long long>(r.hw_orders), static_cast<unsigned long long>(r.hw_fire_audits),
                static_cast<unsigned long long>(r.hw_blocked), static_cast<unsigned long long>(r.flips),
                static_cast<unsigned long long>(r.reclaims), static_cast<unsigned long long>(r.oneshot_releases),
                static_cast<unsigned long long>(r.sw_skipped_owned), static_cast<unsigned long long>(r.wd_outages),
                static_cast<unsigned long long>(r.wd_trips), static_cast<unsigned long long>(r.blocked_while_tripped),
                static_cast<unsigned long long>(r.kills), static_cast<long long>(r.peak_long),
                static_cast<long long>(r.peak_short), static_cast<unsigned long long>(r.over_limit_events),
                static_cast<unsigned long long>(r.ledger_violations), static_cast<unsigned long long>(r.duplicate_clordid),
                static_cast<unsigned long long>(r.double_signal), static_cast<unsigned long long>(r.unknown_fires),
                static_cast<unsigned long long>(r.fired_while_tripped));
}

}  // namespace llts::p5
