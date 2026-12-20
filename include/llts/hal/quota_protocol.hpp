#pragma once

// Phase 5 — CPU/FPGA anti-double-spend protocol (software side).
//
//   1. Hard quota partition: before a rule reaches hardware, its whole quota is moved into
//      the Phase 2 InlinePreTradeRisk `hw_reserved_{buy,sell}` bucket. Software orders are
//      checked against pos + pending + hw_reserved, so CPU + FPGA can never exceed the limit.
//   2. Every publish installs *fresh* rule instances in the inactive bank (the hardware's
//      consumed counter restarts), so an instance = (rule, bank version) owns its own
//      reservation; a carried-forward rule needs new headroom while the old instance drains.
//   3. Reclaim is Freeze -> Drain -> Reconcile -> Reclaim: the old instance is frozen by the
//      flip; the audit ring is drained until the BANK_COMMIT for that flip (every fire of the
//      old bank precedes it in the ring); each RULE_FIRED already moved its qty from
//      hw_reserved to pending (reconcile); only then is (quota - consumed) released.
//   4. A one-shot RULE_FIRED audit proves the HW self-locked that instance, so its remainder
//      is released immediately.
//   5. Signal ownership: a market signal (MoldUDP64 sequence s) belongs to the hardware if an
//      instance covering it was live in the bank that processed s. BANK_COMMIT audits carry the
//      commit point c (last sequence processed under the old bank), so an instance of version v
//      owns (c_v, c_freeze]. Until those points are known the software assumes ownership. This
//      is what prevents "both CPU and FPGA sent an order for the same event" even when the
//      reclaim of a rule is drained in the same batch as its last fire.

#include <cstdint>
#include <string>
#include <vector>

#include "llts/hal/hal_contract.hpp"
#include "llts/hal/hal_device_model.hpp"
#include "llts/hal/rule_compiler.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"

namespace llts::hal {

using QuotaRisk = risk::InlinePreTradeRisk<64, 4, 64, 256>;

struct HwQuotaOptions {
    bool naive_shared_quota{false};  // negative control: do NOT reserve (shared floating quota)
    bool naive_no_ownership{false};  // negative control: SW trades signals HW also watches
};

class HwQuotaCoordinator {
public:
    using Options = HwQuotaOptions;

    struct Stats {
        uint64_t publishes{0};
        uint64_t deferred_publishes{0};
        uint64_t hw_fires{0};
        uint64_t hw_blocked{0};
        uint64_t reclaims{0};
        uint64_t reclaimed_qty{0};
        uint64_t oneshot_releases{0};
        uint64_t arm_rejected_headroom{0};
        uint64_t arm_rejected_conflict{0};
        uint64_t carry_shrunk{0};
        uint64_t sw_skipped_owned{0};
        uint64_t sw_rejected_risk{0};
        uint64_t sw_sent{0};
        uint64_t watchdog_trips{0};
    };

    HwQuotaCoordinator(HalDriver& drv, QuotaRisk& risk, std::vector<TemplateDecl> templates, Options opt = {})
        : drv_(drv), risk_(risk), templates_(std::move(templates)), opt_(opt) {}

    // ---------------- rule lifecycle ----------------
    // Returns a rule handle (>= 0) or -1 when there is not enough headroom / capacity.
    int arm(const RuleSpec& spec) {
        if (rules_.size() >= kRulesPerBank) {
            ++stats_.arm_rejected_headroom;
            return -1;
        }
        const protocol::Side side = template_side(spec.tmpl);
        for (const auto& o : rules_) {
            // one bank never holds two rules that could shadow each other (compiler rule)
            if (!o.retired && o.spec.instrument_id == spec.instrument_id && o.spec.watch == spec.watch &&
                detail::regions_intersect(o.spec.op, o.spec.trigger_price, spec.op, spec.trigger_price)) {
                ++stats_.arm_rejected_conflict;
                return -1;
            }
        }
        if (!opt_.naive_shared_quota && headroom(spec.instrument_id, side) < spec.quota) {
            ++stats_.arm_rejected_headroom;
            return -1;
        }
        Rule r;
        r.handle = next_handle_++;
        r.spec = spec;
        r.side = side;
        r.remaining_budget = spec.quota;
        rules_.push_back(r);
        publish();
        return r.handle;
    }

    void disarm(int handle) {
        for (auto& r : rules_) {
            if (r.handle == handle) {
                r.retired = true;
            }
        }
        publish();
    }

    // ---------------- audit ring consumer (channel 4) ----------------
    void on_audit(const protocol::HwAuditEvent& e) {
        const auto code = static_cast<protocol::HwAuditCode>(e.audit_code);
        if (code == protocol::HwAuditCode::RULE_FIRED) {
            ++stats_.hw_fires;
            Instance* in = find_instance(static_cast<uint32_t>(e.trigger_rule_id >> 16),
                                         static_cast<uint16_t>(e.trigger_rule_id & 0xFFFFU));
            if (in == nullptr) {
                ++unknown_fires_;
                return;
            }
            in->consumed += e.qty;
            // Reconcile: the order now exists at the venue -> it is pending, no longer reserved.
            move_reserved_to_pending(in->instrument_id, in->side, e.qty);
            for (auto& r : rules_) {
                if (r.handle == in->rule_handle) {
                    r.remaining_budget -= e.qty;
                    r.fired = true;
                }
            }
            hw_orders_.push_back(HwOrder{e.client_order_id, in->instrument_id, in->side, e.qty});
            if (in->one_shot) {
                // the fire audit proves the HW cleared `enabled` for this instance
                release(*in, in->quota - in->consumed);
                in->quota = in->consumed;
                ++stats_.oneshot_releases;
                publish();  // retire the self-locked instance from the live bank
            }
        } else if (code == protocol::HwAuditCode::RISK_BLOCKED) {
            ++stats_.hw_blocked;
        } else if (code == protocol::HwAuditCode::BANK_COMMIT) {
            acked_version_ = static_cast<uint32_t>(e.trigger_rule_id >> 16);
            // C02: BANK_COMMIT carries both the monotonic high watermark (old bank upper bound)
            // in client_order_id and the contiguous watermark (new bank lower bound) in
            // price_ticks. Enforce software-side monotonicity as defense-in-depth.
            const uint64_t commit_high = e.client_order_id;
            const uint64_t commit_contig = e.price_ticks > 0 ? static_cast<uint64_t>(e.price_ticks) : 0ULL;
            if (commit_high > max_commit_high_) {
                max_commit_high_ = commit_high;
            }
            if (commit_contig > max_commit_contig_) {
                max_commit_contig_ = commit_contig;
            }
            for (auto& in : instances_) {
                if (in.version == acked_version_) {
                    in.live_from = max_commit_contig_;
                }
            }
            // Drain complete for every instance frozen by a flip <= acked_version_.
            for (std::size_t i = 0; i < instances_.size();) {
                Instance& in = instances_[i];
                if (in.frozen && in.freeze_version <= acked_version_) {
                    release(in, in.quota - in.consumed);
                    ++stats_.reclaims;
                    in.dead_after = max_commit_high_;
                    tombstones_.push_back(in);
                    instances_.erase(instances_.begin() + static_cast<std::ptrdiff_t>(i));
                } else {
                    ++i;
                }
            }
            if (dirty_) {
                publish();
            }
        } else if (code == protocol::HwAuditCode::WATCHDOG_TRIP) {
            ++stats_.watchdog_trips;
        }
    }

    // ---------------- software strategy path ----------------
    enum class SwResult : uint8_t { SENT, SKIPPED_HW_OWNS_SIGNAL, RISK_REJECTED };

    // A software order reacting to market signal (instrument, the side of the book that moved,
    // price). Hardware ownership is checked first, then the Phase 2 7-check risk gate.
    SwResult sw_order(uint32_t inst, WatchSide signal_side, int64_t signal_px, uint64_t signal_seq, protocol::Side side,
                      int64_t qty, int64_t price, uint64_t clordid, uint64_t now_ns) {
        // C02: only prune tombstones once CPU has *contiguously* moved past dead_after, so
        // out-of-order / gapped signals never prematurely drop pending hardware ownership.
        if (signal_seq == sw_contig_seq_ + 1ULL) {
            sw_contig_seq_ = signal_seq;
        }
        std::erase_if(tombstones_, [&](const Instance& t) { return t.dead_after < sw_contig_seq_; });
        if (!opt_.naive_no_ownership && hw_owns(inst, signal_side, signal_px, signal_seq)) {
            ++stats_.sw_skipped_owned;
            return SwResult::SKIPPED_HW_OWNS_SIGNAL;
        }
        risk::RiskOrderRequest req;
        req.client_order_id = clordid;
        req.now_ns = now_ns;
        req.price_ticks = price;
        req.qty = qty;
        req.instrument_id = inst;
        req.side = side;
        req.action = protocol::OrderAction::NEW;
        if (risk_.check_and_reserve(req) != risk::kRiskOk) {
            ++stats_.sw_rejected_risk;
            return SwResult::RISK_REJECTED;
        }
        ++stats_.sw_sent;
        return SwResult::SENT;
    }

    [[nodiscard]] bool hw_owns(uint32_t inst, WatchSide w, int64_t px, uint64_t seq) const {
        auto covers = [&](const Instance& in) {
            return in.instrument_id == inst && in.watch == w && (in.op == CompareOp::LE ? px <= in.trigger : px >= in.trigger);
        };
        for (const auto& in : instances_) {
            // live (or draining) instance: owned unless its bank provably took effect after seq
            if (covers(in) && (in.live_from == kUnknownSeq || seq > in.live_from)) {
                return true;
            }
        }
        for (const auto& t : tombstones_) {
            if (covers(t) && (t.live_from == kUnknownSeq || (seq > t.live_from && seq <= t.dead_after))) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] int64_t headroom(uint32_t inst, protocol::Side side) const {
        const auto& s = risk_.slot(inst);
        if (side == protocol::Side::BUY) {
            return s.max_long_pos - (s.confirmed_pos + s.pending_buy + s.hw_reserved_buy);
        }
        return s.max_short_pos + (s.confirmed_pos - s.pending_sell - s.hw_reserved_sell);
    }

    [[nodiscard]] const Stats& stats() const noexcept { return stats_; }
    [[nodiscard]] uint64_t unknown_fires() const noexcept { return unknown_fires_; }
    [[nodiscard]] std::size_t live_instances() const noexcept { return instances_.size(); }
    [[nodiscard]] bool publish_pending() const noexcept { return acked_version_ != drv_.bank_version(); }

private:
    struct Rule {
        int handle{0};
        RuleSpec spec;
        protocol::Side side{protocol::Side::BUY};
        int32_t remaining_budget{0};
        bool fired{false};
        bool retired{false};
    };
    static constexpr uint64_t kUnknownSeq = UINT64_MAX;
    struct Instance {
        uint64_t live_from{kUnknownSeq};   // commit point of this instance's bank flip
        uint64_t dead_after{kUnknownSeq};  // commit point of the flip that froze it
        int rule_handle{0};
        uint32_t version{0};
        uint16_t slot{0};
        uint32_t instrument_id{0};
        WatchSide watch{WatchSide::ASK};
        CompareOp op{CompareOp::LE};
        int64_t trigger{0};
        protocol::Side side{protocol::Side::BUY};
        int32_t quota{0};
        int32_t consumed{0};
        bool one_shot{true};
        bool frozen{false};
        uint32_t freeze_version{0};
    };
    struct HwOrder {
        uint64_t clordid;
        uint32_t inst;
        protocol::Side side;
        int32_t qty;
    };

    protocol::Side template_side(const std::string& name) const {
        for (const auto& t : templates_) {
            if (t.name == name) {
                return t.spec.side;
            }
        }
        return protocol::Side::BUY;
    }

    Instance* find_instance(uint32_t version, uint16_t slot) {
        for (auto& in : instances_) {
            if (in.version == version && in.slot == slot) {
                return &in;
            }
        }
        return nullptr;
    }

    void reserve(uint32_t inst, protocol::Side side, int64_t q) {
        if (opt_.naive_shared_quota || q == 0) {
            return;
        }
        auto& s = risk_.slot(inst);
        risk_.set_hw_reserved(inst, s.hw_reserved_buy + (side == protocol::Side::BUY ? q : 0),
                              s.hw_reserved_sell + (side == protocol::Side::SELL ? q : 0));
    }
    void release(Instance& in, int64_t q) {
        if (q <= 0) {
            return;
        }
        stats_.reclaimed_qty += static_cast<uint64_t>(q);
        reserve(in.instrument_id, in.side, -q);
    }
    void move_reserved_to_pending(uint32_t inst, protocol::Side side, int64_t q) {
        auto& s = risk_.slot(inst);
        if (!opt_.naive_shared_quota) {
            reserve(inst, side, -q);
        }
        risk_.set_position_state(inst, s.confirmed_pos, s.pending_buy + (side == protocol::Side::BUY ? q : 0),
                                 s.pending_sell + (side == protocol::Side::SELL ? q : 0));
    }

    // Stage a fresh bank with every active rule; freeze all current instances.
    void publish() {
        if (acked_version_ != drv_.bank_version()) {
            dirty_ = true;  // a flip is in flight: wait for its BANK_COMMIT (never stage over it)
            ++stats_.deferred_publishes;
            return;
        }
        dirty_ = false;
        RuleProgram prog;
        prog.templates = templates_;
        std::vector<std::pair<int, int32_t>> carried;  // rule handle, instance quota
        int slot = 0;
        for (auto& r : rules_) {
            if (r.retired || (r.fired && r.spec.one_shot) || r.remaining_budget < r.spec.order_qty) {
                r.retired = true;
                continue;
            }
            int32_t q = r.remaining_budget;
            if (!opt_.naive_shared_quota) {
                const int64_t hr = headroom(r.spec.instrument_id, r.side);
                if (hr < q) {
                    q = static_cast<int32_t>((hr / r.spec.order_qty) * r.spec.order_qty);
                    ++stats_.carry_shrunk;
                }
            }
            if (q < r.spec.order_qty) {
                continue;  // no headroom this round; stays armed in software, retried next publish
            }
            RuleSpec s = r.spec;
            s.slot = slot++;
            s.quota = q;
            s.name = "h" + std::to_string(r.handle);
            prog.rules.push_back(s);
            carried.emplace_back(r.handle, q);
            reserve(s.instrument_id, r.side, q);
        }
        std::vector<CompileError> errs;
        CompiledBank bank;
        if (!RuleCompiler::compile(prog, bank, errs)) {
            // never expected: undo the reservations
            for (std::size_t i = 0; i < prog.rules.size(); ++i) {
                reserve(prog.rules[i].instrument_id, template_side(prog.rules[i].tmpl), -prog.rules[i].quota);
            }
            ++compile_failures_;
            return;
        }
        const uint32_t v = drv_.stage_and_flip(bank.rules);
        ++stats_.publishes;
        for (auto& in : instances_) {
            if (!in.frozen) {
                in.frozen = true;
                in.freeze_version = v;
            }
        }
        for (std::size_t i = 0; i < prog.rules.size(); ++i) {
            const RuleSpec& s = prog.rules[i];
            Instance in;
            in.rule_handle = carried[i].first;
            in.version = v;
            in.slot = static_cast<uint16_t>(s.slot);
            in.instrument_id = s.instrument_id;
            in.watch = s.watch;
            in.op = s.op;
            in.trigger = s.trigger_price;
            in.side = template_side(s.tmpl);
            in.quota = s.quota;
            in.one_shot = s.one_shot;
            instances_.push_back(in);
        }
        // clordid bases of carried rules advance so a new instance never reuses an id
        for (auto& r : rules_) {
            for (const auto& c : carried) {
                if (c.first == r.handle) {
                    r.spec.clordid_base += static_cast<uint64_t>(r.spec.quota / r.spec.order_qty) + 1;
                }
            }
        }
        std::erase_if(rules_, [](const Rule& r) { return r.retired; });
    }

    HalDriver& drv_;
    QuotaRisk& risk_;
    std::vector<TemplateDecl> templates_;
    Options opt_;
    std::vector<Rule> rules_;
    std::vector<Instance> instances_;
    std::vector<Instance> tombstones_;
    std::vector<HwOrder> hw_orders_;
    Stats stats_{};
    uint32_t acked_version_{0};
    uint64_t max_commit_high_{0};
    uint64_t max_commit_contig_{0};
    uint64_t sw_contig_seq_{0};
    bool dirty_{false};
    int next_handle_{0};
    uint64_t unknown_fires_{0};
    uint64_t compile_failures_{0};
};

}  // namespace llts::hal
