#pragma once

// Phase 5 — HalDeviceModel: the executable, bit-exact specification of the hardware fast path.
//
// SwMockDevice runs it in-process, ShmDevice runs it in a separate `llts_node hw-sim` process,
// and rtl/llts_hw_top.sv implements the same behaviour cycle-by-cycle. All three must emit
// bit-identical TX frames and HwAuditEvents for the same op stream.
//
// Semantics (also documented in docs/phase5-learning-notes.md):
//   * RX parse: Eth 0x0800 / IPv4 proto 17 / UDP dst == cfg port / MoldUDP64 count == 1 /
//     msg len 36 / ITCH 'A'. Frames shorter than 100 B never trigger (cut-through decides at
//     byte 99; the FCS is not awaited).
//   * CAM: lowest-slot enabled rule of the bank latched at SOP with instrument match, side match
//     ('B' -> BID, 'S' -> ASK), price <= / >= trigger and shares >= min_trigger_qty.
//   * Gate (only the selected rule is evaluated): ARMED && !KILL && !WATCHDOG &&
//     consumed + order_qty <= allocated && template valid. Pass -> consumed += qty,
//     fired_count++, one_shot clears `enabled`, TX frame, RULE_FIRED audit. Fail ->
//     RISK_BLOCKED audit with reason bits in hw_flags.
//   * Watchdog: every tick (1 us time base) increments a counter; any heartbeat write zeroes
//     it; when ARMED and counter >= timeout the gate latches WATCHDOG_TRIPPED (sticky until a
//     0 -> 1 arm transition).
//   * Rule writes into the active bank are dropped and latch MMIO_VIOLATION.
//   * Commit point: every frame of >= 60 B latches its MoldUDP64 sequence; a BANK_COMMIT audit
//     reports it in client_order_id, i.e. the last market-data sequence processed under the
//     old bank. Software uses it to decide which bank owned any given signal.

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/endian.hpp"
#include "llts/hal/hal_contract.hpp"
#include "llts/hal/hal_frames.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::hal {

class HalDeviceModel {
public:
    HalDeviceModel() noexcept { reset(); }

    void reset() noexcept {
        arm_ = false;
        kill_ = false;
        bank_ = 0;
        bank_version_ = 0;
        heartbeat_ = 0;
        quota_epoch_ = 0;
        violation_ = false;
        fired_ = 0;
        blocked_ = 0;
        last_rx_ts_ = 0;
        wd_timeout_ = kHalWdTimeoutDefault;
        wd_count_ = 0;
        wd_tripped_ = false;
        tcp_seq_next_ = 0;
        udp_port_ = static_cast<uint16_t>(kIngUdpPortDefault);
        now_ns_ = 0;
        audit_seq_ = 0;
        last_mold_seq_ = 0;
        contig_mold_seq_ = 0;
        session_latched_ = false;
        expected_session_.fill(0);
        std::memset(static_cast<void*>(rules_.data()), 0, sizeof(rules_));
        std::memset(static_cast<void*>(templates_.data()), 0, sizeof(templates_));
    }

    void set_sink(HalOutputSink* s) noexcept { sink_ = s; }

    // ---------------- Channel 1/2/3: MMIO ----------------
    void mmio_write(uint32_t addr, uint64_t v) noexcept {
        if ((addr & 7U) != 0) {
            violation_ = true;
            return;
        }
        if (addr >= kHalAddrRuleBase && addr < kHalAddrRuleBase + kNumBanks * kHalRuleBankStride) {
            const uint32_t off = addr - kHalAddrRuleBase;
            const uint32_t bank = off / kHalRuleBankStride;
            const uint32_t slot = (off % kHalRuleBankStride) / kHalRuleStride;
            const uint32_t q = (off % kHalRuleStride) / 8U;
            if (bank == bank_) {
                violation_ = true;  // never tear the live bank
                return;
            }
            std::memcpy(reinterpret_cast<uint8_t*>(&rules_[bank][slot]) + q * 8U, &v, 8);
            return;
        }
        if (addr >= kHalAddrTmplBase && addr < kHalAddrTmplBase + kNumTemplates * kHalTmplStride) {
            const uint32_t off = addr - kHalAddrTmplBase;
            const uint32_t tid = off / kHalTmplStride;
            const uint32_t q = (off % kHalTmplStride) / 8U;
            std::memcpy(reinterpret_cast<uint8_t*>(&templates_[tid]) + q * 8U, &v, 8);
            return;
        }
        switch (addr) {
            case kHalAddrArmKill: {
                const bool new_arm = (v & 1U) != 0;
                const bool new_kill = ((v >> 32) & 1U) != 0;
                if (new_kill && !kill_) {
                    emit_audit(protocol::HwAuditCode::KILL_ASSERTED, 0, 0, 0, 0, 0, 0);
                }
                if (new_arm && !arm_) {
                    wd_tripped_ = false;
                    wd_count_ = 0;
                }
                arm_ = new_arm;
                kill_ = new_kill;
                return;
            }
            case kHalAddrBankSelect:
                bank_ = static_cast<uint32_t>(v & 1U);
                bank_version_ = static_cast<uint32_t>(v >> 32);
                emit_audit(protocol::HwAuditCode::BANK_COMMIT, audit_rule_key(bank_version_, kHalBankCommitRule),
                           last_mold_seq_, static_cast<int64_t>(contig_mold_seq_), 0, 0, static_cast<uint8_t>(bank_));
                return;
            case kHalAddrHeartbeat:
                heartbeat_ = v;
                wd_count_ = 0;
                return;
            case kHalAddrQuotaEpoch:
                quota_epoch_ = v;
                return;
            case kHalAddrWdTimeout:
                wd_timeout_ = static_cast<uint32_t>(v);
                return;
            case kHalAddrTcpSeq:
                tcp_seq_next_ = static_cast<uint32_t>(v);
                return;
            case kHalAddrUdpPort:
                udp_port_ = static_cast<uint16_t>(v);
                session_latched_ = false;
                last_mold_seq_ = contig_mold_seq_ = 0;  // they belong to the session it has listened to
                return;
            default:
                violation_ = true;  // RO or unmapped
                return;
        }
    }

    // ---------------- time base ----------------
    void tick(uint32_t n) noexcept {
        for (uint32_t i = 0; i < n; ++i) {
            now_ns_ += kHalTickNs;
            if (wd_count_ != UINT32_MAX) {
                ++wd_count_;
            }
            if (arm_ && !wd_tripped_ && wd_timeout_ != 0 && wd_count_ >= wd_timeout_) {
                wd_tripped_ = true;
                emit_audit(protocol::HwAuditCode::WATCHDOG_TRIP, 0, 0, 0, 0, 0, 0);
            }
        }
    }

    // ---------------- RX -> CAM -> gate -> TX ----------------
    void rx_frame(const uint8_t* p, std::size_t len) noexcept {
        last_rx_ts_ = now_ns_;
        const uint32_t bank = bank_;  // latched at SOP
        // C02: validate channel (Eth/IPv4/UDP/port + MoldUDP64 session + header) before touching
        // sequence watermarks; unrelated packets, retransmits, or old sequences never move watermarks back.
        if (len < kIngMoldCountOff + 2U) {
            return;
        }
        if (common::load_be16(p + kIngEthertypeOff) != 0x0800 || p[kIngIpProtoOff] != 17 ||
            common::load_be16(p + kIngUdpDportOff) != udp_port_) {
            return;
        }
        const uint8_t* sess = p + kEthHdr + kIpv4Hdr + kUdpHdr;
        if (session_latched_ && std::memcmp(sess, expected_session_.data(), expected_session_.size()) != 0) {
            return;
        }
        const uint64_t mseq = common::load_be64(p + kIngMoldSeqOff);
        const uint16_t mcnt = common::load_be16(p + kIngMoldCountOff);
        if (mseq == 0 || mcnt == 0 || mcnt == 0xFFFFU) {
            return;
        }
        if (!session_latched_) {
            std::memcpy(expected_session_.data(), sess, expected_session_.size());
            session_latched_ = true;
        }
        const uint64_t seq_end = mseq + static_cast<uint64_t>(mcnt) - 1ULL;
        if (seq_end > last_mold_seq_) {
            last_mold_seq_ = seq_end;
        }
        if (mseq <= contig_mold_seq_ + 1ULL && seq_end > contig_mold_seq_) {
            contig_mold_seq_ = seq_end;
        }
        if (len < kIngMinTriggerFrame) {
            return;
        }
        if (mcnt != 1 || common::load_be16(p + kIngMsgLenOff) != md::kItchAddOrderSize ||
            p[kIngItchOff] != static_cast<uint8_t>('A')) {
            return;
        }
        const uint8_t side = p[kIngItchOff + 19];
        const bool is_bid = side == static_cast<uint8_t>('B');
        const bool is_ask = side == static_cast<uint8_t>('S');
        const uint32_t shares = common::load_be32(p + kIngItchOff + 20);
        const uint32_t inst = common::load_be32(p + kIngItchOff + 24);
        const int64_t price = common::load_be64_signed(p + kIngItchOff + 28);

        HalTriggerRule* hit = nullptr;
        uint32_t slot = 0;
        for (uint32_t i = 0; i < kRulesPerBank; ++i) {
            HalTriggerRule& r = rules_[bank][i];
            if (r.enabled == 0 || r.instrument_id != inst) {
                continue;
            }
            const bool side_ok = (r.trigger_side == 1U) ? is_ask : is_bid;
            const bool px_ok = (r.compare_op == 1U) ? (price >= r.trigger_price_ticks) : (price <= r.trigger_price_ticks);
            const bool qty_ok = static_cast<int64_t>(shares) >= static_cast<int64_t>(r.min_trigger_qty);
            if (side_ok && px_ok && qty_ok) {
                hit = &r;
                slot = i;
                break;
            }
        }
        if (hit == nullptr) {
            return;
        }
        HalTriggerRule& r = *hit;
        const uint64_t clordid = r.base_client_order_id + r.fired_count;
        const int64_t order_px = static_cast<int64_t>(static_cast<uint64_t>(price) +
                                                      static_cast<uint64_t>(static_cast<int64_t>(r.order_price_offset)));
        const int32_t qty = r.order_qty;
        const bool tmpl_ok = r.template_id < kNumTemplates && template_valid(templates_[r.template_id]);
        uint8_t reasons = 0;
        if (!arm_) {
            reasons |= kHalBlockDisarmed;
        }
        if (kill_) {
            reasons |= kHalBlockKilled;
        }
        if (wd_tripped_) {
            reasons |= kHalBlockWatchdog;
        }
        if (static_cast<int64_t>(r.consumed_qty) + static_cast<int64_t>(qty) > static_cast<int64_t>(r.allocated_qty_quota)) {
            reasons |= kHalBlockQuota;
        }
        if (!tmpl_ok) {
            reasons |= kHalBlockBadTemplate;
        }
        const uint64_t key = audit_rule_key(bank_version_, static_cast<uint16_t>(slot));
        if (reasons != 0) {
            ++blocked_;
            emit_audit(protocol::HwAuditCode::RISK_BLOCKED, key, clordid, order_px, qty, inst, reasons);
            return;
        }
        r.consumed_qty = r.consumed_qty + qty;
        ++r.fired_count;
        if (r.one_shot != 0) {
            r.enabled = 0;
        }
        ++fired_;
        const HalOrderTemplate& t = templates_[r.template_id];
        const uint32_t seq = tcp_seq_next_;
        tcp_seq_next_ += template_tcp_payload(t);
        uint8_t frame[kTemplateFrameBytes];
        const std::size_t flen = patch_order_template(t, clordid, order_px, static_cast<uint32_t>(qty), seq, frame);
        if (sink_ != nullptr) {
            sink_->on_tx_frame(frame, flen);
        }
        emit_audit(protocol::HwAuditCode::RULE_FIRED, key, clordid, order_px, qty, inst, static_cast<uint8_t>(bank));
    }

    [[nodiscard]] HalControlRegisters status() const noexcept {
        HalControlRegisters r{};
        r.magic = kHalMagic;
        r.schema_ver = kHalSchemaVer;
        r.global_arm = arm_ ? 1U : 0U;
        r.kill_switch = kill_ ? 1U : 0U;
        r.active_bank_select = bank_;
        r.active_bank_version = bank_version_;
        r.sw_heartbeat_seq = heartbeat_;
        r.hw_quota_epoch = quota_epoch_;
        r.hw_status_flags = (arm_ ? kHalStatusArmed : 0U) | (kill_ ? kHalStatusKilled : 0U) |
                            (wd_tripped_ ? kHalStatusWdTripped : 0U) | (violation_ ? kHalStatusMmioViolation : 0U);
        r.hw_active_bank_ack = bank_;
        r.hw_fired_count = fired_;
        r.hw_blocked_count = blocked_;
        r.hw_last_rx_ts_ns = last_rx_ts_;
        r.cfg_wd_timeout_ticks = wd_timeout_;
        r.cfg_tcp_seq_next = tcp_seq_next_;
        r.cfg_udp_dst_port = udp_port_;
        return r;
    }

    [[nodiscard]] const HalTriggerRule& rule(uint32_t bank, uint32_t slot) const noexcept { return rules_[bank][slot]; }
    [[nodiscard]] uint32_t tcp_seq_next() const noexcept { return tcp_seq_next_; }

private:
    void emit_audit(protocol::HwAuditCode code, uint64_t rule_key, uint64_t clordid, int64_t px, int32_t qty,
                    uint32_t inst, uint8_t flags) noexcept {
        protocol::HwAuditEvent e{};
        e.header.seq = ++audit_seq_;
        e.header.ts_ns = now_ns_;
        e.header.type = static_cast<uint16_t>(protocol::EventType::HW_AUDIT);
        e.header.flags = 0;
        e.header.src_id = kHalAuditSrcId;
        e.header.schema_ver = protocol::kSchemaVersion;
        e.header.slot_count = 1;
        e.hw_ts_ns = now_ns_;
        e.trigger_rule_id = rule_key;
        e.client_order_id = clordid;
        e.price_ticks = px;
        e.qty = qty;
        e.instrument_id = static_cast<uint16_t>(inst);
        e.audit_code = static_cast<uint8_t>(code);
        e.hw_flags = flags;
        if (sink_ != nullptr) {
            sink_->on_audit(e);
        }
    }

    HalOutputSink* sink_{nullptr};
    bool arm_{false};
    bool kill_{false};
    uint32_t bank_{0};
    uint32_t bank_version_{0};
    uint64_t heartbeat_{0};
    uint64_t quota_epoch_{0};
    bool violation_{false};
    uint64_t fired_{0};
    uint64_t blocked_{0};
    uint64_t last_rx_ts_{0};
    uint32_t wd_timeout_{0};
    uint32_t wd_count_{0};
    bool wd_tripped_{false};
    uint32_t tcp_seq_next_{0};
    uint16_t udp_port_{0};
    uint64_t now_ns_{0};
    uint64_t audit_seq_{0};
    uint64_t last_mold_seq_{0};
    uint64_t contig_mold_seq_{0};
    bool session_latched_{false};
    std::array<uint8_t, 10> expected_session_{};
    std::array<std::array<HalTriggerRule, kRulesPerBank>, kNumBanks> rules_{};
    std::array<HalOrderTemplate, kNumTemplates> templates_{};
};

// ------------------------------------------------------------------------------------------
// Stage A backend: in-process software device. Outputs are delivered synchronously.
// ------------------------------------------------------------------------------------------
class SwMockDevice final : public HalDevice {
public:
    void mmio_write(uint32_t addr, uint64_t value) noexcept override {
        model_.set_sink(sink_);
        model_.mmio_write(addr, value);
    }
    void rx_frame(const uint8_t* data, std::size_t len) noexcept override {
        model_.set_sink(sink_);
        model_.rx_frame(data, len);
    }
    void tick(uint32_t n) noexcept override {
        model_.set_sink(sink_);
        model_.tick(n);
    }
    void sync() noexcept override {}
    std::size_t poll() noexcept override { return 0; }
    [[nodiscard]] HalControlRegisters read_status() noexcept override { return model_.status(); }
    [[nodiscard]] const char* name() const noexcept override { return "SwMock"; }
    [[nodiscard]] HalDeviceModel& model() noexcept { return model_; }

private:
    HalDeviceModel model_{};
};

// ------------------------------------------------------------------------------------------
// Software-side driver: the only code that knows the MMIO map. Keeps shadows of write-only
// pairs and refuses to stage into the live bank.
// ------------------------------------------------------------------------------------------
class HalDriver {
public:
    explicit HalDriver(HalDevice& dev) noexcept : dev_(dev) {}

    void configure(uint32_t wd_timeout_ticks, uint32_t tcp_seq, uint16_t udp_port) noexcept {
        dev_.mmio_write(kHalAddrWdTimeout, wd_timeout_ticks);
        dev_.mmio_write(kHalAddrTcpSeq, tcp_seq);
        dev_.mmio_write(kHalAddrUdpPort, udp_port);
    }
    void write_template(const HalOrderTemplate& t) noexcept {
        for (uint32_t q = 0; q < sizeof(HalOrderTemplate) / 8U; ++q) {
            dev_.mmio_write(template_addr(t.template_id, q), qword_of(t, q));
        }
    }
    void set_arm(bool arm) noexcept {
        arm_ = arm;
        write_arm_kill();
    }
    void set_kill(bool kill) noexcept {
        kill_ = kill;
        write_arm_kill();
    }
    void heartbeat() noexcept { dev_.mmio_write(kHalAddrHeartbeat, ++hb_seq_); }
    void set_quota_epoch(uint64_t e) noexcept { dev_.mmio_write(kHalAddrQuotaEpoch, e); }

    [[nodiscard]] uint32_t active_bank() const noexcept { return active_bank_; }
    [[nodiscard]] uint32_t inactive_bank() const noexcept { return active_bank_ ^ 1U; }
    [[nodiscard]] uint32_t bank_version() const noexcept { return version_; }

    // Writes all 16 slots of the inactive bank (unused slots disabled), then flips atomically.
    // Returns the new bank version.
    uint32_t stage_and_flip(const std::array<HalTriggerRule, kRulesPerBank>& image) noexcept {
        stage(inactive_bank(), image);
        return flip();
    }
    void stage(uint32_t bank, const std::array<HalTriggerRule, kRulesPerBank>& image) noexcept {
        for (uint32_t s = 0; s < kRulesPerBank; ++s) {
            for (uint32_t q = 0; q < 8; ++q) {
                dev_.mmio_write(rule_addr(bank, s, q), qword_of(image[s], q));
            }
        }
    }
    uint32_t flip() noexcept {
        active_bank_ ^= 1U;
        ++version_;
        dev_.mmio_write(kHalAddrBankSelect, (static_cast<uint64_t>(version_) << 32) | active_bank_);
        return version_;
    }
    [[nodiscard]] HalDevice& device() noexcept { return dev_; }

private:
    void write_arm_kill() noexcept {
        dev_.mmio_write(kHalAddrArmKill, (static_cast<uint64_t>(kill_ ? 1U : 0U) << 32) | (arm_ ? 1U : 0U));
    }
    HalDevice& dev_;
    bool arm_{false};
    bool kill_{false};
    uint32_t active_bank_{0};
    uint32_t version_{0};
    uint64_t hb_seq_{0};
};

}  // namespace llts::hal
