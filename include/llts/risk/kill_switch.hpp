#pragma once

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdint>

#include "llts/common/platform.hpp"
#include "llts/common/time_near.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/intraday_monitor.hpp"

namespace llts::risk {

enum class GlobalKillLevel : uint8_t {
    LOCKED_STARTUP = 0,         // Safety iron law: default state on boot/restart!
    ACTIVE = 1,                 // Normal trading (requires explicit verified unlock)
    LEVEL1_REDUCE_ONLY = 2,     // Cancels + strictly reducing orders only
    LEVEL2_HARD_FLATTEN = 3,    // Lock all new orders + MassCancel via reserved cancel bandwidth
    LEVEL3_OOB_DISCONNECT = 4,  // OOB egress gate closed + dead-man COD disconnect!
};

enum class MassCancelScope : uint8_t {
    GLOBAL = 0,
    STRATEGY = 1,
    INSTRUMENT = 2,
    ACCOUNT = 3,
};

struct MassCancelDirective {
    MassCancelScope scope{MassCancelScope::GLOBAL};
    uint32_t target_id{0};
    uint64_t triggered_ts_ns{0};
    uint32_t reason_code{0};
};

// Explicit authorization required to transition out of LOCKED_STARTUP or tripped Kill Switch.
struct UnlockAuthorization {
    uint64_t auth_token{0};
    uint32_t operator_id{0};
    uint64_t command_id{0};
};

// Mandatory safety pre-conditions verified before ANY unlock to ACTIVE is permitted.
struct UnlockSafetyConditions {
    bool md_all_valid{false};
    uint32_t unknown_order_count{0};
    bool reconciliation_clean{false};
    bool watchdog_healthy{false};
    bool no_midlog_corruption{false};
};

using UnlockRejectMask = uint32_t;
inline constexpr UnlockRejectMask kUnlockOk = 0U;
inline constexpr UnlockRejectMask kUnlockBadAuth = 1U << 0;
inline constexpr UnlockRejectMask kUnlockMdInvalid = 1U << 1;
inline constexpr UnlockRejectMask kUnlockUnknownOrders = 1U << 2;
inline constexpr UnlockRejectMask kUnlockReconcileNotClean = 1U << 3;
inline constexpr UnlockRejectMask kUnlockWatchdogUnhealthy = 1U << 4;
inline constexpr UnlockRejectMask kUnlockMidlogCorrupted = 1U << 5;

// Multi-Layer Independent Kill Switch + Dead-Man Watchdog:
//   - Strategy Kill, Instrument Kill, Account Kill
//   - Global Level 1 (Reduce-Only) -> Level 2 (Hard Flatten + Mass Cancel) -> Level 3 (OOB Disconnect + COD)
//   - Safety Iron Law: starts in LOCKED_STARTUP on boot/reset; requires ALL safety conditions
//     AND explicit UnlockAuthorization to arm!
template <std::size_t MaxInstruments = 64,
          std::size_t MaxAccounts = 4,
          std::size_t MaxStrategies = 64,
          std::size_t MaxPendingDirectives = 64>
class MultiLayerKillSwitch {
public:
    // RSK-07: no hardcoded default auth token. A default-constructed instance starts in
    // LOCKED_STARTUP with expected_auth_token_ == 0 and refuses every try_unlock() until
    // an operator/config injects a non-zero token via the constructor or reset(token, ...).
    MultiLayerKillSwitch() noexcept { reset(0); }

    explicit MultiLayerKillSwitch(uint64_t expected_auth_token,
                                  uint64_t watchdog_timeout_ns = 1'000'000'000ULL) noexcept {
        reset(expected_auth_token, watchdog_timeout_ns);
    }

    void reset(uint64_t expected_auth_token = 0,
               uint64_t watchdog_timeout_ns = 1'000'000'000ULL) noexcept {
        expected_auth_token_ = expected_auth_token;
        watchdog_timeout_ns_ = watchdog_timeout_ns;
        global_level_ = GlobalKillLevel::LOCKED_STARTUP;
        oob_egress_open_.store(false, std::memory_order_release);
        cod_triggered_.store(false, std::memory_order_release);
        exec_ingress_open_ = true;  // Always keep exec reports flowing for reconciliation!
        strategy_killed_.fill(false);
        instrument_killed_.fill(false);
        account_killed_.fill(false);
        directive_head_ = 0;
        directive_tail_ = 0;
        last_heartbeat_ns_ = 0;
        watchdog_tripped_ = false;
        unlock_count_ = 0;
        kill_events_count_ = 0;
    }

    // ---------------- Independent Out-of-Band (OOB) Egress Gate ----------------
    // Checked right before wire send() — completely independent from strategy/core loop!
    [[nodiscard]] bool is_oob_egress_open() const noexcept {
        return oob_egress_open_.load(std::memory_order_acquire);
    }

    [[nodiscard]] bool is_new_order_allowed() const noexcept {
        return is_oob_egress_open() && (global_level_ == GlobalKillLevel::ACTIVE ||
                                        global_level_ == GlobalKillLevel::LEVEL1_REDUCE_ONLY);
    }

    // Cancels remain permitted in Level 1 and Level 2 (Hard Flatten) via reserved cancel bandwidth;
    // in Level 3 OOB Disconnect, TCP is severed and Venue COD handles remaining resting orders!
    [[nodiscard]] bool is_cancel_egress_allowed() const noexcept {
        return is_oob_egress_open() && global_level_ != GlobalKillLevel::LEVEL3_OOB_DISCONNECT;
    }

    [[nodiscard]] bool is_exec_ingress_open() const noexcept { return exec_ingress_open_; }

    // ---------------- Layer-Specific Kill Triggers ----------------

    void kill_strategy(uint16_t strat_id, uint64_t now_ns, uint32_t reason_code = 1) noexcept {
        if (strat_id >= MaxStrategies) {
            return;
        }
        strategy_killed_[strat_id] = true;
        ++kill_events_count_;
        push_directive(MassCancelDirective{
            .scope = MassCancelScope::STRATEGY,
            .target_id = strat_id,
            .triggered_ts_ns = now_ns,
            .reason_code = reason_code,
        });
    }

    void restore_strategy(uint16_t strat_id) noexcept {
        if (strat_id < MaxStrategies) {
            strategy_killed_[strat_id] = false;
        }
    }

    void kill_instrument(uint32_t inst_id, uint64_t now_ns, uint32_t reason_code = 2) noexcept {
        if (inst_id >= MaxInstruments) {
            return;
        }
        instrument_killed_[inst_id] = true;
        ++kill_events_count_;
        push_directive(MassCancelDirective{
            .scope = MassCancelScope::INSTRUMENT,
            .target_id = inst_id,
            .triggered_ts_ns = now_ns,
            .reason_code = reason_code,
        });
    }

    void restore_instrument(uint32_t inst_id) noexcept {
        if (inst_id < MaxInstruments) {
            instrument_killed_[inst_id] = false;
        }
    }

    void kill_account(uint16_t acct_id, uint64_t now_ns, uint32_t reason_code = 3) noexcept {
        if (acct_id >= MaxAccounts) {
            return;
        }
        account_killed_[acct_id] = true;
        ++kill_events_count_;
        push_directive(MassCancelDirective{
            .scope = MassCancelScope::ACCOUNT,
            .target_id = acct_id,
            .triggered_ts_ns = now_ns,
            .reason_code = reason_code,
        });
    }

    void restore_account(uint16_t acct_id) noexcept {
        if (acct_id < MaxAccounts) {
            account_killed_[acct_id] = false;
        }
    }

    // ---------------- Global Tiered Escalation (L1 -> L2 -> L3) ----------------

    void trigger_level1_reduce_only(uint64_t /*now_ns*/) noexcept {
        if (global_level_ == GlobalKillLevel::ACTIVE) {
            global_level_ = GlobalKillLevel::LEVEL1_REDUCE_ONLY;
            ++kill_events_count_;
        }
    }

    void trigger_level2_hard_flatten(uint64_t now_ns, uint32_t reason_code = 10) noexcept {
        if (global_level_ != GlobalKillLevel::LEVEL3_OOB_DISCONNECT) {
            global_level_ = GlobalKillLevel::LEVEL2_HARD_FLATTEN;
        }
        // Keep OOB egress open ONLY for reserved-bandwidth cancels; exec ingress remains open!
        exec_ingress_open_ = true;
        ++kill_events_count_;
        push_directive(MassCancelDirective{
            .scope = MassCancelScope::GLOBAL,
            .target_id = 0,
            .triggered_ts_ns = now_ns,
            .reason_code = reason_code,
        });
    }

    // Level 3: Out-of-Band immediate lock + Venue Cancel-on-Disconnect (COD) trigger!
    template <typename CodCallbackFn>
    void trigger_level3_oob_disconnect(uint64_t now_ns, CodCallbackFn&& on_cod) noexcept {
        global_level_ = GlobalKillLevel::LEVEL3_OOB_DISCONNECT;
        oob_egress_open_.store(false, std::memory_order_release);
        const bool already_cod = cod_triggered_.exchange(true, std::memory_order_acq_rel);
        ++kill_events_count_;
        if (!already_cod) {
            on_cod(now_ns);
        }
    }

    void trigger_level3_oob_disconnect(uint64_t now_ns) noexcept {
        trigger_level3_oob_disconnect(now_ns, [](uint64_t) noexcept {});
    }

    // Apply automatic escalation action produced by Tier 2 IntradayRiskMonitor.
    template <typename CodCallbackFn>
    void apply_escalation(EscalationAction act, uint16_t strat_id, uint64_t now_ns,
                          CodCallbackFn&& on_cod) noexcept {
        switch (act) {
            case EscalationAction::NONE:
                break;
            case EscalationAction::STRATEGY_KILL:
                kill_strategy(strat_id, now_ns, 100);
                break;
            case EscalationAction::LEVEL1_REDUCE_ONLY:
                trigger_level1_reduce_only(now_ns);
                break;
            case EscalationAction::LEVEL2_HARD_FLATTEN:
                trigger_level2_hard_flatten(now_ns, 102);
                break;
            case EscalationAction::LEVEL3_OOB_DISCONNECT:
                trigger_level3_oob_disconnect(now_ns, on_cod);
                break;
        }
    }

    // ---------------- Dead-Man Watchdog ----------------

    void heartbeat(uint64_t now_ns) noexcept {
        last_heartbeat_ns_ = now_ns;
        watchdog_tripped_ = false;
    }

    template <typename CodCallbackFn>
    bool check_watchdog(uint64_t now_ns, CodCallbackFn&& on_cod) noexcept {
        if (watchdog_timeout_ns_ == 0 || last_heartbeat_ns_ == 0) {
            return true;
        }
        if (!common::time_near(last_heartbeat_ns_, now_ns, watchdog_timeout_ns_)) {
            watchdog_tripped_ = true;
            trigger_level3_oob_disconnect(now_ns, on_cod);
            return false;
        }
        return true;
    }

    [[nodiscard]] bool watchdog_tripped() const noexcept { return watchdog_tripped_; }

    // ---------------- Safety Iron Law: Explicit Verified Unlock ----------------

    [[nodiscard]] UnlockRejectMask try_unlock(const UnlockAuthorization& auth,
                                              const UnlockSafetyConditions& conds,
                                              uint64_t now_ns) noexcept {
        UnlockRejectMask rej = kUnlockOk;
        if (expected_auth_token_ == 0 || auth.auth_token == 0 || auth.operator_id == 0 ||
            auth.auth_token != expected_auth_token_) {
            rej |= kUnlockBadAuth;
        }
        if (!conds.md_all_valid) {
            rej |= kUnlockMdInvalid;
        }
        if (conds.unknown_order_count != 0) {
            rej |= kUnlockUnknownOrders;
        }
        if (!conds.reconciliation_clean) {
            rej |= kUnlockReconcileNotClean;
        }
        if (!conds.watchdog_healthy || watchdog_tripped_) {
            rej |= kUnlockWatchdogUnhealthy;
        }
        if (!conds.no_midlog_corruption) {
            rej |= kUnlockMidlogCorrupted;
        }

        if (rej != kUnlockOk) {
            return rej;
        }

        global_level_ = GlobalKillLevel::ACTIVE;
        oob_egress_open_.store(true, std::memory_order_release);
        cod_triggered_.store(false, std::memory_order_release);
        last_heartbeat_ns_ = now_ns;
        ++unlock_count_;
        return kUnlockOk;
    }

    // Clear watchdog tripped latch only after explicit operator reset (remains LOCKED until try_unlock!).
    void reset_to_locked_startup() noexcept {
        global_level_ = GlobalKillLevel::LOCKED_STARTUP;
        oob_egress_open_.store(false, std::memory_order_release);
        cod_triggered_.store(false, std::memory_order_release);
        watchdog_tripped_ = false;
    }

    // Propagate all Kill Switch gates synchronously into Tier 1 InlinePreTradeRisk.
    template <std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp>
    void sync_to_risk(InlinePreTradeRisk<RI, RA, RS, RStp>& risk) const noexcept {
        TradingGateState g = TradingGateState::HALTED;
        if (global_level_ == GlobalKillLevel::ACTIVE && is_oob_egress_open()) {
            g = TradingGateState::ACTIVE;
        } else if (global_level_ == GlobalKillLevel::LEVEL1_REDUCE_ONLY && is_oob_egress_open()) {
            g = TradingGateState::REDUCE_ONLY;
        }
        risk.set_global_gate(g);

        const std::size_t ns = (MaxStrategies < RS) ? MaxStrategies : RS;
        for (std::size_t s = 0; s < ns; ++s) {
            risk.set_strategy_gate(static_cast<uint16_t>(s),
                                   strategy_killed_[s] ? TradingGateState::HALTED
                                                       : TradingGateState::ACTIVE);
        }
        const std::size_t ni = (MaxInstruments < RI) ? MaxInstruments : RI;
        for (std::size_t i = 0; i < ni; ++i) {
            risk.set_instrument_gate(static_cast<uint32_t>(i),
                                     instrument_killed_[i] ? TradingGateState::HALTED
                                                           : TradingGateState::ACTIVE);
        }
        const std::size_t na = (MaxAccounts < RA) ? MaxAccounts : RA;
        for (std::size_t a = 0; a < na; ++a) {
            risk.set_account_gate(static_cast<uint16_t>(a),
                                  account_killed_[a] ? TradingGateState::HALTED
                                                     : TradingGateState::ACTIVE);
        }
    }

    // Drain pending MassCancel directives generated by kill triggers.
    [[nodiscard]] bool pop_mass_cancel(MassCancelDirective& out) noexcept {
        if (directive_head_ == directive_tail_) {
            return false;
        }
        out = directives_[directive_head_ % MaxPendingDirectives];
        ++directive_head_;
        return true;
    }

    [[nodiscard]] GlobalKillLevel global_level() const noexcept { return global_level_; }
    [[nodiscard]] bool is_strategy_killed(uint16_t id) const noexcept {
        return (id < MaxStrategies) ? strategy_killed_[id] : true;
    }
    [[nodiscard]] bool is_instrument_killed(uint32_t id) const noexcept {
        return (id < MaxInstruments) ? instrument_killed_[id] : true;
    }
    [[nodiscard]] bool is_account_killed(uint16_t id) const noexcept {
        return (id < MaxAccounts) ? account_killed_[id] : true;
    }
    [[nodiscard]] bool cod_triggered() const noexcept {
        return cod_triggered_.load(std::memory_order_acquire);
    }
    [[nodiscard]] uint64_t unlock_count() const noexcept { return unlock_count_; }
    [[nodiscard]] uint64_t kill_events_count() const noexcept { return kill_events_count_; }
    [[nodiscard]] std::size_t pending_mass_cancels() const noexcept {
        return directive_tail_ - directive_head_;
    }

private:
    void push_directive(const MassCancelDirective& d) noexcept {
        if ((directive_tail_ - directive_head_) < MaxPendingDirectives) {
            directives_[directive_tail_ % MaxPendingDirectives] = d;
            ++directive_tail_;
        }
    }

    uint64_t expected_auth_token_{0};
    uint64_t watchdog_timeout_ns_{1'000'000'000ULL};
    uint64_t last_heartbeat_ns_{0};
    GlobalKillLevel global_level_{GlobalKillLevel::LOCKED_STARTUP};
    alignas(kCacheLineSize) std::atomic<bool> oob_egress_open_{false};
    std::atomic<bool> cod_triggered_{false};
    bool exec_ingress_open_{true};
    bool watchdog_tripped_{false};

    std::array<bool, MaxStrategies> strategy_killed_{};
    std::array<bool, MaxInstruments> instrument_killed_{};
    std::array<bool, MaxAccounts> account_killed_{};

    std::array<MassCancelDirective, MaxPendingDirectives> directives_{};
    std::size_t directive_head_{0};
    std::size_t directive_tail_{0};
    uint64_t unlock_count_{0};
    uint64_t kill_events_count_{0};
};

}  // namespace llts::risk
