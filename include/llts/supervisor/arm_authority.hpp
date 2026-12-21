#pragma once

#include <cstddef>
#include <cstdint>

#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/kill_switch.hpp"

namespace llts::sup {

// ---------------------------------------------------------------------------------------------
// RSK-06: core-side authorization of ARM_TRADING in the multi-process node.
//
// Every ARM (global or strategy scope) must
//   - carry the per-boot auth token (ControlCommand::param0) and an operator id (param1);
//     the token is handed by the supervisor only to core and ctrl (environment, never SHM),
//   - carry a command_id strictly greater than the last one accepted from the same command
//     ring (idempotency key + version: a replayed or reordered command is refused),
//   - and, for a global ARM, pass MultiLayerKillSwitch::try_unlock: md valid, unknown orders
//     == 0, reconciliation clean, journal replay clean - plus the independent OOB kill word
//     must be clear (core cannot override it).
// DISARM is never refused (it only moves towards safety) but is still de-duplicated.
// ---------------------------------------------------------------------------------------------

enum class CmdSource : uint8_t {
    SUPERVISOR = 0,  // "sc" ring
    CTRL = 1,        // "cc" ring
};
inline constexpr std::size_t kNumCmdSources = 2;

// Extra reject bits on top of risk::UnlockRejectMask (bits 0..5).
inline constexpr uint32_t kArmRejectReplayed = 1U << 8;
inline constexpr uint32_t kArmRejectOobKill = 1U << 9;

struct ArmInputs {
    bool reconciled{false};
    uint64_t unknown_orders{0};
    bool md_synced{false};
    bool oob_kill{false};
    bool journal_clean{true};
};

class CoreArmAuthority {
public:
    explicit CoreArmAuthority(uint64_t auth_token) noexcept : token_(auth_token) {
        ks_.reset(auth_token, 0 /* dead-man watchdog lives in the supervisor */);
    }

    // Idempotency / version check shared by every authorized command. Returns false (and does
    // not advance) for a command_id that is not newer than the last accepted one.
    [[nodiscard]] bool accept_id(CmdSource src, uint64_t command_id) noexcept {
        uint64_t& last = last_id_[static_cast<std::size_t>(src)];
        if (command_id == 0 || command_id <= last) {
            return false;
        }
        last = command_id;
        return true;
    }

    [[nodiscard]] bool token_ok(const protocol::ControlCommand& c) const noexcept {
        return token_ != 0 && c.param0 == token_ && c.param1 != 0;
    }

    // Global ARM. Returns 0 when TRADING may be set to ARMED.
    [[nodiscard]] uint32_t on_arm(CmdSource src, const protocol::ControlCommand& c, const ArmInputs& in,
                                  uint64_t now_ns) noexcept {
        uint32_t mask = 0;
        if (!accept_id(src, c.command_id)) {
            mask |= kArmRejectReplayed;
        }
        if (in.oob_kill) {
            mask |= kArmRejectOobKill;
        }
        const risk::UnlockAuthorization auth{c.param0, static_cast<uint32_t>(c.param1), c.command_id};
        const risk::UnlockSafetyConditions conds{
            .md_all_valid = in.md_synced,
            .unknown_order_count = static_cast<uint32_t>(in.unknown_orders > 0xFFFFFFFFULL ? 0xFFFFFFFFULL
                                                                                            : in.unknown_orders),
            .reconciliation_clean = in.reconciled,
            .watchdog_healthy = true,
            .no_midlog_corruption = in.journal_clean,
        };
        if (mask != 0) {
            // Still report every violated safety condition, but never unlock.
            risk::MultiLayerKillSwitch<1, 1, 1, 1> probe;
            probe.reset(token_, 0);
            return mask | probe.try_unlock(auth, conds, now_ns);
        }
        return ks_.try_unlock(auth, conds, now_ns);
    }

    // Strategy-scope ARM (re-activate one strategy after its mass cancel): token + version only.
    [[nodiscard]] uint32_t on_strategy_arm(CmdSource src, const protocol::ControlCommand& c) noexcept {
        uint32_t mask = 0;
        if (!accept_id(src, c.command_id)) {
            mask |= kArmRejectReplayed;
        }
        if (!token_ok(c)) {
            mask |= risk::kUnlockBadAuth;
        }
        return mask;
    }

    // DISARM: always applied (true unless it is a replay of an already-applied command).
    bool on_disarm(CmdSource src, uint64_t command_id) noexcept {
        ks_.reset_to_locked_startup();
        return accept_id(src, command_id);
    }

    [[nodiscard]] bool armed() const noexcept { return ks_.global_level() == risk::GlobalKillLevel::ACTIVE; }

private:
    uint64_t token_{0};
    uint64_t last_id_[kNumCmdSources]{};
    risk::MultiLayerKillSwitch<1, 1, 1, 1> ks_{};
};

}  // namespace llts::sup
