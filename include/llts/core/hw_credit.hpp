#pragma once

// HAL-01 (Group C decision 6): the core's hardware credit ledger.
//
// The hardware fast path (hw-sim running hal::HalDeviceModel) may send orders on its own. The
// core owns the device and the credit it hands to it:
//
//   * Hard partition: a rule instance is published only with its whole quota reserved in the
//     core's Tier 1 risk (`hw_reserved_{buy,sell}`), so software + hardware can never exceed
//     the position limit together.
//   * RULE_FIRED (audit, journaled): the hardware order is adopted into the core OMS as a live
//     order on venue 0 (its exposure moves from hw_reserved to pending); a one-shot rule's
//     unused remainder is released at once (the device disabled the rule itself).
//   * Freeze -> Drain -> Reclaim: publishing a new bank freezes every older instance; its
//     remainder is released only when the BANK_COMMIT audit of that flip has been drained (every
//     fire of the old bank precedes it in the audit ring).
//   * Re-synchronisation (a new core incarnation, or a restarted hw-sim): the core disarms the
//     device and publishes an empty bank; its BANK_COMMIT (after every fire of the device, which
//     writes each audit before the order frame it describes) reclaims every older instance.
//
// Every decision is a recorded input (HW_PUBLISH / HW_AUDIT), so the live
// core, a restarted core and offline replay compute the same ledger. Only one-shot rules are
// published by the node (repeatable rules need the full signal-ownership protocol of
// hal::HwQuotaCoordinator, which the node does not run).

#include <array>
#include <cstdint>
#include <type_traits>

#include "llts/exec/order_id_codec.hpp"
#include "llts/hal/hal_contract.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::core {

// ClOrdID gateway field of hardware orders (foreign venue-side ids use the all-ones value).
inline constexpr uint8_t kHwGatewayId = 62;
[[nodiscard]] constexpr bool is_hw_clord(uint64_t clord) noexcept {
    return exec::OrderIdCodec::gateway_id(clord) == kHwGatewayId;
}

// WAL HW_PUBLISH payload: one bank flip. arm = 0 publishes an empty bank (disarm everything).
struct HwPublish {
    uint32_t version{0};         // bank version written with the flip (monotonic per capture)
    uint8_t bank{0};             // bank made active
    uint8_t slot{0};             // slot of the armed rule
    uint8_t arm{0};              // 1: the bank holds one rule; 0: empty bank
    uint8_t side{0};             // protocol::Side of the hardware order
    uint8_t compare_op{0};
    uint8_t watch_side{0};
    uint8_t strategy_id{0};
    uint8_t pad0{0};
    uint32_t instrument_id{0};
    int32_t quota{0};
    int32_t order_qty{0};
    int32_t price_offset{0};
    int32_t min_trigger_qty{0};
    int64_t trigger_px{0};
    uint64_t base_clord{0};
};
static_assert(std::is_trivially_copyable_v<HwPublish> && sizeof(HwPublish) <= 100);

// The device image of a published rule (one-shot, template 0).
[[nodiscard]] inline hal::HalTriggerRule hw_rule_image(const HwPublish& p) noexcept {
    hal::HalTriggerRule r{};
    r.instrument_id = p.instrument_id;
    r.rule_id = static_cast<uint16_t>(p.version & 0xFFFFU);
    r.template_id = 0;
    r.trigger_price_ticks = p.trigger_px;
    r.min_trigger_qty = p.min_trigger_qty;
    r.allocated_qty_quota = p.quota;
    r.consumed_qty = 0;
    r.enabled = 1;
    r.compare_op = p.compare_op;
    r.trigger_side = p.watch_side;
    r.one_shot = 1;
    r.base_client_order_id = p.base_clord;
    r.rule_epoch = p.version;
    r.order_qty = p.order_qty;
    r.order_price_offset = p.price_offset;
    return r;
}

struct HwRuleInstance {
    uint32_t version{0};
    uint32_t freeze_version{0};  // 0: live; else frozen by the flip to this version
    uint8_t slot{0};
    uint8_t side{0};
    uint8_t strategy_id{0};
    uint8_t used{0};
    int32_t quota{0};
    int32_t fired{0};            // quantity moved from the reservation into orders
};

struct HwCreditLedger {
    static constexpr std::size_t kInstances = 8;
    std::array<HwRuleInstance, kInstances> inst{};
    int64_t reserved_buy{0};
    int64_t reserved_sell{0};
    uint32_t bank_version{0};    // last published version
    uint32_t active_bank{0};
    uint64_t publishes{0};
    uint64_t fired_orders{0};
    uint64_t reclaimed_qty{0};
    uint64_t reclaims{0};
    uint64_t audits{0};
    uint64_t blocked{0};
    uint64_t watchdog_trips{0};
    uint64_t kills{0};
    uint64_t resyncs{0};
    uint64_t unmatched_fires{0};  // RULE_FIRED for an unknown instance (never expected)

    [[nodiscard]] bool any_live() const noexcept {
        for (const auto& i : inst) {
            if (i.used != 0 && i.freeze_version == 0) {
                return true;
            }
        }
        return false;
    }
    [[nodiscard]] bool any_used() const noexcept {
        for (const auto& i : inst) {
            if (i.used != 0) {
                return true;
            }
        }
        return false;
    }
    // Rules that can still fire: published and neither fired nor reclaimed.
    [[nodiscard]] uint32_t used() const noexcept {
        uint32_t n = 0;
        for (const auto& i : inst) {
            n += i.used != 0 ? 1U : 0U;
        }
        return n;
    }
    [[nodiscard]] bool has_free() const noexcept {
        for (const auto& i : inst) {
            if (i.used == 0) {
                return true;
            }
        }
        return false;
    }
    [[nodiscard]] HwRuleInstance* find(uint32_t version, uint8_t slot) noexcept {
        for (auto& i : inst) {
            if (i.used != 0 && i.version == version && i.slot == slot) {
                return &i;
            }
        }
        return nullptr;
    }
    // Remainder of an instance back to the free headroom; the instance ends.
    void release(HwRuleInstance& i) noexcept {
        const int64_t rest = static_cast<int64_t>(i.quota) - i.fired;
        if (rest > 0) {
            (i.side == static_cast<uint8_t>(protocol::Side::BUY) ? reserved_buy : reserved_sell) -= rest;
            reclaimed_qty += static_cast<uint64_t>(rest);
        }
        ++reclaims;
        i = HwRuleInstance{};
    }
};
static_assert(std::is_trivially_copyable_v<HwCreditLedger>);

}  // namespace llts::core
