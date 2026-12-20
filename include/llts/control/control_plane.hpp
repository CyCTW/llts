#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <type_traits>

#include "llts/common/platform.hpp"
#include "llts/memory/spsc_ring.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/kill_switch.hpp"

namespace llts::control {

enum class ControlOpCode : uint16_t {
    NONE = 0,
    ENABLE_STRATEGY = 1,
    DISABLE_STRATEGY = 2,
    UPDATE_RISK_LIMIT = 3,
    TRIP_KILL_SWITCH = 4,
    UNLOCK_KILL_SWITCH = 5,
    MANUAL_CANCEL = 6,
    MASS_CANCEL = 7,
    RCU_SWAP_NOTIFY = 8,
};

enum class RiskLimitField : uint8_t {
    NONE = 0,
    MAX_ORDER_QTY = 1,
    MAX_ORDER_NOTIONAL = 2,
    MAX_LONG_POS = 3,
    MAX_SHORT_POS = 4,
    PRICE_COLLAR_BPS = 5,
    ORDER_THROTTLE_RATE = 6,
};

enum class KillTargetLayer : uint8_t {
    STRATEGY = 0,
    INSTRUMENT = 1,
    ACCOUNT = 2,
    GLOBAL_L1_REDUCE_ONLY = 3,
    GLOBAL_L2_HARD_FLATTEN = 4,
    GLOBAL_L3_OOB_DISCONNECT = 5,
};

enum class ControlAckStatus : uint8_t {
    OK = 0,
    DUPLICATE_CMD = 1,
    VERSION_MISMATCH = 2,
    INVALID_PARAM = 3,
    UNLOCK_REJECTED = 4,
};

// Discrete control command pushed from control thread -> trading core via lock-free SPSC ring.
struct ControlRequest {
    uint64_t cmd_id{0};
    uint64_t expected_version{0};  // 0 = skip version check; > 0 must match current_version
    uint64_t submit_ts_ns{0};
    uint64_t auth_token{0};
    uint64_t target_clord_id{0};
    int64_t value_i64{0};
    uint64_t aux_u64{0};
    uint32_t target_id{0};
    uint32_t operator_id{0};
    ControlOpCode op{ControlOpCode::NONE};
    RiskLimitField limit_field{RiskLimitField::NONE};
    KillTargetLayer kill_layer{KillTargetLayer::STRATEGY};
};
static_assert(std::is_trivially_copyable_v<ControlRequest>);

// Command result returned asynchronously to control thread via lock-free SPSC ring.
struct ControlAck {
    uint64_t cmd_id{0};
    uint64_t applied_ts_ns{0};
    uint64_t resulting_version{0};
    uint64_t rcu_version{0};
    uint32_t detail_mask{0};
    ControlAckStatus status{ControlAckStatus::OK};
    uint8_t was_duplicate{0};
    uint16_t pad{0};
};
static_assert(std::is_trivially_copyable_v<ControlAck>);

// Deterministic audit record written to Event Journal at the EXACT event boundary when a
// ControlRequest is applied (allows 100% deterministic offline replay of live parameter changes!).
struct ControlAppliedRecord {
    uint64_t cmd_id{0};
    uint64_t applied_ts_ns{0};
    uint64_t new_config_version{0};
    uint64_t rcu_version{0};
    uint64_t target_clord_id{0};
    int64_t value_i64{0};
    uint64_t aux_u64{0};
    uint32_t target_id{0};
    uint32_t detail_mask{0};
    ControlOpCode op{ControlOpCode::NONE};
    RiskLimitField limit_field{RiskLimitField::NONE};
    KillTargetLayer kill_layer{KillTargetLayer::STRATEGY};
    ControlAckStatus status{ControlAckStatus::OK};
    uint8_t pad[3]{};
};
static_assert(std::is_trivially_copyable_v<ControlAppliedRecord>);

// Fixed-capacity open-addressed idempotency cache mapping `cmd_id -> ControlAck` (zero heap alloc).
template <std::size_t Capacity = 4096>
class ControlIdempotencyCache {
    static_assert(is_power_of_two(Capacity));

public:
    void clear() noexcept {
        slots_.fill(Entry{});
        count_ = 0;
    }

    [[nodiscard]] const ControlAck* find(uint64_t cmd_id) const noexcept {
        if (cmd_id == 0) {
            return nullptr;
        }
        std::size_t idx = hash(cmd_id) & (Capacity - 1U);
        for (std::size_t p = 0; p < Capacity; ++p) {
            if (!slots_[idx].occupied) {
                return nullptr;
            }
            if (slots_[idx].cmd_id == cmd_id) {
                return &slots_[idx].ack;
            }
            idx = (idx + 1U) & (Capacity - 1U);
        }
        return nullptr;
    }

    void store(uint64_t cmd_id, const ControlAck& ack) noexcept {
        if (cmd_id == 0) {
            return;
        }
        std::size_t idx = hash(cmd_id) & (Capacity - 1U);
        for (std::size_t p = 0; p < Capacity; ++p) {
            if (!slots_[idx].occupied || slots_[idx].cmd_id == cmd_id) {
                if (!slots_[idx].occupied) {
                    ++count_;
                }
                slots_[idx] = Entry{cmd_id, ack, true};
                return;
            }
            idx = (idx + 1U) & (Capacity - 1U);
        }
        // Fallback overwrite home slot so hot path never stalls
        const std::size_t home = hash(cmd_id) & (Capacity - 1U);
        slots_[home] = Entry{cmd_id, ack, true};
    }

    [[nodiscard]] std::size_t count() const noexcept { return count_; }

private:
    struct Entry {
        uint64_t cmd_id{0};
        ControlAck ack{};
        bool occupied{false};
    };

    [[nodiscard]] static constexpr std::size_t hash(uint64_t x) noexcept {
        x ^= x >> 33;
        x *= 0xff51afd7ed558ccdULL;
        x ^= x >> 33;
        return static_cast<std::size_t>(x);
    }

    std::array<Entry, Capacity> slots_{};
    std::size_t count_{0};
};

// Non-Blocking Discrete Control Plane:
//   - Control thread submits commands via wait-free SPSC ring (`submit_command`).
//   - Trading core polls once per event loop via `poll_one()` (empty queue = 1 L1 read!).
//   - Enforces `cmd_id` idempotent deduplication + `expected_version` optimistic concurrency.
//   - Emits deterministic `ControlAppliedRecord` to Event Journal at exact safepoint boundary.
template <std::size_t RingCapacity = 256, std::size_t DedupCapacity = 4096>
class ControlPlane {
public:
    ControlPlane() noexcept = default;
    ControlPlane(const ControlPlane&) = delete;
    ControlPlane& operator=(const ControlPlane&) = delete;

    void reset(uint64_t initial_version = 1) noexcept {
        ControlRequest req{};
        while (req_ring_.try_pop(req)) {
        }
        ControlAck ack{};
        while (ack_ring_.try_pop(ack)) {
        }
        dedup_.clear();
        config_version_ = initial_version;
        applied_count_ = 0;
        duplicate_count_ = 0;
        version_mismatch_count_ = 0;
    }

    // Control Thread API: non-blocking submit & poll ack.
    [[nodiscard]] bool submit_command(const ControlRequest& req) noexcept {
        return req_ring_.try_push(req);
    }

    [[nodiscard]] bool poll_ack(ControlAck& out) noexcept { return ack_ring_.try_pop(out); }

    // Trading Core Hot Path API (Safepoint):
    // When queue is empty, executes ONLY 1 L1 load (cached_write_idx check) and returns false!
    // Callbacks:
    //   - `apply_fn(const ControlRequest& req, uint64_t now_ns, uint32_t& out_detail_mask,
    //               uint64_t& out_rcu_ver) -> ControlAckStatus`
    //   - `journal_fn(const ControlAppliedRecord& rec)`
    template <typename ApplyFn, typename JournalFn>
    [[nodiscard]] LLTS_FORCE_INLINE bool poll_one(uint64_t now_ns, ApplyFn&& apply_fn,
                                                  JournalFn&& journal_fn) noexcept {
        ControlRequest req{};
        if (LLTS_LIKELY(!req_ring_.try_pop(req))) {
            return false;
        }
        process_request(req, now_ns, apply_fn, journal_fn);
        return true;
    }

    // Drain up to `max_cmds` at a safepoint.
    template <typename ApplyFn, typename JournalFn>
    std::size_t poll_batch(uint64_t now_ns, std::size_t max_cmds, ApplyFn&& apply_fn,
                           JournalFn&& journal_fn) noexcept {
        std::size_t n = 0;
        while (n < max_cmds && poll_one(now_ns, apply_fn, journal_fn)) {
            ++n;
        }
        return n;
    }

    // Built-in standard applier integrating directly with InlinePreTradeRisk & MultiLayerKillSwitch!
    template <std::size_t RI, std::size_t RA, std::size_t RS, std::size_t RStp,
              std::size_t KI, std::size_t KA, std::size_t KS, std::size_t KD,
              typename OnCancelFn, typename OnCodFn>
    static ControlAckStatus apply_standard_command(
        const ControlRequest& req, uint64_t now_ns,
        risk::InlinePreTradeRisk<RI, RA, RS, RStp>& risk_eng,
        risk::MultiLayerKillSwitch<KI, KA, KS, KD>& ks,
        const risk::UnlockSafetyConditions& safety_conds,
        OnCancelFn&& on_manual_cancel,
        OnCodFn&& on_cod,
        uint32_t& out_detail_mask) noexcept {
        out_detail_mask = 0;
        switch (req.op) {
            case ControlOpCode::ENABLE_STRATEGY:
                if (req.target_id >= RS) {
                    return ControlAckStatus::INVALID_PARAM;
                }
                ks.restore_strategy(static_cast<uint16_t>(req.target_id));
                ks.sync_to_risk(risk_eng);
                return ControlAckStatus::OK;

            case ControlOpCode::DISABLE_STRATEGY:
                if (req.target_id >= RS) {
                    return ControlAckStatus::INVALID_PARAM;
                }
                ks.kill_strategy(static_cast<uint16_t>(req.target_id), now_ns, 201);
                ks.sync_to_risk(risk_eng);
                return ControlAckStatus::OK;

            case ControlOpCode::UPDATE_RISK_LIMIT: {
                if (req.target_id >= RI || req.value_i64 < 0) {
                    return ControlAckStatus::INVALID_PARAM;
                }
                auto& s = risk_eng.slot(req.target_id);
                switch (req.limit_field) {
                    case RiskLimitField::MAX_ORDER_QTY:
                        s.max_order_qty = req.value_i64;
                        return ControlAckStatus::OK;
                    case RiskLimitField::MAX_ORDER_NOTIONAL:
                        s.max_order_notional_ticks = req.value_i64;
                        return ControlAckStatus::OK;
                    case RiskLimitField::MAX_LONG_POS:
                        s.max_long_pos = req.value_i64;
                        return ControlAckStatus::OK;
                    case RiskLimitField::MAX_SHORT_POS:
                        s.max_short_pos = req.value_i64;
                        return ControlAckStatus::OK;
                    case RiskLimitField::PRICE_COLLAR_BPS:
                        s.max_collar_bps = req.value_i64;
                        return ControlAckStatus::OK;
                    case RiskLimitField::ORDER_THROTTLE_RATE:
                        risk_eng.configure_throttle(
                            static_cast<uint64_t>(req.value_i64),
                            (req.aux_u64 > 0) ? req.aux_u64 : 10ULL,
                            static_cast<uint64_t>(req.value_i64),
                            (req.aux_u64 > 0) ? req.aux_u64 : 10ULL);
                        return ControlAckStatus::OK;
                    case RiskLimitField::NONE:
                        return ControlAckStatus::INVALID_PARAM;
                }
                return ControlAckStatus::INVALID_PARAM;
            }

            case ControlOpCode::TRIP_KILL_SWITCH:
                switch (req.kill_layer) {
                    case KillTargetLayer::STRATEGY:
                        ks.kill_strategy(static_cast<uint16_t>(req.target_id), now_ns, 301);
                        break;
                    case KillTargetLayer::INSTRUMENT:
                        ks.kill_instrument(req.target_id, now_ns, 302);
                        break;
                    case KillTargetLayer::ACCOUNT:
                        ks.kill_account(static_cast<uint16_t>(req.target_id), now_ns, 303);
                        break;
                    case KillTargetLayer::GLOBAL_L1_REDUCE_ONLY:
                        ks.trigger_level1_reduce_only(now_ns);
                        break;
                    case KillTargetLayer::GLOBAL_L2_HARD_FLATTEN:
                        ks.trigger_level2_hard_flatten(now_ns, 304);
                        break;
                    case KillTargetLayer::GLOBAL_L3_OOB_DISCONNECT:
                        ks.trigger_level3_oob_disconnect(now_ns, on_cod);
                        break;
                }
                ks.sync_to_risk(risk_eng);
                return ControlAckStatus::OK;

            case ControlOpCode::UNLOCK_KILL_SWITCH: {
                const risk::UnlockAuthorization auth{
                    .auth_token = req.auth_token,
                    .operator_id = req.operator_id,
                    .command_id = req.cmd_id,
                };
                const auto rej = ks.try_unlock(auth, safety_conds, now_ns);
                out_detail_mask = rej;
                ks.sync_to_risk(risk_eng);
                return (rej == risk::kUnlockOk) ? ControlAckStatus::OK
                                                : ControlAckStatus::UNLOCK_REJECTED;
            }

            case ControlOpCode::MANUAL_CANCEL:
                if (req.target_clord_id == 0) {
                    return ControlAckStatus::INVALID_PARAM;
                }
                on_manual_cancel(req.target_clord_id);
                return ControlAckStatus::OK;

            case ControlOpCode::MASS_CANCEL:
                ks.trigger_level2_hard_flatten(now_ns, 305);
                ks.sync_to_risk(risk_eng);
                return ControlAckStatus::OK;

            case ControlOpCode::RCU_SWAP_NOTIFY:
                return ControlAckStatus::OK;

            case ControlOpCode::NONE:
                return ControlAckStatus::INVALID_PARAM;
        }
        return ControlAckStatus::INVALID_PARAM;
    }

    // Deterministic replay helper: re-apply a journaled ControlAppliedRecord directly.
    void apply_journaled_version(const ControlAppliedRecord& rec) noexcept {
        if (rec.status == ControlAckStatus::OK && rec.new_config_version > config_version_) {
            config_version_ = rec.new_config_version;
        }
    }

    [[nodiscard]] uint64_t config_version() const noexcept { return config_version_; }
    [[nodiscard]] uint64_t applied_count() const noexcept { return applied_count_; }
    [[nodiscard]] uint64_t duplicate_count() const noexcept { return duplicate_count_; }
    [[nodiscard]] uint64_t version_mismatch_count() const noexcept {
        return version_mismatch_count_;
    }

private:
    template <typename ApplyFn, typename JournalFn>
    void process_request(const ControlRequest& req, uint64_t now_ns, ApplyFn&& apply_fn,
                         JournalFn&& journal_fn) noexcept {
        // 1. Idempotent cmd_id deduplication: return EXACT original ack without re-executing!
        if (req.cmd_id != 0) {
            if (const ControlAck* prev = dedup_.find(req.cmd_id); prev != nullptr) {
                ControlAck dup_ack = *prev;
                dup_ack.was_duplicate = 1;
                ++duplicate_count_;
                (void)ack_ring_.try_push(dup_ack);
                return;
            }
        }

        // 2. Optimistic Concurrency: expected_version check
        if (req.expected_version != 0 && req.expected_version != config_version_) {
            ++version_mismatch_count_;
            ControlAck ack{
                .cmd_id = req.cmd_id,
                .applied_ts_ns = now_ns,
                .resulting_version = config_version_,
                .rcu_version = 0,
                .detail_mask = 0,
                .status = ControlAckStatus::VERSION_MISMATCH,
                .was_duplicate = 0,
                .pad = 0,
            };
            dedup_.store(req.cmd_id, ack);
            (void)ack_ring_.try_push(ack);
            return;
        }

        // 3. Execute command at event boundary
        uint32_t detail_mask = 0;
        uint64_t rcu_ver = req.aux_u64;
        const ControlAckStatus st = apply_fn(req, now_ns, detail_mask, rcu_ver);
        if (st == ControlAckStatus::OK) {
            ++config_version_;
            ++applied_count_;
        }

        ControlAck ack{
            .cmd_id = req.cmd_id,
            .applied_ts_ns = now_ns,
            .resulting_version = config_version_,
            .rcu_version = rcu_ver,
            .detail_mask = detail_mask,
            .status = st,
            .was_duplicate = 0,
            .pad = 0,
        };
        dedup_.store(req.cmd_id, ack);
        (void)ack_ring_.try_push(ack);

        // 4. Emit deterministic ControlAppliedRecord to Event Journal!
        ControlAppliedRecord rec{
            .cmd_id = req.cmd_id,
            .applied_ts_ns = now_ns,
            .new_config_version = config_version_,
            .rcu_version = rcu_ver,
            .target_clord_id = req.target_clord_id,
            .value_i64 = req.value_i64,
            .aux_u64 = req.aux_u64,
            .target_id = req.target_id,
            .detail_mask = detail_mask,
            .op = req.op,
            .limit_field = req.limit_field,
            .kill_layer = req.kill_layer,
            .status = st,
        };
        journal_fn(rec);
    }

    memory::SpscRingBuffer<ControlRequest, RingCapacity> req_ring_{};
    memory::SpscRingBuffer<ControlAck, RingCapacity> ack_ring_{};
    ControlIdempotencyCache<DedupCapacity> dedup_{};
    uint64_t config_version_{1};
    uint64_t applied_count_{0};
    uint64_t duplicate_count_{0};
    uint64_t version_mismatch_count_{0};
};

}  // namespace llts::control
