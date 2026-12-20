#pragma once

#include <cstdint>

#include "llts/exec/order_id_codec.hpp"

namespace llts::sup {

// IPC-04: ClOrdIDs of llts_node strategies are unique across strategy restarts within a boot
// AND across supervisor cold starts on the same run directory (whose journal core replays).
//
// The 64-bit OrderIdCodec layout is unchanged (strategy_id still decodes with
// OrderIdCodec::strategy_id); the node fills its fields as follows:
//   [63:58] codec "session epoch" = boot_epoch bits 0..5   \  12-bit persisted boot_epoch
//   [49:44] codec "gateway id"    = boot_epoch bits 6..11  /  (the node routes by SOR, not by id)
//   [57:50] strategy id
//   [43:32] strategy incarnation (ProcSlot generation, 12 bits: 4095 restarts per boot)
//   [31:0]  per-incarnation counter, starting at 1 (2^32 - 1 orders per incarnation)
// Before this, the epoch field was `generation & 63` and boot_epoch was not used: a strategy's
// 65th incarnation, and every boot on a reused run directory, regenerated old ids that core
// then refused as DUPLICATE_ORDER (and that a venue would see as repeated ClOrdIDs).
// Wrap-around: 4096 boots of one run directory, or 4096 restarts of one strategy in one boot.
inline constexpr unsigned kNodeIdCounterBits = 32;
inline constexpr uint64_t kNodeIdGenerationMask = (1ULL << (exec::OrderIdCodec::kSeqBits - kNodeIdCounterBits)) - 1U;

[[nodiscard]] inline exec::OrderIdGenerator strategy_order_ids(uint64_t boot_epoch, uint32_t generation,
                                                               uint8_t strategy_id) noexcept {
    const auto epoch_lo = static_cast<uint8_t>(boot_epoch & exec::OrderIdCodec::kEpochMask);
    const auto epoch_hi = static_cast<uint8_t>((boot_epoch >> exec::OrderIdCodec::kEpochBits) &
                                               exec::OrderIdCodec::kGatewayMask);
    const uint64_t start = ((static_cast<uint64_t>(generation) & kNodeIdGenerationMask) << kNodeIdCounterBits) | 1U;
    return exec::OrderIdGenerator(epoch_lo, strategy_id, epoch_hi, start);
}

}  // namespace llts::sup
