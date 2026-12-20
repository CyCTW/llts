#pragma once

#include <cstddef>
#include <cstdint>

#include "llts/common/platform.hpp"

namespace llts::exec {

// 64-bit bit-packed ClientOrderId layout:
//   [63:58]  6 bits  SessionEpoch  (0 .. 63)
//   [57:50]  8 bits  StrategyId    (0 .. 255)
//   [49:44]  6 bits  GatewayId     (0 .. 63)
//   [43:0]  44 bits  MonotonicSeq  (0 .. 17,592,186,044,415)
//
// Enables ~1 ns direct O(1) decoding of strategy, gateway, session, and OMS slot index
// using pure bit-shifts/masks — zero global hash map lookup!
struct DecodedOrderId {
    uint8_t session_epoch{0};
    uint8_t strategy_id{0};
    uint8_t gateway_id{0};
    uint64_t sequence{0};

    [[nodiscard]] constexpr bool operator==(const DecodedOrderId&) const noexcept = default;
};

class OrderIdCodec {
public:
    static constexpr unsigned kSeqBits = 44;
    static constexpr unsigned kGatewayBits = 6;
    static constexpr unsigned kStrategyBits = 8;
    static constexpr unsigned kEpochBits = 6;

    static_assert(kSeqBits + kGatewayBits + kStrategyBits + kEpochBits == 64);

    static constexpr unsigned kGatewayShift = kSeqBits;
    static constexpr unsigned kStrategyShift = kGatewayShift + kGatewayBits;
    static constexpr unsigned kEpochShift = kStrategyShift + kStrategyBits;

    static constexpr uint64_t kSeqMask = (1ULL << kSeqBits) - 1ULL;
    static constexpr uint64_t kGatewayMask = (1ULL << kGatewayBits) - 1ULL;
    static constexpr uint64_t kStrategyMask = (1ULL << kStrategyBits) - 1ULL;
    static constexpr uint64_t kEpochMask = (1ULL << kEpochBits) - 1ULL;

    [[nodiscard]] LLTS_FORCE_INLINE static constexpr uint64_t encode(
        uint8_t session_epoch, uint8_t strategy_id, uint8_t gateway_id,
        uint64_t sequence) noexcept {
        return ((static_cast<uint64_t>(session_epoch) & kEpochMask) << kEpochShift) |
               ((static_cast<uint64_t>(strategy_id) & kStrategyMask) << kStrategyShift) |
               ((static_cast<uint64_t>(gateway_id) & kGatewayMask) << kGatewayShift) |
               (sequence & kSeqMask);
    }

    [[nodiscard]] LLTS_FORCE_INLINE static constexpr uint8_t session_epoch(
        uint64_t clord_id) noexcept {
        return static_cast<uint8_t>((clord_id >> kEpochShift) & kEpochMask);
    }

    [[nodiscard]] LLTS_FORCE_INLINE static constexpr uint8_t strategy_id(
        uint64_t clord_id) noexcept {
        return static_cast<uint8_t>((clord_id >> kStrategyShift) & kStrategyMask);
    }

    [[nodiscard]] LLTS_FORCE_INLINE static constexpr uint8_t gateway_id(
        uint64_t clord_id) noexcept {
        return static_cast<uint8_t>((clord_id >> kGatewayShift) & kGatewayMask);
    }

    [[nodiscard]] LLTS_FORCE_INLINE static constexpr uint64_t sequence(
        uint64_t clord_id) noexcept {
        return clord_id & kSeqMask;
    }

    [[nodiscard]] LLTS_FORCE_INLINE static constexpr DecodedOrderId decode(
        uint64_t clord_id) noexcept {
        return DecodedOrderId{
            .session_epoch = session_epoch(clord_id),
            .strategy_id = strategy_id(clord_id),
            .gateway_id = gateway_id(clord_id),
            .sequence = sequence(clord_id),
        };
    }

    // Direct O(1) slot index extraction for power-of-two OMS order tables (zero hashing!).
    template <std::size_t TableSize>
    [[nodiscard]] LLTS_FORCE_INLINE static constexpr std::size_t slot_index(
        uint64_t clord_id) noexcept {
        static_assert(is_power_of_two(TableSize));
        return static_cast<std::size_t>(clord_id & (TableSize - 1U));
    }
};

// Monotonic per-(epoch, strategy, gateway) ClOrdID generator.
class OrderIdGenerator {
public:
    constexpr OrderIdGenerator(uint8_t session_epoch = 1, uint8_t strategy_id = 1,
                               uint8_t gateway_id = 1, uint64_t start_seq = 1) noexcept
        : epoch_(session_epoch & static_cast<uint8_t>(OrderIdCodec::kEpochMask)),
          strategy_id_(strategy_id),
          gateway_id_(gateway_id & static_cast<uint8_t>(OrderIdCodec::kGatewayMask)),
          next_seq_(start_seq) {}

    [[nodiscard]] LLTS_FORCE_INLINE uint64_t next() noexcept {
        const uint64_t seq = next_seq_++;
        return OrderIdCodec::encode(epoch_, strategy_id_, gateway_id_, seq);
    }

    void reset(uint64_t start_seq = 1) noexcept { next_seq_ = start_seq; }

    [[nodiscard]] uint8_t session_epoch() const noexcept { return epoch_; }
    [[nodiscard]] uint8_t strategy_id() const noexcept { return strategy_id_; }
    [[nodiscard]] uint8_t gateway_id() const noexcept { return gateway_id_; }
    [[nodiscard]] uint64_t peek_next_seq() const noexcept { return next_seq_; }

private:
    uint8_t epoch_{1};
    uint8_t strategy_id_{1};
    uint8_t gateway_id_{1};
    uint64_t next_seq_{1};
};

}  // namespace llts::exec
