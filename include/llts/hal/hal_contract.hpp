#pragma once

// Phase 5 — CPU <-> FPGA Hardware Abstraction Layer (HAL): the four-channel contract.
//
//   Channel 1  HalControlRegisters   MMIO BAR0 control / status / version / watchdog
//   Channel 2  HalTriggerRule[2][16] double-bank rule table (write inactive bank, atomic flip)
//   Channel 3  HalOrderTemplate[8]   pre-built Eth/IPv4/TCP/SoupBinTCP/OUCH frames; HW patches
//                                    ClOrdID / price / qty / TCP seq / TCP checksum only
//   Channel 4  HwAuditEvent ring     every HW decision (fire / block / watchdog / bank commit /
//                                    kill) is DMA'd to software, 64 B canonical event
//
// Every backend (SwMockDevice, ShmDevice, VerilatorDevice) implements `HalDevice` with exactly
// the same bit-level semantics; `HalDeviceModel` (hal_device_model.hpp) is the executable spec
// and rtl/*.sv is its synthesizable twin. Constants come from the schema generator
// (hal_constants.hpp <-> rtl/llts_pkg.sv).

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

#include "llts/common/endian.hpp"
#include "llts/hal/hal_constants.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::hal {

inline constexpr std::size_t kRulesPerBank = kHalRulesPerBank;
inline constexpr std::size_t kNumBanks = kHalNumBanks;
inline constexpr std::size_t kNumTemplates = kHalNumTemplates;
inline constexpr std::size_t kTemplateFrameBytes = kHalTemplateFrameBytes;
inline constexpr std::size_t kMaxRxFrame = 1536;

// ------------------------------------------------------------------------------------------
// Channel 1: MMIO BAR0 control/status block. The website draft listed these fields with a
// 64 B static_assert, but the fields themselves add up to 72 B; LLTS therefore uses a 128 B
// (two cache line) block and puts the config qwords in the second line.
// Writes are 64-bit qwords (one PCIe posted write each), so a bank flip
// `{active_bank_version, active_bank_select}` is a single atomic write.
//   0x00 magic | schema_ver      (RO)
//   0x08 global_arm | kill_switch
//   0x10 active_bank_select | active_bank_version
//   0x18 sw_heartbeat_seq        (any write resets the watchdog counter)
//   0x20 hw_quota_epoch
//   0x28..0x47 HW -> SW status    (RO)
//   0x48 cfg_wd_timeout_ticks, 0x50 cfg_tcp_seq_next, 0x58 cfg_udp_dst_port
// ------------------------------------------------------------------------------------------
struct alignas(64) HalControlRegisters {
    uint32_t magic;
    uint32_t schema_ver;
    uint32_t global_arm;
    uint32_t kill_switch;
    uint32_t active_bank_select;
    uint32_t active_bank_version;
    uint64_t sw_heartbeat_seq;
    uint64_t hw_quota_epoch;
    uint32_t hw_status_flags;     // kHalStatusArmed | Killed | WdTripped | MmioViolation
    uint32_t hw_active_bank_ack;
    uint64_t hw_fired_count;
    uint64_t hw_blocked_count;
    uint64_t hw_last_rx_ts_ns;
    uint64_t cfg_wd_timeout_ticks;
    uint64_t cfg_tcp_seq_next;    // live value: advances by the TCP payload per fired order
    uint64_t cfg_udp_dst_port;
    uint64_t reserved[4];
};
static_assert(sizeof(HalControlRegisters) == kHalCtrlBytes);
static_assert(std::is_trivially_copyable_v<HalControlRegisters>);
static_assert(offsetof(HalControlRegisters, global_arm) == kHalAddrArmKill);
static_assert(offsetof(HalControlRegisters, active_bank_select) == kHalAddrBankSelect);
static_assert(offsetof(HalControlRegisters, sw_heartbeat_seq) == kHalAddrHeartbeat);
static_assert(offsetof(HalControlRegisters, hw_quota_epoch) == kHalAddrQuotaEpoch);
static_assert(offsetof(HalControlRegisters, hw_status_flags) == 40);
static_assert(offsetof(HalControlRegisters, hw_last_rx_ts_ns) == 64);
static_assert(offsetof(HalControlRegisters, cfg_wd_timeout_ticks) == kHalAddrWdTimeout);
static_assert(offsetof(HalControlRegisters, cfg_tcp_seq_next) == kHalAddrTcpSeq);
static_assert(offsetof(HalControlRegisters, cfg_udp_dst_port) == kHalAddrUdpPort);

// ------------------------------------------------------------------------------------------
// Channel 2: one rule = 64 B = 8 qwords. The spec's `reserved[2]` tail carries the order
// sizing that the HW needs (qty and a signed price offset from the triggering price) plus the
// HW-owned fire counter used to derive ClOrdID = base_client_order_id + fired_count.
// ------------------------------------------------------------------------------------------
enum class CompareOp : uint8_t { LE = 0, GE = 1 };     // market price <= / >= trigger
enum class WatchSide : uint8_t { BID = 0, ASK = 1 };   // ITCH 'B' / 'S' add orders

struct alignas(64) HalTriggerRule {
    uint32_t instrument_id;        // q0 [31:0]
    uint16_t rule_id;              // q0 [47:32]
    uint16_t template_id;          // q0 [63:48]
    int64_t trigger_price_ticks;   // q1
    int32_t min_trigger_qty;       // q2 [31:0]
    int32_t allocated_qty_quota;   // q2 [63:32]  pre-reserved by SW risk (hard partition)
    int32_t consumed_qty;          // q3 [31:0]   HW-owned
    uint8_t enabled;               // q3 [39:32]  HW clears on one-shot fire
    uint8_t compare_op;            // q3 [47:40]  CompareOp
    uint8_t trigger_side;          // q3 [55:48]  WatchSide
    uint8_t one_shot;              // q3 [63:56]
    uint64_t base_client_order_id; // q4
    uint64_t rule_epoch;           // q5
    int32_t order_qty;             // q6 [31:0]
    int32_t order_price_offset;    // q6 [63:32]  order price = trigger market price + offset
    uint32_t fired_count;          // q7 [31:0]   HW-owned
    uint32_t reserved;             // q7 [63:32]
};
static_assert(sizeof(HalTriggerRule) == 64);
static_assert(std::is_trivially_copyable_v<HalTriggerRule>);
static_assert(offsetof(HalTriggerRule, trigger_price_ticks) == 8);
static_assert(offsetof(HalTriggerRule, consumed_qty) == 24);
static_assert(offsetof(HalTriggerRule, base_client_order_id) == 32);
static_assert(offsetof(HalTriggerRule, order_qty) == 48);
static_assert(offsetof(HalTriggerRule, fired_count) == 56);

// ------------------------------------------------------------------------------------------
// Channel 3: 256 B template = 16 B header + 240 B frame. The TCP checksum lives at
// tcp_seq_offset + 12 (fixed TCP header layout); ip_csum_offset marks the (static) IPv4 header
// checksum, which never changes because the IP ID / length are constant per template.
// frame_bytes hold the frame with every dynamic field zeroed and the TCP checksum computed
// over that zeroed frame, so HW only needs an RFC 1624 incremental update.
// ------------------------------------------------------------------------------------------
struct alignas(64) HalOrderTemplate {
    uint16_t template_id;
    uint16_t frame_length;
    uint16_t clordid_offset;
    uint16_t price_offset;
    uint16_t qty_offset;
    uint16_t tcp_seq_offset;
    uint16_t ip_csum_offset;
    uint16_t flags;               // kHalTmplFlagTcpPatch
    uint8_t frame_bytes[kTemplateFrameBytes];
};
static_assert(sizeof(HalOrderTemplate) == kHalTemplateBytes);
static_assert(std::is_trivially_copyable_v<HalOrderTemplate>);

// Channel 4 is protocol::HwAuditEvent (64 B, generated). trigger_rule_id packing:
[[nodiscard]] constexpr uint64_t audit_rule_key(uint32_t bank_version, uint16_t rule_slot) noexcept {
    return (static_cast<uint64_t>(bank_version) << 16) | rule_slot;
}

// ------------------------------------------------------------------------------------------
// MMIO address helpers
// ------------------------------------------------------------------------------------------
[[nodiscard]] constexpr uint32_t rule_addr(uint32_t bank, uint32_t slot, uint32_t qword) noexcept {
    return kHalAddrRuleBase + bank * kHalRuleBankStride + slot * kHalRuleStride + qword * 8U;
}
[[nodiscard]] constexpr uint32_t template_addr(uint32_t tid, uint32_t qword) noexcept {
    return kHalAddrTmplBase + tid * kHalTmplStride + qword * 8U;
}

template <typename T>
[[nodiscard]] inline uint64_t qword_of(const T& obj, std::size_t q) noexcept {
    uint64_t v = 0;
    std::memcpy(&v, reinterpret_cast<const uint8_t*>(&obj) + q * 8U, 8);
    return v;
}

// One posted op on the HAL command path. All backends consume the identical op stream.
enum class HalOpKind : uint32_t { NONE = 0, RX_FRAME = 1, MMIO_WRITE = 2, TICK = 3, SHUTDOWN = 4 };

// Output sink: every backend delivers TX frames and audit events through it, in order.
class HalOutputSink {
public:
    virtual ~HalOutputSink() = default;
    virtual void on_tx_frame(const uint8_t* data, std::size_t len) noexcept = 0;
    virtual void on_audit(const protocol::HwAuditEvent& evt) noexcept = 0;
};

// ------------------------------------------------------------------------------------------
// Abstract device. Ops are applied in call order (posted-write semantics, like PCIe + the
// network port of a NIC whose MMIO and RX are serialized by the test fixture).
// ------------------------------------------------------------------------------------------
class HalDevice {
public:
    virtual ~HalDevice() = default;
    virtual void mmio_write(uint32_t addr, uint64_t value) noexcept = 0;
    virtual void rx_frame(const uint8_t* data, std::size_t len) noexcept = 0;
    virtual void tick(uint32_t n) noexcept = 0;
    // Block until every posted op has been applied and its outputs delivered to the sink.
    virtual void sync() noexcept = 0;
    // Deliver outputs produced so far without blocking. Returns number delivered.
    virtual std::size_t poll() noexcept = 0;
    [[nodiscard]] virtual HalControlRegisters read_status() noexcept = 0;
    [[nodiscard]] virtual const char* name() const noexcept = 0;
    void set_sink(HalOutputSink* s) noexcept { sink_ = s; }

protected:
    HalOutputSink* sink_{nullptr};
};

// ------------------------------------------------------------------------------------------
// Internet checksum helpers (RFC 1071 / RFC 1624)
// ------------------------------------------------------------------------------------------
[[nodiscard]] constexpr uint32_t csum_fold(uint64_t s) noexcept {
    while ((s >> 16) != 0) {
        s = (s & 0xFFFFU) + (s >> 16);
    }
    return static_cast<uint32_t>(s);
}

// Sum of big-endian 16-bit words of `len` bytes, word-aligned relative to the buffer start.
[[nodiscard]] inline uint64_t csum_add_bytes(uint64_t acc, const uint8_t* p, std::size_t len) noexcept {
    std::size_t i = 0;
    for (; i + 1 < len; i += 2) {
        acc += static_cast<uint64_t>((static_cast<uint32_t>(p[i]) << 8) | p[i + 1]);
    }
    if (i < len) {
        acc += static_cast<uint64_t>(static_cast<uint32_t>(p[i]) << 8);
    }
    return acc;
}

[[nodiscard]] constexpr uint32_t swap16(uint32_t v) noexcept {
    return ((v & 0xFFU) << 8) | ((v >> 8) & 0xFFU);
}

// Ones-complement contribution of a big-endian value of `nbytes` (even) placed `rel` bytes
// after the checksum start. An odd `rel` puts the bytes in swapped word lanes.
[[nodiscard]] constexpr uint32_t csum_field_contrib(uint64_t value, uint32_t nbytes, uint32_t rel) noexcept {
    uint64_t s = 0;
    for (uint32_t w = 0; w < nbytes / 2U; ++w) {
        const uint32_t shift = (nbytes - 2U - 2U * w) * 8U;
        s += (value >> shift) & 0xFFFFU;
    }
    const uint32_t folded = csum_fold(s);
    return (rel & 1U) != 0 ? swap16(folded) : folded;
}

}  // namespace llts::hal
