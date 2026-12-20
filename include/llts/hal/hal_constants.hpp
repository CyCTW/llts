#pragma once

// AUTO-GENERATED FILE — DO NOT EDIT DIRECTLY.
// Source: schema/canonical_events.yaml (hal_constants)
// Generator: scripts/codegen/gen_schema.py
// The same constants are emitted to rtl/llts_pkg.sv so C++ and RTL cannot drift.

#include <cstdint>

namespace llts::hal {

inline constexpr uint32_t kHalMagic = 0x4C4C5453U;
inline constexpr uint32_t kHalSchemaVer = 0x1U;
inline constexpr uint32_t kHalRulesPerBank = 0x10U;
inline constexpr uint32_t kHalNumBanks = 0x2U;
inline constexpr uint32_t kHalNumTemplates = 0x8U;
inline constexpr uint32_t kHalTemplateBytes = 0x100U;
inline constexpr uint32_t kHalTemplateFrameBytes = 0xF0U;
inline constexpr uint32_t kHalTemplateMinFrame = 0x3CU;
inline constexpr uint32_t kHalAddrCtrlBase = 0x0U;
inline constexpr uint32_t kHalAddrArmKill = 0x8U;
inline constexpr uint32_t kHalAddrBankSelect = 0x10U;
inline constexpr uint32_t kHalAddrHeartbeat = 0x18U;
inline constexpr uint32_t kHalAddrQuotaEpoch = 0x20U;
inline constexpr uint32_t kHalAddrWdTimeout = 0x48U;
inline constexpr uint32_t kHalAddrTcpSeq = 0x50U;
inline constexpr uint32_t kHalAddrUdpPort = 0x58U;
inline constexpr uint32_t kHalCtrlBytes = 0x80U;
inline constexpr uint32_t kHalAddrRuleBase = 0x1000U;
inline constexpr uint32_t kHalRuleBankStride = 0x400U;
inline constexpr uint32_t kHalRuleStride = 0x40U;
inline constexpr uint32_t kHalAddrTmplBase = 0x2000U;
inline constexpr uint32_t kHalTmplStride = 0x100U;
inline constexpr uint32_t kHalAddrSpaceEnd = 0x2800U;
inline constexpr uint32_t kHalStatusArmed = 0x1U;
inline constexpr uint32_t kHalStatusKilled = 0x2U;
inline constexpr uint32_t kHalStatusWdTripped = 0x4U;
inline constexpr uint32_t kHalStatusMmioViolation = 0x8U;
inline constexpr uint8_t kHalBlockDisarmed = 0x1U;
inline constexpr uint8_t kHalBlockKilled = 0x2U;
inline constexpr uint8_t kHalBlockWatchdog = 0x4U;
inline constexpr uint8_t kHalBlockQuota = 0x8U;
inline constexpr uint8_t kHalBlockBadTemplate = 0x10U;
inline constexpr uint16_t kHalTmplFlagTcpPatch = 0x1U;
inline constexpr uint16_t kHalAuditSrcId = 0x4857U;
inline constexpr uint64_t kHalTickNs = 0x3E8ULL;
inline constexpr uint32_t kHalWdTimeoutDefault = 0x1388U;
inline constexpr uint32_t kHalBankCommitRule = 0xFFFFU;
inline constexpr uint32_t kIngEthertypeOff = 0xCU;
inline constexpr uint32_t kIngIpProtoOff = 0x17U;
inline constexpr uint32_t kIngUdpDportOff = 0x24U;
inline constexpr uint32_t kIngMoldSeqOff = 0x34U;
inline constexpr uint32_t kIngMoldCountOff = 0x3CU;
inline constexpr uint32_t kIngMsgLenOff = 0x3EU;
inline constexpr uint32_t kIngItchOff = 0x40U;
inline constexpr uint32_t kIngMinTriggerFrame = 0x64U;
inline constexpr uint32_t kIngUdpPortDefault = 0x6720U;

}  // namespace llts::hal
