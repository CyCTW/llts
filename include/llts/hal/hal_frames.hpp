#pragma once

// Phase 5 — wire frames on both sides of the HAL:
//   * ingress: Eth/IPv4/UDP/MoldUDP64(1 msg)/ITCH frames the device parses cut-through
//   * egress:  Eth/IPv4/TCP/SoupBinTCP/OUCH EnterOrder templates built from the Phase 1
//              `OuchEnterOrderTemplate` and patched by hardware (RFC 1624 incremental TCP csum)

#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/endian.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/hal/hal_contract.hpp"
#include "llts/md/itch_codec.hpp"

namespace llts::hal {

inline constexpr std::size_t kEthHdr = 14;
inline constexpr std::size_t kIpv4Hdr = 20;
inline constexpr std::size_t kUdpHdr = 8;
inline constexpr std::size_t kTcpHdr = 20;
inline constexpr std::size_t kMoldHdr = 20;

struct NetEndpoints {
    std::array<uint8_t, 6> dst_mac{0x02, 0x00, 0x00, 0x00, 0x00, 0x01};
    std::array<uint8_t, 6> src_mac{0x02, 0x00, 0x00, 0x00, 0x00, 0x02};
    uint32_t src_ip{0x0A000002U};  // 10.0.0.2
    uint32_t dst_ip{0x0A000001U};  // 10.0.0.1
    uint16_t src_port{40001};
    uint16_t dst_port{15000};
    uint32_t tcp_ack{0};
    uint16_t ip_id{0};
};

[[nodiscard]] inline uint16_t ipv4_header_checksum(const uint8_t* ip_hdr) noexcept {
    uint64_t s = 0;
    for (std::size_t i = 0; i < kIpv4Hdr; i += 2) {
        if (i == 10) {
            continue;
        }
        s += static_cast<uint64_t>((static_cast<uint32_t>(ip_hdr[i]) << 8) | ip_hdr[i + 1]);
    }
    return static_cast<uint16_t>(~csum_fold(s) & 0xFFFFU);
}

inline void write_ipv4_header(uint8_t* ip, uint16_t total_len, uint16_t ip_id, uint8_t proto,
                              uint32_t src, uint32_t dst) noexcept {
    ip[0] = 0x45;
    ip[1] = 0;
    common::store_be16(ip + 2, total_len);
    common::store_be16(ip + 4, ip_id);
    common::store_be16(ip + 6, 0x4000);  // DF: atomic datagram, constant ID allowed (RFC 6864)
    ip[8] = 64;
    ip[9] = proto;
    ip[10] = 0;
    ip[11] = 0;
    common::store_be32(ip + 12, src);
    common::store_be32(ip + 16, dst);
    common::store_be16(ip + 10, ipv4_header_checksum(ip));
}

// ------------------------------------------------------------------------------------------
// Ingress
// ------------------------------------------------------------------------------------------
struct IngressHeader {
    uint16_t ethertype{0x0800};
    uint8_t ip_proto{17};
    uint16_t udp_dst_port{static_cast<uint16_t>(kIngUdpPortDefault)};
    uint16_t mold_count{1};
    uint64_t mold_seq{1};
    std::array<char, 10> mold_session{'L', 'L', 'T', 'S', 'S', 'E', 'S', 'S', '0', '1'};
};

// Writes a full ingress frame around `itch` (one ITCH message). Returns frame length.
inline std::size_t build_ingress_frame(const IngressHeader& h, const uint8_t* itch, std::size_t itch_len,
                                       uint8_t* out, std::size_t cap) noexcept {
    const std::size_t total = kEthHdr + kIpv4Hdr + kUdpHdr + kMoldHdr + 2 + itch_len;
    if (total > cap) {
        return 0;
    }
    std::memset(out, 0, total);
    const NetEndpoints md{};
    std::memcpy(out, md.dst_mac.data(), 6);
    std::memcpy(out + 6, md.src_mac.data(), 6);
    common::store_be16(out + 12, h.ethertype);
    write_ipv4_header(out + kEthHdr, static_cast<uint16_t>(total - kEthHdr), 0, h.ip_proto,
                      0xC0A80001U, 0xE0000001U);
    uint8_t* udp = out + kEthHdr + kIpv4Hdr;
    common::store_be16(udp, 30001);
    common::store_be16(udp + 2, h.udp_dst_port);
    common::store_be16(udp + 4, static_cast<uint16_t>(total - kEthHdr - kIpv4Hdr));
    common::store_be16(udp + 6, 0);  // UDP checksum optional over IPv4
    uint8_t* mold = udp + kUdpHdr;
    std::memcpy(mold, h.mold_session.data(), 10);
    common::store_be64(mold + 10, h.mold_seq);
    common::store_be16(mold + 18, h.mold_count);
    common::store_be16(mold + 20, static_cast<uint16_t>(itch_len));
    std::memcpy(mold + 22, itch, itch_len);
    return total;
}

// ------------------------------------------------------------------------------------------
// Egress order templates
// ------------------------------------------------------------------------------------------
struct OrderTemplateSpec {
    uint16_t template_id{0};
    uint32_t instrument_id{0};
    protocol::Side side{protocol::Side::BUY};
    exec::OuchTif tif{exec::OuchTif::IOC};
    exec::OuchOrderType order_type{exec::OuchOrderType::LIMIT};
    exec::StpMode stp_mode{exec::StpMode::NONE};
    uint8_t strategy_id{0};
    uint32_t firm_id{0};
    uint64_t account_id{0};
    NetEndpoints net{};
};

inline constexpr std::size_t kOrderPayloadOff = kEthHdr + kIpv4Hdr + kTcpHdr;  // 54
inline constexpr std::size_t kOrderFrameLen = kOrderPayloadOff + exec::OuchEnterOrderTemplate::kFramedSize;
inline constexpr std::size_t kTcpSeqOff = kEthHdr + kIpv4Hdr + 4;   // 38
inline constexpr std::size_t kTcpCsumRel = 12;                       // from tcp_seq_offset
static_assert(kOrderFrameLen == 101);

// Full (non-incremental) TCP checksum over pseudo-header + segment; csum field treated as 0.
[[nodiscard]] inline uint16_t tcp_checksum_full(const uint8_t* frame, std::size_t frame_len) noexcept {
    const uint8_t* ip = frame + kEthHdr;
    const uint8_t* tcp = ip + kIpv4Hdr;
    const std::size_t seg_len = frame_len - kEthHdr - kIpv4Hdr;
    uint64_t s = 0;
    s = csum_add_bytes(s, ip + 12, 8);  // src + dst ip
    s += 6U;
    s += static_cast<uint64_t>(seg_len);
    s = csum_add_bytes(s, tcp, 16);     // header up to checksum
    s = csum_add_bytes(s, tcp + 18, seg_len - 18);
    return static_cast<uint16_t>(~csum_fold(s) & 0xFFFFU);
}

// Writes the order frame with the given dynamic fields (zeros -> the template base image).
inline void build_order_frame(const OrderTemplateSpec& spec, uint64_t clordid, uint32_t qty,
                              int64_t price, uint32_t tcp_seq, uint8_t* out) noexcept {
    std::memset(out, 0, kOrderFrameLen);
    std::memcpy(out, spec.net.dst_mac.data(), 6);
    std::memcpy(out + 6, spec.net.src_mac.data(), 6);
    common::store_be16(out + 12, 0x0800);
    write_ipv4_header(out + kEthHdr, static_cast<uint16_t>(kOrderFrameLen - kEthHdr), spec.net.ip_id, 6,
                      spec.net.src_ip, spec.net.dst_ip);
    uint8_t* tcp = out + kEthHdr + kIpv4Hdr;
    common::store_be16(tcp, spec.net.src_port);
    common::store_be16(tcp + 2, spec.net.dst_port);
    common::store_be32(tcp + 4, tcp_seq);
    common::store_be32(tcp + 8, spec.net.tcp_ack);
    tcp[12] = 0x50;
    tcp[13] = 0x18;  // PSH | ACK
    common::store_be16(tcp + 14, 0xFFFF);
    exec::OuchEnterOrderTemplate ouch;
    ouch.init(spec.instrument_id, spec.tif, spec.order_type, spec.stp_mode, spec.strategy_id, spec.firm_id,
              spec.account_id);
    ouch.patch_to(out + kOrderPayloadOff, clordid, spec.side, qty, price);
    common::store_be16(tcp + 16, tcp_checksum_full(out, kOrderFrameLen));
}

[[nodiscard]] inline HalOrderTemplate make_order_template(const OrderTemplateSpec& spec) noexcept {
    HalOrderTemplate t{};
    t.template_id = spec.template_id;
    t.frame_length = static_cast<uint16_t>(kOrderFrameLen);
    t.clordid_offset = static_cast<uint16_t>(kOrderPayloadOff + exec::kSoupHeaderSize + exec::OuchEnterOffsets::kClOrdId);
    t.price_offset = static_cast<uint16_t>(kOrderPayloadOff + exec::kSoupHeaderSize + exec::OuchEnterOffsets::kPriceTicks);
    t.qty_offset = static_cast<uint16_t>(kOrderPayloadOff + exec::kSoupHeaderSize + exec::OuchEnterOffsets::kQty);
    t.tcp_seq_offset = static_cast<uint16_t>(kTcpSeqOff);
    t.ip_csum_offset = static_cast<uint16_t>(kEthHdr + 10);
    t.flags = kHalTmplFlagTcpPatch;
    build_order_frame(spec, 0, 0, 0, 0, t.frame_bytes);
    return t;
}

// Hardware-equivalent patch (exactly what tx_template_patcher.sv computes).
// Returns the frame length (0 when the template is invalid).
[[nodiscard]] inline bool template_valid(const HalOrderTemplate& t) noexcept {
    if (t.frame_length < kHalTemplateMinFrame || t.frame_length > kTemplateFrameBytes) {
        return false;
    }
    return true;
}

inline std::size_t patch_order_template(const HalOrderTemplate& t, uint64_t clordid, int64_t price,
                                        uint32_t qty, uint32_t tcp_seq, uint8_t* out) noexcept {
    if (!template_valid(t)) {
        return 0;
    }
    const std::size_t len = t.frame_length;
    std::memcpy(out, t.frame_bytes, len);
    std::memset(out + len, 0, kTemplateFrameBytes - len);
    // Byte-lane patching, fixed priority (later wins on overlap; compiler rejects overlaps):
    //   clordid(8) -> price(8) -> qty(4) -> tcp seq(4) -> tcp csum(2)
    auto put = [&](uint32_t off, uint64_t v, uint32_t n) {
        for (uint32_t i = 0; i < n; ++i) {
            const uint32_t p = off + i;
            if (p < len) {
                out[p] = static_cast<uint8_t>(v >> (8U * (n - 1U - i)));
            }
        }
    };
    put(t.clordid_offset, clordid, 8);
    put(t.price_offset, static_cast<uint64_t>(price), 8);
    put(t.qty_offset, qty, 4);
    if ((t.flags & kHalTmplFlagTcpPatch) != 0) {
        const uint32_t seq_off = t.tcp_seq_offset;
        const uint32_t cs_off = seq_off + static_cast<uint32_t>(kTcpCsumRel);
        const uint32_t cs_start = seq_off - 4U;  // TCP header start (word-aligned origin)
        uint32_t base = 0;
        if (cs_off + 1U < kTemplateFrameBytes) {
            base = (static_cast<uint32_t>(t.frame_bytes[cs_off]) << 8) | t.frame_bytes[cs_off + 1U];
        }
        uint64_t s = (~base) & 0xFFFFU;
        s += csum_field_contrib(clordid, 8, t.clordid_offset - cs_start);
        s += csum_field_contrib(static_cast<uint64_t>(price), 8, t.price_offset - cs_start);
        s += csum_field_contrib(qty, 4, t.qty_offset - cs_start);
        s += csum_field_contrib(tcp_seq, 4, 4);
        const uint32_t csum = (~csum_fold(s)) & 0xFFFFU;
        put(seq_off, tcp_seq, 4);
        put(cs_off, csum, 2);
    }
    return len;
}

// Payload bytes after the TCP header (advance of the TCP sequence per order).
[[nodiscard]] constexpr uint32_t template_tcp_payload(const HalOrderTemplate& t) noexcept {
    return static_cast<uint32_t>(t.frame_length) - (static_cast<uint32_t>(t.tcp_seq_offset) + 16U);
}

}  // namespace llts::hal
