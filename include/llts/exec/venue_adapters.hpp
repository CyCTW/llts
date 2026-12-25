#pragma once

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>

#include "llts/common/platform.hpp"
#include "llts/exec/fix_codec.hpp"
#include "llts/exec/fix_session.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/exec/session_relogin.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::exec {

// Venue adapters translate at the edge (canonical in the core):
//   OrderIntent (canonical, 64B)   -> venue wire bytes (OUCH over SoupBinTCP, or FIX 4.4)
//   venue wire bytes               -> ExecutionReport (canonical, 64B)
//
// exec_id is namespaced by venue (top 8 bits) so fills from different venues can never
// collide in the core's exec_id de-duplication table.
//
// REPLACE (RSK-10, Group C): OrderIntent{action=REPLACE, orig_client_order_id, client_order_id =
// the successor, price, qty = new TOTAL quantity} -> OUCH ReplaceOrder / FIX 35=G. The venue's
// answer becomes one canonical report keyed by the ORIGINAL id:
//   REPLACED         client_order_id = original, exec_id = successor id (not a fill id, never
//                    de-duplicated), last_price_ticks = new price, last_qty = new total qty,
//                    leaves_qty = successor leaves;
//   CANCEL_REJECTED  the replace was refused (OUCH Rejected with orig type 'U', FIX 35=9 with
//                    CxlRejResponseTo=2), exactly like a refused cancel. The core knows which
//                    change was pending and passes a refused replace on to the strategy with the
//                    successor id in exec_id (0 = a refused cancel).

using WireSendFn = void (*)(void* ctx, const char* data, std::size_t len);

[[nodiscard]] inline constexpr uint64_t venue_exec_id(uint8_t venue_id, uint64_t raw) noexcept {
    return (static_cast<uint64_t>(venue_id) << 56) | (raw & 0x00FF'FFFF'FFFF'FFFFULL);
}

inline protocol::ExecutionReport make_exec_report(uint64_t clord, uint64_t exec_id, protocol::ExecType et,
                                                  protocol::OrderStatus os, int64_t px, int32_t last_qty,
                                                  int32_t leaves, uint32_t instrument, uint8_t side,
                                                  uint64_t now_ns, uint16_t venue_src) noexcept {
    protocol::ExecutionReport r{};
    r.header = protocol::make_header<protocol::ExecutionReport>(0, now_ns, venue_src);
    r.client_order_id = clord;
    r.exec_id = exec_id;
    r.last_price_ticks = px;
    r.last_qty = last_qty;
    r.leaves_qty = leaves;
    r.instrument_id = instrument;
    r.exec_type = static_cast<uint8_t>(et);
    r.order_status = static_cast<uint8_t>(os);
    r.side = side;
    return r;
}

// Why a venue refused, in our terms. RejectReason also has reasons only this system can have (KILL_SWITCH,
// TRADING_LOCKED, ...), and the core and the strategies act on them: a venue must not be able to say those.
// NO_ROUTE: refused, no reason we know.
[[nodiscard]] constexpr protocol::RejectReason venue_reason(protocol::RejectReason r) noexcept {
    switch (r) {
        case protocol::RejectReason::RISK_LIMIT:
        case protocol::RejectReason::INVALID_PRICE:
        case protocol::RejectReason::INVALID_QTY:
        case protocol::RejectReason::UNKNOWN_ORDER:
        case protocol::RejectReason::DUPLICATE_ORDER:
        case protocol::RejectReason::SELF_TRADE:
        case protocol::RejectReason::THROTTLED:
            return r;
        default:
            return protocol::RejectReason::NO_ROUTE;
    }
}

// ---------------------------------------------------------------------------------------------
// OUCH 4.2-style binary venue over SoupBinTCP
// ---------------------------------------------------------------------------------------------
class OuchVenueAdapter {
public:
    explicit OuchVenueAdapter(uint8_t venue_id = 0) : venue_id_(venue_id), parser_(std::make_unique<SoupBinTcpStreamParser<>>()) {}

    void set_transport(void* ctx, WireSendFn fn) noexcept {
        ctx_ = ctx;
        fn_ = fn;
    }

    void on_connect() noexcept {
        parser_->reset();
        logged_in_ = false;
        down_ = SessionDown::NONE;
    }

    // Firm / account / STP mode stamped on every ENTER (TradingPipeline: PipelineConfig).
    void set_order_defaults(uint32_t firm_id, uint64_t account_id, StpMode stp) noexcept {
        firm_id_ = firm_id;
        account_id_ = account_id;
        stp_mode_ = stp;
    }

    void logon(uint64_t /*now_ns*/) noexcept {
        SoupLoginRequest req{};
        std::memcpy(req.username.data(), "LLTS01", 6);
        std::memcpy(req.password.data(), "secret0000", 10);
        uint8_t frame[64];
        const std::size_t n = SoupBinTcpCodec::encode_login_request(req, frame, sizeof(frame));
        send(frame, n);
    }

    bool send_new(const protocol::OrderIntent& in, uint64_t /*now_ns*/) noexcept {
        const OuchEnterOrder m{
            .client_order_id = in.client_order_id,
            .side = static_cast<protocol::Side>(in.side),
            .qty = static_cast<uint32_t>(in.qty),
            .instrument_id = in.instrument_id,
            .price_ticks = in.price_ticks,
            .tif = static_cast<OuchTif>(in.tif),
            .order_type = OuchOrderType::LIMIT,
            .stp_mode = stp_mode_,
            .strategy_id = in.strategy_id,
            .firm_id = firm_id_,
            .account_id = account_id_,
        };
        uint8_t payload[kOuchEnterOrderSize];
        const std::size_t plen = OuchCodec::encode_enter(m, payload, sizeof(payload));
        uint8_t frame[kSoupHeaderSize + kOuchEnterOrderSize];
        const std::size_t flen = OuchCodec::frame_inbound(payload, plen, frame, sizeof(frame));
        return send(frame, flen);
    }

    bool send_replace(const protocol::OrderIntent& in, uint64_t /*now_ns*/) noexcept {
        const OuchReplaceOrder m{
            .orig_client_order_id = in.orig_client_order_id,
            .new_client_order_id = in.client_order_id,
            .qty = static_cast<uint32_t>(in.qty),
            .price_ticks = in.price_ticks,
            .tif = static_cast<OuchTif>(in.tif),
            .instrument_id = in.instrument_id,
        };
        uint8_t payload[kOuchReplaceOrderSize];
        const std::size_t plen = OuchCodec::encode_replace(m, payload, sizeof(payload));
        uint8_t frame[kSoupHeaderSize + kOuchReplaceOrderSize];
        const std::size_t flen = OuchCodec::frame_inbound(payload, plen, frame, sizeof(frame));
        return send(frame, flen);
    }

    bool send_cancel(uint64_t clord, uint32_t instrument, uint64_t /*now_ns*/) noexcept {
        const OuchCancelOrder c{clord, 0, instrument};
        uint8_t payload[kOuchCancelOrderSize];
        const std::size_t plen = OuchCodec::encode_cancel(c, payload, sizeof(payload));
        uint8_t frame[kSoupHeaderSize + kOuchCancelOrderSize];
        const std::size_t flen = OuchCodec::frame_inbound(payload, plen, frame, sizeof(frame));
        return send(frame, flen);
    }

    void heartbeat(uint64_t /*now_ns*/) noexcept {
        uint8_t hb[kSoupHeaderSize];
        const std::size_t n = SoupBinTcpCodec::encode_heartbeat(false, hb, sizeof(hb));
        send(hb, n);
    }

    // Nothing arrived for too long (SilenceTimer): the session is over, as if the venue had ended it.
    void peer_silent() noexcept {
        logged_in_ = false;
        down_ = SessionDown::PEER_SILENT;
    }

    // on_exec(const protocol::ExecutionReport&)
    template <typename OnExec>
    void on_bytes(const uint8_t* data, std::size_t len, uint64_t now_ns, OnExec&& on_exec) noexcept {
        (void)parser_->feed(data, len, [&](SoupPacketType t, const uint8_t* p, std::size_t plen) noexcept {
            if (t == SoupPacketType::LOGIN_ACCEPTED) {
                logged_in_ = true;
                down_ = SessionDown::NONE;
                return;
            }
            if (t == SoupPacketType::END_OF_SESSION || t == SoupPacketType::LOGIN_REJECTED) {
                logged_in_ = false;
                down_ = t == SoupPacketType::LOGIN_REJECTED ? SessionDown::REJECTED : SessionDown::PEER_LOGOUT;
                return;
            }
            if (t != SoupPacketType::SEQUENCED_DATA) {
                return;
            }
            OuchOutboundDecoded d{};
            if (OuchCodec::decode_outbound(p, plen, d) != OuchDecodeStatus::OK) {
                ++decode_errors_;
                return;
            }
            protocol::ExecutionReport r{};
            if (translate(d, now_ns, r)) {
                on_exec(r);
            }
        });
    }

    [[nodiscard]] bool logged_in() const noexcept { return logged_in_; }
    [[nodiscard]] SessionDown down_reason() const noexcept { return down_; }
    [[nodiscard]] bool gap_open() const noexcept { return false; }
    [[nodiscard]] uint64_t breaks() const noexcept { return 0; }  // nothing is ever resent, either way
    [[nodiscard]] uint64_t decode_errors() const noexcept { return decode_errors_; }

    [[nodiscard]] bool translate(const OuchOutboundDecoded& d, uint64_t now_ns,
                                 protocol::ExecutionReport& r) const noexcept {
        const auto src = static_cast<uint16_t>(venue_id_);
        switch (d.type) {
            case OuchOutboundType::ACCEPTED:
                r = make_exec_report(d.accepted.client_order_id, 0, protocol::ExecType::NEW_ACK,
                                     protocol::OrderStatus::WORKING, d.accepted.price_ticks, 0,
                                     static_cast<int32_t>(d.accepted.qty), d.accepted.instrument_id,
                                     static_cast<uint8_t>(d.accepted.side), now_ns, src);
                return true;
            case OuchOutboundType::EXECUTED: {
                const bool full = d.executed.leaves_qty == 0;
                r = make_exec_report(d.executed.client_order_id, venue_exec_id(venue_id_, d.executed.exec_id),
                                     full ? protocol::ExecType::FILL : protocol::ExecType::PARTIAL_FILL,
                                     full ? protocol::OrderStatus::FILLED : protocol::OrderStatus::PARTIALLY_FILLED,
                                     d.executed.exec_price_ticks, static_cast<int32_t>(d.executed.exec_qty),
                                     static_cast<int32_t>(d.executed.leaves_qty), d.executed.instrument_id, 0,
                                     now_ns, src);
                return true;
            }
            case OuchOutboundType::CANCELED:
                r = make_exec_report(d.canceled.client_order_id, 0, protocol::ExecType::CANCELED,
                                     protocol::OrderStatus::CANCELED, 0, static_cast<int32_t>(d.canceled.canceled_qty),
                                     static_cast<int32_t>(d.canceled.leaves_qty), d.canceled.instrument_id, 0,
                                     now_ns, src);
                return true;
            case OuchOutboundType::REJECTED: {
                const bool cxl = d.rejected.orig_msg_type == static_cast<uint8_t>(OuchInboundType::CANCEL_ORDER) ||
                                 d.rejected.orig_msg_type == static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER);
                r = make_exec_report(d.rejected.client_order_id, 0,
                                     cxl ? protocol::ExecType::CANCEL_REJECTED : protocol::ExecType::REJECTED,
                                     cxl ? protocol::OrderStatus::NONE : protocol::OrderStatus::REJECTED, 0, 0, 0,
                                     d.rejected.instrument_id, 0, now_ns, src);
                r.reject_reason = static_cast<uint8_t>(venue_reason(d.rejected.reason));
                return true;
            }
            case OuchOutboundType::REPLACED:
                r = make_exec_report(d.replaced.orig_client_order_id, d.replaced.new_client_order_id,
                                     protocol::ExecType::REPLACED, protocol::OrderStatus::WORKING,
                                     d.replaced.price_ticks, static_cast<int32_t>(d.replaced.qty),
                                     static_cast<int32_t>(d.replaced.leaves_qty), 0, 0, now_ns, src);
                return true;
        }
        return false;
    }

private:
    bool send(const void* p, std::size_t n) noexcept {
        if (fn_ == nullptr || n == 0) {
            return false;
        }
        fn_(ctx_, static_cast<const char*>(p), n);
        return true;
    }

    uint8_t venue_id_{0};
    uint32_t firm_id_{1};
    uint64_t account_id_{1};
    StpMode stp_mode_{StpMode::CANCEL_NEWEST};
    void* ctx_{nullptr};
    WireSendFn fn_{nullptr};
    std::unique_ptr<SoupBinTcpStreamParser<>> parser_;
    bool logged_in_{false};
    SessionDown down_{SessionDown::NONE};
    uint64_t decode_errors_{0};
};

// ---------------------------------------------------------------------------------------------
// FIX 4.4 venue (initiator side)
// ---------------------------------------------------------------------------------------------
namespace fixmap {

[[nodiscard]] inline char side_to_fix(uint8_t s) noexcept {
    return s == static_cast<uint8_t>(protocol::Side::SELL) ? '2' : '1';
}
[[nodiscard]] inline uint8_t side_from_fix(char c) noexcept {
    return static_cast<uint8_t>(c == '2' ? protocol::Side::SELL : (c == '1' ? protocol::Side::BUY : protocol::Side::NONE));
}
[[nodiscard]] inline char tif_to_fix(uint8_t tif) noexcept {
    switch (static_cast<protocol::TimeInForce>(tif)) {
        case protocol::TimeInForce::IOC:
            return '3';
        case protocol::TimeInForce::FOK:
            return '4';
        case protocol::TimeInForce::GTC:
            return '1';
        case protocol::TimeInForce::DAY:
            break;
    }
    return '0';
}
[[nodiscard]] inline uint8_t tif_from_fix(char c) noexcept {
    switch (c) {
        case '3':
            return static_cast<uint8_t>(protocol::TimeInForce::IOC);
        case '4':
            return static_cast<uint8_t>(protocol::TimeInForce::FOK);
        case '1':
            return static_cast<uint8_t>(protocol::TimeInForce::GTC);
        default:
            return static_cast<uint8_t>(protocol::TimeInForce::DAY);
    }
}

// OrdRejReason (103) and CxlRejReason (102), FIX 4.4. Their numbers have nothing to do with ours. A value
// without an equivalent, or not in the standard, is NO_ROUTE / 99 (other).
[[nodiscard]] constexpr protocol::RejectReason order_reject_from_fix(int64_t code) noexcept {
    switch (code) {
        case 3:  // order exceeds limit
            return protocol::RejectReason::RISK_LIMIT;
        case 5:  // unknown order
            return protocol::RejectReason::UNKNOWN_ORDER;
        case 6:  // duplicate order (7, duplicate of a verbally communicated order, refuses this one)
            return protocol::RejectReason::DUPLICATE_ORDER;
        case 13:  // incorrect quantity
            return protocol::RejectReason::INVALID_QTY;
        default:
            return protocol::RejectReason::NO_ROUTE;
    }
}
[[nodiscard]] constexpr uint64_t order_reject_to_fix(protocol::RejectReason r) noexcept {
    switch (r) {
        case protocol::RejectReason::RISK_LIMIT:
            return 3;
        case protocol::RejectReason::UNKNOWN_ORDER:
            return 5;
        case protocol::RejectReason::DUPLICATE_ORDER:
            return 6;
        case protocol::RejectReason::INVALID_QTY:
            return 13;
        default:
            return 99;
    }
}
[[nodiscard]] constexpr protocol::RejectReason cancel_reject_from_fix(int64_t code) noexcept {
    switch (code) {
        case 0:  // too late to cancel
        case 1:  // unknown order
            return protocol::RejectReason::UNKNOWN_ORDER;
        case 6:  // duplicate ClOrdID
            return protocol::RejectReason::DUPLICATE_ORDER;
        default:
            return protocol::RejectReason::NO_ROUTE;
    }
}
[[nodiscard]] constexpr uint64_t cancel_reject_to_fix(protocol::RejectReason r) noexcept {
    switch (r) {
        case protocol::RejectReason::UNKNOWN_ORDER:
            return 1;
        case protocol::RejectReason::DUPLICATE_ORDER:
            return 6;
        default:
            return 99;
    }
}

}  // namespace fixmap

class FixVenueAdapter {
public:
    // Whatever the venue asks for again, an order, replace or cancel that was sent is never sent a second
    // time: the venue may have lost what it did with the first one (it restarted), and by now the price is
    // old. The numbers are closed with GapFill, and breaks() asks for a reconciliation, which finds what
    // is really there.
    explicit FixVenueAdapter(uint8_t venue_id = 1, fix::FixSessionConfig cfg = {})
        : venue_id_(venue_id), session_(orders_only_once(cfg)) {}

    void set_transport(void* ctx, WireSendFn fn) noexcept { session_.set_transport(ctx, fn); }
    void set_persist(fix::FixSeqPersist* p) noexcept { session_.set_persist(p); }
    [[nodiscard]] fix::FixSession<>& session() noexcept { return session_; }

    void on_connect() noexcept { session_.on_connect(); }
    void logon(uint64_t now_ns, bool reset = false) noexcept { session_.logon(now_ns, reset); }
    [[nodiscard]] bool logged_in() const noexcept { return session_.active(); }
    [[nodiscard]] SessionDown down_reason() const noexcept { return session_.down_reason(); }
    // Messages of the venue are missing and have been asked for again.
    [[nodiscard]] bool gap_open() const noexcept { return session_.resend_pending(); }
    [[nodiscard]] uint64_t breaks() const noexcept { return session_.breaks(); }

    bool send_new(const protocol::OrderIntent& in, uint64_t now_ns) noexcept {
        return session_.send_app(fix::msg_type::NewOrderSingle, now_ns, [&](fix::FixWriter& w) noexcept {
            w.add_u64(fix::tag::ClOrdID, in.client_order_id);
            w.add_u64(fix::tag::Symbol, in.instrument_id);
            w.add_char(fix::tag::Side, fixmap::side_to_fix(in.side));
            w.add_i64(fix::tag::OrderQty, in.qty);
            w.add_char(fix::tag::OrdType, '2');
            w.add_price(fix::tag::Price, in.price_ticks);
            w.add_char(fix::tag::TimeInForce, fixmap::tif_to_fix(in.tif));
            w.add_u64(fix::tag::Account, in.strategy_id);
            w.add_u64(fix::tag::TransactTime, now_ns);
        });
    }

    // 35=G OrderCancelReplaceRequest: ClOrdID = successor, OrigClOrdID = original, OrderQty = new
    // total quantity.
    bool send_replace(const protocol::OrderIntent& in, uint64_t now_ns) noexcept {
        return session_.send_app(fix::msg_type::OrderCancelReplaceRequest, now_ns, [&](fix::FixWriter& w) noexcept {
            w.add_u64(fix::tag::OrigClOrdID, in.orig_client_order_id);
            w.add_u64(fix::tag::ClOrdID, in.client_order_id);
            w.add_u64(fix::tag::Symbol, in.instrument_id);
            w.add_char(fix::tag::Side, fixmap::side_to_fix(in.side));
            w.add_i64(fix::tag::OrderQty, in.qty);
            w.add_char(fix::tag::OrdType, '2');
            w.add_price(fix::tag::Price, in.price_ticks);
            w.add_char(fix::tag::TimeInForce, fixmap::tif_to_fix(in.tif));
            w.add_u64(fix::tag::TransactTime, now_ns);
        });
    }

    bool send_cancel(uint64_t clord, uint32_t instrument, uint64_t now_ns) noexcept {
        return session_.send_app(fix::msg_type::OrderCancelRequest, now_ns, [&](fix::FixWriter& w) noexcept {
            w.add_u64(fix::tag::OrigClOrdID, clord);
            w.add_u64(fix::tag::ClOrdID, clord | 0x8000'0000'0000'0000ULL);
            w.add_u64(fix::tag::Symbol, instrument);
            w.add_u64(fix::tag::TransactTime, now_ns);
        });
    }

    void heartbeat(uint64_t now_ns) noexcept { (void)session_.on_timer(now_ns); }

    template <typename OnExec>
    void on_bytes(const uint8_t* data, std::size_t len, uint64_t now_ns, OnExec&& on_exec) noexcept {
        session_.on_bytes(data, len, now_ns, [&](const fix::FixMessageView& m) noexcept {
            protocol::ExecutionReport r{};
            if (translate(m, now_ns, r)) {
                on_exec(r);
            } else {
                ++decode_errors_;
            }
        });
    }

    [[nodiscard]] uint64_t decode_errors() const noexcept { return decode_errors_; }

    [[nodiscard]] bool translate(const fix::FixMessageView& m, uint64_t now_ns,
                                 protocol::ExecutionReport& r) const noexcept {
        const auto src = static_cast<uint16_t>(venue_id_);
        if (m.msg_type == fix::msg_type::OrderCancelReject) {
            uint64_t orig = 0;
            if (!m.get_u64(fix::tag::OrigClOrdID, orig)) {
                return false;
            }
            r = make_exec_report(orig, 0, protocol::ExecType::CANCEL_REJECTED, protocol::OrderStatus::NONE, 0, 0, 0,
                                 0, 0, now_ns, src);
            int64_t reason = 0;
            r.reject_reason = static_cast<uint8_t>(m.get_i64(fix::tag::CxlRejReason, reason)
                                                       ? fixmap::cancel_reject_from_fix(reason)
                                                       : protocol::RejectReason::NO_ROUTE);
            return true;
        }
        if (m.msg_type != fix::msg_type::ExecutionReport) {
            return false;
        }
        const char et = m.get_char(fix::tag::ExecType);
        uint64_t clord = 0;
        uint64_t instrument = 0;
        int64_t leaves = 0;
        if (!m.get_u64(fix::tag::ClOrdID, clord) || !m.get_u64(fix::tag::Symbol, instrument) ||
            !m.get_i64(fix::tag::LeavesQty, leaves)) {
            return false;
        }
        const uint64_t new_clord = clord;
        if (et == '4' || et == '5') {
            uint64_t orig = 0;
            if (m.get_u64(fix::tag::OrigClOrdID, orig)) {
                clord = orig;
            }
        }
        const uint8_t side = fixmap::side_from_fix(m.get_char(fix::tag::Side));
        switch (et) {
            case '0': {
                int64_t px = 0;
                (void)m.get_price(fix::tag::Price, px);
                r = make_exec_report(clord, 0, protocol::ExecType::NEW_ACK, protocol::OrderStatus::WORKING, px, 0,
                                     static_cast<int32_t>(leaves), static_cast<uint32_t>(instrument), side, now_ns, src);
                return true;
            }
            case 'F': {
                uint64_t exec_id = 0;
                int64_t last_qty = 0;
                int64_t last_px = 0;
                if (!m.get_u64(fix::tag::ExecID, exec_id) || !m.get_i64(fix::tag::LastQty, last_qty) ||
                    !m.get_price(fix::tag::LastPx, last_px)) {
                    return false;
                }
                const bool full = leaves == 0;
                r = make_exec_report(clord, venue_exec_id(venue_id_, exec_id),
                                     full ? protocol::ExecType::FILL : protocol::ExecType::PARTIAL_FILL,
                                     full ? protocol::OrderStatus::FILLED : protocol::OrderStatus::PARTIALLY_FILLED,
                                     last_px, static_cast<int32_t>(last_qty), static_cast<int32_t>(leaves),
                                     static_cast<uint32_t>(instrument), side, now_ns, src);
                return true;
            }
            case '4': {
                int64_t cxl_qty = 0;
                (void)m.get_i64(fix::tag::LastQty, cxl_qty);
                r = make_exec_report(clord, 0, protocol::ExecType::CANCELED, protocol::OrderStatus::CANCELED, 0,
                                     static_cast<int32_t>(cxl_qty), static_cast<int32_t>(leaves),
                                     static_cast<uint32_t>(instrument), side, now_ns, src);
                return true;
            }
            case '5': {
                int64_t px = 0;
                int64_t qty = 0;
                (void)m.get_price(fix::tag::Price, px);
                (void)m.get_i64(fix::tag::OrderQty, qty);
                r = make_exec_report(clord, new_clord, protocol::ExecType::REPLACED, protocol::OrderStatus::WORKING, px,
                                     static_cast<int32_t>(qty), static_cast<int32_t>(leaves),
                                     static_cast<uint32_t>(instrument), side, now_ns, src);
                return true;
            }
            case '8': {
                int64_t reason = 0;
                r = make_exec_report(clord, 0, protocol::ExecType::REJECTED, protocol::OrderStatus::REJECTED, 0, 0, 0,
                                     static_cast<uint32_t>(instrument), side, now_ns, src);
                r.reject_reason = static_cast<uint8_t>(m.get_i64(fix::tag::OrdRejReason, reason)
                                                           ? fixmap::order_reject_from_fix(reason)
                                                           : protocol::RejectReason::NO_ROUTE);
                return true;
            }
            default:
                return false;
        }
    }

private:
    [[nodiscard]] static fix::FixSessionConfig orders_only_once(fix::FixSessionConfig cfg) noexcept {
        cfg.resend_app = false;
        return cfg;
    }

    uint8_t venue_id_{1};
    fix::FixSession<> session_;
    uint64_t decode_errors_{0};
};

}  // namespace llts::exec
