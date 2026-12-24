#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>

#include "llts/exec/fix_codec.hpp"
#include "llts/exec/fix_session.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/sim/exchange_simulator.hpp"

namespace llts::sim {

// FIX 4.4 venue for exchange-sim: a FIX acceptor session in front of the same price-time
// FIFO matching engine (ExchangeSimulator). The engine natively emits OUCH; this wrapper
// decodes those reports and re-encodes them as FIX ExecutionReport (35=8) /
// OrderCancelReject (35=9).
class FixVenueSimulator {
public:
    explicit FixVenueSimulator(uint32_t instrument_id = 1)
        : instrument_id_(instrument_id),
          engine_(std::make_unique<ExchangeSimulator>(instrument_id)),
          session_(exec::fix::FixSessionConfig{"VENUE", "LLTS", 1'000'000'000ULL, false}),
          ouch_parser_(std::make_unique<exec::SoupBinTcpStreamParser<>>()) {
        engine_->set_sinks([](const uint8_t*, std::size_t) {},
                           [this](const uint8_t* d, std::size_t n) { on_engine_exec(d, n); });
    }

    void set_transport(void* ctx, exec::WireSendFn fn) noexcept { session_.set_transport(ctx, fn); }
    void set_md_sink(ExchangeSimulator::MdSinkFn fn) {
        engine_->set_sinks(std::move(fn), [this](const uint8_t* d, std::size_t n) { on_engine_exec(d, n); });
    }

    [[nodiscard]] ExchangeSimulator& engine() noexcept { return *engine_; }
    [[nodiscard]] exec::fix::FixSession<>& session() noexcept { return session_; }

    // Bytes from the client's FIX initiator.
    void on_client_bytes(const uint8_t* data, std::size_t len, uint64_t now_ns) {
        now_ns_ = now_ns;
        session_.on_bytes(data, len, now_ns, [&](const exec::fix::FixMessageView& m) { on_app(m); });
    }

    void on_timer(uint64_t now_ns) noexcept { (void)session_.on_timer(now_ns); }

    [[nodiscard]] uint64_t orders_received() const noexcept { return orders_received_; }
    [[nodiscard]] uint64_t cancels_received() const noexcept { return cancels_received_; }
    [[nodiscard]] uint64_t replaces_received() const noexcept { return replaces_received_; }
    [[nodiscard]] uint64_t bad_requests() const noexcept { return bad_requests_; }

private:
    void on_app(const exec::fix::FixMessageView& m) {
        using namespace exec::fix;
        if (m.msg_type == msg_type::NewOrderSingle) {
            uint64_t clord = 0;
            uint64_t sym = 0;
            int64_t qty = 0;
            int64_t px = 0;
            uint64_t acct = 0;
            if (!m.get_u64(tag::ClOrdID, clord) || !m.get_u64(tag::Symbol, sym) || !m.get_i64(tag::OrderQty, qty) ||
                !m.get_price(tag::Price, px) || qty <= 0 || qty > 0xFFFFFFFF) {
                ++bad_requests_;
                return;
            }
            (void)m.get_u64(tag::Account, acct);
            ++orders_received_;
            const exec::OuchEnterOrder req{
                .client_order_id = clord,
                .side = static_cast<protocol::Side>(exec::fixmap::side_from_fix(m.get_char(tag::Side))),
                .qty = static_cast<uint32_t>(qty),
                .instrument_id = static_cast<uint32_t>(sym),
                .price_ticks = px,
                .tif = static_cast<exec::OuchTif>(exec::fixmap::tif_from_fix(m.get_char(tag::TimeInForce))),
                .order_type = exec::OuchOrderType::LIMIT,
                .stp_mode = exec::StpMode::CANCEL_NEWEST,
                .strategy_id = static_cast<uint8_t>(acct),
                .firm_id = ExchangeSimulator::kDefaultClientFirmId,
                .account_id = 1,
            };
            engine_->submit_enter(req, now_ns_, true);
        } else if (m.msg_type == msg_type::OrderCancelRequest) {
            uint64_t orig = 0;
            uint64_t sym = 0;
            if (!m.get_u64(tag::OrigClOrdID, orig) || !m.get_u64(tag::Symbol, sym)) {
                ++bad_requests_;
                return;
            }
            ++cancels_received_;
            engine_->submit_cancel(exec::OuchCancelOrder{orig, 0, static_cast<uint32_t>(sym)}, now_ns_, true);
        } else if (m.msg_type == msg_type::OrderCancelReplaceRequest) {
            // 35=G: the engine's native replace (OrderQty = new total quantity).
            uint64_t orig = 0;
            uint64_t clord = 0;
            uint64_t sym = 0;
            int64_t qty = 0;
            int64_t px = 0;
            if (!m.get_u64(tag::OrigClOrdID, orig) || !m.get_u64(tag::ClOrdID, clord) || !m.get_u64(tag::Symbol, sym) ||
                !m.get_i64(tag::OrderQty, qty) || !m.get_price(tag::Price, px) || qty <= 0 || qty > 0xFFFFFFFF) {
                ++bad_requests_;
                return;
            }
            ++replaces_received_;
            engine_->submit_replace(
                exec::OuchReplaceOrder{
                    .orig_client_order_id = orig,
                    .new_client_order_id = clord,
                    .qty = static_cast<uint32_t>(qty),
                    .price_ticks = px,
                    .tif = static_cast<exec::OuchTif>(exec::fixmap::tif_from_fix(m.get_char(tag::TimeInForce))),
                    .instrument_id = static_cast<uint32_t>(sym),
                },
                now_ns_, true);
        } else {
            ++bad_requests_;
        }
    }

    void on_engine_exec(const uint8_t* data, std::size_t len) {
        (void)ouch_parser_->feed(data, len, [&](exec::SoupPacketType t, const uint8_t* p, std::size_t plen) {
            if (t != exec::SoupPacketType::SEQUENCED_DATA) {
                return;
            }
            exec::OuchOutboundDecoded d{};
            if (exec::OuchCodec::decode_outbound(p, plen, d) != exec::OuchDecodeStatus::OK) {
                return;
            }
            send_fix_report(d);
        });
    }

    void send_fix_report(const exec::OuchOutboundDecoded& d) {
        using namespace exec::fix;
        const uint64_t now = now_ns_;
        switch (d.type) {
            case exec::OuchOutboundType::ACCEPTED: {
                const auto& a = d.accepted;
                (void)session_.send_app(msg_type::ExecutionReport, now, [&](FixWriter& w) noexcept {
                    w.add_u64(tag::OrderID, a.exchange_order_ref);
                    w.add_u64(tag::ClOrdID, a.client_order_id);
                    w.add_u64(tag::ExecID, 0);
                    w.add_char(tag::ExecType, '0');
                    w.add_char(tag::OrdStatus, '0');
                    w.add_u64(tag::Symbol, a.instrument_id);
                    w.add_char(tag::Side, exec::fixmap::side_to_fix(static_cast<uint8_t>(a.side)));
                    w.add_price(tag::Price, a.price_ticks);
                    w.add_u64(tag::LeavesQty, a.qty);
                    w.add_u64(tag::CumQty, 0);
                });
                break;
            }
            case exec::OuchOutboundType::EXECUTED: {
                const auto& e = d.executed;
                (void)session_.send_app(msg_type::ExecutionReport, now, [&](FixWriter& w) noexcept {
                    w.add_u64(tag::ClOrdID, e.client_order_id);
                    w.add_u64(tag::ExecID, e.exec_id);
                    w.add_char(tag::ExecType, 'F');
                    w.add_char(tag::OrdStatus, e.leaves_qty == 0 ? '2' : '1');
                    w.add_u64(tag::Symbol, e.instrument_id);
                    w.add_u64(tag::LastQty, e.exec_qty);
                    w.add_price(tag::LastPx, e.exec_price_ticks);
                    w.add_u64(tag::LeavesQty, e.leaves_qty);
                });
                break;
            }
            case exec::OuchOutboundType::CANCELED: {
                const auto& c = d.canceled;
                (void)session_.send_app(msg_type::ExecutionReport, now, [&](FixWriter& w) noexcept {
                    w.add_u64(tag::ClOrdID, c.client_order_id | 0x8000'0000'0000'0000ULL);
                    w.add_u64(tag::OrigClOrdID, c.client_order_id);
                    w.add_u64(tag::ExecID, 0);
                    w.add_char(tag::ExecType, '4');
                    w.add_char(tag::OrdStatus, '4');
                    w.add_u64(tag::Symbol, c.instrument_id);
                    w.add_u64(tag::LastQty, c.canceled_qty);
                    w.add_u64(tag::LeavesQty, 0);
                });
                break;
            }
            case exec::OuchOutboundType::REJECTED: {
                const auto& r = d.rejected;
                const bool cxl = r.orig_msg_type == static_cast<uint8_t>(exec::OuchInboundType::CANCEL_ORDER);
                const bool rpl = r.orig_msg_type == static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER);
                if (cxl || rpl) {
                    (void)session_.send_app(msg_type::OrderCancelReject, now, [&](FixWriter& w) noexcept {
                        w.add_u64(tag::OrigClOrdID, r.client_order_id);
                        w.add_u64(tag::ClOrdID, r.client_order_id | 0x8000'0000'0000'0000ULL);
                        w.add_char(tag::OrdStatus, '8');
                        w.add_char(tag::CxlRejResponseTo, rpl ? '2' : '1');
                        w.add_u64(tag::CxlRejReason, exec::fixmap::cancel_reject_to_fix(r.reason));
                    });
                } else {
                    (void)session_.send_app(msg_type::ExecutionReport, now, [&](FixWriter& w) noexcept {
                        w.add_u64(tag::ClOrdID, r.client_order_id);
                        w.add_u64(tag::ExecID, 0);
                        w.add_char(tag::ExecType, '8');
                        w.add_char(tag::OrdStatus, '8');
                        w.add_u64(tag::Symbol, r.instrument_id);
                        w.add_u64(tag::LeavesQty, 0);
                        w.add_u64(tag::OrdRejReason, exec::fixmap::order_reject_to_fix(r.reason));
                    });
                }
                break;
            }
            case exec::OuchOutboundType::REPLACED: {
                const auto& p = d.replaced;
                (void)session_.send_app(msg_type::ExecutionReport, now, [&](FixWriter& w) noexcept {
                    w.add_u64(tag::OrderID, p.exchange_order_ref);
                    w.add_u64(tag::ClOrdID, p.new_client_order_id);
                    w.add_u64(tag::OrigClOrdID, p.orig_client_order_id);
                    w.add_u64(tag::ExecID, 0);
                    w.add_char(tag::ExecType, '5');
                    w.add_char(tag::OrdStatus, '5');
                    w.add_u64(tag::Symbol, instrument_id_);
                    w.add_price(tag::Price, p.price_ticks);
                    w.add_u64(tag::OrderQty, p.qty);
                    w.add_u64(tag::LeavesQty, p.leaves_qty);
                });
                break;
            }
        }
    }

    uint32_t instrument_id_{1};
    std::unique_ptr<ExchangeSimulator> engine_;
    exec::fix::FixSession<> session_;
    std::unique_ptr<exec::SoupBinTcpStreamParser<>> ouch_parser_;
    uint64_t now_ns_{0};
    uint64_t orders_received_{0};
    uint64_t cancels_received_{0};
    uint64_t replaces_received_{0};
    uint64_t bad_requests_{0};
};

}  // namespace llts::sim
