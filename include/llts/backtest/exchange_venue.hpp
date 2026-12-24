#pragma once

// Phase 6: full-visibility venue. The exogenous order-flow tape is replayed through the real
// Phase 1 ExchangeSimulator together with our (latency-delayed) orders, so our orders DO have
// market impact: they sit in the true FIFO, aggressors trade against them, and our aggressive
// orders consume real liquidity. At zero latency this must reproduce the Phase 1 closed loop
// bit-for-bit (tests/test_phase6_backtest.cpp).

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "llts/backtest/market_recording.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/sim/exchange_simulator.hpp"

namespace llts::backtest {

struct ExchangeVenueConfig {
    uint8_t strategy_id{1};
};

class ExchangeVenue {
public:
    ExchangeVenue() : ex_(1), public_book_(std::make_unique<PublicBook>()) {}

    void reset(const MarketRecording& rec, const ExchangeVenueConfig& cfg) {
        rec_ = &rec;
        cfg_ = cfg;
        next_op_ = 0;
        ex_.reset(rec.instrument_id);
        public_book_->clear(rec.instrument_id, 1);
        fills_.clear();
        tap_ = ExecFillTap{};
        md_seen_ = 0;
        ex_.set_sinks([this](const uint8_t* d, std::size_t n) { on_md(d, n); },
                      [this](const uint8_t* d, std::size_t n) { on_exec(d, n); });
    }

    [[nodiscard]] bool has_market_event() const noexcept { return rec_ != nullptr && next_op_ < rec_->tape.size(); }
    [[nodiscard]] uint64_t next_market_ts() const noexcept { return rec_->tape[next_op_].ts_ns; }
    [[nodiscard]] int64_t mid_x2() const noexcept {
        const auto t = public_book_->top_of_book();
        return t.has_both() ? t.bid_price + t.ask_price : 0;
    }
    // The public book had no room for an order: mids and mark-to-market of this run are not reliable.
    [[nodiscard]] bool book_incomplete() const noexcept { return public_book_->incomplete(); }
    [[nodiscard]] uint64_t md_datagrams() const noexcept { return md_seen_; }

    template <typename Sink>
    void process_market_event(Sink& sink) {
        const FlowOp& op = rec_->tape[next_op_++];
        run_op(op.ts_ns, sink, [&] { apply_flow_op(ex_, op, rec_->instrument_id); });
    }

    template <typename Sink>
    void process_client_frame(uint64_t ts, const uint8_t* frame, std::size_t len, Sink& sink) {
        tap_.begin_client_op(frame, len);
        run_op(ts, sink, [&] { (void)ex_.on_client_wire_bytes(frame, len, ts); });
        tap_.end_client_op();
    }

private:
    using PublicBook = md::L3OrderBook<>;

    struct SinkVTable {
        void* sink{nullptr};
        void (*md)(void*, uint64_t, const uint8_t*, std::size_t){nullptr};
        void (*exec)(void*, uint64_t, const uint8_t*, std::size_t){nullptr};
        void (*fill)(void*, const FillRecord&){nullptr};
        void (*mid)(void*, uint64_t, int64_t){nullptr};
    };

    template <typename Sink, typename Fn>
    void run_op(uint64_t ts, Sink& sink, Fn&& fn) {
        ts_ = ts;
        vt_.sink = &sink;
        vt_.md = [](void* s, uint64_t t, const uint8_t* d, std::size_t n) { static_cast<Sink*>(s)->emit_md(t, d, n); };
        vt_.exec = [](void* s, uint64_t t, const uint8_t* d, std::size_t n) {
            static_cast<Sink*>(s)->emit_exec(t, d, n);
        };
        vt_.fill = [](void* s, const FillRecord& f) { static_cast<Sink*>(s)->on_fill(f); };
        vt_.mid = [](void* s, uint64_t t, int64_t m) { static_cast<Sink*>(s)->on_mid(t, m); };
        const int64_t before = mid_x2();
        fn();
        const int64_t after = mid_x2();
        if (after != before) {
            vt_.mid(vt_.sink, ts_, after);
        }
        vt_.sink = nullptr;
    }

    void on_md(const uint8_t* d, std::size_t n) {
        ++md_seen_;
        (void)md::MoldUdp64Decoder::decode_itch_packet(d, n, ts_, 1, [&](uint64_t, uint16_t, const md::ItchDecoded& m) noexcept {
            apply_public(m);
        });
        if (vt_.sink != nullptr) {
            vt_.md(vt_.sink, ts_, d, n);
        }
    }

    void on_exec(const uint8_t* d, std::size_t n) {
        fills_.clear();
        tap_.on_exec_frame(ts_, d, n, cfg_.strategy_id, fills_);
        if (vt_.sink != nullptr) {
            vt_.exec(vt_.sink, ts_, d, n);
            for (const auto& f : fills_) {
                vt_.fill(vt_.sink, f);
            }
        }
    }

    void apply_public(const md::ItchDecoded& m) noexcept {
        switch (m.type) {
            case md::ItchMsgType::ADD_ORDER:
                (void)public_book_->add_order(m.add_order.order_ref, m.add_order.side, m.add_order.price_ticks,
                                              static_cast<int64_t>(m.add_order.shares));
                break;
            case md::ItchMsgType::ORDER_EXECUTED:
                (void)public_book_->execute_order(m.order_executed.order_ref,
                                                  static_cast<int64_t>(m.order_executed.executed_shares));
                break;
            case md::ItchMsgType::ORDER_CANCEL:
                (void)public_book_->reduce_order(m.order_cancel.order_ref,
                                                 static_cast<int64_t>(m.order_cancel.canceled_shares));
                break;
            case md::ItchMsgType::ORDER_DELETE:
                (void)public_book_->delete_order(m.order_delete.order_ref);
                break;
            case md::ItchMsgType::ORDER_REPLACE:
                (void)public_book_->replace_order(m.order_replace.orig_order_ref, m.order_replace.new_order_ref,
                                                  m.order_replace.price_ticks,
                                                  static_cast<int64_t>(m.order_replace.shares));
                break;
            default:
                break;
        }
    }

    const MarketRecording* rec_{nullptr};
    ExchangeVenueConfig cfg_{};
    std::size_t next_op_{0};
    uint64_t ts_{0};
    sim::ExchangeSimulator ex_;
    std::unique_ptr<PublicBook> public_book_;
    ExecFillTap tap_{};
    std::vector<FillRecord> fills_;
    SinkVTable vt_{};
    uint64_t md_seen_{0};
};

}  // namespace llts::backtest
