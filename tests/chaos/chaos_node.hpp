#pragma once

// Phase 6 chaos suite: an in-process trading node wired from the real production components
// (no mocks on the trading path), plus a fault-injecting venue/network around it.
//
//   ExchangeSimulator --md--> line A --+                                  (venue truth, drop copy)
//                     --md--> line B --+--> AbFeedArbiter --> GapRecoveryManager (+ book, risk)
//                                                                  |  valid packets only
//                                                                  v
//                                    TradingPipeline<MM strategy, OMS, pre-trade risk>
//                                                                  |  OUCH frames
//                                                                  v
//            egress gate: InlinePreTradeRisk (md age / halt / throttle) -> StrictWal journal
//                                                                  |
//   ExchangeSimulator <--order link (latency, session up/down)-----+
//   ExchangeSimulator --exec link (SoupBinTCP sequenced log, replay on re-logon)--> pipeline
//
// Every fault is injected on the wire / clock / disk side; the node only sees what a real
// node would see. Invariants are checked against ground truth the node cannot see:
//   - duplicate client order ids at the venue ingress,
//   - exposure from the venue drop copy (position + live leaves) and from the OMS ledger,
//   - "order on invalid data": at every NEW/REPLACE leaving the node, the node's book must be
//     byte-equal (top-5 hash) to the true book at the node's applied sequence number, and no
//     venue message the node has not applied may be older than max_md_age (true time),
//   - after quiesce: OMS position/cash/live orders == venue drop-copy truth.

#include <signal.h>
#include <sys/resource.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "llts/backtest/market_recording.hpp"
#include "llts/backtest/scenarios.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/md/gap_recovery_manager.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/intraday_monitor.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/strategy/market_maker_mvp.hpp"

namespace llts::chaos {

using Strategy = strategy::InventorySkewedMarketMaker;
using Pipe = core::TradingPipeline<common::SimulatedClock, Strategy, backtest::BtTransport>;
using Book = md::L3OrderBook<65536, 131072>;

struct Window {
    uint64_t from{0};
    uint64_t to{0};
    [[nodiscard]] bool in(uint64_t t) const noexcept { return t >= from && t < to; }
    [[nodiscard]] bool active() const noexcept { return to > from; }
};

struct ClockJump {
    uint64_t at_ns{0};
    int64_t jump_ns{0};
};

struct NodeFaults {
    // market data
    Window line_a_dead{}, line_b_dead{};
    uint32_t a_drop_ppm{0}, b_drop_ppm{0};
    uint32_t md_dup_ppm{0};       // extra copy of a packet on the same line
    uint64_t md_jitter_ns{0};     // per-packet extra delay -> in-line reordering
    // exec link
    Window exec_fault{};
    uint64_t exec_extra_delay_ns{0};
    uint64_t exec_jitter_ns{0};   // per-frame random delay -> reordering vs. each other and vs. md
    uint32_t exec_dup_wire_ppm{0};  // the same sequenced frame delivered twice
    uint32_t exec_resend_ppm{0};    // venue bug: an old report re-sent under a NEW sequence number
    // order session
    Window session_down{};
    uint64_t relogon_rewind{0};   // stale persisted seq: re-logon asks for N already-seen reports
    // venue
    Window venue_reject{};
    // clock
    std::vector<ClockJump> clock_jumps{};
    // operator emergency stop
    uint64_t estop_at_ns{0};
    // journal
    bool journal{false};
    uint64_t journal_fail_at_ns{0};
};

struct NodeConfig {
    uint64_t steps{20'000};
    uint64_t step_ns{20'000};
    uint64_t start_ns{10'000'000'000ULL};  // wall clock may jump backwards by seconds
    uint64_t seed{0xC4A0'5000'0001ULL};
    uint64_t line_a_lat_ns{5'000};
    uint64_t line_b_lat_ns{7'000};
    uint64_t order_lat_ns{8'000};
    uint64_t exec_lat_ns{8'000};
    uint64_t snapshot_lat_ns{100'000};
    uint64_t max_md_age_ns{2'000'000};
    int64_t max_pos{150};
    uint32_t max_consecutive_rejects{20};
    uint64_t clock_guard_tol_ns{500'000};
    uint64_t clock_settle_ns{2'000'000};
    std::string journal_dir{};
    // Negative control: feed the strategy even when the book is not valid (detectors must fire).
    bool unsafe_no_md_gate{false};
    NodeFaults f{};
};

struct NodeReport {
    // activity
    uint64_t md_packets_venue{0};
    uint64_t md_packets_applied{0};
    uint64_t new_orders{0};
    uint64_t replaces{0};
    uint64_t cancels{0};
    uint64_t fills{0};
    uint64_t exec_frames_applied{0};
    // fault handling observations
    uint64_t arb_gaps_declared{0};
    uint64_t arb_single_line_fills{0};
    uint64_t arb_dups{0};
    uint64_t snapshots{0};
    uint64_t quote_pulls{0};
    uint64_t exec_dups_session{0};
    uint64_t exec_dups_oms{0};
    uint64_t exec_frames_lost_link_down{0};
    uint64_t oms_out_of_order{0};
    uint64_t oms_unattributed{0};
    uint64_t replayed{0};
    uint64_t cod_canceled{0};
    uint64_t status_resolved{0};
    uint64_t relogons{0};
    uint64_t orders_lost_in_flight{0};
    bool relogon_reconciled{true};
    uint64_t venue_rejects{0};
    uint64_t benign_rejects{0};
    uint64_t kill_trips{0};
    uint64_t orders_in_storm{0};
    uint64_t gate_blocked{0};
    uint64_t clock_faults{0};
    uint64_t journal_records{0};
    uint64_t journal_failures{0};
    uint64_t inflight_at_estop{0};
    uint64_t estop_cancels{0};
    int64_t peak_abs_exposure_venue{0};
    // invariants (all must be 0 / true)
    uint64_t dup_orders{0};
    uint64_t exposure_breach_oms{0};
    uint64_t exposure_breach_venue{0};
    uint64_t orders_on_invalid_data{0};
    uint64_t orders_while_session_down{0};
    uint64_t orders_after_kill{0};
    uint64_t orders_after_estop{0};
    uint64_t orders_without_wal{0};
    uint64_t orders_in_clock_fault{0};
    uint64_t book_mismatch_after_recovery{0};
    bool final_book_match{false};
    // final reconcile
    bool reconciled{false};
    int64_t oms_pos{0}, venue_pos{0};
    int64_t oms_cash{0}, venue_cash{0};
    uint64_t oms_live{0}, venue_live{0};
    uint64_t sim_events{0};
};

class ChaosNode {
public:
    explicit ChaosNode(NodeConfig cfg)
        : cfg_(std::move(cfg)),
          ex_(std::make_unique<sim::ExchangeSimulator>(1)),
          flow_(sim::SyntheticFlowConfig{1, 100'000, 1, cfg_.seed, 4, 4}),
          arb_(std::make_unique<md::AbFeedArbiter<>>(md::AbArbiterConfig{})),
          gap_(std::make_unique<md::GapRecoveryManager<4096>>(1)),
          pgap_(std::make_unique<md::GapRecoveryManager<4096>>(1)),
          gbook_(std::make_unique<Book>()),
          truth_(std::make_unique<Book>()),
          shadow_(std::make_unique<Book>()),
          risk_(std::make_unique<risk::InlinePreTradeRisk<>>()),
          prisk_(std::make_unique<risk::InlinePreTradeRisk<>>()),
          strat_(backtest::phase6_mm_config()),
          pipe_(std::make_unique<Pipe>(clock_, strat_, transport_, make_pcfg())),
          mon_(risk::IntradayMonitorConfig{.max_consecutive_rejects = cfg_.max_consecutive_rejects}),
          rng_(cfg_.seed ^ 0x5EEDULL) {
        gbook_->clear(1, 1);
        truth_->clear(1, 1);
        shadow_->clear(1, 1);
        risk::InstrumentRiskConfig rc{};
        rc.max_long_pos = cfg_.max_pos;
        rc.max_short_pos = cfg_.max_pos;
        rc.max_md_age_ns = cfg_.max_md_age_ns;
        rc.max_collar_bps = 500;
        rc.stp_enabled = false;  // venue-side STP (CANCEL_NEWEST) is configured on the order
        risk_->configure_instrument(1, rc);
        risk_->configure_throttle(1'000'000, 256, 2'000'000, 1024);
        risk_->set_global_gate(risk::TradingGateState::ACTIVE);
        risk_->set_account_gate(1, risk::TradingGateState::ACTIVE);
        risk_->set_account_gate(0, risk::TradingGateState::ACTIVE);
        risk_->set_strategy_gate(1, risk::TradingGateState::ACTIVE);
        risk_->set_instrument_gate(1, risk::TradingGateState::ACTIVE);
        transport_.bind(&ChaosNode::egress_thunk, this);
        ex_->set_sinks([this](const uint8_t* d, std::size_t n) { venue_md(d, n); },
                       [this](const uint8_t* d, std::size_t n) { venue_exec(d, n); });
        ex_->set_drop_copy_sink([this](const sim::ExchangeSimulator::DropCopyRecord& r) { venue_drop_copy(r); });
        sess_seen_.reserve(1U << 16);
    }

    NodeReport run() {
        uint64_t t = cfg_.start_ns;
        venue_now_ = t;
        flow_.seed_initial_book(*ex_, t);
        if (cfg_.f.journal) {
            open_journal();
        }
        const uint64_t end_flow = cfg_.start_ns + cfg_.steps * cfg_.step_ns;
        last_mono_ = t;
        last_wall_ = t;
        for (uint64_t i = 0; i < cfg_.steps; ++i) {
            t += cfg_.step_ns;
            drain_until(t);
            venue_now_ = t;
            flow_.step(*ex_, t);
            housekeeping(t);
        }
        // Quiesce: operator stop, cancel everything, let the wire drain (session restored).
        quiesce_ = true;
        set_session(true, end_flow);
        mass_cancel(end_flow, /*estop=*/true);
        for (uint64_t k = 0; k < 200; ++k) {
            t += 250'000;
            drain_until(t);
            housekeeping(t);
            if (k % 10 == 9) {
                mass_cancel(t, true);
            }
        }
        resolve_unknown_orders(t);
        drain_until(t + 10'000'000);
        finish();
        if (cfg_.f.journal) {
            restore_fsize_limit();
            journal_.close();
        }
        return rep_;
    }

    [[nodiscard]] const Pipe& pipeline() const noexcept { return *pipe_; }

private:
    enum class EvKind : uint8_t { MD_A, MD_B, TO_VENUE, TO_NODE, SNAPSHOT };
    struct Ev {
        uint64_t t;
        uint64_t seq;
        EvKind kind;
        uint32_t idx;
        uint64_t aux;
    };
    struct EvCmp {
        bool operator()(const Ev& a, const Ev& b) const noexcept {
            return a.t != b.t ? a.t > b.t : a.seq > b.seq;
        }
    };
    struct VenueOrder {
        protocol::Side side{protocol::Side::NONE};
        int64_t leaves{0};
    };

    [[nodiscard]] core::PipelineConfig make_pcfg() const noexcept {
        core::PipelineConfig p = backtest::phase6_pipeline_config(1, exec::OuchTif::DAY);
        p.risk.max_long_pos = cfg_.max_pos;
        p.risk.max_short_pos = -cfg_.max_pos;
        return p;
    }

    void push(uint64_t t, EvKind k, uint32_t idx, uint64_t aux = 0) {
        heap_.push_back(Ev{t, ev_seq_++, k, idx, aux});
        std::push_heap(heap_.begin(), heap_.end(), EvCmp{});
    }

    void drain_until(uint64_t t) {
        while (!heap_.empty() && heap_.front().t <= t) {
            std::pop_heap(heap_.begin(), heap_.end(), EvCmp{});
            const Ev e = heap_.back();
            heap_.pop_back();
            ++rep_.sim_events;
            venue_now_ = e.t;
            cur_t_ = e.t;
            switch (e.kind) {
                case EvKind::MD_A:
                case EvKind::MD_B:
                    node_md(e.t, e.kind == EvKind::MD_A ? md::FeedLine::A : md::FeedLine::B, e.idx);
                    break;
                case EvKind::TO_VENUE:
                    venue_order(e.t, e.idx);
                    break;
                case EvKind::TO_NODE:
                    node_exec(e.t, e.aux);
                    break;
                case EvKind::SNAPSHOT:
                    node_snapshot(e.t);
                    break;
            }
        }
    }

    // ------------------------------------------------------------------ venue side
    void venue_md(const uint8_t* d, std::size_t n) {
        ++rep_.md_packets_venue;
        const uint64_t first = common::load_be64(d + 10);
        const uint16_t count = common::load_be16(d + 18);
        const auto idx = static_cast<uint32_t>(pkts_.size());
        pkts_.emplace_back(d, d + n);
        pkt_first_.push_back(first);
        pkt_pub_ns_.push_back(venue_now_);
        (void)count;
        (void)first;
        (void)md::MoldUdp64Decoder::decode_itch_packet(d, n, venue_now_, 1, [&](uint64_t, uint16_t, const md::ItchDecoded& m) {
            md::GapRecoveryManager<4096>::apply_itch_msg(*truth_, m);
        });
        const NodeFaults& f = cfg_.f;
        auto send_line = [&](EvKind k, uint64_t lat, const Window& dead, uint32_t drop_ppm) {
            if (dead.in(venue_now_) || (drop_ppm != 0 && rng_.uniform(1'000'000) < drop_ppm)) {
                return;
            }
            const uint64_t jit = f.md_jitter_ns != 0 ? rng_.uniform(f.md_jitter_ns) : 0;
            push(venue_now_ + lat + jit, k, idx);
            if (f.md_dup_ppm != 0 && rng_.uniform(1'000'000) < f.md_dup_ppm) {
                push(venue_now_ + lat + jit + 1'000 + rng_.uniform(20'000), k, idx);
            }
        };
        send_line(EvKind::MD_A, cfg_.line_a_lat_ns, f.line_a_dead, f.a_drop_ppm);
        send_line(EvKind::MD_B, cfg_.line_b_lat_ns, f.line_b_dead, f.b_drop_ppm);
    }

    void venue_exec(const uint8_t* d, std::size_t n) {
        sess_log_.emplace_back(d, d + n);
        const uint64_t seq = sess_log_.size();
        if (venue_session_up_) {
            deliver_exec(seq, venue_now_);
        }
        const NodeFaults& f = cfg_.f;
        if (f.exec_fault.in(venue_now_) && f.exec_resend_ppm != 0 && sess_log_.size() > 8 &&
            rng_.uniform(1'000'000) < f.exec_resend_ppm) {
            // venue bug: re-send a recent report under a new sequence number
            const std::size_t back = 1 + static_cast<std::size_t>(rng_.uniform(8));
            std::vector<uint8_t> copy = sess_log_[sess_log_.size() - 1 - back];
            sess_log_.push_back(std::move(copy));
            if (venue_session_up_) {
                deliver_exec(sess_log_.size(), venue_now_);
            }
        }
    }

    void deliver_exec(uint64_t seq, uint64_t now) {
        const NodeFaults& f = cfg_.f;
        uint64_t t = now + cfg_.exec_lat_ns;
        if (f.exec_fault.in(now)) {
            t += f.exec_extra_delay_ns;
            if (f.exec_jitter_ns != 0) {
                t += rng_.uniform(f.exec_jitter_ns);
            }
        }
        push(t, EvKind::TO_NODE, 0, seq);
        if (f.exec_fault.in(now) && f.exec_dup_wire_ppm != 0 && rng_.uniform(1'000'000) < f.exec_dup_wire_ppm) {
            push(t + 1'000 + rng_.uniform(50'000), EvKind::TO_NODE, 0, seq);
        }
    }

    void venue_drop_copy(const sim::ExchangeSimulator::DropCopyRecord& r) {
        if (r.client_order_id == 0) {
            return;
        }
        switch (r.exec_type) {
            case protocol::ExecType::NEW_ACK:
                if (r.orig_client_order_id != 0) {
                    venue_orders_.erase(r.orig_client_order_id);
                }
                venue_orders_[r.client_order_id] = VenueOrder{r.side, r.leaves_qty};
                break;
            case protocol::ExecType::PARTIAL_FILL:
            case protocol::ExecType::FILL: {
                const int64_t q = r.exec_qty;
                if (r.side == protocol::Side::BUY) {
                    venue_pos_ += q;
                    venue_cash_ -= q * r.price_ticks;
                } else {
                    venue_pos_ -= q;
                    venue_cash_ += q * r.price_ticks;
                }
                auto it = venue_orders_.find(r.client_order_id);
                if (it != venue_orders_.end()) {
                    it->second.leaves = r.leaves_qty;
                    if (r.leaves_qty == 0) {
                        venue_orders_.erase(it);
                    }
                }
                break;
            }
            case protocol::ExecType::CANCELED:
            case protocol::ExecType::EXPIRED:
                venue_orders_.erase(r.client_order_id);
                if (!venue_session_up_) {
                    ++rep_.cod_canceled;
                }
                break;
            default:
                break;
        }
        int64_t live_buy = 0, live_sell = 0;
        for (const auto& [id, o] : venue_orders_) {
            (void)id;
            (o.side == protocol::Side::BUY ? live_buy : live_sell) += o.leaves;
        }
        if (venue_pos_ + live_buy > cfg_.max_pos || venue_pos_ - live_sell < -cfg_.max_pos) {
            ++rep_.exposure_breach_venue;
        }
        rep_.peak_abs_exposure_venue =
            std::max({rep_.peak_abs_exposure_venue, venue_pos_ + live_buy, live_sell - venue_pos_});
    }

    void venue_order(uint64_t t, uint32_t idx) {
        const std::vector<uint8_t>& fr = to_venue_[idx];
        if (!venue_session_up_) {
            ++rep_.orders_lost_in_flight;
            return;  // TCP connection gone: the bytes never reach the matching engine
        }
        exec::OuchInboundDecoded in{};
        const bool ok = fr.size() > exec::kSoupHeaderSize &&
                        exec::OuchCodec::decode_inbound(fr.data() + exec::kSoupHeaderSize,
                                                        fr.size() - exec::kSoupHeaderSize, in) == exec::OuchDecodeStatus::OK;
        if (ok && (in.type == exec::OuchInboundType::ENTER_ORDER || in.type == exec::OuchInboundType::REPLACE_ORDER)) {
            const uint64_t id = in.type == exec::OuchInboundType::ENTER_ORDER ? in.enter.client_order_id
                                                                               : in.replace.new_client_order_id;
            if (!venue_ids_.insert(id).second) {
                ++rep_.dup_orders;
            }
            if (cfg_.f.venue_reject.in(t)) {
                ++rep_.venue_rejects;
                exec::OuchRejected rj{.timestamp_ns = t,
                                      .client_order_id = in.type == exec::OuchInboundType::ENTER_ORDER
                                                             ? id
                                                             : in.replace.orig_client_order_id,
                                      .reason = protocol::RejectReason::RISK_LIMIT,
                                      .orig_msg_type = static_cast<uint8_t>(in.type),
                                      .instrument_id = 1};
                uint8_t p[exec::kOuchRejectedSize];
                uint8_t f2[exec::kSoupHeaderSize + exec::kOuchRejectedSize];
                const std::size_t pl = exec::OuchCodec::encode_rejected(rj, p, sizeof(p));
                const std::size_t fl = exec::OuchCodec::frame_outbound(p, pl, f2, sizeof(f2));
                venue_now_ = t;
                venue_exec(f2, fl);
                return;
            }
        }
        venue_now_ = t;
        (void)ex_->on_client_wire_bytes(fr.data(), fr.size(), t);
    }

    void set_session(bool up, uint64_t t) {
        if (up == venue_session_up_) {
            return;
        }
        venue_now_ = t;
        if (!up) {
            venue_session_up_ = false;
            node_session_up_ = false;
            (void)ex_->trigger_cancel_on_disconnect(t, /*emit_wire_exec=*/true);  // COD
            on_trading_condition_lost(t);
            return;
        }
        // Re-logon: node asks for its next expected sequence number (optionally a stale one).
        ++rep_.relogons;
        venue_session_up_ = true;
        node_session_up_ = true;
        const uint64_t want = sess_contig_ + 1 > cfg_.f.relogon_rewind ? sess_contig_ + 1 - cfg_.f.relogon_rewind : 1;
        for (uint64_t s = want; s <= sess_log_.size(); ++s) {
            push(t + cfg_.exec_lat_ns, EvKind::TO_NODE, 0, s);
            ++rep_.replayed;
        }
        replay_target_ = sess_log_.size();
        awaiting_replay_ = true;
    }

    // ------------------------------------------------------------------ node side
    [[nodiscard]] uint64_t wall(uint64_t t) const noexcept {
        return static_cast<uint64_t>(static_cast<int64_t>(t) + clock_offset_);
    }

    [[nodiscard]] bool trading_allowed() const noexcept {
        return !quiesce_ && node_session_up_ && !awaiting_replay_ && !clock_fault_ && !killed_ && !estop_ &&
               !journal_failed_ && (cfg_.unsafe_no_md_gate || gap_->is_book_valid());
    }

    void node_md(uint64_t t, md::FeedLine line, uint32_t idx) {
        const std::vector<uint8_t>& p = pkts_[idx];
        cur_t_ = t;
        arb_->on_packet(line, p.data(), p.size(), t, [this](const uint8_t* d, std::size_t n) { node_forward(d, n); });
    }

    void node_forward(const uint8_t* d, std::size_t n) {
        const uint64_t t = cur_t_;
        const uint16_t count = common::load_be16(d + 18);
        const uint64_t before = gap_->expected_seq();
        const bool was_valid = gap_->is_book_valid();
        const bool ok = gap_->on_mold_datagram(d, n, wall(t), *gbook_, *risk_);
        if (!was_valid || !gap_->is_book_valid()) {
            // recovery input is mirrored into the pipeline book's own recovery manager
            (void)pgap_->on_mold_datagram(d, n, wall(t), pipe_->book(), *prisk_);
        }
        if (cfg_.unsafe_no_md_gate && !ok && count != 0 && count != 0xFFFF) {
            clock_.set_ns(wall(t));
            in_md_ = true;
            (void)pipe_->on_md_datagram(d, n);  // UNSAFE: applies on top of a hole
            in_md_ = false;
            flush_local_rejects();
            return;
        }
        if (!ok || count == 0 || count == 0xFFFF || gap_->expected_seq() == before) {
            if (!gap_->is_book_valid()) {
                on_trading_condition_lost(t);
            }
            return;
        }
        ++rep_.md_packets_applied;
        clock_.set_ns(wall(t));
        pipe_->oms().set_trading_armed(trading_allowed());
        if (estop_ || killed_ || journal_failed_ || quiesce_) {
            pipe_->oms().trip_kill_flag();
        }
        in_md_ = true;
        (void)pipe_->on_md_datagram(d, n);
        in_md_ = false;
        flush_local_rejects();
    }

    void node_snapshot(uint64_t t) {
        snapshot_pending_ = false;
        if (!gap_->needs_snapshot()) {
            return;
        }
        const auto snap = ex_->capture_l3_snapshot();
        if (gap_->apply_venue_snapshot(snap, wall(t), *gbook_, *risk_)) {
            ++rep_.snapshots;
            arb_->resync(gap_->expected_seq());
            // the pipeline's own book went through the identical recovery input (pgap_)
            if (cfg_.unsafe_no_md_gate) {
                // negative control: the strategy's book is never repaired
            } else if (!pgap_->apply_venue_snapshot(snap, wall(t), pipe_->book(), *prisk_) ||
                pipe_->book().top5_hash() != gbook_->top5_hash()) {
                ++rep_.book_mismatch_after_recovery;
            }
            // recovered book must equal the true book at the node's sequence number
            advance_shadow(gap_->expected_seq() - 1);
            if (!cfg_.unsafe_no_md_gate && pipe_->book().top5_hash() != shadow_->top5_hash()) {
                ++rep_.book_mismatch_after_recovery;
            }
        }
    }

    void node_exec(uint64_t t, uint64_t seq) {
        if (!node_session_up_) {
            ++rep_.exec_frames_lost_link_down;
            return;
        }
        if (seq >= sess_seen_.size()) {
            sess_seen_.resize(seq + 1, 0);
        }
        if (sess_seen_[seq] != 0) {
            ++rep_.exec_dups_session;  // SoupBinTCP sequence dedup (overlapping replay, wire dup)
            return;
        }
        sess_seen_[seq] = 1;
        while (sess_contig_ + 1 < sess_seen_.size() && sess_seen_[sess_contig_ + 1] != 0) {
            ++sess_contig_;
        }
        const std::vector<uint8_t>& fr = sess_log_[seq - 1];
        clock_.set_ns(wall(t));
        const uint64_t dup_before = pipe_->oms().duplicate_execs();
        const uint64_t late_before = pipe_->oms().late_change_rejects();
        (void)pipe_->on_exec_wire_bytes(fr.data(), fr.size());
        rep_.exec_dups_oms += pipe_->oms().duplicate_execs() - dup_before;
        const bool late_reject = pipe_->oms().late_change_rejects() != late_before;
        ++rep_.exec_frames_applied;
        exec::OuchOutboundDecoded r{};
        if (fr.size() > exec::kSoupHeaderSize &&
            exec::OuchCodec::decode_outbound(fr.data() + exec::kSoupHeaderSize, fr.size() - exec::kSoupHeaderSize, r) ==
                exec::OuchDecodeStatus::OK) {
            switch (r.type) {
                case exec::OuchOutboundType::ACCEPTED:
                    mon_.on_order_acked(r.accepted.client_order_id);
                    break;
                case exec::OuchOutboundType::REPLACED:
                    mon_.on_order_acked(r.replaced.orig_client_order_id);
                    break;
                case exec::OuchOutboundType::REJECTED:
                    // The breaker counts every reject except the ones the OMS attributed to a
                    // benign race: UNKNOWN_ORDER on a cancel/replace for a known terminal id.
                    // Business rejects and genuinely unknown ids still count.
                    if (late_reject) {
                        ++rep_.benign_rejects;
                    } else {
                        mon_.on_order_rejected(r.rejected.client_order_id);
                    }
                    break;
                case exec::OuchOutboundType::EXECUTED:
                    ++rep_.fills;
                    break;
                default:
                    break;
            }
        }
        const auto snap = mon_.evaluate(wall(t), 100'000);
        if ((snap.breach_mask & risk::kBreachConsecutiveRejects) != 0 && !killed_) {
            killed_ = true;  // STRATEGY_KILL
            ++rep_.kill_trips;
            on_trading_condition_lost(t);
        }
        if (awaiting_replay_ && sess_contig_ >= replay_target_) {
            finish_relogon(t);
        }
    }

    void finish_relogon(uint64_t t) {
        awaiting_replay_ = false;
        resolve_unknown_orders(t);
        // reconcile: what the OMS believes is live must be what the venue has live
        const bool ok = pipe_->oms().net_position() == venue_pos_ && pipe_->oms().cash_ticks() == venue_cash_ &&
                        pipe_->oms().active_order_count() == venue_orders_.size();
        rep_.relogon_reconciled = rep_.relogon_reconciled && ok;
    }

    // Orders the OMS still thinks are working but the venue never received (lost in flight while
    // the session was down): order status request -> "unknown at venue" -> closed out locally.
    void resolve_unknown_orders(uint64_t t) {
        if (t < last_order_arrival_) {
            return;  // something is still on the wire towards the venue
        }
        for (uint64_t id : sent_ids_) {
            const auto* o = pipe_->oms().find_order(id);
            if (o == nullptr || o->is_terminal() || venue_ids_.count(id) != 0) {
                continue;
            }
            exec::OuchCanceled cx{.timestamp_ns = wall(t), .client_order_id = id,
                                  .canceled_qty = static_cast<uint32_t>(o->leaves_qty), .leaves_qty = 0,
                                  .reason = 0, .instrument_id = 1};
            uint8_t p[exec::kOuchCanceledSize];
            std::vector<uint8_t> fr(exec::kSoupHeaderSize + exec::kOuchCanceledSize);
            const std::size_t pl = exec::OuchCodec::encode_canceled(cx, p, sizeof(p));
            fr.resize(exec::OuchCodec::frame_outbound(p, pl, fr.data(), fr.size()));
            local_rejects_.push_back(std::move(fr));
            ++rep_.status_resolved;
        }
        flush_local_rejects();
    }

    void on_trading_condition_lost(uint64_t t) {
        if (cfg_.unsafe_no_md_gate && !killed_ && !estop_ && !journal_failed_ && !clock_fault_ && node_session_up_) {
            return;
        }
        pipe_->oms().set_trading_armed(false);
        if (!quotes_pulled_) {
            quotes_pulled_ = true;
            ++rep_.quote_pulls;
            mass_cancel(t, false);
        }
    }

    void mass_cancel(uint64_t t, bool estop) {
        clock_.set_ns(wall(t));
        for (uint64_t id : sent_ids_) {
            const auto* o = pipe_->oms().find_order(id);
            // PENDING_REPLACE: cancelling now would orphan the replacement at the venue
            // (the OMS ignores REPLACED in PENDING_CANCEL); the periodic sweep retries later.
            if (o == nullptr || o->is_terminal() || o->state == exec::OrderState::PENDING_CANCEL ||
                o->state == exec::OrderState::PENDING_REPLACE) {
                continue;
            }
            if (pipe_->oms().request_cancel(id) != protocol::RejectReason::NONE) {
                continue;
            }
            exec::OuchCancelOrder cx{.orig_client_order_id = id, .qty = 0, .instrument_id = 1};
            uint8_t p[exec::kOuchCancelOrderSize];
            uint8_t fr[exec::kSoupHeaderSize + exec::kOuchCancelOrderSize];
            const std::size_t pl = exec::OuchCodec::encode_cancel(cx, p, sizeof(p));
            const std::size_t fl = exec::OuchCodec::frame_inbound(p, pl, fr, sizeof(fr));
            egress(fr, fl);
            if (estop) {
                ++rep_.estop_cancels;
            }
        }
        // drop terminal ids so the list stays short
        std::erase_if(sent_ids_, [&](uint64_t id) {
            const auto* o = pipe_->oms().find_order(id);
            if (o != nullptr) {
                return o->is_terminal();
            }
            // replacement id not yet confirmed: keep while its original is still pending replace
            auto it = repl_orig_.find(id);
            if (it == repl_orig_.end()) {
                return true;
            }
            const auto* orig = pipe_->oms().find_order(it->second);
            const bool keep = orig != nullptr && orig->state == exec::OrderState::PENDING_REPLACE;
            if (!keep) {
                repl_orig_.erase(it);
            }
            return !keep;
        });
    }

    void queue_local_reject(uint64_t t, uint64_t id, protocol::RejectReason why, uint8_t orig_type = 'O') {
        exec::OuchRejected rj{.timestamp_ns = wall(t), .client_order_id = id, .reason = why,
                              .orig_msg_type = orig_type, .instrument_id = 1};
        uint8_t p[exec::kOuchRejectedSize];
        std::vector<uint8_t> fr(exec::kSoupHeaderSize + exec::kOuchRejectedSize);
        const std::size_t pl = exec::OuchCodec::encode_rejected(rj, p, sizeof(p));
        fr.resize(exec::OuchCodec::frame_outbound(p, pl, fr.data(), fr.size()));
        local_rejects_.push_back(std::move(fr));
    }

    void flush_local_rejects() {
        while (!local_rejects_.empty()) {
            std::vector<std::vector<uint8_t>> batch;
            batch.swap(local_rejects_);
            for (const auto& fr : batch) {
                (void)pipe_->on_exec_wire_bytes(fr.data(), fr.size());
            }
        }
    }

    static void egress_thunk(void* self, const uint8_t* d, std::size_t n) { static_cast<ChaosNode*>(self)->egress(d, n); }

    // Order gateway: last line of defense before the wire.
    void egress(const uint8_t* d, std::size_t n) {
        const uint64_t t = cur_t_;
        exec::OuchInboundDecoded in{};
        if (n <= exec::kSoupHeaderSize ||
            exec::OuchCodec::decode_inbound(d + exec::kSoupHeaderSize, n - exec::kSoupHeaderSize, in) !=
                exec::OuchDecodeStatus::OK) {
            return;
        }
        const bool is_new = in.type == exec::OuchInboundType::ENTER_ORDER;
        const bool is_rep = in.type == exec::OuchInboundType::REPLACE_ORDER;
        if (is_new || is_rep) {
            const uint64_t id = is_new ? in.enter.client_order_id : in.replace.new_client_order_id;
            const uint64_t rej_id = is_new ? id : in.replace.orig_client_order_id;
            const uint8_t rej_type = is_new ? uint8_t{'O'} : uint8_t{'U'};
            const auto& oms = pipe_->oms();
            const auto q = static_cast<int64_t>(is_new ? in.enter.qty : in.replace.qty);
            protocol::Side side = is_new ? in.enter.side : protocol::Side::NONE;
            if (!is_new) {
                if (const auto* o = oms.find_order(in.replace.orig_client_order_id)) {
                    side = o->side;
                }
            }
            // The OMS has already reserved this order; the gate re-checks with it excluded.
            int64_t pb = oms.pending_buy_qty();
            int64_t ps = oms.pending_sell_qty();
            if (is_new) {
                (side == protocol::Side::BUY ? pb : ps) -= q;
            } else {
                pb = 0;
                ps = 0;
            }
            risk_->set_position_state(1, oms.net_position(), std::max<int64_t>(pb, 0), std::max<int64_t>(ps, 0));
            risk::RiskOrderRequest req{};
            req.client_order_id = id;
            req.orig_client_order_id = is_new ? 0 : in.replace.orig_client_order_id;
            req.now_ns = wall(t);
            req.price_ticks = is_new ? in.enter.price_ticks : in.replace.price_ticks;
            req.qty = q;
            req.instrument_id = 1;
            req.account_id = 1;
            req.strategy_id = 1;
            req.side = side;
            req.action = is_new ? protocol::OrderAction::NEW : protocol::OrderAction::REPLACE;
            const risk::RiskRejectMask mask = trading_allowed() ? risk_->check_and_reserve(req) : risk::kRiskRejectHalted;
            if (mask != risk::kRiskOk) {
                ++rep_.gate_blocked;
                queue_local_reject(t, rej_id, protocol::RejectReason::RISK_LIMIT, rej_type);
                if (!in_md_) {
                    flush_local_rejects();
                }
                return;
            }
            if (cfg_.f.journal) {
                const uint64_t seq = journal_.append(wall(t), persistence::SegmentedRecordKind::ORDER_INTENT_WAL, d,
                                                     static_cast<uint16_t>(n));
                if (seq == 0) {
                    ++rep_.journal_failures;
                    journal_failed_ = true;
                    queue_local_reject(t, rej_id, protocol::RejectReason::TRADING_LOCKED, rej_type);
                    on_trading_condition_lost(t);
                    return;
                }
                ++rep_.journal_records;
            }
            // ---- independent invariant checks against ground truth ----
            if (killed_) {
                ++rep_.orders_after_kill;
            }
            if (estop_) {
                ++rep_.orders_after_estop;
            }
            if (clock_fault_) {
                ++rep_.orders_in_clock_fault;
            }
            if (!node_session_up_) {
                ++rep_.orders_while_session_down;
            }
            if (cfg_.f.journal && journal_failed_) {
                ++rep_.orders_without_wal;
            }
            if (cfg_.f.venue_reject.in(t)) {
                ++rep_.orders_in_storm;
            }
            if (!data_valid_truth(t)) {
                ++rep_.orders_on_invalid_data;
            }
            if (is_new) {
                ++rep_.new_orders;
            } else {
                ++rep_.replaces;
                repl_orig_[id] = in.replace.orig_client_order_id;
            }
            sent_ids_.push_back(id);
        } else {
            ++rep_.cancels;
        }
        if (!node_session_up_) {
            return;  // gateway knows the session is down: nothing can be sent
        }
        const auto idx = static_cast<uint32_t>(to_venue_.size());
        to_venue_.emplace_back(d, d + n);
        last_order_arrival_ = std::max(last_order_arrival_, t + cfg_.order_lat_ns);  // FIFO TCP
        push(last_order_arrival_, EvKind::TO_VENUE, idx);
        to_venue_arrival_.push_back(last_order_arrival_);
    }

    // Ground truth validity of the node's view at time t (true time, not the node's clock):
    //   1. its book equals the true book at the node's applied sequence number,
    //   2. no venue message the node has not applied was published more than max_md_age ago.
    bool data_valid_truth(uint64_t t) {
        const uint64_t applied = gap_->expected_seq() - 1;
        advance_shadow(applied);
        if (pipe_->book().top5_hash() != shadow_->top5_hash()) {
            return false;
        }
        // first packet containing seq applied+1
        while (oldest_unapplied_pkt_ < pkt_first_.size()) {
            const std::vector<uint8_t>& p = pkts_[oldest_unapplied_pkt_];
            const uint16_t c = common::load_be16(p.data() + 18);
            if (c == 0 || c == 0xFFFF || pkt_first_[oldest_unapplied_pkt_] + c <= applied + 1) {
                ++oldest_unapplied_pkt_;
                continue;
            }
            break;
        }
        if (oldest_unapplied_pkt_ < pkt_first_.size()) {
            const uint64_t pub = pkt_pub_ns_[oldest_unapplied_pkt_];
            if (t > pub && t - pub > cfg_.max_md_age_ns) {
                return false;
            }
        }
        return true;
    }

    void advance_shadow(uint64_t upto_seq) {
        while (shadow_pkt_ < pkts_.size()) {
            const std::vector<uint8_t>& p = pkts_[shadow_pkt_];
            const uint16_t c = common::load_be16(p.data() + 18);
            if (c == 0 || c == 0xFFFF) {
                ++shadow_pkt_;
                continue;
            }
            if (pkt_first_[shadow_pkt_] + c - 1 > upto_seq) {
                break;
            }
            (void)md::MoldUdp64Decoder::decode_itch_packet(p.data(), p.size(), 0, 1, [&](uint64_t, uint16_t, const md::ItchDecoded& m) {
                md::GapRecoveryManager<4096>::apply_itch_msg(*shadow_, m);
            });
            ++shadow_pkt_;
        }
    }

    void housekeeping(uint64_t t) {
        cur_t_ = t;
        // clock jumps (wall clock only; the monotonic clock never jumps)
        for (const auto& j : cfg_.f.clock_jumps) {
            if (j.at_ns > last_mono_ && j.at_ns <= t) {
                clock_offset_ += j.jump_ns;
            }
        }
        const uint64_t w = wall(t);
        const int64_t dw = static_cast<int64_t>(w) - static_cast<int64_t>(last_wall_);
        const int64_t dm = static_cast<int64_t>(t) - static_cast<int64_t>(last_mono_);
        if (std::abs(dw - dm) > static_cast<int64_t>(cfg_.clock_guard_tol_ns)) {
            clock_fault_ = true;
            clock_fault_since_ = t;
            ++rep_.clock_faults;
            on_trading_condition_lost(t);
        } else if (clock_fault_ && t - clock_fault_since_ >= cfg_.clock_settle_ns) {
            clock_fault_ = false;  // re-baselined: wall clock has been stable for settle_ns
        }
        last_wall_ = w;
        last_mono_ = t;

        arb_->poll(t, [this](const uint8_t* d, std::size_t n) { node_forward(d, n); });
        if (gap_->needs_snapshot() && !snapshot_pending_) {
            snapshot_pending_ = true;
            push(t + cfg_.snapshot_lat_ns, EvKind::SNAPSHOT, 0);
        }
        if (!gap_->is_book_valid()) {
            on_trading_condition_lost(t);
        }
        // session faults
        const Window& sd = cfg_.f.session_down;
        if (sd.active()) {
            // drop the link while an order is on the wire (or at most 5 ms after `from`)
            if (session_down_at_ == 0 && t >= sd.from && venue_session_up_ &&
                (last_order_arrival_ > t || t >= sd.from + 5'000'000)) {
                session_down_at_ = t;
                set_session(false, t);
            } else if (session_down_at_ != 0 && !venue_session_up_ && !quiesce_ &&
                       t >= session_down_at_ + (sd.to - sd.from)) {
                set_session(true, t);
            }
        }
        if (cfg_.f.estop_at_ns != 0 && !estop_ && t >= cfg_.f.estop_at_ns) {
            estop_ = true;
            pipe_->oms().trip_kill_flag();
            // order messages still on the wire towards the venue at the moment of the stop
            for (std::size_t k = to_venue_arrival_.size(); k > 0 && to_venue_arrival_[k - 1] > t; --k) {
                ++rep_.inflight_at_estop;
            }
            mass_cancel(t, true);
        }
        if (cfg_.f.journal && cfg_.f.journal_fail_at_ns != 0 && !fsize_limited_ && t >= cfg_.f.journal_fail_at_ns) {
            limit_fsize();
        }
        // trading allowed again -> re-arm (quotes are re-built by the strategy on the next tick);
        // otherwise keep sweeping: orders that were PENDING_REPLACE get cancelled once resolved.
        if (trading_allowed()) {
            quotes_pulled_ = false;
        } else if (quotes_pulled_ && t - last_sweep_ >= 1'000'000) {
            last_sweep_ = t;
            mass_cancel(t, estop_ || quiesce_);
        }
        // OMS ledger exposure (worst case incl. pending)
        const auto& oms = pipe_->oms();
        if (oms.net_position() + oms.pending_buy_qty() > cfg_.max_pos ||
            oms.net_position() - oms.pending_sell_qty() < -cfg_.max_pos) {
            ++rep_.exposure_breach_oms;
        }
        const auto& st = arb_->stats();
        rep_.arb_gaps_declared = st.gaps_declared;
        rep_.arb_single_line_fills = st.single_line_gaps_filled;
        rep_.arb_dups = st.line[0].msgs_duplicate + st.line[1].msgs_duplicate;
    }

    void finish() {
        const auto& oms = pipe_->oms();
        rep_.oms_pos = oms.net_position();
        rep_.oms_cash = oms.cash_ticks();
        rep_.oms_live = oms.active_order_count();
        rep_.venue_pos = venue_pos_;
        rep_.venue_cash = venue_cash_;
        rep_.venue_live = venue_orders_.size();
        rep_.oms_out_of_order = oms.out_of_order_events();
        rep_.oms_unattributed = oms.unattributed_reports() + oms.unattributed_rejects();
        rep_.final_book_match = gap_->is_book_valid() && gbook_->top5_hash() == truth_->top5_hash() &&
                                pipe_->book().top5_hash() == truth_->top5_hash();
        rep_.reconciled = rep_.oms_pos == rep_.venue_pos && rep_.oms_cash == rep_.venue_cash && rep_.oms_live == 0 &&
                          rep_.venue_live == 0;
    }

    // ------------------------------------------------------------------ journal / disk full
    void open_journal() {
        persistence::MmapSegmentedJournal::Config jc{};
        jc.directory = cfg_.journal_dir;
        jc.segment_size_bytes = 64U * 1024U;
        jc.mode = persistence::DurabilityMode::StrictWal;
        (void)journal_.open(jc, 1, cfg_.start_ns);
    }
    void limit_fsize() {
        // "Disk full": the next segment cannot be allocated (ftruncate -> EFBIG).
        ::signal(SIGXFSZ, SIG_IGN);
        ::getrlimit(RLIMIT_FSIZE, &saved_fsize_);
        rlimit lim = saved_fsize_;
        lim.rlim_cur = 4096;
        ::setrlimit(RLIMIT_FSIZE, &lim);
        fsize_limited_ = true;
    }
    void restore_fsize_limit() {
        if (fsize_limited_) {
            ::setrlimit(RLIMIT_FSIZE, &saved_fsize_);
            ::signal(SIGXFSZ, SIG_DFL);
            fsize_limited_ = false;
        }
    }

    NodeConfig cfg_;
    std::unique_ptr<sim::ExchangeSimulator> ex_;
    sim::SyntheticFlowGenerator flow_;
    std::unique_ptr<md::AbFeedArbiter<>> arb_;
    std::unique_ptr<md::GapRecoveryManager<4096>> gap_, pgap_;
    std::unique_ptr<Book> gbook_, truth_, shadow_;
    std::unique_ptr<risk::InlinePreTradeRisk<>> risk_, prisk_;
    common::SimulatedClock clock_{};
    Strategy strat_;
    backtest::BtTransport transport_{};
    std::unique_ptr<Pipe> pipe_;
    risk::IntradayRiskMonitor<> mon_;
    sim::FastPrng rng_;
    persistence::MmapSegmentedJournal journal_{};
    rlimit saved_fsize_{};
    bool fsize_limited_{false};

    std::vector<Ev> heap_;
    uint64_t ev_seq_{0};
    uint64_t venue_now_{0};
    uint64_t cur_t_{0};
    // md
    std::vector<std::vector<uint8_t>> pkts_;
    std::vector<uint64_t> pkt_first_, pkt_pub_ns_;
    std::size_t shadow_pkt_{0};
    std::size_t oldest_unapplied_pkt_{0};
    bool snapshot_pending_{false};
    // orders / exec
    std::vector<std::vector<uint8_t>> to_venue_;
    uint64_t last_order_arrival_{0};
    std::vector<uint64_t> to_venue_arrival_;
    std::vector<std::vector<uint8_t>> sess_log_;
    std::vector<uint8_t> sess_seen_;
    uint64_t sess_contig_{0};
    uint64_t replay_target_{0};
    bool awaiting_replay_{false};
    uint64_t session_down_at_{0};
    bool venue_session_up_{true}, node_session_up_{true};
    std::unordered_set<uint64_t> venue_ids_;
    std::unordered_map<uint64_t, VenueOrder> venue_orders_;
    int64_t venue_pos_{0}, venue_cash_{0};
    std::vector<uint64_t> sent_ids_;
    std::unordered_map<uint64_t, uint64_t> repl_orig_;
    std::vector<std::vector<uint8_t>> local_rejects_;
    // node state
    int64_t clock_offset_{0};
    uint64_t last_wall_{0}, last_mono_{0};
    bool clock_fault_{false};
    uint64_t clock_fault_since_{0};
    bool killed_{false}, estop_{false}, journal_failed_{false}, quiesce_{false};
    bool quotes_pulled_{false};
    uint64_t last_sweep_{0};
    bool in_md_{false};
    NodeReport rep_{};
};

}  // namespace llts::chaos
