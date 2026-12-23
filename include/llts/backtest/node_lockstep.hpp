#pragma once

// "Does my backtested strategy behave the same on the node?" with a deterministic answer (R2-5).
//
// run_node_lockstep() runs the SAME exogenous tape and the SAME strategy type as
// run_closed_loop_reference() (TradingPipeline at zero latency), but the strategy sits behind
// the llts_node code path instead of TradingPipeline:
//
//   ExchangeSimulator ──MoldUDP64──► capture::Market (md-gw: A/B arbiter, gap manager, L3 book)
//        ▲                                 │ MarketBook5Snapshot (market ring)
//        │                                 ▼
//        │                          StrategyHost<S> (strategy process) ──OrderIntent──┐
//        │                                 ▲ ExecutionReport (fill ring)              ▼
//   OuchVenueAdapter (ord-gw) ◄──OrderIntent── capture::Decisions (core: risk/STP/SOR/OMS)
//
// Every component is the one llts_node runs; only the SHM rings are replaced by in-process
// queues, and the loop is lock-stepped exactly like the closed loop (all tape ops of one
// timestamp, then drain every message FIFO; orders produced while handling a message reach
// the matching engine right after it). So for a strategy that only uses NEW / CANCEL with
// LIMIT orders, the fill log (time, client order id, price, qty, side, aggressor flag) and
// the final position must equal the backtest's bit for bit - since Group C also for strategies
// that REPLACE or send MARKET orders, because TradingPipeline runs the same StrategyHost,
// TradingCore and OuchVenueAdapter stages (only the core's configuration differs: node limits,
// Tier 1, two venues with venue 1 marked down here).
//
// Setup / test code: allocates (std::deque / std::vector).

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <deque>
#include <limits>
#include <memory>
#include <vector>

#include "llts/backtest/market_recording.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/persistence/node_decisions.hpp"
#include "llts/persistence/node_market.hpp"
#include "llts/strategy/strategy_host.hpp"

namespace llts::backtest {

struct NodeLockstepConfig {
    // Node strategy slot (< sup::kNumStrategies). With PipelineConfig{} defaults (epoch 1,
    // strategy 1, gateway 1) the client order ids equal the backtest's.
    uint8_t strategy_slot{1};
    exec::OrderIdGenerator ids{1, 1, 1, 1};
    exec::OuchTif default_tif{exec::OuchTif::DAY};
    int64_t market_protection_ticks{0};
    // Core limits for every slot: the unified risk::RiskLimits (R2-3), so a backtest and its
    // node run can share one object (`cfg.budget = pipeline_cfg.risk`). The default equals
    // PipelineConfig{}.risk; the live node's own default is capture::Decisions::kStrategyLimits.
    risk::RiskLimits budget{};
    risk::AccountLimits account{.max_long_pos = 1'000'000, .max_short_pos = 1'000'000};
    // False: the strategy process counts no messages itself and learns the core's rate limit only
    // from refusals (a host that queues waits as long as the core tells it to).
    bool host_knows_rate{true};
};

template <typename StrategyT>
struct NodeLockstepResult {
    std::vector<FillRecord> fills;
    int64_t host_position{0};   // what the strategy was told (fills seen by StrategyHost)
    int64_t core_position{0};   // the core's ledger for the slot
    strategy::HostStats host{};
    uint64_t core_rejects{0};    // intents the core's MultiStrategyCore refused for the slot
    uint64_t venue_frames{0};    // OUCH frames the ord-gw adapter sent to the venue
    uint64_t md_snapshots{0};
    uint64_t exec_frames{0};
    int64_t final_mid_x2{0};
    StrategyT strategy;          // final state (stats) of the hosted strategy
};

namespace detail {
struct LockstepIntentQ {
    std::deque<protocol::OrderIntent>* q;
    bool push(const protocol::OrderIntent& in) {
        q->push_back(in);
        return true;
    }
};
// capture::Decisions sink: orders go to the ord-gw adapter, reports to the strategy's fill queue.
struct LockstepCoreSink {
    exec::OuchVenueAdapter* ad;
    std::deque<protocol::ExecutionReport>* fills;
    uint64_t* now;
    uint64_t* frames;
    bool order(const protocol::OrderIntent& o, bool /*opening*/) {
        ++*frames;
        switch (static_cast<protocol::OrderAction>(o.action)) {
            case protocol::OrderAction::NEW:
                return ad->send_new(o, *now);
            case protocol::OrderAction::REPLACE:
                return ad->send_replace(o, *now);
            default:
                return ad->send_cancel(o.client_order_id, o.instrument_id, *now);
        }
    }
    void notify(const protocol::ExecutionReport& r, int32_t) { fills->push_back(r); }
    template <class T>
    void record(capture::Kind, const T&) {}
};
}  // namespace detail

template <typename StrategyT>
[[nodiscard]] NodeLockstepResult<StrategyT> run_node_lockstep(const MarketRecording& rec, const StrategyT& proto,
                                                              const NodeLockstepConfig& cfg = {}) {
    NodeLockstepResult<StrategyT> res{.strategy = proto};
    struct Msg {
        bool is_exec;
        std::vector<uint8_t> bytes;
    };
    std::deque<Msg> fifo;
    sim::ExchangeSimulator ex(rec.instrument_id);
    ExecFillTap tap;
    uint64_t now = rec.first_ts();
    ex.set_sinks([&](const uint8_t* d, std::size_t n) { fifo.push_back(Msg{false, {d, d + n}}); },
                 [&](const uint8_t* d, std::size_t n) {
                     tap.on_exec_frame(now, d, n, cfg.strategy_slot, res.fills);
                     fifo.push_back(Msg{true, {d, d + n}});
                 });

    // md-gw
    auto market = std::make_unique<capture::Market>(1);
    // ord-gw (venue 0, OUCH). Frames are applied to the venue after the current message.
    std::vector<std::vector<uint8_t>> outbox;
    exec::OuchVenueAdapter adapter(0);
    adapter.set_transport(&outbox, [](void* ctx, const char* d, std::size_t n) {
        const auto* p = reinterpret_cast<const uint8_t*>(d);
        static_cast<std::vector<std::vector<uint8_t>>*>(ctx)->emplace_back(p, p + n);
    });
    // core
    auto decisions = std::make_unique<capture::Decisions>();
    for (uint16_t s = 0; s < sup::kNumStrategies; ++s) {
        decisions->eng.configure_strategy(s, cfg.budget);
    }
    decisions->eng.set_account_limits(cfg.account);
    // strategy process
    StrategyT& strat = res.strategy;
    strat.reset();
    strategy::HostConfig hcfg{};
    hcfg.instrument_id = rec.instrument_id;
    hcfg.strategy_id = cfg.strategy_slot;
    hcfg.default_tif = cfg.default_tif;
    hcfg.market_protection_ticks = cfg.market_protection_ticks;
    if (cfg.host_knows_rate) {
        hcfg.max_msgs_per_sec = cfg.budget.max_msgs_per_sec;
        hcfg.burst = cfg.budget.burst;
    }
    auto host = std::make_unique<strategy::StrategyHost<StrategyT>>(strat, hcfg, cfg.ids);

    // The rings, as queues.
    std::deque<protocol::OrderIntent> intent_ring;
    std::deque<protocol::ExecutionReport> fill_ring;
    detail::LockstepIntentQ intent_sink{&intent_ring};
    detail::LockstepCoreSink core_sink{&adapter, &fill_ring, &now, &res.venue_frames};

    // ARM the core exactly as the supervisor does after Stage 4.
    protocol::ControlCommand arm{};
    arm.header = protocol::make_header<protocol::ControlCommand>(1, now);
    arm.command_id = 1;
    arm.cmd_type = static_cast<uint16_t>(protocol::ControlCmdType::ARM_TRADING);
    arm.scope = static_cast<uint8_t>(protocol::ControlScope::GLOBAL);
    decisions->control(arm, core_sink);

    auto pump = [&] {
        while (!intent_ring.empty() || !fill_ring.empty() || host->poll(now, intent_sink) != 0) {
            while (!intent_ring.empty()) {
                const protocol::OrderIntent in = intent_ring.front();
                intent_ring.pop_front();
                // venue 0 up, venue 1 down: one venue, like the closed loop
                decisions->intent(capture::Input{in, 1U, cfg.strategy_slot, 1U}, now, core_sink);
            }
            while (!fill_ring.empty()) {
                const protocol::ExecutionReport r = fill_ring.front();
                fill_ring.pop_front();
                host->on_report(r, intent_sink);
            }
        }
    };

    auto send_out = [&] {
        for (auto& o : outbox) {
            tap.begin_client_op(o.data(), o.size());
            (void)ex.on_client_wire_bytes(o.data(), o.size(), now);
            tap.end_client_op();
        }
        outbox.clear();
    };
    std::size_t i = 0;
    for (;;) {
        const uint64_t next_ts = i < rec.tape.size() ? rec.tape[i].ts_ns : std::numeric_limits<uint64_t>::max();
        const uint64_t wake = std::max(now, host->next_wakeup_ns());  // held-back actions
        now = std::min(next_ts, wake);
        if (now == std::numeric_limits<uint64_t>::max()) {
            break;
        }
        if (wake < next_ts) {
            pump();
            send_out();
        }
        while (i < rec.tape.size() && rec.tape[i].ts_ns == now) {
            apply_flow_op(ex, rec.tape[i], rec.instrument_id);
            ++i;
        }
        uint64_t at_this_instant = 0;
        while (!fifo.empty()) {
            if (++at_this_instant > 1'000'000) {
                std::fprintf(stderr, "node lockstep: unbounded reaction loop at t=%llu ns\n",
                             static_cast<unsigned long long>(now));
                std::abort();
            }
            Msg m = std::move(fifo.front());
            fifo.pop_front();
            if (m.is_exec) {
                ++res.exec_frames;
                adapter.on_bytes(m.bytes.data(), m.bytes.size(), now,
                                 [&](const protocol::ExecutionReport& r) { decisions->report(r, core_sink); });
            } else {
                (void)market->apply(capture::Kind::MD_A, now, m.bytes.data(), m.bytes.size(),
                                    [&](const protocol::MarketBook5Snapshot& snap) {
                                        ++res.md_snapshots;
                                        decisions->quote(snap, now, core_sink);
                                        (void)host->on_snapshot(snap, intent_sink);
                                    });
            }
            pump();
            send_out();
        }
    }
    const auto& book = host->book();
    res.final_mid_x2 = book.tob.bid_price + book.tob.ask_price;
    res.host_position = host->net_position();
    res.core_position = decisions->eng.strategy_position(cfg.strategy_slot, rec.instrument_id);
    res.host = host->stats();
    res.core_rejects = decisions->eng.stats(cfg.strategy_slot).rejected;
    return res;
}

}  // namespace llts::backtest
