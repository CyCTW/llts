#pragma once

// The replayable part of the llts_node core: risk / STP / SOR / OMS decisions, control
// application and venue reconciliation. The live core and the offline replay run exactly
// this code; they differ only in the Sink (live: WAL + rings, replay: compare with the WAL).
//
// Everything the decisions depend on arrives as data, recorded in the WAL in the order the
// core consumed it: wall-clock samples (record ts), gateway health and the admission gate
// (STRATEGY_INPUT), the source ring of every intent, every market snapshot actually read
// (MARKET_READ -> md-gw raw capture), venue reports, reconciliation rows and controls.
// No clocks, ring polling, RNG or reads of mutable supervisor state in here.

#include <algorithm>
#include <array>

#include "llts/core/multi_strategy_core.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/smart_order_router.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/ha/ha_fencing.hpp"
#include "llts/persistence/node_wal.hpp"

namespace llts::capture {

inline constexpr uint32_t kHealthMdStale = 1U << 16;

struct Input {
    protocol::OrderIntent order;
    uint32_t healthy;  // bit v = venue v session up; kHealthMdStale = md stale / unsynced
    uint16_t ring;     // strategy ring the intent was taken from
    uint16_t enabled;  // admission gate: ARMED && WAL headroom && !quiesce
};
struct Output {
    protocol::ExecutionReport report;
    int64_t owner;
};
template <class T>
struct OnVenue {
    T ev;
    uint32_t venue;
    uint32_t pad;
};
static_assert(sizeof(Input) == 72 && sizeof(Output) == 72 && sizeof(OnVenue<protocol::ExecutionReport>) == 72);

template <typename T>
bool decode(const uint8_t* p, uint16_t n, T& out) {
    static_assert(std::is_trivially_copyable_v<T>);
    if (n != sizeof(T)) {
        return false;
    }
    std::memcpy(&out, p, n);
    if constexpr (requires { T::kEventType; }) {
        return out.header.type == static_cast<uint16_t>(T::kEventType) &&
               out.header.schema_ver == protocol::kSchemaVersion && out.header.slot_count == T::kSlotCount;
    }
    return true;
}

struct State {
    int64_t position, buy, sell;
    uint64_t live, actions, duplicates, unknown;
    uint32_t crc, armed;
};
static_assert(sizeof(State) == 64);

inline bool is_output(Kind k) {
    return k == Kind::ORDER_INTENT_WAL || k == Kind::STRATEGY_OUTPUT || k == Kind::RECONCILE_CORRECTION ||
           k == Kind::ADOPT_ORDER;
}

struct NullSink {
    bool order(const protocol::OrderIntent&, bool) { return true; }
    void notify(const protocol::ExecutionReport&, int32_t) {}
    template <class T>
    void record(Kind, const T&) {}
};

// Sink concept:
//   bool order(const protocol::OrderIntent&, bool is_new)  -> routed (a NEW that could not be
//                                                              enqueued to the WAL is never routed)
//   void notify(const protocol::ExecutionReport&, int32_t owner)
//   template <class T> void record(Kind, const T&)           (RECONCILE_CORRECTION, ADOPT_ORDER)
struct Decisions {
    static constexpr unsigned kVenues = 2;
    core::MultiStrategyCore<4, 16384, 4> eng;
    exec::SmartOrderRouter<2> sor;
    uint64_t local_seq{0};
    uint64_t ghosts{0}, orphans{0};
    int64_t last_quote_mid{0};
    uint64_t last_quote_ns{0};
    // RSK-03: tracked deterministically from recorded STRATEGY_INPUT (health + ts) so live core
    // and offline replay execute identical UNKNOWN transitions.
    uint32_t prev_venue_healthy{3U};
    uint64_t next_ack_scan_ns{0};
    uint32_t last_ack_timeout_venues{0};
    static constexpr uint64_t kAckTimeoutNs = 5'000'000'000ULL;

    // ARC-04: fixed-capacity, pre-allocated reconciliation table so online reconciliation while
    // ARMED performs zero dynamic heap allocations (sorted on recon_end for deterministic order).
    static constexpr std::size_t kReconGwCap = 1U << 16;  // >= 2 * sup::kGwOrderCap (load <= 50%)
    static constexpr std::size_t kReconMask = kReconGwCap - 1U;
    static constexpr std::size_t kReconCandCap = 16384;

    struct Recon {
        struct GwSlot {
            uint64_t clord{0};
            uint32_t gen{0};
            protocol::ExecutionReport report{};
        };

        bool active{false};
        uint64_t request{0};
        uint32_t gen{1};
        std::array<GwSlot, kReconGwCap> gw_slots{};
        std::array<uint32_t, sup::kGwOrderCap> gw_active{};
        std::size_t gw_active_count{0};
        // Orders live at the moment RECONCILE_REQUEST was queued. Only these can be ghosts:
        // anything dispatched later sits behind the request in the order ring.
        std::array<uint64_t, kReconCandCap> candidates{};
        std::size_t candidate_count{0};

        [[nodiscard]] static std::size_t hash_key(uint64_t k) noexcept {
            k ^= k >> 31;
            k *= 0x9E3779B97F4A7C15ULL;
            return static_cast<std::size_t>(k >> 40) & kReconMask;
        }
        void clear() noexcept {
            gw_active_count = 0;
            candidate_count = 0;
            if (++gen == 0) {
                for (auto& s : gw_slots) {
                    s.gen = 0;
                }
                gen = 1;
            }
        }
        void insert_gw(uint64_t clord, const protocol::ExecutionReport& r) noexcept {
            std::size_t i = hash_key(clord);
            for (std::size_t n = 0; n < kReconGwCap; ++n) {
                GwSlot& s = gw_slots[i];
                if (s.gen != gen) {
                    s.clord = clord;
                    s.gen = gen;
                    s.report = r;
                    if (gw_active_count < gw_active.size()) {
                        gw_active[gw_active_count++] = static_cast<uint32_t>(i);
                    }
                    return;
                }
                if (s.clord == clord) {
                    s.report = r;
                    return;
                }
                i = (i + 1U) & kReconMask;
            }
        }
        [[nodiscard]] bool has_gw(uint64_t clord) const noexcept {
            std::size_t i = hash_key(clord);
            for (std::size_t n = 0; n < kReconGwCap; ++n) {
                const GwSlot& s = gw_slots[i];
                if (s.gen != gen) {
                    return false;
                }
                if (s.clord == clord) {
                    return true;
                }
                i = (i + 1U) & kReconMask;
            }
            return false;
        }
    };
    Recon recon[kVenues];

    // Per-strategy limits of the node core: the unified risk::RiskLimits (R2-3), the same type a
    // TradingPipeline backtest takes as PipelineConfig::risk. Short limits are magnitudes (R2-6).
    static constexpr risk::RiskLimits kStrategyLimits{.max_long_pos = 200,
                                                      .max_short_pos = 200,
                                                      .max_order_qty = 10,
                                                      .max_notional_ticks = 1'000'000'000'000LL,
                                                      .price_collar_bps = 500,
                                                      .max_open_orders = 16,
                                                      .max_msgs_per_sec = 0,
                                                      .burst = 0,
                                                      .max_loss_ticks = 0,
                                                      .self_trade_prevention = true,
                                                      .trading_armed = false,  // follows ARM_TRADING (RSK-07)
                                                      .kill_flag = false};

    Decisions() {
        for (uint16_t s = 0; s < sup::kNumStrategies; ++s) {
            eng.configure_strategy(s, kStrategyLimits);
        }
        eng.set_account_limits(risk::AccountLimits{.max_long_pos = 300, .max_short_pos = 300});
        eng.set_stp_policy(core::StpPolicy::REJECT_INCOMING);
        // RSK-01/02: Tier 1 gate in front of every NEW (kill layers, collar, md staleness, hw_reserved).
        eng.enable_inline_risk(true);
        eng.configure_instrument_risk(sup::kInstrument, risk::InstrumentRiskConfig{
                                                            .lower_limit_ticks = 0,
                                                            .upper_limit_ticks = 0,
                                                            .max_collar_bps = 500,
                                                            .max_collar_ticks = 0,
                                                            .max_order_qty = 1000,
                                                            .max_order_notional_ticks = 1'000'000'000'000LL,
                                                            .max_long_pos = 300,
                                                            .max_short_pos = 300,
                                                            .max_md_age_ns = 2'000'000'000ULL,
                                                            .stp_enabled = false,
                                                            .atomic_replace = false,
                                                        });
        sor.set_venue_count(2);
        sor.venue(0).taker_fee_x = 3000;
        sor.venue(1).taker_fee_x = 2000;
        sor.venue(0).latency_ns = 5'000;
        sor.venue(1).latency_ns = 20'000;
    }

    // One market snapshot the core read: SOR quote, collar reference (BBO mid), Tier 1 market
    // data health and the loss limit mark (a strategy over its max_loss_ticks is killed and its
    // orders canceled via `s`).
    template <class Sink>
    void quote(const protocol::MarketBook5Snapshot& ms, uint64_t now, Sink& s) {
        const bool stale = (ms.header.flags & protocol::FLAG_STALE) != 0;
        if (ms.bid_levels && ms.ask_levels) {
            const int64_t mid = (ms.bids[0].price_ticks + ms.asks[0].price_ticks) / 2;
            if (!stale) {
                sor.update_quote(0, ms.bids[0].price_ticks, ms.bids[0].qty, ms.asks[0].price_ticks, ms.asks[0].qty, now);
                last_quote_mid = mid;
                last_quote_ns = now;
                eng.set_reference_price(sup::kInstrument, mid);
                (void)eng.mark_to_market(sup::kInstrument, mid, dispatcher(s));
            }
            eng.on_market_data(sup::kInstrument, mid, now, stale);
        } else if (stale) {
            eng.set_md_stale(sup::kInstrument);
        }
    }

    template <class Sink>
    auto dispatcher(Sink& s) {
        return [this, &s](const core::CoreAction& a) {
            auto o = a.order;
            o.header.seq = ha::make_fenced_seq(1, ++local_seq);
            const bool is_new = a.kind == core::CoreAction::Kind::SEND_NEW;
            if (is_new) {
                ++sor.venue(o.header.src_id).outstanding;
            }
            if (!s.order(o, is_new) && is_new) {
                (void)close_ghost(o.client_order_id);
            }
        };
    }

    template <class Sink>
    void notify(Sink& s, const protocol::ExecutionReport& r, int32_t owner) {
        if (owner >= 0 && static_cast<std::size_t>(owner) < sup::kNumStrategies) {
            s.notify(r, owner);
        }
    }

    template <class Sink>
    void intent(const Input& in, uint64_t now, Sink& s) {
        for (unsigned v = 0; v < kVenues; ++v) {
            const bool up = (in.healthy & (1U << v)) != 0;
            sor.venue(v).healthy = up;
            if (((prev_venue_healthy & (1U << v)) != 0) && !up) {
                (void)eng.mark_venue_unknown(static_cast<uint8_t>(v));
            }
        }
        prev_venue_healthy = in.healthy & 3U;
        if (now >= next_ack_scan_ns) {
            next_ack_scan_ns = now + 100'000'000ULL;
            last_ack_timeout_venues |= eng.mark_ack_timeouts(now, kAckTimeoutNs);
        }
        auto x = in.order;
        auto reject = [&](protocol::RejectReason why) {
            auto r = exec::make_exec_report(x.client_order_id, 0, protocol::ExecType::REJECTED,
                                            protocol::OrderStatus::REJECTED, 0, 0, 0, x.instrument_id, x.side, now,
                                            x.header.src_id);
            r.reject_reason = static_cast<uint8_t>(why);
            notify(s, r, x.strategy_id);
        };
        if (x.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
            if (!in.enabled) {
                return reject(protocol::RejectReason::TRADING_LOCKED);
            }
            int venue = -1;
            if (x.tif == static_cast<uint8_t>(protocol::TimeInForce::IOC)) {
                std::array<exec::RouteSlice, 2> sl{};
                if (sor.route_marketable(static_cast<protocol::Side>(x.side), x.price_ticks, x.qty, now, sl) > 0) {
                    venue = sl[0].venue;
                }
            } else {
                venue = sor.route_passive(now);
            }
            if (venue < 0) {
                x.header.src_id = 0;
                return reject(protocol::RejectReason::NONE);
            }
            x.header.src_id = static_cast<uint16_t>(venue);
        }
        if ((in.healthy & kHealthMdStale) != 0) {
            eng.set_md_stale(sup::kInstrument);
        } else if (last_quote_ns != 0) {
            eng.on_market_data(sup::kInstrument, last_quote_mid, last_quote_ns, false);
        }
        const auto rej = eng.on_intent(x, now, dispatcher(s));
        if (rej != protocol::RejectReason::NONE) {
            reject(rej);
        }
    }

    template <class Sink>
    void report(const protocol::ExecutionReport& r, Sink& s) {
        const auto* o = eng.order(r.client_order_id);
        const auto owner = eng.owner_of(r.client_order_id);
        const bool terminal = o && core::is_terminal(o->state);
        const bool applied = eng.on_exec(r);
        if (applied || !terminal) {
            notify(s, r, owner);
        }
        if (applied && o && !terminal && core::is_terminal(o->state)) {
            auto& count = sor.venue(o->venue).outstanding;
            if (count) {
                --count;
            }
        }
    }

    // Only for commands the live core recorded as CONTROL_APPLIED. Whether a command applies
    // (e.g. ARM after back-pressure) depends on live supervisor state; that decision is data.
    template <class Sink>
    void control(const protocol::ControlCommand& c, Sink& s) {
        const auto t = static_cast<protocol::ControlCmdType>(c.cmd_type);
        const bool strategy = c.scope == static_cast<uint8_t>(protocol::ControlScope::STRATEGY);
        switch (t) {
            case protocol::ControlCmdType::STRATEGY_FAULTED:
                if (c.target_id < sup::kNumStrategies) {
                    (void)eng.mass_cancel_strategy(static_cast<uint16_t>(c.target_id), dispatcher(s));
                }
                break;
            case protocol::ControlCmdType::ARM_TRADING:
                if (strategy && c.target_id < sup::kNumStrategies) {
                    eng.set_strategy_state(static_cast<uint16_t>(c.target_id), core::StrategyState::ACTIVE);
                    eng.clear_strategy_kill(static_cast<uint16_t>(c.target_id));  // operator re-arm after a loss kill
                } else if (!strategy) {
                    eng.set_trading_armed(true);
                }
                break;
            case protocol::ControlCmdType::DISARM_TRADING:
                eng.set_trading_armed(false);
                break;
            case protocol::ControlCmdType::CANCEL_ALL:
                eng.set_trading_armed(false);
                (void)eng.mass_cancel_all(dispatcher(s));
                break;
            case protocol::ControlCmdType::KILL_SWITCH: {
                const auto g = c.value_ticks == 1 ? risk::TradingGateState::ACTIVE : risk::TradingGateState::HALTED;
                const auto scope = static_cast<protocol::ControlScope>(c.scope);
                if (scope == protocol::ControlScope::STRATEGY && c.target_id < sup::kNumStrategies) {
                    eng.set_strategy_gate(static_cast<uint16_t>(c.target_id), g);
                } else if (scope == protocol::ControlScope::INSTRUMENT) {
                    eng.set_instrument_gate(c.target_id, g);
                } else if (scope == protocol::ControlScope::GLOBAL) {
                    eng.set_account_gate(g);
                }
                break;
            }
            default:
                break;  // RECONCILE_REQUEST: the RECON_REQUEST record that follows carries it
        }
    }

    void start_recon(const protocol::ControlCommand& req) {
        if (req.target_id >= kVenues) {
            return;
        }
        Recon& rc = recon[req.target_id];
        rc.active = true;
        rc.request = req.command_id;
        rc.clear();
        eng.for_each_live([&](const core::CoreOrder& o) {
            if (o.venue == req.target_id && rc.candidate_count < kReconCandCap) {
                rc.candidates[rc.candidate_count++] = o.clord;
            }
        });
    }

    void recon_row(unsigned v, const protocol::ExecutionReport& r) {
        if (v < kVenues && recon[v].active) {
            recon[v].insert_gw(r.client_order_id, r);
        }
    }

    template <class Sink>
    bool recon_end(unsigned v, const protocol::ControlCommand& end, uint64_t now, Sink& s) {
        if (v >= kVenues || !recon[v].active || recon[v].request != end.command_id) {
            return false;
        }
        Recon& rc = recon[v];
        for (std::size_t ci = 0; ci < rc.candidate_count; ++ci) {
            const uint64_t clord = rc.candidates[ci];
            const core::CoreOrder* lo = eng.order(clord);
            if (lo == nullptr || core::is_terminal(lo->state) || rc.has_gw(clord)) {
                continue;  // resolved by a report that preceded the snapshot, or live at the venue
            }
            // Ghost: journaled but the gateway never received it.
            const auto corr = exec::make_exec_report(clord, 0, protocol::ExecType::REJECTED,
                                                     protocol::OrderStatus::REJECTED, 0, 0, 0, sup::kInstrument, 0,
                                                     now, static_cast<uint16_t>(v));
            const int32_t owner = eng.owner_of(clord);
            if (close_ghost(clord)) {
                ++ghosts;
                auto j = corr;
                j.header.flags = protocol::FLAG_REPLAY;
                s.record(Kind::RECONCILE_CORRECTION, j);
                notify(s, corr, owner);
            }
        }
        // Sort active gateway slots by ascending ClOrdID in-place (zero-alloc) for deterministic adoption order.
        std::sort(rc.gw_active.begin(), rc.gw_active.begin() + static_cast<std::ptrdiff_t>(rc.gw_active_count),
                  [&](uint32_t a, uint32_t b) noexcept { return rc.gw_slots[a].clord < rc.gw_slots[b].clord; });
        for (std::size_t gi = 0; gi < rc.gw_active_count; ++gi) {
            const auto& slot = rc.gw_slots[rc.gw_active[gi]];
            const uint64_t clord = slot.clord;
            const protocol::ExecutionReport& r = slot.report;
            if (eng.order(clord) != nullptr) {
                (void)eng.resolve_unknown_live(clord);  // the gateway holds it live: no longer UNKNOWN
                continue;
            }
            if (r.leaves_qty <= 0) {
                continue;
            }
            // Orphan: live at the venue, unknown locally -> adopt and cancel.
            protocol::OrderIntent oi{};
            oi.header = protocol::make_header<protocol::OrderIntent>(0, now, static_cast<uint16_t>(v));
            oi.client_order_id = clord;
            oi.price_ticks = r.last_price_ticks;
            oi.qty = r.leaves_qty;
            oi.instrument_id = r.instrument_id;
            oi.side = r.side;
            oi.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
            oi.strategy_id = exec::OrderIdCodec::strategy_id(clord);
            if (eng.restore_order(oi)) {
                ++orphans;
                ++sor.venue(v).outstanding;
                s.record(Kind::ADOPT_ORDER, oi);
                (void)eng.request_cancel(clord, 0xFFFF, dispatcher(s));
            }
        }
        rc.active = false;
        rc.clear();
        return true;
    }

    [[nodiscard]] bool reconciling() const { return recon[0].active || recon[1].active; }

    // Hot restart restores committed actions only. Never re-send an intent observed just
    // before a crash. Live orders are reconciled with both gateways afterwards.
    bool restore(Kind k, const uint8_t* p, uint16_t n, uint64_t id) {
        protocol::OrderIntent o{};
        protocol::ExecutionReport r{};
        protocol::ControlCommand c{};
        OnVenue<protocol::ExecutionReport> row{};
        OnVenue<protocol::ControlCommand> end{};
        Start start{};
        NullSink null;
        switch (k) {
            case Kind::CORE_START:
                return decode(p, n, start) && start.capture_id == id && start.version == kVersion;
            case Kind::ORDER_INTENT_WAL:
            case Kind::ADOPT_ORDER:
                if (!decode(p, n, o) || o.header.src_id >= kVenues) {
                    return false;
                }
                if (k == Kind::ORDER_INTENT_WAL && o.header.seq != ha::make_fenced_seq(1, ++local_seq)) {
                    return false;
                }
                if (o.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
                    if (!eng.restore_order(o)) {
                        return false;
                    }
                    ++sor.venue(o.header.src_id).outstanding;
                } else {
                    eng.restore_cancel(o.client_order_id);
                }
                return true;
            case Kind::ORDER_EXEC_APPLIED:
                if (!decode(p, n, r)) {
                    return false;
                }
                report(r, null);
                return true;
            case Kind::RECONCILE_CORRECTION:
                return decode(p, n, r) && close_ghost(r.client_order_id);
            case Kind::CONTROL_APPLIED:
                if (!decode(p, n, c)) {
                    return false;
                }
                {
                    const auto t = static_cast<protocol::ControlCmdType>(c.cmd_type);
                    if (c.scope == static_cast<uint8_t>(protocol::ControlScope::STRATEGY) &&
                        c.target_id < sup::kNumStrategies) {
                        if (t == protocol::ControlCmdType::STRATEGY_FAULTED) {
                            eng.set_strategy_state(static_cast<uint16_t>(c.target_id), core::StrategyState::FAULTED);
                        } else if (t == protocol::ControlCmdType::ARM_TRADING) {
                            eng.set_strategy_state(static_cast<uint16_t>(c.target_id), core::StrategyState::ACTIVE);
                            eng.clear_strategy_kill(static_cast<uint16_t>(c.target_id));
                        }
                    }
                    if (t == protocol::ControlCmdType::KILL_SWITCH) {
                        const auto g =
                            c.value_ticks == 1 ? risk::TradingGateState::ACTIVE : risk::TradingGateState::HALTED;
                        const auto scope = static_cast<protocol::ControlScope>(c.scope);
                        if (scope == protocol::ControlScope::STRATEGY && c.target_id < sup::kNumStrategies) {
                            eng.set_strategy_gate(static_cast<uint16_t>(c.target_id), g);
                        } else if (scope == protocol::ControlScope::INSTRUMENT) {
                            eng.set_instrument_gate(c.target_id, g);
                        } else if (scope == protocol::ControlScope::GLOBAL) {
                            eng.set_account_gate(g);
                        }
                    }
                }
                return true;
            case Kind::STRATEGY_INPUT:
                return n == sizeof(Input);
            case Kind::STRATEGY_OUTPUT:
                return n == sizeof(Output);
            case Kind::MARKET_READ:
                return n == 32;
            case Kind::RECON_REQUEST:
            case Kind::CONTROL_IGNORED:
                return decode(p, n, c);
            case Kind::RECON_END:
                return decode(p, n, end);
            case Kind::RECON_ROW:
                return decode(p, n, row);
            default:
                return false;  // GAP, CORE_STATE or foreign: the prefix is not a complete history
        }
    }

    bool close_ghost(uint64_t clord) {
        const auto* o = eng.order(clord);
        if (!o) {
            return false;
        }
        const auto venue = o->venue;
        if (!eng.force_close_unsent(clord)) {
            return false;
        }
        auto& count = sor.venue(venue).outstanding;
        if (count) {
            --count;
        }
        return true;
    }

    State state() const {
        State result{eng.account_position(1), eng.account_pending_buy(1), eng.account_pending_sell(1),
                     eng.live_orders(), local_seq, eng.duplicate_execs(), eng.unknown_reports(), 0, eng.trading_armed()};
        auto mix = [&](auto x) {
            result.crc = persistence::crc32c_update(result.crc, reinterpret_cast<const uint8_t*>(&x), sizeof(x));
        };
        for (uint16_t s = 0; s < 2; ++s) {
            mix(eng.strategy_position(s, 1));
            mix(eng.strategy_pending_buy(s, 1));
            mix(eng.strategy_pending_sell(s, 1));
            mix(eng.strategy_state(s));
            mix(eng.open_orders(s));
            const auto& st = eng.stats(s);
            mix(st.intents);
            mix(st.accepted);
            mix(st.rejected);
            mix(st.rejected_stp);
            mix(st.mass_canceled);
            const auto& v = sor.venue(s);
            mix(v.bid_px);
            mix(v.bid_qty);
            mix(v.ask_px);
            mix(v.ask_qty);
            mix(v.quote_ts_ns);
            mix(v.outstanding);
        }
        mix(ghosts);
        mix(orphans);
        eng.for_each_live([&](const auto& o) {
            mix(o.clord);
            mix(o.price);
            mix(o.qty);
            mix(o.leaves);
            mix(o.cum);
            mix(o.strategy);
            mix(o.side);
            mix(o.venue);
            mix(o.state);
            mix(o.instrument);
        });
        return result;
    }
};
}  // namespace llts::capture
