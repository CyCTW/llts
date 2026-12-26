#pragma once

// TradingCore: the ONE trading core of LLTS (Group C, ARC-01 / ARC-02).
//
// Risk / STP / SOR / OMS decisions, control application, venue reconciliation and the journal
// restore of the node core live here, and nowhere else:
//
//   llts_node core process      TradingCore<NodeCoreTraits>  (capture::Decisions), fed from the
//                               SHM intent / exec / command rings, outputs to the order / fill
//                               rings through the WAL sink (apps/llts_node.cpp)
//   offline node replay         the same object fed from the WAL (persistence/node_replay.hpp)
//   TradingPipeline / backtest  TradingCore<PipelineCoreTraits<...>>, fed through in-process
//                               channels (core/trading_pipeline.hpp, backtest/backtester.hpp)
//
// Live, replay and backtest differ only in the Sink (where actions and reports go) and in the
// configuration (TradingCoreConfig: limits, venues, Tier 1 gate). Everything the decisions depend
// on arrives as data: wall-clock samples, gateway health and the admission gate (CoreInput), the
// market snapshots actually read, venue reports, reconciliation rows and controls. No clocks,
// ring polling, RNG or reads of mutable supervisor state in here.
//
// Sink concept:
//   bool order(const protocol::OrderIntent&, bool opening)  -> routed. `opening` = NEW or
//                         REPLACE; an opening action that could not be recorded is never routed
//                         (the core then undoes it - ghost NEW closed, unsent REPLACE reverted -
//                         and answers the strategy with a refusal, TRADING_LOCKED).
//   void notify(const protocol::ExecutionReport&, int32_t owner)
//   template <class T> void record(Kind, const T&)           (RECONCILE_CORRECTION, ADOPT_ORDER)

#include <algorithm>
#include <array>
#include <cstring>
#include <memory>
#include <type_traits>

#include "llts/core/hw_credit.hpp"
#include "llts/core/multi_strategy_core.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/smart_order_router.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/ha/ha_fencing.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/risk/rate_window.hpp"

namespace llts::core {

using CoreRecordKind = persistence::SegmentedRecordKind;

inline constexpr uint32_t kHealthMdStale = 1U << 16;
// Message limits: how long the oldest cancel still held back by the gateway of venue v has been
// waiting (0 = none waits; the largest value = that long or longer).
inline constexpr unsigned kHealthWaitBits = 7;
inline constexpr uint32_t kHealthWaitMax = (1U << kHealthWaitBits) - 1U;
inline constexpr uint64_t kHealthWaitUnitNs = 1ULL << 28U;
[[nodiscard]] constexpr unsigned health_wait_shift(unsigned v) noexcept { return 18U + v * kHealthWaitBits; }
[[nodiscard]] constexpr uint32_t health_wait(unsigned v, uint64_t since_ns, uint64_t now) noexcept {
    if (since_ns == 0 || v >= 2) {
        return 0;
    }
    const uint64_t units = (now > since_ns ? now - since_ns : 0U) / kHealthWaitUnitNs + 1U;
    return (units < kHealthWaitMax ? static_cast<uint32_t>(units) : kHealthWaitMax) << health_wait_shift(v);
}

// One strategy intent as the core consumed it (WAL STRATEGY_INPUT payload).
struct CoreInput {
    protocol::OrderIntent order;
    uint32_t healthy;  // bit v = venue v session up; kHealthMdStale = md stale / unsynced
    uint16_t ring;     // strategy ring the intent was taken from; kClockRing = there is no intent
    uint16_t enabled;  // admission gate: ARMED && WAL headroom && !quiesce
};
inline constexpr uint64_t kAckScanNs = 100'000'000ULL;  // ack timeouts are looked for this often
// A cancel for a stopped strategy that the venue refused is sent again after this long.
inline constexpr uint64_t kStoppedCancelRetryNs = 1'000'000'000ULL;
// An input that only carries the time and the venues' health, for when no strategy sends anything. It
// moves the ack timeouts and nothing else: no intent, rate or market data accounting.
inline constexpr uint16_t kClockRing = 0xFFFF;
[[nodiscard]] inline CoreInput clock_input(uint32_t healthy, uint64_t now) noexcept {
    CoreInput in{{}, healthy, kClockRing, 0};
    in.order.header = protocol::make_header<protocol::OrderIntent>(0, now, 0);
    return in;
}
// One report delivered to a strategy (WAL STRATEGY_OUTPUT payload).
struct CoreOutput {
    protocol::ExecutionReport report;
    int64_t owner;
};
template <class T>
struct CoreOnVenue {
    T ev;
    uint32_t venue;
    uint32_t pad;
};
static_assert(sizeof(CoreInput) == 72 && sizeof(CoreOutput) == 72 &&
              sizeof(CoreOnVenue<protocol::ExecutionReport>) == 72);

template <typename T>
bool decode_record(const uint8_t* p, uint16_t n, T& out) {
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

// Final core state (WAL CORE_STATE payload): live == replay end-to-end comparison.
struct CoreState {
    int64_t position, buy, sell;
    uint64_t live, actions, duplicates, unknown;
    uint32_t crc, armed;
};
static_assert(sizeof(CoreState) == 64);

struct NullCoreSink {
    bool order(const protocol::OrderIntent&, bool) { return true; }
    void notify(const protocol::ExecutionReport&, int32_t) {}
    template <class T>
    void record(CoreRecordKind, const T&) {}
};

// Compile-time capacities of one TradingCore instantiation.
template <std::size_t Strategies, std::size_t Orders, std::size_t Instruments, std::size_t Venues,
          std::size_t ReconGwCap, std::size_t ReconCandCap, bool Branchless = false>
struct TradingCoreTraits {
    static constexpr std::size_t kStrategies = Strategies;
    static constexpr std::size_t kOrders = Orders;
    static constexpr std::size_t kInstruments = Instruments;
    static constexpr std::size_t kVenues = Venues;
    static constexpr std::size_t kReconGwCap = ReconGwCap;      // power of two, >= 2x gateway view
    static constexpr std::size_t kReconCandCap = ReconCandCap;  // live orders per reconciliation
    static constexpr bool kBranchlessRisk = Branchless;
};

// Runtime configuration. The node and the pipeline construct the same class with different values.
struct TradingCoreConfig {
    uint32_t instrument_id{1};
    uint16_t strategy_slots{1};                    // slots [0, strategy_slots) are configured ACTIVE
    risk::RiskLimits strategy_limits{};            // every configured slot (R2-3 unified limits)
    risk::AccountLimits account{.max_long_pos = 1'000'000, .max_short_pos = 1'000'000};
    StpPolicy stp_policy{StpPolicy::REJECT_INCOMING};
    bool tier1{false};                             // RSK-01/02 Tier 1 InlinePreTradeRisk gate
    risk::InstrumentRiskConfig tier1_instrument{};
    uint8_t venues{1};                             // 1 = no SOR choice (venue 0 if healthy)
    std::array<int64_t, 2> taker_fee_x{0, 0};
    std::array<uint64_t, 2> venue_latency_ns{0, 0};
    bool atomic_replace{false};                    // false = non-atomic worst-case replace reserve
    uint64_t ack_timeout_ns{5'000'000'000ULL};     // RSK-03 PENDING_* -> UNKNOWN; 0 = off
    // A cancel refused as "unknown order" of an order that is open here: how long the report that ended it
    // may take, before the venue is reconciled. 0 = off (the order works on), as without ack timeouts.
    uint64_t refused_cancel_wait_ns{200'000'000ULL};
    // llts_node: number of strategy processes (intent rings). Strategy id s belongs to the
    // process on ring s % rings (a StrategyGroup hosts several ids in one process); an intent
    // whose strategy id is not owned by its ring is dropped, and STRATEGY-scoped commands
    // (STRATEGY_FAULTED, ARM) addressed to a process apply to all of its ids. 0 = no binding.
    uint16_t rings{0};
    // Group C decision 8 (chaos S05 on llts_node): consecutive venue rejects of NEW orders after
    // which a strategy is killed (kill flag + mass cancel), as IntradayMonitor does for the
    // pipeline. Reset by any accepted or filled order. 0 = off.
    uint32_t max_consecutive_rejects{0};
};

// MARKET_READ payload: which publication the core applied (fenced publication id; the prices are
// rebuilt from md-gw's own capture and checked against `crc`), how many it consumed in that batch,
// and the one thing in it that later state depends on: the price positions were marked at. With it
// the WAL alone tells whether a loss limit tripped, which a restarted or standby core has to know.
struct CoreMarketRead {
    uint64_t seq, exchange_seq, receive_ns;
    int64_t mark;  // see mark_of(); 0 = positions were not marked
    uint32_t crc;
    uint32_t consumed;
};
static_assert(sizeof(CoreMarketRead) == 40);

// The price a snapshot marks positions at: the mid, or 0 if it is stale or not two-sided.
[[nodiscard]] inline int64_t mark_of(const protocol::MarketBook5Snapshot& ms) noexcept {
    if ((ms.header.flags & protocol::FLAG_STALE) != 0 || ms.bid_levels == 0 || ms.ask_levels == 0) {
        return 0;
    }
    return (ms.bids[0].price_ticks + ms.asks[0].price_ticks) / 2;
}

// Where a ControlCommand came from (header.src_id, set by the core before it is recorded).
inline constexpr uint16_t kControlFromSupervisor = 0;  // automatic: process restarts, faults
inline constexpr uint16_t kControlFromCtrl = 1;        // the operator, through llts-ctrl

// UPDATE_PARAM targets understood by TradingCore::control (value in value_ticks).
inline constexpr uint32_t kParamRejectBreaker = 1;  // TradingCoreConfig::max_consecutive_rejects
// Message rate of the strategies, each its own bucket: value_ticks = RiskLimits::max_msgs_per_sec,
// param1 = burst, param0 = strategy id + 1 (0 = every strategy)
inline constexpr uint32_t kParamStrategyRate = 2;
// --max-loss-ticks: loss limit of every strategy (cash + position at the mid, ticks); 0 = off.
inline constexpr uint32_t kParamMaxLoss = 3;
// Message limit of the account / of each connection (risk::RateLimit): value_ticks = limit,
// param1 = cancel reserve, param0 = window in ns
inline constexpr uint32_t kParamAccountRate = 4;
inline constexpr uint32_t kParamVenueRate = 5;
// --refused-cancel-wait-ms: TradingCoreConfig::refused_cancel_wait_ns (value_ticks = ns; 0 = off)
inline constexpr uint32_t kParamRefusedCancelWait = 6;
// ctl accept-diff: the operator has checked that the position here and the net fills of a venue differ
// by value_ticks (here minus venue). param0 = the venue's trade record it was compared with, 0 = the
// acceptance ends; param1 = operator. Venue and instrument are part of the target.
inline constexpr uint32_t kParamAcceptedDiff = 7;
[[nodiscard]] inline constexpr uint32_t accepted_diff_target(uint32_t venue, uint32_t instrument) noexcept {
    return (instrument << 16U) | ((venue & 0xFFU) << 8U) | kParamAcceptedDiff;
}
struct AcceptedDiff {
    int64_t diff;
    uint64_t record;  // 0: none
    uint64_t ts_ns;
};

template <typename Traits>
class TradingCore {
public:
    static constexpr unsigned kVenues = static_cast<unsigned>(Traits::kVenues);
    static constexpr std::size_t kReconGwCap = Traits::kReconGwCap;
    static constexpr std::size_t kReconMask = kReconGwCap - 1U;
    static constexpr std::size_t kReconCandCap = Traits::kReconCandCap;
    static_assert((kReconGwCap & (kReconGwCap - 1U)) == 0, "recon table must be a power of two");
    using Engine = MultiStrategyCore<Traits::kStrategies, Traits::kOrders, Traits::kInstruments, Traits::kBranchlessRisk>;
    using Kind = CoreRecordKind;

    Engine eng;
    exec::SmartOrderRouter<2> sor;
    uint64_t local_seq{0};
    uint64_t ghosts{0}, orphans{0};
    // GW-01 three-way reconciliation (Group C decision 3): venue drop copy fed into the core and
    // per-order differences between the core ledger and the venue's open-order snapshot.
    uint64_t dropcopy_applied{0};   // fill reached the core through the drop copy first
    // Decision 8 reject breaker: consecutive venue rejects per (strategy, venue), index
    // sid * kVenues + venue. Per venue, so acks from a healthy venue do not mask a storm on another.
    std::array<uint32_t, Traits::kStrategies * Traits::kVenues> consec_rejects{};
    uint64_t reject_breaker_trips{0};
    uint64_t dropcopy_seen{0};      // fill already applied through the gateway
    uint64_t dropcopy_deferred{0};  // order unknown / nothing left / other venue: gateway decides
    uint64_t recon_leaves_breaks{0};  // live in both, but leaves differ (counted; the venue's fills settle it)
    uint64_t late_fills{0};           // fills of an order that was already closed here
    // Orders the venue still had although the core had closed them (they are also in `orphans`), and how
    // much of them it had traded without the core seeing it by then.
    uint64_t taken_back{0}, taken_back_unseen{0};
    struct TakenBack {
        uint64_t clord;
        int64_t ledger, at_venue;  // leaves
    };
    std::array<TakenBack, 8> last_taken_back{};  // number n (from 0) at [n % 8]; to be logged, not state
    uint64_t foreign_intents{0};
    int64_t last_quote_mid{0};
    uint64_t last_quote_ns{0};
    // RSK-03: tracked deterministically from recorded inputs (health + ts) so live core and
    // offline replay execute identical UNKNOWN transitions.
    uint32_t prev_venue_healthy{3U};
    uint64_t next_ack_scan_ns{0};
    uint32_t last_ack_timeout_venues{0};  // venues with timed-out orders and no reconciliation since
    // Reconciliations for refused cancels: at least this far from the last one of the venue. Those refused
    // in between share the next.
    static constexpr uint64_t kRefusedCancelGapNs = 1'000'000'000ULL;
    std::array<uint64_t, Traits::kVenues> last_recon_ns{};
    uint64_t doubted_cancels{0};
    // Position differences the operator has accepted, by venue and instrument.
    std::array<std::array<AcceptedDiff, Traits::kInstruments>, Traits::kVenues> accepted_diff{};
    // HAL-01 (Group C decision 6): credit handed to the hardware fast path.
    HwCreditLedger hw{};
    // Message limits of the account and of each connection. Every message the core causes counts, its
    // own cancels and hardware orders included. Off by default.
    risk::RateSchedule account_rate{};
    std::array<risk::RateSchedule, Traits::kVenues> venue_rate{};

    // ARC-04: fixed-capacity, pre-allocated reconciliation table so online reconciliation while
    // ARMED performs zero dynamic heap allocations (sorted on recon_end for deterministic order).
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
        std::array<uint32_t, kReconGwCap / 2> gw_active{};
        std::size_t gw_active_count{0};
        // Orders live at the moment RECONCILE_REQUEST was queued. Only these can be ghosts:
        // anything dispatched later sits behind the request in the order ring.
        std::array<uint64_t, kReconCandCap> candidates{};
        // The successor each candidate was being replaced by at that moment (0 = none). A replace
        // decided later is behind the request too: its absence from the snapshot means nothing.
        std::array<uint64_t, kReconCandCap> candidate_successors{};
        std::size_t candidate_count{0};
        uint64_t closed_before{0};  // Engine::closed_count() when it started
        // Fills of closed orders since then: the venue's list may not know them yet.
        struct LateFill {
            uint64_t clord;
            int64_t qty;
        };
        std::array<LateFill, 64> late{};
        std::size_t late_count{0};
        [[nodiscard]] int64_t late_qty(uint64_t clord) const noexcept {
            int64_t q = 0;
            for (std::size_t i = 0; i < late_count && i < late.size(); ++i) {
                q += late[i].clord == clord ? late[i].qty : 0;
            }
            return late_count > late.size() ? INT32_MAX : q;  // too many to tell: any fill may be newer
        }

        [[nodiscard]] static std::size_t hash_key(uint64_t k) noexcept {
            k ^= k >> 31;
            k *= 0x9E3779B97F4A7C15ULL;
            return static_cast<std::size_t>(k >> 40) & kReconMask;
        }
        void clear() noexcept {
            gw_active_count = 0;
            candidate_count = 0;
            late_count = 0;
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
        [[nodiscard]] const protocol::ExecutionReport* gw_report(uint64_t clord) const noexcept {
            std::size_t i = hash_key(clord);
            for (std::size_t n = 0; n < kReconGwCap; ++n) {
                const GwSlot& s = gw_slots[i];
                if (s.gen != gen) {
                    return nullptr;
                }
                if (s.clord == clord) {
                    return &s.report;
                }
                i = (i + 1U) & kReconMask;
            }
            return nullptr;
        }
        [[nodiscard]] bool has_gw(uint64_t clord) const noexcept { return gw_report(clord) != nullptr; }
    };
    std::unique_ptr<Recon[]> recon;

    explicit TradingCore(const TradingCoreConfig& cfg = {}) : recon(std::make_unique<Recon[]>(kVenues)) {
        configure(cfg);
    }

    // (Re)configure: limits, gates, venues. Clears nothing but the configuration.
    void configure(const TradingCoreConfig& cfg) {
        cfg_ = cfg;
        for (uint16_t s = 0; s < cfg.strategy_slots && s < Traits::kStrategies; ++s) {
            eng.configure_strategy(s, cfg.strategy_limits);
        }
        eng.set_account_limits(cfg.account);
        eng.set_stp_policy(cfg.stp_policy);
        eng.set_atomic_replace(cfg.atomic_replace);
        eng.enable_inline_risk(cfg.tier1);
        if (cfg.tier1) {
            eng.configure_instrument_risk(cfg.instrument_id, cfg.tier1_instrument);
        }
        const uint8_t nv = cfg.venues == 0 ? 1 : (cfg.venues > kVenues ? static_cast<uint8_t>(kVenues) : cfg.venues);
        sor.set_venue_count(nv);
        for (uint8_t v = 0; v < nv && v < 2; ++v) {
            sor.venue(v).taker_fee_x = cfg.taker_fee_x[v];
            sor.venue(v).latency_ns = cfg.venue_latency_ns[v];
            sor.venue(v).healthy = true;
        }
    }

    // Back to a freshly constructed core (TradingPipeline::reset): every order, ledger, counter
    // and reconciliation is dropped; trading is DISARMED.
    void reset(const TradingCoreConfig& cfg) {
        eng.reset();
        sor = exec::SmartOrderRouter<2>{};
        local_seq = 0;
        ghosts = 0;
        orphans = 0;
        dropcopy_applied = 0;
        consec_rejects = {};
        reject_breaker_trips = 0;
        dropcopy_seen = 0;
        dropcopy_deferred = 0;
        recon_leaves_breaks = 0;
        late_fills = 0;
        taken_back = 0;
        taken_back_unseen = 0;
        foreign_intents = 0;
        last_quote_mid = 0;
        last_quote_ns = 0;
        prev_venue_healthy = 3U;
        next_ack_scan_ns = 0;
        last_ack_timeout_venues = 0;
        last_recon_ns = {};
        doubted_cancels = 0;
        accepted_diff = {};
        hw = HwCreditLedger{};
        account_rate = {};
        venue_rate = {};
        limited_ = false;
        clock_ns_ = 0;
        for (unsigned v = 0; v < kVenues; ++v) {
            recon[v].active = false;
            recon[v].clear();
        }
        epoch_ = 1;
        restoring_ = false;
        configure(cfg);
    }

    [[nodiscard]] const TradingCoreConfig& config() const noexcept { return cfg_; }
    [[nodiscard]] uint32_t instrument() const noexcept { return cfg_.instrument_id; }

    // HA fencing epoch stamped into every order's header.seq (SUP-04).
    void set_epoch(uint64_t e) noexcept { epoch_ = e == 0 ? 1 : e; }
    [[nodiscard]] uint64_t epoch() const noexcept { return epoch_; }

    // Time of the input about to be applied (its WAL timestamp). Reports and controls carry no time of
    // their own, but the cancels they cause count against the message limits from now on.
    void advance(uint64_t now) noexcept { clock_ns_ = std::max(clock_ns_, now); }

    [[nodiscard]] bool rate_limited() const noexcept { return limited_; }
    // Earliest time a NEW / REPLACE may go to `venue`. Every armed hardware rule may send one message.
    [[nodiscard]] uint64_t openings_from(unsigned venue) const noexcept {
        const uint32_t armed = hw.used();
        return std::max(account_rate.open_from(armed), venue_rate[venue].open_from(venue == 0 ? armed : 0U));
    }

    // One market snapshot the core read: SOR quote, collar reference (BBO mid), Tier 1 market
    // data health and the loss limit mark (a strategy over its max_loss_ticks is killed and its
    // orders canceled via `s`).
    template <class Sink>
    void quote(const protocol::MarketBook5Snapshot& ms, uint64_t now, Sink& s) {
        const bool stale = (ms.header.flags & protocol::FLAG_STALE) != 0;
        const uint32_t inst = cfg_.instrument_id;
        eng.set_now(now);
        // Its age counts from when md-gw received it: it may have waited in the ring.
        const uint64_t received = ms.header.ts_ns != 0 ? std::min(ms.header.ts_ns, now) : now;
        if (ms.bid_levels && ms.ask_levels) {
            const int64_t mid = (ms.bids[0].price_ticks + ms.asks[0].price_ticks) / 2;
            if (!stale) {
                sor.update_quote(0, ms.bids[0].price_ticks, ms.bids[0].qty, ms.asks[0].price_ticks, ms.asks[0].qty, received);
                last_quote_mid = mid;
                last_quote_ns = received;
                eng.set_reference_price(inst, mid);
                (void)eng.mark_to_market(inst, mark_of(ms), dispatcher(s));
            }
            eng.on_market_data(inst, mid, received, stale);
        } else if (stale) {
            eng.set_md_stale(inst);
        }
    }

    template <class Sink>
    auto dispatcher(Sink& s, uint64_t now = 0) {
        return [this, &s, now](const CoreAction& a) {
            if (restoring_) {
                return;  // journal restore: the WAL records that follow carry these actions
            }
            auto o = a.order;
            o.header.seq = ha::make_fenced_seq(epoch_, ++local_seq);
            if (a.kind == CoreAction::Kind::SEND_CANCEL && rate_limited()) {
                o.header.ts_ns = std::max(now, clock_ns_);  // the gateway tells how long it has waited
            }
            const bool is_new = a.kind == CoreAction::Kind::SEND_NEW;
            const bool opening = is_new || a.kind == CoreAction::Kind::SEND_REPLACE;
            if (is_new) {
                ++sor.venue(o.header.src_id).outstanding;
            }
            if (!s.order(o, opening)) {
                if (is_new) {
                    (void)close_ghost(o.client_order_id);
                    auto r = exec::make_exec_report(o.client_order_id, 0, protocol::ExecType::REJECTED,
                                                    protocol::OrderStatus::REJECTED, 0, 0, 0, o.instrument_id, o.side,
                                                    now, o.header.src_id);
                    r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::TRADING_LOCKED);
                    notify(s, r, o.strategy_id);
                } else if (opening) {
                    (void)eng.revert_unsent_replace(o.orig_client_order_id, [](const CoreAction&) {});
                    replace_undone(o.orig_client_order_id, o.client_order_id, protocol::RejectReason::TRADING_LOCKED,
                                   now, s);
                }
            } else {
                count_message(o, std::max(now, clock_ns_));
            }
        };
    }

    // Reason of a replace undone by reconciliation. restore() recognises the undo by it, together
    // with a successor that is still in flight there: a replace the gateway refused for the same
    // reason (view full) was already closed by the recorded report.
    static constexpr protocol::RejectReason kUndoneByRecon = protocol::RejectReason::NO_ROUTE;

    // The core undid a replace the venue never got. The strategy still waits for an answer.
    template <class Sink>
    void replace_undone(uint64_t orig, uint64_t successor, protocol::RejectReason why, uint64_t now, Sink& s) {
        const CoreOrder* o = eng.order(orig);
        if (o == nullptr) {
            return;
        }
        auto r = exec::make_exec_report(orig, successor, protocol::ExecType::CANCEL_REJECTED,
                                        protocol::OrderStatus::NONE, 0, 0, 0, o->instrument, o->side, now, o->venue);
        r.reject_reason = static_cast<uint8_t>(why);
        notify(s, r, o->strategy);
    }

    template <class Sink>
    void notify(Sink& s, const protocol::ExecutionReport& r, int32_t owner) {
        if (owner >= 0 && static_cast<std::size_t>(owner) < Traits::kStrategies) {
            s.notify(r, owner);
        }
    }

    // Cancels decided at that time or later may still be held back by the gateway (message limits).
    [[nodiscard]] static std::array<uint64_t, 2> held_since(uint32_t healthy, uint64_t now) noexcept {
        std::array<uint64_t, 2> since{};
        for (unsigned v = 0; v < 2; ++v) {
            const uint32_t w = (healthy >> health_wait_shift(v)) & kHealthWaitMax;
            const uint64_t age = w * kHealthWaitUnitNs;
            since[v] = w == 0 ? risk::kRateNever : w == kHealthWaitMax || age >= now ? 0U : now - age;
        }
        return since;
    }

    // Ack timeouts are looked for whenever an intent arrives. True when none came for a while and that
    // would change something: the caller then records and applies a clock_input(). Silent strategies
    // without an overdue order (or a cancel held back by the gateway) cost nothing in the WAL.
    [[nodiscard]] bool clock_due(uint32_t healthy, uint64_t now) const noexcept {
        return cfg_.ack_timeout_ns != 0 && now >= next_ack_scan_ns + kAckScanNs &&
               (eng.ack_scan_due(now, cfg_.ack_timeout_ns, held_since(healthy, now)) ||
                eng.stopped_cancel_due(now, kStoppedCancelRetryNs));
    }

    template <class Sink>
    void intent(const CoreInput& in, uint64_t now, Sink& s) {
        advance(now);
        eng.set_now(now);
        for (unsigned v = 0; v < kVenues && v < 2; ++v) {
            const bool up = (in.healthy & (1U << v)) != 0;
            sor.venue(v).healthy = up;
            if (((prev_venue_healthy & (1U << v)) != 0) && !up) {
                (void)eng.mark_venue_unknown(static_cast<uint8_t>(v));
            }
        }
        prev_venue_healthy = in.healthy & 3U;
        if (cfg_.ack_timeout_ns != 0 && now >= next_ack_scan_ns) {
            next_ack_scan_ns = now + kAckScanNs;
            last_ack_timeout_venues |= eng.mark_ack_timeouts(now, cfg_.ack_timeout_ns, held_since(in.healthy, now));
            (void)eng.cancel_stopped(now, kStoppedCancelRetryNs, dispatcher(s, now));
        }
        if (LLTS_UNLIKELY(in.ring == kClockRing)) {
            return;  // no strategy sent this
        }
        auto x = in.order;
        if (cfg_.rings != 0 && x.strategy_id % cfg_.rings != in.ring) {
            ++foreign_intents;  // a process may only trade its own strategy ids
            return;
        }
        auto reject = [&](protocol::RejectReason why, uint64_t retry_ns = 0) {
            const bool change = x.action == static_cast<uint8_t>(protocol::OrderAction::REPLACE);
            // A refused REPLACE leaves the original untouched: report it like a refused cancel, with
            // the successor id in exec_id (see report()).
            auto r = exec::make_exec_report(change ? x.orig_client_order_id : x.client_order_id,
                                            change ? x.client_order_id : 0,
                                            change ? protocol::ExecType::CANCEL_REJECTED : protocol::ExecType::REJECTED,
                                            change ? protocol::OrderStatus::NONE : protocol::OrderStatus::REJECTED, 0,
                                            0, 0, x.instrument_id, x.side, now, x.header.src_id);
            r.reject_reason = static_cast<uint8_t>(why);
            // Over the core's own rate limit: when to try again, in the price field, which is 0 in
            // every other rejection. The id was not used, so the same intent may be sent again. A
            // venue's THROTTLED carries 0: that id is spent.
            r.last_price_ticks = static_cast<int64_t>(retry_ns);
            notify(s, r, x.strategy_id);
        };
        const bool opening = x.action == static_cast<uint8_t>(protocol::OrderAction::NEW) ||
                             x.action == static_cast<uint8_t>(protocol::OrderAction::REPLACE);
        if (opening && !in.enabled) {
            return reject(protocol::RejectReason::TRADING_LOCKED);
        }
        if (x.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
            int venue = -1;
            if (sor.venue_count() <= 1) {
                venue = sor.venue(0).healthy ? 0 : -1;
            } else if (x.tif == static_cast<uint8_t>(protocol::TimeInForce::IOC)) {
                std::array<exec::RouteSlice, 2> sl{};
                if (sor.route_marketable(static_cast<protocol::Side>(x.side), x.price_ticks, x.qty, now, sl) > 0) {
                    venue = sl[0].venue;
                }
            } else {
                venue = sor.route_passive(now);
            }
            if (venue < 0) {
                x.header.src_id = 0;
                return reject(sor.venue_count() <= 1 ? protocol::RejectReason::NO_ROUTE : protocol::RejectReason::NONE);
            }
            x.header.src_id = static_cast<uint16_t>(venue);
        }
        if ((in.healthy & kHealthMdStale) != 0) {
            eng.set_md_stale(cfg_.instrument_id);
        } else if (last_quote_ns != 0) {
            eng.on_market_data(cfg_.instrument_id, last_quote_mid, last_quote_ns, false);
        }
        if (rate_limited() && opening) {
            unsigned venue = x.header.src_id;
            if (x.action == static_cast<uint8_t>(protocol::OrderAction::REPLACE)) {
                const CoreOrder* o = eng.order(x.orig_client_order_id);
                venue = o != nullptr ? o->venue : 0U;
            }
            eng.set_rate_gate(openings_from(venue < kVenues ? venue : 0U));
        }
        const auto rej = eng.on_intent(x, now, dispatcher(s, now));
        if (rej != protocol::RejectReason::NONE) {
            reject(rej, opening && rej == protocol::RejectReason::THROTTLED ? eng.throttled_until_ns() : 0);
        }
    }

    // A venue may refuse a replace by refusing the replacement id (REJECTED on the successor, which
    // never became an order). That is a refused replace of the original; everything below, and the
    // strategy, sees it in the one canonical form.
    [[nodiscard]] protocol::ExecutionReport canonical_report(const protocol::ExecutionReport& r) const noexcept {
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        if (LLTS_LIKELY(et != protocol::ExecType::REJECTED && et != protocol::ExecType::CANCEL_REJECTED)) {
            return r;
        }
        const CoreOrder* o = eng.order(r.client_order_id);
        if (o == nullptr || o->state != CoreOrderState::PENDING_SUCCESSOR) {
            return r;
        }
        auto c = r;
        c.client_order_id = o->pred_clord;
        c.exec_type = static_cast<uint8_t>(protocol::ExecType::CANCEL_REJECTED);
        c.order_status = static_cast<uint8_t>(protocol::OrderStatus::NONE);
        return c;
    }

    template <class Sink>
    void report(const protocol::ExecutionReport& raw, Sink& s) {
        eng.set_now(raw.header.ts_ns);
        protocol::ExecutionReport r = canonical_report(raw);
        const auto* o = eng.order(r.client_order_id);
        const auto owner = eng.owner_of(r.client_order_id);
        const bool terminal = o && is_terminal(o->state);
        const uint8_t venue = o ? o->venue : 0;
        const auto et0 = static_cast<protocol::ExecType>(r.exec_type);
        // A fill applied before (gateway redelivery, or the drop copy got there first) is never passed to
        // the strategy a second time, nor one that is not counted because its ExecID was used for another.
        const bool dup_fill = (et0 == protocol::ExecType::FILL || et0 == protocol::ExecType::PARTIAL_FILL) &&
                              !fresh(eng.match_exec(r));
        // CANCEL_REJECTED answers a cancel or a replace; the wire often does not say which. Only the
        // core knows (one change per order in flight), and the strategy side cannot guess: the
        // core also cancels on its own. So a refused replace leaves here naming its successor in
        // exec_id, like REPLACED does; a refused cancel keeps exec_id 0.
        const uint64_t refused = et0 == protocol::ExecType::CANCEL_REJECTED ? eng.pending_replacement(r.client_order_id) : 0;
        // DUPLICATE_ORDER refuses a second NEW (e.g. one a restarted gateway read again), not the order
        // that already has the id: that one goes on. Never answered itself -> its ack timeout reconciles it.
        const bool unanswered = o != nullptr && o->state == CoreOrderState::PENDING_NEW;
        const bool second = et0 == protocol::ExecType::REJECTED && o != nullptr && !terminal &&
                            r.reject_reason == static_cast<uint8_t>(protocol::RejectReason::DUPLICATE_ORDER) &&
                            (!unanswered || cfg_.ack_timeout_ns != 0);
        const bool doubted = et0 == protocol::ExecType::CANCEL_REJECTED && doubt_cancel(r, venue);
        const bool applied = !second && !doubted && eng.on_exec(r, dispatcher(s));
        if (LLTS_UNLIKELY(applied && terminal)) {
            ++late_fills;
            if (Recon& rc = recon[venue < kVenues ? venue : 0U]; rc.active && rc.late_count++ < rc.late.size()) {
                rc.late[rc.late_count - 1U] = {r.client_order_id, r.last_qty};
            }
        }
        if (o != nullptr && r.side == 0) {
            r.side = o->side;  // OUCH does not say; the strategy side may no longer have the order
        }
        if (!second && !dup_fill && (applied || !terminal)) {
            if (applied && refused != 0) {
                auto named = r;
                named.exec_id = refused;
                notify(s, named, owner);
            } else {
                notify(s, r, owner);
            }
        }
        if (applied && o && !terminal && is_terminal(o->state) && o->state != CoreOrderState::REPLACED) {
            auto& count = sor.venue(venue).outstanding;
            if (count) {
                --count;
            }
        }
        const auto et = static_cast<protocol::ExecType>(raw.exec_type);  // the breaker counts what the venue sent
        if (applied && (et == protocol::ExecType::FILL || et == protocol::ExecType::PARTIAL_FILL)) {
            (void)eng.recheck_loss(dispatcher(s));  // loss limit at the last mark, after the fill
        }
        if ((applied || (second && unanswered)) && cfg_.max_consecutive_rejects != 0 && owner >= 0 &&
            static_cast<std::size_t>(owner) < Traits::kStrategies && venue < Traits::kVenues) {
            const auto sid = static_cast<uint16_t>(owner);
            auto& run = consec_rejects[static_cast<std::size_t>(sid) * Traits::kVenues + venue];
            if ((r.header.flags & protocol::FLAG_STALE) != 0) {
                // ord-gw refused it as too old: it never reached the venue, which rejected nothing
            } else if (et == protocol::ExecType::REJECTED) {
                if (++run >= cfg_.max_consecutive_rejects) {
                    run = 0;
                    if (!eng.strategy_killed(sid)) {
                        (void)eng.kill_strategy(sid, true, dispatcher(s));
                        ++reject_breaker_trips;
                    }
                }
            } else if (et == protocol::ExecType::NEW_ACK || et == protocol::ExecType::FILL ||
                       et == protocol::ExecType::PARTIAL_FILL) {
                run = 0;
            }
        }
    }

    bool doubt_cancel(const protocol::ExecutionReport& r, uint8_t venue) noexcept {
        if (r.reject_reason != static_cast<uint8_t>(protocol::RejectReason::UNKNOWN_ORDER) ||
            cfg_.refused_cancel_wait_ns == 0 || cfg_.ack_timeout_ns == 0 || venue >= kVenues) {
            return false;
        }
        const uint64_t now = eng.now();
        const uint64_t next = last_recon_ns[venue] == 0 ? 0 : last_recon_ns[venue] + kRefusedCancelGapNs;
        const uint64_t due = std::min(std::max(now + cfg_.refused_cancel_wait_ns, next), now + cfg_.ack_timeout_ns);
        if (!eng.doubt_cancel(r.client_order_id, due, cfg_.ack_timeout_ns)) {
            return false;
        }
        ++doubted_cancels;
        return true;
    }

    // Is this fill to be counted: a new ExecID, or one that was used for another order before?
    [[nodiscard]] static bool fresh(typename Engine::ExecMatch m) noexcept {
        return m == Engine::ExecMatch::NEW || m == Engine::ExecMatch::OTHER_ORDER;
    }

    // GW-01: one fill from venue v's drop copy (exchange truth, independent of the gateway). It is
    // applied exactly like a gateway report when the order is a live order of that venue and the
    // fill id is new; the gateway's copy then de-duplicates. That includes a replace successor
    // whose REPLACED has not arrived: a fill of it proves the replace, so on_exec() completes the
    // replace first. REPLACED may never arrive (the session died), and reconciliation, which finds
    // neither order open, would then close the original without the fill. Only a fill gets here;
    // a refused successor never completes anything. A closed order takes a fill as long as it had
    // something left. Anything the core cannot attribute safely (unknown order, another venue) is left
    // to the gateway path and to reconciliation.
    template <class Sink>
    bool drop_copy(unsigned v, const protocol::ExecutionReport& r, Sink& s) {
        const auto et = static_cast<protocol::ExecType>(r.exec_type);
        if (et != protocol::ExecType::FILL && et != protocol::ExecType::PARTIAL_FILL) {
            return false;
        }
        const CoreOrder* o = eng.order(r.client_order_id);
        const auto match = eng.match_exec(r);
        if (LLTS_UNLIKELY(match == Engine::ExecMatch::CONFLICT && (o != nullptr || !is_hw_clord(r.client_order_id)))) {
            eng.note_conflict(r);  // (a hardware order may not be on record yet: the gateway's copy decides)
            return false;
        }
        if (match == Engine::ExecMatch::REPEATED) {
            ++dropcopy_seen;
            return false;
        }
        const bool unproven = o != nullptr && o->state == CoreOrderState::PENDING_SUCCESSOR && r.last_qty <= 0;
        const bool closed = o != nullptr && is_terminal(o->state) &&
                            (r.exec_id == 0 || r.last_qty <= 0 || eng.closed_leaves(r.client_order_id) <= 0);
        if (o == nullptr || closed || unproven || o->venue != v) {
            ++dropcopy_deferred;
            return false;
        }
        ++dropcopy_applied;
        report(r, s);
        return true;
    }

    [[nodiscard]] uint32_t reject_breaker() const noexcept { return cfg_.max_consecutive_rejects; }
    [[nodiscard]] uint64_t refused_cancel_wait_ns() const noexcept { return cfg_.refused_cancel_wait_ns; }

    // ---- HAL-01 (Group C decision 6): hardware credit (see hw_credit.hpp) ------------------
    // Free headroom for a new hardware instance under the account limit, counting live orders
    // and every quota already handed to the hardware.
    [[nodiscard]] int64_t hw_headroom(protocol::Side side) const noexcept {
        const uint32_t inst = cfg_.instrument_id;
        const auto& l = eng.account_limits();
        const int64_t pos = eng.account_position(inst);
        if (side == protocol::Side::BUY) {
            return l.max_long_pos - (pos + eng.account_pending_buy(inst) + hw.reserved_buy);
        }
        return l.max_short_pos - (-pos + eng.account_pending_sell(inst) + hw.reserved_sell);
    }
    // A bank flip the core published: every older instance is frozen; an armed rule reserves
    // its whole quota. Returns false when there is no free instance (never published then).
    bool hw_publish(const HwPublish& p) noexcept {
        HwRuleInstance* fresh = nullptr;
        if (p.arm != 0) {
            for (auto& i : hw.inst) {
                if (i.used == 0) {
                    fresh = &i;
                    break;
                }
            }
            if (fresh == nullptr) {
                return false;
            }
        }
        for (auto& i : hw.inst) {
            if (i.used != 0 && i.freeze_version == 0) {
                i.freeze_version = p.version;
            }
        }
        hw.bank_version = p.version;
        hw.active_bank = p.bank;
        ++hw.publishes;
        hw.resyncs += p.arm == 0 ? 1U : 0U;
        if (fresh != nullptr) {
            *fresh = HwRuleInstance{p.version, 0, p.slot, p.side, p.strategy_id, 1, p.quota, 0};
            (p.side == static_cast<uint8_t>(protocol::Side::BUY) ? hw.reserved_buy : hw.reserved_sell) += p.quota;
        }
        hw_sync_reserved();
        return true;
    }
    // One device audit event, in ring order.
    void hw_audit(const protocol::HwAuditEvent& e) noexcept {
        ++hw.audits;
        const auto code = static_cast<protocol::HwAuditCode>(e.audit_code);
        const uint32_t version = static_cast<uint32_t>(e.trigger_rule_id >> 16);
        switch (code) {
            case protocol::HwAuditCode::RULE_FIRED: {
                account_rate.open(clock_ns_);
                venue_rate[0].open(clock_ns_);
                HwRuleInstance* in = hw.find(version, static_cast<uint8_t>(e.trigger_rule_id & 0xFFFFU));
                if (in == nullptr) {
                    ++hw.unmatched_fires;
                    break;
                }
                protocol::OrderIntent oi{};
                oi.header = protocol::make_header<protocol::OrderIntent>(0, e.hw_ts_ns, 0);
                oi.client_order_id = e.client_order_id;
                oi.price_ticks = e.price_ticks;
                oi.qty = e.qty;
                oi.instrument_id = e.instrument_id;
                oi.side = in->side;
                oi.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
                oi.strategy_id = in->strategy_id;
                if (eng.restore_order(oi)) {
                    ++sor.venue(0).outstanding;
                    ++hw.fired_orders;
                }
                in->fired += e.qty;
                (in->side == static_cast<uint8_t>(protocol::Side::BUY) ? hw.reserved_buy : hw.reserved_sell) -= e.qty;
                hw.release(*in);  // one-shot: the device disabled the rule when it fired
                break;
            }
            case protocol::HwAuditCode::BANK_COMMIT:
                for (auto& i : hw.inst) {
                    if (i.used != 0 && i.freeze_version != 0 && i.freeze_version <= version) {
                        hw.release(i);
                    }
                }
                break;
            case protocol::HwAuditCode::RISK_BLOCKED:
                ++hw.blocked;
                break;
            case protocol::HwAuditCode::WATCHDOG_TRIP:
                ++hw.watchdog_trips;
                break;
            case protocol::HwAuditCode::KILL_ASSERTED:
                ++hw.kills;
                break;
            default:
                break;
        }
        hw_sync_reserved();
    }
    void hw_sync_reserved() noexcept { eng.set_hw_reserved(cfg_.instrument_id, hw.reserved_buy, hw.reserved_sell); }

    // Only for commands the live core recorded as CONTROL_APPLIED. Whether a command applies
    // (e.g. ARM after back-pressure) depends on live supervisor state; that decision is data.
    template <class Sink>
    void control(const protocol::ControlCommand& c, Sink& s) {
        eng.set_now(c.header.ts_ns);
        const auto t = static_cast<protocol::ControlCmdType>(c.cmd_type);
        const bool strategy = c.scope == static_cast<uint8_t>(protocol::ControlScope::STRATEGY);
        switch (t) {
            case protocol::ControlCmdType::STRATEGY_FAULTED:
                for_each_sid_of(c.target_id, [&](uint16_t sid) { (void)eng.mass_cancel_strategy(sid, dispatcher(s)); });
                break;
            case protocol::ControlCmdType::ARM_TRADING:
                if (strategy) {
                    for_each_sid_of(c.target_id, [&](uint16_t sid) {
                        eng.set_strategy_state(sid, StrategyState::ACTIVE);
                        // A kill (loss limit, reject breaker) is lifted by the operator only. The
                        // supervisor arms every strategy again after a process restart: that ends the
                        // FAULTED state and nothing else.
                        if (c.header.src_id != kControlFromSupervisor) {
                            eng.clear_strategy_kill(sid);
                        }
                    });
                } else {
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
            case protocol::ControlCmdType::MASS_CANCEL_STRATEGY:
                // Kill flag + cancel every live order of one strategy (operator / pipeline kill
                // switch); unlike STRATEGY_FAULTED the strategy stays ACTIVE (cancels pass).
                if (c.target_id < Traits::kStrategies) {
                    (void)eng.kill_strategy(static_cast<uint16_t>(c.target_id), c.value_ticks != 0, dispatcher(s));
                }
                break;
            case protocol::ControlCmdType::KILL_SWITCH:
                apply_kill_gate(c);
                // Stopping one strategy also takes its orders away, like every other way to stop it.
                if (strategy && c.value_ticks != 1 && c.target_id < Traits::kStrategies) {
                    (void)eng.cancel_strategy(static_cast<uint16_t>(c.target_id), dispatcher(s));
                }
                break;
            case protocol::ControlCmdType::UPDATE_PARAM:
                // Recorded parameters (replay and snapshots see the same value as the live core).
                if ((c.target_id & 0xFFU) == kParamAcceptedDiff) {
                    const uint32_t v = (c.target_id >> 8U) & 0xFFU, inst = c.target_id >> 16U;
                    if (v < kVenues && inst < Traits::kInstruments) {
                        accepted_diff[v][inst] =
                            c.param0 == 0 ? AcceptedDiff{} : AcceptedDiff{c.value_ticks, c.param0, c.header.ts_ns};
                    }
                } else if (c.target_id == kParamRejectBreaker && c.value_ticks >= 0) {
                    cfg_.max_consecutive_rejects = static_cast<uint32_t>(c.value_ticks);
                } else if (c.target_id == kParamRefusedCancelWait && c.value_ticks >= 0) {
                    cfg_.refused_cancel_wait_ns = static_cast<uint64_t>(c.value_ticks);
                } else if (c.target_id == kParamMaxLoss && c.value_ticks >= 0) {
                    for (uint16_t sid = 0; sid < cfg_.strategy_slots && sid < Traits::kStrategies; ++sid) {
                        risk::RiskLimits l = eng.strategy_limits(sid);
                        l.max_loss_ticks = c.value_ticks;
                        eng.update_strategy_limits(sid, l);
                    }
                } else if (c.target_id == kParamStrategyRate && c.value_ticks >= 0) {
                    for (uint16_t sid = 0; sid < cfg_.strategy_slots && sid < Traits::kStrategies; ++sid) {
                        if (c.param0 != 0 && c.param0 != sid + 1U) {
                            continue;
                        }
                        risk::RiskLimits l = eng.strategy_limits(sid);
                        l.max_msgs_per_sec = static_cast<uint64_t>(c.value_ticks);
                        l.burst = c.param1;
                        eng.update_strategy_limits(sid, l);
                    }
                } else if (c.target_id == kParamAccountRate || c.target_id == kParamVenueRate) {
                    const risk::RateLimit l{static_cast<uint32_t>(c.value_ticks), static_cast<uint32_t>(c.param1),
                                            c.param0};
                    if (c.value_ticks < 0 || c.value_ticks > risk::kMaxRateLimit || !l.valid()) {
                        break;
                    }
                    if (c.target_id == kParamAccountRate) {
                        account_rate.configure(l, clock_ns_);
                    } else {
                        for (auto& v : venue_rate) {
                            v.configure(l, clock_ns_);
                        }
                    }
                    limited_ = account_rate.on() || venue_rate[0].on();
                    eng.set_recall_replaces(limited_);
                    if (!rate_limited()) {
                        eng.set_rate_gate(0);
                    }
                }
                break;
            default:
                break;  // RECONCILE_REQUEST: the RECON_REQUEST record that follows carries it
        }
    }

    // Strategy ids owned by process / ring `target` (just `target` without ring binding).
    template <typename Fn>
    void for_each_sid_of(uint32_t target, Fn&& fn) {
        if (cfg_.rings == 0) {
            if (target < Traits::kStrategies) {
                fn(static_cast<uint16_t>(target));
            }
            return;
        }
        if (target >= cfg_.rings) {
            return;
        }
        for (uint32_t sid = target; sid < Traits::kStrategies; sid += cfg_.rings) {
            fn(static_cast<uint16_t>(sid));
        }
    }

    void start_recon(const protocol::ControlCommand& req) {
        if (req.target_id >= kVenues) {
            return;
        }
        Recon& rc = recon[req.target_id];
        rc.active = true;
        rc.request = req.command_id;
        last_ack_timeout_venues &= ~(1U << req.target_id);  // what timed out so far is part of this one
        last_recon_ns[req.target_id] = eng.now();
        rc.clear();
        rc.closed_before = eng.closed_count();
        eng.for_each_live([&](const CoreOrder& o) {
            if (o.venue == req.target_id && rc.candidate_count < kReconCandCap) {
                rc.candidates[rc.candidate_count] = o.clord;
                rc.candidate_successors[rc.candidate_count++] = eng.pending_replacement(o.clord);
            }
        });
    }

    void recon_row(unsigned v, const protocol::ExecutionReport& r) {
        // exec_id: the request it answers. What is left of an earlier answer describes the past.
        if (v < kVenues && recon[v].active && r.exec_id == recon[v].request) {
            recon[v].insert_gw(r.client_order_id, r);
        }
    }

    template <class Sink>
    bool recon_end(unsigned v, const protocol::ControlCommand& end, uint64_t now, Sink& s) {
        if (v >= kVenues || !recon[v].active || recon[v].request != end.command_id) {
            return false;
        }
        eng.set_now(now);
        Recon& rc = recon[v];
        for (std::size_t ci = 0; ci < rc.candidate_count; ++ci) {
            const uint64_t clord = rc.candidates[ci];
            const CoreOrder* lo = eng.order(clord);
            if (lo == nullptr || is_terminal(lo->state)) {
                continue;  // resolved by a report that preceded the snapshot
            }
            // RSK-10: a replace the gateway never saw (successor absent from its view) is undone.
            if (const uint64_t succ = eng.pending_replacement(clord);
                succ != 0 && succ == rc.candidate_successors[ci] && !rc.has_gw(succ) &&
                eng.revert_unsent_replace(clord, dispatcher(s))) {
                replace_undone(clord, succ, kUndoneByRecon, now, s);
            }
            const auto* row = rc.gw_report(clord);
            // The venue holds the successor of a replace that was in flight then: its REPLACED is lost.
            if (const uint64_t succ = eng.pending_replacement(clord); succ != 0 && succ == rc.candidate_successors[ci]) {
                if (const auto* held = rc.gw_report(succ); held != nullptr && held->leaves_qty > 0) {
                    if (row != nullptr) {
                        ++recon_leaves_breaks;  // never both: nothing to conclude, both stay reserved
                    } else {
                        adopt_successor(*lo, *held, now, s);
                    }
                    continue;
                }
            }
            if (row != nullptr) {
                // As of the snapshot the core has applied every report the venue sent before it, so
                // more leaves here than at the venue means a fill the core never saw. (Fewer is
                // normal: the drop copy may already have delivered fills after the snapshot.)
                if (lo->state != CoreOrderState::UNKNOWN && lo->leaves > row->leaves_qty) {
                    ++recon_leaves_breaks;
                }
                continue;  // live at the venue
            }
            // Ghost: journaled but the gateway never received it.
            const auto corr = exec::make_exec_report(clord, 0, protocol::ExecType::REJECTED,
                                                     protocol::OrderStatus::REJECTED, 0, 0, 0, cfg_.instrument_id, 0,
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
            if (const CoreOrder* known = eng.order(clord); known != nullptr) {
                if (is_terminal(known->state)) {
                    take_back(*known, rc, r, now, s);
                    continue;
                }
                (void)eng.resolve_unknown_live(clord);  // the gateway holds it live: no longer UNKNOWN
                (void)eng.send_owed_cancel(clord, dispatcher(s));  // decided before a core restart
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
            if (eng.adopt_order(oi)) {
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

    // The venue lists `o`, which is closed here. If it was closed since the reconciliation started, by a
    // fill or a cancel, the list is just older. Otherwise the core was wrong: like an orphan, the order is
    // managed again and canceled. (An order with a replace in flight is not closed: see adopt_successor.)
    template <class Sink>
    void take_back(const CoreOrder& o, const Recon& rc, const protocol::ExecutionReport& held, uint64_t now, Sink& s) {
        const uint64_t clord = o.clord;
        const int64_t ledger = eng.closed_leaves(clord);
        // Less in the ledger than at the venue: either fills since the list was made, or a real difference.
        const int64_t open = std::max<int64_t>(held.leaves_qty - rc.late_qty(clord), std::min<int64_t>(ledger, held.leaves_qty));
        if (open <= 0 || (o.state != CoreOrderState::REJECTED && eng.closed_since(clord, rc.closed_before))) {
            return;
        }
        protocol::OrderIntent oi{};
        oi.header = protocol::make_header<protocol::OrderIntent>(0, now, o.venue);
        oi.client_order_id = clord;
        oi.price_ticks = o.price;
        oi.qty = open;
        oi.instrument_id = o.instrument;
        oi.side = o.side;
        oi.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
        oi.strategy_id = static_cast<uint8_t>(o.strategy);
        last_taken_back[taken_back % last_taken_back.size()] = TakenBack{clord, ledger, held.leaves_qty};
        if (adopt_closed(oi)) {
            s.record(Kind::ADOPT_ORDER, oi);
            (void)eng.request_cancel(clord, 0xFFFF, dispatcher(s));
        }
    }
    bool adopt_closed(const protocol::OrderIntent& oi) noexcept {
        const int64_t unseen = eng.closed_leaves(oi.client_order_id) - oi.qty;
        if (!eng.take_back(oi.client_order_id, oi.qty)) {
            return false;
        }
        ++orphans;
        ++taken_back;
        taken_back_unseen += unseen > 0 ? static_cast<uint64_t>(unseen) : 0U;
        ++sor.venue(oi.header.src_id).outstanding;
        return true;
    }

    // Reconciliation found the successor of `o` at the venue and `o` gone: complete the replace as its
    // lost REPLACED would have, for the core and for the strategy. The leaves are the ledger's (new
    // total less what traded), because fills the core has yet to see are still to be subtracted. They
    // differ from the venue's if a fill never got here; the larger one is kept, so that the exposure
    // is not understated and an order the venue holds is never taken for finished.
    template <class Sink>
    void adopt_successor(const CoreOrder& o, const protocol::ExecutionReport& held, uint64_t now, Sink& s) {
        const int64_t ledger = o.repl_qty - o.cum;
        if (ledger != held.leaves_qty) {
            ++recon_leaves_breaks;
        }
        const auto owner = static_cast<int32_t>(o.strategy);
        const auto r = exec::make_exec_report(
            o.clord, o.repl_clord, protocol::ExecType::REPLACED, protocol::OrderStatus::WORKING,
            held.last_price_ticks > 0 ? held.last_price_ticks : o.repl_price, static_cast<int32_t>(o.repl_qty),
            static_cast<int32_t>(std::max<int64_t>(ledger, held.leaves_qty)), o.instrument, o.side, now, o.venue);
        if (eng.on_exec(r, dispatcher(s))) {
            notify(s, r, owner);
        }
    }

    // ---- SUP-04 / Group C decision 5: snapshot of the whole decision state -------------------
    // Only between reconciliations (the reconciliation table is transient and not saved).
    // Loading a snapshot taken after WAL record S and applying records S+1.. gives exactly the
    // state of applying 1.. (tests/test_group_c_ha.cpp checks byte-identical state).
    template <class W>
    bool save_state(W& w) const {
        if (reconciling()) {
            return false;
        }
        eng.save_state(w);
        Engine::put_all(w, sor, local_seq, ghosts, orphans, dropcopy_applied, consec_rejects, reject_breaker_trips,
                        dropcopy_seen, dropcopy_deferred, late_fills, taken_back, taken_back_unseen,
                        recon_leaves_breaks, foreign_intents, last_quote_mid, last_quote_ns, prev_venue_healthy,
                        next_ack_scan_ns, last_ack_timeout_venues, last_recon_ns, doubted_cancels, accepted_diff, cfg_, epoch_, hw, account_rate, venue_rate, limited_,
                        clock_ns_);
        return true;
    }
    template <class R>
    bool load_state(R& r) {
        for (unsigned v = 0; v < kVenues; ++v) {
            recon[v].active = false;
            recon[v].clear();
        }
        return eng.load_state(r) &&
               Engine::get_all(r, sor, local_seq, ghosts, orphans, dropcopy_applied, consec_rejects, reject_breaker_trips,
                               dropcopy_seen, dropcopy_deferred, late_fills, taken_back, taken_back_unseen,
                               recon_leaves_breaks, foreign_intents, last_quote_mid, last_quote_ns, prev_venue_healthy,
                               next_ack_scan_ns, last_ack_timeout_venues, last_recon_ns, doubted_cancels, accepted_diff, cfg_, epoch_, hw, account_rate, venue_rate,
                               limited_, clock_ns_);
    }

    [[nodiscard]] bool reconciling() const {
        for (unsigned v = 0; v < kVenues; ++v) {
            if (recon[v].active) {
                return true;
            }
        }
        return false;
    }

    // Hot restart restores committed actions only. Never re-send a NEW / REPLACE observed just
    // before a crash. Live orders are reconciled with the gateways afterwards.
    // Cancels are different: one that was decided must happen, and sending it twice is harmless.
    // Every input that decides cancels (a strategy's CANCEL, a fault, CANCEL_ALL, a rejection that
    // trips the breaker, a market mark that trips the loss limit) is therefore applied again, without
    // sending anything; mark_all_unknown() and the reconciliation then send what is still owed.
    // `ts`: the record's own time. What the dead core sent counts from then on.
    bool restore(Kind k, const uint8_t* p, uint16_t n, uint64_t id, uint64_t version, uint64_t ts = 0) {
        advance(ts);
        struct Start {
            uint64_t version, capture_id, generation, epoch;
        };
        protocol::OrderIntent o{};
        protocol::ExecutionReport r{};
        protocol::ControlCommand c{};
        CoreOnVenue<protocol::ExecutionReport> row{};
        CoreOnVenue<protocol::ControlCommand> end{};
        Start start{};
        NullCoreSink null;
        switch (k) {
            case Kind::CORE_START:
                return decode_record(p, n, start) && start.capture_id == id && start.version == version;
            case Kind::ORDER_INTENT_WAL:
            case Kind::ADOPT_ORDER:
                if (!decode_record(p, n, o) || o.header.src_id >= kVenues) {
                    return false;
                }
                if (k == Kind::ORDER_INTENT_WAL) {
                    // Every core incarnation journals with its own fencing epoch (SUP-04).
                    const uint64_t e = ha::fence_epoch_of(o.header.seq);
                    if ((o.header.seq & ha::kLocalSeqMask) != ++local_seq || e == 0) {
                        return false;
                    }
                }
                if (k == Kind::ADOPT_ORDER && eng.order(o.client_order_id) != nullptr) {
                    if (!adopt_closed(o)) {
                        return false;
                    }
                    eng.restore_cancel(o.client_order_id);  // it was taken back to be canceled
                    return true;
                }
                if (o.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
                    if (!(k == Kind::ADOPT_ORDER ? eng.adopt_order(o) : eng.restore_order(o))) {
                        return false;
                    }
                    ++sor.venue(o.header.src_id).outstanding;
                } else if (o.action == static_cast<uint8_t>(protocol::OrderAction::REPLACE)) {
                    if (!eng.restore_replace(o)) {
                        return false;
                    }
                } else {
                    eng.restore_cancel(o.client_order_id);
                }
                if (k == Kind::ORDER_INTENT_WAL) {
                    count_message(o, clock_ns_);
                }
                return true;
            case Kind::ORDER_EXEC_APPLIED:
                if (!decode_record(p, n, r)) {
                    return false;
                }
                restoring_ = true;
                report(r, null);
                restoring_ = false;
                return true;
            case Kind::DROP_COPY:
                if (!decode_record(p, n, row) || row.venue >= kVenues) {
                    return false;
                }
                restoring_ = true;
                (void)drop_copy(row.venue, row.ev, null);
                restoring_ = false;
                return true;
            case Kind::RECONCILE_CORRECTION:
                return decode_record(p, n, r) && close_ghost(r.client_order_id);
            case Kind::HW_PUBLISH: {
                HwPublish hp{};
                return decode_record(p, n, hp) && hw_publish(hp);
            }
            case Kind::HW_AUDIT: {
                protocol::HwAuditEvent he{};
                if (!decode_record(p, n, he)) {
                    return false;
                }
                hw_audit(he);
                return true;
            }

            case Kind::CONTROL_APPLIED:
                if (!decode_record(p, n, c)) {
                    return false;
                }
                // A replacement core starts DISARMED whatever the last global ARM / DISARM was.
                if (c.cmd_type != static_cast<uint16_t>(protocol::ControlCmdType::ARM_TRADING) ||
                    c.scope == static_cast<uint8_t>(protocol::ControlScope::STRATEGY)) {
                    restoring_ = true;
                    control(c, null);
                    restoring_ = false;
                }
                return true;
            case Kind::STRATEGY_INPUT: {
                CoreInput in{};
                if (!decode_record(p, n, in)) {
                    return false;
                }
                const auto& x = in.order;
                eng.set_now(x.header.ts_ns);
                if (x.action == static_cast<uint8_t>(protocol::OrderAction::CANCEL) &&
                    x.strategy_id < Traits::kStrategies &&
                    (cfg_.rings == 0 || x.strategy_id % cfg_.rings == in.ring)) {
                    (void)eng.request_cancel(
                        x.orig_client_order_id != 0 ? x.orig_client_order_id : x.client_order_id, x.strategy_id,
                        [](const CoreAction&) {});
                }
                return true;
            }
            case Kind::STRATEGY_OUTPUT: {
                CoreOutput out{};
                if (!decode_record(p, n, out)) {
                    return false;
                }
                // The reconciliation itself is not applied again (its table is transient); the replace it
                // undid or completed is known from the answer the strategy got.
                const auto& x = out.report;
                if (x.exec_type == static_cast<uint8_t>(protocol::ExecType::REPLACED) && x.exec_id != 0 &&
                    eng.pending_replacement(x.client_order_id) == x.exec_id) {
                    (void)eng.on_exec(x);
                }
                if (x.exec_type == static_cast<uint8_t>(protocol::ExecType::CANCEL_REJECTED) &&
                    x.reject_reason == static_cast<uint8_t>(kUndoneByRecon) && x.exec_id != 0 &&
                    eng.pending_replacement(x.client_order_id) == x.exec_id) {
                    (void)eng.revert_unsent_replace(x.client_order_id, [](const CoreAction&) {});
                }
                return true;
            }
            case Kind::MARKET_READ: {
                // Only the mark: quotes, reference price and md age come with the next live snapshot.
                CoreMarketRead m{};
                if (!decode_record(p, n, m)) {
                    return false;
                }
                eng.set_now(m.receive_ns);
                restoring_ = true;
                (void)eng.mark_to_market(cfg_.instrument_id, m.mark, dispatcher(null));
                restoring_ = false;
                return true;
            }
            case Kind::RECON_REQUEST:
            case Kind::CONTROL_IGNORED:
                return decode_record(p, n, c);
            case Kind::RECON_END:
                return decode_record(p, n, end);
            case Kind::RECON_ROW:
                return decode_record(p, n, row);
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

    [[nodiscard]] CoreState state() const {
        const uint32_t inst = cfg_.instrument_id;
        CoreState result{eng.account_position(inst),
                         eng.account_pending_buy(inst),
                         eng.account_pending_sell(inst),
                         eng.live_orders(),
                         local_seq,
                         eng.duplicate_execs(),
                         eng.unknown_reports(),
                         0,
                         eng.trading_armed()};
        auto mix = [&](auto x) {
            result.crc = persistence::crc32c_update(result.crc, reinterpret_cast<const uint8_t*>(&x), sizeof(x));
        };
        for (uint16_t s = 0; s < 2 && s < Traits::kStrategies; ++s) {
            mix(eng.strategy_position(s, inst));
            mix(eng.strategy_pending_buy(s, inst));
            mix(eng.strategy_pending_sell(s, inst));
            mix(eng.strategy_state(s));
            mix(eng.strategy_killed(s));
            mix(eng.open_orders(s));
            const auto& st = eng.stats(s);
            mix(st.intents);
            mix(st.accepted);
            mix(st.rejected);
            mix(st.rejected_stp);
            mix(st.mass_canceled);
            mix(st.replaces);
            mix(st.replaced);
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
        mix(dropcopy_applied);
        mix(dropcopy_seen);
        mix(dropcopy_deferred);
        mix(recon_leaves_breaks);
        mix(late_fills);
        mix(eng.exec_reuse().counted);
        mix(eng.exec_reuse().conflicts);
        mix(eng.exec_reuse().evicted);
        for (const auto& v : accepted_diff) {
            for (const AcceptedDiff& d : v) {
                if (d.record != 0) {
                    mix(d.diff);
                    mix(d.record);
                }
            }
        }
        mix(taken_back);
        mix(taken_back_unseen);
        if (rate_limited()) {
            mix(account_rate.open_from());
            for (const auto& v : venue_rate) {
                mix(v.open_from());
            }
        }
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
            mix(o.repl_clord);
        });
        return result;
    }

private:
    void count_message(const protocol::OrderIntent& o, uint64_t now) noexcept {
        if (!rate_limited() || (o.header.flags & kFlagRecallReplace) != 0) {
            return;
        }
        auto& venue = venue_rate[o.header.src_id < kVenues ? o.header.src_id : 0U];
        if (o.action == static_cast<uint8_t>(protocol::OrderAction::CANCEL)) {
            // The answer is due from when the limits let the cancel go, not from now.
            const uint64_t account_ns = account_rate.cancel(now);
            eng.cancel_delayed(o.client_order_id, now, std::max(account_ns, venue.cancel(now)));
        } else {
            account_rate.open(now);
            venue.open(now);
        }
    }

    void apply_kill_gate(const protocol::ControlCommand& c) {
        const auto g = c.value_ticks == 1 ? risk::TradingGateState::ACTIVE : risk::TradingGateState::HALTED;
        const auto scope = static_cast<protocol::ControlScope>(c.scope);
        if (scope == protocol::ControlScope::STRATEGY && c.target_id < Traits::kStrategies) {
            eng.set_strategy_gate(static_cast<uint16_t>(c.target_id), g);
        } else if (scope == protocol::ControlScope::INSTRUMENT) {
            eng.set_instrument_gate(c.target_id, g);
        } else if (scope == protocol::ControlScope::GLOBAL) {
            eng.set_account_gate(g);
        }
    }

    TradingCoreConfig cfg_{};
    uint64_t epoch_{1};
    uint64_t clock_ns_{0};
    bool restoring_{false};
    bool limited_{false};  // account_rate or venue_rate is on: asked for every message
};

// llts_node core: 4 strategy slots, 2 venues, gateway views up to sup::kGwOrderCap (2^15).
using NodeCoreTraits = TradingCoreTraits<4, 16384, 4, 2, (1U << 16), 16384>;

// TradingPipeline / backtest: one venue, small reconciliation table.
template <bool Branchless = false>
using PipelineCoreTraits = TradingCoreTraits<16, 16384, 16, 1, 1024, 1024, Branchless>;

}  // namespace llts::core
