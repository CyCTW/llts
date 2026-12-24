// Message limits of the account and the connections, in one process:
//   core      TradingCore counts everything it causes to be sent, refuses NEW / REPLACE that would be
//             too many, never refuses a cancel, and does so again after a restart or a takeover
//   gateway   GwSendGate: nothing passes the limits, cancels go first, in order, and none is lost
// Everything is checked against plain lists of what was sent, counted again from scratch.
// The whole node is in test_node_limits.cpp.

#include "tests/test_framework.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstring>
#include <deque>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <vector>

#include "llts/memory/allocation_guard.hpp"
#include "llts/persistence/node_decisions.hpp"
#include "llts/persistence/node_snapshot.hpp"
#include "llts/supervisor/arrival_meter.hpp"
#include "llts/supervisor/gw_send_gate.hpp"

using namespace llts;
using core::CoreRecordKind;
using protocol::ControlCmdType;
using protocol::ExecType;
using protocol::OrderAction;
using protocol::OrderIntent;
using protocol::RejectReason;
using protocol::Side;

namespace {

constexpr uint64_t kSec = 1'000'000'000ULL;
constexpr uint64_t kMs = 1'000'000ULL;

// Most entries in any window of `w` ns, both ends included.
std::size_t peak(std::vector<uint64_t> t, uint64_t w) {
    std::sort(t.begin(), t.end());
    std::size_t best = 0;
    for (std::size_t i = 0, j = 0; j < t.size(); ++j) {
        while (t[j] - t[i] > w) {
            ++i;
        }
        best = std::max(best, j - i + 1);
    }
    return best;
}

bool is(const OrderIntent& o, OrderAction a) { return o.action == static_cast<uint8_t>(a); }
bool recall(const OrderIntent& o) { return (o.header.flags & core::kFlagRecallReplace) != 0; }

// ---- core ---------------------------------------------------------------------------------------

using Core = core::TradingCore<core::TradingCoreTraits<4, 4096, 4, 2, 1024, 512>>;

struct Rec {
    uint64_t ts;
    CoreRecordKind kind;
    std::vector<uint8_t> data;
};
struct Out {
    uint64_t ts;
    OrderIntent o;
};

// The live core with its WAL, as llts_node runs it.
struct Live {
    std::vector<Rec> wal;
    std::vector<Out> wire;
    std::vector<protocol::ExecutionReport> up;
    std::unique_ptr<Core> core{std::make_unique<Core>(config())};
    uint64_t t{10 * kSec};
    uint64_t cmd{0};

    static core::TradingCoreConfig config() {
        core::TradingCoreConfig c{};
        c.strategy_slots = 4;
        c.rings = 2;
        c.ack_timeout_ns = 0;
        c.venues = 2;
        return c;
    }
    Live() {
        core->eng.set_trading_armed(true);
    }
    template <class T>
    void put(CoreRecordKind k, const T& v) {
        const auto* p = reinterpret_cast<const uint8_t*>(&v);
        wal.push_back({t, k, std::vector<uint8_t>(p, p + sizeof(v))});
    }
    bool order(const OrderIntent& o, bool) {
        put(CoreRecordKind::ORDER_INTENT_WAL, o);
        wire.push_back({t, o});
        return true;
    }
    void notify(const protocol::ExecutionReport& r, int32_t owner) {
        put(CoreRecordKind::STRATEGY_OUTPUT, core::CoreOutput{r, owner});
        up.push_back(r);
    }
    template <class T>
    void record(CoreRecordKind k, const T& v) {
        put(k, v);
    }
    // Returns the refusal, or NONE.
    RejectReason intent(OrderAction a, uint64_t id, uint64_t orig, uint8_t sid, uint32_t healthy = 3) {
        OrderIntent o{};
        o.header = protocol::make_header<OrderIntent>(1, t, 0);
        o.client_order_id = id;
        o.orig_client_order_id = orig;
        o.price_ticks = 100;
        o.qty = 1;
        o.instrument_id = 1;
        o.side = static_cast<uint8_t>(Side::BUY);
        o.action = static_cast<uint8_t>(a);
        o.strategy_id = sid;
        const core::CoreInput in{o, healthy, static_cast<uint16_t>(sid % 2U), 1U};
        core->advance(t);
        put(CoreRecordKind::STRATEGY_INPUT, in);
        const std::size_t before = up.size();
        core->intent(in, t, *this);
        return up.size() > before ? static_cast<RejectReason>(up.back().reject_reason) : RejectReason::NONE;
    }
    void report(uint64_t id, ExecType et, int32_t leaves = 0, uint64_t exec_id = 0, uint16_t flags = 0) {
        auto r = exec::make_exec_report(id, exec_id, et, protocol::OrderStatus::NONE, 100, et == ExecType::REPLACED ? 1 : 0,
                                        leaves, 1, 0, t, 0);
        r.header.flags |= flags;
        core->advance(t);
        put(CoreRecordKind::ORDER_EXEC_APPLIED, r);
        core->report(r, *this);
    }
    void control(ControlCmdType type, protocol::ControlScope scope, uint32_t target, int64_t value = 0, uint64_t p0 = 0,
                 uint64_t p1 = 0) {
        protocol::ControlCommand c{};
        c.header = protocol::make_header<protocol::ControlCommand>(1, t, 0);
        c.command_id = ++cmd;
        c.cmd_type = static_cast<uint16_t>(type);
        c.scope = static_cast<uint8_t>(scope);
        c.target_id = target;
        c.value_ticks = value;
        c.param0 = p0;
        c.param1 = p1;
        core->advance(t);
        put(CoreRecordKind::CONTROL_APPLIED, c);
        core->control(c, *this);
    }
    void param(uint32_t target, int64_t value, uint64_t p0 = 0, uint64_t p1 = 0) {
        control(ControlCmdType::UPDATE_PARAM, protocol::ControlScope::GLOBAL, target, value, p0, p1);
    }
    void limits(uint32_t account, uint32_t venue, uint32_t reserve_pct = 20) {
        const auto a = risk::make_rate_limit(account, reserve_pct, kSec), v = risk::make_rate_limit(venue, reserve_pct, kSec);
        param(core::kParamAccountRate, a.limit, a.window_ns, a.cancel_reserve);
        param(core::kParamVenueRate, v.limit, v.window_ns, v.cancel_reserve);
        t += 2 * kSec;  // the permits count as just used
    }
    [[nodiscard]] std::unique_ptr<Core> replacement(std::size_t n, std::size_t from = 0, std::unique_ptr<Core> c = nullptr) const {
        if (c == nullptr) {
            c = std::make_unique<Core>(config());
        }
        for (std::size_t i = from; i < n; ++i) {
            const auto& r = wal[i];
            LLTS_EXPECT_TRUE(c->restore(r.kind, r.data.data(), static_cast<uint16_t>(r.data.size()), 0, 0, r.ts));
        }
        return c;
    }
    [[nodiscard]] std::size_t cancels() const {
        return static_cast<std::size_t>(std::count_if(wire.begin(), wire.end(), [](const Out& w) {
            return is(w.o, OrderAction::CANCEL) && !recall(w.o);
        }));
    }
};

}  // namespace

LLTS_TEST(core_without_limits_never_asks_for_a_replace_back) {
    Live n;
    LLTS_EXPECT_FALSE(n.core->rate_limited());
    for (uint64_t i = 1; i <= 500; ++i) {
        LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, i, 0, 0), RejectReason::NONE);
    }
    n.report(1, ExecType::NEW_ACK, 1);
    (void)n.intent(OrderAction::REPLACE, 1001, 1, 0);
    n.control(ControlCmdType::CANCEL_ALL, protocol::ControlScope::GLOBAL, 0);
    LLTS_EXPECT_TRUE(std::none_of(n.wire.begin(), n.wire.end(), [](const Out& w) { return recall(w.o); }));
    LLTS_EXPECT_EQ(n.cancels(), 499U);
}

LLTS_TEST(core_counts_its_own_cancels_and_tells_when_to_try_again) {
    Live n;
    n.limits(10, 0);  // 8 for NEW / REPLACE, 2 more for cancels
    for (uint64_t i = 1; i <= 8; ++i) {
        n.t += kMs;
        LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, i, 0, static_cast<uint8_t>(i % 4U)), RejectReason::NONE);
    }
    const uint64_t first = n.t - 7 * kMs;
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 9, 0, 0), RejectReason::THROTTLED);
    LLTS_EXPECT_EQ(static_cast<uint64_t>(n.up.back().last_price_ticks), first + kSec + 1);

    // The operator cancels everything: all 8 cancels go to the gateway at once. 2 can be sent now, the
    // others take the next free permits, one window after the 8 NEW.
    n.control(ControlCmdType::CANCEL_ALL, protocol::ControlScope::GLOBAL, 0);
    LLTS_EXPECT_EQ(n.cancels(), 8U);
    const uint64_t wait = n.core->openings_from(0);
    LLTS_EXPECT_EQ(wait, first + 6 * kMs + kSec + 1);  // the 7th of the 8

    // Not before that; then exactly the two that are left.
    n.control(ControlCmdType::ARM_TRADING, protocol::ControlScope::GLOBAL, 0);
    n.t = wait - 1;
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 20, 0, 0), RejectReason::THROTTLED);
    LLTS_EXPECT_EQ(static_cast<uint64_t>(n.up.back().last_price_ticks), wait);
    n.t = wait + kMs;
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 21, 0, 0), RejectReason::NONE);
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 22, 0, 0), RejectReason::NONE);
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 23, 0, 0), RejectReason::THROTTLED);
}

LLTS_TEST(core_limits_each_connection_on_its_own) {
    Live n;
    n.limits(100, 10);
    for (uint64_t i = 1; i <= 8; ++i) {
        LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, i, 0, 0, 1), RejectReason::NONE);
    }
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 9, 0, 0, 1), RejectReason::THROTTLED);
    for (uint64_t i = 11; i <= 18; ++i) {
        LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, i, 0, 0, 2), RejectReason::NONE);  // only venue 1 is up
    }
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 19, 0, 0, 2), RejectReason::THROTTLED);
}

LLTS_TEST(core_strategy_rates_can_differ) {
    Live n;
    n.param(core::kParamStrategyRate, 5, 0, 1);
    n.param(core::kParamStrategyRate, 50, 3, 2);  // strategy 2
    for (uint16_t s = 0; s < 4; ++s) {
        LLTS_EXPECT_EQ(n.core->eng.strategy_limits(s).max_msgs_per_sec, s == 2 ? 50U : 5U);
        LLTS_EXPECT_EQ(n.core->eng.strategy_limits(s).burst, s == 2 ? 2U : 1U);
    }
}

LLTS_TEST(core_asks_once_for_a_held_replace_and_cancels_the_survivor) {
    Live n;
    n.limits(20, 20);
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 1, 0, 0), RejectReason::NONE);
    n.report(1, ExecType::NEW_ACK, 1);
    LLTS_EXPECT_EQ(n.intent(OrderAction::REPLACE, 2, 1, 0), RejectReason::NONE);
    n.control(ControlCmdType::CANCEL_ALL, protocol::ControlScope::GLOBAL, 0);
    n.control(ControlCmdType::CANCEL_ALL, protocol::ControlScope::GLOBAL, 0);
    LLTS_EXPECT_EQ(static_cast<int>(std::count_if(n.wire.begin(), n.wire.end(), [](const Out& w) { return recall(w.o); })), 1);
    LLTS_EXPECT_EQ(n.cancels(), 0U);
    // A replacement core that read the request must still owe the cancel.
    const auto r = n.replacement(n.wal.size());
    LLTS_REQUIRE(r->eng.order(1) != nullptr);
    LLTS_EXPECT_TRUE(r->eng.order(1)->cancel_after_change);
    LLTS_EXPECT_EQ(r->openings_from(0), n.core->openings_from(0));
    // the gateway had held the replace back
    n.report(1, ExecType::CANCEL_REJECTED, 0, 0, protocol::FLAG_STALE);
    LLTS_REQUIRE(n.cancels() == 1U);
    LLTS_EXPECT_EQ(n.wire.back().o.client_order_id, 1U);
}

// What the gateway refuses because of the limits is no rejection by the venue.
LLTS_TEST(core_breaker_ignores_orders_the_limits_refused) {
    for (const bool by_limit : {true, false}) {
        Live n;
        n.limits(100, 100);
        n.param(core::kParamRejectBreaker, 3);
        for (uint64_t i = 1; i <= 5; ++i) {
            LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, i, 0, 1, 1), n.core->eng.strategy_killed(1) ? RejectReason::KILL_SWITCH : RejectReason::NONE);
            if (!n.core->eng.strategy_killed(1)) {
                n.report(i, ExecType::REJECTED, 0, 0, by_limit ? protocol::FLAG_STALE : uint16_t{0});
            }
        }
        LLTS_EXPECT_EQ(n.core->reject_breaker_trips, by_limit ? 0U : 1U);
        LLTS_EXPECT_EQ(n.core->eng.strategy_killed(1), !by_limit);
    }
}

// The answer to a delayed cancel is due from the moment it can go, or, if the gateway is still holding
// it back, from the moment it stops doing so. A cancel that did go and is never answered times out,
// also while others wait.
LLTS_TEST(core_ack_timeout_starts_when_a_delayed_cancel_is_sent) {
    constexpr uint64_t kTimeout = 5 * kSec;
    struct Timed : Live {
        explicit Timed(uint32_t orders) {
            auto c = config();
            c.ack_timeout_ns = kTimeout;
            core = std::make_unique<Core>(c);
            core->eng.set_trading_armed(true);
            for (uint64_t i = 1; i <= orders; ++i) {
                LLTS_EXPECT_EQ(intent(OrderAction::NEW, i, 0, 0, 1), RejectReason::NONE);
                report(i, ExecType::NEW_ACK, 1);
            }
            limits(0, 5);  // 1 of them for cancels only
            control(ControlCmdType::CANCEL_ALL, protocol::ControlScope::GLOBAL, 0);
        }
        // Orders whose answer is late at `at`; the gateway holds back what was decided since `held` (0: nothing).
        std::size_t late(uint64_t at, uint64_t held) {
            t = at;
            (void)intent(OrderAction::CANCEL, 9999, 0, 0, 3U | core::health_wait(0, held, at));
            return core->eng.unknown_orders();
        }
    };
    {
        Timed n(40);  // 5 per second: the last one goes 7 s from now
        const uint64_t t0 = n.t;
        LLTS_EXPECT_EQ(n.late(t0 + kTimeout - kMs, 0), 0U);
        LLTS_EXPECT_EQ(n.late(t0 + kTimeout + 200 * kMs, 0), 5U);
        LLTS_EXPECT_EQ(n.late(t0 + kTimeout + 3 * kSec + 500 * kMs, 0), 20U);
        LLTS_EXPECT_EQ(n.late(t0 + 13 * kSec, 0), 40U);
        LLTS_EXPECT_EQ(n.core->last_ack_timeout_venues, 1U);
    }
    {
        Timed n(3);  // all can go at once, but the gateway cannot send for 20 s
        const uint64_t t0 = n.t;
        for (uint64_t s = 1; s <= 20; ++s) {
            LLTS_EXPECT_EQ(n.late(t0 + s * kSec, t0), 0U);
        }
        LLTS_EXPECT_EQ(n.late(t0 + 24 * kSec, 0), 0U);
        LLTS_EXPECT_EQ(n.late(t0 + 26 * kSec, 0), 3U);
    }
    {
        Timed n(3);  // sent, but something decided later waits all the time
        const uint64_t t0 = n.t;
        std::size_t late = 0;
        for (uint64_t s = 1; s <= 7; ++s) {
            late = n.late(t0 + s * kSec, t0 + s * kSec - 100 * kMs);
        }
        LLTS_EXPECT_EQ(late, 3U);
    }
    // the longest time the record can tell means "that long or longer"
    LLTS_EXPECT_EQ(core::health_wait(1, 1, 100 * kSec) >> core::health_wait_shift(1), core::kHealthWaitMax);
    LLTS_EXPECT_EQ(core::health_wait(0, 0, 100 * kSec), 0U);
}

// An armed rule may send one order at any time: its permit is set aside, and used when it fires.
LLTS_TEST(core_sets_a_permit_aside_for_an_armed_hardware_rule) {
    Live n;
    n.limits(10, 10);
    core::HwPublish p{};
    p.version = 7;
    p.arm = 1;
    p.side = static_cast<uint8_t>(Side::BUY);
    p.instrument_id = 1;
    p.quota = 2;
    p.order_qty = 2;
    n.core->advance(n.t);
    LLTS_REQUIRE(n.core->hw_publish(p));
    for (uint64_t i = 1; i <= 7; ++i) {
        LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, i, 0, 0, 1), RejectReason::NONE);
    }
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 8, 0, 0, 1), RejectReason::THROTTLED);  // 7 + 1 set aside
    protocol::HwAuditEvent e{};
    e.audit_code = static_cast<uint8_t>(protocol::HwAuditCode::RULE_FIRED);
    e.trigger_rule_id = (7U << 16) | p.slot;
    e.client_order_id = 999;
    e.price_ticks = 100;
    e.qty = 2;
    e.instrument_id = 1;
    n.t += kMs;
    n.core->advance(n.t);
    n.core->hw_audit(e);
    LLTS_EXPECT_EQ(n.core->hw.used(), 0U);
    LLTS_EXPECT_EQ(n.intent(OrderAction::NEW, 9, 0, 0, 1), RejectReason::THROTTLED);  // 8 used
    LLTS_EXPECT_EQ(n.core->openings_from(0), n.t - kMs + kSec + 1);
}

// Random orders, fills, faults and mass cancels. The openings are never too many, no cancel is held
// back, a refusal names the time from which the same order passes, and a core restored from any prefix
// of the WAL (directly, or from a snapshot plus the rest) counts exactly the same.
LLTS_TEST(core_random_history_keeps_the_limits_and_survives_a_restart) {
    for (uint32_t seed = 1; seed <= 12; ++seed) {
        std::mt19937_64 rng(seed);
        Live n;
        const uint32_t account = 10 + static_cast<uint32_t>(rng() % 30), venue = 5 + static_cast<uint32_t>(rng() % 30);
        n.limits(account, venue);
        const auto la = risk::make_rate_limit(account, 20, kSec), lv = risk::make_rate_limit(venue, 20, kSec);
        uint64_t next_id = 1;
        std::set<uint64_t> live;
        std::size_t bounced = 0;
        for (int step = 0; step < 6000; ++step) {
            n.t += rng() % (rng() % 50 == 0 ? 400 * kMs : 20 * kMs);
            const auto pick = [&] {
                auto it = live.begin();
                std::advance(it, static_cast<std::ptrdiff_t>(rng() % live.size()));
                return *it;
            };
            const uint64_t roll = rng() % 100;
            if (roll < 60) {
                const uint64_t id = next_id++;
                const auto sid = static_cast<uint8_t>(rng() % 4);
                const auto why = n.intent(OrderAction::NEW, id, 0, sid, 1U + static_cast<uint32_t>(rng() % 3));
                if (why == RejectReason::NONE) {
                    live.insert(id);
                } else if (why == RejectReason::THROTTLED) {
                    ++bounced;
                    const auto at = static_cast<uint64_t>(n.up.back().last_price_ticks);
                    LLTS_EXPECT_TRUE(at > n.t);
                }
            } else if (roll < 70 && !live.empty()) {
                const uint64_t id = pick();
                n.report(id, ExecType::NEW_ACK, 1);
            } else if (roll < 80 && !live.empty()) {
                const uint64_t id = pick();
                n.report(id, ExecType::CANCELED);
                live.erase(id);
            } else if (roll < 97 && !live.empty()) {
                (void)n.intent(OrderAction::CANCEL, pick(), 0, 0);
            } else if (roll == 98) {
                const std::size_t before = n.cancels();
                std::size_t owed = 0;
                n.core->eng.for_each_live([&](const auto& o) {
                    using S = core::CoreOrderState;
                    // (orders of a connection that went down are UNKNOWN until reconciled)
                    owed += o.state == S::PENDING_NEW || o.state == S::LIVE ||
                                    (o.state == S::UNKNOWN && o.prev_state != S::PENDING_CANCEL) ? 1U : 0U;
                });
                n.control(ControlCmdType::CANCEL_ALL, protocol::ControlScope::GLOBAL, 0);
                LLTS_EXPECT_EQ(n.cancels() - before, owed);  // all of them, now
                n.control(ControlCmdType::ARM_TRADING, protocol::ControlScope::GLOBAL, 0);
            }
        }
        std::vector<uint64_t> all;
        std::array<std::vector<uint64_t>, 2> each;
        for (const Out& w : n.wire) {
            if (!is(w.o, OrderAction::CANCEL)) {
                all.push_back(w.ts);
                each[w.o.header.src_id].push_back(w.ts);
            }
        }
        LLTS_EXPECT_TRUE(all.size() > 200 && bounced > 100);
        LLTS_EXPECT_LE(peak(all, kSec), std::size_t{la.openings()});
        LLTS_EXPECT_LE(peak(each[0], kSec), std::size_t{lv.openings()});
        LLTS_EXPECT_LE(peak(each[1], kSec), std::size_t{lv.openings()});

        const std::size_t cut = n.wal.size() / 2 + rng() % (n.wal.size() / 2);
        const auto direct = n.replacement(n.wal.size());
        auto half = n.replacement(cut);
        capture::ByteWriter w;
        LLTS_REQUIRE(half->save_state(w));
        auto loaded = std::make_unique<Core>(Live::config());
        capture::ByteReader r{w.b.data(), w.b.size()};
        LLTS_REQUIRE(loaded->load_state(r));
        const auto resumed = n.replacement(n.wal.size(), cut, std::move(loaded));
        for (unsigned v = 0; v < 2; ++v) {
            LLTS_EXPECT_EQ(direct->openings_from(v), n.core->openings_from(v));
            LLTS_EXPECT_EQ(resumed->openings_from(v), n.core->openings_from(v));
        }
        LLTS_EXPECT_EQ(direct->state().crc, resumed->state().crc);
    }
}

// ---- gateway ------------------------------------------------------------------------------------

namespace {

struct Msg {
    uint64_t t;
    unsigned venue;
    bool cancel;
    uint64_t id;
};

// Two gateways over one NodeControl, driven by a clock of our own.
struct Gateways {
    std::unique_ptr<sup::NodeControl> nc{std::make_unique<sup::NodeControl>()};
    std::array<std::unique_ptr<sup::GwSendGate>, 2> gate;
    uint64_t t{100 * kSec};
    uint64_t write_ns{0};  // how long a write takes
    std::vector<Msg> sent;
    std::vector<uint64_t> overflowed, withdrawn, recalled, unknown, requests;
    bool open{true};

    Gateways(const risk::RateLimit& account, const risk::RateLimit& venue) {
        nc->account_permits.configure(account, t);
        for (auto& p : nc->venue_permits) {
            p.configure(venue, t);
        }
        for (unsigned v = 0; v < 2; ++v) {
            nc->session_active[v].store(1);
            start(v);
        }
        t += 2 * kSec;
    }
    void start(unsigned v) {
        gate[v] = std::make_unique<sup::GwSendGate>(*nc, v);
        gate[v]->take_over(t);
    }
    auto clock() {
        return [this] { return t; };
    }
    struct Sink {
        Gateways& g;
        unsigned v;
        bool opening(const OrderIntent& o) {
            sup::GwSendGate::Permit p;
            if (g.open && !g.gate[v]->claim_open(g.t, p)) {
                return false;
            }
            sup::GwOrderView& view = g.nc->gw_orders[v];
            const auto adm = is(o, OrderAction::NEW) ? sup::gw_admit_new(view, o, g.open) : sup::gw_admit_replace(view, o, g.open);
            if (adm != sup::GwAdmit::SEND) {
                if (g.open) {
                    g.gate[v]->give_back(p);
                }
                return true;
            }
            g.t += g.write_ns;
            g.sent.push_back({g.t, v, false, o.client_order_id});
            g.gate[v]->sent(p, g.t);
            return true;
        }
        void send_cancel(sup::GwOrderEntry& e) {
            g.t += g.write_ns;
            g.sent.push_back({g.t, v, true, e.clord});
        }
        void overflow(const OrderIntent& o) { g.overflowed.push_back(o.client_order_id); }
        void withdrawn(const OrderIntent& o) { g.withdrawn.push_back(o.client_order_id); }
        void recalled(const OrderIntent& o) { g.recalled.push_back(o.client_order_id); }
        void unknown(const OrderIntent& o) { g.unknown.push_back(o.client_order_id); }
        void request(const protocol::ControlCommand& c) { g.requests.push_back(c.command_id); }
    };
    static OrderIntent make(OrderAction a, uint64_t id, uint64_t orig = 0, uint16_t flags = 0) {
        OrderIntent o{};
        o.client_order_id = id;
        o.orig_client_order_id = orig;
        o.action = static_cast<uint8_t>(a);
        o.qty = 1;
        o.price_ticks = 100;
        o.header.flags = flags;
        return o;
    }
    void opening(unsigned v, uint64_t id, uint64_t orig = 0) {
        Sink s{*this, v};
        gate[v]->opening(make(orig != 0 ? OrderAction::REPLACE : OrderAction::NEW, id, orig), s);
    }
    void cancel(unsigned v, uint64_t id, uint16_t flags = 0) {
        Sink s{*this, v};
        auto o = make(OrderAction::CANCEL, id, 0, flags);
        o.header.ts_ns = t;  // when the core decided it
        gate[v]->cancel(o, clock(), s);
    }
    std::size_t release(unsigned v, std::size_t max = 64) {
        Sink s{*this, v};
        return gate[v]->release(max, clock(), s);
    }
    void report(unsigned v, uint64_t id, ExecType et) {
        sup::gw_apply_report(nc->gw_orders[v], exec::make_exec_report(id, 0, et, protocol::OrderStatus::NONE, 0, 0, 0, 1, 0, t, 0),
                             [&](uint64_t clord) { gate[v]->order_done(*nc->gw_orders[v].find(clord)); });
    }
    [[nodiscard]] std::vector<uint64_t> ids(unsigned v, bool cancel) const {
        std::vector<uint64_t> r;
        for (const Msg& m : sent) {
            if (m.venue == v && m.cancel == cancel) {
                r.push_back(m.id);
            }
        }
        return r;
    }
    [[nodiscard]] std::size_t most(int venue, bool openings_only) const {
        std::vector<uint64_t> r;
        for (const Msg& m : sent) {
            if ((venue < 0 || m.venue == static_cast<unsigned>(venue)) && !(openings_only && m.cancel)) {
                r.push_back(m.t);
            }
        }
        return peak(std::move(r), kSec);
    }
};

constexpr risk::RateLimit kTen{10, 2, kSec};
constexpr risk::RateLimit kOff{};

}  // namespace

LLTS_TEST(gateway_sends_waiting_cancels_first_and_reads_past_held_orders) {
    Gateways g(kOff, kTen);
    for (uint64_t i = 1; i <= 12; ++i) {
        g.opening(0, i);  // 8 go out, 4 are held back
    }
    LLTS_EXPECT_EQ(g.sent.size(), 8U);
    LLTS_EXPECT_EQ(g.gate[0]->openings_waiting(), 4U);
    for (uint64_t i = 1; i <= 5; ++i) {
        g.cancel(0, i);  // 2 on the reserved permits at once, 3 wait
    }
    g.cancel(0, 5);  // asked for twice: one message
    LLTS_EXPECT_TRUE(g.ids(0, true) == (std::vector<uint64_t>{1, 2}));
    LLTS_EXPECT_EQ(g.nc->gw_cancels_waiting[0].load(), 3U);
    LLTS_EXPECT_EQ(sup::cancels_done_in_ns(*g.nc, g.t), kSec + 1);
    LLTS_EXPECT_EQ(g.release(0), 0U);
    g.t += kSec + 1;
    (void)g.release(0);
    LLTS_EXPECT_TRUE(g.ids(0, true) == (std::vector<uint64_t>{1, 2, 3, 4, 5}));
    LLTS_EXPECT_TRUE(g.ids(0, false) == (std::vector<uint64_t>{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12}));
    LLTS_EXPECT_EQ(g.sent[10].cancel, true);
    LLTS_EXPECT_EQ(g.nc->gw_cancels_waiting[0].load() + g.nc->gw_openings_waiting[0].load(), 0U);
    LLTS_EXPECT_EQ(sup::cancels_done_in_ns(*g.nc, g.t), 0U);
}

LLTS_TEST(gateway_never_sends_what_was_canceled_while_held) {
    Gateways g(kOff, kTen);
    for (uint64_t i = 1; i <= 8; ++i) {
        g.opening(0, i);
    }
    g.opening(0, 9);
    g.opening(0, 21, 1);  // replace 1 -> 21, held
    g.opening(0, 10);
    g.cancel(0, 9);
    LLTS_EXPECT_TRUE(g.withdrawn == std::vector<uint64_t>{9});
    g.cancel(0, 1, core::kFlagRecallReplace);
    LLTS_EXPECT_TRUE(g.recalled == std::vector<uint64_t>{21});
    g.cancel(0, 2, core::kFlagRecallReplace);  // its replace is not held here: no message, no answer
    g.cancel(0, 77);
    LLTS_EXPECT_TRUE(g.unknown == std::vector<uint64_t>{77});
    g.t += 2 * kSec;
    (void)g.release(0);
    LLTS_EXPECT_TRUE(g.ids(0, false) == (std::vector<uint64_t>{1, 2, 3, 4, 5, 6, 7, 8, 10}));
    LLTS_EXPECT_TRUE(g.ids(0, true).empty());
}

LLTS_TEST(gateway_restart_keeps_the_cancels_their_order_and_the_used_permits) {
    Gateways g(kTen, kTen);
    for (uint64_t i = 1; i <= 8; ++i) {
        g.opening(0, 100 - i);
    }
    for (uint64_t i = 1; i <= 8; ++i) {
        g.cancel(0, 100 - i);
    }
    g.opening(0, 200);
    LLTS_EXPECT_EQ(g.sent.size(), 10U);
    g.start(0);  // killed and restarted
    LLTS_EXPECT_EQ(g.nc->gw_cancels_waiting[0].load(), 6U);
    LLTS_EXPECT_EQ(g.release(0), 0U);  // no fresh limit
    g.report(0, 95, ExecType::FILL);   // ended while its cancel waited
    LLTS_EXPECT_EQ(g.nc->gw_cancels_waiting[0].load(), 5U);
    g.t += 2 * kSec;
    LLTS_EXPECT_EQ(g.release(0), 5U);
    LLTS_EXPECT_TRUE(g.ids(0, true) == (std::vector<uint64_t>{99, 98, 97, 96, 94, 93, 92}));

    // Died between claiming a permit and writing the message: the permit counts as used, not as lost.
    g.t += 2 * kSec;
    sup::GwSendGate::Permit p;
    LLTS_REQUIRE(g.gate[0]->claim_open(g.t, p));
    g.start(0);
    std::size_t free = 0;
    for (sup::GwSendGate::Permit q; g.gate[0]->claim_open(g.t, q); ++free) {
        g.gate[0]->sent(q, g.t);
    }
    LLTS_EXPECT_EQ(free, 7U);
    g.t += 2 * kSec;
    LLTS_EXPECT_TRUE(g.gate[0]->claim_open(g.t, p));
}

LLTS_TEST(gateway_cancels_of_one_connection_come_before_orders_of_the_other) {
    Gateways g(kTen, risk::RateLimit{100, 20, kSec});
    for (uint64_t i = 1; i <= 8; ++i) {
        g.opening(0, i);
    }
    for (uint64_t i = 1; i <= 4; ++i) {
        g.cancel(0, i);
    }
    g.t += kSec + 1;
    g.opening(1, 50);  // a permit is free, but connection 0 has cancels waiting for the account
    LLTS_EXPECT_TRUE(g.ids(1, false).empty());
    g.nc->session_active[0].store(0);  // not while it cannot send
    (void)g.release(1);
    LLTS_EXPECT_EQ(g.ids(1, false).size(), 1U);
    g.nc->session_active[0].store(1);
    g.opening(1, 51);
    LLTS_EXPECT_EQ(g.gate[1]->openings_waiting(), 1U);
    LLTS_EXPECT_EQ(g.release(0), 2U);
    (void)g.release(1);
    LLTS_EXPECT_EQ(g.ids(1, false).size(), 2U);
}

LLTS_TEST(gateway_reconciliation_request_waits_behind_held_orders) {
    Gateways g(kOff, kTen);
    using Request = sup::GwSendGate::Request;
    protocol::ControlCommand c{};
    c.command_id = 5;
    LLTS_EXPECT_TRUE(g.gate[0]->request(c) == Request::NOW);
    for (uint64_t i = 1; i <= 9; ++i) {
        g.opening(0, i);
    }
    LLTS_EXPECT_TRUE(g.gate[0]->request(c) == Request::QUEUED);
    g.opening(0, 10);
    g.t += 2 * kSec;
    (void)g.release(0);
    LLTS_EXPECT_TRUE(g.requests == std::vector<uint64_t>{5});
    LLTS_EXPECT_EQ(g.ids(0, false).size(), 9U);  // 10 waits for the answer
    (void)g.release(0);
    LLTS_EXPECT_EQ(g.ids(0, false).size(), 10U);

    // Too many held back: the newest is refused, requests still find room.
    g.t += kMs;
    uint64_t id = 1000;
    while (g.overflowed.empty()) {
        g.opening(0, id++);
    }
    LLTS_EXPECT_EQ(g.overflowed.back(), id - 1);
    LLTS_EXPECT_TRUE(g.gate[0]->request(c) == Request::QUEUED);
}

LLTS_TEST(gateway_repeats_a_cancel_the_venue_never_saw) {
    Gateways g(kTen, kTen);
    g.opening(0, 1);
    g.opening(0, 2);
    g.cancel(0, 1);
    sup::GwOrderView& view = g.nc->gw_orders[0];
    g.gate[0]->cancel_was_lost(*view.find(1));
    g.gate[0]->cancel_was_lost(*view.find(2));  // no cancel was sent for this one
    LLTS_EXPECT_EQ(g.gate[0]->cancels_waiting(), 1U);
    (void)g.release(0);
    LLTS_EXPECT_TRUE(g.ids(0, true) == (std::vector<uint64_t>{1, 1}));
}

// The core is told since when cancels wait. One that is in line again was decided before those in front of
// it: the older time counts until the line is empty, also for the next gateway process.
LLTS_TEST(gateway_tells_when_the_oldest_waiting_cancel_was_decided) {
    Gateways g(risk::RateLimit{4, 1, kSec}, kOff);
    const auto since = [&] { return g.nc->gw_cancels_since_ns[0].load(); };
    for (uint64_t id = 1; id <= 3; ++id) {
        g.opening(0, id);
    }
    const uint64_t first = g.t;
    g.cancel(0, 1);
    LLTS_EXPECT_EQ(since(), 0U);  // sent
    g.t += 10 * kMs;
    const uint64_t second = g.t;
    g.cancel(0, 2);
    g.t += 10 * kMs;
    g.cancel(0, 3);
    LLTS_EXPECT_EQ(since(), second);
    g.gate[0]->cancel_was_lost(*g.nc->gw_orders[0].find(1));
    LLTS_EXPECT_EQ(since(), first);
    g.start(0);
    LLTS_EXPECT_EQ(since(), first);
    g.t += 2 * kSec;
    (void)g.release(0, 2);
    LLTS_EXPECT_EQ(g.gate[0]->cancels_waiting(), 1U);
    LLTS_EXPECT_EQ(since(), first);
    (void)g.release(0);
    LLTS_EXPECT_EQ(since(), 0U);
    LLTS_EXPECT_TRUE(g.ids(0, true) == (std::vector<uint64_t>{1, 2, 3, 1}));
}

// Two gateways that share the account, with random traffic, fills, crashes and dropped sessions.
LLTS_TEST(gateway_random_traffic_keeps_every_limit_and_loses_no_cancel) {
    for (uint32_t seed = 1; seed <= 40; ++seed) {
        std::mt19937_64 rng(seed);
        const uint32_t a = 5 + static_cast<uint32_t>(rng() % 40), c = 5 + static_cast<uint32_t>(rng() % 40);
        const auto la = seed % 5 == 0 ? kOff : risk::make_rate_limit(a, 20, kSec);
        const auto lv = seed % 7 == 0 ? kOff : risk::make_rate_limit(c, 20, kSec);
        if (la.limit == 0 && lv.limit == 0) {
            continue;
        }
        Gateways g(la, lv);
        g.write_ns = rng() % 2 == 0 ? 0 : 40'000;
        std::array<std::vector<uint64_t>, 2> live, asked;  // orders sent and open; cancels, in the order asked
        std::array<std::set<uint64_t>, 2> ended, held_lost;
        std::array<std::vector<uint64_t>, 2> opened;
        uint64_t next = 1;
        std::size_t seen = 0;
        const auto note = [&] {
            for (; seen < g.sent.size(); ++seen) {
                if (!g.sent[seen].cancel) {
                    live[g.sent[seen].venue].push_back(g.sent[seen].id);
                }
            }
        };
        for (int step = 0; step < 8000; ++step) {
            g.t += rng() % (rng() % 200 == 0 ? 900 * kMs : 8 * kMs);
            const auto v = static_cast<unsigned>(rng() % 2);
            const uint64_t roll = rng() % 1000;
            if (roll < 450) {
                opened[v].push_back(next);
                g.opening(v, next++);
            } else if (roll < 700 && !live[v].empty()) {
                const uint64_t id = live[v][rng() % live[v].size()];
                if (std::find(asked[v].begin(), asked[v].end(), id) == asked[v].end()) {
                    asked[v].push_back(id);
                    g.cancel(v, id);
                }
            } else if (roll < 760 && !live[v].empty()) {
                const std::size_t k = rng() % live[v].size();
                ended[v].insert(live[v][k]);
                g.report(v, live[v][k], ExecType::FILL);
                live[v].erase(live[v].begin() + static_cast<std::ptrdiff_t>(k));
            } else if (roll < 764) {
                g.start(v);  // what it held back is gone, the cancels are not
                held_lost[v].insert(next);
            } else if (roll < 775) {
                for (const uint64_t id : live[v]) {  // cancel everything
                    if (std::find(asked[v].begin(), asked[v].end(), id) == asked[v].end()) {
                        asked[v].push_back(id);
                        g.cancel(v, id);
                    }
                }
            }
            const std::size_t before = g.sent.size();
            (void)g.release(v);
            if (g.gate[v]->cancels_waiting() != 0) {
                for (std::size_t i = before; i < g.sent.size(); ++i) {
                    LLTS_EXPECT_TRUE(g.sent[i].cancel);  // nothing passes a waiting cancel
                }
            }
            note();
            if (step % 400 == 0) {
                for (unsigned u = 0; u < 2; ++u) {
                    uint64_t oldest = risk::kRateNever;
                    for (const auto& e : g.nc->gw_orders[u].e) {
                        if (e.used != 0 && e.cancel == sup::GwCancel::WAITING) {
                            oldest = std::min(oldest, e.cancel_ns);
                        }
                    }
                    const uint64_t since = g.nc->gw_cancels_since_ns[u].load();
                    LLTS_EXPECT_EQ(since != 0, oldest != risk::kRateNever);
                    LLTS_EXPECT_LE(since, oldest);
                }
            }
        }
        for (int i = 0; i < 2000 && g.nc->gw_cancels_waiting[0].load() + g.nc->gw_cancels_waiting[1].load() != 0; ++i) {
            g.t += 50 * kMs;
            (void)g.release(0);
            (void)g.release(1);
        }
        if (la.limit != 0) {
            LLTS_EXPECT_LE(g.most(-1, false), std::size_t{la.limit});
            LLTS_EXPECT_LE(g.most(-1, true), std::size_t{la.openings()});
        }
        for (int v = 0; v < 2; ++v) {
            if (lv.limit != 0) {
                LLTS_EXPECT_LE(g.most(v, false), std::size_t{lv.limit});
                LLTS_EXPECT_LE(g.most(v, true), std::size_t{lv.openings()});
            }
            const auto u = static_cast<unsigned>(v);
            // every cancel asked for went out, in that order, unless its order had ended by itself
            const auto out = g.ids(u, true);
            std::size_t k = 0;
            for (const uint64_t id : asked[u]) {
                if (k < out.size() && out[k] == id) {
                    ++k;
                } else {
                    LLTS_EXPECT_TRUE(ended[u].count(id) != 0);
                }
            }
            LLTS_EXPECT_EQ(k, out.size());
            // orders keep their order too; nothing is sent twice
            const auto news = g.ids(u, false);
            LLTS_EXPECT_TRUE(std::is_sorted(news.begin(), news.end()));
            LLTS_EXPECT_TRUE(std::adjacent_find(news.begin(), news.end()) == news.end());
            LLTS_EXPECT_TRUE(!held_lost[u].empty() || news.size() + g.gate[u]->openings_waiting() == opened[u].size());
        }
    }
}

LLTS_TEST(gateway_gate_does_not_allocate) {
    Gateways g(kTen, kTen);
    g.sent.reserve(4096);
    for (auto* v : {&g.overflowed, &g.withdrawn, &g.recalled, &g.unknown}) {
        v->reserve(4096);
    }
    const memory::ScopedNoAlloc guard(false);
    for (uint64_t i = 1; i <= 200; ++i) {
        g.t += 40 * kMs;
        g.opening(0, i);
        if (i % 2 == 0) {
            g.cancel(0, i);
        }
        (void)g.release(0);
    }
    LLTS_EXPECT_EQ(guard.allocs_since_enter(), 0U);
}

// The exchange-side meter: never more than there was, and exact when the stream is read in time.
LLTS_TEST(arrival_meter_counts_what_arrived_within_a_second) {
    sup::ArrivalMeter m(true);
    std::vector<uint64_t> all, first;
    std::mt19937_64 rng(5);
    uint64_t t = 10 * kSec;
    for (int i = 0; i < 5000; ++i) {
        t += rng() % (10 * kMs);
        const auto s = static_cast<unsigned>(rng() % 3);
        for (unsigned k = 0; k < 3; ++k) {
            m.empty(k, t);
        }
        m.message(s, t);
        all.push_back(t);
        if (s != 1) {
            first.push_back(t);
        }
    }
    LLTS_EXPECT_EQ(m.peak_account(), peak(all, kSec - 1));
    LLTS_EXPECT_EQ(m.peak(0), peak(first, kSec - 1));
    // The reader slept for 3 s: the 50 messages it finds may have come at any time since.
    sup::ArrivalMeter late(true);
    late.empty(0, 10 * kSec);
    for (int i = 0; i < 50; ++i) {
        late.message(0, 13 * kSec);
    }
    LLTS_EXPECT_EQ(late.peak(0), 0U);
}

LLTS_TEST_MAIN()
