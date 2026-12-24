// OwnOrderBook (strategy/own_order_book.hpp): every event the host can emit, compared step by step
// with a reference that recomputes everything from a plain list of orders - quantities and counts by
// state mask, best price, top levels, totals and the order inside each price level.
#include "tests/test_framework.hpp"

#include <algorithm>
#include <array>
#include <cstdint>
#include <map>
#include <memory>
#include <vector>

#include "llts/memory/allocation_guard.hpp"
#include "llts/strategy/own_order_book.hpp"

using namespace llts;
using namespace llts::strategy;
using exec::OuchInboundType;
using exec::OuchOutboundType;
using protocol::OrderAction;
using protocol::Side;

namespace {

// ---- the reference --------------------------------------------------------------------------------

struct RefLeg {
    bool on{false};
    int64_t px{0};
    int64_t total{0};  // executed part included
    int64_t stamp{0};  // place in line
};
struct RefOrder {
    uint64_t id{0};
    Side side{Side::NONE};
    bool acked{false};
    bool new_queued{false};
    int64_t cum{0};
    RefLeg base, fly, que;
    bool fly_cancel{false}, que_cancel{false};
    uint64_t fly_id{0}, que_id{0};
};
struct RefRow {  // one leg of one order, as the queries see it
    int64_t px{0};
    int64_t qty{0};
    unsigned state{0};
    bool waiting{false};
    int64_t stamp{0};
    uint64_t id{0};
};

enum Skip : uint8_t { NOTHING, SKIP_RELEASE_TO_TAIL, SKIP_BOUNCE_FRONT };  // deliberate mistakes

class Reference {
public:
    explicit Reference(ReplacePriority p, Skip skip = NOTHING) : priority_(p), skip_(skip) {}
    std::map<uint64_t, RefOrder> live;

    void submitted(Side side, uint64_t id, int64_t px, int64_t qty) {
        RefOrder o{};
        o.id = id;
        o.side = side;
        o.base = {true, px, qty, ++back_};
        live[id] = o;
    }
    void state(const OrderStateEvent& e) {
        const auto it = live.find(e.clord_id);
        if (it == live.end()) {
            return;
        }
        RefOrder& o = it->second;
        const bool bounce = e.cause == OrderCause::CORE_THROTTLED;
        const auto front_or_back = [&] { return bounce && skip_ != SKIP_BOUNCE_FRONT ? --front_ : ++back_; };
        if (e.phase == OrderPhase::SENT) {
            if (e.action == OrderAction::NEW) {
                if (o.new_queued || o.base.px != e.price_ticks) {
                    o.base.stamp = skip_ == SKIP_RELEASE_TO_TAIL ? o.base.stamp : ++back_;
                }
                o.new_queued = false;
                o.base.px = e.price_ticks;
                o.base.total = e.total_qty;
            } else if (e.action == OrderAction::REPLACE) {
                o.fly = {true, e.price_ticks, e.total_qty, ++back_};
                o.fly_id = e.op_clord_id;
                o.que = {};
            } else {
                o.que = {};
                o.que_cancel = o.fly.on;
                o.fly_cancel = !o.fly.on;
            }
        } else if (e.phase == OrderPhase::QUEUED) {
            if (e.action == OrderAction::NEW) {
                if (!o.new_queued || o.base.px != e.price_ticks) {
                    o.base.stamp = front_or_back();
                }
                o.new_queued = true;
                o.base.px = e.price_ticks;
                o.base.total = e.total_qty;
            } else if (e.action == OrderAction::REPLACE) {
                // A leg with nothing left (filled past its total) has no place in line to keep.
                const bool same = o.que.on && o.que.px == e.price_ticks && o.que.total > o.cum;
                o.que = {true, e.price_ticks, e.total_qty, same ? o.que.stamp : front_or_back()};
                o.que_id = e.op_clord_id;
                if (bounce) {
                    o.fly = {};
                }
            } else {
                o.que = {};
                o.que_cancel = true;
            }
        } else if (e.action == OrderAction::REPLACE) {
            if (o.fly.on && o.fly_id == e.op_clord_id) {
                o.fly = {};
            } else if (e.phase == OrderPhase::DROPPED && o.que.on && o.que_id == e.op_clord_id) {
                o.que = {};
            }
        } else if (e.action == OrderAction::CANCEL && e.phase == OrderPhase::DROPPED) {
            o.que_cancel = false;
        }
    }
    void report(const exec::OuchOutboundDecoded& r) {
        switch (r.type) {
            case OuchOutboundType::ACCEPTED:
                with(r.accepted.client_order_id, [](RefOrder& o) { o.acked = true; });
                break;
            case OuchOutboundType::EXECUTED:
                with(r.executed.client_order_id, [&](RefOrder& o) {
                    o.acked = true;
                    o.cum += r.executed.exec_qty;
                });
                if (r.executed.leaves_qty == 0) {
                    live.erase(r.executed.client_order_id);
                }
                break;
            case OuchOutboundType::CANCELED:
                live.erase(r.canceled.client_order_id);
                break;
            case OuchOutboundType::REPLACED: {
                const auto it = live.find(r.replaced.orig_client_order_id);
                if (it == live.end()) {
                    return;
                }
                RefOrder o = it->second;
                live.erase(it);
                const int64_t old_leaves = o.base.total - o.cum;
                const bool same_px = o.base.px == r.replaced.price_ticks;
                if (o.new_queued) {
                    o.base.stamp = same_px ? o.base.stamp : ++back_;
                } else if (priority_ == ReplacePriority::KEPT_ON_REDUCE && same_px &&
                           r.replaced.leaves_qty <= old_leaves) {
                    // keeps its place
                } else {
                    o.base.stamp = o.fly.stamp;  // the place it took when the replace was sent
                }
                o.base.px = r.replaced.price_ticks;
                o.base.total = r.replaced.leaves_qty + o.cum;
                o.acked = o.acked || !o.new_queued;
                o.fly = {};
                o.id = r.replaced.new_client_order_id;
                live[o.id] = o;
                break;
            }
            case OuchOutboundType::REJECTED:
                if (r.rejected.orig_msg_type == static_cast<uint8_t>(OuchInboundType::ENTER_ORDER)) {
                    live.erase(r.rejected.client_order_id);
                } else if (r.rejected.orig_msg_type == static_cast<uint8_t>(OuchInboundType::REPLACE_ORDER)) {
                    with(r.rejected.client_order_id, [](RefOrder& o) { o.fly = {}; });
                } else {
                    with(r.rejected.client_order_id, [](RefOrder& o) {
                        (o.fly_cancel ? o.fly_cancel : o.que_cancel) = false;
                    });
                }
                break;
        }
    }

    // Best price first; inside a price the sent legs, then the waiting ones, each by place in line.
    [[nodiscard]] std::vector<RefRow> rows(Side side) const {
        std::vector<RefRow> v;
        for (const auto& [id, o] : live) {
            if (o.side != side) {
                continue;
            }
            const bool changing = o.que.on || o.que_cancel;
            const unsigned base = o.new_queued                ? 0U
                                  : (o.fly.on || o.fly_cancel) ? 4U
                                  : changing                   ? 3U
                                  : o.acked                    ? 2U
                                                               : 1U;
            v.push_back({o.base.px, o.base.total - o.cum, base, o.new_queued, o.base.stamp, id});
            if (o.fly.on && o.fly.total > o.cum) {
                v.push_back({o.fly.px, o.fly.total - o.cum, changing ? 7U : 6U, false, o.fly.stamp, id});
            }
            if (o.que.on && o.que.total > o.cum) {
                v.push_back({o.que.px, o.que.total - o.cum, 5U, true, o.que.stamp, id});
            }
        }
        std::sort(v.begin(), v.end(), [side](const RefRow& a, const RefRow& b) {
            if (a.px != b.px) {
                return side == Side::BUY ? a.px > b.px : a.px < b.px;
            }
            return a.waiting != b.waiting ? !a.waiting : a.stamp < b.stamp;
        });
        return v;
    }

private:
    template <typename Fn>
    void with(uint64_t id, Fn&& fn) {
        if (const auto it = live.find(id); it != live.end()) {
            fn(it->second);
        }
    }
    ReplacePriority priority_;
    Skip skip_;
    int64_t back_{0};
    int64_t front_{0};
};

// ---- both together --------------------------------------------------------------------------------

constexpr bool has(LegMask m, unsigned b) { return (static_cast<unsigned>(m) >> b & 1U) != 0; }

template <std::size_t N>
[[nodiscard]] bool same(const OwnOrderBook<N>& book, const Reference& ref, LegMask random_mask) {
    bool ok = book.size() == ref.live.size();
    for (const Side side : {Side::BUY, Side::SELL}) {
        const auto rows = ref.rows(side);
        for (const LegMask m : {leg::kResting, leg::kMayTrade, leg::kTarget, leg::kQueueing, leg::kAll, random_mask}) {
            std::vector<LevelQty> want;
            LevelQty total{};
            std::vector<uint64_t> ids;
            for (const RefRow& r : rows) {
                if (!has(m, r.state)) {
                    continue;
                }
                if (want.empty() || want.back().price_ticks != r.px) {
                    want.push_back({r.px, 0, 0});
                }
                want.back().qty += r.qty;
                ++want.back().orders;
                total.qty += r.qty;
                ++total.orders;
                ids.push_back(r.id);
            }
            ok = ok && book.total(side, m) == total;
            ok = ok && book.best(side, m) == (want.empty() ? LevelQty{} : want.front());
            std::array<LevelQty, 5> top{};
            const std::size_t n = book.top(side, m, top);
            ok = ok && n == std::min<std::size_t>(want.size(), top.size()) &&
                 std::equal(top.begin(), top.begin() + static_cast<std::ptrdiff_t>(n), want.begin());
            for (const LevelQty& w : want) {
                ok = ok && book.at(side, w.price_ticks, m) == w;
            }
            std::vector<uint64_t> got;
            book.for_each_order(side, m, [&got](const OwnOrderView& o) {
                got.push_back(o.clord_id);
                return true;
            });
            ok = ok && got == ids;
            const OwnOrderView* const first = book.first(side, m);
            ok = ok && (ids.empty() ? first == nullptr : first != nullptr && first->clord_id == ids.front());
        }
        for (const RefRow& r : rows) {
            LevelSplit want{.price_ticks = r.px};
            for (const RefRow& q : rows) {
                if (q.px == r.px) {
                    want.qty[q.state] += q.qty;
                    ++want.orders[q.state];
                }
            }
            ok = ok && book.split_at(side, r.px) == want;
        }
        ok = ok && book.at(side, 7, leg::kAll) == LevelQty{.price_ticks = 7};
    }
    for (const auto& [id, o] : ref.live) {
        const OwnOrderView* const v = book.find(id);
        ok = ok && v != nullptr;
        if (v == nullptr) {
            continue;
        }
        ok = ok && v->side == o.side && v->price_ticks == o.base.px && v->leaves_qty == o.base.total - o.cum &&
             v->cum_qty == o.cum && v->new_queued == o.new_queued && v->acked == o.acked &&
             v->cancel_requested() == (o.fly_cancel || o.que_cancel) &&
             v->target_price() == (o.que.on ? o.que.px : o.fly.on ? o.fly.px : o.base.px);
        ok = ok && (!o.fly.on || (v->flying == OrderAction::REPLACE && v->flying_id == o.fly_id &&
                                  book.find(o.fly_id) == nullptr));
        ok = ok && (!o.que.on || (v->queued == OrderAction::REPLACE && v->queued_id == o.que_id));
    }
    return ok;
}

template <std::size_t N>
struct Pair {
    explicit Pair(ReplacePriority p = ReplacePriority::ALWAYS_LOST, Skip skip = NOTHING)
        : book(std::make_unique<OwnOrderBook<N>>(p)), ref(p, skip) {}
    std::unique_ptr<OwnOrderBook<N>> book;
    Reference ref;
    uint64_t next_id{1};

    [[nodiscard]] bool ok(LegMask m = leg::kAll) const { return same(*book, ref, m); }

    uint64_t submit(Side side, int64_t px, uint32_t qty) {
        const uint64_t id = next_id++;
        LLTS_EXPECT_TRUE(book->on_order_submitted(side, id, px, qty));
        ref.submitted(side, id, px, qty);
        return id;
    }
    void state(OrderPhase ph, OrderAction a, uint64_t id, uint64_t op = 0, int64_t px = 0, int64_t total = 0,
               OrderCause cause = OrderCause::NONE) {
        const OrderStateEvent e{.clord_id = id, .op_clord_id = op, .price_ticks = px, .total_qty = total,
                                .action = a, .phase = ph, .cause = cause};
        book->on_order_state(e);
        ref.state(e);
    }
    void report(const exec::OuchOutboundDecoded& r) {
        (void)book->on_exec_report(r);
        ref.report(r);
    }
    uint64_t send(Side side, int64_t px, uint32_t qty) {
        const uint64_t id = submit(side, px, qty);
        state(OrderPhase::SENT, OrderAction::NEW, id, id, px, qty);
        return id;
    }
    uint64_t queue(Side side, int64_t px, uint32_t qty) {
        const uint64_t id = submit(side, px, qty);
        state(OrderPhase::QUEUED, OrderAction::NEW, id, id, px, qty);
        return id;
    }
    uint64_t replace(uint64_t id, int64_t px, int64_t total, OrderPhase ph = OrderPhase::SENT) {
        const uint64_t op = next_id++;
        state(ph, OrderAction::REPLACE, id, op, px, total);
        return op;
    }
    void ack(uint64_t id) {
        exec::OuchOutboundDecoded r{};
        r.type = OuchOutboundType::ACCEPTED;
        r.accepted.client_order_id = id;
        report(r);
    }
    void fill(uint64_t id, uint32_t qty) {
        const RefOrder& o = ref.live.at(id);
        exec::OuchOutboundDecoded r{};
        r.type = OuchOutboundType::EXECUTED;
        r.executed.client_order_id = id;
        r.executed.exec_qty = qty;
        r.executed.exec_price_ticks = o.base.px;
        r.executed.leaves_qty = static_cast<uint32_t>(o.base.total - o.cum - qty);
        report(r);
    }
    void canceled(uint64_t id) {
        exec::OuchOutboundDecoded r{};
        r.type = OuchOutboundType::CANCELED;
        r.canceled.client_order_id = id;
        report(r);
    }
    void replaced(uint64_t id, uint64_t successor, int64_t px, int64_t leaves) {
        exec::OuchOutboundDecoded r{};
        r.type = OuchOutboundType::REPLACED;
        r.replaced.orig_client_order_id = id;
        r.replaced.new_client_order_id = successor;
        r.replaced.price_ticks = px;
        r.replaced.leaves_qty = static_cast<uint32_t>(leaves);
        report(r);
    }
    void replaced(uint64_t id) {  // the change in flight went through
        const RefOrder o = ref.live.at(id);
        replaced(id, o.fly_id, o.fly.px, o.fly.total - o.cum);
    }
    void rejected(uint64_t id, OuchInboundType what) {
        exec::OuchOutboundDecoded r{};
        r.type = OuchOutboundType::REJECTED;
        r.rejected.client_order_id = id;
        r.rejected.orig_msg_type = static_cast<uint8_t>(what);
        report(r);
    }
};

struct Rng {
    uint64_t s;
    uint64_t next() {
        uint64_t z = (s += 0x9E37'79B9'7F4A'7C15ULL);
        z = (z ^ (z >> 30U)) * 0xBF58'476D'1CE4'E5B9ULL;
        z = (z ^ (z >> 27U)) * 0x94D0'49BB'1331'11EBULL;
        return z ^ (z >> 31U);
    }
    uint32_t below(uint32_t n) { return static_cast<uint32_t>(next() % n); }
};

struct Coverage {
    std::size_t three_prices{0};  // orders seen at three different prices, summed over the steps
    std::size_t bounced{0};
    std::size_t kept_place{0};
    std::size_t deepest_side{0};  // legs on one side
};

// One random event the host could emit in the present state.
template <std::size_t N>
void step(Pair<N>& p, Rng& r, int64_t band, Coverage& cov) {
    const auto price = [&](Side side) {
        return side == Side::BUY ? 1'000 - static_cast<int64_t>(r.below(static_cast<uint32_t>(band)))
                                 : 1'001 + static_cast<int64_t>(r.below(static_cast<uint32_t>(band)));
    };
    const auto size = [&] { return 10U * (1U + r.below(5)); };
    if (p.ref.live.empty() || (p.book->can_add() && r.below(4) == 0)) {
        const Side side = r.below(3) == 0 ? Side::SELL : Side::BUY;
        r.below(3) == 0 ? p.queue(side, price(side), size()) : p.send(side, price(side), size());
        return;
    }
    auto it = p.ref.live.begin();
    std::advance(it, r.below(static_cast<uint32_t>(p.ref.live.size())));
    const RefOrder o = it->second;  // copy: the events below change the map
    const int64_t px = price(o.side);
    const int64_t total = o.cum + size();
    const auto bounce_replace = [&] {
        ++cov.bounced;
        if (o.que.on || o.que_cancel) {
            p.state(OrderPhase::SUPERSEDED, OrderAction::REPLACE, o.id, o.fly_id);
        } else {
            p.state(OrderPhase::QUEUED, OrderAction::REPLACE, o.id, o.fly_id, o.fly.px, o.fly.total,
                    OrderCause::CORE_THROTTLED);
        }
    };
    if (o.new_queued) {
        switch (r.below(6)) {
            case 0:
                p.state(OrderPhase::DROPPED, OrderAction::NEW, o.id, o.id);
                p.rejected(o.id, OuchInboundType::ENTER_ORDER);
                return;
            case 1: {
                const uint64_t id = p.next_id++;
                const int64_t to = r.below(2) == 0 ? o.base.px : px;
                p.replaced(o.id, id, to, total);
                p.state(OrderPhase::QUEUED, OrderAction::NEW, id, id, to, total);
                return;
            }
            default:
                p.state(OrderPhase::SENT, OrderAction::NEW, o.id, o.id, o.base.px, o.base.total);
                return;
        }
    }
    if (r.below(8) == 0) {  // a fill can come at any time after the order was sent
        const int64_t leaves = o.base.total - o.cum;
        p.fill(o.id, static_cast<uint32_t>(r.below(3) == 0 ? leaves : 1 + r.below(static_cast<uint32_t>(leaves))));
        return;
    }
    if (!o.acked && r.below(3) != 0) {
        const bool changing = o.fly.on || o.fly_cancel || o.que.on || o.que_cancel;
        if (!changing && r.below(5) == 0) {
            ++cov.bounced;
            p.state(OrderPhase::QUEUED, OrderAction::NEW, o.id, o.id, o.base.px, o.base.total,
                    OrderCause::CORE_THROTTLED);
        } else if (!changing && r.below(9) == 0) {
            p.rejected(o.id, OuchInboundType::ENTER_ORDER);
        } else {
            p.ack(o.id);
        }
        return;
    }
    if (o.fly_cancel) {
        r.below(3) == 0 ? p.rejected(o.id, OuchInboundType::CANCEL_ORDER) : p.canceled(o.id);
        return;
    }
    if (o.fly.on) {
        switch (r.below(8)) {
            case 0:
                p.rejected(o.id, OuchInboundType::REPLACE_ORDER);
                return;
            case 1:
                bounce_replace();
                return;
            case 2:
                p.state(r.below(2) == 0 ? OrderPhase::SENT : OrderPhase::QUEUED, OrderAction::CANCEL, o.id);
                return;
            case 3:
            case 4:
                if (!o.que_cancel) {
                    if (o.que.on) {
                        p.state(OrderPhase::SUPERSEDED, OrderAction::REPLACE, o.id, o.que_id);
                    }
                    p.replace(o.id, r.below(3) == 0 && o.que.on ? o.que.px : px, total, OrderPhase::QUEUED);
                }
                return;
            case 5:
                if (o.que.on) {
                    p.state(OrderPhase::DROPPED, OrderAction::REPLACE, o.id, o.que_id);
                }
                return;
            default:
                if (o.fly.total > o.cum) {
                    cov.kept_place += o.fly.px == o.base.px && o.fly.total <= o.base.total ? 1U : 0U;
                    p.replaced(o.id);
                } else {
                    p.canceled(o.id);
                }
                return;
        }
    }
    if (o.que_cancel) {
        p.state(OrderPhase::SENT, OrderAction::CANCEL, o.id);
        return;
    }
    if (o.que.on) {
        if (o.que.total > o.cum) {
            p.state(OrderPhase::SENT, OrderAction::REPLACE, o.id, o.que_id, o.que.px, o.que.total);
        } else {
            p.state(OrderPhase::DROPPED, OrderAction::REPLACE, o.id, o.que_id);
        }
        return;
    }
    switch (r.below(8)) {
        case 0:
            p.state(OrderPhase::SENT, OrderAction::CANCEL, o.id);
            return;
        case 1:
            p.state(OrderPhase::QUEUED, OrderAction::CANCEL, o.id);
            return;
        case 2:
        case 3:
            p.replace(o.id, px, total, OrderPhase::QUEUED);
            return;
        case 4:  // same price, smaller
            p.replace(o.id, o.base.px, std::max<int64_t>(o.cum + 1, o.base.total - 5));
            return;
        default:
            p.replace(o.id, px, total);
            return;
    }
}

template <std::size_t N>
std::size_t run_random(uint64_t seed, std::size_t events, int64_t band, ReplacePriority prio, Coverage& cov,
                       Skip skip = NOTHING) {  // returns the first step that differs, or `events`
    Pair<N> p{prio, skip};
    Rng r{seed};
    for (std::size_t i = 0; i < events; ++i) {
        step(p, r, band, cov);
        if (!p.ok(LegMask{static_cast<uint8_t>(r.next())})) {
            return i;
        }
        std::size_t buys = 0;
        for (const auto& [id, o] : p.ref.live) {
            const bool three = o.fly.on && o.que.on && o.fly.total > o.cum && o.que.total > o.cum &&
                               o.base.px != o.fly.px && o.fly.px != o.que.px && o.base.px != o.que.px;
            cov.three_prices += three ? 1U : 0U;
            buys += o.side == Side::BUY ? 1U + (o.fly.on ? 1U : 0U) + (o.que.on ? 1U : 0U) : 0U;
        }
        cov.deepest_side = std::max(cov.deepest_side, buys);
    }
    return p.book->untracked_reports() == 0 ? events : 0;
}

}  // namespace

// ---- compile-time contract ------------------------------------------------------------------------

template <typename B>
concept AsksWithoutMask = requires(const B& b) { b.best(Side::BUY); } || requires(const B& b) { b.total(Side::BUY); } ||
                          requires(const B& b) { b.at(Side::BUY, int64_t{100}); } ||
                          requires(const B& b) { b.first(Side::BUY); };
template <typename B, typename M>
concept AsksWith = requires(const B& b, M m) { b.best(Side::BUY, m); };
static_assert(!AsksWithoutMask<OwnOrderBook<>>);
static_assert(AsksWith<OwnOrderBook<>, LegMask> && !AsksWith<OwnOrderBook<>, int> &&
              !AsksWith<OwnOrderBook<>, uint8_t>);
static_assert((leg::kResting | leg::kFlying | leg::kQueueing) == leg::kAll);
static_assert(OwnOrderBook<>::kMaxLegs == 3 * kMaxOwnOrders);

// ---- tests ----------------------------------------------------------------------------------------

LLTS_TEST(own_book_matches_the_reference_on_random_events) {
    Coverage cov{};
    for (uint64_t seed = 1; seed <= 6; ++seed) {
        for (const auto prio : {ReplacePriority::ALWAYS_LOST, ReplacePriority::KEPT_ON_REDUCE}) {
            LLTS_EXPECT_EQ(run_random<4>(seed, 6'000, 4, prio, cov), 6'000U);
            LLTS_EXPECT_EQ(run_random<16>(seed, 4'000, 5, prio, cov), 4'000U);
            LLTS_EXPECT_EQ(run_random<64>(seed, 1'500, 40, prio, cov), 1'500U);
        }
    }
    LLTS_EXPECT_TRUE(cov.three_prices > 1'000);
    LLTS_EXPECT_TRUE(cov.bounced > 500);
    LLTS_EXPECT_TRUE(cov.kept_place > 100);
    LLTS_EXPECT_TRUE(cov.deepest_side > 64);
}

// The comparison has to notice a wrong place in line, or it proves nothing about it.
LLTS_TEST(own_book_comparison_notices_a_wrong_order_inside_a_level) {
    Coverage cov{};
    LLTS_EXPECT_TRUE(run_random<16>(1, 4'000, 4, ReplacePriority::ALWAYS_LOST, cov, SKIP_RELEASE_TO_TAIL) < 4'000);
    LLTS_EXPECT_TRUE(run_random<16>(1, 4'000, 4, ReplacePriority::ALWAYS_LOST, cov, SKIP_BOUNCE_FRONT) < 4'000);
}

LLTS_TEST(own_book_shows_an_order_at_three_prices_while_a_second_replace_waits) {
    Pair<8> p;
    const uint64_t a = p.send(Side::BUY, 100, 10);
    p.ack(a);
    const uint64_t b = p.replace(a, 101, 20);
    const uint64_t c = p.replace(a, 102, 30, OrderPhase::QUEUED);
    LLTS_EXPECT_TRUE(p.ok());
    const auto& book = *p.book;
    LLTS_EXPECT_TRUE((book.at(Side::BUY, 100, leg::kLeavingFlying) == LevelQty{100, 10, 1}));
    LLTS_EXPECT_TRUE((book.at(Side::BUY, 101, leg::kTransitFlying) == LevelQty{101, 20, 1}));
    LLTS_EXPECT_TRUE((book.at(Side::BUY, 102, leg::kArrivingQueued) == LevelQty{102, 30, 1}));
    LLTS_EXPECT_EQ(book.best(Side::BUY, leg::kResting).price_ticks, 100);
    LLTS_EXPECT_EQ(book.best(Side::BUY, leg::kMayTrade).price_ticks, 101);
    LLTS_EXPECT_EQ(book.best(Side::BUY, leg::kTarget).price_ticks, 102);
    LLTS_EXPECT_EQ(book.total(Side::BUY, leg::kTarget).qty, 30);
    LLTS_EXPECT_EQ(book.find(a)->target_price(), 102);

    // The second replace expires: the first one is still on its way and must not disappear with it.
    p.state(OrderPhase::DROPPED, OrderAction::REPLACE, a, c);
    LLTS_EXPECT_TRUE(p.ok());
    LLTS_EXPECT_TRUE((book.at(Side::BUY, 101, leg::kArrivingFlying) == LevelQty{101, 20, 1}));

    p.replaced(a);
    LLTS_EXPECT_TRUE(p.ok());
    LLTS_EXPECT_TRUE(book.find(a) == nullptr);
    LLTS_EXPECT_TRUE(book.find(b) != nullptr);
    LLTS_EXPECT_EQ(book.total(Side::BUY, leg::kAll).orders, 1U);
}

LLTS_TEST(own_book_places_a_replace_where_it_was_when_sent) {
    Pair<8> p;
    const uint64_t a = p.send(Side::SELL, 100, 10);
    const uint64_t b = p.replace(a, 101, 10);         // sent first ...
    const uint64_t later = p.send(Side::SELL, 101, 10);  // ... so it is ahead of this one
    const uint64_t waiting = p.queue(Side::SELL, 101, 10);
    p.ack(later);
    p.replaced(a);
    LLTS_EXPECT_TRUE(p.ok());
    std::vector<uint64_t> ids;
    p.book->for_each_order(Side::SELL, leg::kAll, [&ids](const OwnOrderView& o) {
        ids.push_back(o.clord_id);
        return true;
    });
    LLTS_EXPECT_TRUE((ids == std::vector<uint64_t>{b, later, waiting}));
}

LLTS_TEST(own_book_holds_every_order_at_three_prices_on_one_side) {
    Pair<kMaxOwnOrders> p;
    std::vector<uint64_t> ids;
    for (std::size_t i = 0; i < kMaxOwnOrders; ++i) {
        LLTS_EXPECT_TRUE(p.book->can_add());
        ids.push_back(p.send(Side::BUY, 10'000 - static_cast<int64_t>(i), 10));
    }
    for (std::size_t i = 0; i < ids.size(); ++i) {
        p.replace(ids[i], 20'000 - static_cast<int64_t>(i), 10);
        p.replace(ids[i], 30'000 - static_cast<int64_t>(i), 10, OrderPhase::QUEUED);
    }
    LLTS_EXPECT_EQ(p.book->total(Side::BUY, leg::kAll).orders, uint32_t{OwnOrderBook<>::kMaxLegs});
    LLTS_EXPECT_TRUE(p.ok());
    LLTS_EXPECT_TRUE(!p.book->can_add());
    LLTS_EXPECT_TRUE(!p.book->on_order_submitted(Side::BUY, 1'000'000, 1, 10));  // no slot: says so
    LLTS_EXPECT_TRUE(p.ok());
    p.canceled(ids[7]);
    LLTS_EXPECT_TRUE(p.book->can_add());
    LLTS_EXPECT_TRUE(!p.book->can_add(1));
    LLTS_EXPECT_TRUE(p.ok());
}

LLTS_TEST(own_book_takes_the_price_that_was_sent_for_a_market_order) {
    Pair<4> p;
    const uint64_t id = p.submit(Side::BUY, 100, 10);  // the host announces the mid ...
    p.state(OrderPhase::SENT, OrderAction::NEW, id, id, 105, 10);  // ... and sends the protection price
    LLTS_EXPECT_TRUE(p.ok());
    LLTS_EXPECT_EQ(p.book->best(Side::BUY, leg::kMayTrade).price_ticks, 105);
}

LLTS_TEST(own_book_reports_fills_and_counts_what_it_does_not_know) {
    Pair<4> p;
    const uint64_t id = p.send(Side::SELL, 100, 10);
    exec::OuchOutboundDecoded r{};
    r.type = OuchOutboundType::EXECUTED;
    r.executed.client_order_id = id;
    r.executed.exec_qty = 4;
    r.executed.exec_price_ticks = 101;
    r.executed.leaves_qty = 6;
    OwnFill f{};
    LLTS_EXPECT_TRUE(p.book->on_exec_report(r, &f));
    LLTS_EXPECT_TRUE(f.clord_id == id && f.side == Side::SELL && f.qty == 4 && f.price_ticks == 101 && !f.order_done);
    r.executed.exec_qty = 6;
    r.executed.leaves_qty = 0;
    LLTS_EXPECT_TRUE(p.book->on_exec_report(r, &f));
    LLTS_EXPECT_TRUE(f.order_done);
    LLTS_EXPECT_EQ(p.book->size(), 0U);
    LLTS_EXPECT_EQ(p.book->untracked_reports(), 0U);

    LLTS_EXPECT_TRUE(!p.book->on_exec_report(r, &f));  // unknown by now
    LLTS_EXPECT_EQ(p.book->untracked_reports(), 1U);
    const OrderStateEvent dropped{.clord_id = id, .op_clord_id = 9, .action = OrderAction::REPLACE,
                                  .phase = OrderPhase::DROPPED};
    p.book->on_order_state(dropped);  // normal after the order finished
    LLTS_EXPECT_EQ(p.book->untracked_reports(), 1U);

    p.book->reset();
    LLTS_EXPECT_EQ(p.book->state_hash(), OwnOrderBook<4>{}.state_hash());
}

// A lost event has to show: the reference applies one the book did not get.
LLTS_TEST(own_book_comparison_notices_a_lost_event) {
    Pair<4> p;
    const uint64_t id = p.send(Side::BUY, 100, 10);
    p.ack(id);
    LLTS_EXPECT_TRUE(p.ok());
    const uint64_t before = p.book->state_hash();
    const OrderStateEvent e{.clord_id = id, .op_clord_id = 50, .price_ticks = 101, .total_qty = 10,
                            .action = OrderAction::REPLACE, .phase = OrderPhase::SENT};
    p.ref.state(e);
    LLTS_EXPECT_TRUE(!p.ok());
    p.book->on_order_state(e);
    LLTS_EXPECT_TRUE(p.ok());
    LLTS_EXPECT_TRUE(p.book->state_hash() != before);
}

LLTS_TEST(own_book_never_allocates) {
    auto book = std::make_unique<OwnOrderBook<>>();
    int64_t seen = 0;
    uint64_t allocs = 1;
    {
        const memory::ScopedNoAlloc guard{false};
        for (uint64_t id = 1; id <= kMaxOwnOrders; ++id) {
            const int64_t px = 1'000 + static_cast<int64_t>(id % 40);
            (void)book->on_order_submitted(Side::BUY, id, px, 10);
            book->on_order_state({.clord_id = id, .op_clord_id = id + 1'000, .price_ticks = px + 1, .total_qty = 10,
                                  .action = OrderAction::REPLACE, .phase = OrderPhase::SENT});
            exec::OuchOutboundDecoded r{};
            r.type = OuchOutboundType::REPLACED;
            r.replaced.orig_client_order_id = id;
            r.replaced.new_client_order_id = id + 1'000;
            r.replaced.price_ticks = px + 1;
            r.replaced.leaves_qty = 10;
            (void)book->on_exec_report(r);
            seen += book->best(Side::BUY, leg::kResting).qty;
        }
        allocs = guard.allocs_since_enter();
    }
    LLTS_EXPECT_TRUE(seen > 0);
    LLTS_EXPECT_EQ(allocs, 0U);
}

LLTS_TEST_MAIN()
