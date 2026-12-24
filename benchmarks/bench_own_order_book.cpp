// Cost of OwnOrderBook (strategy/own_order_book.hpp) on this machine, next to OwnOrderTracker.
//
// N orders rest at random prices near the touch and are replaced over and over, one in ten through
// three prices at once (a second replace waiting behind the first). One "event" is one callback.
//
//   update  : the callback alone
//   + best  : callback, then best price and quantity on both sides (what may trade)
//   + top 5 : callback, then the best five prices on both sides
//   + total : callback, then the open quantity on both sides
//   tracker : OwnOrderTracker (16 slots, its default, or 256) with the same orders and callbacks,
//             and working_qty() for "+ total"
//
// Times are per event, over batches of 32: mean, and P99.9 of the batches. Best of 7 passes.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/strategy/own_order_book.hpp"
#include "llts/strategy/own_order_tracker.hpp"

using namespace llts;
using namespace llts::strategy;
using protocol::OrderAction;
using protocol::Side;

namespace {

struct Step {
    enum Kind : uint8_t { SUBMIT, STATE, REPORT } kind{SUBMIT};
    Side side{Side::NONE};
    uint64_t id{0};
    int64_t px{0};
    OrderStateEvent state{};
    exec::OuchOutboundDecoded report{};
};

struct Rng {
    uint64_t s;
    uint32_t below(uint32_t n) {
        s = s * 6'364'136'223'846'793'005ULL + 1'442'695'040'888'963'407ULL;
        return static_cast<uint32_t>((s >> 33U) % n);
    }
};

struct Tape {
    std::vector<Step> setup;
    std::vector<Step> steps;
};

Tape make_tape(std::size_t orders, std::size_t events) {
    Tape t;
    Rng r{42};
    struct Live {
        uint64_t id;
        Side side;
    };
    std::vector<Live> live;
    uint64_t next = 1;
    const uint32_t band = std::max<uint32_t>(3, static_cast<uint32_t>(orders / 4));
    const auto price = [&](Side s) {
        const auto d = static_cast<int64_t>(r.below(band));
        return s == Side::BUY ? 10'000 - d : 10'001 + d;
    };
    const auto change = [&](std::vector<Step>& out, uint64_t id, uint64_t op, int64_t px, OrderPhase ph) {
        out.push_back({.kind = Step::STATE,
                       .state = {.clord_id = id, .op_clord_id = op, .price_ticks = px, .total_qty = 10,
                                 .action = OrderAction::REPLACE, .phase = ph}});
    };
    const auto done = [&](std::vector<Step>& out, uint64_t id, uint64_t op, int64_t px) {
        Step s{.kind = Step::REPORT};
        s.report.type = exec::OuchOutboundType::REPLACED;
        s.report.replaced.orig_client_order_id = id;
        s.report.replaced.new_client_order_id = op;
        s.report.replaced.price_ticks = px;
        s.report.replaced.leaves_qty = 10;
        out.push_back(s);
    };
    for (std::size_t i = 0; i < orders; ++i) {
        const Side side = i % 2 == 0 ? Side::BUY : Side::SELL;
        t.setup.push_back({.kind = Step::SUBMIT, .side = side, .id = next, .px = price(side)});
        Step ack{.kind = Step::REPORT};
        ack.report.type = exec::OuchOutboundType::ACCEPTED;
        ack.report.accepted.client_order_id = next;
        t.setup.push_back(ack);
        live.push_back({next++, side});
    }
    while (t.steps.size() < events) {
        Live& o = live[r.below(static_cast<uint32_t>(orders))];
        const uint64_t a = next++;
        const int64_t pa = price(o.side);
        change(t.steps, o.id, a, pa, OrderPhase::SENT);
        if (r.below(10) == 0) {
            const uint64_t b = next++;
            const int64_t pb = price(o.side);
            change(t.steps, o.id, b, pb, OrderPhase::QUEUED);
            done(t.steps, o.id, a, pa);
            change(t.steps, a, b, pb, OrderPhase::SENT);
            done(t.steps, a, b, pb);
            o.id = b;
        } else {
            done(t.steps, o.id, a, pa);
            o.id = a;
        }
    }
    return t;
}

struct Cost {
    double mean{1e9};
    double p999{1e9};
};

template <typename Apply>
Cost measure(const Tape& tape, Apply&& make) {
    Cost best;
    std::vector<double> batch;
    for (int pass = 0; pass < 7; ++pass) {
        auto apply = make();
        for (const Step& s : tape.setup) {
            apply(s);
        }
        batch.clear();
        uint64_t total = 0;
        for (std::size_t i = 0; i + 32 <= tape.steps.size(); i += 32) {
            const uint64_t t0 = common::HardwareClock::monotonic_ns();
            for (std::size_t j = i; j < i + 32; ++j) {
                apply(tape.steps[j]);
            }
            const uint64_t d = common::HardwareClock::monotonic_ns() - t0;
            total += d;
            batch.push_back(static_cast<double>(d) / 32.0);
        }
        const auto k = static_cast<std::ptrdiff_t>(batch.size() * 999 / 1000);
        std::nth_element(batch.begin(), batch.begin() + k, batch.end());
        best.mean = std::min(best.mean, static_cast<double>(total) / static_cast<double>(batch.size() * 32));
        best.p999 = std::min(best.p999, batch[static_cast<std::size_t>(k)]);
    }
    return best;
}

int64_t g_sink = 0;

enum class Query : uint8_t { NONE, BEST, TOP5, TOTAL };

Cost book_cost(const Tape& tape, Query q) {
    auto book = std::make_unique<OwnOrderBook<>>();
    return measure(tape, [&] {
        book->reset();
        return [&book, q](const Step& s) {
            switch (s.kind) {
                case Step::SUBMIT:
                    (void)book->on_order_submitted(s.side, s.id, s.px, 10);
                    break;
                case Step::STATE:
                    book->on_order_state(s.state);
                    break;
                case Step::REPORT:
                    (void)book->on_exec_report(s.report);
                    break;
            }
            for (const Side side : {Side::BUY, Side::SELL}) {
                if (q == Query::BEST) {
                    g_sink += book->best(side, leg::kMayTrade).qty;
                } else if (q == Query::TOP5) {
                    std::array<LevelQty, 5> top{};
                    g_sink += static_cast<int64_t>(book->top(side, leg::kMayTrade, top)) + top[0].qty;
                } else if (q == Query::TOTAL) {
                    g_sink += book->total(side, leg::kMayTrade).qty;
                }
            }
        };
    });
}

template <std::size_t Capacity>
Cost tracker_cost(const Tape& tape, Query q) {
    auto trk = std::make_unique<OwnOrderTracker<Capacity>>();
    return measure(tape, [&] {
        trk->reset();
        return [&trk, q](const Step& s) {
            switch (s.kind) {
                case Step::SUBMIT:
                    trk->add(s.side, s.id, s.px, 10);
                    break;
                case Step::STATE:
                    trk->mark_change_sent(s.state.clord_id);
                    break;
                case Step::REPORT:
                    (void)trk->on_exec_report(s.report);
                    break;
            }
            if (q == Query::TOTAL) {
                g_sink += trk->working_qty(Side::BUY) + trk->working_qty(Side::SELL);
            }
        };
    });
}

}  // namespace

int main() {
    std::printf("OwnOrderBook<%zu>: %zu bytes; OwnOrderBook<16>: %zu bytes\n", kMaxOwnOrders, sizeof(OwnOrderBook<>),
                sizeof(OwnOrderBook<16>));
    std::printf("ns per event, mean / P99.9\n");
    std::printf("%7s %15s %15s %15s %15s | %15s %15s\n", "orders", "update", "+ best", "+ top 5", "+ total",
                "tracker", "tracker + total");
    for (const std::size_t n : {2U, 8U, 16U, 64U, 256U}) {
        const Tape tape = make_tape(n, 200'000);
        const bool few = n <= 16;
        const std::array<Cost, 6> c{book_cost(tape, Query::NONE),
                                    book_cost(tape, Query::BEST),
                                    book_cost(tape, Query::TOP5),
                                    book_cost(tape, Query::TOTAL),
                                    few ? tracker_cost<16>(tape, Query::NONE) : tracker_cost<256>(tape, Query::NONE),
                                    few ? tracker_cost<16>(tape, Query::TOTAL) : tracker_cost<256>(tape, Query::TOTAL)};
        std::printf("%7zu", n);
        for (std::size_t i = 0; i < c.size(); ++i) {
            std::printf("%s %6.1f / %6.1f", i == 4 ? " |" : "", c[i].mean, c[i].p999);
        }
        std::printf("\n");
        std::fflush(stdout);
    }
    return g_sink == 42 ? 1 : 0;
}
