#include "tests/test_framework.hpp"

#include <array>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <vector>

#include "llts/md/l3_order_book.hpp"
#include "llts/md/reference_order_book.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/sim/exchange_simulator.hpp"

using namespace llts::md;
using namespace llts::protocol;

LLTS_TEST(L3OrderBookOperationsNonBookTradeAndReanchor) {
    auto l3 = std::make_unique<L3OrderBook<16384, 32768>>();
    ReferenceOrderBook ref;
    l3->clear(1, 1);
    ref.clear(1);

    // Verify all operations execute with ZERO dynamic allocation in L3OrderBook!
    {
        llts::memory::ScopedNoAlloc no_alloc(true);

        LLTS_EXPECT_TRUE(l3->add_order(101, Side::BUY, 100'000, 100));
        LLTS_EXPECT_TRUE(l3->add_order(102, Side::BUY, 100'000, 50));
        LLTS_EXPECT_TRUE(l3->add_order(103, Side::BUY, 99'995, 200));
        LLTS_EXPECT_TRUE(l3->add_order(201, Side::SELL, 100'010, 80));
        LLTS_EXPECT_TRUE(l3->add_order(202, Side::SELL, 100'020, 120));

        // Partial execute order 101 by 40 -> leaves 60, level total 110
        LLTS_EXPECT_TRUE(l3->execute_order(101, 40));
        LLTS_EXPECT_EQ(l3->best_bid().price_ticks, 100'000LL);
        LLTS_EXPECT_EQ(l3->best_bid().qty, 110LL);
        LLTS_EXPECT_EQ(l3->total_volume(), 40LL);

        // Non-Book Trade Print MUST NOT deduct resting book quantity!
        l3->record_non_book_trade(100'005, 500);
        LLTS_EXPECT_EQ(l3->best_bid().qty, 110LL);
        LLTS_EXPECT_EQ(l3->best_ask().qty, 80LL);
        LLTS_EXPECT_EQ(l3->last_trade_price(), 100'005LL);
        LLTS_EXPECT_EQ(l3->last_trade_qty(), 500LL);
        LLTS_EXPECT_EQ(l3->total_volume(), 540LL);

        // Full execute remaining 60 of order 101 -> removes node 101, level remains 50 (order 102)
        LLTS_EXPECT_TRUE(l3->execute_order(101, 60));
        LLTS_EXPECT_EQ(l3->best_bid().qty, 50LL);
        LLTS_EXPECT_TRUE(l3->find_order(101) == nullptr);

        // Reduce order 102 by 20 -> 30 left
        LLTS_EXPECT_TRUE(l3->reduce_order(102, 20));
        LLTS_EXPECT_EQ(l3->best_bid().qty, 30LL);

        // Replace order 102 -> 104 @ 100'002 qty 90
        LLTS_EXPECT_TRUE(l3->replace_order(102, 104, 100'002, 90));
        LLTS_EXPECT_EQ(l3->best_bid().price_ticks, 100'002LL);
        LLTS_EXPECT_EQ(l3->best_bid().qty, 90LL);

        // Microprice & Imbalance check (pure integer fixed-point)
        const auto tob = l3->top_of_book();
        LLTS_EXPECT_TRUE(tob.has_both());
        LLTS_EXPECT_EQ(tob.spread_ticks(), 8LL);
        // microprice = (100002 * 80 + 100010 * 90) / 170 = 17001060 / 170 = 100006
        LLTS_EXPECT_EQ(tob.microprice_ticks(), 100'006LL);
        // imbalance = (90 - 80) * 10000 / 170 = 588 bps
        LLTS_EXPECT_EQ(tob.imbalance_bps(), 588LL);

        // Export BookView
        llts::core::BookView bv;
        bv.reset(1);
        l3->populate_book_view(bv, 1, 12345);
        LLTS_EXPECT_EQ(bv.best_bid_price(), 100'002LL);
        LLTS_EXPECT_EQ(bv.best_ask_price(), 100'010LL);
        LLTS_EXPECT_TRUE(bv.is_consistent());

        // Extreme far-away price outside 4096-tick ladder window -> overflow & reanchor!
        LLTS_EXPECT_TRUE(l3->add_order(301, Side::SELL, 150'000, 25));
        LLTS_EXPECT_EQ(l3->overflow_level_count(), 1U);
        l3->reanchor(150'000);
        LLTS_EXPECT_GE(l3->reanchor_count(), 1ULL);

        // Delete all orders -> empty book
        LLTS_EXPECT_TRUE(l3->delete_order(103));
        LLTS_EXPECT_TRUE(l3->delete_order(104));
        LLTS_EXPECT_TRUE(l3->delete_order(201));
        LLTS_EXPECT_TRUE(l3->delete_order(202));
        LLTS_EXPECT_TRUE(l3->delete_order(301));
        LLTS_EXPECT_EQ(l3->order_count(), 0U);
        LLTS_EXPECT_EQ(l3->best_bid().qty, 0LL);
        LLTS_EXPECT_EQ(l3->best_ask().qty, 0LL);

        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }
}

// Moving the price window relocates every level: into the new window or into the overflow array
// (MaxOverflowLevels per side). When they did not all fit, the rest was dropped: the orders stayed
// in the book, their price level did not, and the best price was wrong.
LLTS_TEST(L3ReanchorKeepsEveryLevelOfTheMovingSide) {
    auto l3 = std::make_unique<L3OrderBook<>>();
    l3->clear(1, 1);
    uint64_t id = 0;
    for (int64_t px = 10'000; px <= 10'256; ++px) {  // 257 levels: one more than the overflow holds
        LLTS_REQUIRE(l3->add_order(++id, Side::BUY, px, 1));
    }
    for (int64_t px = 20'000; px <= 20'128; ++px) {  // the 129th triggers the automatic re-anchor
        LLTS_REQUIRE(l3->add_order(++id, Side::BUY, px, 1));
        LLTS_EXPECT_EQ(l3->best_bid().price_ticks, px);
    }
    for (uint64_t o = 258; o <= id; ++o) {
        LLTS_REQUIRE(l3->execute_order(o, 1));
    }
    LLTS_EXPECT_EQ(l3->order_count(), 257U);
    // walk down through every remaining level
    for (int64_t px = 10'256; px >= 10'000; --px) {
        LLTS_REQUIRE(l3->best_bid().price_ticks == px);
        LLTS_REQUIRE(l3->delete_order(static_cast<uint64_t>(px - 10'000 + 1)));
    }
    LLTS_EXPECT_EQ(l3->order_count(), 0U);
    LLTS_EXPECT_EQ(l3->best_bid().qty, 0);
}

// The window is shared: a move wanted by one side must not lose levels of the other one.
LLTS_TEST(L3ReanchorKeepsEveryLevelOfTheOtherSide) {
    auto l3 = std::make_unique<L3OrderBook<>>();
    l3->clear(1, 1);
    uint64_t id = 0;
    for (int64_t px = 10'000; px < 10'300; ++px) {
        LLTS_REQUIRE(l3->add_order(++id, Side::SELL, px, 1));
    }
    for (int64_t px = 2'000; px < 2'129; ++px) {
        LLTS_REQUIRE(l3->add_order(++id, Side::BUY, px, 1));
    }
    LLTS_EXPECT_EQ(l3->best_bid().price_ticks, 2'128);
    for (int64_t px = 10'000; px < 10'300; ++px) {
        LLTS_REQUIRE(l3->best_ask().price_ticks == px);
        LLTS_REQUIRE(l3->delete_order(static_cast<uint64_t>(px - 10'000 + 1)));
    }
    LLTS_EXPECT_EQ(l3->best_ask().qty, 0);
    LLTS_EXPECT_EQ(l3->order_count(), 129U);
}

// Random books with large jumps and a tiny overflow, checked against std::map after every event.
// An order the book reports as not added (overflow full) is not in the reference either.
LLTS_TEST(L3ReanchorDifferentialWithLargeJumps) {
    constexpr uint64_t kEvents = 300'000;
    for (const int64_t tick : {int64_t{1}, int64_t{5}}) {
        auto l3 = std::make_unique<L3OrderBook<4096, 8192, 4096, 16>>();
        auto ref = std::make_unique<ReferenceOrderBook>();
        l3->clear(1, tick);
        ref->clear(1);
        llts::sim::FastPrng rng(0x0B00'0006ULL + static_cast<uint64_t>(tick));
        std::vector<uint64_t> live;
        live.reserve(4096);
        uint64_t next = 1, refused = 0;
        int64_t mid = 40'000;
        for (uint64_t i = 0; i < kEvents; ++i) {
            if ((i % 400U) == 0) {  // jump by up to +/- 1.5 windows
                mid = 40'000 + (static_cast<int64_t>(rng.uniform(12'001)) - 6'000);
                mid -= mid % tick;
            }
            const uint64_t roll = rng.uniform(100);
            if (live.size() < 20 || (roll < 50 && live.size() < 120)) {
                const Side side = rng.uniform(2) == 0 ? Side::BUY : Side::SELL;
                const int64_t off = static_cast<int64_t>(rng.uniform(60)) * tick;
                const int64_t px = side == Side::BUY ? mid - off : mid + off + tick;
                const int64_t qty = 1 + static_cast<int64_t>(rng.uniform(50));
                const uint64_t oid = next++;
                bool added = false;
                {
                    llts::memory::ScopedNoAlloc no_alloc(true);
                    added = l3->add_order(oid, side, px, qty);
                    LLTS_REQUIRE(no_alloc.allocs_since_enter() == 0ULL);
                }
                if (added) {
                    LLTS_REQUIRE(ref->add_order(oid, side, px, qty));
                    live.push_back(oid);
                } else {
                    ++refused;
                }
            } else {
                const auto at = static_cast<std::size_t>(rng.uniform(live.size()));
                LLTS_REQUIRE(l3->delete_order(live[at]));
                LLTS_REQUIRE(ref->delete_order(live[at]));
                live[at] = live.back();
                live.pop_back();
            }
            if (l3->top5_hash() != ref->top5_hash()) {
                std::fprintf(stderr, "  tick %lld event %llu: bid %lld (reference %lld), ask %lld (reference %lld)\n",
                             static_cast<long long>(tick), static_cast<unsigned long long>(i),
                             static_cast<long long>(l3->best_bid().price_ticks),
                             static_cast<long long>(ref->best_bid().price_ticks),
                             static_cast<long long>(l3->best_ask().price_ticks),
                             static_cast<long long>(ref->best_ask().price_ticks));
                LLTS_REQUIRE(false);
            }
        }
        LLTS_EXPECT_GT(l3->reanchor_count(), 0ULL);
        std::printf("  [Diff] tick %lld: %llu events, %llu re-anchors, %llu adds refused (overflow full)\n",
                    static_cast<long long>(tick), static_cast<unsigned long long>(kEvents),
                    static_cast<unsigned long long>(l3->reanchor_count()), static_cast<unsigned long long>(refused));
    }
}

// A window that cannot take every level is refused and leaves the book untouched.
LLTS_TEST(L3ReanchorThatDoesNotFitIsRefused) {
    auto l3 = std::make_unique<L3OrderBook<>>();
    l3->clear(1, 1);
    for (uint64_t i = 1; i <= 257; ++i) {
        LLTS_REQUIRE(l3->add_order(i, Side::BUY, 10'000 + static_cast<int64_t>(i), 1));
    }
    const int64_t anchor = l3->anchor_price();
    const uint64_t hash = l3->top5_hash();
    l3->reanchor(50'000);
    LLTS_EXPECT_EQ(l3->anchor_price(), anchor);
    LLTS_EXPECT_EQ(l3->reanchor_count(), 0ULL);
    LLTS_EXPECT_EQ(l3->top5_hash(), hash);
    LLTS_REQUIRE(l3->delete_order(1));  // 256 levels fit into the overflow
    l3->reanchor(50'000);
    LLTS_EXPECT_EQ(l3->reanchor_count(), 1ULL);
    LLTS_EXPECT_EQ(l3->overflow_level_count(), 256U);
    LLTS_EXPECT_EQ(l3->best_bid().price_ticks, 10'257);
}

// Every way an order can fail to find a place marks the book, until clear(); what is merely invalid
// or already known does not.
LLTS_TEST(L3OrderThatDoesNotFitMakesTheBookIncomplete) {
    enum class Via { ADD, REPLACE, DELTA_ADD, DELTA_MODIFY, POOL };
    for (const Via via : {Via::ADD, Via::REPLACE, Via::DELTA_ADD, Via::DELTA_MODIFY, Via::POOL}) {
        auto l3 = std::make_unique<L3OrderBook<64, 128, 4096, 8>>();
        l3->clear(1, 1);
        uint64_t id = 0;
        if (via == Via::POOL) {
            while (id < 64) {
                LLTS_REQUIRE(l3->add_order(++id, Side::BUY, 10'000, 1));
            }
        } else {
            for (int64_t px = 10'000; px < 10'010; ++px) {  // the window cannot leave 9 of them behind
                LLTS_REQUIRE(l3->add_order(++id, Side::BUY, px, 1));
            }
            for (int64_t px = 20'000; px < 20'008; ++px) {  // the overflow is full
                LLTS_REQUIRE(l3->add_order(++id, Side::BUY, px, 1));
            }
        }
        LLTS_EXPECT_FALSE(l3->add_order(1, Side::BUY, 10'000, 1));   // known
        LLTS_EXPECT_FALSE(l3->add_order(999, Side::BUY, 0, 1));      // invalid
        LLTS_EXPECT_FALSE(l3->add_order(999, Side::NONE, 10'000, 1));
        LLTS_EXPECT_FALSE(l3->delete_order(999));
        LLTS_EXPECT_FALSE(l3->incomplete());
        LLTS_EXPECT_EQ(l3->orders_left_out(), 0ULL);

        llts::memory::ScopedNoAlloc no_alloc(true);
        MarketDeltaEvent d{};
        d.order_ref = via == Via::DELTA_MODIFY ? 2 : 100;
        d.price_ticks = 20'008;
        d.qty = 1;
        d.side = static_cast<uint8_t>(Side::BUY);
        switch (via) {
            case Via::ADD:
                LLTS_EXPECT_FALSE(l3->add_order(100, Side::BUY, 20'008, 1));
                break;
            case Via::REPLACE:
                LLTS_EXPECT_FALSE(l3->replace_order(1, 100, 20'008, 1));
                break;
            case Via::DELTA_ADD:
                d.action = static_cast<uint8_t>(MarketDeltaAction::ADD);
                l3->apply_delta(d);
                break;
            case Via::DELTA_MODIFY:
                d.action = static_cast<uint8_t>(MarketDeltaAction::MODIFY);
                l3->apply_delta(d);
                break;
            case Via::POOL:
                LLTS_EXPECT_FALSE(l3->add_order(100, Side::BUY, 10'000, 1));
                break;
        }
        LLTS_EXPECT_TRUE(l3->incomplete());
        LLTS_EXPECT_EQ(l3->orders_left_out(), 1ULL);
        // room again does not bring the order back
        LLTS_EXPECT_TRUE(l3->delete_order(3));
        LLTS_EXPECT_TRUE(l3->incomplete());
        l3->clear(1, 1);
        LLTS_EXPECT_FALSE(l3->incomplete());
        LLTS_EXPECT_EQ(l3->orders_left_out(), 1ULL);
    }
}

LLTS_TEST(TenMillionEventDifferentialVsReferenceOrderBook) {
    // 10,000,000 realistic L3 market events (adds, crossing sweeps, partial/full executes,
    // replaces, reduces, deletes, non-book trades, side-emptying, price drift).
    constexpr uint64_t kTotalEvents = 10'000'000;

    auto l3 = std::make_unique<L3OrderBook<65536, 131072>>();
    auto ref = std::make_unique<ReferenceOrderBook>();
    l3->clear(1, 1);
    ref->clear(1);

    llts::sim::FastPrng rng(0xD1FF'0001'1000'0000ULL);
    std::vector<uint64_t> active_ids;
    active_ids.reserve(4096);

    int64_t mid = 100'000;
    uint64_t next_id = 1;
    uint64_t top5_checks = 0;

    auto verify_top5_exact = [&]() -> bool {
        if (l3->top5_hash() != ref->top5_hash()) {
            return false;
        }
        std::array<PriceQty, 5> l3_b{}, l3_a{}, ref_b{}, ref_a{};
        uint8_t l3_bc = 0, l3_ac = 0, ref_bc = 0, ref_ac = 0;
        l3->extract_top_levels<5>(l3_b, l3_bc, l3_a, l3_ac);
        ref->extract_top_levels<5>(ref_b, ref_bc, ref_a, ref_ac);
        if (l3_bc != ref_bc || l3_ac != ref_ac) {
            return false;
        }
        for (std::size_t i = 0; i < 5; ++i) {
            if (l3_b[i].price_ticks != ref_b[i].price_ticks || l3_b[i].qty != ref_b[i].qty ||
                l3_a[i].price_ticks != ref_a[i].price_ticks || l3_a[i].qty != ref_a[i].qty) {
                return false;
            }
        }
        ++top5_checks;
        return true;
    };

    for (uint64_t i = 0; i < kTotalEvents; ++i) {
        // Gentle price drift with occasional jumps
        if ((i & 1023ULL) == 0) {
            const int64_t step = static_cast<int64_t>(rng.uniform(11)) - 5;
            mid += step;
            if (mid < 10'000) {
                mid = 10'000;
            }
        }

        // Occasionally empty the entire book to test empty-side & re-anchor edge cases!
        if (i == 1'000'000 || i == 5'000'000) {
            while (!active_ids.empty()) {
                const uint64_t oid = active_ids.back();
                active_ids.pop_back();
                const bool r1 = l3->delete_order(oid);
                const bool r2 = ref->delete_order(oid);
                LLTS_REQUIRE(r1 == r2);
            }
            LLTS_REQUIRE(verify_top5_exact());
            continue;
        }

        const uint64_t roll = rng.uniform(100);
        if (active_ids.size() < 200 || (roll < 42 && active_ids.size() < 2000)) {
            // ADD order (including occasional prices crossing mid to test aggressive books)
            const Side side = (rng.uniform(2) == 0) ? Side::BUY : Side::SELL;
            const int64_t off = static_cast<int64_t>(rng.uniform(40)) - 3;
            const int64_t px = (side == Side::BUY) ? (mid - off) : (mid + off);
            const int64_t qty = static_cast<int64_t>(1 + rng.uniform(200));
            const uint64_t oid = next_id++;
            if (px > 0) {
                const bool r1 = l3->add_order(oid, side, px, qty);
                const bool r2 = ref->add_order(oid, side, px, qty);
                LLTS_REQUIRE(r1 == r2);
                if (r1) {
                    active_ids.push_back(oid);
                }
            }
        } else if (roll < 62) {
            // EXECUTE (partial or full)
            const std::size_t idx = static_cast<std::size_t>(rng.uniform(active_ids.size()));
            const uint64_t oid = active_ids[idx];
            const int64_t eqty = static_cast<int64_t>(1 + rng.uniform(150));
            const bool r1 = l3->execute_order(oid, eqty);
            const bool r2 = ref->execute_order(oid, eqty);
            LLTS_REQUIRE(r1 == r2);
            if (l3->find_order(oid) == nullptr) {
                active_ids[idx] = active_ids.back();
                active_ids.pop_back();
            }
        } else if (roll < 74) {
            // REDUCE (partial cancel)
            const std::size_t idx = static_cast<std::size_t>(rng.uniform(active_ids.size()));
            const uint64_t oid = active_ids[idx];
            const int64_t cqty = static_cast<int64_t>(1 + rng.uniform(80));
            const bool r1 = l3->reduce_order(oid, cqty);
            const bool r2 = ref->reduce_order(oid, cqty);
            LLTS_REQUIRE(r1 == r2);
            if (l3->find_order(oid) == nullptr) {
                active_ids[idx] = active_ids.back();
                active_ids.pop_back();
            }
        } else if (roll < 86) {
            // REPLACE (new order_id, new price, new qty)
            const std::size_t idx = static_cast<std::size_t>(rng.uniform(active_ids.size()));
            const uint64_t oid = active_ids[idx];
            const uint64_t new_oid = next_id++;
            const int64_t new_px = mid + static_cast<int64_t>(rng.uniform(41)) - 20;
            const int64_t new_qty = static_cast<int64_t>(1 + rng.uniform(200));
            const bool r1 = l3->replace_order(oid, new_oid, new_px, new_qty);
            const bool r2 = ref->replace_order(oid, new_oid, new_px, new_qty);
            LLTS_REQUIRE(r1 == r2);
            active_ids[idx] = new_oid;
        } else if (roll < 96) {
            // DELETE
            const std::size_t idx = static_cast<std::size_t>(rng.uniform(active_ids.size()));
            const uint64_t oid = active_ids[idx];
            const bool r1 = l3->delete_order(oid);
            const bool r2 = ref->delete_order(oid);
            LLTS_REQUIRE(r1 == r2);
            active_ids[idx] = active_ids.back();
            active_ids.pop_back();
        } else {
            // NON-BOOK TRADE PRINT (must not deduct resting book!)
            const int64_t tpx = mid;
            const int64_t tqty = static_cast<int64_t>(1 + rng.uniform(50));
            l3->record_non_book_trade(tpx, tqty);
            ref->record_non_book_trade(tpx, tqty);
        }

        // Verify exact BBO parity on EVERY SINGLE ONE of the 10,000,000 events!
        const auto lb = l3->best_bid();
        const auto rb = ref->best_bid();
        const auto la = l3->best_ask();
        const auto ra = ref->best_ask();
        if (LLTS_UNLIKELY(lb.price_ticks != rb.price_ticks || lb.qty != rb.qty ||
                          la.price_ticks != ra.price_ticks || la.qty != ra.qty)) {
            LLTS_REQUIRE(false);
        }

        // Verify full Top-5 levels + FNV-1a book hash every 100 events (100,000 full checks!)
        if ((i % 100ULL) == 0) {
            LLTS_REQUIRE(verify_top5_exact());
        }
    }

    LLTS_REQUIRE(verify_top5_exact());
    LLTS_EXPECT_EQ(l3->order_count(), ref->order_count());
    LLTS_EXPECT_EQ(l3->total_volume(), ref->total_volume());
    std::printf("  [Diff] 10,000,000 L3 events verified 100%% identical to std::map "
                "(10M BBO checks + %llu Top-5 hash checks, final_orders=%zu, vol=%lld)\n",
                static_cast<unsigned long long>(top5_checks),
                l3->order_count(),
                static_cast<long long>(l3->total_volume()));
}

LLTS_TEST_MAIN()
