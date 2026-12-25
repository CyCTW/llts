// Phase 3: HA primary / hot standby with epoch fencing.
//   - unit: HaNode election / take-over / demotion, FencingGate refuses stale epochs
//   - multi-process chaos: >= 100 injected failovers (SIGKILL and SIGSTOP of the primary)
//     under continuous order flow -> 0 duplicate orders, 0 missing orders, admitted epochs
//     never go backwards (no dual-primary window), stale orders really were fenced.

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>

#include "tests/ha_failover_harness.hpp"
#include "tests/test_framework.hpp"

using namespace llts;

LLTS_TEST(ha_election_takeover_demotion_unit) {
    auto blk = std::make_unique<ha::HaControlBlock>();
    ha::HaNode a(blk.get(), 0, 100);
    ha::HaNode b(blk.get(), 1, 101);
    ha::HaNode c(blk.get(), 2, 102);
    LLTS_EXPECT_TRUE(a.try_acquire_initial(1000));
    LLTS_EXPECT_FALSE(b.try_acquire_initial(1000));
    LLTS_EXPECT_EQ(a.epoch(), 1ULL);
    LLTS_EXPECT_FALSE(b.maybe_take_over(1500, 1000));  // heartbeat fresh
    LLTS_EXPECT_FALSE(c.maybe_take_over(1500, 1000));  // second standby watches epoch 1
    LLTS_EXPECT_TRUE(a.tick(1800) == ha::HaRole::PRIMARY);
    LLTS_EXPECT_FALSE(b.maybe_take_over(1800, 1000));  // sees that heartbeat
    // a pauses; b, which looks all the time, takes over one timeout later
    for (uint64_t t = 1900; t < 2800; t += 100) {
        LLTS_EXPECT_FALSE(b.maybe_take_over(t, 1000));
    }
    LLTS_EXPECT_TRUE(b.maybe_take_over(2800, 1000));
    LLTS_EXPECT_EQ(b.epoch(), 2ULL);
    LLTS_EXPECT_EQ(blk->primary_pid.load(), 101);
    LLTS_EXPECT_EQ(ha::owner_epoch(blk->primary_owner.load()), 2ULL);
    LLTS_EXPECT_EQ(ha::owner_pid(blk->primary_owner.load()), 101);
    // A second standby that loads the new epoch before the winner's first heartbeat is visible
    // (simulated: heartbeat word still the dead primary's) must not fence the fresh primary:
    // it only takes over from an epoch it has watched unchanged for a whole timeout.
    {
        const uint64_t fresh = blk->primary_hb_ns.load();
        blk->primary_hb_ns.store(1800);
        LLTS_EXPECT_FALSE(c.maybe_take_over(3001, 1000));  // was watching epoch 1; now 2: watch again
        for (uint64_t t = 3101; t < 4001; t += 100) {
            LLTS_EXPECT_FALSE(c.maybe_take_over(t, 1000));
        }
        LLTS_EXPECT_EQ(blk->fencing_epoch.load(), 2ULL);
        blk->primary_hb_ns.store(fresh);
    }
    // a wakes up: still believes it is primary until its next tick
    LLTS_EXPECT_FALSE(a.still_primary());
    LLTS_EXPECT_TRUE(a.tick(3100) == ha::HaRole::STANDBY);
    LLTS_EXPECT_EQ(a.demotions(), 1ULL);
    // gateway
    ha::FencingGate g(blk.get());
    LLTS_EXPECT_FALSE(g.admit(1));  // stale
    LLTS_EXPECT_TRUE(g.admit(2));
    LLTS_EXPECT_FALSE(b.gateway_fenced_for_me());
    g.publish_fenced(2);
    LLTS_EXPECT_TRUE(b.gateway_fenced_for_me());
    LLTS_EXPECT_EQ(g.rejected(), 1ULL);
    LLTS_EXPECT_EQ(ha::fence_epoch_of(ha::make_fenced_seq(7, 12345)), 7ULL);
}

// Primary and standby were stopped together and the standby runs first: the old heartbeat is no reason.
LLTS_TEST(ha_no_takeover_after_a_pause_of_both) {
    auto blk = std::make_unique<ha::HaControlBlock>();
    ha::HaNode a(blk.get(), 0, 100);
    ha::HaNode b(blk.get(), 1, 101);
    LLTS_EXPECT_TRUE(a.try_acquire_initial(1000));
    LLTS_EXPECT_FALSE(b.maybe_take_over(1000, 1000));
    for (uint64_t t = 101'000; t < 101'700; t += 100) {
        LLTS_EXPECT_FALSE(b.maybe_take_over(t, 1000));
    }
    LLTS_EXPECT_TRUE(a.tick(101'700) == ha::HaRole::PRIMARY);
    LLTS_EXPECT_FALSE(b.maybe_take_over(101'800, 1000));
    LLTS_EXPECT_EQ(blk->fencing_epoch.load(), 1ULL);
    // The primary did not come back: found within one more timeout.
    uint64_t t = 201'800;
    while (!b.maybe_take_over(t, 1000) && t < 210'000) {
        t += 100;
    }
    LLTS_EXPECT_LE(t, 202'800ULL);
    LLTS_EXPECT_EQ(b.epoch(), 2ULL);
}

LLTS_TEST(ha_multiprocess_chaos_zero_duplicate_orders) {
    test::ha::ChaosConfig cfg{};
    if (const char* e = std::getenv("LLTS_HA_FAILOVERS")) {
        cfg.failovers = static_cast<uint32_t>(std::strtoul(e, nullptr, 10));
    }
#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
    cfg.hb_timeout_ns = 20'000'000;  // sanitizer runtimes stall processes for ms at a time
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
    cfg.hb_timeout_ns = 20'000'000;
#endif
#endif
    const auto r = test::ha::run_chaos(cfg);
    LLTS_REQUIRE(r.setup_ok);
    std::printf("  intents=%llu admitted=%llu failovers=%u (kill=%u stop=%u) final_epoch=%llu\n",
                static_cast<unsigned long long>(r.intents), static_cast<unsigned long long>(r.admitted),
                r.failovers_injected, r.kills, r.stops, static_cast<unsigned long long>(r.final_epoch));
    std::printf("  duplicates=%llu missing=%llu epoch_regressions=%llu stale_fenced=%llu\n",
                static_cast<unsigned long long>(r.duplicates), static_cast<unsigned long long>(r.missing),
                static_cast<unsigned long long>(r.epoch_regressions), static_cast<unsigned long long>(r.gate_rejected));
    std::printf("  takeover (fault->CAS)  p50=%.2fms p99=%.2fms max=%.2fms (hb timeout %.1fms)\n",
                static_cast<double>(test::ha::pct(r.takeover_ns, 0.5)) / 1e6,
                static_cast<double>(test::ha::pct(r.takeover_ns, 0.99)) / 1e6,
                static_cast<double>(test::ha::pct(r.takeover_ns, 1.0)) / 1e6, static_cast<double>(cfg.hb_timeout_ns) / 1e6);
    std::printf("  fault -> first new-epoch order admitted p50=%.2fms p99=%.2fms max=%.2fms\n",
                static_cast<double>(test::ha::pct(r.first_order_ns, 0.5)) / 1e6,
                static_cast<double>(test::ha::pct(r.first_order_ns, 0.99)) / 1e6,
                static_cast<double>(test::ha::pct(r.first_order_ns, 1.0)) / 1e6);
    LLTS_EXPECT_GE(r.failovers_injected, cfg.failovers);
    LLTS_EXPECT_EQ(r.duplicates, 0ULL);
    LLTS_EXPECT_EQ(r.missing, 0ULL);
    LLTS_EXPECT_EQ(r.epoch_regressions, 0ULL);
    LLTS_EXPECT_GT(r.intents, 1000ULL);
    if (r.stops > 0) {
        LLTS_EXPECT_GT(r.gate_rejected, 0ULL);  // woken zombies really did try to send
    }
    LLTS_EXPECT_GE(r.final_epoch, static_cast<uint64_t>(r.failovers_injected) + 1ULL);
}

int main(int argc, char** argv) {
    if (argc >= 5 && std::strcmp(argv[1], "--ha-core") == 0) {
        return test::ha::core_node_main(static_cast<unsigned>(std::strtoul(argv[2], nullptr, 10)), std::atoi(argv[3]),
                                        std::strtoull(argv[4], nullptr, 10));
    }
    return llts::test::run_all(argc, argv);
}
