// Who judges others by their heartbeat counts only what it saw itself (common::HeartbeatWatch).

#include "tests/test_framework.hpp"

#include <cstdint>

#include "llts/common/pause_watch.hpp"
#include "llts/common/silence.hpp"

using llts::common::HeartbeatWatch;
using llts::common::PauseWatch;
using llts::common::Silence;

namespace {
constexpr uint64_t kMs = 1'000'000ULL;
constexpr uint64_t kTimeout = 500 * kMs;

// Looks every `every` until the silence is long enough; returns how long that took, 0 if it never did.
uint64_t until_expired(HeartbeatWatch& w, uint64_t heartbeat, uint64_t from, uint64_t every, unsigned looks = 100'000) {
    for (unsigned i = 1; i <= looks; ++i) {
        if (w.expired(heartbeat, from + i * every, kTimeout)) {
            return i * every;
        }
    }
    return 0;
}
}  // namespace

LLTS_TEST(the_dead_are_found_after_the_timeout) {
    for (const uint64_t every : {kMs / 5, kMs, 10 * kMs, 100 * kMs, 125 * kMs}) {
        HeartbeatWatch w;
        LLTS_EXPECT_FALSE(w.expired(7, 1'000 * kMs, kTimeout));
        LLTS_EXPECT_EQ(until_expired(w, 7, 1'000 * kMs, every), kTimeout);
    }
}

LLTS_TEST(one_long_pause_of_our_own_is_no_silence) {
    HeartbeatWatch w;
    uint64_t now = 1'000 * kMs;
    for (const uint64_t pause : {300 * kMs, 1'000 * kMs, 7'000 * kMs, 3'600'000 * kMs}) {
        LLTS_EXPECT_FALSE(w.expired(now, now, kTimeout));  // a heartbeat
        now += pause;
        LLTS_EXPECT_FALSE(w.expired(now - pause, now, kTimeout));  // its value is old, it may be well
        LLTS_EXPECT_EQ(w.silent_ns(), 125 * kMs);
        // If it is dead, one more timeout at most.
        LLTS_EXPECT_EQ(until_expired(w, now - pause, now, kMs), 375 * kMs);
        now += 1'000 * kMs;
    }
}

LLTS_TEST(the_decision_is_never_put_off_for_good) {
    // However far apart the looks are: four after the one that saw the last heartbeat.
    for (const uint64_t every : {126 * kMs, 1'000 * kMs, 60'000 * kMs}) {
        HeartbeatWatch w;
        LLTS_EXPECT_FALSE(w.expired(7, 1'000 * kMs, kTimeout));
        LLTS_EXPECT_EQ(until_expired(w, 7, 1'000 * kMs, every), HeartbeatWatch::kLooks * every);
    }
    HeartbeatWatch w;  // a timeout that is no multiple of the steps
    LLTS_EXPECT_FALSE(w.expired(7, 1, 1'001));
    for (unsigned i = 1; i < HeartbeatWatch::kLooks; ++i) {
        LLTS_EXPECT_FALSE(w.expired(7, 1 + i * kMs, 1'001));
    }
    LLTS_EXPECT_TRUE(w.expired(7, 1 + HeartbeatWatch::kLooks * kMs, 1'001));
}

LLTS_TEST(only_a_change_of_the_value_counts) {
    HeartbeatWatch w;
    LLTS_EXPECT_FALSE(w.expired(9'000 * kMs, 1'000 * kMs, kTimeout));  // written by a clock ahead of ours
    LLTS_EXPECT_EQ(until_expired(w, 9'000 * kMs, 1'000 * kMs, kMs), kTimeout);
    LLTS_EXPECT_FALSE(w.expired(3, 1'600 * kMs, kTimeout));  // a lower value is a sign of life as well
    LLTS_EXPECT_EQ(w.silent_ns(), 0ULL);
    LLTS_EXPECT_FALSE(w.expired(3, 1'500 * kMs, kTimeout));  // the time was read before the heartbeat
    LLTS_EXPECT_EQ(w.silent_ns(), 0ULL);
}

LLTS_TEST(somebody_new_starts_from_zero) {
    HeartbeatWatch w;
    LLTS_EXPECT_FALSE(w.expired(7, 0, kTimeout));  // the first look counts nothing, also at time 0
    LLTS_EXPECT_EQ(until_expired(w, 7, 0, kMs, 400), 0ULL);
    LLTS_EXPECT_EQ(w.silent_ns(), 400 * kMs);
    w.reset();  // same value, another process
    LLTS_EXPECT_FALSE(w.expired(7, 5'000 * kMs, kTimeout));
    LLTS_EXPECT_EQ(w.silent_ns(), 0ULL);
    LLTS_EXPECT_EQ(until_expired(w, 7, 5'000 * kMs, kMs), kTimeout);
}

// The other way round: did we stand still ourselves? (common::PauseWatch)
LLTS_TEST(a_loop_that_did_not_run_is_noticed_once) {
    PauseWatch w(200 * kMs, 1'000 * kMs, 0);
    uint64_t now = 1'000 * kMs;
    LLTS_EXPECT_FALSE(w.due(now));
    LLTS_EXPECT_FALSE(w.due(now + PauseWatch::kLookNs - 1));  // nothing to do on most passes
    LLTS_EXPECT_TRUE(w.due(now + PauseWatch::kLookNs));
    for (unsigned i = 0; i < 100; ++i) {
        now += 199 * kMs;
        LLTS_EXPECT_FALSE(w.look(now, 0));  // slow, but none of the gaps is long enough; they do not add up
    }
    for (const uint64_t pause : {200 * kMs, 1'000 * kMs, 7'000 * kMs}) {
        now += pause;
        LLTS_EXPECT_TRUE(w.due(now));
        LLTS_EXPECT_TRUE(w.look(now, 0));
        LLTS_EXPECT_EQ(w.gap_ns(), pause);
        now += kMs;
        LLTS_EXPECT_FALSE(w.look(now, 0));
    }
}

LLTS_TEST(a_machine_asleep_is_noticed_though_the_counter_stood_still) {
    PauseWatch w(200 * kMs, 1'000 * kMs, 50 * kMs);
    LLTS_EXPECT_FALSE(w.look(1'001 * kMs, 57 * kMs));  // the two clocks are not read at the same moment
    LLTS_EXPECT_FALSE(w.look(1'002 * kMs, 50 * kMs));
    LLTS_EXPECT_TRUE(w.look(1'003 * kMs, 3'600'050 * kMs));
    LLTS_EXPECT_EQ(w.gap_ns(), 3'600'000 * kMs);
    LLTS_EXPECT_FALSE(w.look(1'004 * kMs, 3'600'050 * kMs));
    LLTS_EXPECT_TRUE(w.due(900 * kMs));  // the counter went back: how long it was cannot be said
    LLTS_EXPECT_TRUE(w.look(900 * kMs, 3'600'050 * kMs));
    LLTS_EXPECT_FALSE(w.look(901 * kMs, 3'600'050 * kMs));
    const uint64_t a = llts::common::asleep_ns(), b = llts::common::asleep_ns();
    LLTS_EXPECT_LT(b > a ? b - a : a - b, 100 * kMs);  // it does not grow while we run
}

LLTS_TEST(limit_zero_turns_it_off) {
    PauseWatch w(0, 1'000 * kMs, 0);
    LLTS_EXPECT_FALSE(w.look(9'000 * kMs, 0));
    LLTS_EXPECT_FALSE(w.look(1'000 * kMs, 5'000 * kMs));
}

LLTS_TEST_MAIN()
