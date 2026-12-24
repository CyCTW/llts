#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <memory>
#include <thread>
#include <vector>

#include "llts/control/control_plane.hpp"
#include "llts/control/rcu_param_store.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/kill_switch.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::control;
using namespace llts::risk;

namespace {

// Multi-cache-line strategy & risk parameter table with strict internal invariant + checksum
// so ANY torn read under concurrency is caught immediately!
struct StrategyParamTable {
    uint64_t seq{1};
    int64_t half_spread_ticks{2};
    int64_t max_position{1000};
    int64_t quote_qty{10};
    std::array<uint64_t, 32> weights{};
    uint64_t checksum{0};

    void finalize_checksum() noexcept {
        uint64_t h = seq ^ static_cast<uint64_t>(half_spread_ticks) ^
                     static_cast<uint64_t>(max_position) ^ static_cast<uint64_t>(quote_qty);
        for (std::size_t i = 0; i < weights.size(); ++i) {
            h ^= weights[i] * (i + 17ULL);
        }
        checksum = h;
    }

    [[nodiscard]] bool is_consistent() const noexcept {
        if (half_spread_ticks != static_cast<int64_t>((seq % 20ULL) + 1ULL)) {
            return false;
        }
        if (max_position != static_cast<int64_t>(seq * 10ULL)) {
            return false;
        }
        if (quote_qty != static_cast<int64_t>((seq % 50ULL) + 5ULL)) {
            return false;
        }
        uint64_t h = seq ^ static_cast<uint64_t>(half_spread_ticks) ^
                     static_cast<uint64_t>(max_position) ^ static_cast<uint64_t>(quote_qty);
        for (std::size_t i = 0; i < weights.size(); ++i) {
            if (weights[i] != seq + i * 13ULL) {
                return false;
            }
            h ^= weights[i] * (i + 17ULL);
        }
        return checksum == h;
    }
};

StrategyParamTable make_param_table(uint64_t seq) noexcept {
    StrategyParamTable t{};
    t.seq = seq;
    t.half_spread_ticks = static_cast<int64_t>((seq % 20ULL) + 1ULL);
    t.max_position = static_cast<int64_t>(seq * 10ULL);
    t.quote_qty = static_cast<int64_t>((seq % 50ULL) + 5ULL);
    for (std::size_t i = 0; i < t.weights.size(); ++i) {
        t.weights[i] = seq + i * 13ULL;
    }
    t.finalize_checksum();
    return t;
}

}  // namespace

LLTS_TEST(RcuParamStore_100kConcurrentHotUpdates_ZeroTornReads) {
    auto store = std::make_unique<RcuParamStore<StrategyParamTable, 4>>(make_param_table(1));

    constexpr uint64_t kUpdates = 100'000ULL;
    std::atomic<bool> writer_done{false};
    std::atomic<bool> reader_ready{false};
    std::atomic<uint64_t> last_update{kUpdates + 1ULL};
    std::atomic<uint64_t> total_reads{0};  // published every 1,024 reads
    std::atomic<uint64_t> torn_reads{0};
    std::atomic<uint64_t> non_monotonic_reads{0};

    // Fast-path reader thread: continuously reads RCU active table & reports quiescent states
    std::thread reader([&]() {
        store->register_reader();
        reader_ready.store(true, std::memory_order_release);

        uint64_t last_seq = 0;
        uint64_t reads = 0;
        uint64_t torn = 0;
        uint64_t non_mono = 0;

        while (true) {
            const StrategyParamTable& cur = store->active();
            if (!cur.is_consistent()) {
                ++torn;
            }
            if (cur.seq < last_seq) {
                ++non_mono;
            }
            last_seq = cur.seq;
            ++reads;
            if ((reads & 1023U) == 0) {
                total_reads.store(reads, std::memory_order_relaxed);
            }
            store->quiescent_state();
            if (writer_done.load(std::memory_order_acquire) && last_seq >= last_update.load(std::memory_order_relaxed)) {
                break;
            }
        }

        store->unregister_reader();
        total_reads.store(reads, std::memory_order_release);
        torn_reads.store(torn, std::memory_order_release);
        non_monotonic_reads.store(non_mono, std::memory_order_release);
    });

    while (!reader_ready.load(std::memory_order_acquire)) {
        cpu_relax();
    }

    // Control-plane writer thread: 100,000 hot parameter updates with pre-publish validation!
    // They are concurrent only while the reader runs too. On a busy host it can be off the CPU for most
    // of them, so the updates go on until it has read as often as well.
    uint64_t invalid_rejected = 0;
    uint64_t last = 0;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    for (uint64_t i = 2; i <= kUpdates + 1ULL || (total_reads.load(std::memory_order_relaxed) <= kUpdates + 1024ULL &&
                                                  std::chrono::steady_clock::now() < deadline);
         ++i) {
        last = i;
        if ((i & 0x3FFFU) == 0) {
            // Test pre-publish validator rejecting a bad candidate table
            StrategyParamTable bad = make_param_table(i);
            bad.checksum ^= 0xFFULL;
            const uint64_t ver =
                store->publish(bad, [](const StrategyParamTable& t) noexcept {
                    return t.is_consistent();
                });
            if (ver == 0) {
                ++invalid_rejected;
            }
        }
        StrategyParamTable next = make_param_table(i);
        const uint64_t ver =
            store->publish(next, [](const StrategyParamTable& t) noexcept {
                return t.is_consistent();
            });
        LLTS_EXPECT_GT(ver, 0ULL);
    }
    last_update.store(last, std::memory_order_relaxed);

    writer_done.store(true, std::memory_order_release);
    reader.join();

    std::printf("  [RCU 100k] Updates=%llu Reads=%llu TornReads=%llu NonMono=%llu BadRejected=%llu\n",
                static_cast<unsigned long long>(last - 1ULL),
                static_cast<unsigned long long>(total_reads.load()),
                static_cast<unsigned long long>(torn_reads.load()),
                static_cast<unsigned long long>(non_monotonic_reads.load()),
                static_cast<unsigned long long>(invalid_rejected));

    LLTS_EXPECT_EQ(torn_reads.load(), 0ULL);
    LLTS_EXPECT_EQ(non_monotonic_reads.load(), 0ULL);
    LLTS_EXPECT_GT(total_reads.load(), 100'000ULL);
    LLTS_EXPECT_GT(invalid_rejected, 0ULL);
    LLTS_EXPECT_GE(last, kUpdates + 1ULL);
    LLTS_EXPECT_EQ(store->active().seq, last);
}

LLTS_TEST(ControlPlane_Idempotency_VersionCheck_And_DeterministicJournal) {
    auto cp = std::make_unique<ControlPlane<256, 4096>>();
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    auto ks = std::make_unique<MultiLayerKillSwitch<>>();

    cp->reset(1);
    ks->reset(0x5555'AAAAULL);
    ks->sync_to_risk(*risk);

    UnlockSafetyConditions conds{true, 0, true, true, true};
    std::vector<ControlAppliedRecord> journal;
    std::vector<uint64_t> manual_cancels;
    bool cod_fired = false;

    auto poll_core = [&](uint64_t now_ns) {
        (void)cp->poll_one(
            now_ns,
            [&](const ControlRequest& req, uint64_t ts, uint32_t& detail,
                uint64_t& /*rcu_ver*/) noexcept {
                return ControlPlane<>::apply_standard_command(
                    req, ts, *risk, *ks, conds,
                    [&](uint64_t cid) { manual_cancels.push_back(cid); },
                    [&](uint64_t) { cod_fired = true; },
                    detail);
            },
            [&](const ControlAppliedRecord& rec) { journal.push_back(rec); });
    };

    // 1. Unlock with expected_version == 1 -> version becomes 2
    LLTS_EXPECT_TRUE(cp->submit_command(ControlRequest{
        .cmd_id = 1001,
        .expected_version = 1,
        .auth_token = 0x5555'AAAAULL,
        .operator_id = 7,
        .op = ControlOpCode::UNLOCK_KILL_SWITCH,
    }));
    poll_core(10'000ULL);
    ControlAck ack{};
    LLTS_EXPECT_TRUE(cp->poll_ack(ack));
    LLTS_EXPECT_EQ(ack.status, ControlAckStatus::OK);
    LLTS_EXPECT_EQ(ack.resulting_version, 2ULL);
    LLTS_EXPECT_EQ(ack.was_duplicate, 0U);
    LLTS_EXPECT_EQ(ks->global_level(), GlobalKillLevel::ACTIVE);

    // 2. Resend SAME cmd_id=1001 -> Idempotent deduplication returns original ack, version stays 2!
    LLTS_EXPECT_TRUE(cp->submit_command(ControlRequest{
        .cmd_id = 1001,
        .expected_version = 1,
        .auth_token = 0x5555'AAAAULL,
        .operator_id = 7,
        .op = ControlOpCode::UNLOCK_KILL_SWITCH,
    }));
    poll_core(11'000ULL);
    LLTS_EXPECT_TRUE(cp->poll_ack(ack));
    LLTS_EXPECT_EQ(ack.status, ControlAckStatus::OK);
    LLTS_EXPECT_EQ(ack.resulting_version, 2ULL);
    LLTS_EXPECT_EQ(ack.was_duplicate, 1U);
    LLTS_EXPECT_EQ(cp->config_version(), 2ULL);
    LLTS_EXPECT_EQ(cp->duplicate_count(), 1ULL);
    LLTS_EXPECT_EQ(journal.size(), 1U);  // Duplicate did NOT double-emit to journal!

    // 3. Stale expected_version == 1 on new cmd_id=1002 -> VERSION_MISMATCH!
    LLTS_EXPECT_TRUE(cp->submit_command(ControlRequest{
        .cmd_id = 1002,
        .expected_version = 1,
        .value_i64 = 250,
        .target_id = 1,
        .op = ControlOpCode::UPDATE_RISK_LIMIT,
        .limit_field = RiskLimitField::MAX_ORDER_QTY,
    }));
    poll_core(12'000ULL);
    LLTS_EXPECT_TRUE(cp->poll_ack(ack));
    LLTS_EXPECT_EQ(ack.status, ControlAckStatus::VERSION_MISMATCH);
    LLTS_EXPECT_EQ(cp->config_version(), 2ULL);

    // 4. Correct expected_version == 2 -> updates MAX_ORDER_QTY & bumps version to 3!
    LLTS_EXPECT_TRUE(cp->submit_command(ControlRequest{
        .cmd_id = 1003,
        .expected_version = 2,
        .value_i64 = 250,
        .target_id = 1,
        .op = ControlOpCode::UPDATE_RISK_LIMIT,
        .limit_field = RiskLimitField::MAX_ORDER_QTY,
    }));
    poll_core(13'000ULL);
    LLTS_EXPECT_TRUE(cp->poll_ack(ack));
    LLTS_EXPECT_EQ(ack.status, ControlAckStatus::OK);
    LLTS_EXPECT_EQ(ack.resulting_version, 3ULL);
    LLTS_EXPECT_EQ(risk->slot(1).max_order_qty, 250LL);

    // 5. Disable strategy 2 + Manual Cancel order 99999
    LLTS_EXPECT_TRUE(cp->submit_command(ControlRequest{
        .cmd_id = 1004,
        .expected_version = 3,
        .target_id = 2,
        .op = ControlOpCode::DISABLE_STRATEGY,
    }));
    LLTS_EXPECT_TRUE(cp->submit_command(ControlRequest{
        .cmd_id = 1005,
        .expected_version = 4,
        .target_clord_id = 99999ULL,
        .op = ControlOpCode::MANUAL_CANCEL,
    }));
    poll_core(14'000ULL);
    poll_core(15'000ULL);
    LLTS_EXPECT_EQ(risk->strategy_gate(2), TradingGateState::HALTED);
    LLTS_EXPECT_EQ(manual_cancels.size(), 1U);
    LLTS_EXPECT_EQ(manual_cancels[0], 99999ULL);
    LLTS_EXPECT_EQ(journal.size(), 4U);  // 4 committed control events in exact order!

    // 6. Empty queue polling incurs ZERO allocations!
    {
        memory::ScopedNoAlloc no_alloc(true);
        for (int i = 0; i < 10'000; ++i) {
            const bool did = cp->poll_one(
                20'000ULL + static_cast<uint64_t>(i),
                [](const ControlRequest&, uint64_t, uint32_t&, uint64_t&) noexcept {
                    return ControlAckStatus::OK;
                },
                [](const ControlAppliedRecord&) noexcept {});
            LLTS_EXPECT_FALSE(did);
        }
        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }
    LLTS_EXPECT_FALSE(cod_fired);
}

LLTS_TEST_MAIN()
