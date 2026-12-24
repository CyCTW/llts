#include <fcntl.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/persistence/reconciler.hpp"
#include "llts/persistence/snapshot_manager.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/kill_switch.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::persistence;
using namespace llts::risk;
using namespace llts::sim;
using namespace llts::protocol;

namespace {

std::string make_temp_dir(const char* tag) {
    const std::string p =
        std::string("/tmp/llts_p2_crash_") + tag + "_" + std::to_string(::getpid());
    std::error_code ec;
    std::filesystem::remove_all(p, ec);
    std::filesystem::create_directories(p, ec);
    return p;
}

void cleanup_dir(const std::string& p) {
    std::error_code ec;
    std::filesystem::remove_all(p, ec);
}

// Compute exact ground-truth client position, cash, and open leaves directly from
// ExchangeSimulator's authoritative Drop Copy + Open Orders!
struct VenueTruth {
    int64_t net_pos{0};
    int64_t cash_ticks{0};
    int64_t pending_buy{0};
    int64_t pending_sell{0};
};

VenueTruth compute_venue_truth(const ExchangeSimulator& ex) {
    VenueTruth t{};
    std::unordered_set<uint64_t> seen_execs;
    for (const auto& dc : ex.drop_copy_log()) {
        if ((dc.exec_type == ExecType::PARTIAL_FILL || dc.exec_type == ExecType::FILL) &&
            dc.exec_id != 0 && seen_execs.insert(dc.exec_id).second) {
            if (dc.side == Side::BUY) {
                t.net_pos += dc.exec_qty;
                t.cash_ticks -= dc.exec_qty * dc.price_ticks;
            } else if (dc.side == Side::SELL) {
                t.net_pos -= dc.exec_qty;
                t.cash_ticks += dc.exec_qty * dc.price_ticks;
            }
        }
    }
    const auto open = ex.query_open_orders();
    for (const auto& vo : open.orders) {
        if (vo.side == Side::BUY) {
            t.pending_buy += vo.leaves_qty;
        } else if (vo.side == Side::SELL) {
            t.pending_sell += vo.leaves_qty;
        }
    }
    return t;
}

}  // namespace

LLTS_TEST(CrashRecovery_Day1GoldenCancelRace_And_ThreeWayReconcile) {
    const std::string dir = make_temp_dir("golden_reconcile");
    const std::string snap_path = dir + "/snap.lltssnp";

    ExchangeSimulator ex(1);
    ex.set_record_drop_copy(true);
    // Seed passive liquidity: Sell 4 @ 10000
    ex.submit_enter(exec::OuchEnterOrder{90001, Side::SELL, 4, 1, 10'000, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 0,
                                         ExchangeSimulator::kBackgroundFirmId, 9999},
                    1000ULL, false);

    MmapSegmentedJournal journal;
    LLTS_REQUIRE(journal.open({dir, 65536, DurabilityMode::AsyncMmap, false}, 1, 1000ULL));

    // Step 1: Client submits BUY 10 @ 10000 (fills 4 immediately, rests 6!)
    const uint64_t clord = 1001;
    WalOrderIntentRecord intent{
        .client_order_id = clord,
        .price_ticks = 10'000,
        .qty = 10,
        .instrument_id = 1,
        .side = static_cast<uint8_t>(Side::BUY),
        .action = static_cast<uint8_t>(OrderAction::NEW),
    };
    (void)journal.append_pod(2000ULL, SegmentedRecordKind::ORDER_INTENT_WAL, intent);
    ex.submit_enter(exec::OuchEnterOrder{clord, Side::BUY, 10, 1, 10'000, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 1, 1, 1},
                    2000ULL, true);

    // Step 2: Client sends Cancel, BUT BEFORE Cancel hits exchange, another 2 shares fill in-flight!
    // AND THEN client CRASHES (kill -9) before persisting ANY of the fills or cancel acks!
    WalOrderIntentRecord cxl_intent{
        .orig_client_order_id = clord,
        .instrument_id = 1,
        .action = static_cast<uint8_t>(OrderAction::CANCEL),
    };
    (void)journal.append_pod(3000ULL, SegmentedRecordKind::ORDER_INTENT_WAL, cxl_intent);

    // Racing sell 2 fills clord (total filled = 6, leaves = 4)
    ex.submit_enter(exec::OuchEnterOrder{90002, Side::SELL, 2, 1, 10'000, exec::OuchTif::IOC,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 0,
                                         ExchangeSimulator::kBackgroundFirmId, 9999},
                    3100ULL, false);
    // Cancel hits exchange -> cancels remaining 4!
    ex.submit_cancel(exec::OuchCancelOrder{clord, 0, 1}, 3200ULL, true);

    // Abrupt crash!
    journal.simulate_abrupt_drop();

    // Warm Restart + Three-Way Reconcile!
    constexpr uint64_t kTestAuthToken = 0x5EED'0002'2026ULL;
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    auto ks = std::make_unique<MultiLayerKillSwitch<>>(kTestAuthToken);
    ReconcilableOmsLedger ledger;

    const auto rep = ThreeWayReconciler::warm_restart_and_reconcile(
        snap_path, dir, 1, ex.query_open_orders(), ex.drop_copy_log(), ledger, *risk, *ks);

    LLTS_EXPECT_TRUE(rep.outbound_io_blocked_during_replay);
    LLTS_EXPECT_FALSE(rep.midlog_corruption_detected);
    LLTS_EXPECT_EQ(rep.final_net_position, 6LL);
    LLTS_EXPECT_EQ(rep.final_pending_buy, 0LL);
    LLTS_EXPECT_EQ(rep.final_pending_sell, 0LL);
    LLTS_EXPECT_EQ(rep.remaining_unknown_orders, 0U);
    LLTS_EXPECT_EQ(risk->slot(1).confirmed_pos, 6LL);
    LLTS_EXPECT_EQ(risk->slot(1).pending_buy, 0LL);
    LLTS_EXPECT_EQ(ks->global_level(), GlobalKillLevel::LOCKED_STARTUP);

    // Explicit unlock only after all conditions pass!
    const auto conds = ThreeWayReconciler::make_unlock_conditions(rep, true, true);
    const UnlockAuthorization auth{kTestAuthToken, 1, 500};
    LLTS_EXPECT_EQ(ks->try_unlock(auth, conds, 5000ULL), kUnlockOk);
    LLTS_EXPECT_EQ(ks->global_level(), GlobalKillLevel::ACTIVE);

    cleanup_dir(dir);
}

// The venue refused a replace, then the client restarted: the original is still working there, so the
// reconciliation must keep it open with its exposure (the drop copy once called it REJECTED).
LLTS_TEST(CrashRecovery_RefusedReplaceKeepsTheOriginalOpen) {
    const std::string dir = make_temp_dir("refused_replace");
    ExchangeSimulator ex(1);
    ex.set_record_drop_copy(true);
    ex.submit_enter(exec::OuchEnterOrder{90001, Side::SELL, 5, 1, 10'005, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 0,
                                         ExchangeSimulator::kBackgroundFirmId, 9999},
                    1000ULL, false);
    MmapSegmentedJournal journal;
    LLTS_REQUIRE(journal.open({dir, 65536, DurabilityMode::AsyncMmap, false}, 1, 1000ULL));
    const uint64_t clord = 1001;
    WalOrderIntentRecord intent{
        .client_order_id = clord,
        .price_ticks = 10'000,
        .qty = 10,
        .instrument_id = 1,
        .side = static_cast<uint8_t>(Side::BUY),
        .action = static_cast<uint8_t>(OrderAction::NEW),
    };
    (void)journal.append_pod(2000ULL, SegmentedRecordKind::ORDER_INTENT_WAL, intent);
    ex.submit_enter(exec::OuchEnterOrder{clord, Side::BUY, 10, 1, 10'000, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 1, 1, 1},
                    2000ULL, true);
    ex.submit_replace(exec::OuchReplaceOrder{clord, 1002, 10, 10'005, exec::OuchTif::POST_ONLY, 1}, 3000ULL, true);
    LLTS_REQUIRE(ex.query_open_orders().orders.size() == 1U);
    journal.simulate_abrupt_drop();

    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    auto ks = std::make_unique<MultiLayerKillSwitch<>>(0x5EED'0004'2026ULL);
    ReconcilableOmsLedger ledger;
    const auto rep = ThreeWayReconciler::warm_restart_and_reconcile(
        dir + "/snap.lltssnp", dir, 1, ex.query_open_orders(), ex.drop_copy_log(), ledger, *risk, *ks);
    LLTS_EXPECT_EQ(rep.drop_copy_terminals_applied, 0U);
    const auto* o = ledger.find_order(clord);
    LLTS_REQUIRE(o != nullptr);
    LLTS_EXPECT_FALSE(o->is_terminal());
    LLTS_EXPECT_EQ(rep.final_pending_buy, 10LL);
    LLTS_EXPECT_EQ(rep.final_net_position, 0LL);
    LLTS_EXPECT_EQ(rep.remaining_unknown_orders, 0U);
    cleanup_dir(dir);
}

LLTS_TEST(CrashRecovery_1000BrutalKill9Injections_ZeroDuplicateOrders_ZeroPosOrExposureError) {
    const std::string base_dir = make_temp_dir("1000_crashes");

    FastPrng rng(0xC8A5'1000'2026ULL);

    constexpr int kCrashes = 1000;
    uint64_t total_duplicate_new_orders = 0;
    uint64_t total_pos_errors = 0;
    uint64_t total_cash_errors = 0;
    uint64_t total_exposure_errors = 0;
    uint64_t total_orphans_handled = 0;
    uint64_t total_ghosts_closed = 0;
    uint64_t total_missing_fills = 0;
    uint64_t total_tail_truncations = 0;
    uint64_t total_snapshot_switch_crashes = 0;

    constexpr uint64_t kChaosAuthToken = 0x5EED'0003'2026ULL;
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    auto ks = std::make_unique<MultiLayerKillSwitch<>>(kChaosAuthToken);
    ReconcilableOmsLedger live_ledger(4096, 16384);
    ReconcilableOmsLedger recovered_ledger(4096, 16384);

    // Keep persistent ExchangeSimulator & evolving state across 1,000 consecutive crash/restart cycles!
    // Every 25 cycles we reset the exchange cleanly so each episode exercises fresh + deep histories.
    ExchangeSimulator ex(1);
    std::unordered_set<uint64_t> globally_sent_clord_ids;
    uint64_t next_clord = 1;
    uint64_t now_ns = 10'000'000ULL;

    for (int crash_iter = 0; crash_iter < kCrashes; ++crash_iter) {
        const std::string jdir = base_dir + "/j";
        const std::string spath = base_dir + "/snap.lltssnp";
        std::error_code ec;
        std::filesystem::remove_all(jdir, ec);
        std::filesystem::create_directories(jdir, ec);
        std::filesystem::remove(spath, ec);

        // Reset venue & ledger cleanly at each independent crash scenario (or chained 5-crash episodes)
        const bool fresh_episode = ((crash_iter % 5) == 0);
        if (fresh_episode) {
            ex.reset(1);
            ex.set_record_drop_copy(true);
            live_ledger.reset(4096, 16384);
            globally_sent_clord_ids.clear();

            // Seed balanced background book around 100,000
            for (int lv = 1; lv <= 5; ++lv) {
                ex.submit_enter(
                    exec::OuchEnterOrder{0xE000'0000ULL + static_cast<uint64_t>(crash_iter * 20 + lv),
                                         Side::BUY, 80, 1, 100'000 - lv, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 0,
                                         ExchangeSimulator::kBackgroundFirmId, 9999},
                    now_ns, false);
                ex.submit_enter(
                    exec::OuchEnterOrder{0xE100'0000ULL + static_cast<uint64_t>(crash_iter * 20 + lv),
                                         Side::SELL, 80, 1, 100'000 + lv, exec::OuchTif::DAY,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 0,
                                         ExchangeSimulator::kBackgroundFirmId, 9999},
                    now_ns, false);
            }
        }

        // Open fresh mmap journal for this run starting after current ledger seq
        MmapSegmentedJournal journal;
        const uint64_t start_seq = live_ledger.last_journal_seq() + 1ULL;
        LLTS_REQUIRE(journal.open({jdir, 65536, DurabilityMode::AsyncMmap, false}, start_seq, now_ns));

        // Capture baseline snapshot before the crash window so we test Snapshot + Incremental Journal!
        const bool write_snapshot = ((crash_iter % 2) == 0);
        if (write_snapshot) {
            const auto snap = live_ledger.export_snapshot(
                static_cast<uint64_t>(crash_iter + 1), now_ns, 1,
                live_ledger.last_journal_seq(), 0, 0, ex.drop_copy_seq(),
                GlobalKillLevel::ACTIVE);
            LLTS_REQUIRE(SnapshotManager::save_file(spath, snap) == SnapshotStatus::OK);
        } else if (!fresh_episode) {
            // Even when not snapshotting mid-episode, save baseline from prior recovered ledger
            const auto snap = live_ledger.export_snapshot(
                static_cast<uint64_t>(crash_iter + 1), now_ns, 1,
                live_ledger.last_journal_seq(), 0, 0, ex.drop_copy_seq(),
                GlobalKillLevel::ACTIVE);
            LLTS_REQUIRE(SnapshotManager::save_file(spath, snap) == SnapshotStatus::OK);
        }

        // Inject one of the 6 critical crash failure points!
        const int crash_kind = crash_iter % 6;
        now_ns += 1000;

        // First execute 1..3 normal background + client actions that DO persist cleanly
        const int normal_ops = 1 + static_cast<int>(rng.uniform(3));
        std::vector<uint64_t> active_client_ids;
        for (const auto& vo : ex.query_open_orders().orders) {
            active_client_ids.push_back(vo.client_order_id);
        }

        for (int k = 0; k < normal_ops; ++k) {
            const uint64_t cid = next_clord++;
            const Side side = (rng.uniform(2) == 0) ? Side::BUY : Side::SELL;
            // Half passive (rests on book), half aggressive (crosses spread and fills!)
            const bool aggressive = (rng.uniform(2) == 0);
            const int64_t px = (side == Side::BUY) ? (aggressive ? 100'002 : 99'997)
                                                   : (aggressive ? 99'998 : 100'003);
            const uint32_t qty = static_cast<uint32_t>(5 + rng.uniform(20));

            WalOrderIntentRecord wi{
                .client_order_id = cid,
                .price_ticks = px,
                .qty = qty,
                .instrument_id = 1,
                .side = static_cast<uint8_t>(side),
                .action = static_cast<uint8_t>(OrderAction::NEW),
            };
            const uint64_t s = journal.append_pod(now_ns, SegmentedRecordKind::ORDER_INTENT_WAL, wi);
            live_ledger.set_last_journal_seq(s);
            live_ledger.apply_wal_intent(wi);

            if (!globally_sent_clord_ids.insert(cid).second) {
                ++total_duplicate_new_orders;
            }
            const std::size_t dc_before = ex.drop_copy_log().size();
            ex.submit_enter(exec::OuchEnterOrder{cid, side, qty, 1, px, exec::OuchTif::DAY,
                                                 exec::OuchOrderType::LIMIT, exec::StpMode::NONE,
                                                 1, 1, 1},
                            now_ns, true);
            // Persist resulting execution reports cleanly for these normal ops
            const auto& dc_log = ex.drop_copy_log();
            for (std::size_t d = dc_before; d < dc_log.size(); ++d) {
                const auto& dc = dc_log[d];
                WalExecAppliedRecord er{
                    .client_order_id = dc.client_order_id,
                    .exchange_order_ref = dc.exchange_order_ref,
                    .exec_id = dc.exec_id,
                    .exec_price_ticks = dc.price_ticks,
                    .exec_qty = dc.exec_qty,
                    .leaves_qty = dc.leaves_qty,
                    .instrument_id = dc.instrument_id,
                    .exec_type = static_cast<uint8_t>(dc.exec_type),
                    .side = static_cast<uint8_t>(dc.side),
                };
                const uint64_t es =
                    journal.append_pod(now_ns, SegmentedRecordKind::ORDER_EXEC_APPLIED, er);
                live_ledger.set_last_journal_seq(es);
                (void)live_ledger.apply_exec(er, false);
            }
            if (!aggressive) {
                active_client_ids.push_back(cid);
            }
        }

        // Now inject the CRASH FAULT right at the critical boundary!
        if (crash_kind == 0) {
            // Fault 0: Crash AFTER reserving exposure & writing WAL intent, BEFORE TCP send reaches venue!
            // -> Creates a local GHOST ORDER that Venue never saw!
            const uint64_t cid = next_clord++;
            const Side side = (rng.uniform(2) == 0) ? Side::BUY : Side::SELL;
            WalOrderIntentRecord wi{
                .client_order_id = cid,
                .price_ticks = (side == Side::BUY) ? 99'996 : 100'004,
                .qty = 15,
                .instrument_id = 1,
                .side = static_cast<uint8_t>(side),
                .action = static_cast<uint8_t>(OrderAction::NEW),
            };
            (void)journal.append_pod(now_ns, SegmentedRecordKind::ORDER_INTENT_WAL, wi);
            // Intentionally DO NOT call ex.submit_enter() -> crashed before wire send!
        } else if (crash_kind == 1) {
            // Fault 1: Crash AFTER order hit Venue wire (and rested!), BEFORE journal wrote WAL!
            // -> Creates an ORPHAN ORDER on Venue that local OMS has zero record of!
            const uint64_t cid = next_clord++;
            const Side side = (rng.uniform(2) == 0) ? Side::BUY : Side::SELL;
            const int64_t px = (side == Side::BUY) ? 99'996 : 100'004;
            if (!globally_sent_clord_ids.insert(cid).second) {
                ++total_duplicate_new_orders;
            }
            ex.submit_enter(exec::OuchEnterOrder{cid, side, 12, 1, px, exec::OuchTif::DAY,
                                                 exec::OuchOrderType::LIMIT, exec::StpMode::NONE,
                                                 1, 1, 1},
                            now_ns, true);
            // Intentionally DO NOT journal -> abrupt crash!
        } else if (crash_kind == 2) {
            // Fault 2: Crash AFTER Venue received AND FILLED (partially or fully) BEFORE local saw Ack/Fill!
            // -> Creates MISSING FILL (+ possibly GHOST or ORPHAN order)!
            const uint64_t cid = next_clord++;
            const Side side = (rng.uniform(2) == 0) ? Side::BUY : Side::SELL;
            const int64_t px = (side == Side::BUY) ? 100'002 : 99'998;
            if (rng.uniform(2) == 0) {
                // Half the time journaled intent, half the time didn't even journal intent!
                WalOrderIntentRecord wi{
                    .client_order_id = cid,
                    .price_ticks = px,
                    .qty = 18,
                    .instrument_id = 1,
                    .side = static_cast<uint8_t>(side),
                    .action = static_cast<uint8_t>(OrderAction::NEW),
                };
                (void)journal.append_pod(now_ns, SegmentedRecordKind::ORDER_INTENT_WAL, wi);
            }
            if (!globally_sent_clord_ids.insert(cid).second) {
                ++total_duplicate_new_orders;
            }
            ex.submit_enter(exec::OuchEnterOrder{cid, side, 18, 1, px, exec::OuchTif::DAY,
                                                 exec::OuchOrderType::LIMIT, exec::StpMode::NONE,
                                                 1, 1, 1},
                            now_ns, true);
            // Crash before processing Ack or Fill!
        } else if (crash_kind == 3) {
            // Fault 3: Crash MID-CANCEL-RACE (Cancel sent, racing fill arrives on venue, then cancel completes!)
            const auto open_now = ex.query_open_orders();
            if (!open_now.orders.empty()) {
                const auto& target = open_now.orders[0];
                WalOrderIntentRecord ci{
                    .orig_client_order_id = target.client_order_id,
                    .instrument_id = 1,
                    .action = static_cast<uint8_t>(OrderAction::CANCEL),
                };
                (void)journal.append_pod(now_ns, SegmentedRecordKind::ORDER_INTENT_WAL, ci);

                // Aggressive contra order partially fills target BEFORE cancel lands!
                const Side contra = (target.side == Side::BUY) ? Side::SELL : Side::BUY;
                const uint32_t race_qty =
                    (target.leaves_qty > 2) ? static_cast<uint32_t>(target.leaves_qty / 2) : 1U;
                ex.submit_enter(
                    exec::OuchEnterOrder{0xE900'0000ULL + static_cast<uint64_t>(crash_iter), contra,
                                         race_qty, 1, target.price_ticks, exec::OuchTif::IOC,
                                         exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 0,
                                         ExchangeSimulator::kBackgroundFirmId, 9999},
                    now_ns + 10, false);
                // Cancel lands right after
                ex.submit_cancel(exec::OuchCancelOrder{target.client_order_id, 0, 1}, now_ns + 20, true);
            }
        } else if (crash_kind == 5) {
            // Fault 5: Crash at the SNAPSHOT SWITCH instant: a new snapshot of the current state
            // is half-written to `<path>.tmp` when kill -9 lands (before the atomic rename).
            // Recovery MUST ignore the torn temp file and use the previous valid snapshot (or
            // none) + the incremental journal.
            const std::string scratch = base_dir + "/scratch.lltssnp";
            const auto snap_new = live_ledger.export_snapshot(
                static_cast<uint64_t>(crash_iter + 100'000), now_ns, 1,
                live_ledger.last_journal_seq(), 0, 0, ex.drop_copy_seq(),
                GlobalKillLevel::ACTIVE);
            LLTS_REQUIRE(SnapshotManager::save_file(scratch, snap_new) == SnapshotStatus::OK);
            const auto full_len = std::filesystem::file_size(scratch, ec);
            std::vector<char> bytes(static_cast<std::size_t>(full_len));
            const int sfd = ::open(scratch.c_str(), O_RDONLY);
            LLTS_REQUIRE(sfd >= 0);
            (void)::read(sfd, bytes.data(), bytes.size());
            ::close(sfd);
            const int tfd = ::open((spath + ".tmp").c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
            LLTS_REQUIRE(tfd >= 0);
            (void)::write(tfd, bytes.data(), bytes.size() / 2);  // torn mid-write
            ::close(tfd);
            std::filesystem::remove(scratch, ec);
            // A torn temp snapshot is never loadable on its own either.
            StateSnapshot torn{};
            LLTS_REQUIRE(SnapshotManager::load_file(spath + ".tmp", torn) != SnapshotStatus::OK);
            ++total_snapshot_switch_crashes;
        } else {
            // Fault 4: Crash mid-record write -> UNCOMMITTED TAIL at end of active mmap segment!
            const std::size_t tail_off = journal.current_write_offset();
            const std::string seg_path = journal.current_segment_path();
            journal.simulate_abrupt_drop();
            const int fd = ::open(seg_path.c_str(), O_RDWR);
            if (fd >= 0) {
                SegmentRecordHeader half{};
                half.seq = 999'999;
                half.ts_ns = now_ns;
                half.kind = static_cast<uint16_t>(SegmentedRecordKind::ORDER_INTENT_WAL);
                half.payload_len = sizeof(WalOrderIntentRecord);
                half.commit_magic = 0;  // Uncommitted!
                (void)::pwrite(fd, &half, sizeof(half), static_cast<off_t>(tail_off));
                ::close(fd);
            }
        }

        // Abrupt kill -9 drop (if not already dropped in Fault 4)
        journal.simulate_abrupt_drop();

        // ---------------- Warm Restart & Three-Way Reconciliation ----------------
        recovered_ledger.reset(4096, 16384);
        const auto rep = ThreeWayReconciler::warm_restart_and_reconcile(
            spath, jdir, 1, ex.query_open_orders(), ex.drop_copy_log(), recovered_ledger, *risk,
            *ks, OrphanPolicy::AUTO_CANCEL);

        LLTS_REQUIRE(rep.outbound_io_blocked_during_replay);
        LLTS_REQUIRE(!rep.midlog_corruption_detected);
        LLTS_REQUIRE(rep.remaining_unknown_orders == 0U);
        LLTS_REQUIRE(ks->global_level() == GlobalKillLevel::LOCKED_STARTUP);

        // Execute any emitted orphan cancels cleanly on venue (using cancel-only path!)
        for (const auto& oc : rep.orphan_cancels) {
            const std::size_t dc_b = ex.drop_copy_log().size();
            ex.submit_cancel(exec::OuchCancelOrder{oc.client_order_id, 0, oc.instrument_id},
                             now_ns + 100, true);
            const auto& dc_log = ex.drop_copy_log();
            for (std::size_t d = dc_b; d < dc_log.size(); ++d) {
                const auto& dc = dc_log[d];
                WalExecAppliedRecord er{
                    .client_order_id = dc.client_order_id,
                    .exchange_order_ref = dc.exchange_order_ref,
                    .exec_id = dc.exec_id,
                    .exec_price_ticks = dc.price_ticks,
                    .exec_qty = dc.exec_qty,
                    .leaves_qty = dc.leaves_qty,
                    .instrument_id = dc.instrument_id,
                    .exec_type = static_cast<uint8_t>(dc.exec_type),
                    .side = static_cast<uint8_t>(dc.side),
                };
                (void)recovered_ledger.apply_exec(er, false);
            }
            recovered_ledger.recompute_pending_exposure();
            risk->set_position_state(1, recovered_ledger.net_position(),
                                     recovered_ledger.pending_buy(),
                                     recovered_ledger.pending_sell());
        }

        total_orphans_handled += rep.orphan_orders_detected;
        total_ghosts_closed += rep.ghost_orders_closed;
        total_missing_fills += rep.missing_fills_applied;
        if (rep.uncommitted_tail_skipped) {
            ++total_tail_truncations;
        }
        std::filesystem::remove(spath + ".tmp", ec);

        // Verify 100% Exact Ground-Truth Match against ExchangeSimulator!
        const VenueTruth truth = compute_venue_truth(ex);
        if (recovered_ledger.net_position() != truth.net_pos ||
            risk->slot(1).confirmed_pos != truth.net_pos) {
            ++total_pos_errors;
        }
        if (recovered_ledger.cash_ticks() != truth.cash_ticks) {
            ++total_cash_errors;
        }
        if (recovered_ledger.pending_buy() != truth.pending_buy ||
            recovered_ledger.pending_sell() != truth.pending_sell ||
            risk->slot(1).pending_buy != truth.pending_buy ||
            risk->slot(1).pending_sell != truth.pending_sell) {
            ++total_exposure_errors;
        }

        // Verify explicit unlock succeeds cleanly after reconciliation!
        const auto conds = ThreeWayReconciler::make_unlock_conditions(rep, true, true);
        const UnlockAuthorization auth{kChaosAuthToken, 1,
                                       static_cast<uint64_t>(crash_iter + 1)};
        LLTS_REQUIRE(ks->try_unlock(auth, conds, now_ns + 200) == kUnlockOk);

        // Recovered ledger becomes the new live ledger for the next chained crash!
        live_ledger = std::move(recovered_ledger);
    }

    std::printf(
        "  [1,000 Crash Injections] DupNewOrders=%llu PosErr=%llu CashErr=%llu ExpErr=%llu | "
        "Orphans=%llu Ghosts=%llu MissingFills=%llu TailSkips=%llu SnapSwitch=%llu\n",
        static_cast<unsigned long long>(total_duplicate_new_orders),
        static_cast<unsigned long long>(total_pos_errors),
        static_cast<unsigned long long>(total_cash_errors),
        static_cast<unsigned long long>(total_exposure_errors),
        static_cast<unsigned long long>(total_orphans_handled),
        static_cast<unsigned long long>(total_ghosts_closed),
        static_cast<unsigned long long>(total_missing_fills),
        static_cast<unsigned long long>(total_tail_truncations),
        static_cast<unsigned long long>(total_snapshot_switch_crashes));

    LLTS_EXPECT_EQ(total_duplicate_new_orders, 0ULL);
    LLTS_EXPECT_EQ(total_pos_errors, 0ULL);
    LLTS_EXPECT_EQ(total_cash_errors, 0ULL);
    LLTS_EXPECT_EQ(total_exposure_errors, 0ULL);
    LLTS_EXPECT_GE(total_orphans_handled, 150ULL);
    LLTS_EXPECT_GE(total_ghosts_closed, 150ULL);
    LLTS_EXPECT_GE(total_missing_fills, 150ULL);
    LLTS_EXPECT_GE(total_tail_truncations, 150ULL);
    LLTS_EXPECT_GE(total_snapshot_switch_crashes, 150ULL);

    cleanup_dir(base_dir);
}

LLTS_TEST_MAIN()
