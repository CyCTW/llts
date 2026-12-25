#include <fcntl.h>
#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string>
#include <vector>

#include "llts/md/gap_recovery_manager.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/persistence/reconciler.hpp"
#include "llts/persistence/snapshot_manager.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/risk/kill_switch.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "tests/test_framework.hpp"

using namespace llts;
using namespace llts::md;
using namespace llts::persistence;
using namespace llts::risk;
using namespace llts::sim;

namespace {

std::string make_temp_dir(const char* tag) {
    const std::string p = test::run_dir(tag);
    std::error_code ec;
    std::filesystem::remove_all(p, ec);
    std::filesystem::create_directories(p, ec);
    return p;
}

void cleanup_dir(const std::string& p) {
    std::error_code ec;
    std::filesystem::remove_all(p, ec);
}

}  // namespace

LLTS_TEST(Crc32c_HardwareMatchesSoftwareBitIdentical) {
    FastPrng rng(0xC3C3'2026ULL);
    std::vector<uint8_t> buf(512);
    for (std::size_t i = 0; i < buf.size(); ++i) {
        buf[i] = static_cast<uint8_t>(rng.next_u64() & 0xFFU);
    }
    for (std::size_t len = 0; len <= buf.size(); ++len) {
        const uint32_t hw = crc32c_update(0U, buf.data(), len);
        const uint32_t sw = crc32c_sw(0U, buf.data(), len);
        LLTS_EXPECT_EQ(hw, sw);
    }
}

LLTS_TEST(MmapSegmentedJournal_Rolling_StrictWal_TailSkip_And_MidLogCorruption) {
    const std::string dir = make_temp_dir("journal_roll");

    // 1. Multi-segment rolling + AsyncMmap unflushed window quantification
    {
        MmapSegmentedJournal j;
        MmapSegmentedJournal::Config cfg{
            .directory = dir,
            .segment_size_bytes = 65536,  // 64 KB segments to force multiple rolls!
            .mode = DurabilityMode::AsyncMmap,
            .strict_fsync = false,
        };
        LLTS_REQUIRE(j.open(cfg, 1, 1000ULL));

        WalOrderIntentRecord rec{};
        rec.instrument_id = 1;
        rec.price_ticks = 100'000;
        rec.qty = 10;
        rec.side = static_cast<uint8_t>(protocol::Side::BUY);
        rec.action = static_cast<uint8_t>(protocol::OrderAction::NEW);

        constexpr uint64_t kCount = 2500;
        for (uint64_t i = 1; i <= kCount; ++i) {
            rec.client_order_id = i;
            const uint64_t seq = j.append_pod(1000ULL + i, SegmentedRecordKind::ORDER_INTENT_WAL, rec);
            LLTS_EXPECT_EQ(seq, i);
        }
        LLTS_EXPECT_GE(j.current_segment_id(), 2U);  // Rolled across >= 3 segments!
        LLTS_EXPECT_GT(j.unflushed_records(), 0ULL);
        LLTS_EXPECT_GT(j.unflushed_bytes(), 0ULL);

        LLTS_EXPECT_TRUE(j.flush_sync());
        LLTS_EXPECT_EQ(j.unflushed_records(), 0ULL);
        LLTS_EXPECT_EQ(j.durable_seq(), kCount);
        j.close();

        uint64_t seen = 0;
        const auto scan = MmapSegmentedJournal::scan_directory(
            dir, [&](uint64_t seq, uint64_t, SegmentedRecordKind kind, const uint8_t* p, uint16_t n) {
                ++seen;
                LLTS_EXPECT_EQ(seq, seen);
                LLTS_EXPECT_EQ(kind, SegmentedRecordKind::ORDER_INTENT_WAL);
                LLTS_EXPECT_EQ(n, sizeof(WalOrderIntentRecord));
                WalOrderIntentRecord out{};
                std::memcpy(&out, p, sizeof(out));
                LLTS_EXPECT_EQ(out.client_order_id, seen);
            });
        LLTS_EXPECT_EQ(scan.status, JournalScanStatus::OK);
        LLTS_EXPECT_EQ(scan.records_recovered, kCount);
        LLTS_EXPECT_GE(scan.segments_scanned, 3U);
    }

    // 2. StrictWal mode: 0 sent orders missing durable pre-send intent!
    const std::string wal_dir = make_temp_dir("strict_wal");
    {
        MmapSegmentedJournal j;
        LLTS_REQUIRE(j.open({wal_dir, 65536, DurabilityMode::StrictWal, false}, 1, 2000ULL));
        std::vector<uint64_t> sent_order_ids;
        for (uint64_t i = 1; i <= 50; ++i) {
            WalOrderIntentRecord rec{};
            rec.client_order_id = 10'000 + i;
            rec.instrument_id = 1;
            rec.price_ticks = 100'000;
            rec.qty = 25;
            rec.side = static_cast<uint8_t>(protocol::Side::BUY);
            rec.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
            const uint64_t seq = j.append_pod(2000ULL + i, SegmentedRecordKind::ORDER_INTENT_WAL, rec);
            LLTS_REQUIRE(seq == i);
            // Only release order to wire once durable_seq >= seq!
            LLTS_REQUIRE(j.durable_seq() >= seq);
            sent_order_ids.push_back(rec.client_order_id);
        }
        // Simulate abrupt kill -9 (no clean close/flush!)
        j.simulate_abrupt_drop();

        // Recover & verify 100% of sent orders have durable WAL intent (0 missing!)
        std::vector<uint64_t> recovered_ids;
        const auto scan = MmapSegmentedJournal::scan_directory(
            wal_dir, [&](uint64_t, uint64_t, SegmentedRecordKind, const uint8_t* p, uint16_t) {
                WalOrderIntentRecord out{};
                std::memcpy(&out, p, sizeof(out));
                recovered_ids.push_back(out.client_order_id);
            });
        LLTS_EXPECT_EQ(scan.status, JournalScanStatus::OK);
        LLTS_EXPECT_EQ(recovered_ids.size(), sent_order_ids.size());
        uint64_t missing = 0;
        for (std::size_t k = 0; k < sent_order_ids.size(); ++k) {
            if (k >= recovered_ids.size() || recovered_ids[k] != sent_order_ids[k]) {
                ++missing;
            }
        }
        LLTS_EXPECT_EQ(missing, 0ULL);
    }

    // 3. Uncommitted Crash Tail -> Safely skipped & recovered (OK_TAIL_TRUNCATED)
    const std::string tail_dir = make_temp_dir("uncommitted_tail");
    {
        MmapSegmentedJournal j;
        LLTS_REQUIRE(j.open({tail_dir, 65536, DurabilityMode::AsyncMmap, false}, 1, 3000ULL));
        WalOrderIntentRecord rec{};
        rec.instrument_id = 1;
        rec.qty = 10;
        for (uint64_t i = 1; i <= 20; ++i) {
            rec.client_order_id = i;
            (void)j.append_pod(3000ULL + i, SegmentedRecordKind::ORDER_INTENT_WAL, rec);
        }
        const std::size_t tail_off = j.current_write_offset();
        const std::string seg_path = j.current_segment_path();
        j.close();

        // Inject a half-written uncommitted 21st record right at tail_off (commit_magic == 0)!
        const int fd = ::open(seg_path.c_str(), O_RDWR);
        LLTS_REQUIRE(fd >= 0);
        SegmentRecordHeader partial{};
        partial.seq = 21;
        partial.ts_ns = 3021ULL;
        partial.kind = static_cast<uint16_t>(SegmentedRecordKind::ORDER_INTENT_WAL);
        partial.payload_len = sizeof(WalOrderIntentRecord);
        partial.crc32c = 0x12345678U;
        partial.commit_magic = 0U;  // Crash before atomic commit!
        LLTS_EXPECT_EQ(::pwrite(fd, &partial, sizeof(partial), static_cast<off_t>(tail_off)),
                       static_cast<ssize_t>(sizeof(partial)));
        ::close(fd);

        const auto scan = MmapSegmentedJournal::scan_directory(
            tail_dir, [](uint64_t, uint64_t, SegmentedRecordKind, const uint8_t*, uint16_t) {});
        LLTS_EXPECT_EQ(scan.status, JournalScanStatus::OK_TAIL_TRUNCATED);
        LLTS_EXPECT_TRUE(scan.uncommitted_tail_skipped);
        LLTS_EXPECT_EQ(scan.records_recovered, 20ULL);
        LLTS_EXPECT_EQ(scan.last_valid_seq, 20ULL);
    }

    // 4. Mid-Log Corruption -> Explicitly flagged & REFUSES Kill Switch Unlock!
    const std::string mid_dir = make_temp_dir("midlog_corrupt");
    {
        MmapSegmentedJournal j;
        LLTS_REQUIRE(j.open({mid_dir, 65536, DurabilityMode::AsyncMmap, false}, 1, 4000ULL));
        WalOrderIntentRecord rec{};
        rec.instrument_id = 1;
        rec.qty = 10;
        std::size_t offset_of_rec10 = 0;
        for (uint64_t i = 1; i <= 20; ++i) {
            if (i == 10) {
                offset_of_rec10 = j.current_write_offset();
            }
            rec.client_order_id = i;
            (void)j.append_pod(4000ULL + i, SegmentedRecordKind::ORDER_INTENT_WAL, rec);
        }
        const std::string seg_path = j.current_segment_path();
        j.close();

        // Flip payload bytes inside record #10 (with valid committed records #11..#20 after it!)
        const int fd = ::open(seg_path.c_str(), O_RDWR);
        LLTS_REQUIRE(fd >= 0);
        uint8_t bad_byte = 0xFFU;
        LLTS_EXPECT_EQ(::pwrite(fd, &bad_byte, 1,
                                static_cast<off_t>(offset_of_rec10 + sizeof(SegmentRecordHeader))),
                       1);
        ::close(fd);

        constexpr uint64_t kTestAuthToken = 0x5EED'0001'2026ULL;
        auto risk = std::make_unique<InlinePreTradeRisk<>>();
        auto ks = std::make_unique<MultiLayerKillSwitch<>>(kTestAuthToken);
        ReconcilableOmsLedger ledger;
        ExchangeSimulator::VenueOpenOrdersSnapshot empty_venue{};
        std::vector<ExchangeSimulator::DropCopyRecord> empty_dc{};

        const auto rep = ThreeWayReconciler::warm_restart_and_reconcile(
            "", mid_dir, 1, empty_venue, empty_dc, ledger, *risk, *ks);
        LLTS_EXPECT_EQ(rep.journal_status, JournalScanStatus::MID_LOG_CORRUPTION);
        LLTS_EXPECT_TRUE(rep.midlog_corruption_detected);

        // Attempt to unlock MUST BE REJECTED due to mid-log corruption!
        const auto conds = ThreeWayReconciler::make_unlock_conditions(rep, true, true);
        const UnlockAuthorization auth{kTestAuthToken, 1, 999};
        const auto rej = ks->try_unlock(auth, conds, 5000ULL);
        LLTS_EXPECT_NE(rej & kUnlockMidlogCorrupted, 0U);
        LLTS_EXPECT_EQ(ks->global_level(), GlobalKillLevel::LOCKED_STARTUP);
    }

    cleanup_dir(dir);
    cleanup_dir(wal_dir);
    cleanup_dir(tail_dir);
    cleanup_dir(mid_dir);
}

// Whoever watches a process that reads a long log back sees that it goes on, also where no record is handed out.
LLTS_TEST(MmapSegmentedJournal_ScanShowsItsProgress) {
    const std::string dir = make_temp_dir("journal_progress");
    MmapSegmentedJournal::Config cfg{};
    cfg.directory = dir;
    cfg.segment_size_bytes = 1U << 20U;
    const uint64_t payload[4]{1, 2, 3, 4};
    constexpr uint64_t kRecords = 10 * kScanProgressRecords;
    uint32_t segments = 0;
    {
        MmapSegmentedJournal j;
        LLTS_REQUIRE(j.open(cfg));
        for (uint64_t i = 0; i < kRecords; ++i) {
            LLTS_REQUIRE(j.append(1, SegmentedRecordKind::MARKET_READ, reinterpret_cast<const uint8_t*>(payload),
                                  sizeof(payload)) != 0);
        }
        segments = j.current_segment_id() + 1U;
    }
    LLTS_REQUIRE(segments > 1);
    uint64_t calls = 0, handed_out = 0;
    scan_progress = {[](void* p) { ++*static_cast<uint64_t*>(p); }, &calls};
    const auto scan = [&](uint64_t from, uint64_t through) {
        calls = handed_out = 0;
        const auto r = MmapSegmentedJournal::scan_directory(
            dir, [&](uint64_t, uint64_t, SegmentedRecordKind, const uint8_t*, uint16_t) { ++handed_out; }, from, through);
        LLTS_EXPECT_TRUE(r.status == JournalScanStatus::OK);
    };
    scan(0, UINT64_MAX);
    LLTS_EXPECT_EQ(handed_out, kRecords);
    LLTS_EXPECT_EQ(calls, 2U * segments + kRecords / kScanProgressRecords);
    scan(kRecords - 1U, kRecords);  // a standby that has almost all of it
    LLTS_EXPECT_EQ(handed_out, 1U);
    LLTS_EXPECT_EQ(calls, segments + kRecords / kScanProgressRecords);
    scan_progress = {};
    cleanup_dir(dir);
}

LLTS_TEST(MmapSegmentedJournal_BackgroundFlusherRacesSegmentRolls) {
    // The warm flusher thread msyncs while the writer appends and rolls (munmap/remap) segments.
    // Under TSan this must be race-free, and every record must survive the scan intact.
    const std::string dir = make_temp_dir("journal_bgflush");
    constexpr uint64_t kCount = 60'000;
    {
        MmapSegmentedJournal j;
        LLTS_REQUIRE(j.open({dir, 65536, DurabilityMode::AsyncMmap, false}, 1, 1ULL));
        j.start_background_flusher(/*interval_us=*/20);
        WalOrderIntentRecord rec{};
        rec.instrument_id = 1;
        rec.price_ticks = 100'000;
        rec.qty = 1;
        for (uint64_t i = 1; i <= kCount; ++i) {
            rec.client_order_id = i;
            LLTS_REQUIRE(j.append_pod(i, SegmentedRecordKind::ORDER_INTENT_WAL, rec) == i);
        }
        LLTS_EXPECT_GE(j.current_segment_id(), 50U);  // ~60 rolls raced by the flusher
        j.close();
    }
    uint64_t seen = 0;
    const auto scan = MmapSegmentedJournal::scan_directory(
        dir, [&](uint64_t seq, uint64_t, SegmentedRecordKind, const uint8_t* p, uint16_t) {
            ++seen;
            WalOrderIntentRecord out{};
            std::memcpy(&out, p, sizeof(out));
            if (seq != seen || out.client_order_id != seen) {
                LLTS_EXPECT_EQ(out.client_order_id, seen);
            }
        });
    LLTS_EXPECT_EQ(scan.status, JournalScanStatus::OK);
    LLTS_EXPECT_EQ(scan.records_recovered, kCount);
    cleanup_dir(dir);
}

LLTS_TEST(SnapshotManager_SaveLoadAndTamperDetection) {
    const std::string dir = make_temp_dir("snapshot");
    const std::string path = dir + "/state.lltssnp";

    StateSnapshot snap{};
    snap.snapshot_id = 42;
    snap.created_ts_ns = 999'000ULL;
    snap.journal_seq = 12345;
    snap.md_seq = 5555;
    snap.exec_seq = 777;
    snap.drop_copy_seq = 888;
    snap.config_version = 9;
    snap.rcu_version = 15;
    snap.kill_level_at_cut = GlobalKillLevel::ACTIVE;
    snap.instruments.push_back(InstrumentLedgerSnap{
        .instrument_id = 1,
        .confirmed_pos = 350,
        .pending_buy = 100,
        .pending_sell = 50,
        .cash_ticks = -35'000'000,
    });
    for (uint64_t i = 1; i <= 100; ++i) {
        snap.open_orders.push_back(OpenOrderSnap{
            .client_order_id = 5000 + i,
            .instrument_id = 1,
            .price_ticks = 100'000 + static_cast<int64_t>(i),
            .orig_qty = 20,
            .leaves_qty = 20,
            .reserved_qty = 20,
            .side = static_cast<uint8_t>(protocol::Side::BUY),
            .state = static_cast<uint8_t>(exec::OrderState::WORKING),
            .ack_received = 1,
        });
        snap.exec_dedup_ids.push_back(10'000 + i);
    }

    LLTS_EXPECT_EQ(SnapshotManager::save_file(path, snap), SnapshotStatus::OK);

    StateSnapshot loaded{};
    LLTS_EXPECT_EQ(SnapshotManager::load_file(path, loaded), SnapshotStatus::OK);
    LLTS_EXPECT_EQ(loaded.snapshot_id, 42ULL);
    LLTS_EXPECT_EQ(loaded.journal_seq, 12345ULL);
    LLTS_EXPECT_EQ(loaded.open_orders.size(), 100U);
    LLTS_EXPECT_EQ(loaded.exec_dedup_ids.size(), 100U);
    LLTS_EXPECT_EQ(loaded.instruments[0].confirmed_pos, 350LL);

    // Flip 1 byte in payload -> PAYLOAD_CRC_ERROR!
    const int fd = ::open(path.c_str(), O_RDWR);
    LLTS_REQUIRE(fd >= 0);
    uint8_t b = 0;
    LLTS_REQUIRE(::pread(fd, &b, 1, static_cast<off_t>(sizeof(SnapshotFileHeader) + 8)) == 1);
    b ^= 0x01U;
    LLTS_REQUIRE(::pwrite(fd, &b, 1, static_cast<off_t>(sizeof(SnapshotFileHeader) + 8)) == 1);
    ::close(fd);

    StateSnapshot tampered{};
    LLTS_EXPECT_EQ(SnapshotManager::load_file(path, tampered), SnapshotStatus::PAYLOAD_CRC_ERROR);

    cleanup_dir(dir);
}

LLTS_TEST(GapRecoveryManager_220PlusRandomDropsOutOfOrderAndLargeGaps_100PctBookConsistency) {
    ExchangeSimulator ex(1);
    std::vector<std::vector<uint8_t>> emitted_pkts;
    ex.set_sinks(
        [&](const uint8_t* data, std::size_t len) {
            emitted_pkts.emplace_back(data, data + len);
        },
        [](const uint8_t*, std::size_t) {});

    SyntheticFlowGenerator flow({
        .instrument_id = 1,
        .initial_mid_ticks = 100'000,
        .tick_size = 1,
        .seed = 0x6A9'2026ULL,
    });

    auto book = std::make_unique<L3OrderBook<65536, 131072>>();
    book->clear(1, 1);

    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    risk->configure_instrument(1, InstrumentRiskConfig{
        .lower_limit_ticks = 50'000,
        .upper_limit_ticks = 200'000,
        .max_collar_bps = 1000,
        .max_order_qty = 100,
        .max_order_notional_ticks = 100'000'000,
        .max_long_pos = 1000,
        .max_short_pos = 1000,
        .max_md_age_ns = 10'000'000'000ULL,
        .stp_enabled = false,
    });
    risk->set_global_gate(TradingGateState::ACTIVE);

    auto gap_mgr = std::make_unique<GapRecoveryManager<128>>(1);

    uint64_t now_ns = 1'000'000ULL;
    flow.seed_initial_book(ex, now_ns);

    // Feed initial clean seed packets
    for (const auto& pkt : emitted_pkts) {
        now_ns += 500;
        (void)gap_mgr->on_mold_datagram(pkt.data(), pkt.size(), now_ns, *book, *risk);
    }
    emitted_pkts.clear();
    LLTS_REQUIRE(gap_mgr->is_book_valid());

    FastPrng rng(0xD00D'6A90ULL);
    uint64_t anomalies_injected = 0;
    uint64_t orders_triggered_while_invalid = 0;
    uint64_t stale_snapshots_rejected_tested = 0;

    auto verify_order_blocked_while_recovering = [&](uint64_t ts) {
        if (!gap_mgr->is_book_valid()) {
            const RiskOrderRequest test_ord{
                .client_order_id = 999999,
                .now_ns = ts,
                .price_ticks = 100'000,
                .qty = 10,
                .instrument_id = 1,
                .account_id = 0,
                .strategy_id = 1,
                .side = protocol::Side::BUY,
                .action = protocol::OrderAction::NEW,
            };
            const auto mask = risk->evaluate(test_ord);
            if (mask == kRiskOk || (mask & kRiskRejectStaleMd) == 0U) {
                ++orders_triggered_while_invalid;
            }
        }
    };

    // Run 240 rounds of market flow with injected drops, out-of-order, duplicates, and large jumps!
    for (int round = 0; round < 240; ++round) {
        emitted_pkts.clear();
        const int batch_steps = 8 + static_cast<int>(rng.uniform(12));
        for (int s = 0; s < batch_steps; ++s) {
            now_ns += 1000;
            flow.step(ex, now_ns);
        }

        const uint64_t mode = rng.uniform(5);
        if (mode == 0 && emitted_pkts.size() >= 3) {
            // Single packet drop + live incremental arrivals during recovery!
            ++anomalies_injected;
            const std::size_t drop_idx = static_cast<std::size_t>(rng.uniform(emitted_pkts.size() - 1U));
            // Capture a snapshot AFTER the drop but BEFORE tail packets so splice merges tail!
            ExchangeSimulator::VenueL3Snapshot mid_snap{};
            bool snap_taken = false;
            for (std::size_t k = 0; k < emitted_pkts.size(); ++k) {
                now_ns += 100;
                if (k == drop_idx) {
                    continue;  // DROP!
                }
                const bool ok =
                    gap_mgr->on_mold_datagram(emitted_pkts[k].data(), emitted_pkts[k].size(),
                                              now_ns, *book, *risk);
                if (!ok) {
                    verify_order_blocked_while_recovering(now_ns);
                }
            }
            if (gap_mgr->needs_snapshot()) {
                verify_order_blocked_while_recovering(now_ns);
                // Generate 3 more live packets after capturing snapshot to exercise Snapshot+Incremental splice!
                mid_snap = ex.capture_l3_snapshot();
                snap_taken = true;
                emitted_pkts.clear();
                for (int extra = 0; extra < 3; ++extra) {
                    now_ns += 500;
                    flow.step(ex, now_ns);
                }
                for (const auto& ep : emitted_pkts) {
                    now_ns += 100;
                    (void)gap_mgr->on_mold_datagram(ep.data(), ep.size(), now_ns, *book, *risk);
                    verify_order_blocked_while_recovering(now_ns);
                }
                LLTS_EXPECT_TRUE(snap_taken);
                LLTS_EXPECT_TRUE(gap_mgr->apply_venue_snapshot(mid_snap, now_ns, *book, *risk));
            }
        } else if (mode == 1 && emitted_pkts.size() >= 4) {
            // Out-of-order delivery (swap two packets!)
            ++anomalies_injected;
            std::swap(emitted_pkts[0], emitted_pkts[2]);
            for (const auto& p : emitted_pkts) {
                now_ns += 100;
                (void)gap_mgr->on_mold_datagram(p.data(), p.size(), now_ns, *book, *risk);
                verify_order_blocked_while_recovering(now_ns);
            }
            if (gap_mgr->needs_snapshot()) {
                const auto snap = ex.capture_l3_snapshot();
                LLTS_EXPECT_TRUE(gap_mgr->apply_venue_snapshot(snap, now_ns, *book, *risk));
            }
        } else if (mode == 2 && emitted_pkts.size() >= 2) {
            // Duplicate packet delivery
            ++anomalies_injected;
            for (const auto& p : emitted_pkts) {
                now_ns += 100;
                (void)gap_mgr->on_mold_datagram(p.data(), p.size(), now_ns, *book, *risk);
                (void)gap_mgr->on_mold_datagram(p.data(), p.size(), now_ns + 10, *book, *risk);
            }
        } else if (mode == 3) {
            // Large Out-of-Window Sequence Jump (> 128 buffer capacity!) + Stale Snapshot rejection!
            ++anomalies_injected;
            const auto stale_snap = ex.capture_l3_snapshot();  // Too old after 160 more events!
            emitted_pkts.clear();
            // Drop first 5 events, then flood 150 events exceeding MaxBufferedMsgs=128!
            for (int k = 0; k < 155; ++k) {
                now_ns += 200;
                flow.step(ex, now_ns);
            }
            for (std::size_t k = 5; k < emitted_pkts.size(); ++k) {
                now_ns += 50;
                (void)gap_mgr->on_mold_datagram(emitted_pkts[k].data(), emitted_pkts[k].size(),
                                                now_ns, *book, *risk);
                verify_order_blocked_while_recovering(now_ns);
            }
            LLTS_EXPECT_TRUE(gap_mgr->needs_snapshot());
            // Stale snapshot MUST be rejected because buffer evicted seqs right after stale_snap!
            const bool stale_ok = gap_mgr->apply_venue_snapshot(stale_snap, now_ns, *book, *risk);
            if (!stale_ok) {
                ++stale_snapshots_rejected_tested;
            }
            // Now fetch a FRESH snapshot + 2 live incremental deltas -> MUST recover 100%!
            const auto fresh_snap = ex.capture_l3_snapshot();
            emitted_pkts.clear();
            for (int k = 0; k < 2; ++k) {
                now_ns += 200;
                flow.step(ex, now_ns);
            }
            for (const auto& ep : emitted_pkts) {
                (void)gap_mgr->on_mold_datagram(ep.data(), ep.size(), now_ns, *book, *risk);
                verify_order_blocked_while_recovering(now_ns);
            }
            LLTS_EXPECT_TRUE(gap_mgr->apply_venue_snapshot(fresh_snap, now_ns, *book, *risk));
        } else {
            // Normal clean delivery + occasional drop of last packet caught by next round or heartbeat
            ++anomalies_injected;
            for (std::size_t k = 0; k + 1 < emitted_pkts.size(); ++k) {
                now_ns += 100;
                (void)gap_mgr->on_mold_datagram(emitted_pkts[k].data(), emitted_pkts[k].size(),
                                                now_ns, *book, *risk);
            }
            // Emit heartbeat revealing missed tail packet!
            emitted_pkts.clear();
            ex.emit_md_heartbeat();
            for (const auto& hb : emitted_pkts) {
                (void)gap_mgr->on_mold_datagram(hb.data(), hb.size(), now_ns, *book, *risk);
            }
            if (gap_mgr->needs_snapshot()) {
                verify_order_blocked_while_recovering(now_ns);
                const auto snap = ex.capture_l3_snapshot();
                LLTS_EXPECT_TRUE(gap_mgr->apply_venue_snapshot(snap, now_ns, *book, *risk));
            }
        }

        // Verify 100% Book Consistency against ExchangeSimulator ground truth after EVERY round!
        LLTS_REQUIRE(gap_mgr->is_book_valid());
        const auto ex_bid = ex.best_bid();
        const auto ex_ask = ex.best_ask();
        const auto bk_bid = book->best_bid();
        const auto bk_ask = book->best_ask();
        LLTS_EXPECT_EQ(bk_bid.price_ticks, ex_bid.price_ticks);
        LLTS_EXPECT_EQ(bk_bid.qty, ex_bid.qty);
        LLTS_EXPECT_EQ(bk_ask.price_ticks, ex_ask.price_ticks);
        LLTS_EXPECT_EQ(bk_ask.qty, ex_ask.qty);
        LLTS_EXPECT_EQ(book->order_count(), ex.resting_order_count());
        LLTS_EXPECT_EQ(book->total_volume(), ex.total_volume());
    }

    std::printf(
        "  [GapRecovery] Anomalies=%llu Gaps=%llu Recoveries=%llu StaleSnapRej=%llu "
        "OrdersWhileInvalid=%llu\n",
        static_cast<unsigned long long>(anomalies_injected),
        static_cast<unsigned long long>(gap_mgr->gaps_detected()),
        static_cast<unsigned long long>(gap_mgr->recoveries_completed()),
        static_cast<unsigned long long>(stale_snapshots_rejected_tested),
        static_cast<unsigned long long>(orders_triggered_while_invalid));

    LLTS_EXPECT_GE(anomalies_injected, 200ULL);
    LLTS_EXPECT_EQ(orders_triggered_while_invalid, 0ULL);
    LLTS_EXPECT_GT(gap_mgr->recoveries_completed(), 100ULL);
    LLTS_EXPECT_GT(stale_snapshots_rejected_tested, 0ULL);
}

namespace {

// A venue whose bids need more price levels than the book holds outside its window (256 per side):
// 257 levels from 10'000 up, then 256 far above them. The window cannot move (257 levels would be
// left out) and the overflow is full, so the next new best bid has no place.
struct CrowdedVenue {
    ExchangeSimulator ex{1};
    std::vector<std::vector<uint8_t>> pkts;
    uint64_t id{0};
    CrowdedVenue() {
        ex.set_sinks([this](const uint8_t* d, std::size_t n) { pkts.emplace_back(d, d + n); },
                     [](const uint8_t*, std::size_t) {});
        for (int64_t px = 10'000; px <= 10'256; ++px) {
            bid(px);
        }
        for (int64_t px = 20'000; px <= 20'255; ++px) {
            bid(px);
        }
    }
    uint64_t bid(int64_t px) {
        ++id;
        ex.submit_enter(exec::OuchEnterOrder{id, protocol::Side::BUY, 5, 1, px, exec::OuchTif::DAY,
                                             exec::OuchOrderType::LIMIT, exec::StpMode::NONE, 0,
                                             ExchangeSimulator::kBackgroundFirmId, 9999},
                        1'000 + id, false);
        return id;
    }
    void cancel(uint64_t which) { ex.submit_cancel(exec::OuchCancelOrder{which, 0}, 5'000, false); }
};

}  // namespace

// The book could not store an order: its best price is wrong from there on. It used to be reported
// as valid, packet after packet. It must stop being valid, like after a sequence gap, until a
// snapshot has rebuilt all of it.
LLTS_TEST(GapRecovery_BookThatMissesAnOrderIsRebuiltBeforeItIsUsed) {
    CrowdedVenue v;
    auto book = std::make_unique<L3OrderBook<>>();
    book->clear(1, 1);
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    auto gap = std::make_unique<GapRecoveryManager<4096>>(1);
    std::size_t next = 0;
    uint64_t now = 1'000'000;
    const auto feed = [&] {
        bool valid = false;
        for (; next < v.pkts.size(); ++next) {
            valid = gap->on_mold_datagram(v.pkts[next].data(), v.pkts[next].size(), ++now, *book, *risk);
        }
        return valid;
    };
    LLTS_REQUIRE(feed());
    LLTS_REQUIRE(book->best_bid().price_ticks == 20'255);
    const auto before = v.ex.capture_l3_snapshot();

    (void)v.bid(20'256);  // the new best bid does not fit
    LLTS_EXPECT_FALSE(feed());
    LLTS_EXPECT_FALSE(gap->is_book_valid());
    LLTS_EXPECT_TRUE(gap->needs_snapshot());
    LLTS_EXPECT_TRUE(risk->slot(1).md_state != MdHealthState::VALID);
    // later packets do not make it valid again
    (void)v.bid(20'255);
    LLTS_EXPECT_FALSE(feed());
    // a snapshot that was on its way since before the order would drop it again
    LLTS_EXPECT_FALSE(gap->apply_venue_snapshot(before, ++now, *book, *risk));

    // Once the venue's book fits, the snapshot repairs it.
    v.cancel(1);
    LLTS_EXPECT_FALSE(feed());
    LLTS_REQUIRE(gap->apply_venue_snapshot(v.ex.capture_l3_snapshot(), ++now, *book, *risk));
    LLTS_EXPECT_TRUE(gap->is_book_valid());
    LLTS_EXPECT_EQ(book->best_bid().price_ticks, 20'256);
    LLTS_EXPECT_EQ(book->order_count(), v.ex.resting_order_count());
    LLTS_EXPECT_TRUE(risk->slot(1).md_state == MdHealthState::VALID);
    // and the feed goes on from there
    (void)v.bid(20'257);
    LLTS_EXPECT_TRUE(feed());
    LLTS_EXPECT_EQ(book->best_bid().price_ticks, 20'257);
}

// The venue's book itself has more far levels than ours can hold: a snapshot cannot repair that. The
// book stays stale (and keeps asking) instead of being declared valid with orders missing.
LLTS_TEST(GapRecovery_SnapshotThatDoesNotFitStaysStale) {
    CrowdedVenue v;
    for (int64_t px = 10'257; px < 10'300; ++px) {
        (void)v.bid(px);
    }
    (void)v.bid(20'256);
    auto book = std::make_unique<L3OrderBook<>>();
    book->clear(1, 1);
    auto risk = std::make_unique<InlinePreTradeRisk<>>();
    auto gap = std::make_unique<GapRecoveryManager<4096>>(1);
    uint64_t now = 1'000'000;
    // joined mid-stream: starts with a snapshot
    (void)gap->on_mold_datagram(v.pkts.back().data(), v.pkts.back().size(), ++now, *book, *risk);
    LLTS_REQUIRE(gap->needs_snapshot());
    for (int attempt = 0; attempt < 3; ++attempt) {
        LLTS_EXPECT_FALSE(gap->apply_venue_snapshot(v.ex.capture_l3_snapshot(), ++now, *book, *risk));
        LLTS_EXPECT_TRUE(gap->state() == BookSyncState::STALE);
        LLTS_EXPECT_TRUE(gap->needs_snapshot());
        LLTS_EXPECT_TRUE(risk->slot(1).md_state == MdHealthState::STALE);
    }
    for (uint64_t id = 1; id <= 60; ++id) {
        v.cancel(id);
    }
    LLTS_EXPECT_TRUE(gap->apply_venue_snapshot(v.ex.capture_l3_snapshot(), ++now, *book, *risk));
    LLTS_EXPECT_EQ(book->best_bid().price_ticks, 20'256);
}

LLTS_TEST_MAIN()
