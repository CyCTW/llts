#include "tests/test_framework.hpp"

#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "llts/persistence/node_replay.hpp"

// Core WAL back-pressure + hybrid journaling + offline replay.
//
//   Unit*  : in-process. Producer thresholds / admission / never-overwrite + explicit GAP,
//            journald consumer release-after-commit, resume after kill between append and
//            release (incl. a damaged overlap), torn-tail repair, strict segment scan
//            (missing segment, foreign format), replay rejections.
//   Node*  : multi-process llts_node runs with fault injection (journald stopped / slow /
//            killed by the watchdog, control storm -> GAP, kill -9 chaos), each followed by the
//            offline replay of the same capture.
//
// SHM tag family 0x6 (disjoint from the other llts_node tests: 0x1..0x5) + pid + run index.

using namespace llts;
namespace fs = std::filesystem;
using capture::Kind;

namespace {

struct TmpDir {
    std::string path;
    TmpDir() {
        static int n = 0;
        path = test::run_dir("tmp-" + std::to_string(n++));
        std::error_code ec;
        fs::create_directories(path, ec);
    }
    ~TmpDir() {
        std::error_code ec;
        fs::remove_all(path, ec);
    }
};

struct Rig {
    std::string name;
    ipc::ShmSpscRing ring;
    std::unique_ptr<sup::NodeControl> nc = std::make_unique<sup::NodeControl>();
    explicit Rig(std::size_t slots) {
        static int n = 0;
        name = "/llts-jbp-" + std::to_string(::getpid()) + "-" + std::to_string(n++);
        ipc::ShmRegion::unlink(name.c_str());
        LLTS_REQUIRE(ring.create(name.c_str(), slots, 1));
        LLTS_REQUIRE(ring.producer_bind(static_cast<int32_t>(::getpid())));
        ring.consumer_bind(static_cast<int32_t>(::getpid()));
        nc->procs[sup::kSlotJournald].heartbeat_ns.store(1'000);
        nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::ARMED));
    }
    ~Rig() { ipc::ShmRegion::unlink(name.c_str()); }
};

struct Pod {
    uint64_t a, b;
};

std::vector<std::pair<uint64_t, Kind>> scan_kinds(const std::string& dir, persistence::JournalScanStatus* st = nullptr) {
    std::vector<std::pair<uint64_t, Kind>> out;
    const auto r = capture::Journal::scan_directory(
        dir, [&](uint64_t seq, uint64_t, Kind k, const uint8_t*, uint16_t) { out.emplace_back(seq, k); });
    if (st != nullptr) {
        *st = r.status;
    }
    return out;
}

}  // namespace

// ------------------------------------------------------------------------------------------
LLTS_TEST(UnitProducerAlertsThenCancelOnlyAndBlocksAdmission) {
    Rig rig(512);  // 256 frames: alert at 128, CANCEL_ONLY at 192
    capture::Producer p(rig.ring, *rig.nc);
    LLTS_EXPECT_TRUE(p.can_admit());
    for (int i = 0; i < 127; ++i) {
        LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{1, 2}, 1'000));
    }
    p.check(1'000);
    LLTS_EXPECT_EQ(rig.nc->journal_alerts.load(), 0U);
    LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{1, 2}, 1'000));
    p.check(1'000);
    LLTS_EXPECT_EQ(rig.nc->journal_lag.load(), 128U);
    LLTS_EXPECT_EQ(rig.nc->journal_alerts.load(), 1U);
    LLTS_EXPECT_EQ(rig.nc->journal_cancel_only.load(), 0U);
    // Admission keeps room for a whole NEW (input + order + output + slack) below 75 %.
    for (int i = 0; i < 60; ++i) {
        LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{1, 2}, 1'000));
    }
    LLTS_EXPECT_TRUE(p.can_admit());  // 188 + 4 <= 192
    LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{1, 2}, 1'000));
    LLTS_EXPECT_FALSE(p.can_admit());  // 189 + 4 > 192
    for (int i = 0; i < 3; ++i) {
        LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{1, 2}, 1'000));
    }
    p.check(1'000);
    LLTS_EXPECT_EQ(rig.nc->journal_cancel_only.load(), 1U);
    LLTS_EXPECT_EQ(rig.nc->trading_state.load(), static_cast<uint32_t>(sup::TradingState::CANCEL_ONLY));
    LLTS_EXPECT_EQ(rig.nc->journal_fault.load(), 0U);  // back-pressure, not a gap
    LLTS_EXPECT_EQ(rig.nc->journal_gap_first.load(), 0U);
}

LLTS_TEST(UnitStaleJournaldLocksOnlyWithPendingRecords) {
    Rig rig(512);
    capture::Producer p(rig.ring, *rig.nc);
    p.check(1'000 + capture::kStaleNs * 4);  // sleepy journald with nothing to do: harmless
    LLTS_EXPECT_EQ(rig.nc->journal_cancel_only.load(), 0U);
    LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{1, 2}, 1'000));
    p.check(1'000 + capture::kStaleNs);  // one pending record and a stopped journald
    LLTS_EXPECT_EQ(rig.nc->journal_cancel_only.load(), 1U);
    LLTS_EXPECT_FALSE(p.healthy(1'000 + capture::kStaleNs));
}

// A heartbeat ahead of the clock: a moment is normal (written after the core looked at the time), more is not.
LLTS_TEST(UnitJournaldHeartbeatFarAheadOfTheClockIsNoSignOfLife) {
    Rig rig(512);
    capture::Producer p(rig.ring, *rig.nc);
    auto& hb = rig.nc->procs[sup::kSlotJournald].heartbeat_ns;
    constexpr uint64_t kNow = 10 * capture::kStaleNs;
    LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{1, 2}, kNow));
    hb.store(kNow + 1'000);
    p.check(kNow);
    LLTS_EXPECT_TRUE(p.healthy(kNow));
    LLTS_EXPECT_EQ(rig.nc->journal_cancel_only.load(), 0U);
    hb.store(kNow + capture::kStaleNs);
    LLTS_EXPECT_FALSE(p.healthy(kNow));
    p.check(kNow);
    LLTS_EXPECT_EQ(rig.nc->journal_cancel_only.load(), 1U);
}

LLTS_TEST(UnitFullRingNeverOverwritesAndPlacesExplicitGap) {
    TmpDir tmp;
    Rig rig(512);
    capture::Producer p(rig.ring, *rig.nc);
    for (uint64_t i = 1; i <= 256; ++i) {
        LLTS_REQUIRE(p.put(Kind::STRATEGY_INPUT, Pod{i, i}, 1'000));
    }
    // Full: one try, no spin. The record is NOT written, the first missing seq is latched.
    LLTS_EXPECT_FALSE(p.put(Kind::ORDER_EXEC_APPLIED, Pod{999, 999}, 1'000));
    LLTS_EXPECT_FALSE(p.put(Kind::ORDER_INTENT_WAL, Pod{998, 998}, 1'000));
    LLTS_EXPECT_EQ(rig.nc->journal_gap_first.load(), 257U);
    LLTS_EXPECT_EQ(rig.nc->journal_gap_count.load(), 2U);
    LLTS_EXPECT_EQ(rig.nc->journal_fault.load(), 1U);
    LLTS_EXPECT_EQ(rig.nc->journal_cancel_only.load(), 1U);
    // Every frame still holds its own record (nothing was overwritten).
    for (uint64_t s = 1; s <= 256; ++s) {
        const auto f = capture::frame_at(rig.ring, s);
        Pod v{};
        std::memcpy(&v, f.data, sizeof(v));
        LLTS_EXPECT_EQ(f.header.seq, s);
        LLTS_EXPECT_EQ(v.a, s);
    }
    // journald catches up -> the GAP marker lands exactly at the first missing sequence.
    capture::Consumer c(rig.ring, *rig.nc);
    LLTS_REQUIRE(c.open(tmp.path + "/j", 1'000));
    LLTS_EXPECT_EQ(c.step(2'000), 256);
    p.check(2'000);
    LLTS_EXPECT_FALSE(p.put(Kind::STRATEGY_INPUT, Pod{1, 1}, 2'000));  // still latched afterwards
    LLTS_EXPECT_EQ(c.step(3'000), 1);
    capture::Producer replacement(rig.ring, *rig.nc);  // a restarted core inherits the latch
    LLTS_EXPECT_FALSE(replacement.put(Kind::CORE_START, Pod{1, 1}, 3'000));
    replacement.check(3'000);
    LLTS_EXPECT_EQ(c.step(4'000), 0);  // no second marker, no resumption past the gap
    persistence::JournalScanStatus st{};
    const auto kinds = scan_kinds(tmp.path + "/j", &st);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::OK);
    LLTS_REQUIRE(kinds.size() == 257U);
    LLTS_EXPECT_EQ(kinds.back().first, 257U);
    LLTS_EXPECT_EQ(kinds.back().second, Kind::GAP);
    capture::Gap g{};
    (void)capture::Journal::scan_directory(tmp.path + "/j", [&](uint64_t seq, uint64_t, Kind k, const uint8_t* d, uint16_t n) {
        if (k == Kind::GAP) {
            LLTS_EXPECT_EQ(seq, 257U);
            LLTS_EXPECT_TRUE(capture::decode(d, n, g));
        }
    });
    LLTS_EXPECT_EQ(g.first, 257U);
    LLTS_EXPECT_GE(g.count, 2U);
    LLTS_EXPECT_NE(g.kinds & (1ULL << static_cast<unsigned>(Kind::ORDER_EXEC_APPLIED)), 0U);
    LLTS_EXPECT_NE(g.kinds & (1ULL << static_cast<unsigned>(Kind::ORDER_INTENT_WAL)), 0U);
}

LLTS_TEST(UnitConsumerReleasesSlotsOnlyAfterGroupCommit) {
    TmpDir tmp;
    Rig rig(512);
    capture::Producer p(rig.ring, *rig.nc);
    capture::Consumer c(rig.ring, *rig.nc);
    LLTS_REQUIRE(c.open(tmp.path + "/j", 1'000));
    for (uint64_t i = 1; i <= 10; ++i) {
        LLTS_REQUIRE(p.put(Kind::MARKET_READ, Pod{i, 0}, 1'000));
    }
    // Appended but not committed (batch/time thresholds not reached, not drained).
    LLTS_EXPECT_EQ(c.step(1'000, 5, UINT64_MAX, UINT64_MAX), 5);
    LLTS_EXPECT_EQ(c.appended(), 5U);
    LLTS_EXPECT_EQ(c.durable(), 0U);
    LLTS_EXPECT_EQ(capture::synced(rig.ring), 0U);
    LLTS_EXPECT_EQ(rig.nc->journal_durable.load(), 0U);
    // Drained -> group commit -> release.
    LLTS_EXPECT_EQ(c.step(1'000, 64, UINT64_MAX, UINT64_MAX), 5);
    LLTS_EXPECT_EQ(c.durable(), 10U);
    LLTS_EXPECT_EQ(capture::synced(rig.ring), 10U);
    LLTS_EXPECT_EQ(rig.nc->journal_durable.load(), 10U);
    LLTS_EXPECT_TRUE(p.idle());
}

LLTS_TEST(UnitResumeAfterKillBetweenAppendAndRelease) {
    TmpDir tmp;
    const std::string dir = tmp.path + "/j";
    Rig rig(512);
    capture::Producer p(rig.ring, *rig.nc);
    for (uint64_t i = 1; i <= 12; ++i) {
        LLTS_REQUIRE(p.put(Kind::STRATEGY_INPUT, Pod{i, i * 3}, 1'000 + i));
    }
    {
        capture::Consumer dead(rig.ring, *rig.nc);
        LLTS_REQUIRE(dead.open(dir, 1'000));
        LLTS_EXPECT_EQ(dead.step(1'000, 4, UINT64_MAX, UINT64_MAX), 4);
        LLTS_REQUIRE(dead.commit(1'000));                                  // 1..4 durable + released
        LLTS_EXPECT_EQ(dead.step(1'000, 5, UINT64_MAX, UINT64_MAX), 5);  // 5..9 appended, killed here
    }
    LLTS_EXPECT_EQ(capture::synced(rig.ring), 4U);
    capture::Consumer next(rig.ring, *rig.nc);
    LLTS_REQUIRE(next.open(dir, 2'000));  // verifies 5..9 byte-for-byte against the ring
    LLTS_EXPECT_EQ(next.durable(), 9U);
    LLTS_EXPECT_EQ(capture::synced(rig.ring), 9U);
    LLTS_EXPECT_EQ(next.step(2'000), 3);
    persistence::JournalScanStatus st{};
    const auto kinds = scan_kinds(dir, &st);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::OK);
    LLTS_EXPECT_EQ(kinds.size(), 12U);
    for (std::size_t i = 0; i < kinds.size(); ++i) {
        LLTS_EXPECT_EQ(kinds[i].first, i + 1U);  // no duplicate, no hole across the restart
    }
}

LLTS_TEST(UnitResumeRefusesAnOverlapThatDiffersFromTheRing) {
    TmpDir tmp;
    const std::string dir = tmp.path + "/j";
    Rig rig(512);
    capture::Producer p(rig.ring, *rig.nc);
    for (uint64_t i = 1; i <= 6; ++i) {
        LLTS_REQUIRE(p.put(Kind::STRATEGY_INPUT, Pod{i, i}, 1'000));
    }
    {
        capture::Consumer dead(rig.ring, *rig.nc);
        LLTS_REQUIRE(dead.open(dir, 1'000));
        LLTS_EXPECT_EQ(dead.step(1'000, 5, UINT64_MAX, UINT64_MAX), 5);  // appended, never released
    }
    // The retained, unreleased frame no longer matches what is on disk.
    rig.ring.data()[(3 - 1) * sizeof(capture::Frame) + offsetof(capture::Frame, data)] ^= 0x5A;
    capture::Consumer next(rig.ring, *rig.nc);
    LLTS_EXPECT_FALSE(next.open(dir, 2'000));
    LLTS_EXPECT_EQ(capture::synced(rig.ring), 0U);  // nothing released past a mismatch
}

LLTS_TEST(UnitTornTailIsRepairedButMidLogDamageIsRefused) {
    TmpDir tmp;
    const std::string dir = tmp.path + "/j";
    {
        capture::Journal j;
        LLTS_REQUIRE(j.open(capture::config(dir), 1, 1));
        for (uint64_t i = 1; i <= 5; ++i) {
            LLTS_REQUIRE(j.append_pod(i, Kind::MARKET_READ, Pod{i, i}) == i);
        }
        LLTS_REQUIRE(j.flush_sync());
        j.simulate_abrupt_drop();
    }
    // Kill mid-append: record 6's bytes are there, its commit marker is not.
    const std::string seg = persistence::make_segment_path(dir, 0);
    {
        capture::Journal j;
        LLTS_REQUIRE(j.open_next_segment_after_recovery(capture::config(dir + "-scratch"), 0, 6, 1));
        LLTS_REQUIRE(j.append_pod(6, Kind::MARKET_READ, Pod{6, 6}) == 6);
        LLTS_REQUIRE(j.flush_sync());
        j.simulate_abrupt_drop();
        // Copy record 6 (header + payload) behind record 5 with its commit magic cleared.
        std::fstream src(persistence::make_segment_path(dir + "-scratch", 0), std::ios::in | std::ios::binary);
        std::vector<char> rec(sizeof(persistence::SegmentRecordHeader) + sizeof(Pod));
        src.seekg(sizeof(persistence::SegmentFileHeader));
        src.read(rec.data(), static_cast<std::streamsize>(rec.size()));
        std::memset(rec.data() + offsetof(persistence::SegmentRecordHeader, commit_magic), 0, 4);
        std::fstream dst(seg, std::ios::in | std::ios::out | std::ios::binary);
        dst.seekp(static_cast<std::streamoff>(sizeof(persistence::SegmentFileHeader) +
                                              5 * ((rec.size() + 7) & ~std::size_t{7})));
        dst.write(rec.data(), static_cast<std::streamsize>(rec.size()));
    }
    std::error_code ec;
    fs::remove_all(dir + "-scratch", ec);
    persistence::JournalScanStatus st{};
    (void)scan_kinds(dir, &st);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::OK_TAIL_TRUNCATED);
    bool repaired = false;
    LLTS_EXPECT_TRUE(capture::repair_tail(dir, &repaired));
    LLTS_EXPECT_TRUE(repaired);
    const auto kinds = scan_kinds(dir, &st);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::OK);
    LLTS_EXPECT_EQ(kinds.size(), 5U);
    // Damage inside the committed prefix is never "repaired".
    {
        std::fstream f(seg, std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(static_cast<std::streamoff>(sizeof(persistence::SegmentFileHeader) +
                                            sizeof(persistence::SegmentRecordHeader) + 3));
        f.put('\x7F');
    }
    LLTS_EXPECT_FALSE(capture::repair_tail(dir));
    (void)scan_kinds(dir, &st);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::MID_LOG_CORRUPTION);
}

LLTS_TEST(UnitScanRejectsMissingSegmentAndForeignFormat) {
    TmpDir tmp;
    const std::string dir = tmp.path + "/j";
    {
        auto cfg = capture::config(dir);
        cfg.segment_size_bytes = 65536;
        capture::Journal j;
        LLTS_REQUIRE(j.open(cfg, 1, 1));
        for (uint64_t i = 1; i <= 5'000; ++i) {
            LLTS_REQUIRE(j.append_pod(i, Kind::MARKET_READ, Pod{i, i}) == i);
        }
        LLTS_REQUIRE(j.current_segment_id() >= 2U);
    }
    persistence::JournalScanStatus st{};
    LLTS_EXPECT_EQ(scan_kinds(dir, &st).size(), 5'000U);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::OK);
    const std::string mid = persistence::make_segment_path(dir, 1);
    fs::rename(mid, mid + ".bak");
    (void)scan_kinds(dir, &st);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::MID_LOG_CORRUPTION);  // hole, not a short log
    LLTS_EXPECT_FALSE(capture::repair_tail(dir));
    fs::rename(mid + ".bak", mid);
    // A valid header from another on-disk format version.
    persistence::SegmentFileHeader h{};
    {
        std::fstream f(mid, std::ios::in | std::ios::out | std::ios::binary);
        f.read(reinterpret_cast<char*>(&h), sizeof(h));
        h.format_version = persistence::kSegFormatVersion + 1;
        h.header_crc32c = persistence::compute_seg_header_crc(h);
        f.seekp(0);
        f.write(reinterpret_cast<const char*>(&h), sizeof(h));
    }
    (void)scan_kinds(dir, &st);
    LLTS_EXPECT_EQ(st, persistence::JournalScanStatus::FORMAT_MISMATCH);
}

LLTS_TEST(UnitReplayRefusesMissingOrForeignCaptures) {
    TmpDir tmp;
    LLTS_EXPECT_EQ(capture::replay_capture(tmp.path).status, capture::ReplayStatus::MISSING);
    const std::string dir = tmp.path + "/capture-1";
    LLTS_REQUIRE(capture::write_manifest(dir, capture::Manifest{capture::kVersion + 1, 42, 1, 256}));
    LLTS_EXPECT_EQ(capture::replay_capture(dir).status, capture::ReplayStatus::VERSION);
    LLTS_EXPECT_FALSE(capture::write_manifest(dir, capture::Manifest{capture::kVersion, 42, 1, 256}));  // never reused
}

// ------------------------------------------------------------------------------------------
namespace {

struct NodeRun {
    std::string out, dir, capture;
    int status{-1};
};

// `done` (optional) is asked every 5 ms while the node runs; true ends the run, --duration-ms is the
// longest it may take.
NodeRun run_node(const std::string& args, const std::function<bool(sup::NodeControl&)>& done = {}) {
    static unsigned idx = 0;
    char tag[16];
    std::snprintf(tag, sizeof(tag), "%06x", (0x6U << 20U) | ((static_cast<unsigned>(::getpid()) & 0xFFFFU) << 4U) | (idx++ & 15U));
    NodeRun r;
    r.dir = test::run_dir(std::string("node-") + tag);
    test::Leftovers::get().node(tag);
    std::error_code ec;
    fs::remove_all(r.dir, ec);
    const std::string cmd = std::string(LLTS_NODE_PATH) + " supervisor " + args + " --tag " + tag + " --run-dir " + r.dir +
                            " 2>&1";
    FILE* p = ::popen(cmd.c_str(), "r");
    if (p == nullptr) {
        return r;
    }
    std::atomic<bool> over{false};
    std::thread watcher;
    if (done) {
        watcher = std::thread([&] {
            ipc::ShmRegion ctl;
            const std::string name = std::string("/l") + tag + "_ctl";
            for (; !over.load(); std::this_thread::sleep_for(std::chrono::milliseconds(5))) {
                if (!ctl.valid() && !ctl.attach(name.c_str(), sizeof(sup::NodeControl), false)) {
                    continue;
                }
                auto& nc = *reinterpret_cast<sup::NodeControl*>(ctl.header());
                if (nc.magic.load() == sup::kNodeMagic && done(nc)) {
                    nc.shutdown.store(1);
                    return;
                }
            }
        });
    }
    char line[4096];
    while (std::fgets(line, sizeof(line), p) != nullptr) {
        r.out += line;
    }
    r.status = ::pclose(p);
    over.store(true);
    if (watcher.joinable()) {
        watcher.join();
    }
    r.capture = r.dir + "/capture-1";
    return r;
}

long long field(const std::string& out, const char* anchor, const char* key) {
    const std::size_t a = out.find(anchor);
    if (a == std::string::npos) {
        return -1;
    }
    const std::size_t eol = out.find('\n', a);
    const std::string ln = out.substr(a, eol == std::string::npos ? std::string::npos : eol - a);
    const std::string k = std::string(" ") + key + "=";
    const std::size_t p = ln.find(k);
    if (p == std::string::npos) {
        return -1;
    }
    return std::strtoll(ln.c_str() + p + k.size(), nullptr, 0);
}

long long count_of(const std::string& out, const std::string& what) {
    long long n = 0;
    for (std::size_t p = out.find(what); p != std::string::npos; p = out.find(what, p + what.size())) {
        ++n;
    }
    return n;
}

long long jf(const NodeRun& r, const char* key) { return field(r.out, "summary: journal", key); }

void dump_on_failure(const NodeRun& r, bool ok) {
    if (!ok) {
        std::printf("%s\n", r.out.c_str());
    }
}

void cleanup(const NodeRun& r) {
    std::error_code ec;
    fs::remove_all(r.dir, ec);
}

// Applies `damage` to a copy of the capture and returns the replay verdict.
template <class Fn>
capture::ReplayStatus replay_damaged(const NodeRun& r, const char* name, Fn damage) {
    const std::string copy = r.dir + "/damaged-" + name;
    std::error_code ec;
    fs::remove_all(copy, ec);
    fs::copy(r.capture, copy, fs::copy_options::recursive);
    damage(copy);
    const auto rep = capture::replay_capture(copy);
    std::printf("  damaged capture '%s' -> %s (%s)\n", name, capture::to_string(rep.status), rep.detail.c_str());
    fs::remove_all(copy, ec);
    return rep.status;
}

// Keeps the first `keep` records of the newest segment and zeroes the rest.
// Records in one segment file (committed records from the start).
int segment_records(const std::string& path) {
    std::ifstream f(path, std::ios::binary);
    f.seekg(0, std::ios::end);
    const auto len = static_cast<std::size_t>(f.tellg());
    std::size_t pos = sizeof(persistence::SegmentFileHeader);
    int n = 0;
    while (pos + sizeof(persistence::SegmentRecordHeader) <= len) {
        persistence::SegmentRecordHeader h{};
        f.seekg(static_cast<std::streamoff>(pos));
        f.read(reinterpret_cast<char*>(&h), sizeof(h));
        if (h.commit_magic != persistence::kRecordCommitMagic) {
            break;
        }
        ++n;
        pos += (sizeof(h) + h.payload_len + 7U) & ~std::size_t{7};
    }
    return n;
}

// The newest segment that holds a real tail (>= kTailRecords records). A run can end right after
// the WAL rolled to a fresh segment holding only a handful of records; cutting "200 records" of
// that segment would cut nothing. Segments after the chosen one are the part of the lost tail.
constexpr int kTailRecords = 400;
std::string tail_segment(const std::string& dir, std::vector<std::string>* later = nullptr) {
    const auto segs = capture::Journal::list_segments(dir);
    std::size_t i = segs.size() - 1;
    while (i > 0 && segment_records(segs[i].second) < kTailRecords) {
        --i;
    }
    if (later != nullptr) {
        for (std::size_t j = i + 1; j < segs.size(); ++j) {
            later->push_back(segs[j].second);
        }
    }
    return segs[i].second;
}

// Keep the first `keep` records of the tail segment; everything after it is lost.
void truncate_last_segment(const std::string& dir, int keep) {
    std::vector<std::string> later;
    const std::string last = tail_segment(dir, &later);
    for (const auto& l : later) {
        std::filesystem::remove(l);
    }
    std::fstream f(last, std::ios::in | std::ios::out | std::ios::binary);
    f.seekg(0, std::ios::end);
    const auto len = static_cast<std::size_t>(f.tellg());
    std::size_t pos = sizeof(persistence::SegmentFileHeader);
    for (int k = 0; k < keep && pos + sizeof(persistence::SegmentRecordHeader) <= len; ++k) {
        persistence::SegmentRecordHeader h{};
        f.seekg(static_cast<std::streamoff>(pos));
        f.read(reinterpret_cast<char*>(&h), sizeof(h));
        if (h.commit_magic != persistence::kRecordCommitMagic) {
            break;
        }
        pos += (sizeof(h) + h.payload_len + 7U) & ~std::size_t{7};
    }
    const std::vector<char> zeros(len - pos, 0);
    f.seekp(static_cast<std::streamoff>(pos));
    f.write(zeros.data(), static_cast<std::streamsize>(zeros.size()));
}

// Number of records of the tail segment to keep so the cut lands right after an input whose
// next record is a regenerated output (live core lost its tail between input and output). -1 if none.
int keep_before_first_output(const std::string& dir) {
    const std::string last = tail_segment(dir);
    std::ifstream f(last, std::ios::binary);
    f.seekg(0, std::ios::end);
    const auto len = static_cast<std::size_t>(f.tellg());
    std::size_t pos = sizeof(persistence::SegmentFileHeader);
    bool prev_input = false;
    for (int k = 0; pos + sizeof(persistence::SegmentRecordHeader) <= len; ++k) {
        persistence::SegmentRecordHeader h{};
        f.seekg(static_cast<std::streamoff>(pos));
        f.read(reinterpret_cast<char*>(&h), sizeof(h));
        if (h.commit_magic != persistence::kRecordCommitMagic) {
            break;
        }
        const bool out = capture::is_output(static_cast<capture::Kind>(h.kind));
        if (out && prev_input) {
            return k;
        }
        prev_input = !out;
        pos += (sizeof(h) + h.payload_len + 7U) & ~std::size_t{7};
    }
    return -1;
}

void flip_byte(const std::string& path, std::size_t off) {
    std::fstream f(path, std::ios::in | std::ios::out | std::ios::binary);
    f.seekg(static_cast<std::streamoff>(off));
    char c = 0;
    f.get(c);
    f.seekp(static_cast<std::streamoff>(off));
    f.put(static_cast<char>(c ^ 0x10));
}

}  // namespace

LLTS_TEST(NodeCleanRunReplaysDeterministicallyAndRejectsDamage) {
    const NodeRun r = run_node("--duration-ms 1200 --replay");
    const bool ok = r.status == 0 && r.out.find("replay: status=OK") != std::string::npos;
    dump_on_failure(r, ok);
    LLTS_EXPECT_EQ(r.status, 0);
    LLTS_EXPECT_TRUE(ok);
    LLTS_EXPECT_EQ(jf(r, "done"), 1LL);
    LLTS_EXPECT_EQ(jf(r, "durable"), jf(r, "enqueued"));
    LLTS_EXPECT_EQ(jf(r, "fault"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "gap_first"), 0LL);
    const auto rep = capture::replay_capture(r.capture);
    LLTS_EXPECT_EQ(rep.status, capture::ReplayStatus::OK);
    LLTS_EXPECT_TRUE(rep.state_verified);
    LLTS_EXPECT_GT(rep.market_reads, 100U);
    LLTS_EXPECT_GT(rep.orders_verified, 10U);
    LLTS_EXPECT_GT(rep.outputs_verified, rep.orders_verified);
    LLTS_EXPECT_EQ(static_cast<long long>(rep.core_records), jf(r, "enqueued"));
    // Same capture, same verdict and same final state: the replay itself is deterministic.
    const auto again = capture::replay_capture(r.capture);
    LLTS_EXPECT_EQ(std::memcmp(&again.final_state, &rep.final_state, sizeof(rep.final_state)), 0);
    LLTS_EXPECT_EQ(again.outputs_verified, rep.outputs_verified);
    // Compatibility links still name the current capture.
    LLTS_EXPECT_TRUE(fs::exists(r.dir + "/journal/" + "seg_000000.lltsj"));

    const std::string jseg0 = "/journal/seg_000000.lltsj", mseg0 = "/market/seg_000000.lltsj";
    const std::size_t mid = sizeof(persistence::SegmentFileHeader) + 4096 + 40;
    LLTS_EXPECT_EQ(replay_damaged(r, "journal-byte", [&](const std::string& d) { flip_byte(d + jseg0, mid); }),
                   capture::ReplayStatus::CORRUPT);
    LLTS_EXPECT_EQ(replay_damaged(r, "market-byte", [&](const std::string& d) { flip_byte(d + mseg0, mid); }),
                   capture::ReplayStatus::CORRUPT);
    // First segment gone: a hole (later segments remain) or nothing left - never a shorter log.
    const auto seg0_missing = replay_damaged(r, "journal-seg0-missing", [&](const std::string& d) { fs::remove(d + jseg0); });
    LLTS_EXPECT_TRUE(seg0_missing == capture::ReplayStatus::CORRUPT || seg0_missing == capture::ReplayStatus::MISSING);
    LLTS_EXPECT_EQ(replay_damaged(r, "market-missing", [&](const std::string& d) { fs::remove_all(d + "/market"); }),
                   capture::ReplayStatus::MISSING);
    LLTS_EXPECT_EQ(replay_damaged(r, "manifest-missing", [&](const std::string& d) { fs::remove(d + "/manifest"); }),
                   capture::ReplayStatus::MISSING);
    capture::Manifest m{};
    LLTS_REQUIRE(capture::read_manifest(r.capture, m));
    auto rewrite = [&](const std::string& d, capture::Manifest mm) {
        fs::remove(d + "/manifest");
        std::FILE* f = std::fopen((d + "/manifest").c_str(), "w");
        std::fprintf(f, "llts-capture version=%llu capture_id=%llu boot_epoch=%llu ring_frames=%llu\n",
                     static_cast<unsigned long long>(mm.version), static_cast<unsigned long long>(mm.capture_id),
                     static_cast<unsigned long long>(mm.boot_epoch), static_cast<unsigned long long>(mm.ring_frames));
        std::fclose(f);
    };
    LLTS_EXPECT_EQ(replay_damaged(r, "manifest-version",
                                  [&](const std::string& d) { rewrite(d, {m.version + 1, m.capture_id, 1, m.ring_frames}); }),
                   capture::ReplayStatus::VERSION);
    LLTS_EXPECT_EQ(replay_damaged(r, "foreign-capture-id",
                                  [&](const std::string& d) { rewrite(d, {m.version, m.capture_id ^ 1U, 1, m.ring_frames}); }),
                   capture::ReplayStatus::VERSION);
    // Cut the core WAL short at a record boundary (as if the newest segment lost its tail):
    // the prefix verifies, but without CORE_STATE the verdict is never OK.
    LLTS_EXPECT_EQ(replay_damaged(r, "journal-truncated", [&](const std::string& d) { truncate_last_segment(d + "/journal", 200); }),
                   capture::ReplayStatus::INCOMPLETE);
    // Lost tail cut between an input and its output: still a shorter log, never MISMATCH.
    const int keep = keep_before_first_output(r.capture + "/journal");
    LLTS_REQUIRE(keep > 0);
    LLTS_EXPECT_EQ(replay_damaged(r, "journal-cut-before-output",
                                  [&](const std::string& d) { truncate_last_segment(d + "/journal", keep); }),
                   capture::ReplayStatus::INCOMPLETE);
    cleanup(r);
}

LLTS_TEST(NodeStoppedJournaldGoesCancelOnlyFlattensAndRecovers) {
    const NodeRun r = run_node("--duration-ms 2500 --journal-stall-ms 800 --journal-stall-at-ms 300 --replay");
    const bool ok = r.status == 0 && jf(r, "cancel_only_events") >= 1 && jf(r, "recoveries") >= 1 &&
                    r.out.find("replay: status=OK") != std::string::npos;
    dump_on_failure(r, ok);
    LLTS_EXPECT_TRUE(ok);
    LLTS_EXPECT_GE(jf(r, "alerts"), 1LL);  // 50 % alert and / or the CANCEL_ONLY latch (stale journald)
    LLTS_EXPECT_EQ(jf(r, "fault"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "gap_first"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "new_while_locked"), 0LL);
    LLTS_EXPECT_GT(jf(r, "flat_ns"), 0LL);  // cancels completed while journald was stopped
    LLTS_EXPECT_LT(jf(r, "lag_peak"), jf(r, "frames"));
    LLTS_EXPECT_GE(field(r.out, "summary: crashes", "arms"), 2LL);  // re-armed after recovery
    LLTS_EXPECT_EQ(field(r.out, "summary: crashes", "dup_orders"), 0LL);
    LLTS_EXPECT_EQ(field(r.out, "summary: crashes", "hangs"), 0LL);
    cleanup(r);
}

LLTS_TEST(NodeSlowJournaldNeverLosesRecords) {
    // A journald that keeps up with only a fraction of the load: alerts, CANCEL_ONLY and
    // recoveries as needed, but never a gap, and the capture replays completely.
    // The load must hold on any runner. The burst after the lock (intents still queued, cancels,
    // reports) can take 200 records and more, so the 25 % reserve must be well above it: 4096 slots
    // (2048 frames, reserve 512); with 2048 slots a starved runner ran out of it. A slow runner must
    // still pass 75 % and recover: at most 64 records per 5 ms, for 8 s and until it has recovered
    // once. If the host is so busy that the node makes less than that, journald gets slower still, until
    // the lock.
    uint64_t armed_ns = 0, slower_ns = 0;
    const auto recovered = [&](sup::NodeControl& nc) {
        const uint64_t now = sup::xproc_now_ns();
        if (armed_ns == 0) {
            armed_ns = slower_ns = nc.arm_count.load() != 0 ? now : 0;
            return false;
        }
        if (nc.journal_lock_events.load() != 0) {
            nc.journal_delay_us.store(5'000);
        } else if (now - slower_ns > 4'000'000'000ULL) {
            slower_ns = now;
            nc.journal_delay_us.store(nc.journal_delay_us.load() * 2U);
        }
        return now - armed_ns > 8'000'000'000ULL && nc.journal_recoveries.load() != 0;
    };
    const NodeRun r = run_node("--duration-ms 120000 --jtp-slots 4096 --journal-delay-us 5000 --replay", recovered);
    const bool ok = r.status == 0 && jf(r, "gap_first") == 0 && jf(r, "recoveries") >= 1 &&
                    r.out.find("replay: status=OK") != std::string::npos;
    dump_on_failure(r, ok);
    LLTS_EXPECT_TRUE(ok);
    LLTS_EXPECT_GE(jf(r, "alerts"), 1LL);
    LLTS_EXPECT_GE(jf(r, "cancel_only_events"), 1LL);  // sustained overload: flatten, drain, re-arm
    LLTS_EXPECT_GE(jf(r, "recoveries"), 1LL);
    LLTS_EXPECT_EQ(jf(r, "fault"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "new_while_locked"), 0LL);
    LLTS_EXPECT_LT(jf(r, "lag_peak"), jf(r, "frames"));
    LLTS_EXPECT_EQ(jf(r, "durable"), jf(r, "enqueued"));
    LLTS_EXPECT_EQ(field(r.out, "summary: crashes", "dup_orders"), 0LL);
    cleanup(r);
}

LLTS_TEST(NodeHungJournaldIsRestartedAndResumesWithoutHoles) {
    // The watchdog declares journald hung 2 s after it stops, so 4 s of run time left only 1.7 s to
    // restart it, drain the backlog, reconcile, go flat and re-arm: too short on a slow sanitizer
    // runner.
    const NodeRun r = run_node("--duration-ms 10000 --journal-stall-ms 3000 --journal-stall-at-ms 300 --replay");
    const bool ok = r.status == 0 && field(r.out, "summary: crashes", "hangs") >= 1 && jf(r, "recoveries") >= 1 &&
                    r.out.find("replay: status=OK") != std::string::npos;
    dump_on_failure(r, ok);
    LLTS_EXPECT_TRUE(ok);
    LLTS_EXPECT_GE(jf(r, "cancel_only_events"), 1LL);
    LLTS_EXPECT_GE(jf(r, "recoveries"), 1LL);
    LLTS_EXPECT_EQ(jf(r, "fault"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "gap_first"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "durable"), jf(r, "enqueued"));
    cleanup(r);
}

LLTS_TEST(NodeExhaustedReserveIsAnExplicitGapAndStaysFlat) {
    // 512-frame ring, journald stopped and a control storm: the reserve runs out.
    const NodeRun r = run_node("--duration-ms 2000 --jtp-slots 1024 --journal-stall-ms 600 --journal-stall-at-ms 300 "
                               "--journal-flood 600 --replay");
    const bool ok = r.status == 0 && jf(r, "fault") == 1 && jf(r, "gap_first") > 0 &&
                    r.out.find("replay: status=GAP") != std::string::npos;
    dump_on_failure(r, ok);
    LLTS_EXPECT_TRUE(ok);
    LLTS_EXPECT_GT(jf(r, "gap_count"), 0LL);
    LLTS_EXPECT_NE(jf(r, "trading"), 1LL);       // a gap never re-arms in-process (1 = ARMED)
    LLTS_EXPECT_EQ(jf(r, "new_while_locked"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "core_live"), 0LL);     // cancels and reports kept flowing
    LLTS_EXPECT_EQ(jf(r, "venue_live"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "durable"), jf(r, "enqueued"));  // everything before the marker is durable
    const auto rep = capture::replay_capture(r.capture);
    LLTS_EXPECT_EQ(rep.status, capture::ReplayStatus::GAP);
    LLTS_EXPECT_EQ(static_cast<long long>(rep.gap_first), jf(r, "gap_first"));
    LLTS_EXPECT_EQ(rep.verified_through + 1, rep.gap_first);
    const int rc = std::system((std::string(LLTS_NODE_PATH) + " replay " + r.capture + " > /dev/null").c_str());
    LLTS_EXPECT_EQ(WEXITSTATUS(rc), 3);  // GAP is never reported as success
    cleanup(r);
}

LLTS_TEST(NodeKillNineChaosReplaysAcrossCoreAndMdRestarts) {
    // strategy0, core, md-gw, ord-gw1, journald killed in turn (1.5 s apart).
    const NodeRun r = run_node("--duration-ms 8500 --chaos --replay");
    const long long crashes = field(r.out, "summary: crashes", "crashes");
    // The five injected kills, plus one per watchdog hang-kill: a starved sanitizer runner can keep
    // a strategy from its 250 ms heartbeat. Nothing died in any other way (exit, SIGABRT, SIGSEGV).
    const bool crashes_ok = count_of(r.out, "CHAOS: kill -9 ") == 5 &&
                            crashes == 5 + field(r.out, "summary: crashes", "hangs") &&
                            count_of(r.out, " CRASH ") == crashes && count_of(r.out, ", signal 9) -> ") == crashes;
    const bool ok = r.status == 0 && crashes_ok && r.out.find("replay: status=OK") != std::string::npos;
    dump_on_failure(r, ok);
    LLTS_EXPECT_TRUE(crashes_ok);
    LLTS_EXPECT_TRUE(ok);
    LLTS_EXPECT_EQ(field(r.out, "summary: crashes", "dup_orders"), 0LL);
    LLTS_EXPECT_EQ(jf(r, "gap_first"), 0LL);
    const auto rep = capture::replay_capture(r.capture);
    LLTS_EXPECT_EQ(rep.status, capture::ReplayStatus::OK);
    LLTS_EXPECT_EQ(rep.core_starts, 2U);     // replacement core restored from WAL + ring
    LLTS_EXPECT_EQ(rep.md_generations, 2U);  // restarted md-gw recorded as a new generation
    LLTS_EXPECT_TRUE(rep.state_verified);
    cleanup(r);
}

LLTS_TEST_MAIN()
