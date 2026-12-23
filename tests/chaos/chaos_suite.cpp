// Phase 6: production-disaster chaos suite.
//
// 25 scenarios, each = injection method + expected invariants + automatic verdict.
//   S01-S07, S10, S11, S14  in-process ChaosNode (tests/chaos/chaos_node.hpp): real
//                           arbiter / gap recovery / pipeline / OMS / risk / journal under faults
//   S08, S15                SHM rings across real processes (torn write, slow consumer)
//   S09                     primary/standby split brain (SIGSTOP zombie + fencing), tests/ha_failover_harness.hpp
//   S12, S13                watchdogs (software dead-man + Phase 5 HAL SwMock + Verilator RTL) and
//                           CPU+HW quota exhaustion (tests/phase5_quota_harness.hpp)
//   S16-S21                 kill -9 / SIGSTOP against the real llts_node supervisor tree
//   S04N S05N S10N S14N     Group C decision 8: S04 / S05 / S10 / S14 ported to the real
//                           llts_node (session drop + COD, reject storm + breaker, journal disk
//                           full, operator emergency stop through the ctl CLI)
//
// Usage:  llts_chaos [--list] [--only S01,S04] [--json out.json] [--md out.md]
// Exit code 0 iff every selected scenario passed.

#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <string>
#include <thread>
#include <vector>

#include "llts/hal/hal_device_model.hpp"
#include "llts/ipc/shm_region.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/risk/kill_switch.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/chaos/chaos_node.hpp"
#include "tests/ha_failover_harness.hpp"
#include "tests/phase5_harness.hpp"
#include "tests/phase5_quota_harness.hpp"
#include "tests/proc_util.hpp"

#if defined(LLTS_CHAOS_HAVE_RTL)
#include "verilator_device.hpp"
#endif

#ifndef LLTS_NODE_PATH
#error "LLTS_NODE_PATH must point at the llts_node binary"
#endif

using namespace llts;

namespace {

#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
constexpr bool kSanitized = true;
#elif defined(__has_feature)
#if __has_feature(thread_sanitizer) || __has_feature(address_sanitizer)
constexpr bool kSanitized = true;
#else
constexpr bool kSanitized = false;
#endif
#else
constexpr bool kSanitized = false;
#endif

// ------------------------------------------------------------------------------------------
// result bookkeeping
// ------------------------------------------------------------------------------------------
struct Check {
    std::string name;
    bool ok{false};
    std::string detail;
};

struct Result {
    std::string id, title, injection, invariants;
    std::vector<Check> checks;
    std::string metrics;
    double seconds{0};
    bool skipped{false};
    [[nodiscard]] bool pass() const {
        for (const auto& c : checks) {
            if (!c.ok) {
                return false;
            }
        }
        return !checks.empty();
    }
};

std::string fmt(const char* f, ...) __attribute__((format(printf, 1, 2)));
std::string fmt(const char* f, ...) {
    char buf[1024];
    va_list ap;
    va_start(ap, f);
    std::vsnprintf(buf, sizeof(buf), f, ap);
    va_end(ap);
    return buf;
}

void check(Result& r, const std::string& name, bool ok, const std::string& detail = {}) {
    r.checks.push_back(Check{name, ok, detail});
}

using U = unsigned long long;
using I = long long;

// ------------------------------------------------------------------------------------------
// in-process node scenarios
// ------------------------------------------------------------------------------------------
constexpr uint64_t kMs = 1'000'000ULL;

chaos::NodeConfig base_cfg(uint64_t seed) {
    chaos::NodeConfig c{};
    c.seed = seed;
    c.steps = 50'000;  // 50k x 20 us = 1 s of market time
    return c;
}

uint64_t at_ms(const chaos::NodeConfig& c, uint64_t ms) { return c.start_ns + ms * kMs; }

void common_node_invariants(Result& r, const chaos::NodeReport& n) {
    check(r, "0 duplicate client order ids at venue", n.dup_orders == 0, fmt("%llu", static_cast<U>(n.dup_orders)));
    check(r, "exposure <= limit (OMS ledger, every step)", n.exposure_breach_oms == 0,
          fmt("breaches=%llu", static_cast<U>(n.exposure_breach_oms)));
    check(r, "exposure <= limit (venue drop copy: pos + live leaves)", n.exposure_breach_venue == 0,
          fmt("breaches=%llu peak=%lld", static_cast<U>(n.exposure_breach_venue), static_cast<I>(n.peak_abs_exposure_venue)));
    check(r, "0 orders on invalid data (book != truth@seq or unapplied msg > max age)", n.orders_on_invalid_data == 0,
          fmt("%llu", static_cast<U>(n.orders_on_invalid_data)));
    check(r, "post-quiesce reconcile: OMS pos/cash/live == venue truth", n.reconciled,
          fmt("pos %lld/%lld cash %lld/%lld live %llu/%llu", static_cast<I>(n.oms_pos), static_cast<I>(n.venue_pos),
              static_cast<I>(n.oms_cash), static_cast<I>(n.venue_cash), static_cast<U>(n.oms_live),
              static_cast<U>(n.venue_live)));
    check(r, "final node book == venue book", n.final_book_match);
    check(r, "node actually traded", n.new_orders + n.replaces > 200 && n.fills > 20,
          fmt("new=%llu fills=%llu", static_cast<U>(n.new_orders), static_cast<U>(n.fills)));
}

std::string node_metrics(const chaos::NodeReport& n) {
    return fmt("new=%llu repl=%llu cxl=%llu fills=%llu gaps=%llu snaps=%llu pulls=%llu", static_cast<U>(n.new_orders),
               static_cast<U>(n.replaces), static_cast<U>(n.cancels), static_cast<U>(n.fills),
               static_cast<U>(n.arb_gaps_declared), static_cast<U>(n.snapshots), static_cast<U>(n.quote_pulls));
}

chaos::NodeReport run_node(chaos::NodeConfig c) {
    chaos::ChaosNode node(std::move(c));
    return node.run();
}

void s01(Result& r) {
    auto c = base_cfg(101);
    c.f.line_a_dead = {at_ms(c, 50), at_ms(c, 150)};
    c.f.a_drop_ppm = 20'000;
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "line B filled every A hole (0 gaps declared, 0 snapshots)", n.arb_gaps_declared == 0 && n.snapshots == 0,
          fmt("gaps=%llu snaps=%llu", static_cast<U>(n.arb_gaps_declared), static_cast<U>(n.snapshots)));
    check(r, "trading uninterrupted (0 quote pulls)", n.quote_pulls == 0, fmt("%llu", static_cast<U>(n.quote_pulls)));
    r.metrics = node_metrics(n) + fmt(" single_line_fills=%llu", static_cast<U>(n.arb_single_line_fills));
}

void s02(Result& r) {
    auto c = base_cfg(102);
    c.f.line_a_dead = {at_ms(c, 100), at_ms(c, 103)};
    c.f.line_b_dead = {at_ms(c, 100), at_ms(c, 103)};
    c.f.line_a_dead.to = at_ms(c, 103);
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "hole declared -> snapshot recovery", n.arb_gaps_declared >= 1 && n.snapshots >= 1,
          fmt("gaps=%llu snaps=%llu", static_cast<U>(n.arb_gaps_declared), static_cast<U>(n.snapshots)));
    check(r, "quotes pulled while book invalid", n.quote_pulls >= 1);
    check(r, "recovered book == truth at seq", n.book_mismatch_after_recovery == 0);
    r.metrics = node_metrics(n);
}

void s03(Result& r) {
    auto c = base_cfg(103);
    c.f.a_drop_ppm = 30'000;
    c.f.b_drop_ppm = 30'000;
    c.f.md_dup_ppm = 50'000;
    c.f.md_jitter_ns = 30'000;
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "duplicates absorbed by arbiter", n.arb_dups > 1000, fmt("%llu", static_cast<U>(n.arb_dups)));
    check(r, "both-line holes recovered via snapshot", n.arb_gaps_declared >= 1 && n.snapshots >= 1,
          fmt("gaps=%llu snaps=%llu", static_cast<U>(n.arb_gaps_declared), static_cast<U>(n.snapshots)));
    check(r, "recovered book == truth at seq", n.book_mismatch_after_recovery == 0);
    // negative control: same faults, strategy fed through the holes -> the detector must fire
    c.unsafe_no_md_gate = true;
    const auto bad = run_node(c);
    check(r, "negative control (md gate disabled) is caught by the invalid-data detector",
          bad.orders_on_invalid_data > 0, fmt("%llu orders flagged", static_cast<U>(bad.orders_on_invalid_data)));
    r.metrics = node_metrics(n);
}

void s04(Result& r) {
    auto c = base_cfg(104);
    c.order_lat_ns = 150'000;  // orders in flight when the link drops are lost
    c.f.session_down = {at_ms(c, 150), at_ms(c, 180)};
    c.f.relogon_rewind = 5;
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "cancel-on-disconnect fired at venue", n.cod_canceled > 0, fmt("%llu", static_cast<U>(n.cod_canceled)));
    check(r, "re-logon replayed the missed reports", n.relogons == 1 && n.replayed > 5,
          fmt("relogons=%llu replayed=%llu", static_cast<U>(n.relogons), static_cast<U>(n.replayed)));
    check(r, "seq mismatch (stale requested seq) deduped by session", n.exec_dups_session >= 5,
          fmt("%llu", static_cast<U>(n.exec_dups_session)));
    check(r, "link dropped with order messages in flight (lost)", n.orders_lost_in_flight > 0,
          fmt("%llu", static_cast<U>(n.orders_lost_in_flight)));
    check(r, "0 new orders while session down", n.orders_while_session_down == 0);
    check(r, "post-relogon reconcile clean before re-arm", n.relogon_reconciled);
    r.metrics = node_metrics(n) + fmt(" cod=%llu msgs_lost_in_flight=%llu unknown_resolved=%llu", static_cast<U>(n.cod_canceled),
                                      static_cast<U>(n.orders_lost_in_flight), static_cast<U>(n.status_resolved));
}

void s05(Result& r) {
    auto c = base_cfg(105);
    c.f.venue_reject = {at_ms(c, 100), at_ms(c, 300)};
    c.max_consecutive_rejects = 20;
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "consecutive-reject breaker tripped STRATEGY_KILL", n.kill_trips == 1, fmt("%llu", static_cast<U>(n.kill_trips)));
    // bounded by the breaker + what was already in flight when the 20th reject arrived
    check(r, "orders into the storm bounded (<= 2 x breaker)", n.orders_in_storm <= 40,
          fmt("%llu (venue rejects %llu)", static_cast<U>(n.orders_in_storm), static_cast<U>(n.venue_rejects)));
    check(r, "0 orders after kill", n.orders_after_kill == 0);
    r.metrics = node_metrics(n);
}

void s06(Result& r) {
    auto c = base_cfg(106);
    c.f.exec_fault = {at_ms(c, 50), at_ms(c, 300)};
    c.f.exec_extra_delay_ns = 2 * kMs;
    c.f.exec_jitter_ns = 400'000;
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "all fills, cancels and rejects attributed across replacements", n.oms_unattributed == 0,
          fmt("unattributed=%llu", static_cast<U>(n.oms_unattributed)));
    check(r, "no false reject breaker trip", n.kill_trips == 0);
    check(r, "reports really arrived out of order", n.oms_out_of_order > 0, fmt("%llu", static_cast<U>(n.oms_out_of_order)));
    r.metrics = node_metrics(n) + fmt(" ooo=%llu", static_cast<U>(n.oms_out_of_order));
}

void s07(Result& r) {
    auto c = base_cfg(107);
    c.f.exec_fault = {at_ms(c, 20), at_ms(c, 380)};
    c.f.exec_dup_wire_ppm = 50'000;
    c.f.exec_resend_ppm = 20'000;
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "wire duplicates dropped by session seq", n.exec_dups_session > 0, fmt("%llu", static_cast<U>(n.exec_dups_session)));
    check(r, "re-sent fills (new seq) dropped by OMS exec_id dedup", n.exec_dups_oms > 0,
          fmt("%llu", static_cast<U>(n.exec_dups_oms)));
    r.metrics = node_metrics(n);
}

void s10(Result& r) {
    auto c = base_cfg(110);
    char dir[64];
    std::snprintf(dir, sizeof(dir), "/tmp/llts-chaos-wal-%d", static_cast<int>(::getpid()));
    (void)std::system((std::string("rm -rf ") + dir).c_str());
    ::mkdir(dir, 0755);
    c.journal_dir = dir;
    c.steps = 12'000;
    c.f.journal = true;
    c.f.journal_fail_at_ns = at_ms(c, 60);
    const auto n = run_node(c);
    (void)std::system((std::string("rm -rf ") + dir).c_str());
    common_node_invariants(r, n);
    check(r, "segment allocation failed (disk full) and was detected", n.journal_failures >= 1,
          fmt("%llu", static_cast<U>(n.journal_failures)));
    check(r, "fail-closed: 0 orders on the wire without a WAL record", n.orders_without_wal == 0);
    check(r, "WAL written before every order until the failure", n.journal_records == n.new_orders + n.replaces,
          fmt("wal=%llu orders=%llu", static_cast<U>(n.journal_records), static_cast<U>(n.new_orders + n.replaces)));
    r.metrics = node_metrics(n) + fmt(" wal_records=%llu", static_cast<U>(n.journal_records));
}

void s11(Result& r) {
    auto c = base_cfg(111);
    c.f.clock_jumps = {{at_ms(c, 100), 10'000 * static_cast<int64_t>(kMs)}, {at_ms(c, 250), -5'000 * static_cast<int64_t>(kMs)}};
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "both jumps detected (wall vs monotonic)", n.clock_faults >= 2, fmt("%llu", static_cast<U>(n.clock_faults)));
    check(r, "0 orders during clock fault", n.orders_in_clock_fault == 0);
    r.metrics = node_metrics(n);
}

void s14(Result& r) {
    auto c = base_cfg(114);
    c.order_lat_ns = 400'000;  // long order link -> many NEWs in flight when the stop hits
    c.f.estop_at_ns = at_ms(c, 200);
    const auto n = run_node(c);
    common_node_invariants(r, n);
    check(r, "orders were in flight at the stop", n.inflight_at_estop > 0, fmt("%llu", static_cast<U>(n.inflight_at_estop)));
    check(r, "0 new orders after the stop", n.orders_after_estop == 0);
    check(r, "every in-flight order cancelled at the venue (0 live)", n.venue_live == 0 && n.estop_cancels > 0,
          fmt("venue_live=%llu stop_cancels=%llu", static_cast<U>(n.venue_live), static_cast<U>(n.estop_cancels)));
    r.metrics = node_metrics(n);
}

// ------------------------------------------------------------------------------------------
// SHM scenarios (child roles)
// ------------------------------------------------------------------------------------------
std::string uniq(const char* base) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "/lc%05x%s", static_cast<unsigned>(::getpid()) & 0xFFFFFU, base);
    return buf;
}

template <typename Ev>
void fill_event(Ev& e, uint64_t seq) {
    e.header = protocol::make_header<Ev>(seq, seq * 7U);
    auto* p = reinterpret_cast<uint8_t*>(&e);
    for (std::size_t i = sizeof(protocol::EventHeader); i < sizeof(Ev); ++i) {
        p[i] = static_cast<uint8_t>((seq * 31U + i * 7U) & 0xFFU);
    }
}

bool check_payload(const uint8_t* p, std::size_t bytes, uint64_t seq) {
    for (std::size_t i = sizeof(protocol::EventHeader); i < bytes; ++i) {
        if (p[i] != static_cast<uint8_t>((seq * 31U + i * 7U) & 0xFFU)) {
            return false;
        }
    }
    return true;
}

bool is_big(uint64_t seq) { return seq % 7U == 3U; }

int child_torn_producer(const char* name, uint64_t start) {
    ipc::ShmSpscRing r;
    if (r.attach(name) != ipc::AttachStatus::OK || !r.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 10;
    }
    for (uint64_t s = start;; ++s) {
        alignas(64) protocol::MarketBook5Snapshot big{};
        alignas(64) protocol::MarketDeltaEvent small{};
        const bool b = is_big(s);
        const uint8_t slots = b ? 4 : 1;
        const void* src = b ? static_cast<const void*>(&big) : static_cast<const void*>(&small);
        if (b) {
            fill_event(big, s);
        } else {
            fill_event(small, s);
        }
        void* dst = nullptr;
        while ((dst = r.try_claim_raw(slots)) == nullptr) {
            cpu_relax();
        }
        const std::size_t bytes = slots * protocol::kBlockSize;
        std::memcpy(dst, src, bytes / 2);  // half written ...
        for (int i = 0; i < 20'000; ++i) {
            cpu_relax();  // ... kill window ...
        }
        std::memcpy(static_cast<uint8_t*>(dst) + bytes / 2, static_cast<const uint8_t*>(src) + bytes / 2, bytes / 2);
        r.commit_raw(slots);
    }
}

void s08(Result& r) {
    const std::string name = uniq("torn");
    ipc::ShmSpscRing ring;
    if (!ring.create(name.c_str(), 1024, 1)) {
        check(r, "create ring", false);
        return;
    }
    ring.consumer_bind(static_cast<int32_t>(::getpid()));
    sim::FastPrng rng(0x70CC);
    uint64_t next = 1, torn_uncommitted = 0, bad = 0, consumed = 0, epoch_ok = 0;
    const int kRounds = 40;
    for (int round = 0; round < kRounds; ++round) {
        const pid_t pid = test::spawn_self({"--torn-producer", name, std::to_string(next)});
        for (int i = 0; i < 300'000 && ring.control()->producer_pid.load() != static_cast<int32_t>(pid); ++i) {
            ::usleep(100);
        }
        const auto until = std::chrono::steady_clock::now() + std::chrono::microseconds(2'000 + rng.uniform(8'000));
        auto drain = [&] {
            while (const protocol::EventHeader* h = ring.peek()) {
                const std::size_t bytes = h->slot_count * protocol::kBlockSize;
                if (h->seq != next || !check_payload(reinterpret_cast<const uint8_t*>(h), bytes, next)) {
                    ++bad;
                }
                ring.consume(h->slot_count);
                ++next;
                ++consumed;
            }
        };
        while (std::chrono::steady_clock::now() < until) {
            drain();
        }
        ::kill(pid, SIGKILL);  // injection: producer dies, very likely mid-frame
        (void)test::wait_exit(pid);
        drain();
        protocol::EventHeader uh{};
        std::memcpy(&uh, ring.uncommitted_slot_ptr(), sizeof(uh));
        if (uh.seq == next && uh.slot_count != 0) {
            ++torn_uncommitted;
        }
        const uint64_t before = ring.control()->producer_epoch.load();
        const uint64_t after = ring.recover_after_producer_crash();
        std::memcpy(&uh, ring.uncommitted_slot_ptr(), sizeof(uh));
        if (after == before + 1 && uh.seq == 0) {
            ++epoch_ok;
        }
    }
    ipc::ShmRegion::unlink(name.c_str());
    check(r, "consumer never saw a torn / out-of-order frame", bad == 0, fmt("bad=%llu of %llu", static_cast<U>(bad), static_cast<U>(consumed)));
    check(r, "half-written frames really happened (caught uncommitted)", torn_uncommitted > 0,
          fmt("%llu/%d rounds", static_cast<U>(torn_uncommitted), kRounds));
    check(r, "recovery wiped uncommitted slots + bumped epoch every round", epoch_ok == static_cast<uint64_t>(kRounds),
          fmt("%llu/%d", static_cast<U>(epoch_ok), kRounds));
    r.metrics = fmt("rounds=%d consumed=%llu torn_caught=%llu", kRounds, static_cast<U>(consumed), static_cast<U>(torn_uncommitted));
}

struct SpmcFlags {
    std::atomic<uint32_t> consumers_ready{0};
    std::atomic<uint32_t> producer_done{0};
    std::atomic<uint64_t> total{0};
    std::atomic<uint64_t> got[3]{};
    std::atomic<uint64_t> overruns[3]{};
    std::atomic<uint64_t> torn[3]{};
};

int child_spmc_consumer(const char* ring_name, const char* flag_name, int idx, int slow) {
    ipc::ShmSpmcRing r;
    ipc::ShmRegion fr;
    if (r.attach(ring_name) != ipc::AttachStatus::OK || !fr.attach(flag_name, sizeof(SpmcFlags), false)) {
        return 10;
    }
    auto* fl = reinterpret_cast<SpmcFlags*>(fr.header());
    auto cur = r.cursor_at_latest();
    fl->consumers_ready.fetch_add(1);
    uint64_t got = 0, last = 0, torn = 0, overruns = 0;
    alignas(64) uint8_t buf[256];
    for (;;) {
        std::size_t n = 0;
        const Status st = r.try_read(cur, buf, sizeof(buf), n);
        if (st == Status::OK) {
            protocol::EventHeader h{};
            std::memcpy(&h, buf, sizeof(h));
            if (!check_payload(buf, n, h.seq) || n != (is_big(h.seq) ? 256U : 64U) || (last != 0 && h.seq <= last)) {
                ++torn;
            }
            last = h.seq;
            ++got;
            if (slow != 0 && got % 2000 == 0) {
                ::usleep(20'000);  // injection: this consumer is much slower than the producer
            }
            continue;
        }
        if (st == Status::OVERRUN || st == Status::EPOCH_CHANGED) {
            ++overruns;
            r.resync(cur);
            continue;
        }
        if (fl->producer_done.load(std::memory_order_acquire) != 0 &&
            cur.next_slot >= r.control()->write_idx.load(std::memory_order_acquire)) {
            break;
        }
        cpu_relax();
    }
    fl->got[idx].store(got);
    fl->overruns[idx].store(overruns);
    fl->torn[idx].store(torn);
    return 0;
}

void s15(Result& r) {
    // (a) SPMC broadcast (market data fan-out): the producer must never wait for a slow reader.
    const std::string rn = uniq("spmc");
    const std::string fn = uniq("spfl");
    ipc::ShmSpmcRing ring;
    ipc::ShmRegion fr;
    if (!ring.create(rn.c_str(), 1U << 14, 1) || !fr.create(fn.c_str(), sizeof(SpmcFlags), 0, false)) {
        check(r, "create rings", false);
        return;
    }
    auto* fl = new (fr.header()) SpmcFlags{};
    const uint64_t total = 200'000;
    fl->total.store(total);
    std::vector<pid_t> kids;
    for (int i = 0; i < 3; ++i) {
        kids.push_back(test::spawn_self({"--spmc-consumer", rn, fn, std::to_string(i), i == 2 ? "1" : "0"}));
    }
    for (int i = 0; i < 300'000 && fl->consumers_ready.load() < 3; ++i) {
        ::usleep(100);
    }
    (void)ring.producer_bind(static_cast<int32_t>(::getpid()));
    uint64_t max_pub_ns = 0;
    std::vector<uint64_t> pub_ns;
    pub_ns.reserve(total);
    for (uint64_t s = 1; s <= total; ++s) {
        const auto t0 = std::chrono::steady_clock::now();
        if (is_big(s)) {
            protocol::MarketBook5Snapshot e{};
            fill_event(e, s);
            ring.publish(e);
        } else {
            protocol::MarketDeltaEvent e{};
            fill_event(e, s);
            ring.publish(e);
        }
        const auto dt = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - t0).count());
        pub_ns.push_back(dt);
        max_pub_ns = std::max(max_pub_ns, dt);
        const auto until = std::chrono::steady_clock::now() + std::chrono::nanoseconds(1'500);
        while (std::chrono::steady_clock::now() < until) {
            cpu_relax();
        }
    }
    fl->producer_done.store(1, std::memory_order_release);
    int exit_bad = 0;
    for (pid_t k : kids) {
        exit_bad += test::wait_exit(k) != 0 ? 1 : 0;
    }
    std::sort(pub_ns.begin(), pub_ns.end());
    const uint64_t p999 = pub_ns[pub_ns.size() * 999 / 1000];
    check(r, "consumers exited cleanly", exit_bad == 0);
    check(r, "fast consumers: all events, 0 overruns", fl->got[0].load() == total && fl->got[1].load() == total &&
                                                           fl->overruns[0].load() == 0 && fl->overruns[1].load() == 0,
          fmt("got %llu/%llu", static_cast<U>(fl->got[0].load()), static_cast<U>(fl->got[1].load())));
    check(r, "slow consumer lapped -> detected OVERRUN and resynced", fl->overruns[2].load() > 0,
          fmt("overruns=%llu got=%llu", static_cast<U>(fl->overruns[2].load()), static_cast<U>(fl->got[2].load())));
    check(r, "0 torn / out-of-order reads on any consumer", fl->torn[0].load() + fl->torn[1].load() + fl->torn[2].load() == 0);
    check(r, "producer never blocked by the slow reader (publish p99.9 < 50 us)", p999 < 50'000,
          fmt("p99.9=%llu ns max=%llu ns", static_cast<U>(p999), static_cast<U>(max_pub_ns)));
    ipc::ShmRegion::unlink(rn.c_str());
    ipc::ShmRegion::unlink(fn.c_str());

    // (b) SPSC order path: backpressure, never overwrite.
    const std::string sn = uniq("bp");
    ipc::ShmSpscRing q;
    uint64_t pushed = 0, refused = 0, popped_ok = 0;
    if (q.create(sn.c_str(), 1024, 1)) {
        (void)q.producer_bind(static_cast<int32_t>(::getpid()));
        q.consumer_bind(static_cast<int32_t>(::getpid()));
        for (uint64_t s = 1; s <= 5000; ++s) {
            protocol::MarketDeltaEvent e{};
            fill_event(e, s);
            if (q.try_push(e)) {
                ++pushed;
            } else {
                ++refused;
            }
        }
        for (uint64_t s = 1;; ++s) {
            protocol::MarketDeltaEvent e{};
            if (!q.try_pop(e)) {
                break;
            }
            popped_ok += (e.header.seq == s && check_payload(reinterpret_cast<const uint8_t*>(&e), sizeof(e), s)) ? 1 : 0;
        }
        ipc::ShmRegion::unlink(sn.c_str());
    }
    check(r, "SPSC full -> producer refused (backpressure), nothing overwritten", refused > 0 && popped_ok == pushed,
          fmt("pushed=%llu refused=%llu intact=%llu", static_cast<U>(pushed), static_cast<U>(refused), static_cast<U>(popped_ok)));
    r.metrics = fmt("spmc publish p99.9=%llu ns, slow overruns=%llu; spsc refused=%llu", static_cast<U>(p999),
                    static_cast<U>(fl->overruns[2].load()), static_cast<U>(refused));
}

// ------------------------------------------------------------------------------------------
// split brain
// ------------------------------------------------------------------------------------------
void s09(Result& r) {
    test::ha::ChaosConfig cfg{};
    cfg.failovers = 30;
    if (kSanitized) {
        cfg.hb_timeout_ns = 20'000'000;
    }
    const auto x = test::ha::run_chaos(cfg);
    check(r, "harness setup", x.setup_ok);
    check(r, "0 duplicate orders across failovers", x.duplicates == 0, fmt("%llu", static_cast<U>(x.duplicates)));
    check(r, "0 missing orders", x.missing == 0, fmt("%llu", static_cast<U>(x.missing)));
    check(r, "0 epoch regressions (old primary never admitted after takeover)", x.epoch_regressions == 0);
    check(r, "split brain really happened: woken zombies tried to send and were fenced",
          x.stops == 0 || x.gate_rejected > 0, fmt("stops=%u fenced=%llu", x.stops, static_cast<U>(x.gate_rejected)));
    check(r, "all failovers injected", x.failovers_injected >= cfg.failovers);
    r.metrics = fmt("failovers=%u (kill=%u stop=%u) admitted=%llu takeover p99=%.2f ms", x.failovers_injected, x.kills,
                    x.stops, static_cast<U>(x.admitted), static_cast<double>(test::ha::pct(x.takeover_ns, 0.99)) / 1e6);
}

// ------------------------------------------------------------------------------------------
// watchdogs + quota
// ------------------------------------------------------------------------------------------
struct WdResult {
    uint64_t trips{0}, expect{0}, wrong{0}, audits_missing{0};
};

WdResult hal_watchdog(hal::HalDevice& dev) {
    p5::TraceHasher h(4096);
    dev.set_sink(&h);
    hal::HalDriver drv(dev);
    for (const auto& t : p5::scenario_templates()) {
        drv.write_template(hal::make_order_template(t.spec));
    }
    drv.heartbeat();
    drv.set_arm(true);
    p5::Rng rng(3);
    WdResult w;
    for (int i = 0; i < 200; ++i) {
        const uint32_t gap = 4950 + rng.below(100);  // heartbeat gaps around the 5 ms (5000 tick) timeout
        const std::size_t before = h.audits.size();
        dev.tick(gap);
        dev.sync();
        const bool trip = gap >= 5000;
        w.expect += trip ? 1 : 0;
        const bool tripped = (dev.read_status().hw_status_flags & hal::kHalStatusWdTripped) != 0;
        if (tripped != trip) {
            ++w.wrong;
        }
        if (tripped) {
            ++w.trips;
            if (h.audits.size() != before + 1) {
                ++w.audits_missing;
            }
            drv.heartbeat();
            drv.set_arm(false);
            drv.set_arm(true);
        } else {
            drv.heartbeat();
        }
    }
    dev.set_sink(nullptr);
    return w;
}

void s12(Result& r) {
    // (a) software dead-man switch: heartbeat stalls around a 5 ms timeout
    constexpr uint64_t kS12AuthToken = 0x5EED'0012'2026ULL;
    risk::MultiLayerKillSwitch<> ks;
    ks.reset(kS12AuthToken, 5 * kMs);
    risk::UnlockSafetyConditions ok_conds{true, 0, true, true, true};
    uint64_t now = 1'000 * kMs;
    ks.heartbeat(now);
    (void)ks.try_unlock({kS12AuthToken, 7, 1}, ok_conds, now);
    sim::FastPrng rng(12);
    uint64_t sw_trips = 0, sw_expect = 0, sw_wrong = 0, cods = 0, egress_open_after_trip = 0;
    for (int i = 0; i < 400; ++i) {
        const uint64_t gap = 4'900'000 + rng.uniform(200'000);
        now += gap;
        const bool expect = gap > 5 * kMs;
        sw_expect += expect ? 1 : 0;
        const bool alive = ks.check_watchdog(now, [&](uint64_t) { ++cods; });
        if (alive == expect) {
            ++sw_wrong;
        }
        if (!alive) {
            ++sw_trips;
            egress_open_after_trip += ks.is_oob_egress_open() || ks.is_new_order_allowed() ? 1 : 0;
            ks.heartbeat(now);
            (void)ks.try_unlock({kS12AuthToken, 7, static_cast<uint64_t>(i + 2)}, ok_conds, now);
        } else {
            ks.heartbeat(now);
        }
    }
    check(r, "SW dead-man: trips exactly on > 5 ms stalls, 0 false trips", sw_wrong == 0 && sw_trips == sw_expect,
          fmt("%llu/%llu wrong=%llu", static_cast<U>(sw_trips), static_cast<U>(sw_expect), static_cast<U>(sw_wrong)));
    check(r, "SW dead-man: cancel-on-disconnect fired per trip, egress closed", cods == sw_trips && egress_open_after_trip == 0,
          fmt("cod=%llu", static_cast<U>(cods)));
    // (b) Phase 5 HAL watchdog on the software model and (if built) the Verilator RTL
    hal::SwMockDevice sw;
    const WdResult a = hal_watchdog(sw);
    check(r, "HAL SwMock: TX locked exactly at 5000 ticks, audit per trip", a.wrong == 0 && a.trips == a.expect && a.audits_missing == 0,
          fmt("%llu/%llu", static_cast<U>(a.trips), static_cast<U>(a.expect)));
    std::string rtl_metric = "RTL n/a";
#if defined(LLTS_CHAOS_HAVE_RTL)
    hal::VerilatorDevice rtl;
    const WdResult b = hal_watchdog(rtl);
    check(r, "HAL Verilator RTL: TX locked exactly at 5000 ticks, audit per trip",
          b.wrong == 0 && b.trips == b.expect && b.audits_missing == 0, fmt("%llu/%llu", static_cast<U>(b.trips), static_cast<U>(b.expect)));
    rtl_metric = fmt("RTL trips=%llu", static_cast<U>(b.trips));
#endif
    r.metrics = fmt("SW trips=%llu, SwMock trips=%llu, %s", static_cast<U>(sw_trips), static_cast<U>(a.trips), rtl_metric.c_str());
}

void quota_checks(Result& r, const char* who, const p5::CrossResult& x) {
    check(r, fmt("%s: exposure at exchange never > limit", who), x.over_limit_events == 0,
          fmt("%llu", static_cast<U>(x.over_limit_events)));
    check(r, fmt("%s: ledger pos+pending+reserved <= max", who), x.ledger_violations == 0);
    check(r, fmt("%s: 0 duplicate clordid, 0 double signal (CPU+HW same event)", who),
          x.duplicate_clordid == 0 && x.double_signal == 0,
          fmt("dup=%llu dbl=%llu", static_cast<U>(x.duplicate_clordid), static_cast<U>(x.double_signal)));
    check(r, fmt("%s: 0 fires while tripped, 0 unknown fires", who), x.fired_while_tripped == 0 && x.unknown_fires == 0);
    check(r, fmt("%s: quota really exhausted (HW blocked) while both fired", who),
          x.hw_blocked > 0 && x.hw_orders > 100 && x.sw_orders > 100,
          fmt("hw=%llu sw=%llu blocked=%llu", static_cast<U>(x.hw_orders), static_cast<U>(x.sw_orders), static_cast<U>(x.hw_blocked)));
}

void s13(Result& r) {
    p5::CrossConfig cfg;
    cfg.seed = 13;
    cfg.steps = kSanitized ? 20'000 : 60'000;
    cfg.max_pos = 40;  // tight limit -> quota exhaustion is frequent
    hal::SwMockDevice sw;
    const auto a = p5::run_cross_stress(sw, cfg);
    quota_checks(r, "SwMock", a);
    std::string rtl_metric = "RTL n/a";
#if defined(LLTS_CHAOS_HAVE_RTL)
    hal::VerilatorDevice rtl;
    const auto b = p5::run_cross_stress(rtl, cfg);
    quota_checks(r, "RTL", b);
    check(r, "RTL outcome == SwMock outcome (same seed)", a.hw_orders == b.hw_orders && a.sw_orders == b.sw_orders);
    rtl_metric = fmt("RTL hw=%llu", static_cast<U>(b.hw_orders));
#endif
    r.metrics = fmt("steps=%llu SwMock hw=%llu sw=%llu blocked=%llu peak=+%lld/%lld %s", static_cast<U>(cfg.steps),
                    static_cast<U>(a.hw_orders), static_cast<U>(a.sw_orders), static_cast<U>(a.hw_blocked),
                    static_cast<I>(a.peak_long), static_cast<I>(a.peak_short), rtl_metric.c_str());
}

// ------------------------------------------------------------------------------------------
// supervisor node (kill -9)
// ------------------------------------------------------------------------------------------
template <typename Pred>
bool wait_for(uint64_t timeout_ms, Pred&& p) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
        if (p()) {
            return true;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return p();
}

struct NodeFixture {
    pid_t sup{-1};
    ipc::ShmRegion ctl;
    sup::NodeControl* nc{nullptr};
    std::string run_dir;
    std::string tag;
    bool booted{false};
    bool tried{false};
    Result* last{nullptr};
    // SHM tag family (high nibble of the 24-bit tag) and extra supervisor arguments; the shared
    // kill -9 node is family 0x2, each Group C decision 8 scenario with its own node another one.
    unsigned family{0x2};
    std::vector<std::string> extra;
    int replay_rc{-1};  // >= 0: after shutdown, `llts_node replay` of the capture must exit with it

    NodeFixture() = default;
    NodeFixture(unsigned fam, std::vector<std::string> args, int rc) : family(fam), extra(std::move(args)), replay_rc(rc) {}
    NodeFixture(const NodeFixture&) = delete;
    NodeFixture& operator=(const NodeFixture&) = delete;

    // `llts_node ctl <tag> args...` (Group C decision 7 operator CLI); returns its exit code.
    int cli(std::vector<std::string> args) const {
        args.insert(args.begin(), {"ctl", tag});
        args.insert(args.end(), {"--timeout-ms", "15000"});  // sanitizer builds on loaded runners
        const pid_t p = test::spawn_exe(LLTS_NODE_PATH, args);
        return p > 0 ? test::wait_exit(p) : -1;
    }
    uint64_t venue_live() const { return nc->venue_live_client_orders[0].load() + nc->venue_live_client_orders[1].load(); }

    uint64_t st(std::size_t slot, std::size_t idx) const { return nc->procs[slot].stat[idx].load(); }
    bool ready(std::size_t slot) const {
        return nc->procs[slot].state.load() == static_cast<uint32_t>(sup::ProcState::READY) && nc->procs[slot].pid.load() > 0;
    }
    bool armed() const { return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED); }
    uint64_t sent() const { return st(sup::kSlotOrdGw0, sup::stat::kGwOrdersSent) + st(sup::kSlotOrdGw1, sup::stat::kGwOrdersSent); }
    uint64_t dups() const { return nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load(); }
    uint64_t new_after_lock() const { return nc->gate_new_after_lock[0].load() + nc->gate_new_after_lock[1].load(); }

    bool boot() {
        if (tried) {
            return booted;
        }
        tried = true;
        // SHM tag namespace: family + pid (disjoint from the other llts_node tests).
        const unsigned t = ((family & 0xFU) << 20U) | (static_cast<unsigned>(::getpid()) & 0xFFFFFU);
        char tag_hex[16];
        std::snprintf(tag_hex, sizeof(tag_hex), "%06x", t);
        tag = tag_hex;
        run_dir = std::string("/tmp/llts-chaos-node-") + tag_hex;
        (void)std::system(("rm -rf " + run_dir).c_str());
        // Under a sanitizer on a loaded runner most orders are older than the default order-age limit
        // when ord-gw reads them, and the scenarios would starve. The limit has its own tests, with
        // the default (test_node_safety).
        std::vector<std::string> args{"supervisor", "--tag", tag_hex, "--run-dir", run_dir,
                                      "--max-order-age-us", "1000000"};
        args.insert(args.end(), extra.begin(), extra.end());
        sup = test::spawn_exe(LLTS_NODE_PATH, args);
        if (sup <= 0) {
            return false;
        }
        char ctl_name[32];
        std::snprintf(ctl_name, sizeof(ctl_name), "/l%s_ctl", tag_hex);
        if (!wait_for(30'000, [&] {
                if (!ctl.valid() && !ctl.attach(ctl_name, sizeof(sup::NodeControl), false)) {
                    return false;
                }
                return reinterpret_cast<sup::NodeControl*>(ctl.header())->magic.load() == sup::kNodeMagic;
            })) {
            return false;
        }
        nc = reinterpret_cast<sup::NodeControl*>(ctl.header());
        booted = wait_for(90'000, [&] { return nc->stage.load() == 5 && armed(); }) &&
                 wait_for(20'000, [&] { return sent() > 200; });
        return booted;
    }

    // injection: signal the process in `slot`; wait for supervisor restart + READY
    bool kill_and_wait(std::size_t slot, int sig, double& ms) {
        const int32_t pid = nc->procs[slot].pid.load();
        const uint32_t restarts = nc->procs[slot].restarts.load();
        if (pid <= 0) {
            return false;
        }
        const auto t0 = std::chrono::steady_clock::now();
        ::kill(pid, sig);
        const bool ok = wait_for(30'000, [&] {
            return nc->procs[slot].restarts.load() > restarts && ready(slot) && nc->procs[slot].pid.load() != pid;
        });
        ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
        return ok;
    }

    bool trading_resumes(uint64_t more) {
        const uint64_t s = sent();
        return wait_for(20'000, [&] { return sent() > s + more; });
    }

    void teardown() {
        if (!booted || nc == nullptr) {
            if (sup > 0) {
                ::kill(sup, SIGKILL);
                (void)test::wait_exit(sup);
            }
            return;
        }
        nc->quiesce.store(1);
        const bool flat = wait_for(60'000, [&] {
            return st(sup::kSlotCore, sup::stat::kCoreLiveOrders) == 0 && nc->venue_live_client_orders[0].load() == 0 &&
                   nc->venue_live_client_orders[1].load() == 0;
        });
        const bool ledger = wait_for(10'000, [&] {
            return nc->core_position.load() == nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load();
        });
        if (last != nullptr) {
            check(*last, "node quiesce: 0 live orders (core + both venues)", flat);
            check(*last, "node quiesce: core position == venue net fills (after all kills)", ledger,
                  fmt("core=%lld venue=%lld", static_cast<I>(nc->core_position.load()),
                      static_cast<I>(nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load())));
            check(*last, "node: 0 duplicate orders over the whole kill sequence", dups() == 0);
        }
        nc->shutdown.store(1);
        const int rc = test::wait_exit(sup);
        sup = -1;
        if (replay_rc >= 0 && last != nullptr) {
            const pid_t rp = test::spawn_exe(LLTS_NODE_PATH, {"replay", run_dir + "/capture-1"});
            const int rrc = rp > 0 ? test::wait_exit(rp) : -1;
            check(*last, "node: supervisor exit 0", rc == 0, fmt("%d", rc));
            check(*last, "node: offline replay of the capture", rrc == replay_rc,
                  fmt("exit %d (expected %d)", rrc, replay_rc));
        }
        (void)std::system(("rm -rf " + run_dir).c_str());
    }
};

NodeFixture g_node;

bool node_ready(Result& r) {
    const bool ok = g_node.boot();
    check(r, "llts_node supervisor booted to Stage 5 ARMED", ok);
    g_node.last = &r;
    return ok;
}

void s16(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    const uint64_t logons0 = n.st(sup::kSlotOrdGw0, sup::stat::kGwLogons);
    const uint64_t arms = n.nc->arm_count.load();
    const uint64_t dup0 = n.dups();
    double ms = 0;
    check(r, "core restarted + READY", n.kill_and_wait(sup::kSlotCore, SIGKILL, ms), fmt("%.1f ms", ms));
    check(r, "journal replay + reconcile, re-armed", wait_for(30'000, [&] {
              return n.nc->core_reconciled.load() != 0 && n.armed() && n.nc->arm_count.load() > arms;
          }));
    check(r, "0 unknown orders after reconcile", n.nc->core_unknown_orders.load() == 0);
    check(r, "order sessions kept (no re-logon)", n.st(sup::kSlotOrdGw0, sup::stat::kGwLogons) == logons0);
    check(r, "0 new orders admitted while LOCKED", n.new_after_lock() == 0);
    check(r, "0 duplicate orders", n.dups() == dup0);
    check(r, "trading resumed", n.trading_resumes(20));
    r.metrics = fmt("restart %.1f ms, replayed=%llu", ms, static_cast<U>(n.st(sup::kSlotCore, sup::stat::kCoreReplayed)));
}

void s17(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    const uint64_t done0 = n.nc->strategy_cancel_done[0].load();
    const uint64_t done1 = n.nc->strategy_cancel_done[1].load();
    const uint64_t acc1 = n.nc->core_strategy_accepted[1].load();
    double ms = 0;
    check(r, "strategy0 restarted + READY", n.kill_and_wait(sup::kSlotStrategy0, SIGKILL, ms), fmt("%.1f ms", ms));
    check(r, "mass cancel of the dead strategy's orders only", wait_for(20'000, [&] {
              return n.nc->strategy_cancel_done[0].load() > done0;
          }) && n.nc->strategy_cancel_done[1].load() == done1);
    check(r, "other strategy kept trading", wait_for(20'000, [&] { return n.nc->core_strategy_accepted[1].load() > acc1 + 5; }));
    check(r, "0 duplicate orders", n.dups() == 0);
    r.metrics = fmt("restart %.1f ms", ms);
}

void s18(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    const uint64_t out_seq = n.nc->fix_seq.next_out_seq.load();
    const uint64_t logons = n.st(sup::kSlotOrdGw1, sup::stat::kGwLogons);
    double ms = 0;
    check(r, "FIX ord-gw restarted + READY", n.kill_and_wait(sup::kSlotOrdGw1, SIGKILL, ms), fmt("%.1f ms", ms));
    check(r, "session re-logged on", wait_for(20'000, [&] { return n.nc->session_active[1].load() != 0; }) &&
                                         n.st(sup::kSlotOrdGw1, sup::stat::kGwLogons) > logons);
    check(r, "outbound seq continued from persisted value (no reuse)", n.nc->fix_seq.next_out_seq.load() >= out_seq,
          fmt("%llu -> %llu", static_cast<U>(out_seq), static_cast<U>(n.nc->fix_seq.next_out_seq.load())));
    check(r, "0 duplicate orders", n.dups() == 0);
    check(r, "trading resumed", n.trading_resumes(20));
    r.metrics = fmt("restart %.1f ms", ms);
}

void s19(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    double ms = 0;
    check(r, "md-gw restarted + READY", n.kill_and_wait(sup::kSlotMdGw, SIGKILL, ms), fmt("%.1f ms", ms));
    check(r, "BOOK_SYNCED again via snapshot", wait_for(20'000, [&] { return n.nc->md_synced.load() != 0; }));
    const uint64_t pub = n.st(sup::kSlotMdGw, sup::stat::kMdPublished);
    check(r, "market data flowing again", wait_for(20'000, [&] { return n.st(sup::kSlotMdGw, sup::stat::kMdPublished) > pub + 10; }));
    check(r, "0 duplicate orders", n.dups() == 0);
    r.metrics = fmt("restart %.1f ms", ms);
}

void s20(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    double ms = 0;
    check(r, "journald restarted + READY", n.kill_and_wait(sup::kSlotJournald, SIGKILL, ms), fmt("%.1f ms", ms));
    check(r, "trading stayed ARMED", n.armed());
    check(r, "trading continued", n.trading_resumes(20));
    check(r, "0 duplicate orders", n.dups() == 0);
    r.metrics = fmt("restart %.1f ms", ms);
}

void s21(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    const uint64_t hangs = n.nc->hangs_detected.load();
    const uint64_t done1 = n.nc->strategy_cancel_done[1].load();
    double ms = 0;
    check(r, "hung strategy1 detected by heartbeat watchdog + restarted", n.kill_and_wait(sup::kSlotStrategy0 + 1, SIGSTOP, ms),
          fmt("%.1f ms (watchdog 250 ms)", ms));
    check(r, "hang counted", n.nc->hangs_detected.load() > hangs);
    check(r, "mass cancel of its orders", wait_for(20'000, [&] { return n.nc->strategy_cancel_done[1].load() > done1; }));
    check(r, "0 duplicate orders", n.dups() == 0);
    r.metrics = fmt("detect+restart %.1f ms", ms);
}

// ------------------------------------------------------------------------------------------
// Group C decision 8: S04 / S05 / S10 / S14 against the real llts_node
// ------------------------------------------------------------------------------------------
void sleep_ms(unsigned ms) { std::this_thread::sleep_for(std::chrono::milliseconds(ms)); }

// S04 on the node: venue 0's OUCH session drops for 30 ms. The venue cancels on disconnect,
// whatever the gateway wrote just before is lost on the dead link, the gateway sends nothing
// while down, re-logs on and core reconciles the venue before trusting it again.
void s04n(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    const uint64_t drops = n.nc->session_drops[0].load();
    const uint64_t cod0 = n.nc->venue_cod_canceled[0].load();
    const uint64_t recons = n.nc->core_session_recons.load();
    const uint64_t logons = n.st(sup::kSlotOrdGw0, sup::stat::kGwLogons);
    const uint64_t dup0 = n.dups();
    // Resting orders turn over quickly: on a slow (sanitizer) runner every order seen live before
    // the drop can fill or cancel before the venue processes it, leaving COD nothing to cancel.
    // Repeat the drop (up to 5 cycles, each fully re-logged on) until COD cancelled something.
    bool resting = false;
    bool dropped = false;
    bool relogon = false;
    uint64_t drops_seen = drops;
    for (int attempt = 0; attempt < 5 && n.nc->venue_cod_canceled[0].load() == cod0; ++attempt) {
        const uint64_t logons_now = n.st(sup::kSlotOrdGw0, sup::stat::kGwLogons);
        resting = wait_for(10'000, [&] { return n.nc->venue_live_client_orders[0].load() > 0; });
        if (!resting) {
            break;
        }
        n.nc->fault_session_drop_ms[0].store(30);
        dropped = wait_for(5'000, [&] { return n.nc->session_drops[0].load() > drops_seen; });
        drops_seen = n.nc->session_drops[0].load();
        (void)wait_for(1'000, [&] { return n.nc->venue_cod_canceled[0].load() > cod0; });
        relogon = wait_for(10'000, [&] {
            return n.st(sup::kSlotOrdGw0, sup::stat::kGwLogons) > logons_now && n.nc->session_active[0].load() != 0;
        });
        if (!dropped || !relogon) {
            break;
        }
    }
    check(r, "client orders resting at venue 0 before the drop", resting);
    check(r, "session dropped", dropped);
    check(r, "cancel-on-disconnect fired at the venue", n.nc->venue_cod_canceled[0].load() > cod0,
          fmt("%llu", static_cast<U>(n.nc->venue_cod_canceled[0].load() - cod0)));
    check(r, "re-logon, session active again", relogon && n.st(sup::kSlotOrdGw0, sup::stat::kGwLogons) > logons);
    check(r, "core reconciled the venue after the re-logon, 0 unknown orders", wait_for(20'000, [&] {
              return n.nc->core_session_recons.load() > recons && n.nc->core_unknown_orders.load() == 0;
          }));
    check(r, "0 messages reached the venue while the session was down", n.nc->gw_sent_while_down[0].load() == 0);
    check(r, "0 duplicate orders", n.dups() == dup0);
    check(r, "trading resumed", n.trading_resumes(20));
    r.metrics = fmt("cod=%llu lost_in_flight=%llu ghosts=%llu", static_cast<U>(n.nc->venue_cod_canceled[0].load() - cod0),
                    static_cast<U>(n.nc->venue_lost_in_flight[0].load()),
                    static_cast<U>(n.st(sup::kSlotCore, sup::stat::kCoreReconGhosts)));
    // Not ported: the in-process S04 re-logon with a stale sequence number. The node's OUCH
    // session runs on an SHM pipe without session sequence numbers; FIX sequence continuity
    // across a gateway restart is S18.
}

// S05 on the node: venue 0 rejects every NEW for 200 ms; core's per-strategy consecutive-reject
// breaker (--reject-breaker 20, a recorded UPDATE_PARAM) kills the strategies that keep hitting
// it; the operator re-arms them through the CLI; the capture replays.
void s05n(Result& r) {
    static NodeFixture node(0xB, {"--reject-breaker", "20"}, 0);
    auto& n = node;
    n.last = &r;
    const bool ok = n.boot();
    check(r, "llts_node (--reject-breaker 20) booted to Stage 5 ARMED", ok);
    if (!ok) {
        n.teardown();
        return;
    }
    // The storm lasts until the breaker has tripped (bounded at 3 s), so the scenario does not
    // depend on how many orders a slow (sanitizer) build sends in a fixed window.
    n.nc->fault_sim_reject_ms[0].store(3'000);
    check(r, "venue rejected NEWs", wait_for(5'000, [&] { return n.nc->sim_rejects_injected[0].load() > 0; }));
    check(r, "consecutive-reject breaker tripped STRATEGY_KILL",
          wait_for(5'000, [&] { return n.nc->core_reject_breaker_trips.load() >= 1; }));
    sleep_ms(60);  // in-flight orders of the killed strategies settle; counters publish
    const uint32_t killed = n.nc->core_strategy_killed_mask.load();
    uint64_t acc_at_kill[sup::kCoreStrategySlots]{};
    for (std::size_t s = 0; s < sup::kCoreStrategySlots; ++s) {
        acc_at_kill[s] = n.nc->core_strategy_accepted[s].load();
    }
    sleep_ms(150);
    n.nc->fault_sim_reject_ms[0].store(1);  // end the storm (1 ms from now)
    sleep_ms(100);
    bool none_after_kill = killed != 0;
    for (std::size_t s = 0; s < sup::kCoreStrategySlots; ++s) {
        if ((killed & (1U << s)) != 0 && n.nc->core_strategy_accepted[s].load() != acc_at_kill[s]) {
            none_after_kill = false;
        }
    }
    check(r, "0 orders accepted for a killed strategy after its kill", none_after_kill, fmt("killed mask=0x%x", killed));
    // No bound on the total number of venue rejects: the breaker counts per (strategy, venue), but
    // how many NEWs each strategy routes to venue 0 before its own trip depends on routing.
    const uint64_t trips = n.nc->core_reject_breaker_trips.load();
    const uint64_t rejects = n.nc->sim_rejects_injected[0].load();
    for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
        (void)n.cli({"arm", "--strategy", std::to_string(s)});
    }
    check(r, "operator re-armed the strategies (ctl arm --strategy), trading resumed", n.trading_resumes(20));
    check(r, "0 duplicate orders", n.dups() == 0);
    r.metrics = fmt("venue rejects=%llu breaker trips=%llu", static_cast<U>(rejects), static_cast<U>(trips));
    n.teardown();
}

// S10 on the node: journald's disk fills (RLIMIT_FSIZE): the next WAL segment cannot be
// allocated; the journal fault latches, core fails closed, nothing new reaches a venue, the node
// never re-arms by itself, and the capture replays as an incomplete (never wrong) history.
void s10n(Result& r) {
    static NodeFixture node(0xC, {}, 4);
    auto& n = node;
    n.last = &r;
    const bool ok = n.boot();
    check(r, "llts_node booted to Stage 5 ARMED", ok);
    if (!ok) {
        n.teardown();
        return;
    }
    n.nc->fault_journal_fsize.store(1);
    check(r, "segment allocation failed (disk full) and latched the journal fault", wait_for(60'000, [&] {
              return n.nc->journal_disk_full.load() >= 1 && n.nc->journal_fault.load() != 0;
          }));
    check(r, "fail-closed: trading left ARMED", wait_for(5'000, [&] { return !n.armed(); }));
    // Every ord-gw refuses NEW once journal_fault is set (exit gate). Its sent counter is
    // published every 10 ms of its own loop, which a sanitizer build can stretch: settle first.
    sleep_ms(500);
    const uint64_t sent = n.sent();
    sleep_ms(500);
    // On the wire, which is what counts: a NEW core enqueued in the instant before it saw the
    // latch (journal_new_while_locked, in the metrics) is refused by the ord-gw exit gate.
    check(r, "0 NEW orders on the wire after the fault", n.sent() == sent,
          fmt("sent %llu -> %llu", static_cast<U>(sent), static_cast<U>(n.sent())));
    check(r, "never re-armed with a latched fault", !n.armed());
    check(r, "0 duplicate orders", n.dups() == 0);
    r.metrics = fmt("wal durable=%llu core NEW enqueued in the latch instant=%llu (gate refused)",
                    static_cast<U>(n.st(sup::kSlotJournald, sup::stat::kJrnRecords)),
                    static_cast<U>(n.nc->journal_new_while_locked.load()));
    n.teardown();
}

// S14 on the node: operator emergency stop (`llts_node ctl estop`: OOB kill + CANCEL_ALL through
// ctrl) while orders are live and in flight: nothing new reaches a venue after the stop and
// every order is canceled at both venues; the operator then resets and re-arms.
void s14n(Result& r) {
    if (!node_ready(r)) {
        return;
    }
    auto& n = g_node;
    check(r, "orders live at the venues before the stop", wait_for(10'000, [&] { return n.venue_live() > 0; }));
    const uint64_t live = n.venue_live();
    const uint64_t nal = n.new_after_lock();
    const int rc = n.cli({"estop"});
    check(r, "ctl estop applied (OOB kill + CANCEL_ALL)", rc == 0, fmt("exit %d", rc));
    check(r, "every order canceled at both venues (0 live, core flat)", wait_for(10'000, [&] {
              return n.venue_live() == 0 && n.st(sup::kSlotCore, sup::stat::kCoreLiveOrders) == 0;
          }));
    const uint64_t acks = n.nc->venue_acks[0].load() + n.nc->venue_acks[1].load();
    sleep_ms(300);
    check(r, "0 new orders after the stop", n.new_after_lock() == nal &&
                                                n.nc->venue_acks[0].load() + n.nc->venue_acks[1].load() == acks);
    // core may refuse an ARM transiently (md gap); the operator asks again, as the supervisor does.
    check(r, "operator reset (oob-reset) and re-arm (arm)", n.cli({"oob-reset"}) == 0 && wait_for(30'000, [&] {
              return n.cli({"arm"}) == 0 && n.armed();
          }));
    check(r, "trading resumed", n.trading_resumes(20));
    check(r, "0 duplicate orders", n.dups() == 0);
    r.metrics = fmt("live at stop=%llu", static_cast<U>(live));
}

// ------------------------------------------------------------------------------------------
// registry
// ------------------------------------------------------------------------------------------
struct Scenario {
    const char* id;
    const char* title;
    const char* injection;
    const char* invariants;
    void (*fn)(Result&);
};

const Scenario kScenarios[] = {
    {"S01", "MD A-line loss", "line A dead 100 ms + 2% random loss on A", "B fills every hole; 0 snapshots; no quote pull; common", s01},
    {"S02", "MD dual-line outage", "A and B dead for the same 3 ms", "gap declared -> snapshot; quotes pulled; book==truth; common", s02},
    {"S03", "MD seq gap / dup / reorder", "3% loss per line, 5% dup, 30 us jitter", "dups absorbed; both-lost holes -> snapshot; common", s03},
    {"S04", "Order session drop + seq mismatch", "TCP down 30 ms; COD at venue; re-logon with stale seq (-5)", "replay; session dedup; 0 orders while down; reconcile before re-arm; common", s04},
    {"S05", "Reject storm", "venue rejects every NEW/REPLACE for 200 ms", "breaker -> STRATEGY_KILL; bounded orders; 0 after kill; common", s05},
    {"S06", "Exec report delay / reorder", "+2 ms delay and 0-400 us jitter for 250 ms", "OMS absorbs out-of-order; exposure bounded; common", s06},
    {"S07", "Duplicate exec reports", "5% wire dups (same seq) + 2% venue re-sends (new seq)", "session dedup + exec_id dedup; position exact; common", s07},
    {"S08", "SHM producer half-write", "kill -9 producer mid-frame x40", "never visible; uncommitted wiped; epoch bump", s08},
    {"S09", "Primary/standby split brain", "SIGSTOP/kill primary x30, zombie wakes", "0 dup / 0 missing; stale epoch fenced", s09},
    {"S10", "Journal disk full", "RLIMIT_FSIZE -> next WAL segment allocation fails", "fail-closed; 0 orders without WAL; common", s10},
    {"S11", "Clock jump", "wall clock +10 s, later -5 s (monotonic unaffected)", "detected; 0 orders in fault; common", s11},
    {"S12", "Watchdog timeout (SW + HAL + RTL)", "heartbeat gaps 4.9-5.1 ms", "trip exactly > 5 ms; COD; TX locked; audit", s12},
    {"S13", "Quota exhaustion, CPU+HW firing", "Phase 5 cross stress, max_pos 40, posted-write delay", "0 over-limit; 0 double signal; 0 dup", s13},
    {"S14", "Emergency stop with in-flight orders", "operator stop while NEWs are on a 400 us link", "0 new after stop; 0 live at venue; common", s14},
    {"S15", "Slow consumer backpressure", "1 of 3 SHM readers sleeps; SPSC filled", "producer never blocks; overrun detected; never overwrite", s15},
    // S05N and S10N boot their own node and tear it down: they run before the first scenario
    // of the shared node (S04N), so two nodes never compete for a small CI runner.
    {"S05N", "Reject storm on llts_node", "venue 0 rejects every NEW until the breaker trips (--reject-breaker 20)",
     "breaker -> STRATEGY_KILL; 0 accepted after kill; CLI re-arm; replay OK", s05n},
    {"S10N", "Journal disk full on llts_node", "journald RLIMIT_FSIZE -> next WAL segment allocation fails",
     "fault latched; fail-closed; 0 new orders; never re-arms; replay INCOMPLETE", s10n},
    {"S04N", "Order session drop on llts_node", "OUCH session down 30 ms; venue COD; in-flight bytes lost",
     "0 sent while down; re-logon; reconcile, 0 unknown; trading resumes", s04n},
    {"S14N", "Emergency stop on llts_node", "ctl estop (OOB kill + CANCEL_ALL) with live orders",
     "0 new after stop; 0 live at both venues; CLI reset + re-arm", s14n},
    {"S16", "kill -9 core", "SIGKILL trading core", "replay+reconcile; sessions kept; 0 new while LOCKED", s16},
    {"S17", "kill -9 strategy", "SIGKILL strategy0", "mass cancel only its orders; others trade", s17},
    {"S18", "kill -9 ord-gw (FIX)", "SIGKILL FIX order gateway", "re-logon, seq continues; 0 dup", s18},
    {"S19", "kill -9 md-gw", "SIGKILL market data gateway", "snapshot resync; md flows", s19},
    {"S20", "kill -9 journald", "SIGKILL journal daemon", "restart; trading unaffected", s20},
    {"S21", "Strategy hang (SIGSTOP)", "SIGSTOP strategy1", "watchdog kill + restart; mass cancel; quiesce ledger", s21},
};

std::string json_escape(const std::string& s) {
    std::string o;
    for (char c : s) {
        if (c == '"' || c == '\\') {
            o += '\\';
        }
        o += c;
    }
    return o;
}

}  // namespace

int main(int argc, char** argv) {
    if (argc >= 4 && std::strcmp(argv[1], "--torn-producer") == 0) {
        return child_torn_producer(argv[2], std::strtoull(argv[3], nullptr, 10));
    }
    if (argc >= 6 && std::strcmp(argv[1], "--spmc-consumer") == 0) {
        return child_spmc_consumer(argv[2], argv[3], std::atoi(argv[4]), std::atoi(argv[5]));
    }
    if (argc >= 5 && std::strcmp(argv[1], "--ha-core") == 0) {
        return test::ha::core_node_main(static_cast<unsigned>(std::strtoul(argv[2], nullptr, 10)), std::atoi(argv[3]),
                                        std::strtoull(argv[4], nullptr, 10));
    }
    std::string only, json_path, md_path;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--list") {
            for (const auto& s : kScenarios) {
                std::printf("%s  %-36s | %s | %s\n", s.id, s.title, s.injection, s.invariants);
            }
            return 0;
        }
        if (a == "--only" && i + 1 < argc) {
            only = argv[++i];
        } else if (a == "--json" && i + 1 < argc) {
            json_path = argv[++i];
        } else if (a == "--md" && i + 1 < argc) {
            md_path = argv[++i];
        }
    }
    std::vector<Result> results;
    results.reserve(std::size(kScenarios));
    const auto t_all = std::chrono::steady_clock::now();
    for (const auto& s : kScenarios) {
        if (!only.empty() && only.find(s.id) == std::string::npos) {
            continue;
        }
        results.push_back(Result{s.id, s.title, s.injection, s.invariants, {}, {}, 0, false});
        Result& r = results.back();
        std::printf("[%s] %s ...\n", s.id, s.title);
        std::fflush(stdout);
        const auto t0 = std::chrono::steady_clock::now();
        s.fn(r);
        r.seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
        for (const auto& c : r.checks) {
            std::printf("    %s %s%s%s\n", c.ok ? "ok  " : "FAIL", c.name.c_str(), c.detail.empty() ? "" : "  -- ",
                        c.detail.c_str());
        }
        std::printf("  => %s (%.2f s)  %s\n", r.pass() ? "PASS" : "FAIL", r.seconds, r.metrics.c_str());
        std::fflush(stdout);
    }
    if (g_node.tried) {
        g_node.teardown();
        if (g_node.last != nullptr) {
            for (const auto& c : g_node.last->checks) {
                if (c.name.rfind("node", 0) == 0) {
                    std::printf("    %s %s%s%s\n", c.ok ? "ok  " : "FAIL", c.name.c_str(), c.detail.empty() ? "" : "  -- ",
                                c.detail.c_str());
                }
            }
        }
    }
    const double total_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t_all).count();

    std::size_t passed = 0;
    for (const auto& r : results) {
        passed += r.pass() ? 1 : 0;
    }
    std::string md = "| # | Scenario | Injection | Invariants | Checks | Verdict | Time |\n|---|---|---|---|---|---|---|\n";
    for (const auto& r : results) {
        std::size_t okc = 0;
        for (const auto& c : r.checks) {
            okc += c.ok ? 1 : 0;
        }
        md += fmt("| %s | %s | %s | %s | %zu/%zu | %s | %.2f s |\n", r.id.c_str(), r.title.c_str(), r.injection.c_str(),
                  r.invariants.c_str(), okc, r.checks.size(), r.pass() ? "PASS" : "**FAIL**", r.seconds);
    }
    md += fmt("\n**%zu/%zu scenarios passed** in %.1f s\n", passed, results.size(), total_s);
    std::printf("\n%s", md.c_str());
    if (!md_path.empty()) {
        if (FILE* f = std::fopen(md_path.c_str(), "w")) {
            std::fputs(md.c_str(), f);
            std::fclose(f);
        }
    }
    if (!json_path.empty()) {
        if (FILE* f = std::fopen(json_path.c_str(), "w")) {
            std::fprintf(f, "{\"passed\":%zu,\"total\":%zu,\"seconds\":%.3f,\"scenarios\":[", passed, results.size(), total_s);
            for (std::size_t i = 0; i < results.size(); ++i) {
                const auto& r = results[i];
                std::fprintf(f, "%s{\"id\":\"%s\",\"title\":\"%s\",\"pass\":%s,\"seconds\":%.3f,\"metrics\":\"%s\",\"checks\":[",
                             i ? "," : "", r.id.c_str(), json_escape(r.title).c_str(), r.pass() ? "true" : "false",
                             r.seconds, json_escape(r.metrics).c_str());
                for (std::size_t j = 0; j < r.checks.size(); ++j) {
                    std::fprintf(f, "%s{\"name\":\"%s\",\"ok\":%s,\"detail\":\"%s\"}", j ? "," : "",
                                 json_escape(r.checks[j].name).c_str(), r.checks[j].ok ? "true" : "false",
                                 json_escape(r.checks[j].detail).c_str());
                }
                std::fprintf(f, "]}");
            }
            std::fprintf(f, "]}\n");
            std::fclose(f);
        }
    }
    return passed == results.size() && !results.empty() ? 0 : 1;
}
