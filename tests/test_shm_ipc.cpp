// Phase 3: cross-process shared memory transport
//   - Magic Ring mirror over shm_open, SCHEMA_HASH / magic attach checks
//   - SPSC ring between two real processes: 64B + 256B frames, mirrored and padding modes
//   - SPMC broadcast to 3 consumer processes (one deliberately slow -> OVERRUN + resync)
//   - producer killed with SIGKILL in the middle of a frame (torn write), 100+ rounds:
//     consumer never sees the torn frame, supervisor recovery wipes it and bumps producer_epoch,
//     a zombie handle on the old epoch is fenced
//   - byte pipe (simulated wire) between processes

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "llts/ipc/shm_ring.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "tests/proc_util.hpp"
#include "tests/test_framework.hpp"

using namespace llts;

namespace {

std::string uniq(const char* base) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "/lt%05x%s", static_cast<unsigned>(::getpid()) & 0xFFFFFU, base);
    return buf;
}

// Deterministic payload: every byte after the 24B header is a function of (seq, offset).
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

// Event n is 256B (4 slots) when n % 5 == 0, else 64B.
// 6 x 64B + 1 x 256B = 10 slots per cycle: not a divisor of the ring size, so 256B frames
// regularly straddle the end of the ring (exercises the mirror).
bool is_big(uint64_t seq) { return seq % 7U == 3U; }

void wait_flag(std::atomic<uint32_t>& f, uint32_t want, int timeout_ms = 30'000) {
    for (int i = 0; i < timeout_ms * 10 && f.load(std::memory_order_acquire) < want; ++i) {
        ::usleep(100);
    }
}

// ---------------------------------------------------------------------------------------------
// Child roles
// ---------------------------------------------------------------------------------------------
int child_spsc_producer(const char* name, uint64_t start, uint64_t count) {
    ipc::ShmSpscRing r;
    if (r.attach(name) != ipc::AttachStatus::OK || !r.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 10;
    }
    for (uint64_t s = start; s < start + count; ++s) {
        if (is_big(s)) {
            protocol::MarketBook5Snapshot e{};
            fill_event(e, s);
            while (!r.try_push(e)) {
                cpu_relax();
            }
        } else {
            protocol::MarketDeltaEvent e{};
            fill_event(e, s);
            while (!r.try_push(e)) {
                cpu_relax();
            }
        }
    }
    return 0;
}

// Writes each frame in two halves with a long pause in between, so a SIGKILL very likely
// lands while a frame is half written.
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
        std::memcpy(dst, src, bytes / 2);
        for (int i = 0; i < 20'000; ++i) {
            cpu_relax();  // the kill window
        }
        std::memcpy(static_cast<uint8_t*>(dst) + bytes / 2, static_cast<const uint8_t*>(src) + bytes / 2, bytes / 2);
        r.commit_raw(slots);
    }
}

struct SpmcFlags {
    std::atomic<uint32_t> consumers_ready{0};
    std::atomic<uint32_t> producer_done{0};
    std::atomic<uint64_t> total{0};
};

int child_spmc_consumer(const char* ring_name, const char* flag_name, int slow) {
    ipc::ShmSpmcRing r;
    ipc::ShmRegion fr;
    if (r.attach(ring_name) != ipc::AttachStatus::OK || !fr.attach(flag_name, sizeof(SpmcFlags), false)) {
        return 10;
    }
    auto* fl = reinterpret_cast<SpmcFlags*>(fr.header());
    auto cur = r.cursor_at_latest();
    fl->consumers_ready.fetch_add(1);
    uint64_t got = 0, last = 0, torn = 0, order_err = 0, overruns = 0;
    alignas(64) uint8_t buf[256];
    bool slept = false;
    for (;;) {
        std::size_t n = 0;
        const Status st = r.try_read(cur, buf, sizeof(buf), n);
        if (st == Status::OK) {
            protocol::EventHeader h{};
            std::memcpy(&h, buf, sizeof(h));
            if (!check_payload(buf, n, h.seq) || n != (is_big(h.seq) ? 256U : 64U)) {
                ++torn;
            }
            if (h.seq <= last && last != 0) {
                ++order_err;
            }
            last = h.seq;
            ++got;
            if (slow != 0 && !slept && got == 1000) {
                ::usleep(150'000);  // fall far behind -> producer laps us
                slept = true;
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
    std::printf("    consumer(slow=%d): got=%llu overruns=%llu torn=%llu order_err=%llu\n", slow,
                static_cast<unsigned long long>(got), static_cast<unsigned long long>(overruns),
                static_cast<unsigned long long>(torn), static_cast<unsigned long long>(order_err));
    std::fflush(stdout);
    if (torn != 0 || order_err != 0) {
        return 20;
    }
    if (slow == 0 && (overruns != 0 || got != fl->total.load())) {
        return 21;
    }
    if (slow != 0 && overruns == 0) {
        return 22;
    }
    return 0;
}

int child_pipe_writer(const char* name, uint64_t count) {
    ipc::ShmBytePipe p;
    if (p.attach(name) != ipc::AttachStatus::OK) {
        return 10;
    }
    sim::FastPrng rng(99);
    std::vector<uint8_t> buf(1500);
    for (uint64_t i = 0; i < count; ++i) {
        const std::size_t len = 8 + static_cast<std::size_t>(rng.uniform(1400));
        for (std::size_t k = 0; k < len; ++k) {
            buf[k] = static_cast<uint8_t>((i + k * 13U) & 0xFFU);
        }
        std::memcpy(buf.data(), &i, sizeof(i));
        while (!p.write(buf.data(), len, static_cast<uint32_t>(i))) {
            cpu_relax();
        }
    }
    return 0;
}

std::string g_child_result;

}  // namespace

// ---------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------
LLTS_TEST(shm_region_mirror_and_attach_checks) {
    const std::string name = uniq("mir");
    ipc::ShmSpscRing ring;
    LLTS_REQUIRE(ring.create(name.c_str(), 1024, 7));
    LLTS_EXPECT_TRUE(ring.is_mirrored());
    uint8_t* d = ring.data();
    const std::size_t n = 1024 * 64;
    d[n - 1] = 0xAB;
    LLTS_EXPECT_EQ(d[2 * n - 1], 0xAB);  // mirror alias
    d[n + 5] = 0xCD;
    LLTS_EXPECT_EQ(d[5], 0xCD);
    LLTS_EXPECT_EQ(ring.control()->boot_epoch, 7ULL);

    // second process-style attach
    ipc::ShmSpscRing other;
    LLTS_EXPECT_TRUE(other.attach(name.c_str()) == ipc::AttachStatus::OK);
    // wrong kind
    ipc::ShmSpmcRing wrong;
    LLTS_EXPECT_TRUE(wrong.attach(name.c_str()) == ipc::AttachStatus::KIND_MISMATCH);
    // schema mismatch: corrupt the stored hash -> attach must refuse
    ring.control()->schema_hash ^= 1ULL;
    ipc::ShmSpscRing bad;
    LLTS_EXPECT_TRUE(bad.attach(name.c_str()) == ipc::AttachStatus::SCHEMA_MISMATCH);
    ring.control()->schema_hash ^= 1ULL;
    ipc::ShmRegion::unlink(name.c_str());
    ipc::ShmSpscRing gone;
    LLTS_EXPECT_TRUE(gone.attach(name.c_str()) == ipc::AttachStatus::NOT_FOUND);
}

static void run_cross_process_spsc(bool mirrored, uint64_t count) {
    const std::string name = uniq(mirrored ? "spm" : "spp");
    ipc::ShmSpscRing ring;
    LLTS_REQUIRE(ring.create(name.c_str(), 4096, 1, mirrored));
    ring.consumer_bind(static_cast<int32_t>(::getpid()));
    const pid_t pid = test::spawn_self({"--spsc-producer", name, "1", std::to_string(count)});
    LLTS_REQUIRE(pid > 0);
    uint64_t expect = 1, bad = 0, wraps = 0;
    const auto t0 = std::chrono::steady_clock::now();
    while (expect <= count) {
        const protocol::EventHeader* h = ring.peek();
        if (h == nullptr) {
            cpu_relax();
            continue;
        }
        const std::size_t bytes = h->slot_count * protocol::kBlockSize;
        const auto* p = reinterpret_cast<const uint8_t*>(h);
        if (h->seq != expect || bytes != (is_big(expect) ? 256U : 64U) || !check_payload(p, bytes, expect)) {
            ++bad;
        }
        const std::size_t off = static_cast<std::size_t>(p - ring.data());
        if (off + bytes > 4096U * 64U) {
            ++wraps;  // frame straddles the end: read through the mirror, zero copy
        }
        ring.consume(h->slot_count);
        ++expect;
    }
    const double s = std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count();
    LLTS_EXPECT_EQ(test::wait_exit(pid), 0);
    LLTS_EXPECT_EQ(bad, 0ULL);
    if (mirrored) {
        LLTS_EXPECT_GT(wraps, 0ULL);
    } else {
        LLTS_EXPECT_EQ(wraps, 0ULL);  // padding mode never straddles
    }
    std::printf("  %s: %llu events across processes in %.3f s (%.2f M/s), straddling frames=%llu\n",
                mirrored ? "mirrored" : "padding", static_cast<unsigned long long>(count), s,
                static_cast<double>(count) / s / 1e6, static_cast<unsigned long long>(wraps));
    ipc::ShmRegion::unlink(name.c_str());
}

LLTS_TEST(shm_spsc_cross_process_mirrored) { run_cross_process_spsc(true, 1'000'000); }
LLTS_TEST(shm_spsc_cross_process_padding) { run_cross_process_spsc(false, 300'000); }

LLTS_TEST(shm_spmc_cross_process_three_consumers_one_slow) {
    const std::string rn = uniq("spmc");
    const std::string fn = uniq("spfl");
    ipc::ShmSpmcRing ring;
    LLTS_REQUIRE(ring.create(rn.c_str(), 1U << 16, 1));
    ipc::ShmRegion fr;
    LLTS_REQUIRE(fr.create(fn.c_str(), sizeof(SpmcFlags), 0, false));
    auto* fl = new (fr.header()) SpmcFlags{};
    const uint64_t total = 200'000;
    fl->total.store(total);
    std::vector<pid_t> kids;
    for (int slow : {0, 0, 1}) {
        kids.push_back(test::spawn_self({"--spmc-consumer", rn, fn, std::to_string(slow)}));
    }
    wait_flag(fl->consumers_ready, 3);
    LLTS_REQUIRE(fl->consumers_ready.load() == 3);
    LLTS_REQUIRE(ring.producer_bind(static_cast<int32_t>(::getpid())));
    for (uint64_t s = 1; s <= total; ++s) {
        if (is_big(s)) {
            protocol::MarketBook5Snapshot e{};
            fill_event(e, s);
            ring.publish(e);
        } else {
            protocol::MarketDeltaEvent e{};
            fill_event(e, s);
            ring.publish(e);
        }
        // ~1 M events/s: fast consumers keep up, the slow one is lapped while asleep
        const auto until = std::chrono::steady_clock::now() + std::chrono::nanoseconds(800);
        while (std::chrono::steady_clock::now() < until) {
            cpu_relax();
        }
    }
    fl->producer_done.store(1, std::memory_order_release);
    for (pid_t k : kids) {
        LLTS_EXPECT_EQ(test::wait_exit(k), 0);
    }
    ipc::ShmRegion::unlink(rn.c_str());
    ipc::ShmRegion::unlink(fn.c_str());
}

LLTS_TEST(shm_producer_kill9_torn_write_never_visible) {
    const std::string name = uniq("torn");
    ipc::ShmSpscRing ring;
    LLTS_REQUIRE(ring.create(name.c_str(), 1024, 1));
    ring.consumer_bind(static_cast<int32_t>(::getpid()));
    sim::FastPrng rng(0x70CC);
    uint64_t next = 1, torn_seen_uncommitted = 0, bad = 0, rounds = 0, consumed = 0;
    const int kRounds = 120;
    for (int round = 0; round < kRounds; ++round) {
        const pid_t pid = test::spawn_self({"--torn-producer", name, std::to_string(next)});
        LLTS_REQUIRE(pid > 0);
        // Wait until the child has bound as producer (process start-up is slow under ASan).
        for (int i = 0; i < 300'000 && ring.control()->producer_pid.load() != static_cast<int32_t>(pid); ++i) {
            ::usleep(100);
        }
        // Let it run a little while we consume concurrently, then SIGKILL at a random moment.
        const auto until = std::chrono::steady_clock::now() + std::chrono::microseconds(2'000 + rng.uniform(8'000));
        while (std::chrono::steady_clock::now() < until) {
            if (const protocol::EventHeader* h = ring.peek()) {
                const std::size_t bytes = h->slot_count * protocol::kBlockSize;
                if (h->seq != next || !check_payload(reinterpret_cast<const uint8_t*>(h), bytes, next)) {
                    ++bad;
                }
                ring.consume(h->slot_count);
                ++next;
                ++consumed;
            }
        }
        ::kill(pid, SIGKILL);
        (void)test::wait_exit(pid);
        // Drain everything the dead producer committed.
        while (const protocol::EventHeader* h = ring.peek()) {
            const std::size_t bytes = h->slot_count * protocol::kBlockSize;
            if (h->seq != next || !check_payload(reinterpret_cast<const uint8_t*>(h), bytes, next)) {
                ++bad;
            }
            ring.consume(h->slot_count);
            ++next;
            ++consumed;
        }
        // Was a half-written frame sitting in the uncommitted area?
        const auto* raw = ring.uncommitted_slot_ptr();
        protocol::EventHeader uh{};
        std::memcpy(&uh, raw, sizeof(uh));
        if (uh.seq == next && uh.slot_count != 0) {
            ++torn_seen_uncommitted;
        }
        // Supervisor recovery: wipe uncommitted slots, bump epoch.
        const uint64_t before = ring.control()->producer_epoch.load();
        const uint64_t after = ring.recover_after_producer_crash();
        LLTS_EXPECT_EQ(after, before + 1);
        std::memcpy(&uh, ring.uncommitted_slot_ptr(), sizeof(uh));
        LLTS_EXPECT_EQ(uh.seq, 0ULL);
        ++rounds;
    }
    std::printf("  rounds=%llu events consumed=%llu half-written frames caught in uncommitted area=%llu bad=%llu\n",
                static_cast<unsigned long long>(rounds), static_cast<unsigned long long>(consumed),
                static_cast<unsigned long long>(torn_seen_uncommitted), static_cast<unsigned long long>(bad));
    LLTS_EXPECT_EQ(bad, 0ULL);
    LLTS_EXPECT_GT(torn_seen_uncommitted, 0ULL);  // the dangerous case really happened
    LLTS_EXPECT_EQ(ring.control()->producer_epoch.load(), static_cast<uint64_t>(kRounds) + 1U);
    ipc::ShmRegion::unlink(name.c_str());
}

LLTS_TEST(shm_zombie_producer_fenced_after_epoch_bump) {
    const std::string name = uniq("zmb");
    ipc::ShmSpscRing owner;
    LLTS_REQUIRE(owner.create(name.c_str(), 256, 1));
    ipc::ShmSpscRing old_prod, new_prod;
    LLTS_REQUIRE(old_prod.attach(name.c_str()) == ipc::AttachStatus::OK);
    LLTS_REQUIRE(old_prod.producer_bind(111));
    protocol::MarketDeltaEvent e{};
    fill_event(e, 1);
    LLTS_EXPECT_TRUE(old_prod.try_push(e));
    // old producer "dies" (or is SIGSTOP'ed); supervisor recovers the ring
    (void)owner.recover_after_producer_crash();
    LLTS_REQUIRE(new_prod.attach(name.c_str()) == ipc::AttachStatus::OK);
    LLTS_REQUIRE(new_prod.producer_bind(222));
    fill_event(e, 2);
    LLTS_EXPECT_TRUE(new_prod.try_push(e));
    // zombie wakes up and tries to write: refused
    fill_event(e, 99);
    LLTS_EXPECT_FALSE(old_prod.try_push(e));
    LLTS_EXPECT_EQ(owner.control()->fenced_writes.load(), 1ULL);
    owner.consumer_bind(1);
    protocol::MarketDeltaEvent out{};
    LLTS_EXPECT_TRUE(owner.try_pop(out));
    LLTS_EXPECT_EQ(out.header.seq, 1ULL);
    LLTS_EXPECT_TRUE(owner.try_pop(out));
    LLTS_EXPECT_EQ(out.header.seq, 2ULL);
    LLTS_EXPECT_FALSE(owner.try_pop(out));
    ipc::ShmRegion::unlink(name.c_str());
}

LLTS_TEST(shm_byte_pipe_cross_process) {
    const std::string name = uniq("pipe");
    ipc::ShmBytePipe p;
    LLTS_REQUIRE(p.create(name.c_str(), 1U << 16, 1));
    const uint64_t count = 200'000;
    const pid_t pid = test::spawn_self({"--pipe-writer", name, std::to_string(count)});
    uint64_t got = 0, bad = 0;
    while (got < count) {
        std::size_t len = 0;
        uint32_t tag = 0;
        const uint8_t* d = p.peek(len, tag);
        if (d == nullptr) {
            cpu_relax();
            continue;
        }
        uint64_t idx = 0;
        std::memcpy(&idx, d, sizeof(idx));
        if (idx != got || tag != static_cast<uint32_t>(got)) {
            ++bad;
        }
        for (std::size_t k = 8; k < len; ++k) {
            if (d[k] != static_cast<uint8_t>((got + k * 13U) & 0xFFU)) {
                ++bad;
                break;
            }
        }
        p.consume(len);
        ++got;
    }
    LLTS_EXPECT_EQ(test::wait_exit(pid), 0);
    LLTS_EXPECT_EQ(bad, 0ULL);
    ipc::ShmRegion::unlink(name.c_str());
}

LLTS_TEST(shm_spsc_two_threads_tsan) {
    // Same ring, two threads in one process: lets TSan check the acquire/release protocol.
    const std::string name = uniq("thr");
    ipc::ShmSpscRing prod_side;
    LLTS_REQUIRE(prod_side.create(name.c_str(), 1024, 1));
    ipc::ShmSpscRing cons_side;
    LLTS_REQUIRE(cons_side.attach(name.c_str()) == ipc::AttachStatus::OK);
    LLTS_REQUIRE(prod_side.producer_bind(1));
    cons_side.consumer_bind(2);
    const uint64_t n = 200'000;
    std::thread t([&] {
        for (uint64_t s = 1; s <= n; ++s) {
            if (is_big(s)) {
                protocol::MarketBook5Snapshot e{};
                fill_event(e, s);
                while (!prod_side.try_push(e)) {
                    cpu_relax();
                }
            } else {
                protocol::MarketDeltaEvent e{};
                fill_event(e, s);
                while (!prod_side.try_push(e)) {
                    cpu_relax();
                }
            }
        }
    });
    uint64_t expect = 1, bad = 0;
    alignas(64) uint8_t buf[256];
    while (expect <= n) {
        std::size_t got = 0;
        if (cons_side.try_pop_copy(buf, sizeof(buf), got)) {
            if (!check_payload(buf, got, expect)) {
                ++bad;
            }
            ++expect;
        }
    }
    t.join();
    LLTS_EXPECT_EQ(bad, 0ULL);
    ipc::ShmRegion::unlink(name.c_str());
}

int main(int argc, char** argv) {
    if (argc >= 2) {
        const std::string mode = argv[1];
        if (mode == "--spsc-producer" && argc >= 5) {
            return child_spsc_producer(argv[2], std::strtoull(argv[3], nullptr, 10), std::strtoull(argv[4], nullptr, 10));
        }
        if (mode == "--torn-producer" && argc >= 4) {
            return child_torn_producer(argv[2], std::strtoull(argv[3], nullptr, 10));
        }
        if (mode == "--spmc-consumer" && argc >= 5) {
            return child_spmc_consumer(argv[2], argv[3], std::atoi(argv[4]));
        }
        if (mode == "--pipe-writer" && argc >= 4) {
            return child_pipe_writer(argv[2], std::strtoull(argv[3], nullptr, 10));
        }
    }
    (void)g_child_result;
    return llts::test::run_all(argc, argv);
}
