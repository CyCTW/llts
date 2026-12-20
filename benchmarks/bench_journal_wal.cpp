// Hot-path cost of the core WAL (persistence/node_wal.hpp) on this machine.
//
//   1. raw   : ShmSpscRing::try_push of a 128 B frame (what the old push_blocking did when
//              the ring had room)
//   2. put   : capture::Producer::put() = the same push + gap-latch branch
//   3. check : capture::Producer::check() once per core loop (lag, thresholds, heartbeat read)
//   4. drain : capture::Consumer (journald) append + group commit (msync + fsync) to a temp
//              directory: records/s and commits/s while a producer thread keeps it busy
//
// A consumer thread releases slots for 1-3 so the ring never fills. Median of 7 runs.

#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <atomic>
#include <cstdio>
#include <filesystem>
#include <memory>
#include <thread>
#include <vector>

#include "llts/persistence/node_wal.hpp"

using namespace llts;

namespace {

struct Pod {
    uint64_t a, b, c, d;
};

double median(std::vector<double> v) {
    std::sort(v.begin(), v.end());
    return v[v.size() / 2];
}

}  // namespace

int main() {
    const std::string name = "/llts-bwal-" + std::to_string(::getpid());
    ipc::ShmRegion::unlink(name.c_str());
    ipc::ShmSpscRing ring;
    if (!ring.create(name.c_str(), 1U << 16, 1)) {
        std::fprintf(stderr, "ring create failed\n");
        return 1;
    }
    (void)ring.producer_bind(1);
    ring.consumer_bind(1);
    auto nc = std::make_unique<sup::NodeControl>();
    constexpr uint64_t kN = 2'000'000;

    auto with_drain = [&](auto&& body) {
        std::atomic<bool> stop{false};
        std::thread drain([&] {
            // journald-like: release in batches every ~20 us (a group commit), not per record.
            while (!stop.load(std::memory_order_relaxed)) {
                const uint64_t w = ring.control()->write_idx.load(std::memory_order_acquire);
                ring.control()->read_idx.store(w, std::memory_order_release);
                nc->procs[sup::kSlotJournald].heartbeat_ns.store(sup::xproc_now_ns(), std::memory_order_relaxed);
                const uint64_t until = sup::xproc_now_ns() + 20'000;
                while (sup::xproc_now_ns() < until) {
                }
            }
        });
        const double ns = body();
        stop.store(true);
        drain.join();
        return ns;
    };

    std::vector<double> raw, put, chk;
    for (int r = 0; r < 7; ++r) {
        raw.push_back(with_drain([&] {
            capture::Frame f{};
            f.header.slot_count = capture::Frame::kSlotCount;
            f.len = sizeof(Pod);
            const uint64_t t0 = sup::xproc_now_ns();
            for (uint64_t i = 0; i < kN; ++i) {
                f.header.seq = i;
                while (!ring.try_push(f)) {
                }
            }
            return static_cast<double>(sup::xproc_now_ns() - t0) / kN;
        }));
        put.push_back(with_drain([&] {
            // put() never waits; a full ring latches a gap. Measure only uncontended puts:
            // wait for room first (outside the put), as the core does via can_admit().
            capture::Producer p(ring, *nc);
            const uint64_t t0 = sup::xproc_now_ns();
            for (uint64_t i = 0; i < kN; ++i) {
                while (capture::tail(ring) - capture::synced(ring) >= capture::frames(ring) - 1) {
                }
                if (!p.put(capture::Kind::MARKET_READ, Pod{i, i, i, i}, t0)) {
                    std::fprintf(stderr, "unexpected gap\n");
                    std::abort();
                }
            }
            return static_cast<double>(sup::xproc_now_ns() - t0) / kN;
        }));
        chk.push_back(with_drain([&] {
            capture::Producer p(ring, *nc);
            const uint64_t t0 = sup::xproc_now_ns();
            for (uint64_t i = 0; i < kN; ++i) {
                p.check(t0);
            }
            return static_cast<double>(sup::xproc_now_ns() - t0) / kN;
        }));
    }
    std::printf("bench_journal_wal: raw try_push 128B  %.1f ns/op (median of 7 x %llu)\n", median(raw),
                static_cast<unsigned long long>(kN));
    std::printf("bench_journal_wal: Producer::put      %.1f ns/op\n", median(put));
    std::printf("bench_journal_wal: Producer::check    %.1f ns/op\n", median(chk));

    // journald throughput with real group commits.
    char tmpl[] = "/tmp/llts-bwal-XXXXXX";
    const std::string dir = std::string(::mkdtemp(tmpl)) + "/j";
    nc = std::make_unique<sup::NodeControl>();
    const std::string name2 = name + "d";
    ipc::ShmRegion::unlink(name2.c_str());
    ipc::ShmSpscRing ring2;  // a WAL ring always starts empty with an empty journal
    if (!ring2.create(name2.c_str(), 1U << 16, 1)) {
        return 1;
    }
    (void)ring2.producer_bind(1);
    ring2.consumer_bind(1);
    {
        capture::Consumer c(ring2, *nc);
        if (!c.open(dir, sup::xproc_now_ns())) {
            std::fprintf(stderr, "consumer open failed\n");
            return 1;
        }
        std::atomic<bool> stop{false};
        std::thread prod([&] {
            capture::Producer p(ring2, *nc);
            uint64_t i = 0;
            while (!stop.load(std::memory_order_relaxed)) {
                if (capture::tail(ring2) - capture::synced(ring2) >= capture::frames(ring2) - 1) {
                    std::this_thread::yield();
                } else if (p.put(capture::Kind::MARKET_READ, Pod{i, i, i, i}, 0)) {
                    ++i;
                }
            }
        });
        const uint64_t t0 = sup::xproc_now_ns();
        while (sup::xproc_now_ns() - t0 < 2'000'000'000ULL) {
            if (c.step(sup::xproc_now_ns()) < 0) {
                std::fprintf(stderr, "consumer step failed\n");
                break;
            }
        }
        stop.store(true);
        prod.join();
        (void)c.commit(sup::xproc_now_ns());
        const double secs = static_cast<double>(sup::xproc_now_ns() - t0) / 1e9;
        std::printf("bench_journal_wal: journald drain     %.0f records/s, %.0f group commits/s (%.1f records/commit, "
                    "msync+fsync)\n",
                    static_cast<double>(c.durable()) / secs, static_cast<double>(c.commits()) / secs,
                    c.commits() ? static_cast<double>(c.durable()) / static_cast<double>(c.commits()) : 0.0);
    }
    std::error_code ec;
    std::filesystem::remove_all(std::filesystem::path(dir).parent_path(), ec);
    ipc::ShmRegion::unlink(name.c_str());
    ipc::ShmRegion::unlink(name2.c_str());
    return 0;
}
