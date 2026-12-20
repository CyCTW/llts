#pragma once

// Multi-process primary / hot-standby failover harness (used by test_ha_failover and
// bench_phase3).
//
//   parent  = strategy (publishes intents to an SPMC log) + order gateway (FencingGate, publishes
//             every admitted order to an SPMC "accepted" log) + chaos monkey
//   child 0 / child 1 = core nodes (HaNode). Each node reads every intent; only the primary
//             sends, via its own SPSC ring to the gateway, stamping epoch << 40 | id.
//
// Take-over protocol of a new primary:
//   1. CAS fencing_epoch (HaNode::maybe_take_over) after the old primary's heartbeat expired
//   2. wait for the gateway to publish gate_fenced >= new epoch (old epoch can never be
//      admitted again from that moment on)
//   3. read the accepted log to its end: that is the final set of orders the old primary got
//      onto the wire; send every intent that is not in it.
// Chaos: SIGKILL (ring recovered with recover_after_producer_crash, node respawned) or
// SIGSTOP (old primary wakes up later still believing it is primary -> its orders must be
// fenced) on the current primary, repeatedly.

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <new>
#include <string>
#include <vector>

#include "llts/ha/ha_fencing.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/supervisor/node_control.hpp"
#include "tests/proc_util.hpp"

namespace llts::test::ha {

inline constexpr std::size_t kLogSlots = 1U << 18;  // intents / accepted logs (full history)
inline constexpr std::size_t kOutSlots = 1U << 12;  // core -> gateway

struct HaShared {
    llts::ha::HaControlBlock blk{};
    alignas(kCacheLineSize) std::atomic<uint32_t> stop{0};
    std::atomic<uint32_t> ready[2]{};
};

struct Names {
    char shared[32]{};
    char intents[32]{};
    char accepted[32]{};
    char out[2][32]{};

    void make(unsigned tag) {
        std::snprintf(shared, sizeof(shared), "/lh%05xsh", tag & 0xFFFFFU);
        std::snprintf(intents, sizeof(intents), "/lh%05xin", tag & 0xFFFFFU);
        std::snprintf(accepted, sizeof(accepted), "/lh%05xac", tag & 0xFFFFFU);
        std::snprintf(out[0], sizeof(out[0]), "/lh%05xo0", tag & 0xFFFFFU);
        std::snprintf(out[1], sizeof(out[1]), "/lh%05xo1", tag & 0xFFFFFU);
    }
};

// ------------------------------------------------------------------------------------------
// Child: one core node.  argv: --ha-core <tag> <node> <timeout_ns>
// ------------------------------------------------------------------------------------------
inline int core_node_main(unsigned tag, int node, uint64_t timeout_ns) {
    Names nm;
    nm.make(tag);
    ipc::ShmRegion shr;
    if (!shr.attach(nm.shared, sizeof(HaShared), false)) {
        return 2;
    }
    auto* sh = reinterpret_cast<HaShared*>(shr.header());
    ipc::ShmSpmcRing intents, accepted;
    ipc::ShmSpscRing out;
    if (intents.attach(nm.intents) != ipc::AttachStatus::OK || accepted.attach(nm.accepted) != ipc::AttachStatus::OK ||
        out.attach(nm.out[node]) != ipc::AttachStatus::OK) {
        return 3;
    }
    if (!out.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 4;
    }
    auto known = std::make_unique<uint64_t[]>(kLogSlots);
    auto acc = std::make_unique<uint8_t[]>(kLogSlots + 1);
    auto sent_epoch = std::make_unique<uint64_t[]>(kLogSlots + 1);
    std::size_t n_known = 0, next_to_send = 0;
    auto ic = ipc::ShmSpmcRing::Cursor{0, intents.control()->producer_epoch.load(), 0};
    auto ac = ipc::ShmSpmcRing::Cursor{0, accepted.control()->producer_epoch.load(), 0};
    llts::ha::HaNode me(&sh->blk, node, static_cast<int32_t>(::getpid()));
    (void)me.try_acquire_initial(sup::xproc_now_ns());
    enum class Phase { STANDBY, FENCE_WAIT, ACTIVE } phase = me.role() == llts::ha::HaRole::PRIMARY ? Phase::FENCE_WAIT : Phase::STANDBY;
    sh->ready[node].store(1, std::memory_order_release);
    protocol::OrderIntent ev{};
    std::size_t got = 0;
    auto drain_accepted = [&] {
        while (accepted.try_read(ac, &ev, sizeof(ev), got) == Status::OK) {
            if (ev.client_order_id <= kLogSlots) {
                acc[ev.client_order_id] = 1;
            }
        }
    };
    // Like a real core, the lease (epoch) is re-validated on the heartbeat period, *after*
    // doing work, not before every send. A primary that was paused (SIGSTOP, GC-like stall,
    // VM freeze) therefore wakes up and sends a burst with its stale epoch before it notices
    // it was fenced: exactly the zombie the gateway fence must stop.
    const uint64_t tick_period = timeout_ns / 5U;
    uint64_t last_tick = 0;
    while (sh->stop.load(std::memory_order_acquire) == 0) {
        const uint64_t now = sup::xproc_now_ns();
        for (int k = 0; k < 4096 && intents.try_read(ic, &ev, sizeof(ev), got) == Status::OK; ++k) {
            known[n_known++] = ev.client_order_id;
        }
        if (phase == Phase::ACTIVE) {
            // send everything the gateway has not accepted yet (once per epoch)
            const uint64_t ep = me.epoch();
            while (next_to_send < n_known) {
                const uint64_t id = known[next_to_send];
                if (acc[id] != 0 || sent_epoch[id] == ep) {
                    ++next_to_send;
                    continue;
                }
                protocol::OrderIntent o{};
                o.header = protocol::make_header<protocol::OrderIntent>(llts::ha::make_fenced_seq(ep, id), now,
                                                                        static_cast<uint16_t>(node));
                o.client_order_id = id;
                o.qty = 1;
                o.price_ticks = 100;
                o.side = static_cast<uint8_t>(protocol::Side::BUY);
                o.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
                if (!out.try_push(o)) {
                    break;
                }
                sent_epoch[id] = ep;
                ++next_to_send;
            }
            out.heartbeat(now);
        }
        drain_accepted();  // after sending: a woken zombie acts on its stale view first
        if (now - last_tick >= tick_period) {
            last_tick = now;
            if (me.tick(now) == llts::ha::HaRole::STANDBY) {
                phase = Phase::STANDBY;
            }
        }
        if (phase == Phase::STANDBY) {
            if (me.maybe_take_over(now, timeout_ns)) {
                phase = Phase::FENCE_WAIT;
                last_tick = now;
            } else {
                cpu_relax();
            }
        }
        if (phase == Phase::FENCE_WAIT && me.gateway_fenced_for_me()) {
            drain_accepted();  // final: no older-epoch order can be admitted any more
            next_to_send = 0;
            phase = Phase::ACTIVE;
        }
    }
    return 0;
}

// ------------------------------------------------------------------------------------------
// Parent
// ------------------------------------------------------------------------------------------
struct ChaosConfig {
    uint32_t failovers{100};
    uint64_t hb_timeout_ns{5'000'000};
    uint64_t intent_interval_ns{50'000};
    uint64_t max_intents{200'000};
    uint64_t settle_ns{10'000'000};  // gap between a completed failover and the next fault
    uint64_t deadline_ns{400'000'000'000ULL};
    std::string self_exe{};
};

struct ChaosResult {
    bool setup_ok{false};
    uint64_t intents{0};
    uint64_t admitted{0};
    uint64_t duplicates{0};
    uint64_t missing{0};
    uint64_t epoch_regressions{0};  // order admitted with an epoch older than one admitted before
    uint64_t gate_rejected{0};      // stale-epoch orders refused by the gateway
    uint32_t failovers_injected{0};
    uint32_t kills{0};
    uint32_t stops{0};
    uint64_t final_epoch{0};
    std::vector<uint64_t> takeover_ns;      // fault -> new epoch CAS
    std::vector<uint64_t> first_order_ns;   // fault -> first order of the new epoch admitted
};

inline ChaosResult run_chaos(const ChaosConfig& cfg) {
    ChaosResult res;
    const unsigned tag = static_cast<unsigned>(::getpid());
    Names nm;
    nm.make(tag);
    ipc::ShmRegion shr;
    ipc::ShmSpmcRing intents, accepted;
    ipc::ShmSpscRing out[2];
    if (!shr.create(nm.shared, sizeof(HaShared), 0, false) || !intents.create(nm.intents, kLogSlots, 1) ||
        !accepted.create(nm.accepted, kLogSlots, 1) || !out[0].create(nm.out[0], kOutSlots, 1) ||
        !out[1].create(nm.out[1], kOutSlots, 1)) {
        return res;
    }
    auto* sh = new (shr.header()) HaShared{};
    if (!intents.producer_bind(static_cast<int32_t>(::getpid())) ||
        !accepted.producer_bind(static_cast<int32_t>(::getpid()))) {
        return res;
    }
    out[0].consumer_bind(static_cast<int32_t>(::getpid()));
    out[1].consumer_bind(static_cast<int32_t>(::getpid()));
    res.setup_ok = true;

    char tagbuf[16];
    std::snprintf(tagbuf, sizeof(tagbuf), "%u", tag);
    const std::string exe = cfg.self_exe.empty() ? self_path() : cfg.self_exe;
    auto spawn_node = [&](int node) {
        return spawn_exe(exe, {"--ha-core", tagbuf, std::to_string(node), std::to_string(cfg.hb_timeout_ns)});
    };
    pid_t pids[2] = {spawn_node(0), spawn_node(1)};
    bool stopped[2] = {false, false};

    llts::ha::FencingGate gate(&sh->blk);
    auto admit_count = std::make_unique<uint8_t[]>(kLogSlots + 1);
    uint64_t next_id = 1, last_admitted_epoch = 0;
    uint64_t last_intent_ns = 0;

    enum class Chaos { WAIT_ACTIVE, WAIT_FAILOVER } chaos = Chaos::WAIT_ACTIVE;
    uint64_t fault_ns = 0, fault_epoch = 0, settle_until = 0, cont_at = 0;
    int stopped_node = -1;
    const uint64_t t_start = sup::xproc_now_ns();
    uint64_t drain_deadline = 0;
    bool stuck_reported = false;

    auto gateway_step = [&](uint64_t now) {
        const uint64_t cur = gate.current_epoch();
        for (int n = 0; n < 2; ++n) {
            protocol::OrderIntent o{};
            for (int k = 0; k < 256 && out[n].try_pop(o); ++k) {
                const uint64_t ep = llts::ha::fence_epoch_of(o.header.seq);
                if (!gate.admit(ep)) {
                    continue;
                }
                if (ep < last_admitted_epoch) {
                    ++res.epoch_regressions;
                }
                last_admitted_epoch = ep;
                const uint64_t id = o.client_order_id;
                if (id == 0 || id > kLogSlots) {
                    continue;
                }
                if (admit_count[id] != 0) {
                    ++res.duplicates;
                }
                if (admit_count[id] < 255) {
                    ++admit_count[id];
                }
                ++res.admitted;
                protocol::OrderIntent a{};
                a.header = protocol::make_header<protocol::OrderIntent>(res.admitted, now);
                a.client_order_id = id;
                (void)accepted.publish(a);
                if (chaos == Chaos::WAIT_FAILOVER && ep > fault_epoch) {
                    res.first_order_ns.push_back(now - fault_ns);
                    const uint64_t tk = sh->blk.last_takeover_ns.load(std::memory_order_relaxed);
                    res.takeover_ns.push_back(tk > fault_ns ? tk - fault_ns : 0);
                    chaos = Chaos::WAIT_ACTIVE;
                    settle_until = now + cfg.settle_ns;
                    ++res.failovers_injected;
                }
            }
        }
        // every order admitted so far is in the accepted log; from now on admit() refuses
        // anything older than `cur`
        gate.publish_fenced(cur);
    };

    while (true) {
        const uint64_t now = sup::xproc_now_ns();
        // strategy
        if (res.intents < cfg.max_intents && drain_deadline == 0 && now - last_intent_ns >= cfg.intent_interval_ns) {
            protocol::OrderIntent in{};
            in.header = protocol::make_header<protocol::OrderIntent>(next_id, now);
            in.client_order_id = next_id++;
            (void)intents.publish(in);
            ++res.intents;
            last_intent_ns = now;
        }
        gateway_step(now);
        // reap / respawn
        for (int n = 0; n < 2; ++n) {
            int st = 0;
            if (pids[n] > 0 && ::waitpid(pids[n], &st, WNOHANG) == pids[n]) {
                (void)out[n].recover_after_producer_crash();
                pids[n] = spawn_node(n);
                stopped[n] = false;
            }
        }
        if (stopped_node >= 0 && now >= cont_at && chaos == Chaos::WAIT_ACTIVE) {
            ::kill(pids[stopped_node], SIGCONT);
            stopped[stopped_node] = false;
            stopped_node = -1;
        }
        if (chaos == Chaos::WAIT_FAILOVER && now - fault_ns > 2'000'000'000ULL && !stuck_reported) {
            stuck_reported = true;
            std::fprintf(stderr,
                         "  [ha] failover not complete after 2 s: epoch=%llu gate_fenced=%llu owner_pid=%d hb_age=%.1fms "
                         "last_admitted_epoch=%llu pids=%d/%d stopped=%d/%d ready=%u/%u out_used=%zu/%zu\n",
                         static_cast<unsigned long long>(sh->blk.fencing_epoch.load()),
                         static_cast<unsigned long long>(sh->blk.gate_fenced.load()), llts::ha::owner_pid(sh->blk.primary_owner.load()),
                         static_cast<double>(now - sh->blk.primary_hb_ns.load()) / 1e6,
                         static_cast<unsigned long long>(last_admitted_epoch), pids[0], pids[1], stopped[0] ? 1 : 0,
                         stopped[1] ? 1 : 0, sh->ready[0].load(), sh->ready[1].load(), out[0].used_slots(),
                         out[1].used_slots());
        }
        // chaos
        if (drain_deadline == 0) {
            // Stop injecting once the intent budget is nearly spent: a failover is only
            // observable through new orders of the new epoch.
            if (res.failovers_injected >= cfg.failovers || now - t_start > cfg.deadline_ns ||
                (chaos == Chaos::WAIT_ACTIVE && res.intents + 2'000 >= cfg.max_intents)) {
                drain_deadline = now + 20'000'000'000ULL;
            } else if (chaos == Chaos::WAIT_ACTIVE && now >= settle_until && stopped_node < 0 &&
                       sh->ready[0].load() != 0 && sh->ready[1].load() != 0 &&
                       last_admitted_epoch == gate.current_epoch() && last_admitted_epoch != 0) {
                const uint64_t owner = sh->blk.primary_owner.load();
                const int32_t ppid = llts::ha::owner_epoch(owner) == gate.current_epoch() ? llts::ha::owner_pid(owner) : -1;
                int victim = -1;
                for (int n = 0; n < 2; ++n) {
                    victim = (pids[n] == ppid) ? n : victim;
                }
                const int other = victim < 0 ? 0 : 1 - victim;
                if (victim >= 0 && pids[other] > 0 && !stopped[other]) {
                    fault_epoch = gate.current_epoch();
                    fault_ns = sup::xproc_now_ns();
                    if ((res.kills + res.stops) % 2 == 0) {
                        ::kill(pids[victim], SIGKILL);
                        int st = 0;
                        (void)::waitpid(pids[victim], &st, 0);
                        (void)out[victim].recover_after_producer_crash();
                        sh->ready[victim].store(0);
                        pids[victim] = spawn_node(victim);
                        ++res.kills;
                    } else {
                        ::kill(pids[victim], SIGSTOP);
                        stopped[victim] = true;
                        stopped_node = victim;
                        cont_at = fault_ns + cfg.hb_timeout_ns * 3;
                        ++res.stops;
                    }
                    chaos = Chaos::WAIT_FAILOVER;
                    stuck_reported = false;
                }
            }
        } else {
            if (stopped_node >= 0) {
                ::kill(pids[stopped_node], SIGCONT);
                stopped_node = -1;
            }
            uint64_t acc_unique = 0;
            for (uint64_t id = 1; id < next_id; ++id) {
                acc_unique += admit_count[id] != 0 ? 1U : 0U;
            }
            if (acc_unique == res.intents || now > drain_deadline) {
                res.missing = res.intents - acc_unique;
                break;
            }
            // rescan is O(n): do it rarely
            for (int k = 0; k < 2000; ++k) {
                gateway_step(sup::xproc_now_ns());
            }
        }
    }
    sh->stop.store(1, std::memory_order_release);
    for (int n = 0; n < 2; ++n) {
        if (pids[n] > 0) {
            ::kill(pids[n], SIGCONT);
            (void)wait_exit(pids[n]);
        }
    }
    res.gate_rejected = sh->blk.gate_rejected_stale.load();
    res.final_epoch = sh->blk.fencing_epoch.load();
    ipc::ShmRegion::unlink(nm.shared);
    ipc::ShmRegion::unlink(nm.intents);
    ipc::ShmRegion::unlink(nm.accepted);
    ipc::ShmRegion::unlink(nm.out[0]);
    ipc::ShmRegion::unlink(nm.out[1]);
    return res;
}

inline uint64_t pct(std::vector<uint64_t> v, double p) {
    if (v.empty()) {
        return 0;
    }
    std::sort(v.begin(), v.end());
    const auto idx = static_cast<std::size_t>(p * static_cast<double>(v.size() - 1U));
    return v[idx];
}

}  // namespace llts::test::ha
