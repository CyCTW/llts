// llts_node — Phase 3 multi-process trading node.
//
//   llts_node supervisor [--run-dir DIR] [--tag HEX] [--duration-ms N] [--spin] [--chaos] [--split-gateway-rx]
//                        [--md-rate STEPS_PER_SEC] [--quote-interval-us N]
//                        [--md-min-messages N] [--md-min-samples N]
//                        [--kill-drill N] [--strategy-kill-drill K] [--strategy-leash-ms MS]
//   llts_node worker <role-slot> <tag> <run-dir>          (spawned by the supervisor)
//   llts_node hw-sim <shm-prefix>                          (Phase 5 ShmDevice: HAL device process)
//
// Phase 4 options:
//   --md-rate N            exchange-sim runs a true open-loop schedule of N flow steps/s: no
//                          schedule reset when behind, every ITCH message carries its *scheduled*
//                          time, md-gw measures scheduled -> applied-to-book latency (HDR).
//   --quote-interval-us N  per-strategy minimum gap between new quotes (order-rate throttle).
//   --kill-drill N         N emergency stops (alternating ctrl path / out-of-band SHM gate),
//                          each timed until BOTH ord-gw exit gates observe TRADING=LOCKED.
//   --strategy-kill-drill K  K x kill -9 strategy0; strategy-1 T2T P50/P99 inside vs outside
//                          the fault windows.
//   --md-min-messages N / --md-min-samples N  wait for event counts before draining a timed soak.
//   --strategy-leash-ms MS heartbeat watchdog timeout for strategies (default 250 ms).
//
// The supervisor creates every SHM segment (Stage 0), starts the workers in Stage 1..5 order,
// runs the zero-syscall heartbeat watchdog, and applies the per-role crash policy:
//   strategy  -> core mass-cancels that strategy, ring epoch bump, restart, re-arm
//   core      -> trading LOCKED (ord-gw cancel-only, sessions stay up), restart, replay,
//                reconcile, re-arm
//   md-gw     -> book STALE, ring epoch bump, restart, snapshot resync
//   ord-gw    -> restart, re-logon (FIX sequence numbers persisted in SHM), reconcile venue
//   journald / telemetryd / ctrl -> restart only

#include <spawn.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdarg>
#include <new>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#endif

#include "llts/hal/shm_device.hpp"
#include "llts/core/multi_strategy_core.hpp"
#include "llts/exec/gateway_inbox.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/smart_order_router.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/ha/ha_fencing.hpp"
#include "llts/loadgen/open_loop.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/md/ab_feed_arbiter.hpp"
#include "llts/md/gap_recovery_manager.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/persistence/mmap_segmented_journal.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/sim/fix_venue_simulator.hpp"
#include "llts/supervisor/node_control.hpp"
#include "llts/telemetry/latency_histogram.hpp"

extern char** environ;

namespace {

using namespace llts;
using sup::NodeControl;
using sup::ProcSlot;
using sup::ProcState;
using sup::Role;
using sup::xproc_now_ns;

constexpr std::size_t kMdPipeBytes = 1U << 20;
constexpr std::size_t kSnapReqBytes = 1U << 16;
constexpr std::size_t kSnapRespBytes = 1U << 22;
constexpr std::size_t kVenuePipeBytes = 1U << 21;
constexpr std::size_t kMarketSlots = 1U << 14;
constexpr std::size_t kIntentSlots = 1U << 12;
constexpr std::size_t kFillSlots = 1U << 13;
constexpr std::size_t kOrderSlots = 1U << 13;
constexpr std::size_t kExecSlots = 1U << 14;
constexpr std::size_t kJournalTapSlots = 1U << 16;
constexpr std::size_t kCmdSlots = 1U << 8;

constexpr uint32_t kMdDropPpm = 10'000;  // 1% independent loss per line
constexpr uint64_t kFlowIntervalNs = 20'000;

// ---------------------------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------------------------
struct Names {
    sup::ShmNames n{};
    char buf[48]{};
    const char* get(const char* suffix) {
        n.make(buf, sizeof(buf), suffix);
        return buf;
    }
    const char* get(const char* suffix, unsigned idx) {
        n.make_idx(buf, sizeof(buf), suffix, idx);
        return buf;
    }
};

void sleep_us(unsigned us) { ::usleep(us); }

struct WorkerCtx {
    NodeControl* nc{nullptr};
    ProcSlot* slot{nullptr};
    std::size_t slot_idx{0};
    Names names{};
    std::string run_dir;
    bool spin{false};
    uint32_t idle_loops{0};

    void heartbeat() noexcept { slot->heartbeat_ns.store(xproc_now_ns(), std::memory_order_relaxed); }
    void set_ready() noexcept {
        slot->ready_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        slot->state.store(static_cast<uint32_t>(ProcState::READY), std::memory_order_release);
    }
    [[nodiscard]] bool stop() const noexcept { return nc->shutdown.load(std::memory_order_acquire) != 0; }
    void idle(bool did_work) noexcept {
        if (did_work) {
            idle_loops = 0;
            return;
        }
        if (spin) {
            cpu_relax();
            return;
        }
        if (++idle_loops > 256) {
            sleep_us(20);
            idle_loops = 0;
        } else {
            cpu_relax();
        }
    }
    void stat(std::size_t i, uint64_t v) noexcept { slot->stat[i].store(v, std::memory_order_relaxed); }
};

template <typename Ring>
bool attach_ring(Ring& r, const char* name) {
    for (int i = 0; i < 200; ++i) {
        if (r.attach(name) == ipc::AttachStatus::OK) {
            return true;
        }
        sleep_us(5000);
    }
    std::fprintf(stderr, "[llts] attach failed: %s\n", name);
    return false;
}

template <typename Ev>
void push_blocking(ipc::ShmSpscRing& r, const Ev& ev, WorkerCtx& w) {
    while (!r.try_push(ev)) {
        if (w.stop()) {
            return;
        }
        w.heartbeat();
        cpu_relax();
    }
}

void pipe_write_blocking(ipc::ShmBytePipe& p, const void* d, std::size_t n, uint32_t tag = 0) {
    for (int spins = 0; !p.write(d, n, tag); ++spins) {
        if (spins > 2'000'000) {
            return;  // peer gone for good: drop (counts as wire loss)
        }
        cpu_relax();
    }
}

void pipe_send_cb(void* ctx, const char* data, std::size_t len) {
    pipe_write_blocking(*static_cast<ipc::ShmBytePipe*>(ctx), data, len);
}

protocol::ControlCommand make_cmd(protocol::ControlCmdType t, uint32_t target, uint8_t scope, uint64_t id) {
    protocol::ControlCommand c{};
    c.header = protocol::make_header<protocol::ControlCommand>(id, xproc_now_ns());
    c.command_id = id;
    c.cmd_type = static_cast<uint16_t>(t);
    c.target_id = target;
    c.scope = scope;
    return c;
}

// ---------------------------------------------------------------------------------------------
// exchange-sim: OUCH venue 0 + FIX venue 1, MoldUDP64 A/B lines with independent 1% loss,
// L3 snapshot service for md-gw recovery.
// ---------------------------------------------------------------------------------------------
struct SnapHdrWire {
    uint64_t as_of_seq;
    int64_t last_px;
    int64_t last_qty;
    int64_t total_volume;
    uint32_t instrument;
    uint32_t n_orders;
};

struct SnapOrderWire {
    uint64_t ref;
    int64_t price;
    int64_t qty;
    uint8_t side;
    uint8_t pad[7];
};

int run_exchange_sim(WorkerCtx& w) {
    ipc::ShmBytePipe md_a, md_b, snq, sns, vi[2], vo[2];
    if (!attach_ring(md_a, w.names.get(sup::kShmMdLineA)) || !attach_ring(md_b, w.names.get(sup::kShmMdLineB)) ||
        !attach_ring(snq, w.names.get(sup::kShmSnapReq)) || !attach_ring(sns, w.names.get(sup::kShmSnapResp))) {
        return 2;
    }
    for (unsigned v = 0; v < 2; ++v) {
        if (!attach_ring(vi[v], w.names.get(sup::kShmVenueIn, v)) || !attach_ring(vo[v], w.names.get(sup::kShmVenueOut, v))) {
            return 2;
        }
    }
    auto v0 = std::make_unique<sim::ExchangeSimulator>(sup::kInstrument);
    auto v1 = std::make_unique<sim::FixVenueSimulator>(sup::kInstrument);
    sim::FastPrng rng_a(0xA11CE ^ w.nc->boot_epoch);
    sim::FastPrng rng_b(0xB0B ^ (w.nc->boot_epoch << 8));
    uint64_t md_packets = 0, drop_a = 0, drop_b = 0, drop_both = 0, snaps = 0;

    uint64_t sim_msgs = 0, lost_both_msgs = 0, pipe_full = 0;
    v0->set_sinks(
        [&](const uint8_t* d, std::size_t n) {
            ++md_packets;
            const uint16_t cnt = n >= 20 ? common::load_be16(d + 18) : 0;
            const uint64_t msgs = (cnt == 0xFFFFU) ? 0U : cnt;
            sim_msgs += msgs;
            const bool da = rng_a.uniform(1'000'000) < kMdDropPpm;
            const bool db = rng_b.uniform(1'000'000) < kMdDropPpm;
            drop_a += da ? 1U : 0U;
            drop_b += db ? 1U : 0U;
            drop_both += (da && db) ? 1U : 0U;
            bool got_a = false, got_b = false;
            if (!da) {
                got_a = md_a.write(d, n);  // UDP semantics: full buffer == loss
                pipe_full += got_a ? 0U : 1U;
            }
            if (!db) {
                got_b = md_b.write(d, n);
                pipe_full += got_b ? 0U : 1U;
            }
            if (!got_a && !got_b) {
                lost_both_msgs += msgs;  // neither line carries it: only snapshot recovery helps
            }
        },
        [&](const uint8_t* d, std::size_t n) { pipe_write_blocking(vo[0], d, n); });
    v1->set_transport(&vo[1], &pipe_send_cb);

    // Exchange-side truth for client orders (drop copy): net fills, acks, duplicates, live.
    struct Truth {
        int64_t net{0};
        uint64_t acks{0};
        uint64_t dups{0};
        std::unordered_set<uint64_t> acked;
        std::unordered_map<uint64_t, int64_t> live;
    };
    Truth truth[2];
    auto on_dc = [&](unsigned v, const sim::ExchangeSimulator::DropCopyRecord& r) {
        Truth& t = truth[v];
        switch (r.exec_type) {
            case protocol::ExecType::NEW_ACK:
                if (!t.acked.insert(r.client_order_id).second) {
                    ++t.dups;
                }
                ++t.acks;
                if (r.leaves_qty > 0) {
                    t.live[r.client_order_id] = r.leaves_qty;
                }
                break;
            case protocol::ExecType::PARTIAL_FILL:
            case protocol::ExecType::FILL:
                t.net += r.side == protocol::Side::BUY ? r.exec_qty : -r.exec_qty;
                if (r.leaves_qty == 0) {
                    t.live.erase(r.client_order_id);
                } else {
                    t.live[r.client_order_id] = r.leaves_qty;
                }
                break;
            case protocol::ExecType::CANCELED:
            case protocol::ExecType::REJECTED:
            case protocol::ExecType::EXPIRED:
                t.live.erase(r.client_order_id);
                break;
            default:
                break;
        }
    };
    v0->set_record_drop_copy(false);
    v0->set_drop_copy_sink([&](const sim::ExchangeSimulator::DropCopyRecord& r) { on_dc(0, r); });
    v1->engine().set_drop_copy_sink([&](const sim::ExchangeSimulator::DropCopyRecord& r) { on_dc(1, r); });

    sim::SyntheticFlowGenerator flow0(sim::SyntheticFlowConfig{sup::kInstrument, 100'000, 1, 0x5EED0001ULL});
    sim::SyntheticFlowGenerator flow1(sim::SyntheticFlowConfig{sup::kInstrument, 100'000, 1, 0x5EED0002ULL});
    uint64_t now = xproc_now_ns();
    flow0.seed_initial_book(*v0, now);
    flow1.seed_initial_book(v1->engine(), now);

    w.set_ready();
    uint64_t next_flow = xproc_now_ns();
    uint64_t next_pub = 0, next_fix_timer = 0, flow_steps = 0;
    // Phase 4 open-loop schedule (--md-rate): fixed-rate, never reset, ITCH time = scheduled time.
    const uint64_t md_rate = w.nc->md_rate_steps_per_sec;
    loadgen::OpenLoopSchedule sched(loadgen::ScheduleConfig{.pattern = loadgen::ArrivalPattern::FIXED_RATE,
                                                            .rate_per_sec = md_rate == 0 ? 1 : md_rate,
                                                            .start_ns = xproc_now_ns()});
    uint64_t next_sched = sched.next();
    uint64_t max_lag = 0, late_steps = 0;
    uint64_t next_idle_hb = 0;
    std::vector<uint8_t> snapbuf;
    // One extra pass after shutdown so the final ledger is published (summary / tests).
    for (bool last_pass = false; !last_pass;) {
        last_pass = w.stop();
        bool work = false;
        now = xproc_now_ns();
        w.heartbeat();
        if (md_rate > 0) {
            // True open loop: every due step runs (catch-up bursts allowed), stamped with its
            // scheduled time, so any generator/consumer backlog shows up as latency downstream.
            for (int k = 0; k < 256 && next_sched <= now && w.nc->sim_pause.load(std::memory_order_relaxed) == 0; ++k) {
                const uint64_t lag = now - next_sched;
                max_lag = lag > max_lag ? lag : max_lag;
                late_steps += lag > 10'000 ? 1U : 0U;
                flow0.step(*v0, next_sched);
                if ((++flow_steps & 31U) == 0) {
                    flow1.step(v1->engine(), next_sched);
                }
                next_sched = sched.next();
                work = true;
            }
        } else if (now >= next_flow) {
            flow0.step(*v0, now);
            if ((++flow_steps & 3U) == 0) {
                flow1.step(v1->engine(), now);
            }
            next_flow += kFlowIntervalNs;
            if (now > next_flow + 1'000'000) {
                next_flow = now;  // fell >1 ms behind: open-loop schedule resets instead of bursting
            }
            work = true;
        }
        const bool frozen = w.nc->sim_pause.load(std::memory_order_acquire) != 0;
        if (frozen && now >= next_idle_hb) {
            // Drain: MoldUDP64 idle heartbeat (next sequence number) on both lines, so md-gw can
            // see - and declare - a loss of the last packets before the feed went quiet.
            v0->emit_md_heartbeat();
            next_idle_hb = now + 1'000'000;
        }
        std::size_t len = 0;
        uint32_t tag = 0;
        for (unsigned v = 0; v < 2 && !frozen; ++v) {
            for (int k = 0; k < 64; ++k) {
                const uint8_t* p = vi[v].peek(len, tag);
                if (p == nullptr) {
                    break;
                }
                if (v == 0) {
                    (void)v0->on_client_wire_bytes(p, len, now);
                } else {
                    v1->on_client_bytes(p, len, now);
                }
                vi[v].consume(len);
                work = true;
            }
        }
        if (const uint8_t* p = snq.peek(len, tag); p != nullptr) {
            snq.consume(len);
            const auto snap = v0->capture_l3_snapshot();
            SnapHdrWire h{snap.as_of_seq, snap.last_trade_price_ticks, snap.last_trade_qty, snap.total_volume,
                          snap.instrument_id, static_cast<uint32_t>(snap.orders.size())};
            pipe_write_blocking(sns, &h, sizeof(h), 1);
            std::array<SnapOrderWire, 128> chunk{};
            std::size_t c = 0;
            for (const auto& o : snap.orders) {
                chunk[c++] = SnapOrderWire{o.exchange_order_ref, o.price_ticks, o.qty, static_cast<uint8_t>(o.side), {}};
                if (c == chunk.size()) {
                    pipe_write_blocking(sns, chunk.data(), c * sizeof(SnapOrderWire), 2);
                    c = 0;
                }
            }
            if (c > 0) {
                pipe_write_blocking(sns, chunk.data(), c * sizeof(SnapOrderWire), 2);
            }
            const uint8_t end = 1;
            pipe_write_blocking(sns, &end, 1, 3);
            ++snaps;
            work = true;
        }
        if (now >= next_fix_timer) {
            v1->on_timer(now);
            next_fix_timer = now + 100'000'000;
        }
        if (now >= next_pub || last_pass) {
            w.stat(sup::stat::kSimMdPackets, md_packets);
            w.stat(sup::stat::kSimDropA, drop_a);
            w.stat(sup::stat::kSimDropB, drop_b);
            w.stat(sup::stat::kSimDropBoth, drop_both);
            w.stat(sup::stat::kSimSnapshotsServed, snaps);
            w.nc->sim_msgs.store(sim_msgs, std::memory_order_relaxed);
            w.nc->sim_packets.store(md_packets, std::memory_order_relaxed);
            w.nc->sim_lost_both_msgs.store(lost_both_msgs, std::memory_order_relaxed);
            w.nc->sim_pipe_full.store(pipe_full, std::memory_order_relaxed);
            w.nc->sim_max_lag_ns.store(max_lag, std::memory_order_relaxed);
            w.nc->sim_late_steps.store(late_steps, std::memory_order_relaxed);
            for (unsigned v = 0; v < 2; ++v) {
                w.nc->venue_net_fill[v].store(truth[v].net, std::memory_order_relaxed);
                w.nc->venue_acks[v].store(truth[v].acks, std::memory_order_relaxed);
                w.nc->venue_duplicate_orders[v].store(truth[v].dups, std::memory_order_relaxed);
                w.nc->venue_live_client_orders[v].store(truth[v].live.size(), std::memory_order_relaxed);
            }
            next_pub = now + 1'000'000;
            if (frozen) {
                // Counters above are final (no flow, no client orders): release them.
                w.nc->sim_frozen.store(1, std::memory_order_release);
            }
        }
        w.idle(work);
    }
    return 0;
}

// ---------------------------------------------------------------------------------------------
// md-gw: A/B arbitration -> gap recovery -> L3 book -> 256B MarketBook5Snapshot on SPMC ring
// ---------------------------------------------------------------------------------------------
int run_md_gw(WorkerCtx& w) {
    ipc::ShmBytePipe md_a, md_b, snq, sns;
    ipc::ShmSpmcRing mkt;
    if (!attach_ring(md_a, w.names.get(sup::kShmMdLineA)) || !attach_ring(md_b, w.names.get(sup::kShmMdLineB)) ||
        !attach_ring(snq, w.names.get(sup::kShmSnapReq)) || !attach_ring(sns, w.names.get(sup::kShmSnapResp)) ||
        !attach_ring(mkt, w.names.get(sup::kShmMarket))) {
        return 2;
    }
    if (!mkt.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    auto arb = std::make_unique<md::AbFeedArbiter<>>();
    auto book = std::make_unique<md::L3OrderBook<65536, 131072>>();
    auto risk = std::make_unique<risk::InlinePreTradeRisk<>>();
    auto gap = std::make_unique<md::GapRecoveryManager<4096>>(sup::kInstrument);
    book->clear(sup::kInstrument, 1);
    // Start by draining whatever is already queued on the lines (stale backlog).
    arb->reset(1);

    uint64_t publish_seq = 0, published = 0, snaps_applied = 0;
    uint64_t snap_req_ns = 0;
    bool snap_inflight = false;
    sim::ExchangeSimulator::VenueL3Snapshot pending{};
    uint64_t recv_ns = 0;

    auto md_lat = std::make_unique<telemetry::LatencyHistogram>();
    auto downstream = [&](const uint8_t* d, std::size_t n) noexcept {
        if (gap->on_mold_datagram(d, n, recv_ns, *book, *risk)) {
            auto snap = book->to_book5_snapshot(++publish_seq, recv_ns, 0, protocol::FLAG_END_OF_PACKET);
            (void)mkt.publish(snap);
            ++published;
        }
        // Open-loop latency: ITCH timestamp of the first message (= scheduled time under
        // --md-rate) -> applied to the book. 48-bit ns timestamps: subtract modulo 2^48.
        if (n >= 28 && common::load_be16(d + 18) != 0 && common::load_be16(d + 18) != 0xFFFFU) {
            constexpr uint64_t kMask48 = (1ULL << 48) - 1U;
            const uint64_t ts = common::load_be48(d + 22 + 5);
            const uint64_t lat = (xproc_now_ns() - ts) & kMask48;
            if (lat < (1ULL << 40)) {
                md_lat->record(lat);
            }
        }
    };

    uint64_t next_pub = 0, md_pub_ticks = 0;
    bool ready = false;
    while (!w.stop()) {
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        mkt.heartbeat(now);
        std::size_t len = 0;
        uint32_t tag = 0;
        for (int k = 0; k < 32; ++k) {
            bool any = false;
            if (const uint8_t* p = md_a.peek(len, tag); p != nullptr) {
                recv_ns = xproc_now_ns();
                arb->on_packet(md::FeedLine::A, p, len, recv_ns, downstream);
                md_a.consume(len);
                any = true;
            }
            if (const uint8_t* p = md_b.peek(len, tag); p != nullptr) {
                recv_ns = xproc_now_ns();
                arb->on_packet(md::FeedLine::B, p, len, recv_ns, downstream);
                md_b.consume(len);
                any = true;
            }
            if (!any) {
                break;
            }
            work = true;
        }
        // on_packet() above may have opened a gap *after* the start of this batch.
        // Polling with the earlier time would underflow the unsigned elapsed time.
        recv_ns = xproc_now_ns();
        arb->poll(recv_ns, downstream);

        // Snapshot recovery (both lines missed the same range, or fresh start mid-stream).
        if (gap->needs_snapshot() && (!snap_inflight || now - snap_req_ns > 200'000'000ULL)) {
            const uint8_t req = 1;
            if (snq.write(&req, 1, 0)) {
                snap_inflight = true;
                snap_req_ns = now;
                pending = {};
            }
        }
        while (const uint8_t* p = sns.peek(len, tag)) {
            if (tag == 1 && len == sizeof(SnapHdrWire)) {
                SnapHdrWire h{};
                std::memcpy(&h, p, sizeof(h));
                pending = {};
                pending.as_of_seq = h.as_of_seq;
                pending.instrument_id = h.instrument;
                pending.last_trade_price_ticks = h.last_px;
                pending.last_trade_qty = h.last_qty;
                pending.total_volume = h.total_volume;
                pending.orders.reserve(h.n_orders);
            } else if (tag == 2) {
                const std::size_t n = len / sizeof(SnapOrderWire);
                for (std::size_t i = 0; i < n; ++i) {
                    SnapOrderWire o{};
                    std::memcpy(&o, p + i * sizeof(SnapOrderWire), sizeof(o));
                    pending.orders.push_back({o.ref, static_cast<protocol::Side>(o.side), o.price, o.qty});
                }
            } else if (tag == 3) {
                snap_inflight = false;
                if (gap->needs_snapshot() && gap->apply_venue_snapshot(pending, now, *book, *risk)) {
                    ++snaps_applied;
                    arb->resync(gap->expected_seq());
                    auto snap = book->to_book5_snapshot(++publish_seq, now, 0, protocol::FLAG_END_OF_PACKET);
                    (void)mkt.publish(snap);
                    ++published;
                }
            }
            sns.consume(len);
            work = true;
        }
        const bool valid = gap->is_book_valid();
        w.nc->md_synced.store(valid ? 1U : 0U, std::memory_order_relaxed);
        if (valid && !ready) {
            ready = true;
            w.set_ready();
        }
        if (now >= next_pub) {
            const auto& st = arb->stats();
            w.stat(sup::stat::kMdForwarded, st.msgs_forwarded);
            w.stat(sup::stat::kMdGapsFilled, st.single_line_gaps_filled);
            w.stat(sup::stat::kMdGapsDeclared, st.gaps_declared);
            w.stat(sup::stat::kMdSnapshotsApplied, snaps_applied);
            w.stat(sup::stat::kMdPublished, published);
            w.stat(sup::stat::kMdLineAWins, st.line[0].msgs_won);
            w.stat(sup::stat::kMdLineBWins, st.line[1].msgs_won);
            w.nc->md_fwd_msgs.store(st.msgs_forwarded, std::memory_order_relaxed);
            w.nc->md_gap_msgs.store(st.gap_msgs_declared, std::memory_order_relaxed);
            w.nc->md_snapshots.store(snaps_applied, std::memory_order_relaxed);
            w.nc->md_snap_skipped_msgs.store(st.snapshot_skipped_msgs, std::memory_order_relaxed);
            w.nc->md_dup_msgs.store(st.line[0].msgs_duplicate + st.line[1].msgs_duplicate, std::memory_order_relaxed);
            if ((++md_pub_ticks & 15U) == 0) {
                w.nc->md_lat_count.store(md_lat->count(), std::memory_order_relaxed);
                w.nc->md_lat_p50.store(md_lat->percentile(50.0), std::memory_order_relaxed);
                w.nc->md_lat_p99.store(md_lat->percentile(99.0), std::memory_order_relaxed);
                w.nc->md_lat_p999.store(md_lat->percentile(99.9), std::memory_order_relaxed);
                w.nc->md_lat_p9999.store(md_lat->percentile(99.99), std::memory_order_relaxed);
                w.nc->md_lat_max.store(md_lat->max_ns(), std::memory_order_relaxed);
            }
            next_pub = now + 1'000'000;
        }
        w.idle(work);
    }
    // Final ledger for the summary: what was accounted for up to shutdown, not up to 1 ms before.
    const auto& st = arb->stats();
    w.nc->md_fwd_msgs.store(st.msgs_forwarded, std::memory_order_relaxed);
    w.nc->md_gap_msgs.store(st.gap_msgs_declared, std::memory_order_relaxed);
    w.nc->md_snapshots.store(snaps_applied, std::memory_order_relaxed);
    w.nc->md_snap_skipped_msgs.store(st.snapshot_skipped_msgs, std::memory_order_relaxed);
    return 0;
}

// ---------------------------------------------------------------------------------------------
// strategy: reads SPMC market ring, quotes, writes intents to its own SPSC ring.
//   strategy 0: passive market maker one tick behind the touch
//   strategy 1: joins the touch and periodically sends an aggressive IOC that would trade
//               against strategy 0's quotes -> exercised by cross-strategy STP in core
// ---------------------------------------------------------------------------------------------
int run_strategy(WorkerCtx& w, unsigned sid) {
    ipc::ShmSpmcRing mkt;
    ipc::ShmSpscRing intents, fills;
    if (!attach_ring(mkt, w.names.get(sup::kShmMarket)) || !attach_ring(intents, w.names.get(sup::kShmIntent, sid)) ||
        !attach_ring(fills, w.names.get(sup::kShmFill, sid))) {
        return 2;
    }
    if (!intents.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    fills.consumer_bind(static_cast<int32_t>(::getpid()));
    const auto gen = static_cast<uint8_t>(w.slot->generation.load() & 63U);
    exec::OrderIdGenerator ids(gen, static_cast<uint8_t>(sid), 0, 1);
    auto cur = mkt.cursor_at_latest();

    struct Local {
        uint64_t clord;
        int64_t price;
        uint8_t side;
        bool live;
        bool cancel_sent;
    };
    std::array<Local, 64> book{};
    uint64_t intents_sent = 0, snaps = 0, reports = 0, tick = 0;
    sim::FastPrng rng(0xC0FFEE + sid * 7919U + gen);

    auto live_count = [&](uint8_t side) {
        int n = 0;
        for (const auto& o : book) {
            n += (o.live && o.side == side && !o.cancel_sent) ? 1 : 0;
        }
        return n;
    };
    auto send = [&](uint8_t action, uint64_t clord, uint8_t side, int64_t px, int64_t qty, uint8_t tif,
                    const protocol::EventHeader& trig) {
        protocol::OrderIntent in{};
        in.header = protocol::make_header<protocol::OrderIntent>(trig.seq, trig.ts_ns, 0);
        in.client_order_id = clord;
        in.orig_client_order_id = action == static_cast<uint8_t>(protocol::OrderAction::CANCEL) ? clord : 0;
        in.price_ticks = px;
        in.qty = qty;
        in.instrument_id = sup::kInstrument;
        in.side = side;
        in.action = action;
        in.tif = tif;
        in.strategy_id = static_cast<uint8_t>(sid);
        if (intents.try_push(in)) {
            ++intents_sent;
            return true;
        }
        return false;
    };

    bool ready = false;
    uint64_t next_pub = 0, last_quote_ns = 0;
    alignas(64) protocol::MarketBook5Snapshot snap{};
    while (!w.stop()) {
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        intents.heartbeat(now);
        protocol::ExecutionReport r{};
        while (fills.try_pop(r)) {
            ++reports;
            for (auto& o : book) {
                if (o.live && o.clord == r.client_order_id) {
                    const auto et = static_cast<protocol::ExecType>(r.exec_type);
                    if (et == protocol::ExecType::FILL || et == protocol::ExecType::CANCELED ||
                        et == protocol::ExecType::REJECTED || et == protocol::ExecType::EXPIRED) {
                        o.live = false;
                    } else if (et == protocol::ExecType::CANCEL_REJECTED) {
                        o.cancel_sent = false;
                    }
                }
            }
            work = true;
        }
        std::size_t bytes = 0;
        bool have = false;
        for (int k = 0; k < 256; ++k) {
            const Status st = mkt.try_read(cur, &snap, sizeof(snap), bytes);
            if (st == Status::OK) {
                have = bytes == sizeof(snap);
                continue;
            }
            if (st == Status::OVERRUN || st == Status::EPOCH_CHANGED) {
                mkt.resync(cur);  // slow consumer / md-gw restarted: jump to latest
            }
            break;
        }
        if (have) {
            ++snaps;
            work = true;
        }
        if (!ready && snaps >= 20) {
            ready = true;
            w.set_ready();
        }
        const bool may_trade = ready && w.nc->trading_state.load(std::memory_order_acquire) ==
                                            static_cast<uint32_t>(sup::TradingState::ARMED) &&
                               w.nc->quiesce.load(std::memory_order_relaxed) == 0;
        if (have && may_trade && snap.bid_levels > 0 && snap.ask_levels > 0 &&
            (snap.header.flags & protocol::FLAG_STALE) == 0) {
            ++tick;
            const int64_t bid = snap.bids[0].price_ticks;
            const int64_t ask = snap.asks[0].price_ticks;
            const auto BUY = static_cast<uint8_t>(protocol::Side::BUY);
            const auto SELL = static_cast<uint8_t>(protocol::Side::SELL);
            const auto DAY = static_cast<uint8_t>(protocol::TimeInForce::DAY);
            const auto NEW = static_cast<uint8_t>(protocol::OrderAction::NEW);
            const auto CXL = static_cast<uint8_t>(protocol::OrderAction::CANCEL);
            // Cancel stale quotes (> 3 ticks from the touch)
            for (auto& o : book) {
                if (o.live && !o.cancel_sent) {
                    const int64_t ref = o.side == BUY ? bid : ask;
                    if (o.price > ref + 3 || o.price < ref - 3) {
                        if (send(CXL, o.clord, o.side, o.price, 0, DAY, snap.header)) {
                            o.cancel_sent = true;
                        }
                    }
                }
            }
            const int64_t off = sid == 0 ? 1 : 0;
            const uint64_t qgap = w.nc->strat_quote_interval_ns;
            auto place = [&](uint8_t side, int64_t px, int64_t qty, uint8_t tif) {
                if (qgap != 0) {
                    if (now - last_quote_ns < qgap) {
                        return;  // Phase 4 order-rate throttle (--quote-interval-us)
                    }
                    last_quote_ns = now;
                }
                for (auto& o : book) {
                    if (!o.live) {
                        const uint64_t id = ids.next();
                        if (send(NEW, id, side, px, qty, tif, snap.header)) {
                            if (tif == DAY) {
                                o = Local{id, px, side, true, false};
                            }
                        }
                        return;
                    }
                }
            };
            if (live_count(BUY) < 2 && (tick % 3U) == 0) {
                place(BUY, bid - off, 1 + static_cast<int64_t>(rng.uniform(5)), DAY);
            }
            if (live_count(SELL) < 2 && (tick % 3U) == 1) {
                place(SELL, ask + off, 1 + static_cast<int64_t>(rng.uniform(5)), DAY);
            }
            if (sid == 1 && (tick % 50U) == 7) {
                // Aggressive sweep: sells through the bid by 2 ticks -> crosses strategy 0's bid.
                place(SELL, bid - 2, 1 + static_cast<int64_t>(rng.uniform(3)),
                      static_cast<uint8_t>(protocol::TimeInForce::IOC));
            }
        }
        if (now >= next_pub) {
            int live = 0;
            for (const auto& o : book) {
                live += o.live ? 1 : 0;
            }
            w.stat(sup::stat::kStratIntents, intents_sent);
            w.stat(sup::stat::kStratSnapshots, snaps);
            w.stat(sup::stat::kStratReports, reports);
            w.stat(sup::stat::kStratLive, static_cast<uint64_t>(live));
            next_pub = now + 1'000'000;
        }
        w.idle(work);
    }
    return 0;
}

// ---------------------------------------------------------------------------------------------
// core: journal replay -> reconcile -> multi-strategy risk/STP/SOR -> order rings
// ---------------------------------------------------------------------------------------------
int run_core(WorkerCtx& w) {
    ipc::ShmSpscRing in[sup::kNumStrategies], fl[sup::kNumStrategies], orq[sup::kNumVenues], ex[sup::kNumVenues];
    ipc::ShmSpscRing jtp, sc, cc;
    ipc::ShmSpmcRing mkt;
    for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
        if (!attach_ring(in[s], w.names.get(sup::kShmIntent, s)) || !attach_ring(fl[s], w.names.get(sup::kShmFill, s))) {
            return 2;
        }
    }
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        if (!attach_ring(orq[v], w.names.get(sup::kShmOrder, v)) || !attach_ring(ex[v], w.names.get(sup::kShmExec, v))) {
            return 2;
        }
    }
    if (!attach_ring(jtp, w.names.get(sup::kShmJournalTap)) || !attach_ring(sc, w.names.get(sup::kShmSupCmd)) ||
        !attach_ring(cc, w.names.get(sup::kShmCtrlCmd)) || !attach_ring(mkt, w.names.get(sup::kShmMarket))) {
        return 2;
    }
    const auto pid = static_cast<int32_t>(::getpid());
    for (auto& r : fl) {
        if (!r.producer_bind(pid)) {
            return 3;
        }
    }
    for (auto& r : orq) {
        if (!r.producer_bind(pid)) {
            return 3;
        }
    }
    if (!jtp.producer_bind(pid)) {
        return 3;
    }
    for (auto& r : in) {
        r.consumer_bind(pid);
    }
    for (auto& r : ex) {
        r.consumer_bind(pid);
    }
    sc.consumer_bind(pid);
    cc.consumer_bind(pid);
    auto mcur = mkt.cursor_at_latest();

    auto eng = std::make_unique<core::MultiStrategyCore<4, 16384, 4>>();
    for (uint16_t s = 0; s < sup::kNumStrategies; ++s) {
        eng->configure_strategy(s, core::StrategyBudget{200, 200, 10, 1'000'000'000'000LL, 16, 0, 0});
    }
    eng->set_account_limits(core::AccountLimits{300, 300});
    eng->set_stp_policy(core::StpPolicy::REJECT_INCOMING);

    // ---------------- Stage 2: journal replay ----------------
    const uint64_t wait_start = xproc_now_ns();
    while (jtp.used_slots() > 0 && xproc_now_ns() - wait_start < 3'000'000'000ULL) {
        w.heartbeat();
        sleep_us(500);
    }
    uint64_t replayed = 0;
    const std::string jdir = w.run_dir + "/journal";
    (void)persistence::MmapSegmentedJournal::scan_directory(
        jdir, [&](uint64_t, uint64_t, persistence::SegmentedRecordKind kind, const uint8_t* p, uint16_t n) {
            ++replayed;
            if (kind == persistence::SegmentedRecordKind::ORDER_INTENT_WAL && n == sizeof(protocol::OrderIntent)) {
                protocol::OrderIntent oi{};
                std::memcpy(&oi, p, n);
                if (oi.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
                    (void)eng->restore_order(oi);
                } else {
                    eng->restore_cancel(oi.client_order_id);
                }
            } else if ((kind == persistence::SegmentedRecordKind::ORDER_EXEC_APPLIED ||
                        kind == persistence::SegmentedRecordKind::RECONCILE_CORRECTION) &&
                       n == sizeof(protocol::ExecutionReport)) {
                protocol::ExecutionReport er{};
                std::memcpy(&er, p, n);
                if (kind == persistence::SegmentedRecordKind::RECONCILE_CORRECTION) {
                    (void)eng->force_close_unsent(er.client_order_id);
                } else {
                    (void)eng->on_exec(er);
                }
            } else if (kind == persistence::SegmentedRecordKind::CONTROL_APPLIED && n == sizeof(protocol::ControlCommand)) {
                protocol::ControlCommand c{};
                std::memcpy(&c, p, n);
                const auto t = static_cast<protocol::ControlCmdType>(c.cmd_type);
                if (t == protocol::ControlCmdType::STRATEGY_FAULTED && c.target_id < sup::kNumStrategies) {
                    eng->set_strategy_state(static_cast<uint16_t>(c.target_id), core::StrategyState::FAULTED);
                } else if (t == protocol::ControlCmdType::ARM_TRADING &&
                           c.scope == static_cast<uint8_t>(protocol::ControlScope::STRATEGY) &&
                           c.target_id < sup::kNumStrategies) {
                    eng->set_strategy_state(static_cast<uint16_t>(c.target_id), core::StrategyState::ACTIVE);
                }
            }
        });
    w.stat(sup::stat::kCoreReplayed, replayed);
    w.nc->core_replayed.store(1, std::memory_order_release);

    uint64_t local_seq = 0;
    auto journal = [&](const auto& ev) { push_blocking(jtp, ev, w); };

    exec::SmartOrderRouter<2> sor;
    sor.set_venue_count(2);
    sor.venue(0).taker_fee_x = 3000;
    sor.venue(1).taker_fee_x = 2000;
    sor.venue(0).latency_ns = 5'000;
    sor.venue(1).latency_ns = 20'000;

    auto dispatch = [&](const core::CoreAction& a) {
        protocol::OrderIntent o = a.order;
        o.header.seq = ha::make_fenced_seq(1, ++local_seq);
        const unsigned v = o.header.src_id < sup::kNumVenues ? o.header.src_id : 0U;
        journal(o);  // WAL first: an order on the wire is always in the journal
        push_blocking(orq[v], o, w);
        if (a.kind == core::CoreAction::Kind::SEND_NEW) {
            ++sor.venue(v).outstanding;
        }
    };
    auto notify_strategy = [&](const protocol::ExecutionReport& r, int32_t owner) {
        if (owner >= 0 && static_cast<std::size_t>(owner) < sup::kNumStrategies) {
            push_blocking(fl[static_cast<std::size_t>(owner)], r, w);
        }
    };

    // ---------------- Stage 4: reconcile with every ord-gw ----------------
    struct Recon {
        bool active{false};
        std::unordered_map<uint64_t, protocol::ExecutionReport> gw;
        // Orders live at the moment RECONCILE_REQUEST was queued. Only these can be ghosts:
        // anything dispatched later sits behind the request in the order ring, so the
        // gateway's snapshot cannot contain it yet (reconcile may run while ARMED).
        std::vector<uint64_t> candidates;
    };
    Recon recon[sup::kNumVenues];
    uint64_t ghosts = 0, orphans = 0, cmd_id = 1;
    auto start_recon = [&](unsigned v) {
        recon[v].active = true;
        recon[v].gw.clear();
        recon[v].candidates.clear();
        eng->for_each_live([&](const core::CoreOrder& o) {
            if (o.venue == v) {
                recon[v].candidates.push_back(o.clord);
            }
        });
        auto c = make_cmd(protocol::ControlCmdType::RECONCILE_REQUEST, v, static_cast<uint8_t>(protocol::ControlScope::GATEWAY),
                          cmd_id++);
        push_blocking(orq[v], c, w);
    };
    auto finish_recon = [&](unsigned v) {
        Recon& rc = recon[v];
        for (uint64_t clord : rc.candidates) {
            const core::CoreOrder* lo = eng->order(clord);
            if (lo == nullptr || core::is_terminal(lo->state)) {
                continue;  // resolved by a report that preceded the snapshot
            }
            if (rc.gw.find(clord) == rc.gw.end()) {
                // Ghost: core journaled it but the gateway never received it.
                protocol::ExecutionReport corr = exec::make_exec_report(
                    clord, 0, protocol::ExecType::REJECTED, protocol::OrderStatus::REJECTED, 0, 0, 0, sup::kInstrument, 0,
                    xproc_now_ns(), static_cast<uint16_t>(v));
                const int32_t owner = eng->owner_of(clord);
                if (eng->force_close_unsent(clord)) {
                    ++ghosts;
                    protocol::ExecutionReport j = corr;
                    j.header.flags = protocol::FLAG_REPLAY;
                    push_blocking(jtp, j, w);  // journaled as correction via FLAG_REPLAY
                    notify_strategy(corr, owner);
                }
            }
        }
        for (const auto& [clord, r] : rc.gw) {
            if (eng->order(clord) == nullptr) {
                // Orphan: live at the venue, unknown locally -> adopt and cancel.
                protocol::OrderIntent oi{};
                oi.header = protocol::make_header<protocol::OrderIntent>(0, xproc_now_ns(), static_cast<uint16_t>(v));
                oi.client_order_id = clord;
                oi.price_ticks = r.last_price_ticks;
                oi.qty = r.leaves_qty;
                oi.instrument_id = r.instrument_id;
                oi.side = r.side;
                oi.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
                oi.strategy_id = exec::OrderIdCodec::strategy_id(clord);
                if (oi.qty > 0 && eng->restore_order(oi)) {
                    ++orphans;
                    journal(oi);
                    (void)eng->request_cancel(clord, 0xFFFF, dispatch);
                }
            }
        }
        rc.active = false;
        rc.gw.clear();
        rc.candidates.clear();
        w.nc->core_recon_runs.fetch_add(1, std::memory_order_relaxed);
    };

    // Wait for both gateways' sessions (Stage 3), then reconcile (Stage 4).
    while (!w.stop()) {
        w.heartbeat();
        bool all = true;
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            all = all && w.nc->session_active[v].load(std::memory_order_acquire) != 0;
        }
        if (all) {
            break;
        }
        sleep_us(500);
    }
    for (unsigned v = 0; v < sup::kNumVenues; ++v) {
        start_recon(v);
    }
    bool reconciled = false;

    core::FairIntentScheduler<sup::kNumStrategies> fair(4);
    for (uint16_t s = 0; s < sup::kNumStrategies; ++s) {
        fair.set_active(s, true);
    }
    bool faulted_pending[sup::kNumStrategies]{};
    bool quiesced = false;
    w.set_ready();
    uint64_t next_pub = 0;

    // One extra pass after shutdown so the final ledger is published (summary / tests).
    for (bool last_pass = false; !last_pass;) {
        last_pass = w.stop();
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        for (auto& r : orq) {
            r.heartbeat(now);
        }

        // 1. supervisor / ctrl commands
        protocol::ControlCommand c{};
        while (sc.try_pop(c) || cc.try_pop(c)) {
            work = true;
            const auto t = static_cast<protocol::ControlCmdType>(c.cmd_type);
            if (t == protocol::ControlCmdType::STRATEGY_FAULTED && c.target_id < sup::kNumStrategies) {
                journal(c);
                (void)eng->mass_cancel_strategy(static_cast<uint16_t>(c.target_id), dispatch);
                faulted_pending[c.target_id] = true;
                w.nc->last_mass_cancel_ns.store(xproc_now_ns(), std::memory_order_relaxed);
            } else if (t == protocol::ControlCmdType::ARM_TRADING &&
                       c.scope == static_cast<uint8_t>(protocol::ControlScope::STRATEGY)) {
                if (c.target_id < sup::kNumStrategies) {
                    journal(c);
                    eng->set_strategy_state(static_cast<uint16_t>(c.target_id), core::StrategyState::ACTIVE);
                }
            } else if (t == protocol::ControlCmdType::ARM_TRADING) {
                if (reconciled) {
                    journal(c);
                    eng->set_trading_armed(true);
                    w.nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::ARMED), std::memory_order_release);
                    w.nc->arm_count.fetch_add(1, std::memory_order_relaxed);
                }
            } else if (t == protocol::ControlCmdType::DISARM_TRADING) {
                journal(c);
                eng->set_trading_armed(false);
                w.nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED), std::memory_order_release);
            } else if (t == protocol::ControlCmdType::RECONCILE_REQUEST && c.target_id < sup::kNumVenues) {
                start_recon(c.target_id);
            }
        }

        // 2. execution reports (journal first, then apply, then consume)
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            for (int k = 0; k < 64; ++k) {
                const protocol::EventHeader* h = ex[v].peek();
                if (h == nullptr) {
                    break;
                }
                work = true;
                if (h->type == static_cast<uint16_t>(protocol::EventType::CONTROL_COMMAND)) {
                    if (recon[v].active) {
                        finish_recon(v);
                    }
                } else if (h->type == static_cast<uint16_t>(protocol::EventType::EXECUTION_REPORT)) {
                    protocol::ExecutionReport r{};
                    std::memcpy(&r, h, sizeof(r));
                    if ((r.header.flags & protocol::FLAG_REPLAY) != 0) {
                        if (recon[v].active) {
                            recon[v].gw[r.client_order_id] = r;
                        }
                    } else {
                        journal(r);
                        const int32_t owner = eng->owner_of(r.client_order_id);
                        const bool terminal_before = eng->order(r.client_order_id) != nullptr &&
                                                     core::is_terminal(eng->order(r.client_order_id)->state);
                        if (eng->on_exec(r) || !terminal_before) {
                            notify_strategy(r, owner);
                        }
                        const auto et = static_cast<protocol::ExecType>(r.exec_type);
                        if ((et == protocol::ExecType::FILL || et == protocol::ExecType::CANCELED ||
                             et == protocol::ExecType::REJECTED) &&
                            sor.venue(v).outstanding > 0) {
                            --sor.venue(v).outstanding;
                        }
                    }
                }
                ex[v].consume(h->slot_count);
            }
        }
        if (!reconciled && !recon[0].active && !recon[1].active) {
            reconciled = true;
            w.nc->core_unknown_orders.store(0, std::memory_order_relaxed);
            w.nc->core_reconciled.store(1, std::memory_order_release);
        }

        // 3. market data -> SOR quotes
        alignas(64) protocol::MarketBook5Snapshot ms{};
        std::size_t bytes = 0;
        for (int k = 0; k < 64; ++k) {
            const Status st = mkt.try_read(mcur, &ms, sizeof(ms), bytes);
            if (st == Status::OK) {
                if (ms.bid_levels > 0 && ms.ask_levels > 0) {
                    sor.update_quote(0, ms.bids[0].price_ticks, ms.bids[0].qty, ms.asks[0].price_ticks, ms.asks[0].qty, now);
                }
                continue;
            }
            if (st == Status::OVERRUN || st == Status::EPOCH_CHANGED) {
                mkt.resync(mcur);
            }
            break;
        }
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            sor.venue(v).healthy = w.nc->session_active[v].load(std::memory_order_relaxed) != 0;
        }

        // 4. strategy intents, deficit round robin
        if (reconciled) {
            const uint32_t served = fair.run_round(
                [&](uint16_t sid, protocol::OrderIntent& out) noexcept { return in[sid].try_pop(out); },
                [&](const protocol::OrderIntent& oi) noexcept {
                    protocol::OrderIntent x = oi;
                    if (x.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
                        int venue = -1;
                        if (x.tif == static_cast<uint8_t>(protocol::TimeInForce::IOC)) {
                            std::array<exec::RouteSlice, 2> sl{};
                            if (sor.route_marketable(static_cast<protocol::Side>(x.side), x.price_ticks, x.qty, now, sl) > 0) {
                                venue = sl[0].venue;
                            }
                        } else {
                            venue = sor.route_passive(now);
                        }
                        if (venue < 0) {
                            notify_strategy(exec::make_exec_report(x.client_order_id, 0, protocol::ExecType::REJECTED,
                                                                   protocol::OrderStatus::REJECTED, 0, 0, 0, x.instrument_id,
                                                                   x.side, now, 0),
                                            x.strategy_id);
                            return;
                        }
                        x.header.src_id = static_cast<uint16_t>(venue);
                    }
                    const auto rej = eng->on_intent(x, now, dispatch);
                    if (rej != protocol::RejectReason::NONE) {
                        auto r = exec::make_exec_report(x.client_order_id, 0, protocol::ExecType::REJECTED,
                                                        protocol::OrderStatus::REJECTED, 0, 0, 0, x.instrument_id, x.side,
                                                        now, x.header.src_id);
                        r.reject_reason = static_cast<uint8_t>(rej);
                        notify_strategy(r, x.strategy_id);
                    }
                });
            work = work || served > 0;
        }

        // 5. faulted strategies: report when the mass cancel has fully completed
        for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
            if (faulted_pending[s] && eng->open_orders(static_cast<uint16_t>(s)) == 0) {
                faulted_pending[s] = false;
                w.nc->strategy_cancel_done_ns[s].store(xproc_now_ns(), std::memory_order_relaxed);
                w.nc->strategy_cancel_done[s].fetch_add(1, std::memory_order_release);
            }
        }
        if (!quiesced && w.nc->quiesce.load(std::memory_order_relaxed) != 0) {
            quiesced = true;
            (void)eng->mass_cancel_all(dispatch);
        }

        if (now >= next_pub || last_pass) {
            uint64_t acc = 0, rej = 0, stp = 0, mc = 0;
            for (uint16_t s = 0; s < sup::kNumStrategies; ++s) {
                const auto& st = eng->stats(s);
                acc += st.accepted;
                rej += st.rejected;
                stp += st.rejected_stp;
                mc += st.mass_canceled;
                w.nc->core_strategy_position[s].store(eng->strategy_position(s, sup::kInstrument), std::memory_order_relaxed);
                w.nc->core_strategy_live[s].store(eng->open_orders(s), std::memory_order_relaxed);
                w.nc->core_strategy_accepted[s].store(st.accepted, std::memory_order_relaxed);
            }
            w.stat(sup::stat::kCoreAccepted, acc);
            w.stat(sup::stat::kCoreRejected, rej);
            w.stat(sup::stat::kCoreStpRejects, stp);
            w.stat(sup::stat::kCoreMassCanceled, mc);
            w.stat(sup::stat::kCoreLiveOrders, eng->live_orders());
            w.stat(sup::stat::kCoreReconGhosts, ghosts);
            w.stat(sup::stat::kCoreReconOrphans, orphans);
            w.nc->core_stp_rejects.store(stp, std::memory_order_relaxed);
            w.nc->core_position.store(eng->account_position(sup::kInstrument), std::memory_order_relaxed);
            w.nc->core_pending_buy.store(eng->account_pending_buy(sup::kInstrument), std::memory_order_relaxed);
            w.nc->core_pending_sell.store(eng->account_pending_sell(sup::kInstrument), std::memory_order_relaxed);
            next_pub = now + 1'000'000;
        }
        w.idle(work);
    }
    return 0;
}

// ---------------------------------------------------------------------------------------------
// ord-gw: canonical orders -> OUCH (venue 0) / FIX 4.4 (venue 1); exit gate; order view in SHM
// ---------------------------------------------------------------------------------------------
template <typename Adapter>
int ord_gw_loop(WorkerCtx& w, unsigned v, Adapter& ad) {
    ipc::ShmSpscRing orq, ex;
    ipc::ShmBytePipe vi, vo;
    if (!attach_ring(orq, w.names.get(sup::kShmOrder, v)) || !attach_ring(ex, w.names.get(sup::kShmExec, v)) ||
        !attach_ring(vi, w.names.get(sup::kShmVenueIn, v)) || !attach_ring(vo, w.names.get(sup::kShmVenueOut, v))) {
        return 2;
    }
    const auto pid = static_cast<int32_t>(::getpid());
    if (!ex.producer_bind(pid)) {
        return 3;
    }
    orq.consumer_bind(pid);
    vi.writer_resync();
    ad.set_transport(&vi, &pipe_send_cb);
    sup::GwOrderView& view = w.nc->gw_orders[v];
    auto hist = std::make_unique<telemetry::LatencyHistogram>();
    // Phase 4: strategy-1 T2T split by the supervisor's fault window (strategy-kill drill).
    auto s1_hist = std::make_unique<std::array<telemetry::LatencyHistogram, 2>>();
    uint64_t sent = 0, cancels = 0, locked = 0, dups = 0;
    // Phase 4: terminal orders leave the view after a 2 s duplicate-detection horizon
    // (bounded table for long soak runs). Live orders are never evicted.
    constexpr uint64_t kRetireAfterNs = 2'000'000'000ULL;
    constexpr std::size_t kRetireCap = 1U << 16;
    struct Retire {
        uint64_t clord;
        uint64_t at_ns;
    };
    auto retire_q = std::make_unique<std::array<Retire, kRetireCap>>();
    std::size_t rq_head = 0, rq_tail = 0;
    uint64_t view_erased = 0;
    auto schedule_retire = [&](uint64_t clord, uint64_t at) noexcept {
        if (rq_tail - rq_head >= kRetireCap) {
            const Retire old = (*retire_q)[rq_head++ & (kRetireCap - 1U)];
            view_erased += view.erase(old.clord) ? 1U : 0U;
        }
        (*retire_q)[rq_tail++ & (kRetireCap - 1U)] = Retire{clord, at};
    };
    w.slot->stat[sup::stat::kGwLogons].fetch_add(1, std::memory_order_relaxed);

    auto is_terminal_status = [](uint8_t s) {
        const auto st = static_cast<protocol::OrderStatus>(s);
        return st == protocol::OrderStatus::FILLED || st == protocol::OrderStatus::CANCELED ||
               st == protocol::OrderStatus::REJECTED;
    };
    auto push_exec = [&](const protocol::ExecutionReport& r) { push_blocking(ex, r, w); };
    auto on_exec = [&](const protocol::ExecutionReport& r) noexcept {
        if (sup::GwOrderEntry* e = view.find(r.client_order_id); e != nullptr) {
            const bool was_terminal = is_terminal_status(e->status);
            switch (static_cast<protocol::ExecType>(r.exec_type)) {
                case protocol::ExecType::NEW_ACK:
                    if (e->status == static_cast<uint8_t>(protocol::OrderStatus::PENDING_NEW)) {
                        e->status = static_cast<uint8_t>(protocol::OrderStatus::WORKING);
                    }
                    break;
                case protocol::ExecType::PARTIAL_FILL:
                    e->leaves = r.leaves_qty;
                    e->status = static_cast<uint8_t>(protocol::OrderStatus::PARTIALLY_FILLED);
                    break;
                case protocol::ExecType::FILL:
                    e->leaves = 0;
                    e->status = static_cast<uint8_t>(protocol::OrderStatus::FILLED);
                    break;
                case protocol::ExecType::CANCELED:
                case protocol::ExecType::EXPIRED:
                    e->leaves = 0;
                    e->status = static_cast<uint8_t>(protocol::OrderStatus::CANCELED);
                    break;
                case protocol::ExecType::REJECTED:
                    e->leaves = 0;
                    e->status = static_cast<uint8_t>(protocol::OrderStatus::REJECTED);
                    break;
                default:
                    break;
            }
            if (!was_terminal && is_terminal_status(e->status)) {
                schedule_retire(r.client_order_id, xproc_now_ns());
            }
        }
        push_exec(r);
    };
    // Terminal entries inherited from a previous incarnation start their horizon now.
    for (const auto& e : view.e) {
        if (e.used != 0 && is_terminal_status(e.status)) {
            schedule_retire(e.clord, xproc_now_ns());
        }
    }
    uint32_t last_gate = static_cast<uint32_t>(sup::TradingState::LOCKED);

    // Optional stand-in for a framework-owned RX thread. Only RX touches
    // peek_at's cached write cursor. Only the owner commits the SHM read cursor,
    // so an ord-gw crash cannot discard the in-process queue's unread prefix.
    using Inbox = exec::GatewayInbox<exec::GatewayFrame>;
    std::unique_ptr<Inbox> rx;
    std::jthread receiver;
    if (w.nc->split_gateway_rx != 0) {
        rx = std::make_unique<Inbox>();
        receiver = std::jthread([&vo, cb = rx->callback(), spin = w.spin](std::stop_token stop) {
            uint64_t cursor = vo.read_pos();
            uint32_t idle = 0;
            while (!stop.stop_requested()) {
                std::size_t len = 0;
                uint32_t tag = 0;
                if (const uint8_t* p = vo.peek_at(cursor, len, tag)) {
                    const auto posted = cb.try_bytes(p, len);
                    if (posted == exec::GatewayPost::ACCEPTED) {
                        cursor += ipc::ShmBytePipe::record_bytes(len);
                        idle = 0;
                        continue;
                    }
                    if (posted != exec::GatewayPost::FULL) {
                        break;
                    }
                    // FULL: retry the same loan. Never consume ahead of the owner.
                }
                if (!spin && ++idle > 256) {
                    sleep_us(20);
                    idle = 0;
                } else {
                    cpu_relax();
                }
            }
        });
    }
    std::vector<uint8_t> fix_scratch(rx ? 0 : 4096);
    ad.on_connect();
    ad.logon(xproc_now_ns());
    bool ready = false;
    uint64_t next_pub = 0, next_timer = 0;
    while (!w.stop()) {
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        ex.heartbeat(now);
        // Phase 4 kill-switch drill: stamp the first observation of every gate transition.
        const uint32_t gate = w.nc->trading_state.load(std::memory_order_acquire);
        if (gate != last_gate) {
            const uint64_t t = xproc_now_ns();
            if (gate == static_cast<uint32_t>(sup::TradingState::LOCKED)) {
                w.nc->gate_lock_seen_ns[v].store(t, std::memory_order_release);
            } else if (gate == static_cast<uint32_t>(sup::TradingState::ARMED)) {
                w.nc->gate_arm_seen_ns[v].store(t, std::memory_order_release);
            }
            last_gate = gate;
        }
        while (rq_head != rq_tail && now - (*retire_q)[rq_head & (kRetireCap - 1U)].at_ns > kRetireAfterNs) {
            const Retire r = (*retire_q)[rq_head++ & (kRetireCap - 1U)];
            const sup::GwOrderEntry* e = view.find(r.clord);
            if (e != nullptr && is_terminal_status(e->status)) {
                view_erased += view.erase(r.clord) ? 1U : 0U;
            }
        }
        std::size_t len = 0;
        uint32_t tag = 0;
        for (int k = 0; k < 64; ++k) {
            if (rx) {
                const auto* frame = rx->front();
                if (frame == nullptr) {
                    break;
                }
                // As below, FIX commits before processing (ResendRequest)
                // and OUCH after processing (at-least-once).
                if (v == 1) {
                    vo.consume(frame->size);
                }
                ad.on_bytes(frame->bytes.data(), frame->size, now, on_exec);
                if (v == 0) {
                    vo.consume(frame->size);
                }
                rx->consume();
                work = true;
                continue;
            }
            const uint8_t* p = vo.peek(len, tag);
            if (p == nullptr) {
                break;
            }
            if (v == 1) {
                // FIX: the session's persisted next_in is the durable cursor. Consume first; a
                // message lost to a crash mid-processing is recovered by ResendRequest (PossDup).
                if (fix_scratch.size() < len) {
                    fix_scratch.resize(len);
                }
                std::memcpy(fix_scratch.data(), p, len);
                vo.consume(len);
                ad.on_bytes(fix_scratch.data(), len, now, on_exec);
            } else {
                ad.on_bytes(p, len, now, on_exec);
                vo.consume(len);  // OUCH: consume after processing, at-least-once, core de-duplicates
            }
            work = true;
        }
        if (rx && ready && !ad.logged_in()) {
            rx->callback().on_disconnect();
        }
        const bool active = ad.logged_in() && (!rx || rx->state() == exec::GatewayState::OPEN);
        w.nc->session_active[v].store(active ? 1U : 0U, std::memory_order_release);
        if (rx && rx->state() != exec::GatewayState::OPEN) {
            if (rx->drained()) {
                break;  // supervisor fences ex, restarts the session and reconciles
            }
            continue;
        }
        if (active && !ready) {
            ready = true;
            w.set_ready();
        }
        for (int k = 0; k < 64 && active; ++k) {
            if (rx && rx->state() != exec::GatewayState::OPEN) {
                break;
            }
            const protocol::EventHeader* h = orq.peek();
            if (h == nullptr) {
                break;
            }
            work = true;
            if (h->type == static_cast<uint16_t>(protocol::EventType::CONTROL_COMMAND)) {
                protocol::ControlCommand c{};
                std::memcpy(&c, h, sizeof(c));
                if (static_cast<protocol::ControlCmdType>(c.cmd_type) == protocol::ControlCmdType::RECONCILE_REQUEST) {
                    for (const auto& e : view.e) {
                        if (e.used != 0 && !is_terminal_status(e.status)) {
                            auto r = exec::make_exec_report(e.clord, 0, protocol::ExecType::NONE,
                                                            static_cast<protocol::OrderStatus>(e.status), e.price, 0,
                                                            static_cast<int32_t>(e.leaves), e.instrument, e.side, now,
                                                            static_cast<uint16_t>(v));
                            r.header.flags = protocol::FLAG_REPLAY;
                            push_exec(r);
                        }
                    }
                    push_blocking(ex, c, w);  // end-of-snapshot marker
                }
            } else if (h->type == static_cast<uint16_t>(protocol::EventType::ORDER_INTENT)) {
                protocol::OrderIntent o{};
                std::memcpy(&o, h, sizeof(o));
                if (o.action == static_cast<uint8_t>(protocol::OrderAction::NEW)) {
                    const bool armed = w.nc->trading_state.load(std::memory_order_acquire) ==
                                       static_cast<uint32_t>(sup::TradingState::ARMED);
                    if (view.find(o.client_order_id) != nullptr) {
                        ++dups;
                        auto r = exec::make_exec_report(o.client_order_id, 0, protocol::ExecType::REJECTED,
                                                        protocol::OrderStatus::REJECTED, 0, 0, 0, o.instrument_id, o.side,
                                                        now, static_cast<uint16_t>(v));
                        r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::DUPLICATE_ORDER);
                        push_exec(r);
                    } else if (!armed) {
                        // Exit gate: LOCKED -> cancel-only.
                        ++locked;
                        sup::GwOrderEntry* e = view.insert(o.client_order_id);
                        if (e != nullptr) {
                            *e = sup::GwOrderEntry{o.client_order_id, o.price_ticks, o.qty, 0, o.instrument_id, o.side,
                                                   static_cast<uint8_t>(protocol::OrderStatus::REJECTED), o.strategy_id, 1};
                            schedule_retire(o.client_order_id, now);
                        }
                        auto r = exec::make_exec_report(o.client_order_id, 0, protocol::ExecType::REJECTED,
                                                        protocol::OrderStatus::REJECTED, 0, 0, 0, o.instrument_id, o.side,
                                                        now, static_cast<uint16_t>(v));
                        r.reject_reason = static_cast<uint8_t>(protocol::RejectReason::TRADING_LOCKED);
                        push_exec(r);
                    } else {
                        sup::GwOrderEntry* e = view.insert(o.client_order_id);
                        if (e != nullptr) {
                            *e = sup::GwOrderEntry{o.client_order_id, o.price_ticks, o.qty, o.qty, o.instrument_id, o.side,
                                                   static_cast<uint8_t>(protocol::OrderStatus::PENDING_NEW), o.strategy_id, 1};
                        }
                        (void)ad.send_new(o, now);
                        const uint64_t t = xproc_now_ns();
                        if (o.header.ts_ns != 0 && t > o.header.ts_ns) {
                            hist->record(t - o.header.ts_ns);
                            if (o.strategy_id == 1) {
                                (*s1_hist)[w.nc->fault_window.load(std::memory_order_relaxed) != 0 ? 1U : 0U].record(
                                    t - o.header.ts_ns);
                            }
                        }
                        ++sent;
                    }
                } else {
                    sup::GwOrderEntry* e = view.find(o.client_order_id);
                    if (e != nullptr && !is_terminal_status(e->status)) {
                        (void)ad.send_cancel(o.client_order_id, o.instrument_id, now);
                        ++cancels;
                    } else {
                        push_exec(exec::make_exec_report(o.client_order_id, 0, protocol::ExecType::CANCEL_REJECTED,
                                                         protocol::OrderStatus::NONE, 0, 0, 0, o.instrument_id, o.side, now,
                                                         static_cast<uint16_t>(v)));
                    }
                }
            }
            orq.consume(h->slot_count);
        }
        if (now >= next_timer) {
            ad.heartbeat(now);
            next_timer = now + 100'000'000;
        }
        if (now >= next_pub) {
            w.stat(sup::stat::kGwOrdersSent, sent);
            w.stat(sup::stat::kGwCancelsSent, cancels);
            w.stat(sup::stat::kGwRejectedLocked, locked);
            w.stat(sup::stat::kGwDupRejected, dups);
            w.stat(sup::stat::kGwT2tP50, hist->percentile(50.0));
            w.stat(sup::stat::kGwT2tP99, hist->percentile(99.0));
            w.stat(sup::stat::kGwT2tP999, hist->percentile(99.9));
            for (unsigned win = 0; win < 2; ++win) {
                const auto& hh = (*s1_hist)[win];
                w.nc->s1_lat[v][win][0].store(hh.count(), std::memory_order_relaxed);
                w.nc->s1_lat[v][win][1].store(hh.percentile(50.0), std::memory_order_relaxed);
                w.nc->s1_lat[v][win][2].store(hh.percentile(99.0), std::memory_order_relaxed);
                w.nc->s1_lat[v][win][3].store(hh.percentile(99.9), std::memory_order_relaxed);
            }
            w.nc->gw_view_erased[v].store(view_erased, std::memory_order_relaxed);
            next_pub = now + 10'000'000;
        }
        w.idle(work);
    }
    if (rx) {
        rx->close();
        receiver.request_stop();
        receiver.join();
        w.nc->session_active[v].store(0, std::memory_order_release);
        if (!w.stop()) {
            std::fprintf(stderr, "[ord-gw %u] receive session stopped (reason %u), reconnecting\n",
                         v, static_cast<unsigned>(rx->state()));
            return 4;
        }
    }
    return 0;
}

int run_ord_gw(WorkerCtx& w, unsigned v) {
    if (v == 0) {
        auto ad = std::make_unique<exec::OuchVenueAdapter>(0);
        return ord_gw_loop(w, v, *ad);
    }
    auto ad = std::make_unique<exec::FixVenueAdapter>(1, exec::fix::FixSessionConfig{"LLTS", "VENUE", 1'000'000'000ULL, true});
    // Resume sequence numbers from SHM: a restarted gateway continues the same FIX session.
    ad->session().restore_seqs(w.nc->fix_seq.next_out_seq.load(), w.nc->fix_seq.next_in_seq.load());
    ad->set_persist(&w.nc->fix_seq);
    return ord_gw_loop(w, v, *ad);
}

// ---------------------------------------------------------------------------------------------
// journald / telemetryd / ctrl
// ---------------------------------------------------------------------------------------------
int run_journald(WorkerCtx& w) {
    ipc::ShmSpscRing jtp;
    if (!attach_ring(jtp, w.names.get(sup::kShmJournalTap))) {
        return 2;
    }
    jtp.consumer_bind(static_cast<int32_t>(::getpid()));
    persistence::MmapSegmentedJournal::Config cfg{};
    cfg.directory = w.run_dir + "/journal";
    cfg.segment_size_bytes = 8U * 1024U * 1024U;
    uint64_t last_seq = 0;
    const auto res = persistence::MmapSegmentedJournal::scan_directory(
        cfg.directory, [&](uint64_t seq, uint64_t, persistence::SegmentedRecordKind, const uint8_t*, uint16_t) { last_seq = seq; });
    auto j = std::make_unique<persistence::MmapSegmentedJournal>();
    const bool ok = res.segments_scanned == 0 ? j->open(cfg, 1, xproc_now_ns())
                                              : j->open_next_segment_after_recovery(cfg, res.segments_scanned, last_seq + 1,
                                                                                     xproc_now_ns());
    if (!ok) {
        std::fprintf(stderr, "[journald] cannot open journal in %s\n", cfg.directory.c_str());
        return 4;
    }
    w.set_ready();
    uint64_t records = 0, next_pub = 0;
    while (!w.stop()) {
        bool work = false;
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        for (int k = 0; k < 256; ++k) {
            const protocol::EventHeader* h = jtp.peek();
            if (h == nullptr) {
                break;
            }
            auto kind = persistence::SegmentedRecordKind::NONE;
            switch (static_cast<protocol::EventType>(h->type)) {
                case protocol::EventType::ORDER_INTENT:
                    kind = persistence::SegmentedRecordKind::ORDER_INTENT_WAL;
                    break;
                case protocol::EventType::EXECUTION_REPORT:
                    kind = (h->flags & protocol::FLAG_REPLAY) != 0 ? persistence::SegmentedRecordKind::RECONCILE_CORRECTION
                                                                   : persistence::SegmentedRecordKind::ORDER_EXEC_APPLIED;
                    break;
                case protocol::EventType::CONTROL_COMMAND:
                    kind = persistence::SegmentedRecordKind::CONTROL_APPLIED;
                    break;
                default:
                    break;
            }
            const auto bytes = static_cast<uint16_t>(h->slot_count * protocol::kBlockSize);
            if (kind != persistence::SegmentedRecordKind::NONE) {
                (void)j->append(h->ts_ns, kind, reinterpret_cast<const uint8_t*>(h), bytes);
                ++records;
            }
            jtp.consume(h->slot_count);
            work = true;
        }
        if (now >= next_pub) {
            w.stat(sup::stat::kJrnRecords, records);
            next_pub = now + 1'000'000;
        }
        w.idle(work);
    }
    return 0;
}

int run_telemetryd(WorkerCtx& w) {
    const std::string path = w.run_dir + "/telemetry.log";
    FILE* f = std::fopen(path.c_str(), "a");
    w.set_ready();
    uint64_t next = 0;
    while (!w.stop()) {
        const uint64_t now = xproc_now_ns();
        w.heartbeat();
        if (now >= next && f != nullptr) {
            const ProcSlot& gw0 = w.nc->procs[sup::kSlotOrdGw0];
            const ProcSlot& core = w.nc->procs[sup::kSlotCore];
            std::fprintf(f, "t=%llu stage=%u trading=%u core_acc=%llu gw0_sent=%llu t2t_p50=%llu p99=%llu pos=%lld\n",
                         static_cast<unsigned long long>(now), w.nc->stage.load(), w.nc->trading_state.load(),
                         static_cast<unsigned long long>(core.stat[sup::stat::kCoreAccepted].load()),
                         static_cast<unsigned long long>(gw0.stat[sup::stat::kGwOrdersSent].load()),
                         static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP50].load()),
                         static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP99].load()),
                         static_cast<long long>(w.nc->core_position.load()));
            std::fflush(f);
            next = now + 200'000'000;
        }
        sleep_us(1000);
    }
    if (f != nullptr) {
        std::fclose(f);
    }
    return 0;
}

int run_ctrl(WorkerCtx& w) {
    ipc::ShmSpscRing cc;
    if (!attach_ring(cc, w.names.get(sup::kShmCtrlCmd))) {
        return 2;
    }
    if (!cc.producer_bind(static_cast<int32_t>(::getpid()))) {
        return 3;
    }
    w.set_ready();
    uint64_t id = (static_cast<uint64_t>(w.slot->generation.load()) << 32) | 1U;
    while (!w.stop()) {
        w.heartbeat();
        if (w.nc->arm_request.exchange(0, std::memory_order_acq_rel) != 0) {
            const auto c = make_cmd(protocol::ControlCmdType::ARM_TRADING, 0, static_cast<uint8_t>(protocol::ControlScope::GLOBAL), id++);
            push_blocking(cc, c, w);
        }
        sleep_us(200);
    }
    return 0;
}

int worker_main(std::size_t slot_idx, const char* tag, const char* run_dir) {
    WorkerCtx w{};
    w.slot_idx = slot_idx;
    std::snprintf(w.names.n.tag, sizeof(w.names.n.tag), "%s", tag);
    w.run_dir = run_dir;
    ipc::ShmRegion ctl;
    if (!ctl.attach(w.names.get(sup::kShmControl), sizeof(NodeControl), false)) {
        std::fprintf(stderr, "[llts] worker %zu: control segment missing\n", slot_idx);
        return 2;
    }
    w.nc = reinterpret_cast<NodeControl*>(ctl.header());
    if (w.nc->magic.load(std::memory_order_acquire) != sup::kNodeMagic || w.nc->schema_hash != protocol::kSchemaHash) {
        std::fprintf(stderr, "[llts] worker %zu: SCHEMA_HASH mismatch, refusing to attach\n", slot_idx);
        return 5;
    }
    w.slot = &w.nc->procs[slot_idx];
    const sup::SlotSpec spec = sup::kSlotSpecs[slot_idx];
    // --spin busy-polls only the hot path (exchange-sim, md-gw, core, ord-gw, strategies).
    // journald / telemetryd / ctrl keep sleeping so the spinners are not oversubscribed.
    w.spin = w.nc->spin_mode != 0 && spec.role != Role::JOURNALD && spec.role != Role::TELEMETRYD && spec.role != Role::CTRL;
    // Phase 4 open-loop soak: the generator and the feed handler are the system under load;
    // they always busy-poll so idle sleeps do not distort the schedule.
    if (w.nc->md_rate_steps_per_sec != 0 && (spec.role == Role::EXCHANGE_SIM || spec.role == Role::MD_GW)) {
        w.spin = true;
    }
    w.heartbeat();
    switch (spec.role) {
        case Role::JOURNALD:
            return run_journald(w);
        case Role::TELEMETRYD:
            return run_telemetryd(w);
        case Role::CTRL:
            return run_ctrl(w);
        case Role::EXCHANGE_SIM:
            return run_exchange_sim(w);
        case Role::MD_GW:
            return run_md_gw(w);
        case Role::ORD_GW:
            return run_ord_gw(w, spec.instance);
        case Role::CORE:
            return run_core(w);
        case Role::STRATEGY:
            return run_strategy(w, spec.instance);
    }
    return 1;
}

// ---------------------------------------------------------------------------------------------
// Supervisor
// ---------------------------------------------------------------------------------------------
std::string self_exe_path(const char* argv0) {
#if defined(__APPLE__)
    char buf[4096];
    uint32_t sz = sizeof(buf);
    if (_NSGetExecutablePath(buf, &sz) == 0) {
        char real[4096];
        if (::realpath(buf, real) != nullptr) {
            return real;
        }
        return buf;
    }
#elif defined(__linux__)
    char buf[4096];
    const ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
    if (n > 0) {
        buf[n] = '\0';
        return buf;
    }
#endif
    return argv0;
}

struct Supervisor {
    std::string exe;
    std::string run_dir;
    Names names{};
    bool spin{false};
    bool chaos{false};
    bool split_gateway_rx{false};
    uint64_t duration_ms{0};
    uint64_t md_rate{0};
    uint64_t quote_interval_us{0};
    uint64_t kill_drill{0};
    uint64_t strategy_kill_drill{0};
    uint64_t strategy_leash_ms{250};
    uint64_t md_min_messages{0};
    uint64_t md_min_samples{0};
    ipc::ShmRegion ctl;
    NodeControl* nc{nullptr};
    ipc::ShmBytePipe md_a, md_b, snq, sns, vi[2], vo[2];
    ipc::ShmSpmcRing mkt;
    ipc::ShmSpscRing in[sup::kNumStrategies], fl[sup::kNumStrategies], orq[sup::kNumVenues], ex[sup::kNumVenues], jtp, sc, cc;
    uint64_t cmd_id{1};
    uint64_t t0{0};
    bool pending_core_rearm{false};
    bool pending_strategy_rearm[sup::kNumStrategies]{};
    uint64_t strategy_cancel_baseline[sup::kNumStrategies]{};
    bool pending_gw_recon[sup::kNumVenues]{};

    void log(const char* fmt, ...) __attribute__((format(printf, 2, 3))) {
        va_list ap;
        va_start(ap, fmt);
        std::printf("[supervisor +%8.3f ms] ", static_cast<double>(xproc_now_ns() - t0) / 1e6);
        std::vprintf(fmt, ap);
        std::printf("\n");
        std::fflush(stdout);
        va_end(ap);
    }

    bool stage0() {
        ::mkdir(run_dir.c_str(), 0755);
        // boot_epoch: persisted counter, incremented on every supervisor cold start.
        uint64_t epoch = 0;
        const std::string ep = run_dir + "/boot_epoch";
        if (FILE* f = std::fopen(ep.c_str(), "r"); f != nullptr) {
            unsigned long long e = 0;
            if (std::fscanf(f, "%llu", &e) == 1) {
                epoch = e;
            }
            std::fclose(f);
        }
        ++epoch;
        if (FILE* f = std::fopen(ep.c_str(), "w"); f != nullptr) {
            std::fprintf(f, "%llu\n", static_cast<unsigned long long>(epoch));
            std::fclose(f);
        }
        if (!ctl.create(names.get(sup::kShmControl), sizeof(NodeControl), 0, false)) {
            log("Stage 0 FAILED: cannot create control segment %s (errno %d)", names.get(sup::kShmControl), errno);
            return false;
        }
        nc = new (ctl.header()) NodeControl{};
        nc->schema_hash = protocol::kSchemaHash;
        nc->boot_epoch = epoch;
        nc->supervisor_pid = static_cast<int32_t>(::getpid());
        nc->spin_mode = spin ? 1U : 0U;
        nc->split_gateway_rx = split_gateway_rx ? 1U : 0U;
        nc->md_rate_steps_per_sec = md_rate;
        nc->strat_quote_interval_ns = quote_interval_us * 1'000ULL;
        bool ok = md_a.create(names.get(sup::kShmMdLineA), kMdPipeBytes, epoch) &&
                  md_b.create(names.get(sup::kShmMdLineB), kMdPipeBytes, epoch) &&
                  snq.create(names.get(sup::kShmSnapReq), kSnapReqBytes, epoch) &&
                  sns.create(names.get(sup::kShmSnapResp), kSnapRespBytes, epoch) &&
                  mkt.create(names.get(sup::kShmMarket), kMarketSlots, epoch) &&
                  jtp.create(names.get(sup::kShmJournalTap), kJournalTapSlots, epoch) &&
                  sc.create(names.get(sup::kShmSupCmd), kCmdSlots, epoch) && cc.create(names.get(sup::kShmCtrlCmd), kCmdSlots, epoch);
        for (unsigned v = 0; v < sup::kNumVenues && ok; ++v) {
            ok = vi[v].create(names.get(sup::kShmVenueIn, v), kVenuePipeBytes, epoch) &&
                 vo[v].create(names.get(sup::kShmVenueOut, v), kVenuePipeBytes, epoch) &&
                 orq[v].create(names.get(sup::kShmOrder, v), kOrderSlots, epoch) &&
                 ex[v].create(names.get(sup::kShmExec, v), kExecSlots, epoch);
        }
        for (unsigned s = 0; s < sup::kNumStrategies && ok; ++s) {
            ok = in[s].create(names.get(sup::kShmIntent, s), kIntentSlots, epoch) &&
                 fl[s].create(names.get(sup::kShmFill, s), kFillSlots, epoch);
        }
        if (!ok) {
            log("Stage 0 FAILED: ring creation");
            return false;
        }
        (void)sc.producer_bind(static_cast<int32_t>(::getpid()));
        nc->magic.store(sup::kNodeMagic, std::memory_order_release);
        mark_stage(0);
        log("Stage 0: SHM ready (boot_epoch=%llu, SCHEMA_HASH=0x%016llX, tag=%s, mirrored rings, TRADING=LOCKED)",
            static_cast<unsigned long long>(epoch), static_cast<unsigned long long>(protocol::kSchemaHash), names.n.tag);
        return true;
    }

    void unlink_all() {
        const char* fixed[] = {sup::kShmControl, sup::kShmMdLineA, sup::kShmMdLineB, sup::kShmSnapReq, sup::kShmSnapResp,
                               sup::kShmMarket, sup::kShmJournalTap, sup::kShmSupCmd, sup::kShmCtrlCmd};
        for (const char* s : fixed) {
            ipc::ShmRegion::unlink(names.get(s));
        }
        for (unsigned i = 0; i < 2; ++i) {
            for (const char* s : {sup::kShmVenueIn, sup::kShmVenueOut, sup::kShmOrder, sup::kShmExec, sup::kShmIntent,
                                  sup::kShmFill}) {
                ipc::ShmRegion::unlink(names.get(s, i));
            }
        }
    }

    void mark_stage(uint32_t s) {
        nc->stage.store(s, std::memory_order_release);
        nc->stage_ts_ns[s].store(xproc_now_ns(), std::memory_order_relaxed);
    }

    bool spawn(std::size_t slot) {
        ProcSlot& ps = nc->procs[slot];
        char slot_s[8];
        std::snprintf(slot_s, sizeof(slot_s), "%zu", slot);
        std::string tag = names.n.tag;
        char* argv[] = {const_cast<char*>(exe.c_str()), const_cast<char*>("worker"), slot_s, tag.data(),
                        const_cast<char*>(run_dir.c_str()), nullptr};
        ps.generation.fetch_add(1, std::memory_order_relaxed);
        ps.state.store(static_cast<uint32_t>(ProcState::STARTING), std::memory_order_release);
        ps.heartbeat_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        ps.started_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        pid_t pid = 0;
        if (::posix_spawn(&pid, exe.c_str(), nullptr, nullptr, argv, environ) != 0) {
            log("spawn failed for slot %zu", slot);
            return false;
        }
        ps.pid.store(pid, std::memory_order_release);
        return true;
    }

    bool wait_until(uint64_t timeout_ms, auto&& pred) {
        const uint64_t deadline = xproc_now_ns() + timeout_ms * 1'000'000ULL;
        while (xproc_now_ns() < deadline) {
            if (pred()) {
                return true;
            }
            reap_and_watch();
            sleep_us(200);
        }
        return pred();
    }

    bool slot_ready(std::size_t s) const {
        return nc->procs[s].state.load(std::memory_order_acquire) == static_cast<uint32_t>(ProcState::READY);
    }

    void send_core_cmd(protocol::ControlCmdType t, uint32_t target, protocol::ControlScope scope) {
        const auto c = make_cmd(t, target, static_cast<uint8_t>(scope), cmd_id++);
        for (int i = 0; i < 100000 && !sc.try_push(c); ++i) {
            sleep_us(10);
        }
    }

    uint64_t heartbeat_timeout_ns(std::size_t slot) const {
        const Role r = sup::kSlotSpecs[slot].role;
        if (r == Role::STRATEGY) {
            return strategy_leash_ms * 1'000'000ULL;  // strategies: shortest leash (default 250 ms)
        }
        return 2'000'000'000ULL;
    }

    void on_crash(std::size_t slot, int status) {
        ProcSlot& ps = nc->procs[slot];
        const sup::SlotSpec spec = sup::kSlotSpecs[slot];
        nc->last_crash_detect_ns.store(xproc_now_ns(), std::memory_order_relaxed);
        nc->crashes_handled.fetch_add(1, std::memory_order_relaxed);
        ps.state.store(static_cast<uint32_t>(ProcState::FAULTED), std::memory_order_release);
        ps.pid.store(0, std::memory_order_release);
        ps.restarts.fetch_add(1, std::memory_order_relaxed);
        log("CRASH %s#%u (slot %zu, %s %d) -> applying isolation policy", sup::role_name(spec.role), spec.instance, slot,
            WIFSIGNALED(status) ? "signal" : "exit", WIFSIGNALED(status) ? WTERMSIG(status) : WEXITSTATUS(status));
        if (nc->shutdown.load() != 0) {
            return;
        }
        switch (spec.role) {
            case Role::STRATEGY: {
                strategy_cancel_baseline[spec.instance] = nc->strategy_cancel_done[spec.instance].load(std::memory_order_acquire);
                send_core_cmd(protocol::ControlCmdType::STRATEGY_FAULTED, spec.instance, protocol::ControlScope::STRATEGY);
                nc->strategy_faults_sent.fetch_add(1, std::memory_order_relaxed);
                const uint64_t ep = in[spec.instance].recover_after_producer_crash();
                log("  core told to mass-cancel strategy %u; intent ring producer_epoch -> %llu", spec.instance,
                    static_cast<unsigned long long>(ep));
                pending_strategy_rearm[spec.instance] = true;
                break;
            }
            case Role::CORE: {
                nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED), std::memory_order_release);
                nc->core_replayed.store(0);
                nc->core_reconciled.store(0);
                for (auto& r : orq) {
                    (void)r.recover_after_producer_crash();
                }
                for (auto& r : fl) {
                    (void)r.recover_after_producer_crash();
                }
                (void)jtp.recover_after_producer_crash();
                pending_core_rearm = true;
                log("  TRADING=LOCKED (ord-gw cancel-only, sessions kept); core rings fenced");
                break;
            }
            case Role::MD_GW:
                nc->md_synced.store(0);
                (void)mkt.recover_after_producer_crash();
                log("  market ring producer_epoch bumped; strategies resync on restart");
                break;
            case Role::ORD_GW:
                nc->session_active[spec.instance].store(0);
                (void)ex[spec.instance].recover_after_producer_crash();
                pending_gw_recon[spec.instance] = true;
                break;
            case Role::CTRL:
                (void)cc.recover_after_producer_crash();
                break;
            default:
                break;
        }
        (void)spawn(slot);
    }

    void reap_and_watch() {
        int status = 0;
        for (;;) {
            const pid_t p = ::waitpid(-1, &status, WNOHANG);
            if (p <= 0) {
                break;
            }
            for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
                if (nc->procs[s].pid.load() == p) {
                    on_crash(s, status);
                    break;
                }
            }
        }
        // Zero-syscall heartbeat watchdog: READY processes must keep heartbeat_ns fresh.
        const uint64_t now = xproc_now_ns();
        for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
            ProcSlot& ps = nc->procs[s];
            const int32_t pid = ps.pid.load();
            if (pid <= 0 || ps.state.load() != static_cast<uint32_t>(ProcState::READY)) {
                continue;
            }
            const uint64_t hb = ps.heartbeat_ns.load(std::memory_order_relaxed);
            if (now > hb && now - hb > heartbeat_timeout_ns(s)) {
                nc->hangs_detected.fetch_add(1, std::memory_order_relaxed);
                log("HUNG %s#%u (no heartbeat for %.1f ms) -> SIGKILL", sup::role_name(sup::kSlotSpecs[s].role),
                    sup::kSlotSpecs[s].instance, static_cast<double>(now - hb) / 1e6);
                ps.state.store(static_cast<uint32_t>(ProcState::FAULTED));
                ::kill(pid, SIGKILL);
                ::kill(pid, SIGCONT);
            }
        }
        // Follow-ups once restarted processes are back.
        for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
            if (pending_strategy_rearm[s] && slot_ready(sup::kSlotStrategy0 + s) &&
                nc->strategy_cancel_done[s].load(std::memory_order_acquire) > strategy_cancel_baseline[s] && nc->core_reconciled.load() != 0) {
                pending_strategy_rearm[s] = false;
                send_core_cmd(protocol::ControlCmdType::ARM_TRADING, s, protocol::ControlScope::STRATEGY);
                log("strategy %u restarted and mass cancel confirmed -> re-armed", s);
            }
        }
        if (pending_core_rearm && nc->core_reconciled.load() != 0 && slot_ready(sup::kSlotCore)) {
            pending_core_rearm = false;
            for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
                if (!pending_strategy_rearm[s]) {
                    send_core_cmd(protocol::ControlCmdType::ARM_TRADING, s, protocol::ControlScope::STRATEGY);
                }
            }
            nc->arm_request.store(1, std::memory_order_release);
            log("core replayed + reconciled -> ARM_TRADING requested via ctrl");
        }
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            if (pending_gw_recon[v] && nc->session_active[v].load() != 0 && nc->core_reconciled.load() != 0) {
                pending_gw_recon[v] = false;
                send_core_cmd(protocol::ControlCmdType::RECONCILE_REQUEST, v, protocol::ControlScope::GATEWAY);
                log("ord-gw %u session re-established -> core reconciles venue %u", v, v);
            }
        }
    }

    int run() {
        t0 = xproc_now_ns();
        unlink_all();
        if (!stage0()) {
            unlink_all();
            return 1;
        }
        // Stage 1: infrastructure (+ the simulated exchange, which is "outside" the node)
        for (std::size_t s : {sup::kSlotJournald, sup::kSlotTelemetryd, sup::kSlotCtrl, sup::kSlotExchangeSim}) {
            (void)spawn(s);
        }
        if (!wait_until(20'000, [&] {
                return slot_ready(sup::kSlotJournald) && slot_ready(sup::kSlotTelemetryd) && slot_ready(sup::kSlotCtrl) &&
                       slot_ready(sup::kSlotExchangeSim);
            })) {
            return fail("Stage 1 timeout");
        }
        mark_stage(1);
        log("Stage 1: journald / telemetryd / ctrl READY (exchange-sim up)");
        // Stage 2: core replays the journal (still LOCKED)
        (void)spawn(sup::kSlotCore);
        if (!wait_until(20'000, [&] { return nc->core_replayed.load() != 0; })) {
            return fail("Stage 2 timeout");
        }
        mark_stage(2);
        log("Stage 2: core journal replay done (%llu records)",
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReplayed].load()));
        // Stage 3: gateways
        for (std::size_t s : {sup::kSlotMdGw, sup::kSlotOrdGw0, sup::kSlotOrdGw1}) {
            (void)spawn(s);
        }
        if (!wait_until(30'000, [&] {
                return nc->md_synced.load() != 0 && nc->session_active[0].load() != 0 && nc->session_active[1].load() != 0;
            })) {
            return fail("Stage 3 timeout");
        }
        mark_stage(3);
        log("Stage 3: md-gw BOOK_SYNCED, ord-gw OUCH + FIX sessions active (exit gate CANCEL_ONLY)");
        // Stage 4: three-way reconciliation
        if (!wait_until(20'000, [&] { return nc->core_reconciled.load() != 0 && nc->core_unknown_orders.load() == 0; })) {
            return fail("Stage 4 timeout");
        }
        mark_stage(4);
        log("Stage 4: reconciliation clean (unknown=0, ghosts=%llu, orphans=%llu)",
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconGhosts].load()),
            static_cast<unsigned long long>(nc->procs[sup::kSlotCore].stat[sup::stat::kCoreReconOrphans].load()));
        // Stage 5: strategies warm up, then ARM_TRADING through ctrl
        for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
            (void)spawn(sup::kSlotStrategy0 + s);
        }
        if (!wait_until(30'000, [&] {
                bool all = true;
                for (unsigned s = 0; s < sup::kNumStrategies; ++s) {
                    all = all && slot_ready(sup::kSlotStrategy0 + s);
                }
                return all;
            })) {
            return fail("Stage 5 strategy warm-up timeout");
        }
        // Stage 5 is entered LOCKED; ARM_TRADING is its last step.
        mark_stage(5);
        nc->arm_request.store(1, std::memory_order_release);
        if (!wait_until(10'000, [&] {
                return nc->trading_state.load() == static_cast<uint32_t>(sup::TradingState::ARMED);
            })) {
            return fail("Stage 5 ARM timeout");
        }
        log("Stage 5: strategies warm, ARM_TRADING applied -> TRADING=ARMED (boot %.1f ms)",
            static_cast<double>(xproc_now_ns() - nc->stage_ts_ns[0].load()) / 1e6);

        if (kill_drill > 0) {
            run_kill_drill(kill_drill);
        }
        if (strategy_kill_drill > 0) {
            run_strategy_kill_drill(strategy_kill_drill);
        }

        const uint64_t start = xproc_now_ns();
        uint64_t chaos_next = start + 1'000'000'000ULL;
        std::size_t chaos_idx = 0;
        const std::size_t chaos_plan[] = {sup::kSlotStrategy0, sup::kSlotCore, sup::kSlotMdGw, sup::kSlotOrdGw1,
                                          sup::kSlotJournald};
        while (nc->shutdown.load() == 0) {
            reap_and_watch();
            const uint64_t now = xproc_now_ns();
            if (duration_ms != 0 && now - start > duration_ms * 1'000'000ULL) {
                break;
            }
            if (chaos && chaos_idx < std::size(chaos_plan) && now >= chaos_next) {
                const std::size_t s = chaos_plan[chaos_idx++];
                const int32_t pid = nc->procs[s].pid.load();
                if (pid > 0) {
                    log("CHAOS: kill -9 %s#%u (pid %d)", sup::role_name(sup::kSlotSpecs[s].role), sup::kSlotSpecs[s].instance,
                        pid);
                    ::kill(pid, SIGKILL);
                }
                chaos_next = now + 1'500'000'000ULL;
            }
            sleep_us(200);
        }
        if (md_rate > 0) {
            if (!wait_until(30'000, [&] {
                    return nc->sim_msgs.load() >= md_min_messages && nc->md_lat_count.load() >= md_min_samples;
                })) {
                return fail("MD sample target timeout");
            }
            if (!drain_md()) {
                return fail("MD drain timeout or inconsistent counters");
            }
        }
        return shutdown_all(0);
    }

    void run_for_ms(uint64_t ms) {
        (void)wait_until(ms, [] { return false; });
    }

    // Freeze both sources of ITCH (the schedule AND incoming client orders). The simulator
    // still serves snapshots and idle heartbeats, so even a lost tail is detectable. Only
    // compare against the final message count once the producer has acknowledged the freeze.
    bool drain_md() {
        nc->sim_pause.store(1, std::memory_order_release);
        auto accounted = [&] {
            return nc->md_fwd_msgs.load() + nc->md_gap_msgs.load() + nc->md_snap_skipped_msgs.load();
        };
        const bool caught_up = wait_until(30'000, [&] {
            return nc->sim_frozen.load(std::memory_order_acquire) != 0 && accounted() >= nc->sim_msgs.load();
        });
        const bool ok = caught_up && accounted() == nc->sim_msgs.load();
        log("md drain: %s after freeze (generated=%llu accounted=%llu)", ok ? "complete" : "FAILED",
            static_cast<unsigned long long>(nc->sim_msgs.load()), static_cast<unsigned long long>(accounted()));
        return ok;
    }

    // ---- Phase 4: emergency-stop drill -------------------------------------------------------
    // Even iterations: ctrl path (DISARM_TRADING -> core -> TRADING=LOCKED in SHM).
    // Odd iterations : out-of-band path (supervisor flips the SHM gate word directly; ord-gw reads
    //                  it before every order). Latency = command issued -> BOTH ord-gw exit gates
    //                  have observed LOCKED. Then re-ARM through core and wait for both gates.
    void run_kill_drill(uint64_t count) {
        auto h_ctrl = std::make_unique<telemetry::LatencyHistogram>();
        auto h_oob = std::make_unique<telemetry::LatencyHistogram>();
        auto h_rearm = std::make_unique<telemetry::LatencyHistogram>();
        uint64_t timeouts = 0;
        sim::FastPrng rng(0xD1E5ULL);
        log("kill drill: %llu emergency stops (alternating ctrl path / out-of-band SHM gate)",
            static_cast<unsigned long long>(count));
        // The exit gates stamp state *transitions*. Stage 5 only waits for TRADING=ARMED in SHM;
        // a gate that has not polled since then would see LOCKED -> LOCKED for the first stop and
        // never stamp it. Every stop must start from ARMED as observed by both gates (the drill
        // re-establishes this itself after each stop with the re-arm wait).
        if (!wait_until(10'000, [&] {
                return nc->gate_arm_seen_ns[0].load(std::memory_order_acquire) != 0 &&
                       nc->gate_arm_seen_ns[1].load(std::memory_order_acquire) != 0;
            })) {
            log("kill drill: exit gates never observed ARMED");
            return;
        }
        for (uint64_t i = 0; i < count && nc->shutdown.load() == 0; ++i) {
            const bool oob = (i & 1U) != 0;
            const uint64_t ts0 = xproc_now_ns();
            if (oob) {
                nc->trading_state.store(static_cast<uint32_t>(sup::TradingState::LOCKED), std::memory_order_release);
            } else {
                send_core_cmd(protocol::ControlCmdType::DISARM_TRADING, 0, protocol::ControlScope::GLOBAL);
            }
            const bool ok = wait_until(2'000, [&] {
                return nc->gate_lock_seen_ns[0].load(std::memory_order_acquire) >= ts0 &&
                       nc->gate_lock_seen_ns[1].load(std::memory_order_acquire) >= ts0;
            });
            if (!ok) {
                ++timeouts;
            } else {
                const uint64_t seen = std::max(nc->gate_lock_seen_ns[0].load(), nc->gate_lock_seen_ns[1].load());
                (oob ? h_oob : h_ctrl)->record(seen - ts0);
            }
            if (oob) {
                // keep core consistent with the gate before re-arming
                send_core_cmd(protocol::ControlCmdType::DISARM_TRADING, 0, protocol::ControlScope::GLOBAL);
            }
            const uint64_t t1 = xproc_now_ns();
            send_core_cmd(protocol::ControlCmdType::ARM_TRADING, 0, protocol::ControlScope::GLOBAL);
            if (wait_until(2'000, [&] {
                    return nc->gate_arm_seen_ns[0].load(std::memory_order_acquire) >= t1 &&
                           nc->gate_arm_seen_ns[1].load(std::memory_order_acquire) >= t1;
                })) {
                h_rearm->record(std::max(nc->gate_arm_seen_ns[0].load(), nc->gate_arm_seen_ns[1].load()) - t1);
            } else {
                ++timeouts;
            }
            run_for_ms(1 + rng.uniform(3));  // trade armed for 1-3 ms between stops
        }
        auto row = [&](const char* name, const telemetry::LatencyHistogram& h) {
            log("kill drill %s: n=%llu P50=%llu P99=%llu P99.9=%llu max=%llu ns", name,
                static_cast<unsigned long long>(h.count()), static_cast<unsigned long long>(h.percentile(50.0)),
                static_cast<unsigned long long>(h.percentile(99.0)), static_cast<unsigned long long>(h.percentile(99.9)),
                static_cast<unsigned long long>(h.max_ns()));
        };
        auto all = std::make_unique<telemetry::LatencyHistogram>();
        all->merge_from(*h_ctrl);
        all->merge_from(*h_oob);
        row("ctrl-path", *h_ctrl);
        row("oob-gate ", *h_oob);
        row("all      ", *all);
        row("re-arm   ", *h_rearm);
        log("kill drill: timeouts=%llu", static_cast<unsigned long long>(timeouts));
    }

    // ---- Phase 4: strategy-kill isolation drill ----------------------------------------------
    void run_strategy_kill_drill(uint64_t kills) {
        log("strategy-kill drill: 2 s baseline, then %llu x (kill -9 strategy0 -> re-armed + 300 ms) + 1 s baseline",
            static_cast<unsigned long long>(kills));
        nc->fault_window.store(0);
        run_for_ms(2'000);
        uint64_t window_ns = 0;
        for (uint64_t i = 0; i < kills && nc->shutdown.load() == 0; ++i) {
            const int32_t pid = nc->procs[sup::kSlotStrategy0].pid.load();
            if (pid <= 0) {
                run_for_ms(500);
                continue;
            }
            const uint64_t ts0 = xproc_now_ns();
            nc->fault_window.store(1, std::memory_order_release);
            const auto& generation = nc->procs[sup::kSlotStrategy0].generation;
            const auto old_generation = generation.load();
            ::kill(pid, SIGKILL);
            if (!wait_until(10'000, [&] {
                    return generation.load() != old_generation && !pending_strategy_rearm[0] &&
                           slot_ready(sup::kSlotStrategy0);
                })) {
                log("strategy-kill drill: restart timeout");
                break;
            }
            run_for_ms(300);
            nc->fault_window.store(0, std::memory_order_release);
            window_ns += xproc_now_ns() - ts0;
            run_for_ms(1'000);
        }
        for (unsigned v = 0; v < sup::kNumVenues; ++v) {
            run_for_ms(25);  // let ord-gw publish
            const auto& a = nc->s1_lat[v];
            const double p99_base = static_cast<double>(a[0][2].load());
            const double p99_fault = static_cast<double>(a[1][2].load());
            log("strategy-kill drill venue %u: strategy1 T2T normal n=%llu P50=%llu P99=%llu P99.9=%llu | fault-window "
                "n=%llu P50=%llu P99=%llu P99.9=%llu ns | P99 change %+.1f%%",
                v, static_cast<unsigned long long>(a[0][0].load()), static_cast<unsigned long long>(a[0][1].load()),
                static_cast<unsigned long long>(a[0][2].load()), static_cast<unsigned long long>(a[0][3].load()),
                static_cast<unsigned long long>(a[1][0].load()), static_cast<unsigned long long>(a[1][1].load()),
                static_cast<unsigned long long>(a[1][2].load()), static_cast<unsigned long long>(a[1][3].load()),
                p99_base > 0 ? (p99_fault / p99_base - 1.0) * 100.0 : 0.0);
        }
        log("strategy-kill drill: fault windows total %.1f ms, strategy restarts=%u",
            static_cast<double>(window_ns) / 1e6, nc->procs[sup::kSlotStrategy0].restarts.load());
    }

    int fail(const char* what) {
        log("FATAL: %s", what);
        return shutdown_all(1);
    }

    int shutdown_all(int rc) {
        nc->shutdown.store(1, std::memory_order_release);
        const uint64_t deadline = xproc_now_ns() + 3'000'000'000ULL;
        for (;;) {
            bool any = false;
            for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
                const int32_t pid = nc->procs[s].pid.load();
                if (pid > 0) {
                    int st = 0;
                    if (::waitpid(pid, &st, WNOHANG) == pid) {
                        nc->procs[s].pid.store(0);
                    } else {
                        any = true;
                    }
                }
            }
            if (!any) {
                break;
            }
            if (xproc_now_ns() > deadline) {
                for (std::size_t s = 0; s < sup::kNumSlots; ++s) {
                    const int32_t pid = nc->procs[s].pid.load();
                    if (pid > 0) {
                        ::kill(pid, SIGKILL);
                        int st = 0;
                        (void)::waitpid(pid, &st, 0);
                        nc->procs[s].pid.store(0);
                    }
                }
                break;
            }
            sleep_us(1000);
        }
        summary();
        unlink_all();
        return rc;
    }

    void summary() {
        const ProcSlot& gw0 = nc->procs[sup::kSlotOrdGw0];
        const ProcSlot& gw1 = nc->procs[sup::kSlotOrdGw1];
        const ProcSlot& md = nc->procs[sup::kSlotMdGw];
        const ProcSlot& sim = nc->procs[sup::kSlotExchangeSim];
        log("summary: crashes=%llu hangs=%llu arms=%llu core_pos=%lld venue_net=%lld (not quiesced: fills in flight at "
            "shutdown may differ) dup_orders=%llu stp_rejects=%llu",
            static_cast<unsigned long long>(nc->crashes_handled.load()), static_cast<unsigned long long>(nc->hangs_detected.load()),
            static_cast<unsigned long long>(nc->arm_count.load()), static_cast<long long>(nc->core_position.load()),
            static_cast<long long>(nc->venue_net_fill[0].load() + nc->venue_net_fill[1].load()),
            static_cast<unsigned long long>(nc->venue_duplicate_orders[0].load() + nc->venue_duplicate_orders[1].load()),
            static_cast<unsigned long long>(nc->core_stp_rejects.load()));
        log("summary: md packets=%llu dropA=%llu dropB=%llu dropBoth=%llu | arb gaps filled=%llu declared=%llu snapshots=%llu",
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimMdPackets].load()),
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimDropA].load()),
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimDropB].load()),
            static_cast<unsigned long long>(sim.stat[sup::stat::kSimDropBoth].load()),
            static_cast<unsigned long long>(md.stat[sup::stat::kMdGapsFilled].load()),
            static_cast<unsigned long long>(md.stat[sup::stat::kMdGapsDeclared].load()),
            static_cast<unsigned long long>(md.stat[sup::stat::kMdSnapshotsApplied].load()));
        log("summary: OUCH sent=%llu FIX sent=%llu | multi-process T2T (md-gw rx -> ord-gw tx) OUCH P50=%llu P99=%llu "
            "P99.9=%llu ns",
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwOrdersSent].load()),
            static_cast<unsigned long long>(gw1.stat[sup::stat::kGwOrdersSent].load()),
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP50].load()),
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP99].load()),
            static_cast<unsigned long long>(gw0.stat[sup::stat::kGwT2tP999].load()));
        const uint64_t gen = nc->sim_msgs.load();
        const uint64_t fwd = nc->md_fwd_msgs.load();
        const uint64_t gap = nc->md_gap_msgs.load();
        const uint64_t lost_both = nc->sim_lost_both_msgs.load();
        const uint64_t skipped = nc->md_snap_skipped_msgs.load();
        // Every generated message must be forwarded, inside a declared gap, or jumped over by a
        // snapshot resync. Anything else is unexplained loss (in-flight at shutdown when the
        // run was not drained, i.e. without --md-rate).
        const long long unexplained = static_cast<long long>(gen) - static_cast<long long>(fwd) -
                                      static_cast<long long>(gap) - static_cast<long long>(skipped);
        log("summary: phase4 md msgs generated=%llu packets=%llu forwarded=%llu gap-declared=%llu snapshot-skipped=%llu "
            "lost-on-both-lines=%llu pipe-full=%llu snapshots=%llu unexplained=%lld%s",
            static_cast<unsigned long long>(gen), static_cast<unsigned long long>(nc->sim_packets.load()),
            static_cast<unsigned long long>(fwd), static_cast<unsigned long long>(gap),
            static_cast<unsigned long long>(skipped), static_cast<unsigned long long>(lost_both),
            static_cast<unsigned long long>(nc->sim_pipe_full.load()),
            static_cast<unsigned long long>(nc->md_snapshots.load()), unexplained,
            md_rate > 0 ? " (drained)" : " (not drained: includes in-flight)");
        log("summary: phase4 md open-loop latency (scheduled -> book) n=%llu P50=%llu P99=%llu P99.9=%llu P99.99=%llu "
            "max=%llu ns | generator max lag=%llu ns late-steps=%llu | gw view erased=%llu/%llu",
            static_cast<unsigned long long>(nc->md_lat_count.load()), static_cast<unsigned long long>(nc->md_lat_p50.load()),
            static_cast<unsigned long long>(nc->md_lat_p99.load()), static_cast<unsigned long long>(nc->md_lat_p999.load()),
            static_cast<unsigned long long>(nc->md_lat_p9999.load()), static_cast<unsigned long long>(nc->md_lat_max.load()),
            static_cast<unsigned long long>(nc->sim_max_lag_ns.load()),
            static_cast<unsigned long long>(nc->sim_late_steps.load()),
            static_cast<unsigned long long>(nc->gw_view_erased[0].load()),
            static_cast<unsigned long long>(nc->gw_view_erased[1].load()));
    }
};

int supervisor_main(int argc, char** argv) {
    Supervisor s{};
    s.exe = self_exe_path(argv[0]);
    uint32_t tag = static_cast<uint32_t>(::getpid()) ^ static_cast<uint32_t>(xproc_now_ns());
    for (int i = 2; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--run-dir" && i + 1 < argc) {
            s.run_dir = argv[++i];
        } else if (a == "--tag" && i + 1 < argc) {
            tag = static_cast<uint32_t>(std::strtoul(argv[++i], nullptr, 16));
        } else if (a == "--duration-ms" && i + 1 < argc) {
            s.duration_ms = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--spin") {
            s.spin = true;
        } else if (a == "--split-gateway-rx") {
            s.split_gateway_rx = true;
        } else if (a == "--chaos") {
            s.chaos = true;
        } else if (a == "--md-rate" && i + 1 < argc) {
            s.md_rate = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--quote-interval-us" && i + 1 < argc) {
            s.quote_interval_us = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--kill-drill" && i + 1 < argc) {
            s.kill_drill = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--strategy-kill-drill" && i + 1 < argc) {
            s.strategy_kill_drill = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--md-min-messages" && i + 1 < argc) {
            s.md_min_messages = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--md-min-samples" && i + 1 < argc) {
            s.md_min_samples = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--strategy-leash-ms" && i + 1 < argc) {
            s.strategy_leash_ms = std::strtoull(argv[++i], nullptr, 10);
        }
    }
    s.names.n.set(tag);
    if (s.run_dir.empty()) {
        s.run_dir = "/tmp/llts-run-" + std::string(s.names.n.tag);
    }
    std::signal(SIGPIPE, SIG_IGN);
    return s.run();
}

}  // namespace

int main(int argc, char** argv) {
    if (argc >= 3 && std::strcmp(argv[1], "hw-sim") == 0) {
        // Phase 5 Stage B: the HAL device fast path in its own process, attached to the SHM
        // segments created by the host-side ShmDevice.
        static llts::hal::ShmDeviceServer server;
        return server.run(argv[2]);
    }
    if (argc >= 2 && std::strcmp(argv[1], "supervisor") == 0) {
        return supervisor_main(argc, argv);
    }
    if (argc >= 5 && std::strcmp(argv[1], "worker") == 0) {
        const auto slot = static_cast<std::size_t>(std::strtoul(argv[2], nullptr, 10));
        if (slot >= sup::kNumSlots) {
            return 1;
        }
        return worker_main(slot, argv[3], argv[4]);
    }
    std::fprintf(stderr,
                 "usage:\n  %s supervisor [--run-dir DIR] [--tag HEX] [--duration-ms N] [--spin] [--chaos] [--split-gateway-rx]\n"
                 "              [--md-rate STEPS_PER_SEC] [--quote-interval-us N] [--kill-drill N]\n"
                 "              [--md-min-messages N] [--md-min-samples N]\n"
                 "              [--strategy-kill-drill K] [--strategy-leash-ms MS]\n"
                 "  %s hw-sim <shm-prefix>\n",
                 argv[0], argv[0]);
    return 1;
}
