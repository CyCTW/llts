// LLTS Phase 4 benchmarks (Apple M3).
//
//   bench_phase4 [--sections 12345] [--trials N] [--soak-ms MS] [--md-rate STEPS] [--kill-drill N]
//
//   [1] open-loop load generator vs closed-loop view on the real pipeline (CO demonstration)
//   [2] Sparse Burst cold-cache test + dry_run cache warming A/B
//   [3] zero-copy transport backends: per-packet cost
//   [4] single-variable A/B of hot-path micro-optimisations (+ false-sharing padding)
//   [5] Phase 3 pending items on the multi-process node (kill-switch drill, strategy-kill
//       isolation drill, open-loop soak) - spawns llts_node
//
// Timer: cntvct_el0 ticks every ~41.67 ns on M3. Short operations are timed in batches; per-event
// percentiles below ~100 ns are quantised to multiples of 41.67 ns and say so.

#include <unistd.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/loadgen/open_loop.hpp"
#include "llts/loadgen/recorded_workload.hpp"
#include "llts/net/zero_copy_transport.hpp"
#include "llts/perf/false_sharing.hpp"
#include "llts/telemetry/latency_histogram.hpp"
#include "tests/leftovers.hpp"

using namespace llts;
using telemetry::LatencyHistogram;
using Strat = strategy::InventorySkewedMarketMaker;
using Wire = core::InMemoryWireTransport<1024>;

namespace {

uint64_t g_sink = 0;
common::HardwareClock g_clk;

// ---------------------------------------------------------------------------------------------
// statistics helpers
// ---------------------------------------------------------------------------------------------
struct Stat {
    double median{0}, lo{0}, hi{0}, ci_lo{0}, ci_hi{0};
};

double median_of(std::vector<double> v) {
    if (v.empty()) {
        return 0;
    }
    std::sort(v.begin(), v.end());
    const std::size_t n = v.size();
    return n % 2 == 1 ? v[n / 2] : 0.5 * (v[n / 2 - 1] + v[n / 2]);
}

// Median, range, and a bootstrap 95% CI of the median (2,000 deterministic resamples).
Stat summarize(const std::vector<double>& v) {
    Stat s{};
    if (v.empty()) {
        return s;
    }
    s.median = median_of(v);
    s.lo = *std::min_element(v.begin(), v.end());
    s.hi = *std::max_element(v.begin(), v.end());
    loadgen::SplitMix64 rng(0xB007ULL);
    std::vector<double> meds;
    meds.reserve(2000);
    std::vector<double> rs(v.size());
    for (int b = 0; b < 2000; ++b) {
        for (auto& x : rs) {
            x = v[static_cast<std::size_t>(rng.next() % v.size())];
        }
        meds.push_back(median_of(rs));
    }
    std::sort(meds.begin(), meds.end());
    s.ci_lo = meds[50];
    s.ci_hi = meds[1949];
    return s;
}

std::string fmt_stat(const Stat& s, int prec = 1) {
    char b[160];
    std::snprintf(b, sizeof(b), "%.*f [%.*f..%.*f] CI95 %.*f..%.*f", prec, s.median, prec, s.lo, prec, s.hi, prec,
                  s.ci_lo, prec, s.ci_hi);
    return b;
}

std::string hex(const common::Sha256::Digest& d) {
    char h[65];
    common::Sha256::to_hex(d, h);
    return std::string(h).substr(0, 16);
}

void spin_until_ns(uint64_t t) {
    while (g_clk.now_ns() < t) {
        cpu_relax();
    }
}

// ---------------------------------------------------------------------------------------------
// [1] Open-loop vs closed-loop on the real pipeline
// ---------------------------------------------------------------------------------------------
using PipeBase = core::TradingPipeline<common::SimulatedClock, Strat, Wire>;

struct PipeRig {
    common::SimulatedClock clock{1'000'000};
    std::unique_ptr<Wire> wire = std::make_unique<Wire>();
    Strat strat{loadgen::golden_mm_config()};
    std::unique_ptr<PipeBase> pipe;
    PipeRig() {
        wire->reset();
        wire->set_discard_outbound(true);
        wire->enable_tx_sha256(true);
        pipe = std::make_unique<PipeBase>(clock, strat, *wire, loadgen::golden_pipeline_config());
    }
};

void section_open_loop(const loadgen::RecordedWorkload& w) {
    std::printf("\n[1] Open-loop load generator on the real single-core pipeline (%zu recorded frames: MD datagrams + exec)\n",
                w.frames.size());
    std::printf("    latency = completion - SCHEDULED time (open loop); service = completion - actual start (what a\n"
                "    closed-loop driver reports). One frame per scheduled event, generator and pipeline on one thread.\n");
    std::printf("    %-26s | %-38s | %-38s | started >1us late\n", "load", "open-loop  P50 / P99 / P99.9 / max (ns)",
                "service    P50 / P99 / P99.9 / max (ns)");
    struct Case {
        loadgen::ArrivalPattern pat;
        uint64_t rate;
        uint64_t stall_every_ns;
    };
    const Case cases[] = {
        {loadgen::ArrivalPattern::FIXED_RATE, 1'000'000, 0},  {loadgen::ArrivalPattern::FIXED_RATE, 2'000'000, 0},
        {loadgen::ArrivalPattern::FIXED_RATE, 4'000'000, 0},  {loadgen::ArrivalPattern::FIXED_RATE, 6'000'000, 0},
        {loadgen::ArrivalPattern::FIXED_RATE, 8'000'000, 0},  {loadgen::ArrivalPattern::FIXED_RATE, 10'000'000, 0},
        {loadgen::ArrivalPattern::FIXED_RATE, 12'000'000, 0}, {loadgen::ArrivalPattern::POISSON, 4'000'000, 0},
        {loadgen::ArrivalPattern::POISSON, 8'000'000, 0},     {loadgen::ArrivalPattern::FIXED_RATE, 1'000'000, 20'000'000},
    };
    for (const Case& c : cases) {
        PipeRig rig;
        auto lat = std::make_unique<LatencyHistogram>();
        auto svc = std::make_unique<LatencyHistogram>();
        loadgen::OpenLoopSchedule sched(loadgen::ScheduleConfig{
            .pattern = c.pat, .rate_per_sec = c.rate, .start_ns = g_clk.now_ns() + 2'000'000, .seed = c.rate});
        uint64_t next_stall = 0;
        uint64_t late_1us = 0;
        const auto st = loadgen::run_open_loop(
            sched, w.frames.size(), g_clk, [](uint64_t) noexcept { cpu_relax(); },
            [&](uint64_t i, uint64_t sched_ns) noexcept {
                if (c.stall_every_ns != 0) {
                    if (next_stall == 0) {
                        next_stall = sched_ns + c.stall_every_ns;
                    }
                    if (sched_ns >= next_stall) {
                        spin_until_ns(g_clk.now_ns() + 500'000);  // injected 500 us hiccup
                        next_stall += c.stall_every_ns;
                    }
                }
                loadgen::feed_frame(*rig.pipe, rig.clock, w, w.frames[i]);
            },
            *lat, svc.get(), [&](uint64_t, uint64_t s, uint64_t start, uint64_t) noexcept {
                late_1us += start > s + 1'000 ? 1U : 0U;
            });
        char label[64];
        std::snprintf(label, sizeof(label), "%s %.1fM/s%s", loadgen::pattern_name(c.pat),
                      static_cast<double>(c.rate) / 1e6, c.stall_every_ns ? " +500us stall/20ms" : "");
        std::printf("    %-26s | %7llu %8llu %9llu %10llu | %7llu %8llu %9llu %10llu | %5.1f%%\n", label,
                    static_cast<unsigned long long>(lat->percentile(50)), static_cast<unsigned long long>(lat->percentile(99)),
                    static_cast<unsigned long long>(lat->percentile(99.9)), static_cast<unsigned long long>(lat->max_ns()),
                    static_cast<unsigned long long>(svc->percentile(50)), static_cast<unsigned long long>(svc->percentile(99)),
                    static_cast<unsigned long long>(svc->percentile(99.9)), static_cast<unsigned long long>(svc->max_ns()),
                    100.0 * static_cast<double>(late_1us) / static_cast<double>(st.events));
        if (c.stall_every_ns != 0) {
            loadgen::print_hdr_distribution(stdout, *lat, "open-loop latency, fixed 1M/s + 500us stall every 20 ms", 1);
            loadgen::print_hdr_distribution(stdout, *svc, "closed-loop (service-time) view of the SAME run", 1);
        }
        g_sink += rig.pipe->orders_sent();
    }
}

// ---------------------------------------------------------------------------------------------
// [2] Sparse Burst cold cache + dry_run warming
// ---------------------------------------------------------------------------------------------
enum class Idle : uint8_t { SLEEP, SLEEP_DRYRUN, SPIN, SPIN_DRYRUN, POLLUTE, POLLUTE_DRYRUN };
constexpr const char* kIdleName[] = {"sleep (no warm)",       "sleep-20us + dry_run",
                                     "spin (no warm)",        "spin + dry_run/20us",
                                     "spin+pollute (no warm)", "spin+pollute + dry_run/20us"};

struct BurstResult {
    std::unique_ptr<LatencyHistogram> first = std::make_unique<LatencyHistogram>();
    std::unique_ptr<LatencyHistogram> all = std::make_unique<LatencyHistogram>();
    std::unique_ptr<LatencyHistogram> rest = std::make_unique<LatencyHistogram>();
    uint64_t dry_runs{0};
    std::string sha;
};

void section_sparse_burst(const loadgen::RecordedWorkload& w, int trials) {
    constexpr uint64_t kGapNs = 50'000'000;  // 50 ms of silence
    constexpr std::size_t kBurst = 20;        // 20 frames per burst
    const std::size_t kBursts = 100;
    const std::size_t warm_frames = w.frames.size() / 4;
    std::printf("\n[2] Sparse Burst cold cache: %zu bursts x %zu frames, %llu ms silence between bursts, %d trial(s)\n",
                kBursts, kBurst, static_cast<unsigned long long>(kGapNs / 1'000'000), trials);
    std::printf("    Per-frame latency = frame processing time on the core (cntvct, 41.67 ns ticks). 'pollute' touches\n"
                "    1 MiB of a 64 MiB buffer per 20 us slice (other work sharing the core / LLC).\n");
    std::vector<uint8_t> pollute(64U << 20, 1);
    uint8_t warm[512];
    const std::size_t warm_len = loadgen::build_warmup_datagram(warm, sizeof(warm), 1, 0xFFFF'FFFF'0000ULL, 100'000);
    std::array<BurstResult, 6> res{};
    std::size_t pol_off = 0;
    for (int t = 0; t < trials; ++t) {
        for (int vi = 0; vi < 6; ++vi) {
            const auto v = static_cast<Idle>(vi);
            PipeRig rig;
            for (std::size_t i = 0; i < warm_frames; ++i) {
                loadgen::feed_frame(*rig.pipe, rig.clock, w, w.frames[i]);
            }
            std::size_t pos = warm_frames;
            const uint8_t* last_md = warm;
            std::size_t last_md_len = warm_len;
            for (std::size_t b = 0; b < kBursts && pos + kBurst <= w.frames.size(); ++b) {
                const uint64_t until = g_clk.now_ns() + kGapNs;
                while (g_clk.now_ns() < until) {
                    switch (v) {
                        case Idle::SLEEP:
                            ::usleep(static_cast<useconds_t>((until - g_clk.now_ns()) / 1'000 + 1));
                            break;
                        case Idle::SLEEP_DRYRUN:
                            ::usleep(20);
                            (void)rig.pipe->dry_run(last_md, last_md_len);
                            (void)rig.pipe->dry_run(warm, warm_len);
                            break;
                        case Idle::SPIN:
                            spin_until_ns(std::min(until, g_clk.now_ns() + 20'000));
                            break;
                        case Idle::SPIN_DRYRUN:
                            spin_until_ns(std::min(until, g_clk.now_ns() + 20'000));
                            (void)rig.pipe->dry_run(last_md, last_md_len);
                            (void)rig.pipe->dry_run(warm, warm_len);
                            break;
                        case Idle::POLLUTE:
                        case Idle::POLLUTE_DRYRUN: {
                            const uint64_t slice_end = std::min(until, g_clk.now_ns() + 20'000);
                            uint64_t acc = 0;
                            for (std::size_t k = 0; k < (1U << 20); k += 128) {
                                acc += pollute[(pol_off + k) & (pollute.size() - 1U)]++;
                            }
                            pol_off += 1U << 20;
                            g_sink += acc;
                            spin_until_ns(slice_end);
                            if (v == Idle::POLLUTE_DRYRUN) {
                                (void)rig.pipe->dry_run(last_md, last_md_len);
                                (void)rig.pipe->dry_run(warm, warm_len);
                            }
                            break;
                        }
                    }
                }
                for (std::size_t k = 0; k < kBurst; ++k, ++pos) {
                    const auto& f = w.frames[pos];
                    rig.clock.set_ns(f.ts_ns);
                    const uint64_t t0 = common::HardwareClock::read_ticks_serialized();
                    if (f.is_exec) {
                        (void)rig.pipe->on_exec_wire_bytes(w.data(f), f.len);
                    } else {
                        (void)rig.pipe->on_md_datagram(w.data(f), f.len);
                    }
                    const uint64_t t1 = common::HardwareClock::read_ticks_serialized();
                    const uint64_t ns = g_clk.delta_ticks_to_ns(t1 - t0);
                    res[static_cast<std::size_t>(vi)].all->record(ns);
                    (k == 0 ? res[static_cast<std::size_t>(vi)].first : res[static_cast<std::size_t>(vi)].rest)->record(ns);
                    if (!f.is_exec) {
                        last_md = w.data(f);
                        last_md_len = f.len;
                    }
                }
            }
            // Remaining frames, untimed, so the final digest covers the whole workload.
            for (; pos < w.frames.size(); ++pos) {
                loadgen::feed_frame(*rig.pipe, rig.clock, w, w.frames[pos]);
            }
            res[static_cast<std::size_t>(vi)].dry_runs += rig.pipe->dry_runs();
            res[static_cast<std::size_t>(vi)].sha = hex(loadgen::finalize_digest(*rig.pipe, rig.wire->tx_sha256()).sha);
        }
    }
    std::printf("    %-28s | %-34s | %-30s | %s\n", "idle behaviour", "first frame P50 / P90 / P99 / max", "frames 2..20 P50/P99",
                "all P99.9/P50  dry_runs  digest");
    for (int vi = 0; vi < 6; ++vi) {
        const auto& r = res[static_cast<std::size_t>(vi)];
        const double ratio = static_cast<double>(r.all->percentile(99.9)) / static_cast<double>(std::max<uint64_t>(1, r.all->percentile(50)));
        std::printf("    %-28s | %6llu %7llu %7llu %9llu | %6llu %7llu              | %5.1fx %9llu  %s\n", kIdleName[vi],
                    static_cast<unsigned long long>(r.first->percentile(50)), static_cast<unsigned long long>(r.first->percentile(90)),
                    static_cast<unsigned long long>(r.first->percentile(99)), static_cast<unsigned long long>(r.first->max_ns()),
                    static_cast<unsigned long long>(r.rest->percentile(50)), static_cast<unsigned long long>(r.rest->percentile(99)),
                    ratio, static_cast<unsigned long long>(r.dry_runs), r.sha.c_str());
    }
    // Hot reference: the same frames back-to-back with no gaps at all.
    {
        PipeRig rig;
        auto hot = std::make_unique<LatencyHistogram>();
        for (std::size_t i = 0; i < w.frames.size(); ++i) {
            const auto& f = w.frames[i];
            rig.clock.set_ns(f.ts_ns);
            const uint64_t t0 = common::HardwareClock::read_ticks_serialized();
            if (f.is_exec) {
                (void)rig.pipe->on_exec_wire_bytes(w.data(f), f.len);
            } else {
                (void)rig.pipe->on_md_datagram(w.data(f), f.len);
            }
            const uint64_t t1 = common::HardwareClock::read_ticks_serialized();
            if (i >= warm_frames) {
                hot->record(g_clk.delta_ticks_to_ns(t1 - t0));
            }
        }
        std::printf("    %-28s | P50 %llu  P99 %llu  P99.9 %llu  max %llu ns (P99.9/P50 %.1fx)\n", "hot (no gaps) reference",
                    static_cast<unsigned long long>(hot->percentile(50)), static_cast<unsigned long long>(hot->percentile(99)),
                    static_cast<unsigned long long>(hot->percentile(99.9)), static_cast<unsigned long long>(hot->max_ns()),
                    static_cast<double>(hot->percentile(99.9)) / static_cast<double>(std::max<uint64_t>(1, hot->percentile(50))));
    }
    // Cost of one dry_run (batch timed).
    {
        PipeRig rig;
        for (std::size_t i = 0; i < warm_frames; ++i) {
            loadgen::feed_frame(*rig.pipe, rig.clock, w, w.frames[i]);
        }
        constexpr int kN = 200'000;
        const uint64_t t0 = g_clk.now_ns_serialized();
        for (int i = 0; i < kN; ++i) {
            (void)rig.pipe->dry_run(warm, warm_len);
        }
        const uint64_t t1 = g_clk.now_ns_serialized();
        std::printf("    dry_run cost (warm, batch of %d): %.1f ns/call\n", kN,
                    static_cast<double>(t1 - t0) / static_cast<double>(kN));
    }
}

// ---------------------------------------------------------------------------------------------
// [3] Transport backends
// ---------------------------------------------------------------------------------------------
template <typename T>
void bench_desc_backend(const char* name) {
    auto t = std::make_unique<T>();
    uint8_t frame[64] = {1, 2, 3};
    std::array<net::RxPacket, 64> pk{};
    for (const std::size_t burst : {std::size_t{1}, std::size_t{32}}) {
        constexpr std::size_t kRounds = 400'000;
        const uint64_t t0 = g_clk.now_ns_serialized();
        uint64_t sink = 0;
        for (std::size_t r = 0; r < kRounds / burst; ++r) {
            for (std::size_t k = 0; k < burst; ++k) {
                (void)t->peer_send(net::Channel::MD, frame, sizeof(frame), r);
            }
            const std::size_t n = t->rx_burst(net::Channel::MD, pk.data(), burst);
            for (std::size_t i = 0; i < n; ++i) {
                sink += pk[i].data[1];
            }
            t->rx_release(pk.data(), n);
        }
        const uint64_t t1 = g_clk.now_ns_serialized();
        g_sink += sink;
        std::printf("    %-14s RX burst=%-2zu : %6.2f ns/packet (incl. simulated NIC DMA copy of 64 B)\n", name, burst,
                    static_cast<double>(t1 - t0) / static_cast<double>(kRounds));
    }
    {
        constexpr std::size_t kRounds = 400'000;
        const uint64_t t0 = g_clk.now_ns_serialized();
        uint8_t out[128];
        for (std::size_t r = 0; r < kRounds; ++r) {
            const net::TxSlot s = t->tx_acquire(47);
            if (s.data != nullptr) {
                std::memcpy(s.data, frame, 47);
                (void)t->tx_commit(s, 47);
            }
            (void)t->tx_flush();
            g_sink += t->peer_recv(out, sizeof(out));
        }
        const uint64_t t1 = g_clk.now_ns_serialized();
        std::printf("    %-14s TX 1-by-1   : %6.2f ns/frame (acquire+write+commit+flush, simulated wire copy)\n", name,
                    static_cast<double>(t1 - t0) / static_cast<double>(kRounds));
    }
}

void section_transport() {
    std::printf("\n[3] ZeroCopyTransport backends (macOS: kernel-bypass backends are in-memory MOCKS of the descriptor\n"
                "    semantics - their numbers are the cost of the abstraction, NOT of a real NIC)\n");
    bench_desc_backend<net::InMemoryZcTransport<256, 2048>>("in-memory");
    bench_desc_backend<net::MockEfViTransport<256, 2048>>("mock-ef_vi");
    bench_desc_backend<net::MockDpdkTransport<256, 2048>>("mock-dpdk");
    bench_desc_backend<net::MockAfXdpTransport<256, 2048>>("mock-af_xdp");
    // SHM (in-process both ends) and POSIX loopback (real syscalls)
    {
        char nm[3][32];
        for (int i = 0; i < 3; ++i) {
            std::snprintf(nm[i], sizeof(nm[i]), "/llts4b%d_%u", i, static_cast<unsigned>(::getpid()));
        }
        auto md = std::make_unique<ipc::ShmBytePipe>();
        auto ex = std::make_unique<ipc::ShmBytePipe>();
        auto out = std::make_unique<ipc::ShmBytePipe>();
        if (md->create(nm[0], 1U << 20, 1) && ex->create(nm[1], 1U << 16, 1) && out->create(nm[2], 1U << 16, 1)) {
            auto t = std::make_unique<net::ShmZcTransport<common::HardwareClock>>(g_clk, md.get(), ex.get(), out.get());
            uint8_t frame[64] = {1};
            std::array<net::RxPacket, 64> pk{};
            for (const std::size_t burst : {std::size_t{1}, std::size_t{32}}) {
                constexpr std::size_t kRounds = 400'000;
                const uint64_t t0 = g_clk.now_ns_serialized();
                for (std::size_t r = 0; r < kRounds / burst; ++r) {
                    for (std::size_t k = 0; k < burst; ++k) {
                        (void)md->write(frame, sizeof(frame), 0);
                    }
                    const std::size_t n = t->rx_burst(net::Channel::MD, pk.data(), burst);
                    g_sink += n;
                    t->rx_release(pk.data(), n);
                }
                const uint64_t t1 = g_clk.now_ns_serialized();
                std::printf("    %-14s RX burst=%-2zu : %6.2f ns/packet (writer + zero-copy lend + in-order release)\n", "shm",
                            burst, static_cast<double>(t1 - t0) / static_cast<double>(kRounds));
            }
        }
        for (auto* n : nm) {
            ipc::ShmRegion::unlink(n);
        }
    }
    {
        auto t = std::make_unique<net::PosixZcTransport<common::HardwareClock>>(g_clk);
        auto peer = std::make_unique<core::PosixLoopbackExchangeSocket>();
        uint16_t up = 0, tp = 0;
        if (t->bind_udp_receiver(up) && peer->init_server(up, tp) && t->connect_tcp(tp) && peer->accept_client()) {
            uint8_t frame[64] = {1};
            std::array<net::RxPacket, 16> pk{};
            constexpr std::size_t kRounds = 100'000;
            auto h = std::make_unique<LatencyHistogram>();
            const uint64_t t0 = g_clk.now_ns_serialized();
            for (std::size_t r = 0; r < kRounds; ++r) {
                const uint64_t s0 = g_clk.now_ns();
                (void)peer->send_md_udp(frame, sizeof(frame));
                std::size_t n = 0;
                while ((n = t->rx_burst(net::Channel::MD, pk.data(), 1)) == 0) {
                }
                h->record(pk[0].ts_ns - s0);
                t->rx_release(pk.data(), n);
            }
            const uint64_t t1 = g_clk.now_ns_serialized();
            std::printf("    %-14s UDP loopback sendto->recv : %6.0f ns/packet round, one-way P50 %llu / P99 %llu / P99.9 %llu ns"
                        " (sw-poll ts)\n",
                        "posix", static_cast<double>(t1 - t0) / static_cast<double>(kRounds),
                        static_cast<unsigned long long>(h->percentile(50)), static_cast<unsigned long long>(h->percentile(99)),
                        static_cast<unsigned long long>(h->percentile(99.9)));
        }
    }
}

// ---------------------------------------------------------------------------------------------
// [4] Single-variable A/B
// ---------------------------------------------------------------------------------------------
template <unsigned Mask>
using TuningOf = core::HotPathTuning<(Mask & 1U) != 0, (Mask & 2U) != 0, (Mask & 4U) != 0, (Mask & 8U) != 0>;

struct Trial {
    double ns_per_frame{0};
    double p50{0}, p99{0}, p999{0};
    std::string sha;
};

template <unsigned Mask>
Trial run_trial(const loadgen::RecordedWorkload& w) {
    using Pipe = core::TradingPipeline<common::SimulatedClock, Strat, Wire, 65536, 131072, TuningOf<Mask>>;
    common::SimulatedClock clock(1'000'000);
    auto wire = std::make_unique<Wire>();
    wire->reset();
    wire->set_discard_outbound(true);
    wire->enable_tx_sha256(true);
    Strat strat(loadgen::golden_mm_config());
    auto pipe = std::make_unique<Pipe>(clock, strat, *wire, loadgen::golden_pipeline_config());
    auto h = std::make_unique<LatencyHistogram>();
    const uint64_t start = g_clk.now_ns_serialized();
    for (const auto& f : w.frames) {
        clock.set_ns(f.ts_ns);
        const uint64_t t0 = common::HardwareClock::read_ticks();
        if (f.is_exec) {
            (void)pipe->on_exec_wire_bytes(w.data(f), f.len);
        } else {
            (void)pipe->on_md_datagram(w.data(f), f.len);
        }
        const uint64_t t1 = common::HardwareClock::read_ticks();
        h->record(g_clk.delta_ticks_to_ns(t1 - t0));
    }
    const uint64_t end = g_clk.now_ns_serialized();
    Trial t{};
    t.ns_per_frame = static_cast<double>(end - start) / static_cast<double>(w.frames.size());
    t.p50 = static_cast<double>(h->percentile(50));
    t.p99 = static_cast<double>(h->percentile(99));
    t.p999 = static_cast<double>(h->percentile(99.9));
    t.sha = hex(loadgen::finalize_digest(*pipe, wire->tx_sha256()).sha);
    return t;
}

template <unsigned MaskB>
void ab_experiment(const char* name, const loadgen::RecordedWorkload& w, int trials) {
    std::vector<double> a_ns, b_ns, a99, b99, a999, b999;
    bool identical = true;
    std::string sha_a;
    (void)run_trial<0U>(w);  // warm-up, discarded
    (void)run_trial<MaskB>(w);
    for (int t = 0; t < trials; ++t) {
        // alternate order each trial (ABBA...) to cancel slow drift
        Trial ta{}, tb{};
        if ((t & 1) == 0) {
            ta = run_trial<0U>(w);
            tb = run_trial<MaskB>(w);
        } else {
            tb = run_trial<MaskB>(w);
            ta = run_trial<0U>(w);
        }
        identical = identical && ta.sha == tb.sha;
        sha_a = ta.sha;
        a_ns.push_back(ta.ns_per_frame);
        b_ns.push_back(tb.ns_per_frame);
        a99.push_back(ta.p99);
        b99.push_back(tb.p99);
        a999.push_back(ta.p999);
        b999.push_back(tb.p999);
    }
    const Stat sa = summarize(a_ns), sb = summarize(b_ns);
    const double worst_a = *std::max_element(a999.begin(), a999.end());
    const double worst_b = *std::max_element(b999.begin(), b999.end());
    const double thr_gain = sa.median / sb.median - 1.0;          // >0 = B faster
    const double p999_gain = 1.0 - worst_b / std::max(1.0, worst_a);  // >0 = B better tail
    const bool keep = identical && (p999_gain >= 0.20 || thr_gain >= 0.30);
    std::printf("    %-24s A ns/frame %s\n", name, fmt_stat(sa, 2).c_str());
    std::printf("    %-24s B ns/frame %s  -> throughput %+.1f%%\n", "", fmt_stat(sb, 2).c_str(), thr_gain * 100.0);
    std::printf("    %-24s P99 med A %.0f / B %.0f ns | worst-trial P99.9 A %.0f / B %.0f ns (%+.1f%%) | bit-identical %s (%s)\n",
                "", median_of(a99), median_of(b99), worst_a, worst_b, p999_gain * 100.0, identical ? "YES" : "NO",
                sha_a.c_str());
    std::printf("    %-24s Astra gate (worst P99.9 -20%% or throughput +30%%): %s\n", "", keep ? "PASS -> keep" : "FAIL -> revert");
}

template <perf::CursorLayout L>
double fs_trial(uint64_t n) {
    const auto r = perf::run_spsc_counter<L>(n);
    g_sink += r.checksum;
    return static_cast<double>(n) / (static_cast<double>(r.elapsed_ns) / 1e9) / 1e6;
}

void section_ab(const loadgen::RecordedWorkload& w, int trials) {
    std::printf("\n[4] Single-variable A/B on the hot path (A = baseline, B = one switch on), %d trials each, order\n"
                "    alternated per trial; median [min..max] + bootstrap 95%% CI of the median. Workload: %zu frames.\n",
                trials, w.frames.size());
    ab_experiment<1U>("two-pass + prefetch", w, trials);
    ab_experiment<2U>("branchless risk", w, trials);
    ab_experiment<4U>("OMS key SoA", w, trials);
    ab_experiment<8U>("decode hints", w, trials);
    ab_experiment<15U>("all four together", w, trials);

    std::printf("    false-sharing padding of SPSC cursors (2 threads, 20M items, M items/s):\n");
    constexpr uint64_t kItems = 20'000'000;
    std::vector<double> pk, p64, p128;
    (void)fs_trial<perf::CursorLayout::PAD_128>(kItems / 4);
    for (int t = 0; t < trials; ++t) {
        pk.push_back(fs_trial<perf::CursorLayout::PACKED>(kItems));
        p64.push_back(fs_trial<perf::CursorLayout::PAD_64>(kItems));
        p128.push_back(fs_trial<perf::CursorLayout::PAD_128>(kItems));
    }
    std::printf("      packed  %s\n      pad-64  %s\n      pad-128 %s\n", fmt_stat(summarize(pk)).c_str(),
                fmt_stat(summarize(p64)).c_str(), fmt_stat(summarize(p128)).c_str());
}

// ---------------------------------------------------------------------------------------------
// [5] multi-process node drills
// ---------------------------------------------------------------------------------------------
void run_node(const std::string& args, const char* title) {
    std::printf("\n    $ llts_node supervisor %s   # %s\n", args.c_str(), title);
    std::fflush(stdout);
    static int n = 0;
    const std::string cmd = std::string(LLTS_NODE_PATH) + " supervisor " + args + " --run-dir " +
                            test::run_dir("node-" + std::to_string(n++)) + " 2>&1";
    FILE* p = ::popen(cmd.c_str(), "r");
    if (p == nullptr) {
        std::printf("    popen failed\n");
        return;
    }
    char line[1024];
    while (std::fgets(line, sizeof(line), p) != nullptr) {
        if (std::strstr(line, "drill") != nullptr || std::strstr(line, "summary") != nullptr ||
            std::strstr(line, "FATAL") != nullptr || std::strstr(line, "boot") != nullptr) {
            std::printf("    %s", line);
        }
    }
    (void)::pclose(p);
}

void section_node(uint64_t soak_ms, uint64_t md_rate, uint64_t kill_n) {
    std::printf("\n[5] Phase 3 pending items on the 10-process node (llts_node)\n");
    const std::string tag = std::to_string(::getpid() % 100000);
    run_node("--duration-ms 500 --kill-drill " + std::to_string(kill_n), "emergency-stop drill, default idle mode");
    run_node("--spin --duration-ms 500 --kill-drill " + std::to_string(kill_n), "emergency-stop drill, --spin");
    run_node("--duration-ms 500 --strategy-kill-drill 10", "kill strategy0 10x, strategy1 P99 in/out of fault windows");
    run_node("--spin --duration-ms 500 --strategy-kill-drill 10", "same, --spin");
    run_node("--md-rate " + std::to_string(md_rate) + " --quote-interval-us 2000 --duration-ms " + std::to_string(soak_ms),
             "open-loop MD soak");
}

}  // namespace

int main(int argc, char** argv) {
    // A soak may be long and write a lot.
    ::setenv("LLTS_TEST_MAX_SECONDS", "0", 0);
    ::setenv("LLTS_TEST_MAX_MB", "0", 0);
    std::string sections = "12345";
    int trials = 9;
    uint64_t soak_ms = 30'000;
    uint64_t md_rate = 420'000;
    uint64_t kill_n = 1'000;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--sections" && i + 1 < argc) {
            sections = argv[++i];
        } else if (a == "--trials" && i + 1 < argc) {
            trials = std::atoi(argv[++i]);
        } else if (a == "--soak-ms" && i + 1 < argc) {
            soak_ms = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--md-rate" && i + 1 < argc) {
            md_rate = std::strtoull(argv[++i], nullptr, 10);
        } else if (a == "--kill-drill" && i + 1 < argc) {
            kill_n = std::strtoull(argv[++i], nullptr, 10);
        }
    }
    std::printf("================================================================================================\n");
    std::printf(" LLTS Phase 4 benchmarks | hw.ncpu=%u | page %zu B | cache line %zu B | cntfrq %llu Hz (tick ~41.67 ns on M3)\n",
                std::thread::hardware_concurrency(), os_page_size(), kCacheLineSize,
                static_cast<unsigned long long>(g_clk.frequency_hz()));
    std::printf("================================================================================================\n");
    const bool need_w = sections.find_first_of("124") != std::string::npos;
    loadgen::RecordedWorkload w;
    if (need_w) {
        w = loadgen::record_closed_loop(100'000, 0x9E3779B97F4A7C15ULL);
        std::printf(" recorded workload: %zu frames (%llu MD, %llu exec), %llu orders in the live run\n", w.frames.size(),
                    static_cast<unsigned long long>(w.md_frames), static_cast<unsigned long long>(w.exec_frames),
                    static_cast<unsigned long long>(w.live_orders_sent));
    }
    if (sections.find('1') != std::string::npos) {
        section_open_loop(w);
    }
    if (sections.find('2') != std::string::npos) {
        section_sparse_burst(w, std::max(1, trials / 3));
    }
    if (sections.find('3') != std::string::npos) {
        section_transport();
    }
    if (sections.find('4') != std::string::npos) {
        section_ab(w, trials);
    }
    if (sections.find('5') != std::string::npos) {
        section_node(soak_ms, md_rate, kill_n);
    }
    std::printf("\n(sink %llu)\n", static_cast<unsigned long long>(g_sink));
    test::Leftovers::get().finish(true);
    return 0;
}
