#include "tests/test_framework.hpp"

#include <unistd.h>

#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/ipc/shm_ring.hpp"
#include "llts/loadgen/recorded_workload.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/net/zero_copy_transport.hpp"

using namespace llts;
using net::Channel;
using net::RxPacket;
using net::TxSlot;

namespace {

constexpr std::size_t kN = 64;     // buffers per direction in the conformance backends
constexpr std::size_t kBuf = 2048;

using InMem = net::InMemoryZcTransport<kN, kBuf>;
using EfVi = net::MockEfViTransport<kN, kBuf>;
using Dpdk = net::MockDpdkTransport<kN, kBuf>;
using AfXdp = net::MockAfXdpTransport<kN, kBuf>;

void fill_pattern(uint8_t* p, std::size_t n, uint32_t seq) {
    std::memcpy(p, &seq, 4);
    for (std::size_t i = 4; i < n; ++i) {
        p[i] = static_cast<uint8_t>(seq * 31U + i);
    }
}

bool check_pattern(const uint8_t* p, std::size_t n, uint32_t seq) {
    uint32_t s = 0;
    std::memcpy(&s, p, 4);
    if (s != seq) {
        return false;
    }
    for (std::size_t i = 4; i < n; ++i) {
        if (p[i] != static_cast<uint8_t>(seq * 31U + i)) {
            return false;
        }
    }
    return true;
}

uint32_t seq_of(const RxPacket& p) {
    uint32_t s = 0;
    std::memcpy(&s, p.data, 4);
    return s;
}

// ------------------------------------------------------------------------------------------
// Generic conformance suite for every backend with an in-memory peer (peer_send / peer_recv).
// ------------------------------------------------------------------------------------------
template <typename T>
void conformance(const char* label) {
    auto t = std::make_unique<T>();
    const net::TransportCaps caps = t->caps();
    std::printf("  [%s] zero_copy_rx=%d kernel_bypass=%d ts=%s max_burst=%u\n", label, caps.zero_copy_rx,
                caps.kernel_bypass, net::ts_source_name(caps.rx_ts), caps.max_burst);
    LLTS_EXPECT_GT(caps.max_burst, 0U);
    uint8_t frame[200];

    // C1 + C2: lend every buffer, keep them; extra packets are dropped, lent data untouched.
    std::vector<RxPacket> held;
    for (uint32_t s = 0; s < kN + 5; ++s) {
        fill_pattern(frame, sizeof(frame), s);
        const bool ok = t->peer_send(Channel::MD, frame, sizeof(frame), 1'000 + s);
        LLTS_EXPECT_EQ(ok, s < kN);
    }
    LLTS_EXPECT_EQ(t->stats().rx_dropped_no_buffer, 5ULL);
    std::array<RxPacket, 128> pk{};
    for (;;) {
        const std::size_t n = t->rx_burst(Channel::MD, pk.data(), pk.size());
        // C3: never more than max_burst per call
        LLTS_EXPECT_LE(n, static_cast<std::size_t>(caps.max_burst));
        if (n == 0) {
            break;
        }
        held.insert(held.end(), pk.begin(), pk.begin() + static_cast<std::ptrdiff_t>(n));
    }
    LLTS_EXPECT_EQ(held.size(), kN);
    // Nothing can arrive while every buffer is lent (no overwrite):
    fill_pattern(frame, sizeof(frame), 999);
    LLTS_EXPECT_FALSE(t->peer_send(Channel::MD, frame, sizeof(frame), 0));
    bool intact = true;
    bool ordered = true;
    for (std::size_t i = 0; i < held.size(); ++i) {
        intact = intact && check_pattern(held[i].data, held[i].len, static_cast<uint32_t>(i));
        ordered = ordered && seq_of(held[i]) == i;
        // C5: timestamp + source travel with the packet
        LLTS_EXPECT_EQ(held[i].ts_src, caps.rx_ts);
        LLTS_EXPECT_EQ(held[i].ts_ns, 1'000ULL + i);
        LLTS_EXPECT_EQ(held[i].ch, Channel::MD);
    }
    LLTS_EXPECT_TRUE(intact);
    LLTS_EXPECT_TRUE(ordered);

    // C1: out-of-order release is legal; released buffers are reusable, still-held ones intact.
    std::vector<RxPacket> odd, even;
    for (std::size_t i = 0; i < held.size(); ++i) {
        (i % 2 == 0 ? even : odd).push_back(held[i]);
    }
    t->rx_release(odd.data(), odd.size());
    for (uint32_t s = 0; s < odd.size(); ++s) {
        fill_pattern(frame, sizeof(frame), 5'000 + s);
        LLTS_EXPECT_TRUE(t->peer_send(Channel::MD, frame, sizeof(frame), 0));
    }
    bool even_intact = true;
    for (const auto& p : even) {
        even_intact = even_intact && check_pattern(p.data, p.len, seq_of(p)) && seq_of(p) % 2 == 0 && seq_of(p) < kN;
    }
    LLTS_EXPECT_TRUE(even_intact);
    // Double release / unknown buffer -> contract violation counted, no crash, no corruption.
    const uint64_t v0 = t->stats().contract_violations;
    t->rx_release(odd.data(), 1);
    RxPacket bogus{};
    bogus.buf_id = 0xFFFFU;
    t->rx_release(&bogus, 1);
    LLTS_EXPECT_EQ(t->stats().contract_violations, v0 + 2);
    t->rx_release(even.data(), even.size());
    // Drain the re-sent ones, check ordering continues
    uint32_t expect = 5'000;
    for (;;) {
        const std::size_t n = t->rx_burst(Channel::MD, pk.data(), pk.size());
        if (n == 0) {
            break;
        }
        for (std::size_t i = 0; i < n; ++i) {
            LLTS_EXPECT_EQ(seq_of(pk[i]), expect);
            ++expect;
        }
        t->rx_release(pk.data(), n);
    }
    LLTS_EXPECT_EQ(expect, 5'000U + static_cast<uint32_t>(odd.size()));
    LLTS_EXPECT_EQ(t->rx_posted(), kN);

    // Channels are independent queues.
    fill_pattern(frame, 64, 1);
    LLTS_EXPECT_TRUE(t->peer_send(Channel::EXEC, frame, 64, 7));
    LLTS_EXPECT_EQ(t->rx_burst(Channel::MD, pk.data(), 4), 0U);
    LLTS_REQUIRE(t->rx_burst(Channel::EXEC, pk.data(), 4) == 1U);
    LLTS_EXPECT_EQ(pk[0].ch, Channel::EXEC);
    t->rx_release(pk.data(), 1);

    // C4: TX ownership and back-pressure.
    std::vector<TxSlot> slots;
    for (std::size_t i = 0; i < kN + 3; ++i) {
        const TxSlot s = t->tx_acquire(100);
        if (s.data == nullptr) {
            break;
        }
        slots.push_back(s);
    }
    LLTS_EXPECT_EQ(slots.size(), kN);
    LLTS_EXPECT_GE(t->stats().tx_backpressure, 1ULL);
    // abort one, commit the rest in order
    LLTS_EXPECT_TRUE(t->tx_commit(slots[0], 0));
    for (std::size_t i = 1; i < slots.size(); ++i) {
        fill_pattern(slots[i].data, 100, static_cast<uint32_t>(i));
        LLTS_EXPECT_TRUE(t->tx_commit(slots[i], 100));
    }
    // committing a slot twice is a violation
    const uint64_t v1 = t->stats().contract_violations;
    (void)t->tx_commit(slots[1], 100);
    LLTS_EXPECT_EQ(t->stats().contract_violations, v1 + 1);
    const std::size_t flushed = t->tx_flush();
    LLTS_EXPECT_EQ(flushed, kN - 1);
    uint32_t want = 1;
    bool tx_ordered = true;
    while (const std::size_t n = t->peer_recv(frame, sizeof(frame))) {
        tx_ordered = tx_ordered && n == 100 && check_pattern(frame, 100, want);
        ++want;
    }
    LLTS_EXPECT_TRUE(tx_ordered);
    LLTS_EXPECT_EQ(want, static_cast<uint32_t>(kN));
    // Buffers come back after completion (possibly deferred): eventually acquirable again.
    std::size_t reacquired = 0;
    for (int round = 0; round < 4 && reacquired < kN; ++round) {
        for (;;) {
            const TxSlot s = t->tx_acquire(10);
            if (s.data == nullptr) {
                break;
            }
            fill_pattern(s.data, 10, 0);
            (void)t->tx_commit(s, 10);
            ++reacquired;
        }
        (void)t->tx_flush();
        while (t->peer_recv(frame, sizeof(frame)) > 0) {
        }
    }
    LLTS_EXPECT_GE(reacquired, kN);

    // C6: steady-state RX/TX allocates nothing.
    uint64_t allocs = 0;
    {
        memory::ScopedNoAlloc guard(true);
        for (uint32_t s = 0; s < 10'000; ++s) {
            fill_pattern(frame, 80, s);
            (void)t->peer_send(Channel::MD, frame, 80, s);
            const std::size_t n = t->rx_burst(Channel::MD, pk.data(), 8);
            t->rx_release(pk.data(), n);
            const TxSlot ts = t->tx_acquire(80);
            if (ts.data != nullptr) {
                std::memcpy(ts.data, frame, 80);
                (void)t->tx_commit(ts, 80);
            }
            (void)t->tx_flush();
            while (t->peer_recv(frame, sizeof(frame)) > 0) {
            }
        }
        allocs = guard.allocs_since_enter();
    }
    LLTS_EXPECT_EQ(allocs, 0ULL);
}

// ------------------------------------------------------------------------------------------
// Pipeline equivalence: the recorded golden workload through a backend must produce the
// exact same transmitted bytes + final state as the plain replay.
// ------------------------------------------------------------------------------------------
using Strat = strategy::InventorySkewedMarketMaker;

template <typename T>
loadgen::ReplayDigest pipeline_through(const loadgen::RecordedWorkload& w) {
    auto t = std::make_unique<T>();
    net::ZcEgressAdapter<T> egress(*t);
    egress.enable_sha(true);
    common::SimulatedClock clock(1'000'000);
    Strat strat(loadgen::golden_mm_config());
    using Pipe = core::TradingPipeline<common::SimulatedClock, Strat, net::ZcEgressAdapter<T>>;
    auto pipe = std::make_unique<Pipe>(clock, strat, egress, loadgen::golden_pipeline_config());
    uint8_t out[512];
    for (const auto& f : w.frames) {
        const bool delivered = t->peer_send(f.is_exec ? Channel::EXEC : Channel::MD, w.data(f), f.len, f.ts_ns);
        LLTS_EXPECT_TRUE(delivered);
        // the frame's timestamp drives the core clock (as in replay)
        clock.set_ns(f.ts_ns);
        while (net::drive_zero_copy(*t, *pipe) > 0) {
        }
        while (t->peer_recv(out, sizeof(out)) > 0) {
        }
    }
    LLTS_EXPECT_EQ(egress.tx_failed(), 0ULL);
    LLTS_EXPECT_EQ(t->stats().contract_violations, 0ULL);
    return loadgen::finalize_digest(*pipe, egress.sha());
}

std::string hex(const common::Sha256::Digest& d) {
    char h[65];
    common::Sha256::to_hex(d, h);
    return h;
}

using Pipe0 = core::TradingPipeline<common::SimulatedClock, Strat, core::InMemoryWireTransport<1024>>;

}  // namespace

LLTS_TEST(ContractInMemory) { conformance<InMem>("in-memory"); }
LLTS_TEST(ContractMockEfVi) { conformance<EfVi>("mock-ef_vi"); }
LLTS_TEST(ContractMockDpdk) { conformance<Dpdk>("mock-dpdk"); }
LLTS_TEST(ContractMockAfXdp) { conformance<AfXdp>("mock-af_xdp"); }

LLTS_TEST(PipelineBitIdenticalAcrossDescriptorBackends) {
    const auto w = loadgen::record_closed_loop(20'000, 0x9E3779B97F4A7C15ULL);
    const auto ref = loadgen::replay_digest<Pipe0>(w);
    const std::string golden = hex(ref.sha);
    LLTS_EXPECT_TRUE(golden == "7789ecec426aa015e37f475001e03d45aa211bfe842c5adfabf7f09716602be4");
    const auto a = pipeline_through<InMem>(w);
    const auto b = pipeline_through<EfVi>(w);
    const auto c = pipeline_through<Dpdk>(w);
    const auto d = pipeline_through<AfXdp>(w);
    std::printf("  golden %s\n  in-mem %s\n  ef_vi  %s\n  dpdk   %s\n  af_xdp %s\n", golden.c_str(), hex(a.sha).c_str(),
                hex(b.sha).c_str(), hex(c.sha).c_str(), hex(d.sha).c_str());
    LLTS_EXPECT_TRUE(hex(a.sha) == golden);
    LLTS_EXPECT_TRUE(hex(b.sha) == golden);
    LLTS_EXPECT_TRUE(hex(c.sha) == golden);
    LLTS_EXPECT_TRUE(hex(d.sha) == golden);
    LLTS_EXPECT_EQ(a.orders_sent, ref.orders_sent);
}

LLTS_TEST(ShmBackendZeroCopyLendAndInOrderRelease) {
    char name_md[32], name_ex[32], name_out[32];
    const unsigned pid = static_cast<unsigned>(::getpid());
    std::snprintf(name_md, sizeof(name_md), "/llts4zm%u", pid);
    std::snprintf(name_ex, sizeof(name_ex), "/llts4ze%u", pid);
    std::snprintf(name_out, sizeof(name_out), "/llts4zo%u", pid);
    auto md = std::make_unique<ipc::ShmBytePipe>();
    auto ex = std::make_unique<ipc::ShmBytePipe>();
    auto out = std::make_unique<ipc::ShmBytePipe>();
    LLTS_REQUIRE(md->create(name_md, 1U << 16, 1));
    LLTS_REQUIRE(ex->create(name_ex, 1U << 16, 1));
    LLTS_REQUIRE(out->create(name_out, 1U << 16, 1));
    common::SimulatedClock clock(123);
    using Shm = net::ShmZcTransport<common::SimulatedClock, 16, 16>;
    auto t = std::make_unique<Shm>(clock, md.get(), ex.get(), out.get());
    uint8_t frame[100];
    for (uint32_t s = 0; s < 40; ++s) {
        fill_pattern(frame, sizeof(frame), s);
        LLTS_REQUIRE(md->write(frame, sizeof(frame), 0));
    }
    std::array<RxPacket, 64> pk{};
    const std::size_t n = t->rx_burst(Channel::MD, pk.data(), pk.size());
    LLTS_EXPECT_EQ(n, 16U);  // MaxLent outstanding
    // zero copy: the lent pointer is inside the shared ring, not a private copy
    std::size_t l0 = 0;
    uint32_t tag = 0;
    const uint8_t* head = md->peek(l0, tag);
    LLTS_EXPECT_TRUE(head == pk[0].data);
    LLTS_EXPECT_EQ(pk[0].ts_ns, 123ULL);
    const uint64_t pos0 = md->read_pos();
    // release #1..#15 first (out of order): read_idx must not move while #0 is still lent
    t->rx_release(pk.data() + 1, n - 1);
    LLTS_EXPECT_EQ(md->read_pos(), pos0);
    LLTS_EXPECT_TRUE(check_pattern(pk[0].data, pk[0].len, 0));
    t->rx_release(pk.data(), 1);
    LLTS_EXPECT_EQ(md->read_pos(), pos0 + 16U * ipc::ShmBytePipe::record_bytes(sizeof(frame)));
    // remaining 24 come out in order
    uint32_t expect = 16;
    for (;;) {
        const std::size_t k = t->rx_burst(Channel::MD, pk.data(), pk.size());
        if (k == 0) {
            break;
        }
        for (std::size_t i = 0; i < k; ++i) {
            LLTS_EXPECT_EQ(seq_of(pk[i]), expect);
            ++expect;
        }
        t->rx_release(pk.data(), k);
    }
    LLTS_EXPECT_EQ(expect, 40U);
    // double release -> violation
    t->rx_release(pk.data(), 1);
    LLTS_EXPECT_GE(t->stats().contract_violations, 1ULL);
    // TX lands in the outbound pipe in order
    for (uint32_t s = 0; s < 5; ++s) {
        const TxSlot ts = t->tx_acquire(64);
        LLTS_REQUIRE(ts.data != nullptr);
        fill_pattern(ts.data, 64, s);
        LLTS_EXPECT_TRUE(t->tx_commit(ts, 64));
    }
    LLTS_EXPECT_EQ(t->tx_flush(), 5U);
    for (uint32_t s = 0; s < 5; ++s) {
        std::size_t len = 0;
        const uint8_t* p = out->peek(len, tag);
        LLTS_REQUIRE(p != nullptr);
        LLTS_EXPECT_TRUE(len == 64 && check_pattern(p, 64, s));
        out->consume(len);
    }
    ipc::ShmRegion::unlink(name_md);
    ipc::ShmRegion::unlink(name_ex);
    ipc::ShmRegion::unlink(name_out);
}

LLTS_TEST(ShmAndPosixBackendsPipelineBitIdentical) {
    const auto w = loadgen::record_closed_loop(3'000, 0xABCDEFULL);
    const auto ref = loadgen::replay_digest<Pipe0>(w);
    common::SimulatedClock clock(1'000'000);
    Strat strat(loadgen::golden_mm_config());

    // --- SHM ---
    {
        char nm[3][32];
        const unsigned pid = static_cast<unsigned>(::getpid());
        for (int i = 0; i < 3; ++i) {
            std::snprintf(nm[i], sizeof(nm[i]), "/llts4p%d_%u", i, pid);
        }
        auto md = std::make_unique<ipc::ShmBytePipe>();
        auto ex = std::make_unique<ipc::ShmBytePipe>();
        auto out = std::make_unique<ipc::ShmBytePipe>();
        LLTS_REQUIRE(md->create(nm[0], 1U << 20, 1) && ex->create(nm[1], 1U << 20, 1) &&
                     out->create(nm[2], 1U << 20, 1));
        using Shm = net::ShmZcTransport<common::SimulatedClock>;
        auto t = std::make_unique<Shm>(clock, md.get(), ex.get(), out.get());
        net::ZcEgressAdapter<Shm> egress(*t);
        egress.enable_sha(true);
        using Pipe = core::TradingPipeline<common::SimulatedClock, Strat, net::ZcEgressAdapter<Shm>>;
        auto pipe = std::make_unique<Pipe>(clock, strat, egress, loadgen::golden_pipeline_config());
        for (const auto& f : w.frames) {
            LLTS_REQUIRE((f.is_exec ? ex : md)->write(w.data(f), f.len, 0));
            clock.set_ns(f.ts_ns);
            while (net::drive_zero_copy(*t, *pipe) > 0) {
            }
            std::size_t len = 0;
            uint32_t tag = 0;
            while (out->peek(len, tag) != nullptr) {
                out->consume(len);
            }
        }
        const auto d = loadgen::finalize_digest(*pipe, egress.sha());
        std::printf("  shm    %s (ref %s)\n", hex(d.sha).c_str(), hex(ref.sha).c_str());
        LLTS_EXPECT_TRUE(d.sha == ref.sha);
        for (auto* n : nm) {
            ipc::ShmRegion::unlink(n);
        }
    }

    // --- POSIX UDP + TCP loopback ---
    {
        using Posix = net::PosixZcTransport<common::SimulatedClock>;
        auto t = std::make_unique<Posix>(clock);
        auto peer = std::make_unique<core::PosixLoopbackExchangeSocket>();
        uint16_t udp_port = 0;
        uint16_t tcp_port = 0;
        LLTS_REQUIRE(t->bind_udp_receiver(udp_port));
        LLTS_REQUIRE(peer->init_server(udp_port, tcp_port));
        LLTS_REQUIRE(t->connect_tcp(tcp_port));
        LLTS_REQUIRE(peer->accept_client());
        net::ZcEgressAdapter<Posix> egress(*t);
        egress.enable_sha(true);
        Strat strat2(loadgen::golden_mm_config());
        using Pipe = core::TradingPipeline<common::SimulatedClock, Strat, net::ZcEgressAdapter<Posix>>;
        auto pipe = std::make_unique<Pipe>(clock, strat2, egress, loadgen::golden_pipeline_config());
        uint8_t sink[4096];
        bool all_delivered = true;
        for (const auto& f : w.frames) {
            const uint64_t before = t->stats().rx_bytes;
            const bool sent = f.is_exec ? peer->send_exec_tcp(w.data(f), f.len) : peer->send_md_udp(w.data(f), f.len);
            LLTS_REQUIRE(sent);
            clock.set_ns(f.ts_ns);
            // Process until exactly this frame's bytes were consumed (preserves MD/exec order).
            int spins = 0;
            while (t->stats().rx_bytes < before + f.len && spins < 2'000'000) {
                (void)net::drive_zero_copy(*t, *pipe);
                ++spins;
            }
            all_delivered = all_delivered && t->stats().rx_bytes == before + f.len;
            while (peer->poll_order_tcp(sink, sizeof(sink)) > 0) {
            }
        }
        LLTS_EXPECT_TRUE(all_delivered);
        const auto d = loadgen::finalize_digest(*pipe, egress.sha());
        std::printf("  posix  %s\n", hex(d.sha).c_str());
        LLTS_EXPECT_TRUE(d.sha == ref.sha);
        LLTS_EXPECT_EQ(t->caps().zero_copy_rx, false);
    }
}

LLTS_TEST_MAIN()
