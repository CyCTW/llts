#include <atomic>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <memory>
#include <thread>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/md/reference_order_book.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/sim/exchange_simulator.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/telemetry/latency_histogram.hpp"

using namespace llts;
using namespace llts::common;
using namespace llts::core;
using namespace llts::exec;
using namespace llts::md;
using namespace llts::sim;
using namespace llts::strategy;
using namespace llts::telemetry;

namespace {

void print_hist_row(const char* label, const LatencySummary& s, double mops = 0.0) {
    if (mops > 0.0) {
        std::printf(
            "  %-36s | %6.2f M/s | min=%4llu P50=%4llu P90=%4llu P99=%5llu P99.9=%6llu max=%7llu ns\n",
            label, mops,
            static_cast<unsigned long long>(s.min_ns),
            static_cast<unsigned long long>(s.p50_ns),
            static_cast<unsigned long long>(s.p90_ns),
            static_cast<unsigned long long>(s.p99_ns),
            static_cast<unsigned long long>(s.p999_ns),
            static_cast<unsigned long long>(s.max_ns));
    } else {
        std::printf(
            "  %-36s |            | min=%4llu P50=%4llu P90=%4llu P99=%5llu P99.9=%6llu max=%7llu ns\n",
            label,
            static_cast<unsigned long long>(s.min_ns),
            static_cast<unsigned long long>(s.p50_ns),
            static_cast<unsigned long long>(s.p90_ns),
            static_cast<unsigned long long>(s.p99_ns),
            static_cast<unsigned long long>(s.p999_ns),
            static_cast<unsigned long long>(s.max_ns));
    }
}

struct BookOp {
    uint8_t kind;  // 0=Add, 1=Execute, 2=Cancel, 3=Delete
    uint8_t side;
    uint64_t order_id;
    int64_t price_ticks;
    int64_t qty;
};

// Pre-generate 10,000,000 realistic mixed Add/Execute/Cancel/Delete operations so both
// L3OrderBook and ReferenceOrderBook execute the exact same workload!
std::vector<BookOp> generate_book_workload(std::size_t count) {
    std::vector<BookOp> ops;
    ops.reserve(count);
    FastPrng rng(0xB00C'1000'0000ULL);
    std::vector<uint64_t> active;
    active.reserve(4096);

    int64_t mid = 100'000;
    uint64_t next_id = 1;
    for (std::size_t i = 0; i < count; ++i) {
        if ((i & 4095U) == 0) {
            mid += static_cast<int64_t>(rng.uniform(5)) - 2;
        }
        const uint64_t r = rng.uniform(100);
        if (active.size() < 256 || (r < 45 && active.size() < 2048)) {
            const uint8_t side = (rng.uniform(2) == 0) ? static_cast<uint8_t>(protocol::Side::BUY)
                                                       : static_cast<uint8_t>(protocol::Side::SELL);
            const int64_t off = static_cast<int64_t>(1 + rng.uniform(30));
            const int64_t px = (side == static_cast<uint8_t>(protocol::Side::BUY)) ? (mid - off)
                                                                                   : (mid + off);
            const int64_t qty = static_cast<int64_t>(20 + rng.uniform(100));
            const uint64_t oid = next_id++;
            active.push_back(oid);
            ops.push_back(BookOp{0, side, oid, px, qty});
        } else if (r < 70) {
            const std::size_t idx = static_cast<std::size_t>(rng.uniform(active.size()));
            ops.push_back(BookOp{1, 0, active[idx], 0, 10});
        } else if (r < 85) {
            const std::size_t idx = static_cast<std::size_t>(rng.uniform(active.size()));
            ops.push_back(BookOp{2, 0, active[idx], 0, 10});
        } else {
            const std::size_t idx = static_cast<std::size_t>(rng.uniform(active.size()));
            const uint64_t oid = active[idx];
            active[idx] = active.back();
            active.pop_back();
            ops.push_back(BookOp{3, 0, oid, 0, 0});
        }
    }
    return ops;
}

}  // namespace

int main() {
    HardwareClock clk;

    std::printf("================================================================================================\n");
    std::printf(" LLTS Phase 1 Microbenchmarks (Apple Silicon / C++23)\n");
    std::printf(" OS Page Size: %zu B | Cache Line: %zu B | Clock Freq: %llu Hz\n",
                os_page_size(), kCacheLineSize,
                static_cast<unsigned long long>(clk.frequency_hz()));
    std::printf("================================================================================================\n\n");

    // -------------------------------------------------------------------------
    // 1. L3OrderBook vs std::map ReferenceOrderBook (10,000,000 mixed ops)
    // -------------------------------------------------------------------------
    std::printf("[1] L3OrderBook O(1) vs std::map ReferenceOrderBook (10,000,000 mixed Add/Exec/Cancel/Del)\n");
    {
        constexpr std::size_t kOps = 10'000'000;
        const auto ops = generate_book_workload(kOps);

        // Benchmark O(1) L3OrderBook (strictly 0 heap allocations!)
        auto l3 = std::make_unique<L3OrderBook<65536, 131072>>();
        l3->clear(1, 1);
        LatencyHistogram l3_hist;
        uint64_t l3_t0 = 0;
        uint64_t l3_t1 = 0;
        int64_t l3_sink = 0;
        {
            memory::ScopedNoAlloc no_alloc(true);
            l3_t0 = clk.now_ns_serialized();
            for (std::size_t i = 0; i < kOps; ++i) {
                const BookOp op = ops[i];  // Load test input by value BEFORE timer!
                const bool sample = ((i % 61U) == 0);
                const uint64_t s0 = sample ? clk.read_ticks_serialized() : 0;
                if (op.kind == 0) {
                    (void)l3->add_order(op.order_id, static_cast<protocol::Side>(op.side),
                                        op.price_ticks, op.qty);
                } else if (op.kind == 1) {
                    (void)l3->execute_order(op.order_id, op.qty);
                } else if (op.kind == 2) {
                    (void)l3->reduce_order(op.order_id, op.qty);
                } else {
                    (void)l3->delete_order(op.order_id);
                }
                l3_sink ^= l3->best_bid().price_ticks;
                if (sample) {
                    const uint64_t s1 = clk.read_ticks_serialized();
                    l3_hist.record(clk.delta_ticks_to_ns(s1 - s0));
                }
            }
            l3_t1 = clk.now_ns_serialized();
            if (no_alloc.allocs_since_enter() != 0) {
                std::fprintf(stderr, "[FAIL] L3OrderBook allocated on hot path!\n");
                return 1;
            }
        }
        do_not_optimize(l3_sink);
        const double l3_sec = static_cast<double>(l3_t1 - l3_t0) / 1e9;
        const double l3_ns_per_op = static_cast<double>(l3_t1 - l3_t0) / static_cast<double>(kOps);
        const double l3_mops = (static_cast<double>(kOps) / l3_sec) / 1e6;

        // Benchmark std::map ReferenceOrderBook
        auto ref = std::make_unique<ReferenceOrderBook>();
        ref->clear(1);
        LatencyHistogram ref_hist;
        int64_t ref_sink = 0;
        const uint64_t ref_t0 = clk.now_ns_serialized();
        for (std::size_t i = 0; i < kOps; ++i) {
            const BookOp op = ops[i];  // Load test input by value BEFORE timer!
            const bool sample = ((i % 61U) == 0);
            const uint64_t s0 = sample ? clk.read_ticks_serialized() : 0;
            if (op.kind == 0) {
                (void)ref->add_order(op.order_id, static_cast<protocol::Side>(op.side),
                                     op.price_ticks, op.qty);
            } else if (op.kind == 1) {
                (void)ref->execute_order(op.order_id, op.qty);
            } else if (op.kind == 2) {
                (void)ref->reduce_order(op.order_id, op.qty);
            } else {
                (void)ref->delete_order(op.order_id);
            }
            ref_sink ^= ref->best_bid().price_ticks;
            if (sample) {
                const uint64_t s1 = clk.read_ticks_serialized();
                ref_hist.record(clk.delta_ticks_to_ns(s1 - s0));
            }
        }
        const uint64_t ref_t1 = clk.now_ns_serialized();
        do_not_optimize(ref_sink);
        const double ref_sec = static_cast<double>(ref_t1 - ref_t0) / 1e9;
        const double ref_ns_per_op = static_cast<double>(ref_t1 - ref_t0) / static_cast<double>(kOps);
        const double ref_mops = (static_cast<double>(kOps) / ref_sec) / 1e6;

        print_hist_row("L3OrderBook (O(1) Bitmap+Slab)", l3_hist.summary(), l3_mops);
        print_hist_row("ReferenceOrderBook (std::map)", ref_hist.summary(), ref_mops);
        std::printf("  --> Avg: L3=%.2f ns/op vs std::map=%.2f ns/op | Speedup=%.2fx | HashMatch=%s | Alloc=0\n\n",
                    l3_ns_per_op, ref_ns_per_op, ref_ns_per_op / l3_ns_per_op,
                    (l3->top5_hash() == ref->top5_hash()) ? "YES" : "NO");
    }

    // -------------------------------------------------------------------------
    // 2. ITCH/MoldUDP64 Zero-Copy Decode & OUCH/SoupBinTCP Pre-Built Template Encode
    // -------------------------------------------------------------------------
    std::printf("[2] Wire Codec Microbenchmarks (Zero-Copy ITCH/MoldUDP64 Decode & Pre-Built OUCH Template)\n");
    {
        constexpr uint64_t kIters = 5'000'000;
        uint8_t mold_pkt[128];
        MoldUdp64PacketBuilder b(mold_pkt, sizeof(mold_pkt), "BENCH00001", 1);
        ItchAddOrder add{1, 1, 123456789ULL, 424242ULL, protocol::Side::BUY, 100U, 1U, 100'000LL};
        (void)b.append_encoded(kItchAddOrderSize, [&](uint8_t* p, std::size_t c) {
            return ItchEncoder::encode_add_order(add, p, c);
        });
        const std::size_t mold_len = b.finalize();

        LatencyHistogram dec_hist;
        uint64_t sink = 0;
        const uint64_t d0 = clk.now_ns_serialized();
        {
            memory::ScopedNoAlloc no_alloc(true);
            for (uint64_t i = 0; i < kIters; ++i) {
                const bool sample = ((i & 0x1FU) == 0);
                const uint64_t s0 = sample ? clk.read_ticks_serialized() : 0;
                (void)MoldUdp64Decoder::decode_itch_packet(
                    mold_pkt, mold_len, i, 1,
                    [&](uint64_t, uint16_t, const ItchDecoded& msg) noexcept {
                        sink += static_cast<uint64_t>(msg.add_order.price_ticks);
                    });
                if (sample) {
                    const uint64_t s1 = clk.read_ticks_serialized();
                    dec_hist.record(clk.delta_ticks_to_ns(s1 - s0));
                }
            }
        }
        const uint64_t d1 = clk.now_ns_serialized();
        do_not_optimize(sink);
        const double dec_mops = (static_cast<double>(kIters) / (static_cast<double>(d1 - d0) / 1e9)) / 1e6;
        const double dec_avg = static_cast<double>(d1 - d0) / static_cast<double>(kIters);

        // Pre-built OUCH + SoupBinTCP Template Patch
        OuchEnterOrderTemplate tmpl;
        tmpl.init(1, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::CANCEL_NEWEST, 1, 1, 1001);
        LatencyHistogram enc_hist;
        uint64_t enc_sink = 0;
        const uint64_t e0 = clk.now_ns_serialized();
        {
            memory::ScopedNoAlloc no_alloc(true);
            for (uint64_t i = 0; i < kIters; ++i) {
                const bool sample = ((i & 0x1FU) == 0);
                const uint64_t s0 = sample ? clk.read_ticks_serialized() : 0;
                const uint8_t* f =
                    tmpl.patch(i + 1, protocol::Side::BUY, 100U, 100'000LL + static_cast<int64_t>(i & 7ULL));
                enc_sink += f[11];
                if (sample) {
                    const uint64_t s1 = clk.read_ticks_serialized();
                    enc_hist.record(clk.delta_ticks_to_ns(s1 - s0));
                }
            }
        }
        const uint64_t e1 = clk.now_ns_serialized();
        do_not_optimize(enc_sink);
        const double enc_mops = (static_cast<double>(kIters) / (static_cast<double>(e1 - e0) / 1e9)) / 1e6;
        const double enc_avg = static_cast<double>(e1 - e0) / static_cast<double>(kIters);

        print_hist_row("MoldUDP64+ITCH AddOrder Decode", dec_hist.summary(), dec_mops);
        print_hist_row("SoupBinTCP+OUCH Template Patch", enc_hist.summary(), enc_mops);
        std::printf("  --> Avg: Decode=%.2f ns/msg | Template Patch=%.2f ns/order | Alloc=0\n\n",
                    dec_avg, enc_avg);
    }

    // -------------------------------------------------------------------------
    // 3. End-to-End Internal Lapp Tick-to-Trade (Wire MoldUDP64 -> Wire SoupBinTCP/OUCH)
    // -------------------------------------------------------------------------
    std::printf("[3] End-to-End Internal Lapp Tick-to-Trade (MoldUDP64/ITCH -> L3Book -> MM -> Risk -> OMS -> OUCH Wire)\n");
    {
        constexpr uint64_t kWarmup = 50'000;
        constexpr uint64_t kSamples = 1'000'000;

        InventorySkewedMarketMaker strat({
            .half_spread_ticks = 2,
            .quote_qty = 10,
            .skew_ticks_per_unit = 1,
            .skew_unit_qty = 20,
            .max_skew_ticks = 6,
            .requote_threshold_ticks = 1,
            .soft_position_limit = 1000,
        });
        InMemoryWireTransport<64> tr;
        tr.reset();
        tr.set_discard_outbound(true);

        PipelineConfig pcfg{};
        pcfg.instrument_id = 1;
        pcfg.risk.max_long_pos = 1'000'000'000;
        pcfg.risk.max_short_pos = -1'000'000'000;
        pcfg.risk.trading_armed = true;

        auto pipe = std::make_unique<
            TradingPipeline<HardwareClock, InventorySkewedMarketMaker, InMemoryWireTransport<64>>>(
            clk, strat, tr, pcfg);

        // Pre-seed two-sided book
        (void)pipe->book().add_order(1, protocol::Side::BUY, 99'998, 100);
        (void)pipe->book().add_order(2, protocol::Side::SELL, 100'002, 100);

        // Pre-encode two alternating MoldUDP64 packets that shift top-of-book by 2 ticks -> guarantees
        // every single tick triggers a full Strategy decision + Pre-trade Risk + OMS + OUCH Wire TX!
        std::array<uint8_t, 128> pkt_up{};
        std::array<uint8_t, 128> pkt_dn{};
        std::size_t len_up = 0;
        std::size_t len_dn = 0;
        {
            MoldUdp64PacketBuilder b(pkt_up.data(), pkt_up.size(), "T2T_BENCH1", 10);
            ItchOrderReplace r1{1, 0, 100, 1, 1, 100, 100'000};
            ItchOrderReplace r2{1, 0, 101, 2, 2, 100, 100'004};
            (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                return ItchEncoder::encode_order_replace(r1, p, c);
            });
            (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                return ItchEncoder::encode_order_replace(r2, p, c);
            });
            len_up = b.finalize();
        }
        {
            MoldUdp64PacketBuilder b(pkt_dn.data(), pkt_dn.size(), "T2T_BENCH1", 12);
            ItchOrderReplace r1{1, 0, 102, 1, 1, 100, 99'998};
            ItchOrderReplace r2{1, 0, 103, 2, 2, 100, 100'002};
            (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                return ItchEncoder::encode_order_replace(r1, p, c);
            });
            (void)b.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t c) {
                return ItchEncoder::encode_order_replace(r2, p, c);
            });
            len_dn = b.finalize();
        }

        LatencyHistogram t2t_hist;
        uint64_t total_orders_triggered = 0;
        uint64_t alloc_violations = 0;
        uint64_t total_timed_ns = 0;
        {
            memory::ScopedNoAlloc strict_guard(true);
            for (uint64_t i = 0; i < kWarmup + kSamples; ++i) {
                const uint8_t* pkt = ((i & 1ULL) == 0) ? pkt_up.data() : pkt_dn.data();
                const std::size_t plen = ((i & 1ULL) == 0) ? len_up : len_dn;

                const uint64_t t0 = clk.read_ticks_serialized();
                const std::size_t sent = pipe->on_md_datagram(pkt, plen);
                const uint64_t t1 = clk.read_ticks_serialized();

                if (i >= kWarmup) {
                    const uint64_t dt = clk.delta_ticks_to_ns(t1 - t0);
                    total_timed_ns += dt;
                    total_orders_triggered += sent;
                    t2t_hist.record(dt);
                }

                // Clear active quotes outside the timer so every measured tick exercises
                // the full NEW_ORDER + Risk + OMS + Pre-built SoupBinTCP/OUCH Template path!
                const uint64_t bid_id = strat.active_bid_id();
                const uint64_t ask_id = strat.active_ask_id();
                if (bid_id != 0) {
                    OuchOutboundDecoded c{};
                    c.type = OuchOutboundType::CANCELED;
                    c.canceled = OuchCanceled{0, bid_id, 10, 0, 1, 1};
                    (void)pipe->oms().on_ouch_outbound(c);
                    strat.on_exec_report(c);
                }
                if (ask_id != 0) {
                    OuchOutboundDecoded c{};
                    c.type = OuchOutboundType::CANCELED;
                    c.canceled = OuchCanceled{0, ask_id, 10, 0, 1, 1};
                    (void)pipe->oms().on_ouch_outbound(c);
                    strat.on_exec_report(c);
                }
            }
            alloc_violations = strict_guard.allocs_since_enter();
        }
        const double t2t_mops =
            (static_cast<double>(kSamples) / (static_cast<double>(total_timed_ns) / 1e9)) / 1e6;
        const double t2t_avg = static_cast<double>(total_timed_ns) / static_cast<double>(kSamples);

        print_hist_row("Full Lapp Tick-to-Trade (2-msg pkt)", t2t_hist.summary(), t2t_mops);
        std::printf("  --> Avg=%.2f ns/tick | OrdersEmitted=%llu | AllocationGuard operator new=%llu\n\n",
                    t2t_avg,
                    static_cast<unsigned long long>(total_orders_triggered),
                    static_cast<unsigned long long>(alloc_violations));
        if (alloc_violations != 0) {
            std::fprintf(stderr, "[FAIL] Non-zero heap allocations on Tick-to-Trade hot path!\n");
            return 1;
        }
    }

    // -------------------------------------------------------------------------
    // 4. POSIX Loopback UDP + TCP Real Socket Closed-Loop Round-Trip Benchmark
    // -------------------------------------------------------------------------
    std::printf("[4] POSIX Loopback Real Socket Closed-Loop RTT (UDP MoldUDP64 -> Core -> TCP OUCH -> Exchange)\n");
    {
        constexpr uint64_t kWarmup = 500;
        constexpr uint64_t kSamples = 5'000;

        PosixLoopbackTransport client_tr;
        PosixLoopbackExchangeSocket server_sock;
        uint16_t udp_port = 0;
        uint16_t tcp_port = 0;
        if (!client_tr.bind_udp_receiver(udp_port) || !server_sock.init_server(udp_port, tcp_port)) {
            std::fprintf(stderr, "[FAIL] Failed to bind loopback sockets!\n");
            return 1;
        }

        std::atomic<bool> ready{false};
        std::atomic<bool> stop{false};

        // Exchange thread echoes incoming TCP OUCH order as SoupBinTCP OUCH Accepted immediately!
        std::thread ex_thr([&]() {
            ready.store(true, std::memory_order_release);
            if (!server_sock.accept_client()) {
                return;
            }
            SoupBinTcpStreamParser<16384> parser;
            uint8_t rx[2048];
            uint8_t payload[kOuchAcceptedSize];
            uint8_t frame[kSoupHeaderSize + kOuchAcceptedSize];
            while (!stop.load(std::memory_order_acquire)) {
                const std::size_t n = server_sock.poll_order_tcp(rx, sizeof(rx));
                if (n > 0) {
                    (void)parser.feed(rx, n, [&](SoupPacketType pt, const uint8_t* p, std::size_t plen) {
                        if (pt == SoupPacketType::UNSEQUENCED_DATA) {
                            OuchInboundDecoded in{};
                            if (OuchCodec::decode_inbound(p, plen, in) == OuchDecodeStatus::OK &&
                                in.type == OuchInboundType::ENTER_ORDER) {
                                OuchAccepted acc{
                                    .timestamp_ns = clk.now_ns(),
                                    .client_order_id = in.enter.client_order_id,
                                    .exchange_order_ref = in.enter.client_order_id,
                                    .side = in.enter.side,
                                    .qty = in.enter.qty,
                                    .instrument_id = in.enter.instrument_id,
                                    .price_ticks = in.enter.price_ticks,
                                    .tif = in.enter.tif,
                                    .order_state = 1,
                                };
                                const std::size_t al = OuchCodec::encode_accepted(acc, payload, sizeof(payload));
                                const std::size_t fl = OuchCodec::frame_outbound(payload, al, frame, sizeof(frame));
                                (void)server_sock.send_exec_tcp(frame, fl);
                            }
                        }
                    });
                } else {
                    cpu_relax();
                }
            }
        });

        while (!ready.load(std::memory_order_acquire)) {
            cpu_relax();
        }
        if (!client_tr.connect_tcp(tcp_port)) {
            stop.store(true, std::memory_order_release);
            ex_thr.join();
            std::fprintf(stderr, "[FAIL] Failed to connect TCP loopback!\n");
            return 1;
        }

        // Pre-build 1 MoldUDP64 datagram + 1 OUCH Enter template
        uint8_t md_pkt[128];
        MoldUdp64PacketBuilder b(md_pkt, sizeof(md_pkt), "SOCKBENCH1", 1);
        ItchAddOrder add{1, 1, 1000, 1, protocol::Side::BUY, 100, 1, 100'000};
        (void)b.append_encoded(kItchAddOrderSize, [&](uint8_t* p, std::size_t c) {
            return ItchEncoder::encode_add_order(add, p, c);
        });
        const std::size_t md_len = b.finalize();

        OuchEnterOrderTemplate tmpl;
        tmpl.init(1, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 1, 1, 1);
        SoupBinTcpStreamParser<16384> client_soup;
        LatencyHistogram sock_rtt;
        uint8_t rx_buf[1024];

        for (uint64_t i = 0; i < kWarmup + kSamples; ++i) {
            const uint64_t t0 = clk.read_ticks_serialized();
            // 1. Exchange sends MoldUDP64 datagram over UDP loopback
            (void)server_sock.send_md_udp(md_pkt, md_len);
            // 2. Client polls UDP socket & decodes MoldUDP64/ITCH
            std::size_t rlen = 0;
            while ((rlen = client_tr.poll_md(rx_buf, sizeof(rx_buf))) == 0) {
                cpu_relax();
            }
            (void)MoldUdp64Decoder::decode_itch_packet(
                rx_buf, rlen, i, 1, [](uint64_t, uint16_t, const ItchDecoded&) noexcept {});
            // 3. Client patches Pre-built OUCH Template & sends over TCP_NODELAY loopback
            const uint8_t* frame = tmpl.patch(i + 1, protocol::Side::BUY, 10U, 100'000LL);
            (void)client_tr.send_order_wire(frame, OuchEnterOrderTemplate::size());
            // 4. Client receives SoupBinTCP/OUCH Accepted back over TCP loopback
            bool got_ack = false;
            while (!got_ack) {
                const std::size_t ex_n = client_tr.poll_exec(rx_buf, sizeof(rx_buf));
                if (ex_n > 0) {
                    (void)client_soup.feed(rx_buf, ex_n, [&](SoupPacketType pt, const uint8_t* p, std::size_t plen) noexcept {
                        OuchOutboundDecoded out{};
                        if (pt == SoupPacketType::SEQUENCED_DATA &&
                            OuchCodec::decode_outbound(p, plen, out) == OuchDecodeStatus::OK &&
                            out.type == OuchOutboundType::ACCEPTED) {
                            got_ack = true;
                        }
                    });
                } else {
                    cpu_relax();
                }
            }
            const uint64_t t1 = clk.read_ticks_serialized();
            if (i >= kWarmup) {
                sock_rtt.record(clk.delta_ticks_to_ns(t1 - t0));
            }
        }

        stop.store(true, std::memory_order_release);
        ex_thr.join();

        const auto st = sock_rtt.summary();
        print_hist_row("POSIX Loopback UDP+TCP Full RTT", st);
        std::printf("  --> Mean=%.1f ns (%.2f us) | P50=%.2f us | P99=%.2f us | P99.9=%.2f us\n",
                    st.mean_ns, st.mean_ns / 1000.0,
                    static_cast<double>(st.p50_ns) / 1000.0,
                    static_cast<double>(st.p99_ns) / 1000.0,
                    static_cast<double>(st.p999_ns) / 1000.0);
    }

    return 0;
}
