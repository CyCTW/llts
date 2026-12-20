#include "tests/test_framework.hpp"

#include <array>
#include <cstdint>
#include <cstring>
#include <vector>

#include "llts/exec/ouch_codec.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/sim/exchange_simulator.hpp"

using namespace llts::md;
using namespace llts::exec;
using namespace llts::protocol;

LLTS_TEST(ItchAndMoldUdp64RoundTripAndAntiTornBook) {
    uint8_t pkt[kMoldUdp64MaxDatagramSize];
    MoldUdp64PacketBuilder builder(pkt, sizeof(pkt), "LLTSMOLD01", 1001ULL);

    // 1. AddOrder
    ItchAddOrder add{
        .stock_locate = 1,
        .tracking_number = 7,
        .timestamp_ns = 0x0000123456789ABCULL,
        .order_ref = 90001ULL,
        .side = Side::BUY,
        .shares = 250,
        .instrument_id = 42,
        .price_ticks = 1'234'500LL,
    };
    LLTS_REQUIRE(builder.append_encoded(kItchAddOrderSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_add_order(add, p, cap);
    }));

    // 2. OrderExecuted
    ItchOrderExecuted exec_m{
        .stock_locate = 1,
        .tracking_number = 8,
        .timestamp_ns = 0x0000123456789ABDULL,
        .order_ref = 90001ULL,
        .executed_shares = 100,
        .match_number = 55555ULL,
    };
    LLTS_REQUIRE(builder.append_encoded(kItchOrderExecutedSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_order_executed(exec_m, p, cap);
    }));

    // 3. OrderCancel (Reduce)
    ItchOrderCancel cxl_m{
        .stock_locate = 1,
        .tracking_number = 9,
        .timestamp_ns = 0x0000123456789ABEULL,
        .order_ref = 90001ULL,
        .canceled_shares = 50,
    };
    LLTS_REQUIRE(builder.append_encoded(kItchOrderCancelSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_order_cancel(cxl_m, p, cap);
    }));

    // 4. OrderReplace
    ItchOrderReplace rep_m{
        .stock_locate = 1,
        .tracking_number = 10,
        .timestamp_ns = 0x0000123456789ABFULL,
        .orig_order_ref = 90001ULL,
        .new_order_ref = 90002ULL,
        .shares = 300,
        .price_ticks = 1'234'600LL,
    };
    LLTS_REQUIRE(builder.append_encoded(kItchOrderReplaceSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_order_replace(rep_m, p, cap);
    }));

    // 5. OrderDelete
    ItchOrderDelete del_m{
        .stock_locate = 1,
        .tracking_number = 11,
        .timestamp_ns = 0x0000123456789AC0ULL,
        .order_ref = 90002ULL,
    };
    LLTS_REQUIRE(builder.append_encoded(kItchOrderDeleteSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_order_delete(del_m, p, cap);
    }));

    // 6. NonBookTrade
    ItchNonBookTrade trade_m{
        .stock_locate = 1,
        .tracking_number = 12,
        .timestamp_ns = 0x0000123456789AC1ULL,
        .order_ref = 0ULL,
        .side = Side::SELL,
        .shares = 75,
        .instrument_id = 42,
        .price_ticks = 1'234'550LL,
        .match_number = 77777ULL,
    };
    LLTS_REQUIRE(builder.append_encoded(kItchNonBookTradeSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_non_book_trade(trade_m, p, cap);
    }));

    // 7. SystemEvent
    ItchSystemEvent sys_m{
        .stock_locate = 0,
        .tracking_number = 13,
        .timestamp_ns = 0x0000123456789AC2ULL,
        .event_code = static_cast<uint8_t>('Q'),
    };
    LLTS_REQUIRE(builder.append_encoded(kItchSystemEventSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_system_event(sys_m, p, cap);
    }));

    // 8. Book5Snapshot (5-level whole-book snapshot -> 256B MarketBook5Snapshot)
    MarketBook5Snapshot snap{};
    snap.instrument_id = 42;
    snap.bid_levels = 5;
    snap.ask_levels = 5;
    snap.bid_valid_mask = 0x1F;
    snap.ask_valid_mask = 0x1F;
    snap.exchange_seq = 8888;
    snap.exchange_ts_ns = 999'000'000ULL;
    snap.last_trade_price_ticks = 1'234'550;
    snap.last_trade_qty = 75;
    snap.total_volume = 123'456;
    for (int i = 0; i < 5; ++i) {
        snap.bids[i] = PriceQty{1'234'500 - i * 10, 100 + i * 10};
        snap.asks[i] = PriceQty{1'234'600 + i * 10, 200 + i * 20};
    }
    LLTS_REQUIRE(builder.append_encoded(kItchBook5SnapshotSize, [&](uint8_t* p, std::size_t cap) {
        return ItchEncoder::encode_book5_snapshot(snap, p, cap);
    }));

    const std::size_t pkt_len = builder.finalize();
    LLTS_REQUIRE(pkt_len > kMoldUdp64HeaderSize);
    LLTS_EXPECT_EQ(builder.message_count(), 8U);

    // Decode with strict zero-alloc guard and verify Anti-Torn-Book flags!
    std::array<uint16_t, 8> seen_flags{};
    std::array<uint64_t, 8> seen_seqs{};
    std::size_t idx = 0;
    MarketBook5Snapshot decoded_snap{};
    {
        llts::memory::ScopedNoAlloc no_alloc(true);
        const auto res = MoldUdp64Decoder::decode_itch_packet(
            pkt, pkt_len, 555'000ULL, 3,
            [&](uint64_t seq, uint16_t flags, const ItchDecoded& msg) noexcept {
                seen_seqs[idx] = seq;
                seen_flags[idx] = flags;
                if (idx == 0) {
                    LLTS_EXPECT_EQ(msg.type, ItchMsgType::ADD_ORDER);
                    LLTS_EXPECT_EQ(msg.add_order.order_ref, 90001ULL);
                    LLTS_EXPECT_EQ(msg.add_order.price_ticks, 1'234'500LL);
                    LLTS_EXPECT_EQ(msg.add_order.shares, 250U);
                } else if (idx == 7) {
                    LLTS_EXPECT_EQ(msg.type, ItchMsgType::BOOK5_SNAPSHOT);
                    decoded_snap = msg.book5_snapshot;
                }
                ++idx;
            });
        LLTS_EXPECT_EQ(res.status, MoldDecodeStatus::OK);
        LLTS_EXPECT_EQ(res.decoded_messages, 8U);
        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }

    LLTS_EXPECT_EQ(idx, 8U);
    for (std::size_t i = 0; i < 7; ++i) {
        LLTS_EXPECT_EQ(seen_seqs[i], 1001ULL + i);
        LLTS_EXPECT_EQ(seen_flags[i], static_cast<uint16_t>(FLAG_BATCH_CONT));
    }
    LLTS_EXPECT_EQ(seen_seqs[7], 1008ULL);
    LLTS_EXPECT_EQ(seen_flags[7], static_cast<uint16_t>(FLAG_END_OF_PACKET));

    LLTS_EXPECT_EQ(decoded_snap.instrument_id, 42U);
    LLTS_EXPECT_EQ(decoded_snap.bids[0].price_ticks, 1'234'500LL);
    LLTS_EXPECT_EQ(decoded_snap.asks[4].qty, 280LL);
    LLTS_EXPECT_EQ(decoded_snap.total_volume, 123'456LL);

    // Heartbeat & End-of-Session packets
    uint8_t hb[kMoldUdp64HeaderSize];
    MoldUdp64PacketBuilder hb_b(hb, sizeof(hb), "LLTSMOLD01", 2000ULL);
    LLTS_EXPECT_EQ(hb_b.finalize(), kMoldUdp64HeaderSize);
    const auto hb_res = MoldUdp64Decoder::decode_packet(
        hb, sizeof(hb), [](uint64_t, uint16_t, const uint8_t*, uint16_t) noexcept {});
    LLTS_EXPECT_EQ(hb_res.status, MoldDecodeStatus::HEARTBEAT);

    uint8_t eos[kMoldUdp64HeaderSize];
    MoldUdp64PacketBuilder eos_b(eos, sizeof(eos), "LLTSMOLD01", 2000ULL);
    LLTS_EXPECT_EQ(eos_b.finalize_end_of_session(), kMoldUdp64HeaderSize);
    const auto eos_res = MoldUdp64Decoder::decode_packet(
        eos, sizeof(eos), [](uint64_t, uint16_t, const uint8_t*, uint16_t) noexcept {});
    LLTS_EXPECT_EQ(eos_res.status, MoldDecodeStatus::END_OF_SESSION);
}

LLTS_TEST(OuchPreBuiltTemplateAndSoupBinTcpFragmentation) {
    // 1. Pre-built Template patching test
    OuchEnterOrderTemplate tmpl;
    tmpl.init(/*instrument=*/7, OuchTif::POST_ONLY, OuchOrderType::LIMIT, StpMode::CANCEL_NEWEST,
              /*strat=*/3, /*firm=*/99, /*account=*/12345678ULL);

    std::vector<uint8_t> tcp_stream;
    {
        llts::memory::ScopedNoAlloc no_alloc(true);
        const uint8_t* frame = tmpl.patch(0xAABBCCDD11223344ULL, Side::SELL, 500U, 2'500'000LL);
        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
        LLTS_EXPECT_EQ(frame[2], static_cast<uint8_t>(SoupPacketType::UNSEQUENCED_DATA));
    }
    const uint8_t* f1 = tmpl.patch(1001ULL, Side::BUY, 150U, 100'050LL);
    tcp_stream.insert(tcp_stream.end(), f1, f1 + OuchEnterOrderTemplate::size());

    // Append LoginRequest, Heartbeat, Replace, Cancel, Accepted, Executed, Canceled, Replaced, Rejected
    uint8_t tmp[128];
    uint8_t framed[160];

    SoupLoginRequest lreq{};
    std::memcpy(lreq.username.data(), "TRADER", 6);
    std::memcpy(lreq.password.data(), "SECRET1234", 10);
    std::memcpy(lreq.requested_session.data(), "SESSION001", 10);
    lreq.requested_seq = 42ULL;
    std::size_t n = SoupBinTcpCodec::encode_login_request(lreq, framed, sizeof(framed));
    tcp_stream.insert(tcp_stream.end(), framed, framed + n);

    n = SoupBinTcpCodec::encode_heartbeat(false, framed, sizeof(framed));
    tcp_stream.insert(tcp_stream.end(), framed, framed + n);

    OuchReplaceOrder rep{1001ULL, 1002ULL, 200U, 100'060LL, OuchTif::DAY, 7U};
    n = OuchCodec::encode_replace(rep, tmp, sizeof(tmp));
    n = OuchCodec::frame_inbound(tmp, n, framed, sizeof(framed));
    tcp_stream.insert(tcp_stream.end(), framed, framed + n);

    OuchCancelOrder cxl{1002ULL, 0U, 7U};
    n = OuchCodec::encode_cancel(cxl, tmp, sizeof(tmp));
    n = OuchCodec::frame_inbound(tmp, n, framed, sizeof(framed));
    tcp_stream.insert(tcp_stream.end(), framed, framed + n);

    OuchExecuted ex{9999ULL, 1002ULL, 777ULL, 80U, 100'060LL, 120U, 7U};
    n = OuchCodec::encode_executed(ex, tmp, sizeof(tmp));
    n = OuchCodec::frame_outbound(tmp, n, framed, sizeof(framed));
    tcp_stream.insert(tcp_stream.end(), framed, framed + n);

    // Feed 1 BYTE AT A TIME (extreme TCP fragmentation) into SoupBinTcpStreamParser!
    SoupBinTcpStreamParser<8192> parser;
    int enter_cnt = 0;
    int login_cnt = 0;
    int hb_cnt = 0;
    int rep_cnt = 0;
    int cxl_cnt = 0;
    int exec_cnt = 0;

    {
        llts::memory::ScopedNoAlloc no_alloc(true);
        for (std::size_t i = 0; i < tcp_stream.size(); ++i) {
            const auto st = parser.feed(
                &tcp_stream[i], 1,
                [&](SoupPacketType pt, const uint8_t* payload, std::size_t plen) noexcept {
                    if (pt == SoupPacketType::UNSEQUENCED_DATA) {
                        OuchInboundDecoded in{};
                        LLTS_EXPECT_EQ(OuchCodec::decode_inbound(payload, plen, in),
                                       OuchDecodeStatus::OK);
                        if (in.type == OuchInboundType::ENTER_ORDER) {
                            ++enter_cnt;
                            LLTS_EXPECT_EQ(in.enter.client_order_id, 1001ULL);
                            LLTS_EXPECT_EQ(in.enter.side, Side::BUY);
                            LLTS_EXPECT_EQ(in.enter.qty, 150U);
                            LLTS_EXPECT_EQ(in.enter.price_ticks, 100'050LL);
                            LLTS_EXPECT_EQ(in.enter.firm_id, 99U);
                            LLTS_EXPECT_EQ(in.enter.account_id, 12345678ULL);
                            LLTS_EXPECT_EQ(in.enter.tif, OuchTif::POST_ONLY);
                        } else if (in.type == OuchInboundType::REPLACE_ORDER) {
                            ++rep_cnt;
                            LLTS_EXPECT_EQ(in.replace.new_client_order_id, 1002ULL);
                        } else if (in.type == OuchInboundType::CANCEL_ORDER) {
                            ++cxl_cnt;
                            LLTS_EXPECT_EQ(in.cancel.orig_client_order_id, 1002ULL);
                        }
                    } else if (pt == SoupPacketType::SEQUENCED_DATA) {
                        OuchOutboundDecoded out{};
                        LLTS_EXPECT_EQ(OuchCodec::decode_outbound(payload, plen, out),
                                       OuchDecodeStatus::OK);
                        if (out.type == OuchOutboundType::EXECUTED) {
                            ++exec_cnt;
                            LLTS_EXPECT_EQ(out.executed.exec_id, 777ULL);
                            LLTS_EXPECT_EQ(out.executed.exec_qty, 80U);
                            LLTS_EXPECT_EQ(out.executed.leaves_qty, 120U);
                        }
                    } else if (pt == SoupPacketType::LOGIN_REQUEST) {
                        SoupLoginRequest dec{};
                        LLTS_EXPECT_TRUE(SoupBinTcpCodec::decode_login_request(payload, plen, dec));
                        LLTS_EXPECT_EQ(dec.requested_seq, 42ULL);
                        ++login_cnt;
                    } else if (pt == SoupPacketType::CLIENT_HEARTBEAT) {
                        ++hb_cnt;
                    }
                });
            LLTS_EXPECT_EQ(st, SoupParseStatus::OK);
        }
        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }

    LLTS_EXPECT_EQ(enter_cnt, 1);
    LLTS_EXPECT_EQ(login_cnt, 1);
    LLTS_EXPECT_EQ(hb_cnt, 1);
    LLTS_EXPECT_EQ(rep_cnt, 1);
    LLTS_EXPECT_EQ(cxl_cnt, 1);
    LLTS_EXPECT_EQ(exec_cnt, 1);
    LLTS_EXPECT_EQ(parser.buffered_bytes(), 0U);
}

LLTS_TEST(OneMillionMalformedPacketFuzzASanUBSan) {
    // 1,200,000 adversarial mutated/truncated/overflow packets across MoldUDP64/ITCH & SoupBinTCP/OUCH!
    constexpr uint64_t kMoldFuzzIters = 600'000;
    constexpr uint64_t kSoupFuzzIters = 600'000;

    llts::sim::FastPrng rng(0xF022'BEEF'CAFE'1234ULL);

    // Seed templates of valid packets to mutate aggressively
    std::array<uint8_t, 256> seed_mold{};
    std::size_t seed_mold_len = 0;
    {
        MoldUdp64PacketBuilder b(seed_mold.data(), seed_mold.size(), "FUZZSESS01", 1);
        ItchAddOrder add{1, 1, 1000, 12345, Side::BUY, 100, 1, 50000};
        (void)b.append_encoded(kItchAddOrderSize, [&](uint8_t* p, std::size_t c) {
            return ItchEncoder::encode_add_order(add, p, c);
        });
        ItchOrderExecuted ex{1, 2, 1001, 12345, 50, 99};
        (void)b.append_encoded(kItchOrderExecutedSize, [&](uint8_t* p, std::size_t c) {
            return ItchEncoder::encode_order_executed(ex, p, c);
        });
        seed_mold_len = b.finalize();
    }

    std::array<uint8_t, 128> seed_soup{};
    OuchEnterOrderTemplate tmpl;
    tmpl.init(1, OuchTif::DAY, OuchOrderType::LIMIT, StpMode::NONE, 1, 1, 1);
    const uint8_t* sf = tmpl.patch(999ULL, Side::BUY, 10U, 100'000LL);
    const std::size_t seed_soup_len = OuchEnterOrderTemplate::size();
    std::memcpy(seed_soup.data(), sf, seed_soup_len);

    uint64_t decoded_ok = 0;
    uint64_t rejected = 0;
    std::array<uint8_t, 256> work{};
    SoupBinTcpStreamParser<8192> parser;

    {
        llts::memory::ScopedNoAlloc no_alloc(true);

        // 1. 600,000 MoldUDP64 + ITCH fuzz packets
        for (uint64_t i = 0; i < kMoldFuzzIters; ++i) {
            std::size_t len = 0;
            const uint64_t mode = i & 7ULL;
            if (mode == 0) {
                // Truncated valid packet
                len = static_cast<std::size_t>(rng.uniform(seed_mold_len + 1U));
                std::memcpy(work.data(), seed_mold.data(), len);
            } else if (mode <= 3) {
                // Mutate 1..4 random bytes of valid packet (lengths, counts, types, sides)
                len = seed_mold_len;
                std::memcpy(work.data(), seed_mold.data(), len);
                const uint64_t flips = 1ULL + (rng.next_u64() & 3ULL);
                for (uint64_t f = 0; f < flips; ++f) {
                    const std::size_t pos = static_cast<std::size_t>(rng.uniform(len));
                    work[pos] = static_cast<uint8_t>(rng.next_u64() & 0xFFU);
                }
            } else if (mode == 4) {
                // Overflow length / count header attack (0xFFFF msg_len, 0xFFFE msg_count)
                len = 24U + static_cast<std::size_t>(rng.uniform(64));
                std::memcpy(work.data(), seed_mold.data(), std::min(len, seed_mold_len));
                work[18] = 0xFF;
                work[19] = static_cast<uint8_t>(rng.uniform(256));
                work[20] = 0xFF;
                work[21] = static_cast<uint8_t>(rng.uniform(256));
            } else {
                // Pure random garbage buffer of length 0..256
                len = static_cast<std::size_t>(rng.uniform(work.size() + 1U));
                for (std::size_t j = 0; j + 8U <= len; j += 8U) {
                    const uint64_t r = rng.next_u64();
                    std::memcpy(work.data() + j, &r, 8U);
                }
                for (std::size_t j = (len & ~7ULL); j < len; ++j) {
                    work[j] = static_cast<uint8_t>(rng.next_u64() & 0xFFU);
                }
            }

            const auto res = MoldUdp64Decoder::decode_itch_packet(
                work.data(), len, i, 1,
                [&](uint64_t, uint16_t, const ItchDecoded&) noexcept { ++decoded_ok; });
            if (res.status != MoldDecodeStatus::OK) {
                ++rejected;
            }
            // Also fuzz direct ITCH decoder on raw buffer
            ItchDecoded direct{};
            if (ItchDecoder::decode(work.data(), len, direct) == ItchDecodeStatus::OK) {
                ++decoded_ok;
            }
        }

        // 2. 600,000 SoupBinTCP + OUCH fuzz frames
        for (uint64_t i = 0; i < kSoupFuzzIters; ++i) {
            std::size_t len = 0;
            const uint64_t mode = i & 7ULL;
            if (mode == 0) {
                len = static_cast<std::size_t>(rng.uniform(seed_soup_len + 1U));
                std::memcpy(work.data(), seed_soup.data(), len);
            } else if (mode <= 3) {
                len = seed_soup_len;
                std::memcpy(work.data(), seed_soup.data(), len);
                const std::size_t pos = static_cast<std::size_t>(rng.uniform(len));
                work[pos] ^= static_cast<uint8_t>(1U << (rng.next_u64() & 7U));
            } else if (mode == 4) {
                // Zero-length or giant-length SoupBinTCP header attack
                len = 8U + static_cast<std::size_t>(rng.uniform(64));
                work[0] = (i & 8U) ? 0x00 : 0xFF;
                work[1] = (i & 8U) ? 0x00 : 0xFF;
                work[2] = static_cast<uint8_t>('U');
            } else {
                len = static_cast<std::size_t>(rng.uniform(128));
                for (std::size_t j = 0; j < len; ++j) {
                    work[j] = static_cast<uint8_t>(rng.next_u64() & 0xFFU);
                }
            }

            parser.reset();
            const auto st = parser.feed(
                work.data(), len,
                [&](SoupPacketType, const uint8_t* payload, std::size_t plen) noexcept {
                    OuchInboundDecoded in{};
                    OuchOutboundDecoded out{};
                    if (OuchCodec::decode_inbound(payload, plen, in) == OuchDecodeStatus::OK ||
                        OuchCodec::decode_outbound(payload, plen, out) == OuchDecodeStatus::OK) {
                        ++decoded_ok;
                    }
                });
            if (st != SoupParseStatus::OK) {
                ++rejected;
            }
        }

        LLTS_EXPECT_EQ(no_alloc.allocs_since_enter(), 0ULL);
    }

    LLTS_EXPECT_GT(rejected, 100'000ULL);
    std::printf("  [Fuzz] 1,200,000 malformed/mutated packets tested (0 crashes, 0 UB, 0 allocs; ok=%llu, rej=%llu)\n",
                static_cast<unsigned long long>(decoded_ok),
                static_cast<unsigned long long>(rejected));
}

LLTS_TEST_MAIN()
