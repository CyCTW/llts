#include "tests/test_framework.hpp"

#include <array>
#include <atomic>
#include <cstdint>
#include <cstring>
#include <memory>
#include <semaphore>
#include <thread>

#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/callback_transport.hpp"
#include "llts/loadgen/recorded_workload.hpp"
#include "llts/memory/allocation_guard.hpp"
#include "llts/persistence/event_journal.hpp"

using namespace llts;
using namespace llts::exec;

namespace {

// The SDK chooses one persistent thread. Every send waits for the callback to
// return. A callback waiting for the owner to drain would deadlock this test.
struct Framework {
    std::binary_semaphore request{0}, replied{0};
    OuchInboundDecoded order{};
    unsigned sends{0};
    bool tick{false}, fail_send{false}, disconnect{false}, ok{true};
    // std::thread + flag, not std::jthread: Apple libc++ on the CI toolchain lacks jthread/stop_token.
    std::thread rx;
    std::atomic<bool> stop{false};

    ~Framework() {
        stop.store(true, std::memory_order_release);
        request.release();
        if (rx.joinable()) {
            rx.join();
        }
    }

    std::size_t poll_md(uint8_t* dst, std::size_t cap) noexcept {
        if (!tick) {
            return 0;
        }
        tick = false;
        return loadgen::build_warmup_datagram(dst, cap, 1, sends + 1, 100);
    }
    bool send_order_wire(const uint8_t* p, std::size_t n) noexcept {
        if (n <= kSoupHeaderSize || OuchCodec::decode_inbound(p + kSoupHeaderSize, n - kSoupHeaderSize, order) !=
                                       OuchDecodeStatus::OK) {
            return false;
        }
        ++sends;
        request.release();
        replied.acquire();
        return !fail_send;
    }

    void start(auto cb) {
        rx = std::thread([this, cb] {
            for (;;) {
                request.acquire();
                if (stop.load(std::memory_order_acquire)) {
                    return;
                }
                memory::ScopedNoAlloc guard;
                uint8_t payload[64], scratch[80];
                auto post = [&](std::size_t n) {
                    const auto size = OuchCodec::frame_outbound(payload, n, scratch, sizeof(scratch));
                    ok &= cb.on_bytes(scratch, size) == GatewayPost::ACCEPTED;
                    std::memset(scratch, 0xA5, sizeof(scratch));  // SDK buffer lifetime ends here
                };
                auto reject = [&](uint64_t id) {
                    post(OuchCodec::encode_rejected(
                        {1, id, protocol::RejectReason::RISK_LIMIT, static_cast<uint8_t>(order.type), 1},
                        payload, sizeof(payload)));
                };
                switch (order.type) {
                    case OuchInboundType::ENTER_ORDER:
                        if (sends == 1) {
                            post(OuchCodec::encode_accepted(
                                {1, order.enter.client_order_id, 123, order.enter.side, order.enter.qty, 1, 100},
                                payload, sizeof(payload)));
                        } else {
                            reject(order.enter.client_order_id);
                        }
                        break;
                    case OuchInboundType::REPLACE_ORDER: {
                        const auto& r = order.replace;
                        if (sends == 2) {
                            reject(r.orig_client_order_id);
                        } else {
                            post(OuchCodec::encode_executed({2, r.orig_client_order_id, 42, 3, 100, 7, 1},
                                                           payload, sizeof(payload)));
                            post(OuchCodec::encode_replaced({3, r.orig_client_order_id, r.new_client_order_id,
                                                            124, r.qty, r.price_ticks, r.qty - 3},
                                                           payload, sizeof(payload)));
                        }
                        break;
                    }
                    case OuchInboundType::CANCEL_ORDER:
                        if (sends == 4) {
                            reject(order.cancel.orig_client_order_id);
                        } else {
                            post(OuchCodec::encode_canceled({4, order.cancel.orig_client_order_id, 17, 0, 0, 1},
                                                           payload, sizeof(payload)));
                        }
                        break;
                }
                if (disconnect) {
                    cb.on_disconnect();
                }
                replied.release();
            }
        });
    }
};

struct Script {
    unsigned step{0}, reports{0};
    uint64_t current{0};
    bool two_orders{false};

    void reset() noexcept { step = reports = 0; current = 0; }
    void on_order_submitted(protocol::Side, uint64_t id, int64_t, uint32_t) noexcept { current = id; }
    void on_exec_report(const OuchOutboundDecoded& r) noexcept {
        ++reports;
        if (r.type == OuchOutboundType::REPLACED) {
            current = r.replaced.new_client_order_id;
        }
    }
    void on_book_update(const md::TopOfBook&, int64_t, uint64_t, strategy::DecisionBatch& batch) noexcept {
        using Action = strategy::QuoteActionKind;
        ++step;
        if (step == 2 || step == 3) {
            batch.push({Action::REPLACE_ORDER, protocol::Side::BUY, current, 101, 20});
        } else if (step == 4 || step == 5) {
            batch.push({Action::CANCEL_ORDER, protocol::Side::BUY, current, 0, 0});
        } else {
            batch.push({Action::NEW_ORDER, protocol::Side::BUY, 0, 100, 10});
            if (two_orders) {
                batch.push({Action::NEW_ORDER, protocol::Side::SELL, 0, 101, 10});
            }
        }
    }
};

using Transport = CallbackTransport<Framework, 4>;
using Pipeline = core::TradingPipeline<common::SimulatedClock, Script, Transport>;
}  // namespace

LLTS_TEST(GatewayEarlyCallbacksPreserveOrderRiskAndJournalReplay) {
    Framework sdk;
    Transport wire(sdk);
    sdk.start(wire.callback());
    common::SimulatedClock clock(100);
    Script strategy;
    core::PipelineConfig cfg{};
    cfg.risk.trading_armed = true;
    auto pipe = std::make_unique<Pipeline>(clock, strategy, wire, cfg);
    persistence::BinaryEventJournalWriter journal;
    journal.open_memory(16 * 1024, clock.now_ns());
    uint64_t seq = 0;
    const auto owner = std::this_thread::get_id();
    LLTS_EXPECT_NE(owner, sdk.rx.get_id());
    auto record = [&](bool exec, uint64_t ts, const uint8_t* bytes, std::size_t n) {
        using Kind = persistence::JournalRecordKind;
        LLTS_EXPECT_EQ(owner, std::this_thread::get_id());
        LLTS_EXPECT_TRUE(journal.append(++seq, ts, exec ? Kind::EXEC_WIRE_FRAME : Kind::MD_WIRE_DATAGRAM,
                                        bytes, static_cast<uint16_t>(n)));
    };
    // Non-atomic replace reserve (RSK-10, the core default for backtest and node): while a
    // replace is in flight the old leaves AND the full new leaves stay reserved.
    constexpr int64_t reserved_before[] = {10, 30, 30, 17, 17, 10};
    constexpr int64_t reserved_after[] = {10, 10, 17, 17, 0, 0};
    using CS = core::CoreOrderState;
    constexpr CS after[] = {CS::LIVE, CS::LIVE, CS::LIVE, CS::LIVE, CS::CANCELED, CS::REJECTED};
    for (unsigned i = 0; i < 6; ++i) {
        const unsigned before = strategy.reports;
        sdk.tick = true;
        clock.advance_ns(100);
        memory::ScopedNoAlloc guard;
        LLTS_REQUIRE(pipe->poll_once(record) == 1);
        LLTS_REQUIRE(sdk.sends == i + 1 && sdk.ok);
        LLTS_EXPECT_EQ(strategy.reports, before);  // callback returned, OMS not re-entered
        LLTS_EXPECT_EQ(pipe->oms().pending_buy_qty(), reserved_before[i]);
        LLTS_EXPECT_EQ(pipe->poll_once(record), 1U);
        if (i == 2) {
            LLTS_EXPECT_EQ(pipe->oms().pending_buy_qty(), 7 + 20);  // orig leaves after the fill + new leaves
            LLTS_EXPECT_EQ(pipe->oms().find_order(strategy.current)->state, core::CoreOrderState::PENDING_REPLACE);
            LLTS_EXPECT_EQ(pipe->poll_once(record), 1U);
        }
        LLTS_EXPECT_EQ(pipe->oms().pending_buy_qty(), reserved_after[i]);
        const auto* ord = pipe->oms().find_order(strategy.current);
        LLTS_REQUIRE(ord != nullptr);
        LLTS_EXPECT_EQ(ord->state, after[i]);
    }
    wire.close();
    LLTS_EXPECT_TRUE(wire.drained());
    LLTS_EXPECT_EQ(seq, 13U);
    LLTS_EXPECT_EQ(pipe->oms().net_position(), 3);
    LLTS_EXPECT_EQ(pipe->oms().active_order_count(), 0U);
    LLTS_REQUIRE(journal.flush_and_finalize());
    const auto& log = journal.memory_buffer();
    const auto replay = persistence::DeterministicReplayRunner::replay_buffer(log.data(), log.size(), cfg, Script{});
    LLTS_EXPECT_EQ(replay.status, persistence::JournalStatus::OK);
    LLTS_EXPECT_EQ(replay.records_replayed, seq);
    LLTS_EXPECT_EQ(replay.orders_emitted, pipe->orders_sent());
    LLTS_EXPECT_EQ(replay.final_position, pipe->oms().net_position());
    LLTS_EXPECT_EQ(replay.final_cash_ticks, pipe->oms().cash_ticks());
}

LLTS_TEST(GatewayDisconnectDuringSendKeepsEarlyAckAndBlocksSecondOrder) {
    for (bool fail_send : {false, true}) {
        Framework sdk;
        Transport wire(sdk);
        sdk.fail_send = fail_send;
        sdk.disconnect = !fail_send;
        sdk.start(wire.callback());
        Script script;
        script.two_orders = true;
        common::SimulatedClock clock(100);
        core::PipelineConfig cfg{};
        cfg.risk.trading_armed = true;
        auto pipe = std::make_unique<Pipeline>(clock, script, wire, cfg);
        sdk.tick = true;
        LLTS_EXPECT_EQ(pipe->poll_once(), 1U);
        LLTS_EXPECT_EQ(sdk.sends, 1U);
        LLTS_EXPECT_EQ(wire.state(), GatewayState::DISCONNECTED);
        LLTS_EXPECT_FALSE(wire.drained());
        LLTS_EXPECT_EQ(pipe->oms().pending_sell_qty(), 0);
        LLTS_EXPECT_EQ(pipe->oms().pending_buy_qty(), 10);
        sdk.tick = true;
        LLTS_EXPECT_EQ(pipe->poll_once(), 1U);
        LLTS_EXPECT_EQ(sdk.sends, 1U);
        LLTS_EXPECT_EQ(pipe->oms().find_order(sdk.order.enter.client_order_id)->state, core::CoreOrderState::LIVE);
        LLTS_EXPECT_TRUE(wire.drained());
        LLTS_EXPECT_TRUE(sdk.tick);
    }
}

LLTS_TEST(GatewayFullRetryOverflowAndStaleCallbacks) {
    using Inbox = GatewayInbox<GatewayFrame, 2>;
    auto session = std::make_unique<Inbox>();
    const auto cb = session->callback();
    uint8_t b = 1;
    LLTS_EXPECT_EQ(cb.on_bytes(&b, 1), GatewayPost::ACCEPTED);
    b = 2;
    LLTS_EXPECT_EQ(cb.on_bytes(&b, 1), GatewayPost::ACCEPTED);
    b = 3;
    LLTS_EXPECT_EQ(cb.try_bytes(&b, 1), GatewayPost::FULL);
    LLTS_EXPECT_EQ(session->state(), GatewayState::OPEN);
    LLTS_EXPECT_EQ(session->front()->bytes[0], 1U);
    session->consume();
    LLTS_EXPECT_EQ(cb.try_bytes(&b, 1), GatewayPost::ACCEPTED);
    LLTS_EXPECT_EQ(cb.on_bytes(&b, 1), GatewayPost::FULL);
    session->close();
    cb.on_disconnect();
    LLTS_EXPECT_EQ(session->state(), GatewayState::QUEUE_OVERFLOW);
    for (unsigned i = 2; i <= 3; ++i) {
        LLTS_EXPECT_FALSE(session->drained());
        LLTS_REQUIRE(session->front() != nullptr);
        LLTS_EXPECT_EQ(session->front()->bytes[0], i);
        session->consume();
    }
    LLTS_EXPECT_TRUE(session->drained());
    session = std::make_unique<Inbox>();
    LLTS_EXPECT_EQ(cb.on_bytes(&b, 1), GatewayPost::STOPPED);
    LLTS_EXPECT_EQ(session->front(), nullptr);
    LLTS_EXPECT_EQ(session->callback().on_bytes(&b, GatewayFrame::kMaxBytes + 1), GatewayPost::INVALID);
    LLTS_EXPECT_EQ(session->state(), GatewayState::INVALID_FRAME);
    LLTS_EXPECT_TRUE(session->drained());
    session = std::make_unique<Inbox>();
    auto late = session->callback();
    session.reset();
    LLTS_EXPECT_EQ(late.on_bytes(&b, 1), GatewayPost::STOPPED);
}

LLTS_TEST(GatewayConcurrentProducersAndOwnerClosePreserveAcceptedPrefix) {
    // Repeated wraps of a small bounded ring. Credits keep the test below
    // capacity so it exercises concurrent publication rather than overflow.
    GatewayInbox<protocol::ExecutionReport, 64> inbox;
    std::counting_semaphore<64> credits(64);
    std::array<std::thread, 4> producers;
    std::array<uint64_t, 4> sent{}, seen{};
    for (std::size_t i = 0; i < producers.size(); ++i) {
        producers[i] = std::thread([&, i, cb = inbox.callback()] {
            protocol::ExecutionReport report{};
            report.header.src_id = static_cast<uint16_t>(i);
            for (;;) {
                credits.acquire();
                report.exec_id = sent[i] + 1;
                report.client_order_id = ~report.exec_id;
                if (cb.on_report(report) != GatewayPost::ACCEPTED) {
                    credits.release();
                    break;
                }
                ++sent[i];
            }
        });
    }
    std::size_t count = 0;
    bool ordered = true;
    while (!inbox.drained()) {
        if (const auto* r = inbox.front()) {
            ordered &= r->header.src_id < seen.size() && ++seen[r->header.src_id] == r->exec_id &&
                       r->client_order_id == ~r->exec_id;
            inbox.consume();
            credits.release();
            if (++count == 50'000) {
                inbox.close();
            }
        } else {
            cpu_relax();
        }
    }
    for (auto& t : producers) {
        t.join();
    }
    LLTS_EXPECT_EQ(inbox.state(), GatewayState::CLOSED);
    LLTS_EXPECT_GE(count, 50'000U);
    LLTS_EXPECT_TRUE(ordered);
    LLTS_EXPECT_EQ(sent, seen);
}

LLTS_TEST_MAIN()
