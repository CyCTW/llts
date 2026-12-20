#include <cstdint>
#include <cstdio>
#include <cstdlib>

#include "llts/protocol/canonical_events.hpp"

// Helper binary for C++ <-> Python canonical binary format interoperability verification.
// Writes SCHEMA_HASH (8B LE) followed by all 6 canonical event types to the given file path.
int main(int argc, char** argv) {
    if (argc < 2) {
        std::fprintf(stderr, "Usage: %s <output_bin_path>\n", argv[0]);
        return 1;
    }

    FILE* fp = std::fopen(argv[1], "wb");
    if (fp == nullptr) {
        std::perror("fopen");
        return 2;
    }

    using namespace llts::protocol;

    const uint64_t hash = kSchemaHash;
    if (std::fwrite(&hash, sizeof(hash), 1, fp) != 1) {
        std::fclose(fp);
        return 3;
    }

    MarketDeltaEvent delta{};
    delta.header = make_header<MarketDeltaEvent>(
        1, 1'700'000'000'123ULL, 10, FLAG_END_OF_PACKET | FLAG_REPLAY);
    delta.order_ref = 0x1122334455667788ULL;
    delta.price_ticks = 1'234'500;
    delta.qty = 250;
    delta.exchange_ts_ns = 1'700'000'000'000ULL;
    delta.instrument_id = 42;
    delta.side = static_cast<uint8_t>(Side::BUY);
    delta.action = static_cast<uint8_t>(MarketDeltaAction::ADD);
    delta.level_idx = 0;
    delta.reserved = 0;

    OrderIntent intent{};
    intent.header = make_header<OrderIntent>(2, 1'700'000'000'223ULL, 1, FLAG_END_OF_PACKET);
    intent.client_order_id = 900001;
    intent.orig_client_order_id = 900000;
    intent.price_ticks = 1'234'600;
    intent.qty = 10;
    intent.instrument_id = 42;
    intent.side = static_cast<uint8_t>(Side::SELL);
    intent.action = static_cast<uint8_t>(OrderAction::REPLACE);
    intent.tif = static_cast<uint8_t>(TimeInForce::IOC);
    intent.strategy_id = 5;

    ExecutionReport rpt{};
    rpt.header = make_header<ExecutionReport>(3, 1'700'000'000'323ULL, 100, FLAG_END_OF_PACKET);
    rpt.client_order_id = 900001;
    rpt.exec_id = 0xABCDEF0123456789ULL;
    rpt.last_price_ticks = 1'234'550;
    rpt.last_qty = 4;
    rpt.leaves_qty = 6;
    rpt.instrument_id = 42;
    rpt.exec_type = static_cast<uint8_t>(ExecType::PARTIAL_FILL);
    rpt.order_status = static_cast<uint8_t>(OrderStatus::PARTIALLY_FILLED);
    rpt.side = static_cast<uint8_t>(Side::BUY);
    rpt.reject_reason = static_cast<uint8_t>(RejectReason::NONE);

    ControlCommand cmd{};
    cmd.header = make_header<ControlCommand>(4, 1'700'000'000'423ULL, 200, FLAG_END_OF_PACKET);
    cmd.command_id = 77;
    cmd.param0 = 5000;
    cmd.param1 = 3;
    cmd.value_ticks = -50'000;
    cmd.target_id = 42;
    cmd.cmd_type = static_cast<uint16_t>(ControlCmdType::UPDATE_PARAM);
    cmd.scope = static_cast<uint8_t>(ControlScope::STRATEGY);
    cmd.reserved = 0;

    HwAuditEvent hw{};
    hw.header = make_header<HwAuditEvent>(5, 1'700'000'000'523ULL, 300, FLAG_END_OF_PACKET);
    hw.hw_ts_ns = 1'700'000'000'500ULL;
    hw.trigger_rule_id = 0x0001000200030004ULL;
    hw.client_order_id = 900002;
    hw.price_ticks = 1'235'000;
    hw.qty = 25;
    hw.instrument_id = 42;
    hw.audit_code = static_cast<uint8_t>(HwAuditCode::RULE_FIRED);
    hw.hw_flags = 0x03;

    MarketBook5Snapshot snap{};
    snap.header = make_header<MarketBook5Snapshot>(
        6, 1'700'000'000'623ULL, 10, FLAG_END_OF_PACKET | FLAG_STALE);
    snap.instrument_id = 42;
    snap.bid_levels = 5;
    snap.ask_levels = 5;
    snap.bid_valid_mask = 0x1F;
    snap.ask_valid_mask = 0x1F;
    snap.exchange_seq = 888888;
    snap.exchange_ts_ns = 1'700'000'000'600ULL;
    snap.last_trade_price_ticks = 1'234'500;
    snap.last_trade_qty = 12;
    snap.total_volume = 500'000;
    snap.turnover_ticks = 617'250'000'000LL;
    snap.open_interest = 98'765;
    snap.reserved = 0;
    for (int i = 0; i < 5; ++i) {
        snap.bids[i] = PriceQty{1'234'400 - i * 100, 100 * (i + 1)};
        snap.asks[i] = PriceQty{1'234'600 + i * 100, 150 * (i + 1)};
    }

    auto write_evt = [&](const auto& evt) {
        return std::fwrite(&evt, sizeof(evt), 1, fp) == 1;
    };

    const bool ok = write_evt(delta) && write_evt(intent) && write_evt(rpt) &&
                    write_evt(cmd) && write_evt(hw) && write_evt(snap);
    std::fclose(fp);
    return ok ? 0 : 4;
}
