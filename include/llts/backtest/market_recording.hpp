#pragma once

// Phase 6: market recordings for the microstructure backtester, plus the Phase 1 closed-loop
// reference that the backtester is cross-validated against.
//
// A MarketRecording holds two views of the same exogenous market, produced in one pass:
//   * tape : the exogenous order flow (SyntheticFlowGenerator intents: limit adds, cancels by id,
//            aggressive IOCs). The flow never reads the book, so the same tape is valid whether or
//            not our strategy is present. This is the "full visibility" input.
//   * md   : the MoldUDP64/ITCH L3 feed that the Phase 1 ExchangeSimulator publishes when that
//            tape runs WITHOUT us (market only). This is what a real backtest has: L3 ITCH.
// Each tape op produces at most one datagram (one MoldUDP64 packet per matching-engine op).
//
// Recording, file I/O and the closed-loop reference allocate (std::vector / std::deque); they are
// setup / reference code, never on a measured path.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <limits>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "llts/common/clock.hpp"
#include "llts/common/sha256.hpp"
#include "llts/core/trading_pipeline.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/sim/exchange_simulator.hpp"

namespace llts::backtest {

enum class FlowOpKind : uint8_t { ENTER = 1, CANCEL = 2 };

// One exogenous order-flow intent (background participants), exactly as submitted to the venue.
struct FlowOp {
    uint64_t ts_ns{0};
    uint64_t clord_id{0};  // ENTER: new id; CANCEL: id to cancel
    int64_t price_ticks{0};
    uint32_t qty{0};
    FlowOpKind kind{FlowOpKind::ENTER};
    protocol::Side side{protocol::Side::NONE};
    exec::OuchTif tif{exec::OuchTif::DAY};
    uint8_t reserved{0};
};
static_assert(sizeof(FlowOp) == 32);

struct MdRecord {
    uint64_t ts_ns{0};
    uint32_t offset{0};
    uint16_t len{0};
    uint16_t msgs{0};
};
static_assert(sizeof(MdRecord) == 16);

struct MarketRecording {
    uint32_t instrument_id{1};
    std::vector<FlowOp> tape;
    std::vector<MdRecord> md;
    std::vector<uint8_t> md_bytes;
    uint64_t itch_msgs{0};
    int64_t min_px{0};
    int64_t max_px{0};

    [[nodiscard]] const uint8_t* data(const MdRecord& r) const noexcept { return md_bytes.data() + r.offset; }
    [[nodiscard]] uint64_t first_ts() const noexcept { return tape.empty() ? 0 : tape.front().ts_ns; }
    [[nodiscard]] uint64_t last_ts() const noexcept { return tape.empty() ? 0 : tape.back().ts_ns; }

    [[nodiscard]] common::Sha256::Digest digest() const noexcept {
        common::Sha256 sha;
        sha.update_u64(instrument_id);
        sha.update(reinterpret_cast<const uint8_t*>(tape.data()), tape.size() * sizeof(FlowOp));
        sha.update(reinterpret_cast<const uint8_t*>(md.data()), md.size() * sizeof(MdRecord));
        sha.update(md_bytes.data(), md_bytes.size());
        return sha.finalize();
    }

    // ---- binary file I/O ("LLTSREC6", little-endian host layout; same-architecture use) ----
    [[nodiscard]] bool save(const std::string& path) const {
        std::FILE* f = std::fopen(path.c_str(), "wb");
        if (f == nullptr) {
            return false;
        }
        const uint64_t hdr[8] = {0x3643'4552'5354'4C4CULL, 1, instrument_id, tape.size(), md.size(),
                                 md_bytes.size(), itch_msgs, 0};
        bool ok = std::fwrite(hdr, sizeof(hdr), 1, f) == 1;
        const int64_t px[2] = {min_px, max_px};
        ok = ok && std::fwrite(px, sizeof(px), 1, f) == 1;
        ok = ok && (tape.empty() || std::fwrite(tape.data(), sizeof(FlowOp), tape.size(), f) == tape.size());
        ok = ok && (md.empty() || std::fwrite(md.data(), sizeof(MdRecord), md.size(), f) == md.size());
        ok = ok && (md_bytes.empty() || std::fwrite(md_bytes.data(), 1, md_bytes.size(), f) == md_bytes.size());
        return std::fclose(f) == 0 && ok;
    }

    [[nodiscard]] bool load(const std::string& path) {
        std::FILE* f = std::fopen(path.c_str(), "rb");
        if (f == nullptr) {
            return false;
        }
        uint64_t hdr[8]{};
        int64_t px[2]{};
        bool ok = std::fread(hdr, sizeof(hdr), 1, f) == 1 && hdr[0] == 0x3643'4552'5354'4C4CULL && hdr[1] == 1;
        ok = ok && std::fread(px, sizeof(px), 1, f) == 1;
        if (ok) {
            instrument_id = static_cast<uint32_t>(hdr[2]);
            tape.resize(hdr[3]);
            md.resize(hdr[4]);
            md_bytes.resize(hdr[5]);
            itch_msgs = hdr[6];
            min_px = px[0];
            max_px = px[1];
            ok = (tape.empty() || std::fread(tape.data(), sizeof(FlowOp), tape.size(), f) == tape.size()) &&
                 (md.empty() || std::fread(md.data(), sizeof(MdRecord), md.size(), f) == md.size()) &&
                 (md_bytes.empty() || std::fread(md_bytes.data(), 1, md_bytes.size(), f) == md_bytes.size());
        }
        std::fclose(f);
        return ok;
    }
};

// Submit one tape op to a Phase 1 ExchangeSimulator exactly as SyntheticFlowGenerator did.
inline void apply_flow_op(sim::ExchangeSimulator& ex, const FlowOp& op, uint32_t instrument_id) {
    if (op.kind == FlowOpKind::ENTER) {
        exec::OuchEnterOrder req{
            .client_order_id = op.clord_id,
            .side = op.side,
            .qty = op.qty,
            .instrument_id = instrument_id,
            .price_ticks = op.price_ticks,
            .tif = op.tif,
            .order_type = exec::OuchOrderType::LIMIT,
            .stp_mode = exec::StpMode::NONE,
            .strategy_id = 0,
            .firm_id = sim::ExchangeSimulator::kBackgroundFirmId,
            .account_id = 9999,
        };
        ex.submit_enter(req, op.ts_ns, /*is_client=*/false);
    } else {
        ex.submit_cancel(exec::OuchCancelOrder{op.clord_id, 0, instrument_id}, op.ts_ns, /*is_client=*/false);
    }
}

// Venue adapter that records every exogenous intent onto the tape and forwards it.
class TapeRecorder {
public:
    TapeRecorder(sim::ExchangeSimulator& ex, std::vector<FlowOp>& tape) noexcept : ex_(ex), tape_(tape) {}

    void submit_enter(const exec::OuchEnterOrder& req, uint64_t now_ns, bool is_client) {
        tape_.push_back(FlowOp{.ts_ns = now_ns,
                               .clord_id = req.client_order_id,
                               .price_ticks = req.price_ticks,
                               .qty = req.qty,
                               .kind = FlowOpKind::ENTER,
                               .side = req.side,
                               .tif = req.tif,
                               .reserved = 0});
        ex_.submit_enter(req, now_ns, is_client);
    }

    void submit_cancel(const exec::OuchCancelOrder& req, uint64_t now_ns, bool is_client) {
        tape_.push_back(FlowOp{.ts_ns = now_ns,
                               .clord_id = req.orig_client_order_id,
                               .price_ticks = 0,
                               .qty = 0,
                               .kind = FlowOpKind::CANCEL,
                               .side = protocol::Side::NONE,
                               .tif = exec::OuchTif::DAY,
                               .reserved = 0});
        ex_.submit_cancel(req, now_ns, is_client);
    }

private:
    sim::ExchangeSimulator& ex_;
    std::vector<FlowOp>& tape_;
};

struct RecordingConfig {
    uint64_t steps{200'000};
    uint64_t mean_interarrival_ns{20'000};  // ~50k exogenous ops/s with 20% micro-bursts
    uint64_t start_ns{1'000'000};
    uint64_t timing_seed{0x7157'0000'0006ULL};
    sim::SyntheticFlowConfig flow{.instrument_id = 1,
                                  .initial_mid_ticks = 100'000,
                                  .tick_size = 1,
                                  .seed = 0x51A7'C0DE'0006ULL,
                                  .walk_up_pct = 4,
                                  .walk_down_pct = 4};
};

// Inter-arrival: 20% micro-bursts (1 .. mean/20 ns), otherwise uniform [mean/2, mean*7/4].
[[nodiscard]] inline uint64_t next_interarrival(sim::FastPrng& rng, uint64_t mean) noexcept {
    if (rng.uniform(100) < 20) {
        return 1 + rng.uniform(mean / 20 + 1);
    }
    return mean / 2 + rng.uniform(mean * 5 / 4 + 1);
}

inline void scan_itch_prices(MarketRecording& rec, const uint8_t* d, std::size_t n) {
    (void)md::MoldUdp64Decoder::decode_itch_packet(
        d, n, 0, 1, [&](uint64_t, uint16_t, const md::ItchDecoded& m) noexcept {
            int64_t px = 0;
            if (m.type == md::ItchMsgType::ADD_ORDER) {
                px = m.add_order.price_ticks;
            } else if (m.type == md::ItchMsgType::ORDER_REPLACE) {
                px = m.order_replace.price_ticks;
            } else {
                return;
            }
            if (rec.min_px == 0 || px < rec.min_px) {
                rec.min_px = px;
            }
            if (px > rec.max_px) {
                rec.max_px = px;
            }
        });
}

// Run the exogenous flow against a market-only ExchangeSimulator; record tape + ITCH feed.
[[nodiscard]] inline MarketRecording record_synthetic_market(const RecordingConfig& cfg) {
    MarketRecording rec{};
    rec.instrument_id = cfg.flow.instrument_id;
    rec.tape.reserve(cfg.steps + cfg.steps / 8 + 64);
    rec.md.reserve(cfg.steps + cfg.steps / 8 + 64);
    rec.md_bytes.reserve((cfg.steps + 64) * 64);

    sim::ExchangeSimulator ex(cfg.flow.instrument_id);
    uint64_t cur_ts = cfg.start_ns;
    ex.set_sinks(
        [&](const uint8_t* d, std::size_t n) {
            const auto msgs = common::load_be16(d + 18);
            rec.md.push_back(MdRecord{cur_ts, static_cast<uint32_t>(rec.md_bytes.size()), static_cast<uint16_t>(n),
                                      msgs});
            rec.md_bytes.insert(rec.md_bytes.end(), d, d + n);
            rec.itch_msgs += msgs;
            scan_itch_prices(rec, d, n);
        },
        [](const uint8_t*, std::size_t) {});
    TapeRecorder venue(ex, rec.tape);
    sim::SyntheticFlowGenerator flow(cfg.flow);
    sim::FastPrng timing(cfg.timing_seed);

    // Seeding advances time itself (100 ns per order); every op is time-stamped by the recorder.
    struct SeedProxy {
        TapeRecorder& v;
        uint64_t& ts;
        void submit_enter(const exec::OuchEnterOrder& r, uint64_t now, bool c) {
            ts = now;
            v.submit_enter(r, now, c);
        }
        void submit_cancel(const exec::OuchCancelOrder& r, uint64_t now, bool c) {
            ts = now;
            v.submit_cancel(r, now, c);
        }
    } proxy{venue, cur_ts};
    uint64_t t = cfg.start_ns;
    flow.seed_initial_book(proxy, t);
    for (uint64_t i = 0; i < cfg.steps; ++i) {
        t += next_interarrival(timing, cfg.mean_interarrival_ns);
        flow.step(proxy, t);
    }
    return rec;
}

// -----------------------------------------------------------------------------------------------
// Shared pieces for the closed-loop reference and the backtester.
// -----------------------------------------------------------------------------------------------

struct FillRecord {
    uint64_t ts_ns{0};  // exchange (matching-engine) time of the fill
    uint64_t clord_id{0};
    int64_t price_ticks{0};
    uint32_t qty{0};
    protocol::Side side{protocol::Side::NONE};
    uint8_t aggressive{0};  // 1 = we took liquidity, 0 = our resting order was hit
    uint8_t strategy_id{0};
    uint8_t reserved{0};
    int64_t queue_ahead_at_entry{-1};  // queue model only (-1 = n/a)
};

// Zero-virtual transport for backtests: TX is SHA-256'd and handed to the owner synchronously.
class BtTransport {
public:
    using SendFn = void (*)(void* ctx, const uint8_t* data, std::size_t len);

    void bind(SendFn fn, void* ctx) noexcept {
        fn_ = fn;
        ctx_ = ctx;
    }
    void reset() noexcept {
        tx_packets_ = 0;
        tx_bytes_ = 0;
        sha_.reset();
    }

    [[nodiscard]] std::size_t poll_md(uint8_t*, std::size_t) noexcept { return 0; }
    [[nodiscard]] std::size_t poll_exec(uint8_t*, std::size_t) noexcept { return 0; }
    [[nodiscard]] bool send_order_wire(const uint8_t* data, std::size_t len) noexcept {
        ++tx_packets_;
        tx_bytes_ += len;
        sha_.update(data, len);
        if (fn_ != nullptr) {
            fn_(ctx_, data, len);
        }
        return true;
    }

    [[nodiscard]] uint64_t tx_packets() const noexcept { return tx_packets_; }
    [[nodiscard]] common::Sha256& tx_sha256() noexcept { return sha_; }

private:
    SendFn fn_{nullptr};
    void* ctx_{nullptr};
    uint64_t tx_packets_{0};
    uint64_t tx_bytes_{0};
    common::Sha256 sha_{};
};
static_assert(core::TransportConcept<BtTransport>);

template <typename StrategyT>
using BtPipeline = core::TradingPipeline<common::SimulatedClock, StrategyT, BtTransport>;

struct RunDigest {
    common::Sha256::Digest sha{};
    uint64_t orders_sent{0};
    uint64_t book_hash{0};
    int64_t position{0};
    int64_t cash_ticks{0};
    uint64_t fills{0};
    int64_t fill_qty{0};
};

// Same fold as Phase 1 (TX bytes -> orders_sent -> top5 -> pos -> cash) plus the fill log.
template <typename Pipe>
[[nodiscard]] RunDigest finalize_run_digest(Pipe& pipe, common::Sha256& tx_sha,
                                            const std::vector<FillRecord>& fills) noexcept {
    RunDigest d{};
    d.orders_sent = pipe.orders_sent();
    d.book_hash = pipe.book().top5_hash();
    d.position = pipe.oms().net_position();
    d.cash_ticks = pipe.oms().cash_ticks();
    tx_sha.update_u64(d.orders_sent);
    tx_sha.update_u64(d.book_hash);
    tx_sha.update_i64(d.position);
    tx_sha.update_i64(d.cash_ticks);
    for (const auto& f : fills) {
        tx_sha.update_u64(f.ts_ns);
        tx_sha.update_u64(f.clord_id);
        tx_sha.update_i64(f.price_ticks);
        tx_sha.update_u64((static_cast<uint64_t>(f.qty) << 16) | (static_cast<uint64_t>(f.side) << 8) | f.aggressive);
        d.fill_qty += f.qty;
    }
    d.fills = fills.size();
    d.sha = tx_sha.finalize();
    return d;
}

// Watches an ExchangeSimulator's client exec stream and extracts our fills. A fill is aggressive
// iff it belongs to the client order currently being processed by the matching engine.
class ExecFillTap {
public:
    void begin_client_op(const uint8_t* frame, std::size_t len) noexcept {
        active_clord_ = 0;
        if (len <= exec::kSoupHeaderSize) {
            return;
        }
        exec::OuchInboundDecoded in{};
        if (exec::OuchCodec::decode_inbound(frame + exec::kSoupHeaderSize, len - exec::kSoupHeaderSize, in) !=
            exec::OuchDecodeStatus::OK) {
            return;
        }
        if (in.type == exec::OuchInboundType::ENTER_ORDER) {
            active_clord_ = in.enter.client_order_id;
        } else if (in.type == exec::OuchInboundType::REPLACE_ORDER) {
            active_clord_ = in.replace.new_client_order_id;
        }
    }
    void end_client_op() noexcept { active_clord_ = 0; }

    void on_exec_frame(uint64_t ts_ns, const uint8_t* frame, std::size_t len, uint8_t strategy_id,
                       std::vector<FillRecord>& out) {
        if (len <= exec::kSoupHeaderSize) {
            return;
        }
        exec::OuchOutboundDecoded r{};
        if (exec::OuchCodec::decode_outbound(frame + exec::kSoupHeaderSize, len - exec::kSoupHeaderSize, r) !=
            exec::OuchDecodeStatus::OK) {
            return;
        }
        switch (r.type) {
            case exec::OuchOutboundType::ACCEPTED:
                side_[r.accepted.client_order_id] = r.accepted.side;
                break;
            case exec::OuchOutboundType::REPLACED: {
                const auto it = side_.find(r.replaced.orig_client_order_id);
                if (it != side_.end()) {
                    side_[r.replaced.new_client_order_id] = it->second;
                }
                break;
            }
            case exec::OuchOutboundType::EXECUTED: {
                const auto it = side_.find(r.executed.client_order_id);
                out.push_back(FillRecord{
                    .ts_ns = ts_ns,
                    .clord_id = r.executed.client_order_id,
                    .price_ticks = r.executed.exec_price_ticks,
                    .qty = r.executed.exec_qty,
                    .side = it != side_.end() ? it->second : protocol::Side::NONE,
                    .aggressive = static_cast<uint8_t>(r.executed.client_order_id == active_clord_ ? 1 : 0),
                    .strategy_id = strategy_id,
                    .reserved = 0,
                    .queue_ahead_at_entry = -1,
                });
                break;
            }
            default:
                break;
        }
    }

private:
    uint64_t active_clord_{0};
    std::unordered_map<uint64_t, protocol::Side> side_;
};

// Virtual time of the pipeline's next time-driven work (held-back actions, order_queue.hpp), never in
// the past. UINT64_MAX = none. At equal times every other event comes first, as in the node's loop.
template <typename Pipe>
[[nodiscard]] uint64_t wakeup_at(const Pipe& pipe, const common::SimulatedClock& clock) noexcept {
    const uint64_t t = pipe.next_wakeup_ns();
    return t < clock.now_ns() ? clock.now_ns() : t;
}

// -----------------------------------------------------------------------------------------------
// Phase 1 closed-loop reference: the SAME exogenous tape drives a real ExchangeSimulator with our
// pipeline attached at zero latency. Every MD datagram and exec frame enters one FIFO in emission
// order; orders the pipeline sends while handling a message hit the matching engine immediately
// (their outputs join the FIFO tail). All tape ops with the same timestamp are applied before the
// FIFO is drained (exactly one SyntheticFlowGenerator::step()).
// -----------------------------------------------------------------------------------------------
template <typename StrategyT>
struct ClosedLoopResult {
    RunDigest digest{};
    std::vector<FillRecord> fills;
    uint64_t md_datagrams{0};
    uint64_t exec_frames{0};
    int64_t final_mid_x2{0};
};

template <typename StrategyT>
[[nodiscard]] ClosedLoopResult<StrategyT> run_closed_loop_reference(const MarketRecording& rec,
                                                                     const core::PipelineConfig& pcfg,
                                                                     const StrategyT& proto) {
    ClosedLoopResult<StrategyT> res{};
    struct Msg {
        bool is_exec;
        std::vector<uint8_t> bytes;
    };
    std::deque<Msg> fifo;
    sim::ExchangeSimulator ex(rec.instrument_id);
    ExecFillTap tap;
    uint64_t now = rec.first_ts();
    ex.set_sinks([&](const uint8_t* d, std::size_t n) { fifo.push_back(Msg{false, {d, d + n}}); },
                 [&](const uint8_t* d, std::size_t n) {
                     tap.on_exec_frame(now, d, n, pcfg.strategy_id, res.fills);
                     fifo.push_back(Msg{true, {d, d + n}});
                 });

    common::SimulatedClock clock(now);
    StrategyT strat = proto;
    BtTransport transport;
    std::vector<std::vector<uint8_t>> outbox;
    transport.bind(
        [](void* ctx, const uint8_t* d, std::size_t n) {
            static_cast<std::vector<std::vector<uint8_t>>*>(ctx)->emplace_back(d, d + n);
        },
        &outbox);
    auto pipe = std::make_unique<BtPipeline<StrategyT>>(clock, strat, transport, pcfg);

    auto send_out = [&] {
        for (auto& o : outbox) {
            tap.begin_client_op(o.data(), o.size());
            (void)ex.on_client_wire_bytes(o.data(), o.size(), now);
            tap.end_client_op();
        }
        outbox.clear();
    };
    std::size_t i = 0;
    for (;;) {
        const uint64_t next_ts = i < rec.tape.size() ? rec.tape[i].ts_ns : std::numeric_limits<uint64_t>::max();
        const uint64_t wake = wakeup_at(*pipe, clock);
        now = std::min(next_ts, wake);
        if (now == std::numeric_limits<uint64_t>::max()) {
            break;
        }
        clock.set_ns(now);
        if (wake < next_ts) {
            (void)pipe->on_wakeup();
            send_out();
        }
        while (i < rec.tape.size() && rec.tape[i].ts_ns == now) {
            apply_flow_op(ex, rec.tape[i], rec.instrument_id);
            ++i;
        }
        uint64_t at_this_instant = 0;
        while (!fifo.empty()) {
            if (++at_this_instant > 1'000'000) {
                std::fprintf(stderr, "closed loop: unbounded reaction loop at t=%llu ns\n",
                             static_cast<unsigned long long>(now));
                std::abort();
            }
            Msg m = std::move(fifo.front());
            fifo.pop_front();
            if (m.is_exec) {
                ++res.exec_frames;
                (void)pipe->on_exec_wire_bytes(m.bytes.data(), m.bytes.size());
            } else {
                ++res.md_datagrams;
                (void)pipe->on_md_datagram(m.bytes.data(), m.bytes.size());
            }
            send_out();
        }
    }
    const auto tob = pipe->book().top_of_book();
    res.final_mid_x2 = tob.bid_price + tob.ask_price;
    res.digest = finalize_run_digest(*pipe, transport.tx_sha256(), res.fills);
    return res;
}

}  // namespace llts::backtest
