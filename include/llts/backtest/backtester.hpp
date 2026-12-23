#pragma once

// Phase 6: deterministic microstructure backtester.
//
// The real Phase 1 TradingPipeline (same decoder, L3 book, strategy, OMS / pre-trade risk, OUCH
// template) runs unmodified on a SimulatedClock with a BtTransport. Around it, a single-threaded
// discrete-event loop moves four kinds of events in virtual time:
//
//   class 0 (venue side)   : next market event (recorded ITCH datagram or tape op), then our
//                            orders arriving at the matching engine (order latency path)
//   class 1 (strategy side): md datagrams and exec reports reaching the strategy (md / exec paths)
//
// Ordering key = (time, class, creation sequence). Every path is FIFO. Orders are matched against
// the venue's state at ARRIVAL time. With all latencies zero and the ExchangeVenue this reproduces
// the Phase 1 closed loop exactly; with the QueueVenue it is a queue-position backtest on L3 ITCH.
//
// After construction the loop performs no heap allocation except appending to the (reserved) fill
// and mid-price logs; the same input + config always yields the same SHA-256.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "llts/backtest/latency_model.hpp"
#include "llts/backtest/market_recording.hpp"
#include "llts/common/clock.hpp"
#include "llts/common/endian.hpp"
#include "llts/common/sha256.hpp"

namespace llts::backtest {

// Variable-length timed FIFO in one pre-allocated byte ring.
class TimedByteQueue {
public:
    struct Hdr {
        uint64_t ts;
        uint64_t seq;
        uint32_t len;
        uint32_t skip;  // 1 = wrap marker
    };

    explicit TimedByteQueue(std::size_t capacity_pow2 = 1U << 22) : buf_(capacity_pow2) {
        if ((capacity_pow2 & (capacity_pow2 - 1U)) != 0 || capacity_pow2 < 4096) {
            std::fprintf(stderr, "TimedByteQueue: capacity must be a power of two >= 4096\n");
            std::abort();
        }
    }

    void clear() noexcept {
        head_ = 0;
        tail_ = 0;
        count_ = 0;
        high_water_ = 0;
    }

    void push(uint64_t ts, uint64_t seq, const uint8_t* data, std::size_t len) noexcept {
        const std::size_t cap = buf_.size();
        const std::size_t need = (sizeof(Hdr) + len + 7U) & ~static_cast<std::size_t>(7U);
        std::size_t pos = tail_ & (cap - 1U);
        std::size_t pad = 0;
        if (pos + need > cap) {
            pad = cap - pos;
        }
        if (tail_ + pad + need - head_ > cap) {
            std::fprintf(stderr, "TimedByteQueue overflow (cap %zu B, %zu queued): raise capacity\n", cap, count_);
            std::abort();
        }
        if (pad != 0) {
            if (pad >= sizeof(Hdr)) {
                Hdr h{0, 0, 0, 1};
                std::memcpy(buf_.data() + pos, &h, sizeof(Hdr));
            }
            tail_ += pad;
            pos = 0;
        }
        Hdr h{ts, seq, static_cast<uint32_t>(len), 0};
        std::memcpy(buf_.data() + pos, &h, sizeof(Hdr));
        std::memcpy(buf_.data() + pos + sizeof(Hdr), data, len);
        tail_ += need;
        ++count_;
        high_water_ = std::max(high_water_, count_);
    }

    [[nodiscard]] bool empty() const noexcept { return count_ == 0; }
    [[nodiscard]] std::size_t size() const noexcept { return count_; }
    [[nodiscard]] std::size_t high_water() const noexcept { return high_water_; }

    // Front record (queue must be non-empty).
    [[nodiscard]] const Hdr& front() noexcept {
        skip_markers();
        return *reinterpret_cast<const Hdr*>(buf_.data() + (head_ & (buf_.size() - 1U)));
    }
    [[nodiscard]] const uint8_t* front_data() noexcept {
        skip_markers();
        return buf_.data() + (head_ & (buf_.size() - 1U)) + sizeof(Hdr);
    }
    void pop() noexcept {
        skip_markers();
        const Hdr& h = *reinterpret_cast<const Hdr*>(buf_.data() + (head_ & (buf_.size() - 1U)));
        head_ += (sizeof(Hdr) + h.len + 7U) & ~static_cast<std::size_t>(7U);
        --count_;
    }

private:
    void skip_markers() noexcept {
        const std::size_t cap = buf_.size();
        const std::size_t pos = head_ & (cap - 1U);
        if (cap - pos < sizeof(Hdr)) {
            head_ += cap - pos;
            return;
        }
        const auto* h = reinterpret_cast<const Hdr*>(buf_.data() + pos);
        if (h->skip != 0) {
            head_ += cap - pos;
        }
    }

    std::vector<uint8_t> buf_;
    std::size_t head_{0};
    std::size_t tail_{0};
    std::size_t count_{0};
    std::size_t high_water_{0};
};

struct MidPoint {
    uint64_t ts_ns{0};
    int64_t mid_x2{0};  // bid + ask (2 x mid, integer)
};

struct BacktestConfig {
    core::PipelineConfig pipeline{};
    LatencyConfig latency{};
    uint64_t end_ts_ns{std::numeric_limits<uint64_t>::max()};  // stop applying market events after this
};

struct BacktestStats {
    uint64_t market_events{0};
    uint64_t client_frames_at_venue{0};
    uint64_t md_delivered{0};
    uint64_t exec_delivered{0};
    uint64_t passive_fills{0};
    uint64_t aggressive_fills{0};
    int64_t fill_qty{0};
    uint64_t md_queue_high_water{0};
    uint64_t order_latency_mean_ns{0};
    uint64_t md_latency_mean_ns{0};
    uint64_t last_ts_ns{0};
};

template <typename StrategyT, typename VenueT>
class Backtester {
public:
    using Pipe = BtPipeline<StrategyT>;

    Backtester()
        : md_q_(1U << 23), exec_q_(1U << 20), order_q_(1U << 20), venue_(std::make_unique<VenueT>()) {}

    template <typename VenueCfgT>
    void reset(const MarketRecording& rec, const BacktestConfig& cfg, const VenueCfgT& vcfg, const StrategyT& proto,
               std::size_t expected_fills = 1U << 16) {
        cfg_ = cfg;
        rec_ = &rec;
        clock_.set_ns(rec.first_ts());
        strategy_ = std::make_unique<StrategyT>(proto);
        transport_.reset();
        transport_.bind(&Backtester::on_order_tx, this);
        pipe_ = std::make_unique<Pipe>(clock_, *strategy_, transport_, cfg.pipeline);
        venue_->reset(rec, vcfg);
        md_q_.clear();
        exec_q_.clear();
        order_q_.clear();
        md_path_.reset(cfg.latency.md, cfg.latency.seed ^ 0x11ULL);
        order_path_.reset(cfg.latency.order, cfg.latency.seed ^ 0x22ULL);
        exec_path_.reset(cfg.latency.exec, cfg.latency.seed ^ 0x33ULL);
        seq_ = 0;
        last_event_ts_ = 0;
        same_ts_events_ = 0;
        stats_ = {};
        fills_.clear();
        fills_.reserve(expected_fills);
        mids_.clear();
        mids_.reserve(rec.md.size() / 2 + rec.tape.size() / 2 + 16);
    }

    // Run to completion (market exhausted or end_ts reached, all in-flight messages delivered).
    void run() noexcept {
        (void)run_until(std::numeric_limits<uint64_t>::max());
        stats_.md_queue_high_water = md_q_.high_water();
        stats_.order_latency_mean_ns = order_path_.mean_ns();
        stats_.md_latency_mean_ns = md_path_.mean_ns();
        stats_.last_ts_ns = clock_.now_ns();
    }

    // Process every event with time <= ts_ns, then return (the virtual clock is left at ts_ns if
    // that is later than the last event). Use it to act on the pipeline mid-run - e.g.
    // pipeline().trip_kill_switch() or submit_decisions() at a chosen time - then call run() (or
    // run_until() again) to continue. Returns true while events remain.
    bool run_until(uint64_t ts_ns) noexcept {
        constexpr uint64_t kInf = std::numeric_limits<uint64_t>::max();
        for (;;) {
            const uint64_t t_mkt =
                (venue_->has_market_event() && venue_->next_market_ts() <= cfg_.end_ts_ns) ? venue_->next_market_ts()
                                                                                          : kInf;
            const uint64_t t_ord = order_q_.empty() ? kInf : order_q_.front().ts;
            const uint64_t t_md = md_q_.empty() ? kInf : md_q_.front().ts;
            const uint64_t t_ex = exec_q_.empty() ? kInf : exec_q_.front().ts;
            const uint64_t t_venue = std::min(t_mkt, t_ord);
            const uint64_t t_strat = std::min(t_md, t_ex);
            const uint64_t t_wake = wakeup_at(*pipe_, clock_);
            if (t_venue == kInf && t_strat == kInf && t_wake == kInf) {
                break;
            }
            const uint64_t t_now = std::min({t_venue, t_strat, t_wake});
            if (t_now > ts_ns) {
                if (ts_ns > clock_.now_ns()) {
                    clock_.set_ns(ts_ns);
                }
                return true;
            }
            if (t_now == last_event_ts_) {
                if (++same_ts_events_ > kMaxEventsPerInstant) {
                    std::fprintf(stderr,
                                 "Backtester: >%llu events at t=%llu ns without time advancing (strategy reacts to "
                                 "its own echo at zero latency?) - add latency or a requote throttle\n",
                                 static_cast<unsigned long long>(kMaxEventsPerInstant),
                                 static_cast<unsigned long long>(t_now));
                    std::abort();
                }
            } else {
                last_event_ts_ = t_now;
                same_ts_events_ = 0;
            }
            if (t_wake < std::min(t_venue, t_strat)) {  // after everything else of this instant
                clock_.set_ns(t_wake);
                (void)pipe_->on_wakeup();
                continue;
            }
            if (t_venue <= t_strat) {  // class 0 wins ties
                if (t_mkt <= t_ord) {
                    clock_.set_ns(t_mkt);
                    ++stats_.market_events;
                    venue_->process_market_event(*this);
                } else {
                    clock_.set_ns(t_ord);
                    ++stats_.client_frames_at_venue;
                    venue_->process_client_frame(t_ord, order_q_.front_data(), order_q_.front().len, *this);
                    order_q_.pop();
                }
                continue;
            }
            // class 1: earliest (ts, seq) among md / exec
            bool take_exec = false;
            if (t_ex < t_md) {
                take_exec = true;
            } else if (t_ex == t_md) {
                take_exec = exec_q_.front().seq < md_q_.front().seq;
            }
            if (take_exec) {
                clock_.set_ns(t_ex);
                ++stats_.exec_delivered;
                (void)pipe_->on_exec_wire_bytes(exec_q_.front_data(), exec_q_.front().len);
                exec_q_.pop();
            } else {
                clock_.set_ns(t_md);
                ++stats_.md_delivered;
                (void)pipe_->on_md_datagram(md_q_.front_data(), md_q_.front().len);
                md_q_.pop();
            }
        }
        return false;
    }

    [[nodiscard]] RunDigest digest() {
        common::Sha256 sha = transport_.tx_sha256();  // copy: digest() may be called more than once
        return finalize_run_digest(*pipe_, sha, fills_);
    }

    // ---- venue sink interface ----
    void emit_md(uint64_t ts, const uint8_t* d, std::size_t n) noexcept { md_q_.push(md_path_.arrival(ts), ++seq_, d, n); }
    void emit_exec(uint64_t ts, const uint8_t* d, std::size_t n) noexcept {
        exec_q_.push(exec_path_.arrival(ts), ++seq_, d, n);
    }
    void on_fill(const FillRecord& f) noexcept {
        fills_.push_back(f);
        stats_.fill_qty += f.qty;
        if (f.aggressive != 0) {
            ++stats_.aggressive_fills;
        } else {
            ++stats_.passive_fills;
        }
    }
    void on_mid(uint64_t ts, int64_t mid_x2) noexcept { mids_.push_back(MidPoint{ts, mid_x2}); }

    [[nodiscard]] const std::vector<FillRecord>& fills() const noexcept { return fills_; }
    [[nodiscard]] const std::vector<MidPoint>& mids() const noexcept { return mids_; }
    [[nodiscard]] const BacktestStats& stats() const noexcept { return stats_; }
    [[nodiscard]] const Pipe& pipeline() const noexcept { return *pipe_; }
    // Mutable access for operator actions between run_until() calls (kill switch, mass cancel,
    // submit_decisions, OMS config). Orders sent here leave at the current virtual time.
    [[nodiscard]] Pipe& pipeline() noexcept { return *pipe_; }
    [[nodiscard]] common::SimulatedClock& clock() noexcept { return clock_; }
    [[nodiscard]] const VenueT& venue() const noexcept { return *venue_; }
    [[nodiscard]] const StrategyT& strategy() const noexcept { return *strategy_; }
    [[nodiscard]] int64_t final_mid_x2() const noexcept { return venue_->mid_x2(); }

private:
    static void on_order_tx(void* ctx, const uint8_t* d, std::size_t n) {
        auto* self = static_cast<Backtester*>(ctx);
        self->order_q_.push(self->order_path_.arrival(self->clock_.now_ns()), ++self->seq_, d, n);
    }

    static constexpr uint64_t kMaxEventsPerInstant = 1'000'000;

    BacktestConfig cfg_{};
    const MarketRecording* rec_{nullptr};
    uint64_t last_event_ts_{0};
    uint64_t same_ts_events_{0};
    common::SimulatedClock clock_{};
    std::unique_ptr<StrategyT> strategy_;
    BtTransport transport_{};
    std::unique_ptr<Pipe> pipe_;
    TimedByteQueue md_q_;
    TimedByteQueue exec_q_;
    TimedByteQueue order_q_;
    LatencyPath md_path_{};
    LatencyPath order_path_{};
    LatencyPath exec_path_{};
    std::unique_ptr<VenueT> venue_;
    uint64_t seq_{0};
    BacktestStats stats_{};
    std::vector<FillRecord> fills_;
    std::vector<MidPoint> mids_;
};

}  // namespace llts::backtest
