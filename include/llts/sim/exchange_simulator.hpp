#pragma once

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <functional>
#include <list>
#include <map>
#include <unordered_map>
#include <vector>

#include "llts/common/platform.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/protocol/canonical_events.hpp"

namespace llts::sim {

struct WirePacket {
    uint64_t deliver_ts_ns{0};
    std::vector<uint8_t> bytes;
};

// Deterministic xorshift64* PRNG (zero std::mt19937 overhead, 100% portable across platforms).
class FastPrng {
public:
    explicit constexpr FastPrng(uint64_t seed = 0x9E3779B97F4A7C15ULL) noexcept
        : state_(seed != 0 ? seed : 0x9E3779B97F4A7C15ULL) {}

    [[nodiscard]] constexpr uint64_t next_u64() noexcept {
        uint64_t x = state_;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        state_ = x;
        return x * 2685821657736338717ULL;
    }

    [[nodiscard]] constexpr uint64_t uniform(uint64_t bound) noexcept {
        return (bound == 0) ? 0ULL : (next_u64() % bound);
    }

private:
    uint64_t state_;
};

struct NetworkPipeConfig {
    uint64_t base_delay_ns{0};
    uint64_t max_jitter_ns{0};
    uint32_t drop_ppm{0};  // Parts per million (e.g. 10'000 = 1% packet loss)
    uint64_t seed{0xC0FFEE123456789ULL};
};

// Configurable deterministic network delay & packet-loss simulation pipe.
class NetworkPipe {
public:
    using Config = NetworkPipeConfig;

    explicit NetworkPipe(Config cfg = {}) : cfg_(cfg), rng_(cfg.seed) {}

    void reset(Config cfg) {
        cfg_ = cfg;
        rng_ = FastPrng(cfg.seed);
        queue_.clear();
        enqueued_count_ = 0;
        dropped_count_ = 0;
        delivered_count_ = 0;
    }

    bool enqueue(uint64_t send_ts_ns, const uint8_t* data, std::size_t len) {
        if (data == nullptr || len == 0) {
            return false;
        }
        ++enqueued_count_;
        if (cfg_.drop_ppm > 0 && rng_.uniform(1'000'000ULL) < cfg_.drop_ppm) {
            ++dropped_count_;
            return false;
        }
        const uint64_t jitter = (cfg_.max_jitter_ns > 0) ? rng_.uniform(cfg_.max_jitter_ns + 1U) : 0ULL;
        const uint64_t deliver_ts = send_ts_ns + cfg_.base_delay_ns + jitter;

        WirePacket pkt;
        pkt.deliver_ts_ns = deliver_ts;
        pkt.bytes.assign(data, data + len);

        // Maintain time-sorted order (typically append at back in O(1)).
        auto it = queue_.end();
        while (it != queue_.begin() && std::prev(it)->deliver_ts_ns > deliver_ts) {
            --it;
        }
        queue_.insert(it, std::move(pkt));
        return true;
    }

    template <typename DeliverFn>
    std::size_t deliver_due(uint64_t now_ns, DeliverFn&& fn) {
        std::size_t n = 0;
        while (!queue_.empty() && queue_.front().deliver_ts_ns <= now_ns) {
            const auto& pkt = queue_.front();
            fn(pkt.bytes.data(), pkt.bytes.size());
            queue_.pop_front();
            ++delivered_count_;
            ++n;
        }
        return n;
    }

    [[nodiscard]] std::size_t pending() const noexcept { return queue_.size(); }
    [[nodiscard]] uint64_t enqueued_count() const noexcept { return enqueued_count_; }
    [[nodiscard]] uint64_t dropped_count() const noexcept { return dropped_count_; }
    [[nodiscard]] uint64_t delivered_count() const noexcept { return delivered_count_; }

private:
    Config cfg_{};
    FastPrng rng_{};
    std::deque<WirePacket> queue_;
    uint64_t enqueued_count_{0};
    uint64_t dropped_count_{0};
    uint64_t delivered_count_{0};
};

// High-fidelity Price-Time Priority FIFO Exchange Simulator:
//   - Supports Limit, Market, IOC, FOK, Post-Only (GTX), Cancel, Replace
//     (qty-down at same price keeps FIFO time priority; price-change or qty-up loses priority),
//     and Self-Trade Prevention (Cancel Newest / Cancel Oldest).
//   - Automatically emits MoldUDP64/ITCH market data datagrams and SoupBinTCP/OUCH execution reports.
class ExchangeSimulator {
public:
    static constexpr uint32_t kDefaultClientFirmId = 1;
    static constexpr uint32_t kBackgroundFirmId = 9999;

    struct SimOrder {
        uint64_t exchange_order_ref{0};
        uint64_t client_order_id{0};
        uint32_t instrument_id{0};
        uint32_t firm_id{0};
        uint64_t account_id{0};
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        uint32_t orig_qty{0};
        uint32_t leaves_qty{0};
        exec::OuchTif tif{exec::OuchTif::DAY};
        exec::StpMode stp_mode{exec::StpMode::NONE};
        bool is_client{false};
    };

    struct SimLevel {
        int64_t total_qty{0};
        std::list<SimOrder> fifo;
    };

    struct OrderRefLocator {
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        std::list<SimOrder>::iterator it{};
    };

    struct VenueL3Order {
        uint64_t exchange_order_ref{0};
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        int64_t qty{0};
    };

    struct VenueL3Snapshot {
        uint64_t as_of_seq{0};
        uint32_t instrument_id{0};
        int64_t last_trade_price_ticks{0};
        int64_t last_trade_qty{0};
        int64_t total_volume{0};
        std::vector<VenueL3Order> orders;
    };

    struct VenueOpenOrder {
        uint64_t client_order_id{0};
        uint64_t exchange_order_ref{0};
        uint32_t instrument_id{0};
        protocol::Side side{protocol::Side::NONE};
        int64_t price_ticks{0};
        int64_t orig_qty{0};
        int64_t cum_qty{0};
        int64_t leaves_qty{0};
    };

    struct VenueOpenOrdersSnapshot {
        uint64_t venue_exec_seq{0};
        uint64_t drop_copy_seq{0};
        std::vector<VenueOpenOrder> orders;
    };

    struct DropCopyRecord {
        uint64_t drop_copy_seq{0};
        uint64_t ts_ns{0};
        uint64_t client_order_id{0};
        uint64_t orig_client_order_id{0};
        uint64_t exchange_order_ref{0};
        uint64_t exec_id{0};
        uint32_t instrument_id{0};
        protocol::Side side{protocol::Side::NONE};
        protocol::ExecType exec_type{protocol::ExecType::NONE};
        int64_t price_ticks{0};
        int64_t exec_qty{0};
        int64_t leaves_qty{0};
    };

    using MdSinkFn = std::function<void(const uint8_t* data, std::size_t len)>;
    using ExecSinkFn = std::function<void(const uint8_t* data, std::size_t len)>;
    using DropCopySinkFn = std::function<void(const DropCopyRecord& rec)>;

    explicit ExchangeSimulator(uint32_t instrument_id = 1)
        : instrument_id_(instrument_id) {
        std::memcpy(session_.data(), "LLTSSIM001", 10);
        md_session_ = session_;
    }

    void set_first_exec_id(uint64_t id) noexcept { next_exec_id_ = id; }

    void reset(uint32_t instrument_id = 1) {
        instrument_id_ = instrument_id;
        bids_.clear();
        asks_.clear();
        by_exchange_ref_.clear();
        clord_to_ref_.clear();
        next_exchange_ref_ = 100'000;
        next_exec_id_ = 1;
        next_itch_seq_ = 1;
        next_match_num_ = 1;
        total_trades_ = 0;
        total_volume_ = 0;
        stp_triggers_ = 0;
        wrong_instrument_rejects_ = 0;
        last_trade_price_ = 0;
        last_trade_qty_ = 0;
        pending_itch_.clear();
        soup_parser_.reset();
        drop_copy_seq_ = 0;
        drop_copy_log_.clear();
        client_order_meta_.clear();
        cod_canceled_total_ = 0;
    }

    void set_sinks(MdSinkFn md_sink, ExecSinkFn exec_sink) {
        md_sink_ = std::move(md_sink);
        exec_sink_ = std::move(exec_sink);
    }

    void set_drop_copy_sink(DropCopySinkFn dc_sink) { drop_copy_sink_ = std::move(dc_sink); }

    void set_record_drop_copy(bool enable) noexcept { record_drop_copy_ = enable; }

    // Capture full L3 Book Snapshot at exact ITCH sequence watermark `as_of_seq`.
    [[nodiscard]] VenueL3Snapshot capture_l3_snapshot() const {
        VenueL3Snapshot snap{};
        snap.as_of_seq = (next_itch_seq_ > 1ULL) ? (next_itch_seq_ - 1ULL) : 0ULL;
        snap.instrument_id = instrument_id_;
        snap.last_trade_price_ticks = last_trade_price_;
        snap.last_trade_qty = last_trade_qty_;
        snap.total_volume = total_volume_;
        snap.orders.reserve(by_exchange_ref_.size());
        for (const auto& [px, lv] : bids_) {
            for (const auto& o : lv.fifo) {
                snap.orders.push_back(VenueL3Order{
                    .exchange_order_ref = o.exchange_order_ref,
                    .side = protocol::Side::BUY,
                    .price_ticks = px,
                    .qty = static_cast<int64_t>(o.leaves_qty),
                });
            }
        }
        for (const auto& [px, lv] : asks_) {
            for (const auto& o : lv.fifo) {
                snap.orders.push_back(VenueL3Order{
                    .exchange_order_ref = o.exchange_order_ref,
                    .side = protocol::Side::SELL,
                    .price_ticks = px,
                    .qty = static_cast<int64_t>(o.leaves_qty),
                });
            }
        }
        return snap;
    }

    // Query authoritative currently resting client open orders at the venue.
    [[nodiscard]] VenueOpenOrdersSnapshot query_open_orders() const {
        VenueOpenOrdersSnapshot out{};
        out.venue_exec_seq = (next_exec_id_ > 1ULL) ? (next_exec_id_ - 1ULL) : 0ULL;
        out.drop_copy_seq = drop_copy_seq_;
        for (const auto& [px, lv] : bids_) {
            for (const auto& o : lv.fifo) {
                if (o.is_client) {
                    out.orders.push_back(VenueOpenOrder{
                        .client_order_id = o.client_order_id,
                        .exchange_order_ref = o.exchange_order_ref,
                        .instrument_id = o.instrument_id,
                        .side = protocol::Side::BUY,
                        .price_ticks = px,
                        .orig_qty = static_cast<int64_t>(o.orig_qty),
                        .cum_qty = static_cast<int64_t>(o.orig_qty - o.leaves_qty),
                        .leaves_qty = static_cast<int64_t>(o.leaves_qty),
                    });
                }
            }
        }
        for (const auto& [px, lv] : asks_) {
            for (const auto& o : lv.fifo) {
                if (o.is_client) {
                    out.orders.push_back(VenueOpenOrder{
                        .client_order_id = o.client_order_id,
                        .exchange_order_ref = o.exchange_order_ref,
                        .instrument_id = o.instrument_id,
                        .side = protocol::Side::SELL,
                        .price_ticks = px,
                        .orig_qty = static_cast<int64_t>(o.orig_qty),
                        .cum_qty = static_cast<int64_t>(o.orig_qty - o.leaves_qty),
                        .leaves_qty = static_cast<int64_t>(o.leaves_qty),
                    });
                }
            }
        }
        return out;
    }

    // Venue-side Cancel-on-Disconnect (COD): cancels ALL resting client orders immediately!
    std::size_t trigger_cancel_on_disconnect(uint64_t now_ns, bool emit_wire_exec = false) {
        std::vector<uint64_t> client_ids;
        for (const auto& [px, lv] : bids_) {
            (void)px;
            for (const auto& o : lv.fifo) {
                if (o.is_client && o.client_order_id != 0) {
                    client_ids.push_back(o.client_order_id);
                }
            }
        }
        for (const auto& [px, lv] : asks_) {
            (void)px;
            for (const auto& o : lv.fifo) {
                if (o.is_client && o.client_order_id != 0) {
                    client_ids.push_back(o.client_order_id);
                }
            }
        }
        std::size_t canceled = 0;
        for (uint64_t cid : client_ids) {
            auto ref_it = clord_to_ref_.find(cid);
            if (ref_it == clord_to_ref_.end()) {
                continue;
            }
            const uint64_t ex_ref = ref_it->second;
            auto loc_it = by_exchange_ref_.find(ex_ref);
            if (loc_it == by_exchange_ref_.end()) {
                clord_to_ref_.erase(ref_it);
                continue;
            }
            const protocol::Side side = loc_it->second.side;
            const int64_t px = loc_it->second.price_ticks;
            auto ord_it = loc_it->second.it;
            const uint32_t leaves = ord_it->leaves_qty;

            auto erase_from = [&](auto& side_map) {
                auto lv_it = side_map.find(px);
                if (lv_it != side_map.end()) {
                    lv_it->second.total_qty -= leaves;
                    lv_it->second.fifo.erase(ord_it);
                    if (lv_it->second.fifo.empty()) {
                        side_map.erase(lv_it);
                    }
                }
            };
            if (side == protocol::Side::BUY) {
                erase_from(bids_);
            } else {
                erase_from(asks_);
            }
            by_exchange_ref_.erase(ex_ref);
            clord_to_ref_.erase(cid);
            emit_itch_delete(now_ns, ex_ref);
            if (emit_wire_exec) {
                emit_ouch_canceled(now_ns, cid, leaves, 0, /*reason=*/9);
            } else {
                record_drop_copy(now_ns, cid, 0, ex_ref, 0, side, protocol::ExecType::CANCELED, px,
                                 static_cast<int64_t>(leaves), 0);
            }
            ++canceled;
            ++cod_canceled_total_;
        }
        flush_itch_packet();
        return canceled;
    }

    [[nodiscard]] const std::vector<DropCopyRecord>& drop_copy_log() const noexcept {
        return drop_copy_log_;
    }
    [[nodiscard]] uint64_t drop_copy_seq() const noexcept { return drop_copy_seq_; }
    [[nodiscard]] uint64_t cod_canceled_total() const noexcept { return cod_canceled_total_; }

    // Feed raw SoupBinTCP/OUCH inbound bytes from a client (handles TCP split/coalescing!).
    exec::SoupParseStatus on_client_wire_bytes(const uint8_t* data, std::size_t len,
                                               uint64_t now_ns) {
        return soup_parser_.feed(
            data, len,
            [&](exec::SoupPacketType ptype, const uint8_t* payload, std::size_t plen) {
                if (ptype == exec::SoupPacketType::UNSEQUENCED_DATA) {
                    exec::OuchInboundDecoded msg{};
                    if (exec::OuchCodec::decode_inbound(payload, plen, msg) ==
                        exec::OuchDecodeStatus::OK) {
                        process_inbound_ouch(msg, now_ns, /*is_client=*/true);
                    }
                } else if (ptype == exec::SoupPacketType::LOGIN_REQUEST) {
                    exec::SoupLoginAccepted acc{};
                    std::memcpy(acc.session.data(), session_.data(), 10);
                    acc.next_seq = next_exec_id_;
                    uint8_t frame[64];
                    const std::size_t n =
                        exec::SoupBinTcpCodec::encode_login_accepted(acc, frame, sizeof(frame));
                    emit_exec_wire(frame, n);
                }
            });
    }

    // SoupBinTCP: due after a second in which the client was sent nothing else. It does not answer the
    // client's heartbeats, so the owner of the connection keeps the time.
    void emit_exec_heartbeat() {
        uint8_t hb[exec::kSoupHeaderSize];
        const std::size_t n = exec::SoupBinTcpCodec::encode_heartbeat(true, hb, sizeof(hb));
        emit_exec_wire(hb, n);
    }

    // Direct structured order submission (used for client tests or synthetic background flow).
    void submit_enter(const exec::OuchEnterOrder& req, uint64_t now_ns, bool is_client) {
        exec::OuchInboundDecoded d{};
        d.type = exec::OuchInboundType::ENTER_ORDER;
        d.enter = req;
        process_inbound_ouch(d, now_ns, is_client);
    }

    void submit_cancel(const exec::OuchCancelOrder& req, uint64_t now_ns, bool is_client) {
        exec::OuchInboundDecoded d{};
        d.type = exec::OuchInboundType::CANCEL_ORDER;
        d.cancel = req;
        process_inbound_ouch(d, now_ns, is_client);
    }

    void submit_replace(const exec::OuchReplaceOrder& req, uint64_t now_ns, bool is_client) {
        exec::OuchInboundDecoded d{};
        d.type = exec::OuchInboundType::REPLACE_ORDER;
        d.replace = req;
        process_inbound_ouch(d, now_ns, is_client);
    }

    // MoldUDP64 session of the market data (10 characters).
    void set_md_session(const char* s) noexcept { std::memcpy(md_session_.data(), s, md_session_.size()); }
    [[nodiscard]] const std::array<char, 10>& md_session() const noexcept { return md_session_; }

    // Emit a MoldUDP64 heartbeat datagram.
    void emit_md_heartbeat() {
        uint8_t pkt[md::kMoldUdp64HeaderSize];
        md::MoldUdp64PacketBuilder b(pkt, sizeof(pkt), md_session_.data(), next_itch_seq_);
        const std::size_t n = b.finalize();
        emit_md_wire(pkt, n);
    }

    // Emit a 5-level Book5Snapshot ITCH message wrapped in MoldUDP64.
    void emit_book5_snapshot(uint64_t now_ns) {
        protocol::MarketBook5Snapshot snap{};
        snap.instrument_id = instrument_id_;
        snap.exchange_seq = next_itch_seq_;
        snap.exchange_ts_ns = now_ns;
        snap.last_trade_price_ticks = last_trade_price_;
        snap.last_trade_qty = last_trade_qty_;
        snap.total_volume = total_volume_;

        uint8_t bl = 0;
        for (const auto& [px, lv] : bids_) {
            if (bl >= 5) {
                break;
            }
            snap.bids[bl++] = protocol::PriceQty{px, lv.total_qty};
        }
        uint8_t al = 0;
        for (const auto& [px, lv] : asks_) {
            if (al >= 5) {
                break;
            }
            snap.asks[al++] = protocol::PriceQty{px, lv.total_qty};
        }
        snap.bid_levels = bl;
        snap.ask_levels = al;
        snap.bid_valid_mask = static_cast<uint8_t>((1U << bl) - 1U);
        snap.ask_valid_mask = static_cast<uint8_t>((1U << al) - 1U);

        uint8_t itch_buf[md::kItchBook5SnapshotSize];
        const std::size_t ilen = md::ItchEncoder::encode_book5_snapshot(snap, itch_buf, sizeof(itch_buf));
        queue_itch_msg(itch_buf, ilen);
        flush_itch_packet();
    }

    [[nodiscard]] protocol::PriceQty best_bid() const noexcept {
        if (bids_.empty()) {
            return protocol::PriceQty{0, 0};
        }
        return protocol::PriceQty{bids_.begin()->first, bids_.begin()->second.total_qty};
    }

    [[nodiscard]] protocol::PriceQty best_ask() const noexcept {
        if (asks_.empty()) {
            return protocol::PriceQty{0, 0};
        }
        return protocol::PriceQty{asks_.begin()->first, asks_.begin()->second.total_qty};
    }

    [[nodiscard]] std::size_t resting_order_count() const noexcept { return by_exchange_ref_.size(); }
    [[nodiscard]] uint64_t total_trades() const noexcept { return total_trades_; }
    [[nodiscard]] int64_t total_volume() const noexcept { return total_volume_; }
    [[nodiscard]] uint64_t stp_triggers() const noexcept { return stp_triggers_; }
    [[nodiscard]] uint64_t wrong_instrument_rejects() const noexcept { return wrong_instrument_rejects_; }
    // Chaos S05 (reject storm): while set, every client ENTER_ORDER is rejected (THROTTLED).
    void set_reject_new(bool on) noexcept { reject_new_ = on; }
    [[nodiscard]] uint64_t injected_rejects() const noexcept { return injected_rejects_; }
    [[nodiscard]] uint64_t next_itch_seq() const noexcept { return next_itch_seq_; }

    // Inspect FIFO queue order at a price level (for testing Replace time-priority semantics).
    [[nodiscard]] std::vector<uint64_t> level_order_clord_ids(protocol::Side side,
                                                              int64_t price_ticks) const {
        std::vector<uint64_t> out;
        if (side == protocol::Side::BUY) {
            auto it = bids_.find(price_ticks);
            if (it != bids_.end()) {
                for (const auto& o : it->second.fifo) {
                    out.push_back(o.client_order_id);
                }
            }
        } else if (side == protocol::Side::SELL) {
            auto it = asks_.find(price_ticks);
            if (it != asks_.end()) {
                for (const auto& o : it->second.fifo) {
                    out.push_back(o.client_order_id);
                }
            }
        }
        return out;
    }

private:
    void process_inbound_ouch(const exec::OuchInboundDecoded& msg, uint64_t now_ns, bool is_client) {
        // A client message for an instrument this venue does not list is refused (NO_ROUTE),
        // never applied to this book (0 = unspecified, accepted for backwards compatibility).
        if (is_client) {
            const uint32_t inst = msg.type == exec::OuchInboundType::ENTER_ORDER    ? msg.enter.instrument_id
                                  : msg.type == exec::OuchInboundType::CANCEL_ORDER ? msg.cancel.instrument_id
                                                                                    : msg.replace.instrument_id;
            if (inst != 0 && inst != instrument_id_) {
                const uint64_t id = msg.type == exec::OuchInboundType::ENTER_ORDER    ? msg.enter.client_order_id
                                    : msg.type == exec::OuchInboundType::CANCEL_ORDER ? msg.cancel.orig_client_order_id
                                                                                      : msg.replace.orig_client_order_id;
                ++wrong_instrument_rejects_;
                emit_ouch_rejected(now_ns, id, protocol::RejectReason::NO_ROUTE, static_cast<uint8_t>(msg.type));
                flush_itch_packet();
                return;
            }
        }
        switch (msg.type) {
            case exec::OuchInboundType::ENTER_ORDER:
                handle_enter(msg.enter, now_ns, is_client);
                break;
            case exec::OuchInboundType::CANCEL_ORDER:
                handle_cancel(msg.cancel, now_ns, is_client);
                break;
            case exec::OuchInboundType::REPLACE_ORDER:
                handle_replace(msg.replace, now_ns, is_client);
                break;
        }
        flush_itch_packet();
    }

    [[nodiscard]] bool would_cross(protocol::Side side, int64_t price_ticks,
                                   exec::OuchOrderType otype) const noexcept {
        if (side == protocol::Side::BUY) {
            if (asks_.empty()) {
                return false;
            }
            return (otype == exec::OuchOrderType::MARKET) || (asks_.begin()->first <= price_ticks);
        }
        if (bids_.empty()) {
            return false;
        }
        return (otype == exec::OuchOrderType::MARKET) || (bids_.begin()->first >= price_ticks);
    }

    [[nodiscard]] uint64_t available_match_qty(protocol::Side side, int64_t limit_price,
                                               exec::OuchOrderType otype, uint32_t firm_id,
                                               exec::StpMode stp) const noexcept {
        uint64_t avail = 0;
        if (side == protocol::Side::BUY) {
            for (const auto& [px, lv] : asks_) {
                if (otype == exec::OuchOrderType::LIMIT && px > limit_price) {
                    break;
                }
                for (const auto& o : lv.fifo) {
                    if (stp != exec::StpMode::NONE && firm_id != 0 && o.firm_id == firm_id) {
                        if (stp == exec::StpMode::CANCEL_NEWEST) {
                            return avail;
                        }
                        continue;
                    }
                    avail += o.leaves_qty;
                }
            }
        } else {
            for (const auto& [px, lv] : bids_) {
                if (otype == exec::OuchOrderType::LIMIT && px < limit_price) {
                    break;
                }
                for (const auto& o : lv.fifo) {
                    if (stp != exec::StpMode::NONE && firm_id != 0 && o.firm_id == firm_id) {
                        if (stp == exec::StpMode::CANCEL_NEWEST) {
                            return avail;
                        }
                        continue;
                    }
                    avail += o.leaves_qty;
                }
            }
        }
        return avail;
    }

    void handle_enter(const exec::OuchEnterOrder& req, uint64_t now_ns, bool is_client) {
        if (req.qty == 0 ||
            (req.side != protocol::Side::BUY && req.side != protocol::Side::SELL) ||
            (req.order_type == exec::OuchOrderType::LIMIT && req.price_ticks <= 0)) {
            if (is_client) {
                const bool price = req.order_type == exec::OuchOrderType::LIMIT && req.price_ticks <= 0;
                emit_ouch_rejected(now_ns, req.client_order_id,
                                   req.qty != 0 && price ? protocol::RejectReason::INVALID_PRICE
                                                         : protocol::RejectReason::INVALID_QTY,
                                   static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER));
            }
            return;
        }
        if (is_client && reject_new_) {
            ++injected_rejects_;
            emit_ouch_rejected(now_ns, req.client_order_id, protocol::RejectReason::THROTTLED,
                               static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER));
            return;
        }
        if (req.client_order_id != 0 && clord_to_ref_.find(req.client_order_id) != clord_to_ref_.end()) {
            if (is_client) {
                emit_ouch_rejected(now_ns, req.client_order_id,
                                   protocol::RejectReason::DUPLICATE_ORDER,
                                   static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER));
            }
            return;
        }

        const uint64_t ex_ref = next_exchange_ref_++;

        // Post-Only (GTX): reject/cancel immediately without executing if it would take liquidity!
        if (req.tif == exec::OuchTif::POST_ONLY) {
            if (req.order_type == exec::OuchOrderType::MARKET ||
                would_cross(req.side, req.price_ticks, req.order_type)) {
                if (is_client) {
                    emit_ouch_rejected(now_ns, req.client_order_id,
                                       protocol::RejectReason::INVALID_PRICE,
                                       static_cast<uint8_t>(exec::OuchInboundType::ENTER_ORDER));
                }
                return;
            }
        }

        // FOK: pre-verify full fillable liquidity before touching the book.
        if (req.tif == exec::OuchTif::FOK) {
            const uint64_t fillable = available_match_qty(req.side, req.price_ticks, req.order_type,
                                                          req.firm_id, req.stp_mode);
            if (fillable < req.qty) {
                if (is_client) {
                    emit_ouch_accepted(now_ns, req.client_order_id, ex_ref, req.side, req.qty,
                                       req.price_ticks, req.tif, /*state=*/2);
                    emit_ouch_canceled(now_ns, req.client_order_id, req.qty, 0, /*reason=*/3);
                }
                return;
            }
        }

        if (is_client) {
            emit_ouch_accepted(now_ns, req.client_order_id, ex_ref, req.side, req.qty,
                               req.price_ticks, req.tif, /*state=*/1);
        }

        uint32_t remaining = req.qty;
        bool canceled_by_stp = false;

        // Match aggressively in strict Price-Time Priority (FIFO).
        while (remaining > 0 && would_cross(req.side, req.price_ticks, req.order_type)) {
            auto match_against = [&](auto& contra_map) {
                auto lv_it = contra_map.begin();
                SimLevel& lv = lv_it->second;
                SimOrder& passive = lv.fifo.front();

                // Self-Trade Prevention check
                if (req.stp_mode != exec::StpMode::NONE && req.firm_id != 0 &&
                    passive.firm_id == req.firm_id) {
                    ++stp_triggers_;
                    if (req.stp_mode == exec::StpMode::CANCEL_NEWEST) {
                        canceled_by_stp = true;
                        return;
                    }
                    // CANCEL_OLDEST: cancel resting passive order & keep matching!
                    const uint32_t old_leaves = passive.leaves_qty;
                    const uint64_t old_ref = passive.exchange_order_ref;
                    const uint64_t old_clord = passive.client_order_id;
                    const bool old_client = passive.is_client;
                    lv.total_qty -= old_leaves;
                    by_exchange_ref_.erase(old_ref);
                    if (old_clord != 0) {
                        clord_to_ref_.erase(old_clord);
                    }
                    lv.fifo.pop_front();
                    if (lv.fifo.empty()) {
                        contra_map.erase(lv_it);
                    }
                    emit_itch_delete(now_ns, old_ref);
                    if (old_client) {
                        emit_ouch_canceled(now_ns, old_clord, old_leaves, 0, /*reason=*/5);
                    }
                    return;
                }

                const uint32_t trade_qty =
                    (remaining < passive.leaves_qty) ? remaining : passive.leaves_qty;
                const int64_t trade_px = passive.price_ticks;
                const uint64_t match_num = next_match_num_++;

                remaining -= trade_qty;
                passive.leaves_qty -= trade_qty;
                lv.total_qty -= trade_qty;

                ++total_trades_;
                total_volume_ += trade_qty;
                last_trade_price_ = trade_px;
                last_trade_qty_ = trade_qty;

                const uint64_t passive_ref = passive.exchange_order_ref;
                const uint64_t passive_clord = passive.client_order_id;
                const uint32_t passive_leaves = passive.leaves_qty;
                const bool passive_is_client = passive.is_client;

                emit_itch_executed(now_ns, passive_ref, trade_qty, match_num);

                if (passive_is_client) {
                    emit_ouch_executed(now_ns, passive_clord, next_exec_id_++, trade_qty, trade_px,
                                       passive_leaves);
                }
                if (is_client) {
                    emit_ouch_executed(now_ns, req.client_order_id, next_exec_id_++, trade_qty,
                                       trade_px, remaining);
                }

                if (passive_leaves == 0) {
                    by_exchange_ref_.erase(passive_ref);
                    if (passive_clord != 0) {
                        clord_to_ref_.erase(passive_clord);
                    }
                    lv.fifo.pop_front();
                    if (lv.fifo.empty()) {
                        contra_map.erase(lv_it);
                    }
                }
            };

            if (req.side == protocol::Side::BUY) {
                match_against(asks_);
            } else {
                match_against(bids_);
            }
            if (canceled_by_stp) {
                break;
            }
        }

        if (canceled_by_stp) {
            if (is_client && remaining > 0) {
                emit_ouch_canceled(now_ns, req.client_order_id, remaining, 0, /*reason=*/5);
            }
            return;
        }

        if (remaining > 0) {
            if (req.order_type == exec::OuchOrderType::MARKET ||
                req.tif == exec::OuchTif::IOC || req.tif == exec::OuchTif::FOK) {
                if (is_client) {
                    emit_ouch_canceled(now_ns, req.client_order_id, remaining, 0, /*reason=*/2);
                }
                return;
            }

            // Rest remaining quantity on the book & emit ITCH AddOrder.
            SimOrder resting{
                .exchange_order_ref = ex_ref,
                .client_order_id = req.client_order_id,
                .instrument_id = instrument_id_,
                .firm_id = req.firm_id,
                .account_id = req.account_id,
                .side = req.side,
                .price_ticks = req.price_ticks,
                .orig_qty = req.qty,
                .leaves_qty = remaining,
                .tif = req.tif,
                .stp_mode = req.stp_mode,
                .is_client = is_client,
            };
            insert_resting_order(resting);
            emit_itch_add(now_ns, resting);
        }
    }

    void handle_cancel(const exec::OuchCancelOrder& req, uint64_t now_ns, bool is_client) {
        auto ref_it = clord_to_ref_.find(req.orig_client_order_id);
        if (ref_it == clord_to_ref_.end()) {
            if (is_client) {
                emit_ouch_rejected(now_ns, req.orig_client_order_id,
                                   protocol::RejectReason::UNKNOWN_ORDER,
                                   static_cast<uint8_t>(exec::OuchInboundType::CANCEL_ORDER));
            }
            return;
        }
        const uint64_t ex_ref = ref_it->second;
        auto loc_it = by_exchange_ref_.find(ex_ref);
        if (loc_it == by_exchange_ref_.end()) {
            clord_to_ref_.erase(ref_it);
            return;
        }

        const protocol::Side side = loc_it->second.side;
        const int64_t px = loc_it->second.price_ticks;
        auto ord_it = loc_it->second.it;
        const uint32_t cur_leaves = ord_it->leaves_qty;
        const uint32_t cancel_qty =
            (req.qty == 0 || req.qty >= cur_leaves) ? cur_leaves : (cur_leaves - req.qty);

        if (cancel_qty == 0) {
            return;
        }

        const bool full_remove = (cancel_qty >= cur_leaves);
        const uint32_t new_leaves = full_remove ? 0U : (cur_leaves - cancel_qty);

        auto update_level = [&](auto& side_map) {
            auto lv_it = side_map.find(px);
            if (lv_it == side_map.end()) {
                return;
            }
            lv_it->second.total_qty -= cancel_qty;
            if (full_remove) {
                lv_it->second.fifo.erase(ord_it);
                if (lv_it->second.fifo.empty()) {
                    side_map.erase(lv_it);
                }
            } else {
                ord_it->leaves_qty = new_leaves;
            }
        };

        if (side == protocol::Side::BUY) {
            update_level(bids_);
        } else {
            update_level(asks_);
        }

        if (full_remove) {
            by_exchange_ref_.erase(ex_ref);
            clord_to_ref_.erase(req.orig_client_order_id);
            emit_itch_delete(now_ns, ex_ref);
        } else {
            emit_itch_cancel(now_ns, ex_ref, cancel_qty);
        }

        if (is_client) {
            emit_ouch_canceled(now_ns, req.orig_client_order_id, cancel_qty, new_leaves,
                               /*reason=*/1);
        }
    }

    void handle_replace(const exec::OuchReplaceOrder& req, uint64_t now_ns, bool is_client) {
        auto ref_it = clord_to_ref_.find(req.orig_client_order_id);
        if (ref_it == clord_to_ref_.end() || req.new_client_order_id == 0 ||
            clord_to_ref_.find(req.new_client_order_id) != clord_to_ref_.end() ||
            req.price_ticks <= 0 || req.qty == 0) {
            if (is_client) {
                emit_ouch_rejected(now_ns, req.orig_client_order_id,
                                   ref_it == clord_to_ref_.end() ? protocol::RejectReason::UNKNOWN_ORDER
                                   : req.price_ticks <= 0        ? protocol::RejectReason::INVALID_PRICE
                                   : req.qty == 0                ? protocol::RejectReason::INVALID_QTY
                                                                 : protocol::RejectReason::DUPLICATE_ORDER,
                                   static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER));
            }
            return;
        }

        const uint64_t old_ref = ref_it->second;
        auto loc_it = by_exchange_ref_.find(old_ref);
        if (loc_it == by_exchange_ref_.end()) {
            return;
        }

        auto ord_it = loc_it->second.it;
        // Post-Only (GTX) replace that would take liquidity: refuse it, the order stays as it was.
        if ((req.tif == exec::OuchTif::POST_ONLY || ord_it->tif == exec::OuchTif::POST_ONLY) &&
            would_cross(ord_it->side, req.price_ticks, exec::OuchOrderType::LIMIT)) {
            if (is_client) {
                emit_ouch_rejected(now_ns, req.orig_client_order_id, protocol::RejectReason::INVALID_PRICE,
                                   static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER));
            }
            return;
        }
        const uint32_t cum_qty = ord_it->orig_qty - ord_it->leaves_qty;
        const uint32_t new_leaves = (req.qty > cum_qty) ? (req.qty - cum_qty) : 0U;

        // If new total qty <= already filled qty, cancel remaining leaves immediately!
        if (new_leaves == 0) {
            exec::OuchCancelOrder c{};
            c.orig_client_order_id = req.orig_client_order_id;
            c.qty = 0;
            c.instrument_id = instrument_id_;
            handle_cancel(c, now_ns, is_client);
            return;
        }

        // FOK replace that cannot be filled completely right now: refuse, order stays untouched.
        if (req.tif == exec::OuchTif::FOK) {
            const uint64_t fillable = available_match_qty(ord_it->side, req.price_ticks,
                                                          exec::OuchOrderType::LIMIT,
                                                          ord_it->firm_id, ord_it->stp_mode);
            if (fillable < new_leaves) {
                if (is_client) {
                    emit_ouch_rejected(now_ns, req.orig_client_order_id,
                                       protocol::RejectReason::INVALID_PRICE,
                                       static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER));
                }
                return;
            }
        }

        const bool immediate_only = (req.tif == exec::OuchTif::IOC || req.tif == exec::OuchTif::FOK);

        // Case A: Same price & quantity decrease (non-IOC/FOK) -> PRESERVE exact FIFO time priority!
        if (!immediate_only && req.price_ticks == ord_it->price_ticks && new_leaves <= ord_it->leaves_qty) {
            const uint32_t diff = ord_it->leaves_qty - new_leaves;
            const protocol::Side side = ord_it->side;
            ord_it->client_order_id = req.new_client_order_id;
            ord_it->orig_qty = req.qty;
            ord_it->leaves_qty = new_leaves;

            if (side == protocol::Side::BUY) {
                bids_[req.price_ticks].total_qty -= diff;
            } else {
                asks_[req.price_ticks].total_qty -= diff;
            }
            clord_to_ref_.erase(req.orig_client_order_id);
            clord_to_ref_.emplace(req.new_client_order_id, old_ref);

            if (diff > 0) {
                emit_itch_cancel(now_ns, old_ref, diff);
            }
            if (is_client) {
                emit_ouch_replaced(now_ns, req.orig_client_order_id, req.new_client_order_id,
                                   old_ref, req.qty, req.price_ticks, new_leaves);
            }
            return;
        }

        // Case B: Price change OR quantity increase -> LOSES FIFO time priority!
        // Remove old resting order, emit ITCH Delete + re-match/rest under new_exchange_ref!
        const SimOrder old_copy = *ord_it;
        if (old_copy.side == protocol::Side::BUY) {
            auto lv_it = bids_.find(old_copy.price_ticks);
            if (lv_it != bids_.end()) {
                lv_it->second.total_qty -= old_copy.leaves_qty;
                lv_it->second.fifo.erase(ord_it);
                if (lv_it->second.fifo.empty()) {
                    bids_.erase(lv_it);
                }
            }
        } else {
            auto lv_it = asks_.find(old_copy.price_ticks);
            if (lv_it != asks_.end()) {
                lv_it->second.total_qty -= old_copy.leaves_qty;
                lv_it->second.fifo.erase(ord_it);
                if (lv_it->second.fifo.empty()) {
                    asks_.erase(lv_it);
                }
            }
        }
        by_exchange_ref_.erase(old_ref);
        clord_to_ref_.erase(req.orig_client_order_id);

        const uint64_t new_ref = next_exchange_ref_++;
        if (is_client) {
            emit_ouch_replaced(now_ns, req.orig_client_order_id, req.new_client_order_id, new_ref,
                               req.qty, req.price_ticks, new_leaves);
        }

        // If new price does NOT cross, emit ITCH OrderReplace directly & rest at tail
        // (unless IOC/FOK, which never rests and cancels immediately).
        if (!would_cross(old_copy.side, req.price_ticks, exec::OuchOrderType::LIMIT)) {
            if (immediate_only) {
                emit_itch_delete(now_ns, old_ref);
                if (is_client) {
                    emit_ouch_canceled(now_ns, req.new_client_order_id, new_leaves, 0, /*reason=*/2);
                }
                return;
            }
            SimOrder updated = old_copy;
            updated.exchange_order_ref = new_ref;
            updated.client_order_id = req.new_client_order_id;
            updated.price_ticks = req.price_ticks;
            updated.orig_qty = req.qty;
            updated.leaves_qty = new_leaves;
            updated.tif = req.tif;
            insert_resting_order(updated);
            emit_itch_replace(now_ns, old_ref, new_ref, new_leaves, req.price_ticks);
            return;
        }

        // If new price crosses, emit ITCH Delete for old order then match aggressively!
        emit_itch_delete(now_ns, old_ref);
        uint32_t remaining = new_leaves;
        bool replace_canceled_by_stp = false;
        while (remaining > 0 && would_cross(old_copy.side, req.price_ticks, exec::OuchOrderType::LIMIT)) {
            auto match_once = [&](auto& contra_map) {
                auto lv_it = contra_map.begin();
                SimLevel& lv = lv_it->second;
                SimOrder& passive = lv.fifo.front();
                // Self-Trade Prevention applies to a crossing replace exactly as to a new order.
                if (old_copy.stp_mode != exec::StpMode::NONE && old_copy.firm_id != 0 &&
                    passive.firm_id == old_copy.firm_id) {
                    ++stp_triggers_;
                    if (old_copy.stp_mode == exec::StpMode::CANCEL_NEWEST) {
                        replace_canceled_by_stp = true;
                        return;
                    }
                    const uint32_t old_leaves = passive.leaves_qty;
                    const uint64_t s_ref = passive.exchange_order_ref;
                    const uint64_t s_clord = passive.client_order_id;
                    const bool s_client = passive.is_client;
                    lv.total_qty -= old_leaves;
                    by_exchange_ref_.erase(s_ref);
                    if (s_clord != 0) {
                        clord_to_ref_.erase(s_clord);
                    }
                    lv.fifo.pop_front();
                    if (lv.fifo.empty()) {
                        contra_map.erase(lv_it);
                    }
                    emit_itch_delete(now_ns, s_ref);
                    if (s_client) {
                        emit_ouch_canceled(now_ns, s_clord, old_leaves, 0, /*reason=*/5);
                    }
                    return;
                }
                const uint32_t trade_qty =
                    (remaining < passive.leaves_qty) ? remaining : passive.leaves_qty;
                const int64_t trade_px = passive.price_ticks;
                const uint64_t match_num = next_match_num_++;

                remaining -= trade_qty;
                passive.leaves_qty -= trade_qty;
                lv.total_qty -= trade_qty;
                ++total_trades_;
                total_volume_ += trade_qty;
                last_trade_price_ = trade_px;
                last_trade_qty_ = trade_qty;

                const uint64_t p_ref = passive.exchange_order_ref;
                const uint64_t p_clord = passive.client_order_id;
                const uint32_t p_leaves = passive.leaves_qty;
                const bool p_client = passive.is_client;

                emit_itch_executed(now_ns, p_ref, trade_qty, match_num);
                if (p_client) {
                    emit_ouch_executed(now_ns, p_clord, next_exec_id_++, trade_qty, trade_px, p_leaves);
                }
                if (is_client) {
                    emit_ouch_executed(now_ns, req.new_client_order_id, next_exec_id_++, trade_qty,
                                       trade_px, remaining);
                }
                if (p_leaves == 0) {
                    by_exchange_ref_.erase(p_ref);
                    if (p_clord != 0) {
                        clord_to_ref_.erase(p_clord);
                    }
                    lv.fifo.pop_front();
                    if (lv.fifo.empty()) {
                        contra_map.erase(lv_it);
                    }
                }
            };
            if (old_copy.side == protocol::Side::BUY) {
                match_once(asks_);
            } else {
                match_once(bids_);
            }
            if (replace_canceled_by_stp) {
                break;
            }
        }
        if (replace_canceled_by_stp) {
            if (is_client && remaining > 0) {
                emit_ouch_canceled(now_ns, req.new_client_order_id, remaining, 0, /*reason=*/5);
            }
            return;
        }
        if (remaining > 0) {
            if (immediate_only) {
                if (is_client) {
                    emit_ouch_canceled(now_ns, req.new_client_order_id, remaining, 0, /*reason=*/2);
                }
                return;
            }
            SimOrder updated = old_copy;
            updated.exchange_order_ref = new_ref;
            updated.client_order_id = req.new_client_order_id;
            updated.price_ticks = req.price_ticks;
            updated.orig_qty = req.qty;
            updated.leaves_qty = remaining;
            updated.tif = req.tif;
            insert_resting_order(updated);
            emit_itch_add(now_ns, updated);
        }
    }

    void insert_resting_order(const SimOrder& ord) {
        if (ord.side == protocol::Side::BUY) {
            auto& lv = bids_[ord.price_ticks];
            lv.fifo.push_back(ord);
            lv.total_qty += ord.leaves_qty;
            auto it = std::prev(lv.fifo.end());
            by_exchange_ref_.emplace(ord.exchange_order_ref,
                                     OrderRefLocator{ord.side, ord.price_ticks, it});
        } else {
            auto& lv = asks_[ord.price_ticks];
            lv.fifo.push_back(ord);
            lv.total_qty += ord.leaves_qty;
            auto it = std::prev(lv.fifo.end());
            by_exchange_ref_.emplace(ord.exchange_order_ref,
                                     OrderRefLocator{ord.side, ord.price_ticks, it});
        }
        if (ord.client_order_id != 0) {
            clord_to_ref_.emplace(ord.client_order_id, ord.exchange_order_ref);
        }
    }

    // ---------------- Wire Encoders (ITCH/MoldUDP64 & OUCH/SoupBinTCP) ----------------

    void queue_itch_msg(const uint8_t* data, std::size_t len) {
        if (len == 0) {
            return;
        }
        pending_itch_.emplace_back(data, data + len);
    }

    void flush_itch_packet() {
        if (pending_itch_.empty()) {
            return;
        }
        uint8_t pkt[md::kMoldUdp64MaxDatagramSize];
        std::size_t idx = 0;
        while (idx < pending_itch_.size()) {
            md::MoldUdp64PacketBuilder builder(pkt, sizeof(pkt), md_session_.data(), next_itch_seq_);
            while (idx < pending_itch_.size()) {
                const auto& m = pending_itch_[idx];
                if (!builder.append_message(m.data(), static_cast<uint16_t>(m.size()))) {
                    break;
                }
                ++idx;
            }
            const std::size_t n = builder.finalize();
            next_itch_seq_ = builder.next_seq();
            if (n > 0) {
                emit_md_wire(pkt, n);
            }
        }
        pending_itch_.clear();
    }

    void emit_itch_add(uint64_t ts_ns, const SimOrder& ord) {
        md::ItchAddOrder m{
            .stock_locate = static_cast<uint16_t>(instrument_id_),
            .tracking_number = 0,
            .timestamp_ns = ts_ns,
            .order_ref = ord.exchange_order_ref,
            .side = ord.side,
            .shares = ord.leaves_qty,
            .instrument_id = instrument_id_,
            .price_ticks = ord.price_ticks,
        };
        uint8_t buf[md::kItchAddOrderSize];
        const std::size_t n = md::ItchEncoder::encode_add_order(m, buf, sizeof(buf));
        queue_itch_msg(buf, n);
    }

    void emit_itch_executed(uint64_t ts_ns, uint64_t ex_ref, uint32_t shares, uint64_t match_num) {
        md::ItchOrderExecuted m{
            .stock_locate = static_cast<uint16_t>(instrument_id_),
            .tracking_number = 0,
            .timestamp_ns = ts_ns,
            .order_ref = ex_ref,
            .executed_shares = shares,
            .match_number = match_num,
        };
        uint8_t buf[md::kItchOrderExecutedSize];
        const std::size_t n = md::ItchEncoder::encode_order_executed(m, buf, sizeof(buf));
        queue_itch_msg(buf, n);
    }

    void emit_itch_cancel(uint64_t ts_ns, uint64_t ex_ref, uint32_t canceled_shares) {
        md::ItchOrderCancel m{
            .stock_locate = static_cast<uint16_t>(instrument_id_),
            .tracking_number = 0,
            .timestamp_ns = ts_ns,
            .order_ref = ex_ref,
            .canceled_shares = canceled_shares,
        };
        uint8_t buf[md::kItchOrderCancelSize];
        const std::size_t n = md::ItchEncoder::encode_order_cancel(m, buf, sizeof(buf));
        queue_itch_msg(buf, n);
    }

    void emit_itch_delete(uint64_t ts_ns, uint64_t ex_ref) {
        md::ItchOrderDelete m{
            .stock_locate = static_cast<uint16_t>(instrument_id_),
            .tracking_number = 0,
            .timestamp_ns = ts_ns,
            .order_ref = ex_ref,
        };
        uint8_t buf[md::kItchOrderDeleteSize];
        const std::size_t n = md::ItchEncoder::encode_order_delete(m, buf, sizeof(buf));
        queue_itch_msg(buf, n);
    }

    void emit_itch_replace(uint64_t ts_ns, uint64_t orig_ref, uint64_t new_ref, uint32_t shares,
                           int64_t price_ticks) {
        md::ItchOrderReplace m{
            .stock_locate = static_cast<uint16_t>(instrument_id_),
            .tracking_number = 0,
            .timestamp_ns = ts_ns,
            .orig_order_ref = orig_ref,
            .new_order_ref = new_ref,
            .shares = shares,
            .price_ticks = price_ticks,
        };
        uint8_t buf[md::kItchOrderReplaceSize];
        const std::size_t n = md::ItchEncoder::encode_order_replace(m, buf, sizeof(buf));
        queue_itch_msg(buf, n);
    }

    void emit_ouch_accepted(uint64_t ts_ns, uint64_t clord_id, uint64_t ex_ref, protocol::Side side,
                            uint32_t qty, int64_t px, exec::OuchTif tif, uint8_t state) {
        client_order_meta_[clord_id] = ClientOrderMeta{side, ex_ref, px};
        record_drop_copy(ts_ns, clord_id, 0, ex_ref, 0, side, protocol::ExecType::NEW_ACK, px, 0,
                         static_cast<int64_t>(qty));
        exec::OuchAccepted m{
            .timestamp_ns = ts_ns,
            .client_order_id = clord_id,
            .exchange_order_ref = ex_ref,
            .side = side,
            .qty = qty,
            .instrument_id = instrument_id_,
            .price_ticks = px,
            .tif = tif,
            .order_state = state,
        };
        uint8_t payload[exec::kOuchAcceptedSize];
        const std::size_t plen = exec::OuchCodec::encode_accepted(m, payload, sizeof(payload));
        uint8_t frame[exec::kSoupHeaderSize + exec::kOuchAcceptedSize];
        const std::size_t flen = exec::OuchCodec::frame_outbound(payload, plen, frame, sizeof(frame));
        emit_exec_wire(frame, flen);
    }

    void emit_ouch_executed(uint64_t ts_ns, uint64_t clord_id, uint64_t exec_id, uint32_t qty,
                            int64_t px, uint32_t leaves) {
        const auto meta = lookup_client_meta(clord_id);
        const auto etype =
            (leaves == 0) ? protocol::ExecType::FILL : protocol::ExecType::PARTIAL_FILL;
        record_drop_copy(ts_ns, clord_id, 0, meta.exchange_order_ref, exec_id, meta.side, etype,
                         px, static_cast<int64_t>(qty), static_cast<int64_t>(leaves));
        exec::OuchExecuted m{
            .timestamp_ns = ts_ns,
            .client_order_id = clord_id,
            .exec_id = exec_id,
            .exec_qty = qty,
            .exec_price_ticks = px,
            .leaves_qty = leaves,
            .instrument_id = instrument_id_,
        };
        uint8_t payload[exec::kOuchExecutedSize];
        const std::size_t plen = exec::OuchCodec::encode_executed(m, payload, sizeof(payload));
        uint8_t frame[exec::kSoupHeaderSize + exec::kOuchExecutedSize];
        const std::size_t flen = exec::OuchCodec::frame_outbound(payload, plen, frame, sizeof(frame));
        emit_exec_wire(frame, flen);
    }

    void emit_ouch_canceled(uint64_t ts_ns, uint64_t clord_id, uint32_t canceled_qty,
                            uint32_t leaves, uint8_t reason) {
        const auto meta = lookup_client_meta(clord_id);
        record_drop_copy(ts_ns, clord_id, 0, meta.exchange_order_ref, 0, meta.side,
                         protocol::ExecType::CANCELED, meta.price_ticks,
                         static_cast<int64_t>(canceled_qty), static_cast<int64_t>(leaves));
        exec::OuchCanceled m{
            .timestamp_ns = ts_ns,
            .client_order_id = clord_id,
            .canceled_qty = canceled_qty,
            .leaves_qty = leaves,
            .reason = reason,
            .instrument_id = instrument_id_,
        };
        uint8_t payload[exec::kOuchCanceledSize];
        const std::size_t plen = exec::OuchCodec::encode_canceled(m, payload, sizeof(payload));
        uint8_t frame[exec::kSoupHeaderSize + exec::kOuchCanceledSize];
        const std::size_t flen = exec::OuchCodec::frame_outbound(payload, plen, frame, sizeof(frame));
        emit_exec_wire(frame, flen);
    }

    void emit_ouch_replaced(uint64_t ts_ns, uint64_t orig_clord, uint64_t new_clord,
                            uint64_t ex_ref, uint32_t qty, int64_t px, uint32_t leaves) {
        const auto old_meta = lookup_client_meta(orig_clord);
        client_order_meta_[new_clord] = ClientOrderMeta{old_meta.side, ex_ref, px};
        record_drop_copy(ts_ns, new_clord, orig_clord, ex_ref, 0, old_meta.side,
                         protocol::ExecType::NEW_ACK, px, 0, static_cast<int64_t>(leaves));
        exec::OuchReplaced m{
            .timestamp_ns = ts_ns,
            .orig_client_order_id = orig_clord,
            .new_client_order_id = new_clord,
            .exchange_order_ref = ex_ref,
            .qty = qty,
            .price_ticks = px,
            .leaves_qty = leaves,
        };
        uint8_t payload[exec::kOuchReplacedSize];
        const std::size_t plen = exec::OuchCodec::encode_replaced(m, payload, sizeof(payload));
        uint8_t frame[exec::kSoupHeaderSize + exec::kOuchReplacedSize];
        const std::size_t flen = exec::OuchCodec::frame_outbound(payload, plen, frame, sizeof(frame));
        emit_exec_wire(frame, flen);
    }

    void emit_ouch_rejected(uint64_t ts_ns, uint64_t clord_id, protocol::RejectReason reason,
                            uint8_t orig_type) {
        const auto meta = lookup_client_meta(clord_id);
        // A refused cancel or replace leaves the order `clord_id` working: never a terminal record.
        const auto etype =
            (orig_type == static_cast<uint8_t>(exec::OuchInboundType::CANCEL_ORDER) ||
             orig_type == static_cast<uint8_t>(exec::OuchInboundType::REPLACE_ORDER))
                ? protocol::ExecType::CANCEL_REJECTED
                : protocol::ExecType::REJECTED;
        // The drop copy names orders by client id. A NEW refused while that id still works at the venue
        // (duplicate id) has no record of its own there: REJECTED would close the working order.
        if (etype != protocol::ExecType::REJECTED || !client_order_working(clord_id)) {
            record_drop_copy(ts_ns, clord_id, 0, meta.exchange_order_ref, 0, meta.side, etype,
                             meta.price_ticks, 0, 0);
        }
        exec::OuchRejected m{
            .timestamp_ns = ts_ns,
            .client_order_id = clord_id,
            .reason = reason,
            .orig_msg_type = orig_type,
            .instrument_id = instrument_id_,
        };
        uint8_t payload[exec::kOuchRejectedSize];
        const std::size_t plen = exec::OuchCodec::encode_rejected(m, payload, sizeof(payload));
        uint8_t frame[exec::kSoupHeaderSize + exec::kOuchRejectedSize];
        const std::size_t flen = exec::OuchCodec::frame_outbound(payload, plen, frame, sizeof(frame));
        emit_exec_wire(frame, flen);
    }

    struct ClientOrderMeta {
        protocol::Side side{protocol::Side::NONE};
        uint64_t exchange_order_ref{0};
        int64_t price_ticks{0};
    };

    [[nodiscard]] ClientOrderMeta lookup_client_meta(uint64_t clord_id) const {
        auto it = client_order_meta_.find(clord_id);
        return (it != client_order_meta_.end()) ? it->second : ClientOrderMeta{};
    }

    [[nodiscard]] bool client_order_working(uint64_t clord_id) const {
        const auto ref = clord_to_ref_.find(clord_id);
        if (ref == clord_to_ref_.end()) {
            return false;
        }
        const auto loc = by_exchange_ref_.find(ref->second);
        return loc != by_exchange_ref_.end() && loc->second.it->is_client;
    }

    void record_drop_copy(uint64_t ts_ns, uint64_t clord_id, uint64_t orig_clord_id,
                          uint64_t ex_ref, uint64_t exec_id, protocol::Side side,
                          protocol::ExecType etype, int64_t px, int64_t exec_qty,
                          int64_t leaves_qty) {
        if (!record_drop_copy_ && !drop_copy_sink_) {
            return;
        }
        DropCopyRecord rec{
            .drop_copy_seq = ++drop_copy_seq_,
            .ts_ns = ts_ns,
            .client_order_id = clord_id,
            .orig_client_order_id = orig_clord_id,
            .exchange_order_ref = ex_ref,
            .exec_id = exec_id,
            .instrument_id = instrument_id_,
            .side = side,
            .exec_type = etype,
            .price_ticks = px,
            .exec_qty = exec_qty,
            .leaves_qty = leaves_qty,
        };
        if (record_drop_copy_) {
            drop_copy_log_.push_back(rec);
        }
        if (drop_copy_sink_) {
            drop_copy_sink_(rec);
        }
    }

    void emit_md_wire(const uint8_t* data, std::size_t len) {
        if (md_sink_ && len > 0) {
            md_sink_(data, len);
        }
    }

    void emit_exec_wire(const uint8_t* data, std::size_t len) {
        if (exec_sink_ && len > 0) {
            exec_sink_(data, len);
        }
    }

    uint32_t instrument_id_{1};
    std::array<char, 10> session_{};     // SoupBinTCP
    std::array<char, 10> md_session_{};  // MoldUDP64
    std::map<int64_t, SimLevel, std::greater<int64_t>> bids_;
    std::map<int64_t, SimLevel> asks_;
    std::unordered_map<uint64_t, OrderRefLocator> by_exchange_ref_;
    std::unordered_map<uint64_t, uint64_t> clord_to_ref_;
    std::vector<std::vector<uint8_t>> pending_itch_;
    exec::SoupBinTcpStreamParser<65536> soup_parser_{};

    uint64_t next_exchange_ref_{100'000};
    uint64_t next_exec_id_{1};
    uint64_t next_itch_seq_{1};
    uint64_t next_match_num_{1};
    uint64_t total_trades_{0};
    int64_t total_volume_{0};
    uint64_t stp_triggers_{0};
    uint64_t wrong_instrument_rejects_{0};
    bool reject_new_{false};          // fault injection: reject every client NEW (reject storm)
    uint64_t injected_rejects_{0};
    int64_t last_trade_price_{0};
    int64_t last_trade_qty_{0};

    MdSinkFn md_sink_;
    ExecSinkFn exec_sink_;
    DropCopySinkFn drop_copy_sink_;
    bool record_drop_copy_{false};
    uint64_t drop_copy_seq_{0};
    std::vector<DropCopyRecord> drop_copy_log_;
    std::unordered_map<uint64_t, ClientOrderMeta> client_order_meta_;
    uint64_t cod_canceled_total_{0};
};

struct SyntheticFlowConfig {
    uint32_t instrument_id{1};
    int64_t initial_mid_ticks{100'000};
    int64_t tick_size{1};
    uint64_t seed{0x51A7'C0DE'1234ULL};
    // Per-step probability (percent) of a +1 / -1 tick move of the fair mid (Phase 6: tunable so
    // that markout horizons are not dominated by the random walk).
    uint32_t walk_up_pct{15};
    uint32_t walk_down_pct{15};
};

// Deterministic synthetic background market-maker flow generator for ExchangeSimulator.
class SyntheticFlowGenerator {
public:
    using Config = SyntheticFlowConfig;

    explicit SyntheticFlowGenerator(Config cfg = {})
        : cfg_(cfg), rng_(cfg.seed), mid_ticks_(cfg.initial_mid_ticks) {}

    // Seed initial 5 levels on each side so the book starts healthy & two-sided.
    // VenueT is ExchangeSimulator or any type with the same submit_enter / submit_cancel
    // signatures (Phase 6 records the exogenous order flow through a tape recorder).
    template <typename VenueT>
    void seed_initial_book(VenueT& ex, uint64_t& now_ns) {
        for (int lv = 1; lv <= 5; ++lv) {
            const uint32_t qty = static_cast<uint32_t>(50 + lv * 20);
            submit_bg_limit(ex, protocol::Side::BUY, mid_ticks_ - lv * cfg_.tick_size, qty, now_ns);
            now_ns += 100;
            submit_bg_limit(ex, protocol::Side::SELL, mid_ticks_ + lv * cfg_.tick_size, qty, now_ns);
            now_ns += 100;
        }
    }

    // Generate one realistic market event (limit add, aggressive cross, or cancel).
    template <typename VenueT>
    void step(VenueT& ex, uint64_t now_ns) {
        // Gentle random walk on fair mid-price
        const uint64_t r_walk = rng_.uniform(100);
        if (r_walk < cfg_.walk_up_pct) {
            mid_ticks_ += cfg_.tick_size;
        } else if (r_walk < cfg_.walk_up_pct + cfg_.walk_down_pct && mid_ticks_ > 20 * cfg_.tick_size) {
            mid_ticks_ -= cfg_.tick_size;
        }

        const uint64_t act = rng_.uniform(100);
        if (act < 55) {
            // Passive limit quote 1..5 ticks away from mid
            const protocol::Side side =
                (rng_.uniform(2) == 0) ? protocol::Side::BUY : protocol::Side::SELL;
            const int64_t offset = static_cast<int64_t>(1 + rng_.uniform(5)) * cfg_.tick_size;
            const int64_t px = (side == protocol::Side::BUY) ? (mid_ticks_ - offset)
                                                             : (mid_ticks_ + offset);
            const uint32_t qty = static_cast<uint32_t>(10 + rng_.uniform(90));
            submit_bg_limit(ex, side, px, qty, now_ns);
        } else if (act < 80 && !bg_active_ids_.empty()) {
            // Cancel an older background order
            const std::size_t idx = static_cast<std::size_t>(rng_.uniform(bg_active_ids_.size()));
            const uint64_t cid = bg_active_ids_[idx];
            bg_active_ids_[idx] = bg_active_ids_.back();
            bg_active_ids_.pop_back();
            exec::OuchCancelOrder c{
                .orig_client_order_id = cid,
                .qty = 0,
                .instrument_id = cfg_.instrument_id,
            };
            ex.submit_cancel(c, now_ns, /*is_client=*/false);
        } else {
            // Aggressive IOC order crossing the spread to generate real trades & fills!
            const protocol::Side side =
                (rng_.uniform(2) == 0) ? protocol::Side::BUY : protocol::Side::SELL;
            const int64_t px = (side == protocol::Side::BUY) ? (mid_ticks_ + 5 * cfg_.tick_size)
                                                             : (mid_ticks_ - 5 * cfg_.tick_size);
            const uint32_t qty = static_cast<uint32_t>(5 + rng_.uniform(30));
            exec::OuchEnterOrder req{
                .client_order_id = next_bg_clord_++,
                .side = side,
                .qty = qty,
                .instrument_id = cfg_.instrument_id,
                .price_ticks = px > 0 ? px : cfg_.tick_size,
                .tif = exec::OuchTif::IOC,
                .order_type = exec::OuchOrderType::LIMIT,
                .stp_mode = exec::StpMode::NONE,
                .strategy_id = 0,
                .firm_id = ExchangeSimulator::kBackgroundFirmId,
                .account_id = 9999,
            };
            ex.submit_enter(req, now_ns, /*is_client=*/false);
        }

        // Keep active background list bounded
        if (bg_active_ids_.size() > 64) {
            const uint64_t cid = bg_active_ids_.front();
            bg_active_ids_.erase(bg_active_ids_.begin());
            ex.submit_cancel(exec::OuchCancelOrder{cid, 0, cfg_.instrument_id}, now_ns, false);
        }
    }

    [[nodiscard]] int64_t mid_ticks() const noexcept { return mid_ticks_; }

private:
    template <typename VenueT>
    void submit_bg_limit(VenueT& ex, protocol::Side side, int64_t px, uint32_t qty,
                         uint64_t now_ns) {
        if (px <= 0) {
            return;
        }
        const uint64_t cid = next_bg_clord_++;
        exec::OuchEnterOrder req{
            .client_order_id = cid,
            .side = side,
            .qty = qty,
            .instrument_id = cfg_.instrument_id,
            .price_ticks = px,
            .tif = exec::OuchTif::DAY,
            .order_type = exec::OuchOrderType::LIMIT,
            .stp_mode = exec::StpMode::NONE,
            .strategy_id = 0,
            .firm_id = ExchangeSimulator::kBackgroundFirmId,
            .account_id = 9999,
        };
        ex.submit_enter(req, now_ns, /*is_client=*/false);
        bg_active_ids_.push_back(cid);
    }

    Config cfg_{};
    FastPrng rng_{};
    int64_t mid_ticks_{100'000};
    uint64_t next_bg_clord_{0xF000'0000'0000'0001ULL};
    std::vector<uint64_t> bg_active_ids_;
};

}  // namespace llts::sim
