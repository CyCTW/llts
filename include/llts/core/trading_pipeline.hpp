#pragma once

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/common/sha256.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/exec/order_state_machine.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/strategy/market_maker_mvp.hpp"

namespace llts::core {

// Compile-time TransportConcept (zero virtual calls):
// Supports both zero-syscall InMemoryWireTransport and real PosixLoopbackTransport (UDP+TCP).
template <typename T>
concept TransportConcept = requires(T& tr, uint8_t* dst, const uint8_t* src, std::size_t len) {
    { tr.poll_md(dst, len) } noexcept -> std::same_as<std::size_t>;
    { tr.poll_exec(dst, len) } noexcept -> std::same_as<std::size_t>;
    { tr.send_order_wire(src, len) } noexcept -> std::same_as<bool>;
};

// Fixed-capacity zero-allocation packet ring used by InMemoryWireTransport.
template <std::size_t QueueDepth = 1024, std::size_t MaxPacketBytes = 1536>
class StaticWireQueue {
    static_assert(is_power_of_two(QueueDepth));

public:
    void reset() noexcept {
        head_ = 0;
        tail_ = 0;
    }

    [[nodiscard]] bool push(const uint8_t* data, std::size_t len) noexcept {
        if (data == nullptr || len == 0 || len > MaxPacketBytes) {
            return false;
        }
        if ((tail_ - head_) >= QueueDepth) {
            return false;
        }
        Slot& s = slots_[tail_ & (QueueDepth - 1U)];
        std::memcpy(s.bytes.data(), data, len);
        s.len = len;
        ++tail_;
        return true;
    }

    [[nodiscard]] std::size_t pop(uint8_t* dst, std::size_t cap) noexcept {
        if (head_ == tail_ || dst == nullptr) {
            return 0;
        }
        const Slot& s = slots_[head_ & (QueueDepth - 1U)];
        if (s.len > cap) {
            return 0;
        }
        std::memcpy(dst, s.bytes.data(), s.len);
        const std::size_t n = s.len;
        ++head_;
        return n;
    }

    [[nodiscard]] bool empty() const noexcept { return head_ == tail_; }
    [[nodiscard]] std::size_t size() const noexcept { return tail_ - head_; }

private:
    struct Slot {
        std::array<uint8_t, MaxPacketBytes> bytes{};
        std::size_t len{0};
    };

    std::array<Slot, QueueDepth> slots_{};
    std::size_t head_{0};
    std::size_t tail_{0};
};

// 1. InMemoryWireTransport: full MoldUDP64/ITCH <-> SoupBinTCP/OUCH binary wire loop
//    with ZERO syscalls and ZERO dynamic allocations (ideal for Lapp benchmarks & deterministic replay).
template <std::size_t QueueDepth = 512>
class InMemoryWireTransport {
public:
    void reset() noexcept {
        md_in_.reset();
        exec_in_.reset();
        order_out_.reset();
        tx_packets_ = 0;
        tx_bytes_ = 0;
        hash_enabled_ = false;
        tx_sha_.reset();
    }

    void enable_tx_sha256(bool enable) noexcept {
        hash_enabled_ = enable;
        tx_sha_.reset();
    }

    // Exchange side pushes MoldUDP64/ITCH datagram into client RX queue.
    [[nodiscard]] bool push_md_datagram(const uint8_t* data, std::size_t len) noexcept {
        return md_in_.push(data, len);
    }

    // Exchange side pushes SoupBinTCP/OUCH report bytes into client RX queue.
    [[nodiscard]] bool push_exec_bytes(const uint8_t* data, std::size_t len) noexcept {
        return exec_in_.push(data, len);
    }

    // Exchange side drains client SoupBinTCP/OUCH outbound order frames.
    [[nodiscard]] std::size_t pop_client_order_wire(uint8_t* dst, std::size_t cap) noexcept {
        return order_out_.pop(dst, cap);
    }

    // TransportConcept interface:
    [[nodiscard]] std::size_t poll_md(uint8_t* dst, std::size_t cap) noexcept {
        return md_in_.pop(dst, cap);
    }

    [[nodiscard]] std::size_t poll_exec(uint8_t* dst, std::size_t cap) noexcept {
        return exec_in_.pop(dst, cap);
    }

    [[nodiscard]] bool send_order_wire(const uint8_t* data, std::size_t len) noexcept {
        ++tx_packets_;
        tx_bytes_ += len;
        if (hash_enabled_) {
            tx_sha_.update(data, len);
        }
        if (discard_outbound_) {
            return true;
        }
        return order_out_.push(data, len);
    }

    // In benchmark/replay-only mode where no exchange drains order_out_, allow discarding
    // after hashing so the queue never fills across 10M events.
    void set_discard_outbound(bool discard) noexcept { discard_outbound_ = discard; }

    [[nodiscard]] uint64_t tx_packets() const noexcept { return tx_packets_; }
    [[nodiscard]] uint64_t tx_bytes() const noexcept { return tx_bytes_; }
    [[nodiscard]] common::Sha256& tx_sha256() noexcept { return tx_sha_; }
    [[nodiscard]] bool has_pending_outbound() const noexcept { return !order_out_.empty(); }

private:
    StaticWireQueue<QueueDepth, 1536> md_in_{};
    StaticWireQueue<QueueDepth, 1536> exec_in_{};
    StaticWireQueue<QueueDepth, 256> order_out_{};
    uint64_t tx_packets_{0};
    uint64_t tx_bytes_{0};
    bool hash_enabled_{false};
    bool discard_outbound_{false};
    common::Sha256 tx_sha_{};
};

static_assert(TransportConcept<InMemoryWireTransport<64>>);

[[nodiscard]] inline uint16_t net_be16(uint16_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        return common::bswap16(v);
    } else {
        return v;
    }
}

[[nodiscard]] inline uint32_t net_be32(uint32_t v) noexcept {
    if constexpr (std::endian::native == std::endian::little) {
        return common::bswap32(v);
    } else {
        return v;
    }
}

// Helper: set POSIX file descriptor to O_NONBLOCK.
[[nodiscard]] inline bool set_nonblocking(int fd) noexcept {
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

// 2. PosixLoopbackTransport: real OS non-blocking UDP (MoldUDP64/ITCH) +
//    real OS non-blocking TCP with TCP_NODELAY (SoupBinTCP/OUCH)!
class PosixLoopbackTransport {
public:
    PosixLoopbackTransport() noexcept = default;
    ~PosixLoopbackTransport() noexcept { close_all(); }

    PosixLoopbackTransport(const PosixLoopbackTransport&) = delete;
    PosixLoopbackTransport& operator=(const PosixLoopbackTransport&) = delete;

    // Bind non-blocking UDP receiver socket on 127.0.0.1:0 (ephemeral port).
    [[nodiscard]] bool bind_udp_receiver(uint16_t& out_udp_port) noexcept {
        udp_fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (udp_fd_ < 0) {
            return false;
        }
        int reuse = 1;
        (void)::setsockopt(udp_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));
        int rcvbuf = 1 << 20;
        (void)::setsockopt(udp_fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = net_be32(static_cast<uint32_t>(INADDR_LOOPBACK));
        addr.sin_port = 0;
        if (::bind(udp_fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
            ::close(udp_fd_);
            udp_fd_ = -1;
            return false;
        }
        socklen_t slen = sizeof(addr);
        if (::getsockname(udp_fd_, reinterpret_cast<sockaddr*>(&addr), &slen) != 0) {
            ::close(udp_fd_);
            udp_fd_ = -1;
            return false;
        }
        out_udp_port = net_be16(addr.sin_port);
        return set_nonblocking(udp_fd_);
    }

    // Connect TCP client socket to 127.0.0.1:tcp_port with TCP_NODELAY, then switch to O_NONBLOCK.
    [[nodiscard]] bool connect_tcp(uint16_t tcp_port) noexcept {
        tcp_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (tcp_fd_ < 0) {
            return false;
        }
        int nodelay = 1;
        (void)::setsockopt(tcp_fd_, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = net_be32(static_cast<uint32_t>(INADDR_LOOPBACK));
        addr.sin_port = net_be16(tcp_port);
        if (::connect(tcp_fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0) {
            ::close(tcp_fd_);
            tcp_fd_ = -1;
            return false;
        }
        return set_nonblocking(tcp_fd_);
    }

    void close_all() noexcept {
        if (udp_fd_ >= 0) {
            ::close(udp_fd_);
            udp_fd_ = -1;
        }
        if (tcp_fd_ >= 0) {
            ::close(tcp_fd_);
            tcp_fd_ = -1;
        }
    }

    // TransportConcept interface:
    [[nodiscard]] std::size_t poll_md(uint8_t* dst, std::size_t cap) noexcept {
        if (udp_fd_ < 0 || dst == nullptr || cap == 0) {
            return 0;
        }
        const ssize_t n = ::recv(udp_fd_, dst, cap, 0);
        if (n <= 0) {
            return 0;
        }
        ++rx_udp_packets_;
        return static_cast<std::size_t>(n);
    }

    [[nodiscard]] std::size_t poll_exec(uint8_t* dst, std::size_t cap) noexcept {
        if (tcp_fd_ < 0 || dst == nullptr || cap == 0) {
            return 0;
        }
        const ssize_t n = ::recv(tcp_fd_, dst, cap, 0);
        if (n <= 0) {
            return 0;
        }
        rx_tcp_bytes_ += static_cast<uint64_t>(n);
        return static_cast<std::size_t>(n);
    }

    [[nodiscard]] bool send_order_wire(const uint8_t* data, std::size_t len) noexcept {
        if (tcp_fd_ < 0 || data == nullptr || len == 0) {
            return false;
        }
        std::size_t sent = 0;
        while (sent < len) {
            const ssize_t n = ::send(tcp_fd_, data + sent, len - sent, 0);
            if (n > 0) {
                sent += static_cast<std::size_t>(n);
            } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                cpu_relax();
            } else {
                return false;
            }
        }
        ++tx_tcp_frames_;
        tx_tcp_bytes_ += len;
        return true;
    }

    [[nodiscard]] uint64_t rx_udp_packets() const noexcept { return rx_udp_packets_; }
    [[nodiscard]] uint64_t rx_tcp_bytes() const noexcept { return rx_tcp_bytes_; }
    [[nodiscard]] uint64_t tx_tcp_frames() const noexcept { return tx_tcp_frames_; }
    [[nodiscard]] uint64_t tx_tcp_bytes() const noexcept { return tx_tcp_bytes_; }

private:
    int udp_fd_{-1};
    int tcp_fd_{-1};
    uint64_t rx_udp_packets_{0};
    uint64_t rx_tcp_bytes_{0};
    uint64_t tx_tcp_frames_{0};
    uint64_t tx_tcp_bytes_{0};
};

static_assert(TransportConcept<PosixLoopbackTransport>);

// Companion POSIX Loopback Server Bridge (UDP sender + TCP acceptor with TCP_NODELAY)
// for driving ExchangeSimulator over real OS loopback sockets.
class PosixLoopbackExchangeSocket {
public:
    PosixLoopbackExchangeSocket() noexcept = default;
    ~PosixLoopbackExchangeSocket() noexcept { close_all(); }

    PosixLoopbackExchangeSocket(const PosixLoopbackExchangeSocket&) = delete;
    PosixLoopbackExchangeSocket& operator=(const PosixLoopbackExchangeSocket&) = delete;

    [[nodiscard]] bool init_server(uint16_t client_udp_port, uint16_t& out_tcp_listen_port) noexcept {
        // UDP sender socket targeting 127.0.0.1:client_udp_port
        udp_tx_fd_ = ::socket(AF_INET, SOCK_DGRAM, 0);
        if (udp_tx_fd_ < 0) {
            return false;
        }
        udp_peer_.sin_family = AF_INET;
        udp_peer_.sin_addr.s_addr = net_be32(static_cast<uint32_t>(INADDR_LOOPBACK));
        udp_peer_.sin_port = net_be16(client_udp_port);
        if (!set_nonblocking(udp_tx_fd_)) {
            close_all();
            return false;
        }

        // TCP listener socket on 127.0.0.1:0
        tcp_listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
        if (tcp_listen_fd_ < 0) {
            close_all();
            return false;
        }
        int reuse = 1;
        (void)::setsockopt(tcp_listen_fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_addr.s_addr = net_be32(static_cast<uint32_t>(INADDR_LOOPBACK));
        addr.sin_port = 0;
        if (::bind(tcp_listen_fd_, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) != 0 ||
            ::listen(tcp_listen_fd_, 4) != 0) {
            close_all();
            return false;
        }
        socklen_t slen = sizeof(addr);
        if (::getsockname(tcp_listen_fd_, reinterpret_cast<sockaddr*>(&addr), &slen) != 0) {
            close_all();
            return false;
        }
        out_tcp_listen_port = net_be16(addr.sin_port);
        return true;
    }

    [[nodiscard]] bool accept_client() noexcept {
        tcp_client_fd_ = ::accept(tcp_listen_fd_, nullptr, nullptr);
        if (tcp_client_fd_ < 0) {
            return false;
        }
        int nodelay = 1;
        (void)::setsockopt(tcp_client_fd_, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));
        return set_nonblocking(tcp_client_fd_);
    }

    [[nodiscard]] bool send_md_udp(const uint8_t* data, std::size_t len) noexcept {
        if (udp_tx_fd_ < 0 || data == nullptr || len == 0) {
            return false;
        }
        const ssize_t n = ::sendto(udp_tx_fd_, data, len, 0,
                                   reinterpret_cast<const sockaddr*>(&udp_peer_),
                                   sizeof(udp_peer_));
        return n == static_cast<ssize_t>(len);
    }

    [[nodiscard]] bool send_exec_tcp(const uint8_t* data, std::size_t len) noexcept {
        if (tcp_client_fd_ < 0 || data == nullptr || len == 0) {
            return false;
        }
        std::size_t sent = 0;
        while (sent < len) {
            const ssize_t n = ::send(tcp_client_fd_, data + sent, len - sent, 0);
            if (n > 0) {
                sent += static_cast<std::size_t>(n);
            } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) {
                cpu_relax();
            } else {
                return false;
            }
        }
        return true;
    }

    [[nodiscard]] std::size_t poll_order_tcp(uint8_t* dst, std::size_t cap) noexcept {
        if (tcp_client_fd_ < 0 || dst == nullptr || cap == 0) {
            return 0;
        }
        const ssize_t n = ::recv(tcp_client_fd_, dst, cap, 0);
        return (n > 0) ? static_cast<std::size_t>(n) : 0;
    }

    void close_all() noexcept {
        if (tcp_client_fd_ >= 0) {
            ::close(tcp_client_fd_);
            tcp_client_fd_ = -1;
        }
        if (tcp_listen_fd_ >= 0) {
            ::close(tcp_listen_fd_);
            tcp_listen_fd_ = -1;
        }
        if (udp_tx_fd_ >= 0) {
            ::close(udp_tx_fd_);
            udp_tx_fd_ = -1;
        }
    }

private:
    int udp_tx_fd_{-1};
    int tcp_listen_fd_{-1};
    int tcp_client_fd_{-1};
    sockaddr_in udp_peer_{};
};

// Phase 4 hot-path tuning switches. Each one is a single-variable A/B experiment measured by
// bench_phase4 [4]; every combination is bit-identical (tests/test_phase4_microopt_equivalence).
//   kBatchPrefetch : two-pass datagram processing - frame the whole MoldUDP64 packet first and
//                    prefetch every referenced order's hash bucket, then decode + apply.
//   kBranchlessRisk: OrderStateMachine evaluates all pre-trade checks into a failure bit mask.
//   kOmsKeySoA     : OrderStateMachine probes a dense key array (hot/cold split).
//   kDecodeHints   : __builtin_expect on every decoder validation branch.
template <bool BatchPrefetch, bool BranchlessRisk, bool OmsKeySoA, bool DecodeHints>
struct HotPathTuning {
    static constexpr bool kBatchPrefetch = BatchPrefetch;
    static constexpr bool kBranchlessRisk = BranchlessRisk;
    static constexpr bool kOmsKeySoA = OmsKeySoA;
    static constexpr bool kDecodeHints = DecodeHints;
};

using BaselineTuning = HotPathTuning<false, false, false, false>;
// Production default = only the switches that passed the Phase 4 A/B promotion gate.
using DefaultTuning = BaselineTuning;

// End-to-End Single-Core Run-to-Completion Trading Pipeline:
//   MoldUDP64/ITCH Wire Buffer -> Zero-copy Decode -> O(1) L3OrderBook (Anti-Torn-Book EOP)
//   -> Static-Polymorphism StrategyConcept -> Inline Pre-trade Risk -> Out-of-Order OMS
//   -> Pre-built OUCH/SoupBinTCP Template Patch -> TransportConcept TX!
//
// Strictly ZERO heap allocations after construction (AllocationGuard verified).
struct PipelineConfig {
    uint32_t instrument_id{1};
    int64_t tick_size{1};
    uint8_t session_epoch{1};
    uint8_t strategy_id{1};
    uint8_t gateway_id{1};
    uint32_t firm_id{1};
    uint64_t account_id{1001};
    exec::OuchTif default_tif{exec::OuchTif::DAY};
    exec::StpMode stp_mode{exec::StpMode::CANCEL_NEWEST};
    exec::PreTradeRiskConfig risk{};
};

template <common::ClockConcept ClockT,
          strategy::StrategyConcept StrategyT,
          TransportConcept TransportT,
          std::size_t BookMaxOrders = 65536,
          std::size_t BookHashCap = 131072,
          typename TuningT = DefaultTuning>
class TradingPipeline {
public:
    using Tuning = TuningT;
    using OmsT = exec::OrderStateMachine<4096, 16384, TuningT::kBranchlessRisk, TuningT::kOmsKeySoA>;
    using BookT = md::L3OrderBook<BookMaxOrders, BookHashCap>;
    // Largest MoldUDP64 packet handled by the two-pass (prefetching) path.
    static constexpr std::size_t kMaxBatchMsgs = 64;

    TradingPipeline(ClockT& clock, StrategyT& strategy, TransportT& transport,
                    PipelineConfig cfg = {}) noexcept
        : clock_(clock),
          strategy_(strategy),
          transport_(transport),
          cfg_(cfg),
          id_gen_(cfg.session_epoch, cfg.strategy_id, cfg.gateway_id, 1),
          oms_(cfg.risk) {
        reset(cfg);
    }

    void reset(PipelineConfig cfg) noexcept {
        cfg_ = cfg;
        book_.clear(cfg_.instrument_id, cfg_.tick_size);
        oms_.reset(cfg_.risk);
        strategy_.reset();
        soup_parser_.reset();
        id_gen_ = exec::OrderIdGenerator(cfg_.session_epoch, cfg_.strategy_id, cfg_.gateway_id, 1);
        enter_template_.init(cfg_.instrument_id, cfg_.default_tif, exec::OuchOrderType::LIMIT,
                             cfg_.stp_mode, cfg_.strategy_id, cfg_.firm_id, cfg_.account_id);
        md_packets_processed_ = 0;
        itch_msgs_processed_ = 0;
        exec_reports_processed_ = 0;
        orders_sent_ = 0;
        risk_rejects_ = 0;
        dry_runs_ = 0;
        dry_run_sink_ = 0;
    }

    // Hot path: process one raw MoldUDP64/ITCH datagram buffer end-to-end (Tick-to-Trade).
    // Returns number of outbound order frames transmitted during this tick.
    [[nodiscard]] std::size_t on_md_datagram(const uint8_t* data, std::size_t len) noexcept {
        if constexpr (TuningT::kBatchPrefetch) {
            if (len >= md::kMoldUdp64HeaderSize && common::load_be16(data + 18) <= kMaxBatchMsgs) {
                return on_md_datagram_two_pass(data, len);
            }
        }
        const uint64_t now_ns = clock_.now_ns();
        std::size_t sent_this_tick = 0;
        bool eop_triggered = false;

        const auto res = md::MoldUdp64Decoder::decode_itch_packet<TuningT::kDecodeHints>(
            data, len, now_ns, /*src_id=*/1,
            [&](uint64_t /*seq*/, uint16_t flags, const md::ItchDecoded& msg) noexcept {
                apply_itch_to_book(msg);
                ++itch_msgs_processed_;
                if ((flags & protocol::FLAG_END_OF_PACKET) != 0 &&
                    (flags & protocol::FLAG_BATCH_CONT) == 0) {
                    eop_triggered = true;
                }
            });

        if (res.status == md::MoldDecodeStatus::OK) {
            ++md_packets_processed_;
            if (eop_triggered) {
                sent_this_tick = run_strategy_and_dispatch(now_ns);
            }
        }
        return sent_this_tick;
    }

    // ---------------------------------------------------------------------------------------
    // dry_run cache warming (Phase 4).
    //
    // Walks the complete hot path over a caller-supplied warm-up datagram - MoldUDP64/ITCH
    // decode -> read-only L3 book lookups -> top-of-book -> strategy decision (on a copy of the
    // strategy) -> pre-trade risk evaluation (const) -> OUCH template patch into a private sink -
    // but mutates no book / OMS / strategy / id-generator state and never touches the transport.
    // Calling it any number of times between real events leaves every output bit-identical.
    // Returns the number of decisions that would have been evaluated (0 is normal).
    // ---------------------------------------------------------------------------------------
    [[nodiscard]] std::size_t dry_run(const uint8_t* warm_datagram, std::size_t len) noexcept
        requires std::copy_constructible<StrategyT>
    {
        const uint64_t now_ns = clock_.now_ns();
        uint64_t sink = 0;
        (void)md::MoldUdp64Decoder::decode_itch_packet<TuningT::kDecodeHints>(
            warm_datagram, len, now_ns, /*src_id=*/1,
            [&](uint64_t /*seq*/, uint16_t /*flags*/, const md::ItchDecoded& msg) noexcept {
                sink += touch_book_readonly(msg);
            });
        const md::TopOfBook tob = book_.top_of_book();
        const int64_t ref_px = tob.mid_price_ticks();
        StrategyT shadow = strategy_;  // decisions computed on a copy: real strategy untouched
        strategy::DecisionBatch batch{};
        shadow.on_book_update(tob, oms_.net_position(), now_ns, batch);
        std::size_t evaluated = 0;
        for (std::size_t i = 0; i < batch.count; ++i) {
            const auto& dec = batch.items[i];
            if (dec.action == strategy::QuoteActionKind::NEW_ORDER) {
                sink += static_cast<uint64_t>(oms_.evaluate_new(cfg_.instrument_id, kDryRunClordId, dec.side,
                                                                dec.price_ticks,
                                                                static_cast<int64_t>(dec.qty), ref_px));
            } else {
                sink += oms_.find_order(dec.orig_clord_id) != nullptr ? 1U : 0U;
            }
            enter_template_.patch_to(dry_frame_.data(), kDryRunClordId, dec.side, dec.qty, dec.price_ticks);
            ++evaluated;
        }
        if (batch.count == 0) {
            // Still warm the risk gate and the egress template with a representative order.
            const int64_t px = tob.bid_price > 0 ? tob.bid_price : 1;
            sink += static_cast<uint64_t>(
                oms_.evaluate_new(cfg_.instrument_id, kDryRunClordId, protocol::Side::BUY, px, 1, ref_px));
            enter_template_.patch_to(dry_frame_.data(), kDryRunClordId, protocol::Side::BUY, 1, px);
        }
        sink += dry_frame_[exec::kSoupHeaderSize];
        dry_run_sink_ += sink;
        ++dry_runs_;
        return evaluated;
    }

    // Hot path: process raw SoupBinTCP/OUCH execution bytes from exchange.
    [[nodiscard]] std::size_t on_exec_wire_bytes(const uint8_t* data, std::size_t len) noexcept {
        std::size_t reports = 0;
        (void)soup_parser_.feed(
            data, len,
            [&](exec::SoupPacketType ptype, const uint8_t* payload, std::size_t plen) noexcept {
                if (ptype != exec::SoupPacketType::SEQUENCED_DATA) {
                    return;
                }
                exec::OuchOutboundDecoded rpt{};
                if (exec::OuchCodec::decode_outbound(payload, plen, rpt) ==
                    exec::OuchDecodeStatus::OK) {
                    ++exec_reports_processed_;
                    ++reports;
                    const bool applied = oms_.on_ouch_outbound(rpt);
                    if (!applied && rpt.type == exec::OuchOutboundType::REPLACED) {
                        const auto* prior = oms_.find_order(rpt.replaced.orig_client_order_id);
                        if (prior == nullptr || prior->state != exec::OrderState::REPLACED ||
                            prior->pending_replace_clord_id != rpt.replaced.new_client_order_id) {
                            return;  // mismatched reply: neither the OMS nor the strategy may switch ids
                        }
                        // A terminal report on the successor can overtake REPLACED. Tell the
                        // strategy about the id change without resurrecting the completed quote.
                        const auto* successor = oms_.find_order(rpt.replaced.new_client_order_id);
                        if (successor != nullptr && successor->is_terminal()) {
                            rpt.replaced.leaves_qty = 0;
                        }
                    }
                    strategy_.on_exec_report(rpt);
                }
            });
        return reports;
    }

    // Poll transport once for both Exec reports (priority!) and MD datagrams.
    // Optional ingress hook records the EXACT sequenced event order entering the trading core
    // (critical for bit-identical Live == Replay when multiplexing UDP MD + TCP Exec!).
    template <typename OnIngressFn>
    [[nodiscard]] std::size_t poll_once(OnIngressFn&& on_ingress) noexcept {
        std::size_t work = 0;
        const std::size_t ex_len = transport_.poll_exec(rx_buf_.data(), rx_buf_.size());
        if (ex_len > 0) {
            on_ingress(/*is_exec=*/true, clock_.now_ns(), rx_buf_.data(), ex_len);
            work += on_exec_wire_bytes(rx_buf_.data(), ex_len);
        }
        const std::size_t md_len = transport_.poll_md(rx_buf_.data(), rx_buf_.size());
        if (md_len > 0) {
            on_ingress(/*is_exec=*/false, clock_.now_ns(), rx_buf_.data(), md_len);
            (void)on_md_datagram(rx_buf_.data(), md_len);
            ++work;
        }
        return work;
    }

    [[nodiscard]] std::size_t poll_once() noexcept {
        return poll_once([](bool, uint64_t, const uint8_t*, std::size_t) noexcept {});
    }

    [[nodiscard]] const BookT& book() const noexcept { return book_; }
    [[nodiscard]] BookT& book() noexcept { return book_; }
    [[nodiscard]] const OmsT& oms() const noexcept { return oms_; }
    [[nodiscard]] OmsT& oms() noexcept { return oms_; }
    [[nodiscard]] uint64_t dry_runs() const noexcept { return dry_runs_; }
    [[nodiscard]] uint64_t dry_run_sink() const noexcept { return dry_run_sink_; }
    [[nodiscard]] const StrategyT& strategy() const noexcept { return strategy_; }
    [[nodiscard]] uint64_t md_packets_processed() const noexcept { return md_packets_processed_; }
    [[nodiscard]] uint64_t itch_msgs_processed() const noexcept { return itch_msgs_processed_; }
    [[nodiscard]] uint64_t exec_reports_processed() const noexcept {
        return exec_reports_processed_;
    }
    [[nodiscard]] uint64_t orders_sent() const noexcept { return orders_sent_; }
    [[nodiscard]] uint64_t risk_rejects() const noexcept { return risk_rejects_; }

private:
    // Dry-run clord id: never produced by OrderIdGenerator (epoch/strategy/gateway bits all set).
    static constexpr uint64_t kDryRunClordId = ~0ULL - 1ULL;

    struct RawMsg {
        const uint8_t* payload;
        uint64_t seq;
        uint16_t len;
        uint16_t flags;
    };

    // kBatchPrefetch path: identical observable behaviour to the single-pass path.
    [[nodiscard]] std::size_t on_md_datagram_two_pass(const uint8_t* data, std::size_t len) noexcept {
        const uint64_t now_ns = clock_.now_ns();
        std::size_t n = 0;
        // Pass 1: framing only; prefetch the hash bucket of every order the packet references.
        // Types A/E/X/D/U all carry their (orig) order ref at payload offset 11.
        const auto res = md::MoldUdp64Decoder::decode_packet<TuningT::kDecodeHints>(
            data, len, [&](uint64_t seq, uint16_t flags, const uint8_t* payload, uint16_t plen) noexcept {
                raw_[n] = RawMsg{payload, seq, plen, flags};
                ++n;
                const uint8_t t = payload[0];
                if (plen >= 19U && (t == 'A' || t == 'E' || t == 'X' || t == 'D' || t == 'U')) {
                    book_.prefetch_order(common::load_be64(payload + 11));
                }
            });
        if (res.status != md::MoldDecodeStatus::OK) {
            return 0;  // framing failure: no message was ever dispatched (same as single pass)
        }
        // Pass 2: decode + apply in order.
        bool eop_triggered = false;
        bool any_bad = false;
        for (std::size_t i = 0; i < n; ++i) {
            const RawMsg& r = raw_[i];
            md::ItchDecoded msg{};
            const auto st = md::ItchDecoder::decode<TuningT::kDecodeHints>(r.payload, r.len, msg, r.seq,
                                                                           now_ns, 1, r.flags);
            if (st != md::ItchDecodeStatus::OK) {
                any_bad = true;
                continue;
            }
            apply_itch_to_book(msg);
            ++itch_msgs_processed_;
            if ((r.flags & protocol::FLAG_END_OF_PACKET) != 0 && (r.flags & protocol::FLAG_BATCH_CONT) == 0) {
                eop_triggered = true;
            }
        }
        if (any_bad) {
            return 0;
        }
        ++md_packets_processed_;
        return eop_triggered ? run_strategy_and_dispatch(now_ns) : 0;
    }

    [[nodiscard]] uint64_t touch_book_readonly(const md::ItchDecoded& msg) const noexcept {
        uint64_t ref = 0;
        switch (msg.type) {
            case md::ItchMsgType::ADD_ORDER:
                ref = msg.add_order.order_ref;
                break;
            case md::ItchMsgType::ORDER_EXECUTED:
                ref = msg.order_executed.order_ref;
                break;
            case md::ItchMsgType::ORDER_CANCEL:
                ref = msg.order_cancel.order_ref;
                break;
            case md::ItchMsgType::ORDER_DELETE:
                ref = msg.order_delete.order_ref;
                break;
            case md::ItchMsgType::ORDER_REPLACE:
                ref = msg.order_replace.orig_order_ref;
                break;
            default:
                return 0;
        }
        const auto* node = book_.find_order(ref);
        return node != nullptr ? 1U : 0U;
    }

    void apply_itch_to_book(const md::ItchDecoded& msg) noexcept {
        switch (msg.type) {
            case md::ItchMsgType::ADD_ORDER:
                (void)book_.add_order(msg.add_order.order_ref, msg.add_order.side,
                                      msg.add_order.price_ticks,
                                      static_cast<int64_t>(msg.add_order.shares));
                break;
            case md::ItchMsgType::ORDER_EXECUTED:
                (void)book_.execute_order(msg.order_executed.order_ref,
                                          static_cast<int64_t>(msg.order_executed.executed_shares));
                break;
            case md::ItchMsgType::ORDER_CANCEL:
                (void)book_.reduce_order(msg.order_cancel.order_ref,
                                         static_cast<int64_t>(msg.order_cancel.canceled_shares));
                break;
            case md::ItchMsgType::ORDER_DELETE:
                (void)book_.delete_order(msg.order_delete.order_ref);
                break;
            case md::ItchMsgType::ORDER_REPLACE:
                (void)book_.replace_order(msg.order_replace.orig_order_ref,
                                          msg.order_replace.new_order_ref,
                                          msg.order_replace.price_ticks,
                                          static_cast<int64_t>(msg.order_replace.shares));
                break;
            case md::ItchMsgType::NON_BOOK_TRADE:
                book_.record_non_book_trade(msg.non_book_trade.price_ticks,
                                            static_cast<int64_t>(msg.non_book_trade.shares));
                break;
            case md::ItchMsgType::BOOK5_SNAPSHOT:
            case md::ItchMsgType::SYSTEM_EVENT:
                break;
        }
    }

    [[nodiscard]] std::size_t run_strategy_and_dispatch(uint64_t now_ns) noexcept {
        const md::TopOfBook tob = book_.top_of_book();
        strategy::DecisionBatch batch{};
        strategy_.on_book_update(tob, oms_.net_position(), now_ns, batch);
        return dispatch_decisions(batch, tob.mid_price_ticks());
    }

    void notify_decision_rejected(const strategy::StrategyDecision& dec, protocol::RejectReason why) noexcept {
        if constexpr (strategy::HasDecisionRejectHook<StrategyT>) {
            strategy_.on_decision_rejected(dec, why);
        }
    }

    // Risk / OMS gate + wire encode for one batch of decisions (from on_book_update or from
    // submit_decisions). Returns the number of frames written to the transport.
    [[nodiscard]] std::size_t dispatch_decisions(const strategy::DecisionBatch& batch, int64_t ref_px) noexcept {
        std::size_t sent = 0;
        for (std::size_t i = 0; i < batch.count; ++i) {
            const auto& dec = batch.items[i];
            const bool tif_override = dec.tif != strategy::kDefaultTif;
            const exec::OuchTif tif = tif_override ? dec.tif : cfg_.default_tif;
            if (dec.action == strategy::QuoteActionKind::NEW_ORDER) {
                const uint64_t clord_id = id_gen_.next();
                const auto rej = oms_.submit_new(clord_id, cfg_.instrument_id, dec.side,
                                                 dec.price_ticks, static_cast<int64_t>(dec.qty),
                                                 ref_px);
                if (rej != protocol::RejectReason::NONE) {
                    ++risk_rejects_;
                    notify_decision_rejected(dec, rej);
                    continue;
                }
                // Ultra-fast Pre-built OUCH/SoupBinTCP Template Patch!
                if (tif_override) {
                    enter_template_.set_tif(tif);
                }
                const uint8_t* frame =
                    enter_template_.patch(clord_id, dec.side, dec.qty, dec.price_ticks);
                const bool ok = transport_.send_order_wire(frame, exec::OuchEnterOrderTemplate::size());
                if (tif_override) {
                    enter_template_.set_tif(cfg_.default_tif);
                }
                if (ok) {
                    strategy_.on_order_submitted(dec.side, clord_id, dec.price_ticks, dec.qty);
                    ++orders_sent_;
                    ++sent;
                }
            } else if (dec.action == strategy::QuoteActionKind::REPLACE_ORDER) {
                const uint64_t new_clord = id_gen_.next();
                const auto rej = oms_.request_replace(dec.orig_clord_id, new_clord, dec.price_ticks,
                                                      static_cast<int64_t>(dec.qty), ref_px);
                if (rej == protocol::RejectReason::THROTTLED) {
                    notify_decision_rejected(dec, rej);
                    continue;  // a change is still in flight: re-decided on a later tick (new id)
                }
                if (rej != protocol::RejectReason::NONE) {
                    ++risk_rejects_;
                    notify_decision_rejected(dec, rej);
                    continue;
                }
                exec::OuchReplaceOrder rep{
                    .orig_client_order_id = dec.orig_clord_id,
                    .new_client_order_id = new_clord,
                    .qty = dec.qty,
                    .price_ticks = dec.price_ticks,
                    .tif = tif,
                    .instrument_id = cfg_.instrument_id,
                };
                uint8_t payload[exec::kOuchReplaceOrderSize];
                const std::size_t plen =
                    exec::OuchCodec::encode_replace(rep, payload, sizeof(payload));
                uint8_t frame[exec::kSoupHeaderSize + exec::kOuchReplaceOrderSize];
                const std::size_t flen =
                    exec::OuchCodec::frame_inbound(payload, plen, frame, sizeof(frame));
                if (transport_.send_order_wire(frame, flen)) {
                    ++orders_sent_;
                    ++sent;
                }
            } else if (dec.action == strategy::QuoteActionKind::CANCEL_ORDER) {
                const auto rej = oms_.request_cancel(dec.orig_clord_id);
                if (rej == protocol::RejectReason::THROTTLED) {
                    notify_decision_rejected(dec, rej);
                    continue;  // a change is still in flight: re-decided on a later tick
                }
                if (rej != protocol::RejectReason::NONE) {
                    ++risk_rejects_;
                    notify_decision_rejected(dec, rej);
                    continue;
                }
                exec::OuchCancelOrder cxl{
                    .orig_client_order_id = dec.orig_clord_id,
                    .qty = 0,
                    .instrument_id = cfg_.instrument_id,
                };
                uint8_t payload[exec::kOuchCancelOrderSize];
                const std::size_t plen =
                    exec::OuchCodec::encode_cancel(cxl, payload, sizeof(payload));
                uint8_t frame[exec::kSoupHeaderSize + exec::kOuchCancelOrderSize];
                const std::size_t flen =
                    exec::OuchCodec::frame_inbound(payload, plen, frame, sizeof(frame));
                if (transport_.send_order_wire(frame, flen)) {
                    ++orders_sent_;
                    ++sent;
                }
            }
        }
        return sent;
    }

    ClockT& clock_;
    StrategyT& strategy_;
    TransportT& transport_;
    PipelineConfig cfg_{};
    exec::OrderIdGenerator id_gen_{};
    BookT book_{};
    OmsT oms_{};
    exec::SoupBinTcpStreamParser<65536> soup_parser_{};
    exec::OuchEnterOrderTemplate enter_template_{};
    std::array<uint8_t, 2048> rx_buf_{};
    std::array<RawMsg, kMaxBatchMsgs> raw_{};
    std::array<uint8_t, exec::OuchEnterOrderTemplate::kFramedSize> dry_frame_{};

    uint64_t md_packets_processed_{0};
    uint64_t itch_msgs_processed_{0};
    uint64_t exec_reports_processed_{0};
    uint64_t orders_sent_{0};
    uint64_t risk_rejects_{0};
    uint64_t dry_runs_{0};
    uint64_t dry_run_sink_{0};
};

}  // namespace llts::core
