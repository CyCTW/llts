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
#include <optional>
#include <tuple>
#include <type_traits>

#include "llts/common/clock.hpp"
#include "llts/common/platform.hpp"
#include "llts/common/sha256.hpp"
#include "llts/exec/order_id_codec.hpp"
#include "llts/core/trading_core.hpp"
#include "llts/exec/ouch_codec.hpp"
#include "llts/exec/soupbintcp_codec.hpp"
#include "llts/md/itch_codec.hpp"
#include "llts/md/l3_order_book.hpp"
#include "llts/md/moldudp64_codec.hpp"
#include "llts/exec/venue_adapters.hpp"
#include "llts/risk/inline_pretrade_risk.hpp"
#include "llts/strategy/market_maker_mvp.hpp"
#include "llts/strategy/strategy_group.hpp"
#include "llts/strategy/strategy_host.hpp"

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
//   kBranchlessRisk: the core's RiskEngine::check_order evaluates all checks into a failure mask.
//   kOmsKeySoA     : no effect since Group C (the pipeline runs TradingCore, whose order index
//                    is always a dense key array); kept so existing tuning tuples compile.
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

// ---------------------------------------------------------------------------------------------
// Stage channels (Group C, ARC-01/02).
//
// The trading path is four stages - feed (decode + L3 book), strategy (StrategyHost /
// GroupHost), core (TradingCore: risk, STP, OMS ledger, SOR) and egress (venue adapter) - joined
// by channels. A channel is anything with `bool push(const T&)`: in llts_node the SHM SPSC rings
// (intent / fill rings), in TradingPipeline the FifoChannel below, drained run-to-completion
// after every input (no re-entrancy: a stage never calls the next one directly).
// ---------------------------------------------------------------------------------------------
template <typename C, typename T>
concept ChannelConcept = requires(C& c, const T& v) {
    { c.push(v) } -> std::same_as<bool>;
};

template <typename T, std::size_t Cap>
class FifoChannel {
    static_assert(is_power_of_two(Cap));

public:
    [[nodiscard]] bool push(const T& v) noexcept {
        if (tail_ - head_ >= Cap) {
            ++dropped_;
            return false;
        }
        buf_[tail_++ & (Cap - 1U)] = v;
        return true;
    }
    [[nodiscard]] bool pop(T& out) noexcept {
        if (head_ == tail_) {
            return false;
        }
        out = buf_[head_++ & (Cap - 1U)];
        return true;
    }
    [[nodiscard]] bool empty() const noexcept { return head_ == tail_; }
    [[nodiscard]] std::size_t size() const noexcept { return tail_ - head_; }
    [[nodiscard]] uint64_t dropped() const noexcept { return dropped_; }
    void clear() noexcept {
        head_ = tail_ = 0;
        dropped_ = 0;
    }

private:
    std::array<T, Cap> buf_{};
    std::size_t head_{0};
    std::size_t tail_{0};
    uint64_t dropped_{0};
};

static_assert(ChannelConcept<FifoChannel<protocol::OrderIntent, 2>, protocol::OrderIntent>);

// Pre-trade risk (R2-3, Group C): PipelineConfig::risk is the unified risk::RiskLimits, enforced
// by TradingCore - the same class, engine, checks and priority as the llts_node core - for the
// strategy id PipelineConfig::strategy_id (a StrategyGroup's member i runs as strategy_id + i,
// each with these limits). Loss limit, message rate and self-trade prevention default OFF.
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
    risk::RiskLimits risk{};
    int64_t market_protection_ticks{0};  // StrategyHost: MARKET -> protected IOC limit
    bool atomic_replace{false};          // RSK-10 replace reserve (false = worst case)
    strategy::WatchdogConfig watchdog{}; // StrategyGroup per-callback budget (0 = off)
};

// Read-only ledger view over TradingCore for the strategies the pipeline hosts (what the old
// pipeline OMS answered; `oms()` keeps the name so callers read the same numbers).
template <typename CoreT>
class PipelineLedger {
public:
    void bind(const CoreT* core, uint32_t inst, uint16_t sid0, uint16_t members, const uint64_t* late) noexcept {
        core_ = core;
        inst_ = inst;
        sid0_ = sid0;
        n_ = members;
        late_ = late;
    }
    [[nodiscard]] int64_t net_position() const noexcept {
        return sum([&](uint16_t s) noexcept { return core_->eng.strategy_position(s, inst_); });
    }
    [[nodiscard]] int64_t cash_ticks() const noexcept {
        return sum([&](uint16_t s) noexcept { return core_->eng.strategy_cash(s, inst_); });
    }
    [[nodiscard]] int64_t pending_buy_qty() const noexcept {
        return sum([&](uint16_t s) noexcept { return core_->eng.strategy_pending_buy(s, inst_); });
    }
    [[nodiscard]] int64_t pending_sell_qty() const noexcept {
        return sum([&](uint16_t s) noexcept { return core_->eng.strategy_pending_sell(s, inst_); });
    }
    [[nodiscard]] int64_t mark_to_market_pnl_ticks(int64_t mark_price_ticks) const noexcept {
        return cash_ticks() + net_position() * mark_price_ticks;
    }
    [[nodiscard]] uint64_t active_order_count() const noexcept {
        return static_cast<uint64_t>(sum([&](uint16_t s) noexcept { return int64_t{core_->eng.open_orders(s)}; }));
    }
    // NEW and REPLACE intents the core accepted and sent.
    [[nodiscard]] uint64_t total_orders_submitted() const noexcept { return stat(&StrategyStats::accepted); }
    [[nodiscard]] uint64_t total_orders_rejected() const noexcept { return stat(&StrategyStats::rejected); }
    [[nodiscard]] uint64_t total_fills() const noexcept { return stat(&StrategyStats::fills); }
    [[nodiscard]] uint64_t changes_deferred() const noexcept { return stat(&StrategyStats::rejected_change); }
    [[nodiscard]] uint64_t replaces() const noexcept { return stat(&StrategyStats::replaced); }
    [[nodiscard]] uint64_t replaces_requested() const noexcept { return stat(&StrategyStats::replaces); }
    [[nodiscard]] uint64_t duplicate_execs() const noexcept { return core_->eng.duplicate_execs(); }
    // Reports for client order ids the core does not know (the old OMS's unattributed reports).
    [[nodiscard]] uint64_t unattributed_reports() const noexcept { return core_->eng.unknown_reports(); }
    [[nodiscard]] uint64_t late_change_rejects() const noexcept { return late_ != nullptr ? *late_ : 0; }
    [[nodiscard]] const CoreOrder* find_order(uint64_t clord) const noexcept { return core_->eng.order(clord); }
    [[nodiscard]] const risk::RiskLimits& config() const noexcept { return core_->eng.strategy_limits(sid0_); }
    [[nodiscard]] bool kill_flag() const noexcept { return core_->eng.strategy_killed(sid0_); }
    [[nodiscard]] bool trading_armed() const noexcept { return core_->eng.trading_armed(); }

private:
    template <typename Fn>
    [[nodiscard]] int64_t sum(Fn&& fn) const noexcept {
        int64_t t = 0;
        for (uint16_t i = 0; i < n_; ++i) {
            t += fn(static_cast<uint16_t>(sid0_ + i));
        }
        return t;
    }
    [[nodiscard]] uint64_t stat(uint64_t StrategyStats::* m) const noexcept {
        uint64_t t = 0;
        for (uint16_t i = 0; i < n_; ++i) {
            t += core_->eng.stats(static_cast<uint16_t>(sid0_ + i)).*m;
        }
        return t;
    }

    const CoreT* core_{nullptr};
    uint32_t inst_{1};
    uint16_t sid0_{0};
    uint16_t n_{1};
    const uint64_t* late_{nullptr};
};

namespace detail {
template <typename S, bool Group>
struct HostFor {
    using type = strategy::StrategyHost<S>;
};
template <typename S>
struct HostFor<S, true> {
    using type = strategy::GroupHost<S>;
};
}  // namespace detail

// End-to-end single-core run-to-completion trading pipeline, composed of the llts_node stages
// (Group C: one trading core for backtest and live):
//
//   MoldUDP64/ITCH ─► feed stage (zero-copy decode, L3OrderBook, end-of-packet depth)
//     ─► StrategyHost / GroupHost (strategy stage) ─OrderIntent─► [intent channel]
//     ─► TradingCore (risk, STP, OMS ledger, SOR) ─► OuchVenueAdapter ─► TransportConcept TX
//   SoupBinTCP/OUCH RX ─► OuchVenueAdapter ─ExecutionReport─► TradingCore ─► [report channel]
//     ─► StrategyHost::on_report ─► strategy
//
// The stage classes are the ones llts_node runs (StrategyHost in the strategy process,
// TradingCore in the core process, OuchVenueAdapter in ord-gw); only the SHM rings are replaced
// by FifoChannels. Consequences (documented in website core-modules / backtest docs): core
// refusals reach the strategy asynchronously as OuchRejected; MARKET orders become protected
// IOC limits; REPLACE is a native replace.
//
// Zero heap allocations after construction.
template <common::ClockConcept ClockT,
          typename StrategyT,
          TransportConcept TransportT,
          std::size_t BookMaxOrders = 65536,
          std::size_t BookHashCap = 131072,
          typename TuningT = DefaultTuning>
class TradingPipeline {
public:
    using Tuning = TuningT;
    using CoreT = TradingCore<PipelineCoreTraits<TuningT::kBranchlessRisk>>;
    using BookT = md::L3OrderBook<BookMaxOrders, BookHashCap>;
    using LedgerT = PipelineLedger<CoreT>;
    static constexpr bool kGroup = strategy::is_strategy_group_v<StrategyT>;
    static constexpr std::size_t kMembers = [] {
        if constexpr (kGroup) {
            return StrategyT::kSize;
        } else {
            return std::size_t{1};
        }
    }();
    using HostT = typename detail::HostFor<StrategyT, kGroup>::type;
    // Largest MoldUDP64 packet handled by the two-pass (prefetching) path.
    static constexpr std::size_t kMaxBatchMsgs = 64;
    static constexpr std::size_t kChannelCap = 4096;

    TradingPipeline(ClockT& clock, StrategyT& strategy, TransportT& transport, PipelineConfig cfg = {}) noexcept
        : clock_(clock), strategy_(strategy), transport_(transport), cfg_(cfg), core_(core_config(cfg)) {
        adapter_.set_transport(this, &TradingPipeline::wire_tx);
        reset(cfg);
    }

    TradingPipeline(const TradingPipeline&) = delete;
    TradingPipeline& operator=(const TradingPipeline&) = delete;

    void reset(PipelineConfig cfg) noexcept {
        cfg_ = cfg;
        book_.clear(cfg_.instrument_id, cfg_.tick_size);
        strategy_.reset();
        core_.reset(core_config(cfg_));
        core_.eng.set_trading_armed(cfg_.risk.trading_armed);  // RSK-07: LOCKED unless the config arms it
        adapter_.on_connect();
        adapter_.set_order_defaults(cfg_.firm_id, cfg_.account_id, cfg_.stp_mode);
        intents_.clear();
        reports_.clear();
        emplace_host();
        ledger_.bind(&core_, cfg_.instrument_id, cfg_.strategy_id, static_cast<uint16_t>(kMembers),
                     &late_change_rejects_);
        md_seq_ = 0;
        now_ = 0;
        md_packets_processed_ = 0;
        itch_msgs_processed_ = 0;
        exec_reports_processed_ = 0;
        orders_sent_ = 0;
        send_failures_ = 0;
        dry_runs_ = 0;
        dry_run_sink_ = 0;
        mass_cancels_ = 0;
        mass_cancel_frames_ = 0;
        late_change_rejects_ = 0;
        locked_refusals_ = 0;
        incomplete_book_packets_ = 0;
        incomplete_book_refusals_ = 0;
        in_mass_cancel_ = false;
    }

    // ---------------------------------------------------------------------------------------
    // Operational entry points (control plane / backtest harness / multi-leg coordinators).
    // ---------------------------------------------------------------------------------------

    // Run one batch of decisions of (group member) I now, without waiting for market data
    // (timers, cross-leg hedges, operator actions). Same strategy host, core and wire path as
    // market-driven decisions. Returns frames sent.
    template <std::size_t I = 0>
    [[nodiscard]] std::size_t submit_decisions(const strategy::DecisionBatch& batch) noexcept {
        now_ = clock_.now_ns();
        if constexpr (kGroup) {
            (void)host_->template submit<I>(batch, now_, intents_);
        } else {
            static_assert(I == 0);
            (void)host_->submit(batch, now_, intents_);
        }
        return pump();
    }

    // Cancel every open order of the hosted strategies (orders with a replace in flight are
    // canceled as soon as it resolves - the core defers them). Returns cancel frames sent now.
    std::size_t cancel_all_open() noexcept {
        ++mass_cancels_;
        now_ = clock_.now_ns();
        const uint64_t before = orders_sent_;
        if (can_send()) {
            in_mass_cancel_ = true;
            auto sink = core_sink();
            for (uint16_t i = 0; i < kMembers; ++i) {
                (void)core_.eng.cancel_strategy(sid(i), core_.dispatcher(sink));
            }
            in_mass_cancel_ = false;
        }
        const std::size_t sent = static_cast<std::size_t>(orders_sent_ - before);
        mass_cancel_frames_ += sent;
        (void)pump();
        return sent;
    }

    // Kill switch: every later NEW / REPLACE is refused with KILL_SWITCH (cancels still pass);
    // by default also mass-cancels. Clear with clear_kill_switch().
    std::size_t trip_kill_switch(bool mass_cancel = true) noexcept {
        auto sink = core_sink();
        for (uint16_t i = 0; i < kMembers; ++i) {
            (void)core_.eng.kill_strategy(sid(i), false, core_.dispatcher(sink));
        }
        if constexpr (HostT::kQueue) {
            host_->purge_queue(strategy::OrderCause::KILLED, clock_.now_ns());
        }
        return mass_cancel ? cancel_all_open() : 0;
    }

    // Re-arm after an operator review (kill switch or loss limit kill).
    void clear_kill_switch() noexcept {
        for (uint16_t i = 0; i < kMembers; ++i) {
            core_.eng.clear_strategy_kill(sid(i));
            core_.eng.set_strategy_state(sid(i), StrategyState::ACTIVE);
        }
    }

    // Global trading gate (control plane ARM / DISARM): a disarmed core refuses NEW / REPLACE
    // with TRADING_LOCKED; cancels still pass.
    void set_trading_armed(bool armed) noexcept {
        core_.eng.set_trading_armed(armed);
        if constexpr (HostT::kQueue) {
            if (!armed) {
                host_->purge_queue(strategy::OrderCause::TRADING_LOCKED, clock_.now_ns());
            }
        }
    }

    // Time-driven work of the strategy stage (held-back actions, strategy/order_queue.hpp): the
    // harness calls on_wakeup() at next_wakeup_ns(). UINT64_MAX = nothing, always so for strategies
    // without a queue. Returns frames sent.
    [[nodiscard]] uint64_t next_wakeup_ns() const noexcept { return host_->next_wakeup_ns(); }
    std::size_t on_wakeup() noexcept {
        now_ = clock_.now_ns();
        return pump();
    }

    // Live update of the pre-trade limits (RCU hot-reload) without clearing orders or positions.
    // An active kill flag is kept until clear_kill_switch().
    void update_risk_config(const risk::RiskLimits& next) noexcept {
        cfg_.risk = next;
        for (uint16_t i = 0; i < kMembers; ++i) {
            core_.eng.update_strategy_limits(sid(i), next);
        }
        host_->set_rate_limit(next.max_msgs_per_sec, next.burst);
    }

    // Harnesses that edit book() directly: publish the current book to the core (collar
    // reference, loss-limit mark, SOR quote) and to the strategy host (MARKET protection depth)
    // exactly as an end-of-packet would, without calling the strategy.
    void refresh_quote() noexcept {
        now_ = clock_.now_ns();
        ++md_seq_;
        const auto snap = book_.to_book5_snapshot(
            md_seq_, now_, 0,
            static_cast<uint16_t>(protocol::FLAG_END_OF_PACKET | (book_.incomplete() ? protocol::FLAG_STALE : 0U)));
        auto sink = core_sink();
        core_.quote(snap, now_, sink);
        host_->observe(snap);
        (void)pump();
    }

    // Request a cancel of one order through the core (harness / operator). NONE = sent or
    // deferred behind an in-flight replace; otherwise the core's refusal.
    protocol::RejectReason request_cancel(uint64_t clord) noexcept {
        now_ = clock_.now_ns();
        if (!can_send()) {
            return protocol::RejectReason::TRADING_LOCKED;
        }
        const CoreOrder* o = core_.eng.order(clord);
        if (o == nullptr) {
            return protocol::RejectReason::UNKNOWN_ORDER;
        }
        auto sink = core_sink();
        const auto rej = core_.eng.request_cancel(clord, o->strategy, core_.dispatcher(sink));
        (void)pump();
        return rej;
    }

    [[nodiscard]] bool kill_switch_tripped() const noexcept { return core_.eng.strategy_killed(sid(0)); }
    [[nodiscard]] uint64_t guard_kill_trips() const noexcept { return stat(&StrategyStats::loss_kills); }
    [[nodiscard]] uint64_t rate_throttled() const noexcept { return stat(&StrategyStats::rejected_throttle); }
    [[nodiscard]] uint64_t stp_rejects() const noexcept { return stat(&StrategyStats::rejected_stp); }
    [[nodiscard]] uint64_t mass_cancels() const noexcept { return mass_cancels_; }
    [[nodiscard]] uint64_t mass_cancel_frames() const noexcept { return mass_cancel_frames_; }
    // Cancels the core holds back until an in-flight replace resolves.
    [[nodiscard]] std::size_t deferred_cancels() const noexcept {
        std::size_t n = 0;
        core_.eng.for_each_live([&](const CoreOrder& o) noexcept { n += o.cancel_after_change ? 1U : 0U; });
        return n;
    }
    [[nodiscard]] uint64_t deferred_overflow() const noexcept { return 0; }

    // Hot path: process one raw MoldUDP64/ITCH datagram buffer end-to-end (tick-to-trade).
    // Returns number of outbound order frames transmitted during this tick.
    [[nodiscard]] std::size_t on_md_datagram(const uint8_t* data, std::size_t len) noexcept {
        if constexpr (TuningT::kBatchPrefetch) {
            if (len >= md::kMoldUdp64HeaderSize && common::load_be16(data + 18) <= kMaxBatchMsgs) {
                return on_md_datagram_two_pass(data, len);
            }
        }
        const uint64_t now_ns = clock_.now_ns();
        bool eop_triggered = false;
        const auto res = md::MoldUdp64Decoder::decode_itch_packet<TuningT::kDecodeHints>(
            data, len, now_ns, /*src_id=*/1, [&](uint64_t /*seq*/, uint16_t flags, const md::ItchDecoded& msg) noexcept {
                apply_itch_to_book(msg);
                ++itch_msgs_processed_;
                if ((flags & protocol::FLAG_END_OF_PACKET) != 0 && (flags & protocol::FLAG_BATCH_CONT) == 0) {
                    eop_triggered = true;
                }
            });
        if (res.status != md::MoldDecodeStatus::OK) {
            return 0;
        }
        ++md_packets_processed_;
        return eop_triggered ? run_strategy(now_ns) : 0;
    }

    // ---------------------------------------------------------------------------------------
    // dry_run cache warming (Phase 4).
    //
    // Walks the hot path over a caller-supplied warm-up datagram - MoldUDP64/ITCH decode ->
    // read-only L3 book lookups -> depth -> strategy decision (on a copy of the strategy) ->
    // const pre-trade risk preview in the core -> OUCH ENTER encode into a private buffer - but
    // mutates no book / core / host / strategy state and never touches the transport. Returns
    // the number of decisions that would have been evaluated (0 is normal).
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
        const auto depth = book_.template top_depth<5>();
        StrategyT shadow = strategy_;  // decisions computed on a copy: real strategy untouched
        strategy::DecisionBatch batch{};
        decide(shadow, depth, host_->net_position(), now_ns, batch);
        std::size_t evaluated = 0;
        for (std::size_t i = 0; i < batch.count; ++i) {
            const auto& dec = batch.items[i];
            const int64_t px = dec.price_ticks > 0 ? dec.price_ticks : depth.tob.mid_price_ticks();
            if (dec.action == strategy::QuoteActionKind::NEW_ORDER) {
                sink += static_cast<uint64_t>(core_.eng.preview_new(preview_intent(dec.side, px, dec.qty), now_ns));
            } else {
                sink += core_.eng.order(dec.orig_clord_id) != nullptr ? 1U : 0U;
            }
            sink += encode_dry(dec.side, px, dec.qty);
            ++evaluated;
        }
        if (batch.count == 0) {
            // Still warm the risk gate and the egress encoder with a representative order.
            const int64_t px = depth.tob.bid_price > 0 ? depth.tob.bid_price : 1;
            sink += static_cast<uint64_t>(core_.eng.preview_new(preview_intent(protocol::Side::BUY, px, 1), now_ns));
            sink += encode_dry(protocol::Side::BUY, px, 1);
        }
        dry_run_sink_ += sink;
        ++dry_runs_;
        return evaluated;
    }

    // Hot path: raw SoupBinTCP/OUCH execution bytes from the exchange. Returns reports decoded.
    [[nodiscard]] std::size_t on_exec_wire_bytes(const uint8_t* data, std::size_t len) noexcept {
        now_ = clock_.now_ns();
        std::size_t reports = 0;
        adapter_.on_bytes(data, len, now_, [&](const protocol::ExecutionReport& r) noexcept {
            ++reports;
            ingest(r);
        });
        (void)pump();
        return reports;
    }

    // One already-decoded venue report (benchmarks / harnesses that bypass the wire): same
    // adapter translation, core and strategy stages as on_exec_wire_bytes.
    void on_venue_report(const exec::OuchOutboundDecoded& d) noexcept {
        now_ = clock_.now_ns();
        protocol::ExecutionReport r{};
        if (adapter_.translate(d, now_, r)) {
            ingest(r);
        }
        (void)pump();
    }

    // Poll transport once for both exec reports (priority) and MD datagrams. The optional
    // ingress hook records the exact sequenced event order entering the core (Live == Replay).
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
    [[nodiscard]] const LedgerT& oms() const noexcept { return ledger_; }
    [[nodiscard]] const CoreT& core() const noexcept { return core_; }
    [[nodiscard]] CoreT& core() noexcept { return core_; }
    [[nodiscard]] const HostT& host() const noexcept { return *host_; }
    [[nodiscard]] HostT& host() noexcept { return *host_; }
    [[nodiscard]] uint64_t dry_runs() const noexcept { return dry_runs_; }
    [[nodiscard]] uint64_t dry_run_sink() const noexcept { return dry_run_sink_; }
    [[nodiscard]] const StrategyT& strategy() const noexcept { return strategy_; }
    [[nodiscard]] uint64_t md_packets_processed() const noexcept { return md_packets_processed_; }
    [[nodiscard]] uint64_t itch_msgs_processed() const noexcept { return itch_msgs_processed_; }
    [[nodiscard]] uint64_t exec_reports_processed() const noexcept { return exec_reports_processed_; }
    [[nodiscard]] uint64_t orders_sent() const noexcept { return orders_sent_; }
    [[nodiscard]] uint64_t send_failures() const noexcept { return send_failures_; }
    // Intents refused before the core because the transport could not send (TRADING_LOCKED).
    [[nodiscard]] uint64_t locked_refusals() const noexcept { return locked_refusals_; }
    // Packets not shown to the strategy, and NEW / REPLACE refused, because the book misses an order.
    [[nodiscard]] uint64_t incomplete_book_packets() const noexcept { return incomplete_book_packets_; }
    [[nodiscard]] uint64_t incomplete_book_refusals() const noexcept { return incomplete_book_refusals_; }
    // Core refusals of the hosted strategies other than rate throttling and change-in-flight.
    [[nodiscard]] uint64_t risk_rejects() const noexcept {
        return stat(&StrategyStats::rejected) - stat(&StrategyStats::rejected_throttle) -
               stat(&StrategyStats::rejected_change);
    }
    [[nodiscard]] uint64_t channel_drops() const noexcept { return intents_.dropped() + reports_.dropped(); }
    [[nodiscard]] uint8_t member_strategy_id(std::size_t i) const noexcept { return sid(static_cast<uint16_t>(i)); }

private:
    struct RawMsg {
        const uint8_t* payload;
        uint64_t seq;
        uint16_t len;
        uint16_t flags;
    };

    // TradingCore sink: orders to the egress stage, reports to the strategy stage's channel.
    struct CoreSink {
        TradingPipeline* p;
        bool order(const protocol::OrderIntent& o, bool /*opening*/) { return p->egress(o); }
        void notify(const protocol::ExecutionReport& r, int32_t /*owner*/) { (void)p->reports_.push(r); }
        template <class T>
        void record(CoreRecordKind, const T&) {}
    };

    [[nodiscard]] CoreSink core_sink() noexcept { return CoreSink{this}; }

    [[nodiscard]] static TradingCoreConfig core_config(const PipelineConfig& c) noexcept {
        TradingCoreConfig k{};
        k.instrument_id = c.instrument_id;
        k.strategy_slots = static_cast<uint16_t>(c.strategy_id + kMembers);
        k.strategy_limits = c.risk;
        k.account = risk::AccountLimits{.max_long_pos = INT64_MAX / 4, .max_short_pos = INT64_MAX / 4};
        k.stp_policy = StpPolicy::REJECT_INCOMING;
        k.tier1 = false;
        k.venues = 1;
        k.atomic_replace = c.atomic_replace;
        k.ack_timeout_ns = 0;  // the in-process venue always answers; no UNKNOWN in backtests
        return k;
    }

    [[nodiscard]] uint8_t sid(uint16_t i) const noexcept { return static_cast<uint8_t>(cfg_.strategy_id + i); }

    [[nodiscard]] uint64_t stat(uint64_t StrategyStats::* m) const noexcept {
        uint64_t t = 0;
        for (uint16_t i = 0; i < kMembers; ++i) {
            t += core_.eng.stats(sid(i)).*m;
        }
        return t;
    }

    void emplace_host() noexcept {
        strategy::HostConfig h{};
        h.instrument_id = cfg_.instrument_id;
        h.strategy_id = cfg_.strategy_id;
        h.default_tif = cfg_.default_tif;
        h.market_protection_ticks = cfg_.market_protection_ticks;
        h.max_msgs_per_sec = cfg_.risk.max_msgs_per_sec;
        h.burst = cfg_.risk.burst;
        if constexpr (kGroup) {
            std::array<exec::OrderIdGenerator, kMembers> ids{};
            for (std::size_t i = 0; i < kMembers; ++i) {
                ids[i] = exec::OrderIdGenerator(cfg_.session_epoch, sid(static_cast<uint16_t>(i)), cfg_.gateway_id, 1);
            }
            host_.emplace(strategy_, h, ids, uint8_t{1}, cfg_.watchdog);
        } else {
            host_.emplace(strategy_, h, exec::OrderIdGenerator(cfg_.session_epoch, cfg_.strategy_id, cfg_.gateway_id, 1));
        }
    }

    [[nodiscard]] bool can_send() const noexcept {
        if constexpr (requires { transport_.can_send(); }) {
            return transport_.can_send();
        } else {
            return true;
        }
    }

    static void wire_tx(void* ctx, const char* d, std::size_t n) noexcept {
        auto* self = static_cast<TradingPipeline*>(ctx);
        self->tx_ok_ = self->transport_.send_order_wire(reinterpret_cast<const uint8_t*>(d), n);
    }

    // Egress stage (ord-gw): one core action onto the wire. A send that was attempted counts as
    // sent for the core even if the transport reported failure - delivery is ambiguous (the
    // venue may have the order; e.g. a callback SDK posted its ACK first), so the reservation
    // stays until reports or reconciliation resolve it, as before Group C. Only a NEW / REPLACE
    // that could not be attempted (transport sealed) returns false: the core closes the unsent
    // NEW / reverts the unsent REPLACE and answers the strategy with TRADING_LOCKED.
    bool egress(const protocol::OrderIntent& o) noexcept {
        const auto action = static_cast<protocol::OrderAction>(o.action);
        if (!can_send()) {
            ++send_failures_;
            return false;
        }
        tx_ok_ = false;
        switch (action) {
            case protocol::OrderAction::NEW:
                (void)adapter_.send_new(o, now_);
                break;
            case protocol::OrderAction::REPLACE:
                (void)adapter_.send_replace(o, now_);
                break;
            default:
                (void)adapter_.send_cancel(o.client_order_id, o.instrument_id, now_);
                break;
        }
        if (tx_ok_) {
            ++orders_sent_;
        } else {
            ++send_failures_;
        }
        return true;
    }

    // An intent refused before the core sees it. The strategy stage receives it like a core
    // refusal (REJECTED for a NEW, CANCEL_REJECTED on the original for a CANCEL / REPLACE, the
    // latter naming the successor).
    void refuse_to_host(const protocol::OrderIntent& x, protocol::RejectReason why) noexcept {
        const bool change = x.action != static_cast<uint8_t>(protocol::OrderAction::NEW);
        const bool replace = x.action == static_cast<uint8_t>(protocol::OrderAction::REPLACE);
        auto r = exec::make_exec_report(change ? x.orig_client_order_id : x.client_order_id,
                                        replace ? x.client_order_id : 0,
                                        change ? protocol::ExecType::CANCEL_REJECTED : protocol::ExecType::REJECTED,
                                        change ? protocol::OrderStatus::NONE : protocol::OrderStatus::REJECTED, 0, 0, 0,
                                        x.instrument_id, x.side, now_, 0);
        r.reject_reason = static_cast<uint8_t>(why);
        (void)reports_.push(r);
    }

    void ingest(const protocol::ExecutionReport& r) noexcept {
        ++exec_reports_processed_;
        if (static_cast<protocol::ExecType>(r.exec_type) == protocol::ExecType::CANCEL_REJECTED) {
            const CoreOrder* o = core_.eng.order(r.client_order_id);
            if (o == nullptr || is_terminal(o->state)) {
                ++late_change_rejects_;  // a change that crossed the order's last report on the wire
            }
        }
        auto sink = core_sink();
        core_.report(r, sink);
    }

    // Drain both channels to completion. Returns frames sent meanwhile.
    std::size_t pump() noexcept {
        const uint64_t before = orders_sent_;
        auto sink = core_sink();
        protocol::OrderIntent in{};
        protocol::ExecutionReport r{};
        for (;;) {
            bool work = false;
            while (intents_.pop(in)) {
                work = true;
                if (!can_send()) {
                    ++locked_refusals_;
                    refuse_to_host(in, protocol::RejectReason::TRADING_LOCKED);
                    continue;
                }
                if (LLTS_UNLIKELY(book_.incomplete()) &&
                    in.action != static_cast<uint8_t>(protocol::OrderAction::CANCEL)) {
                    ++incomplete_book_refusals_;
                    refuse_to_host(in, protocol::RejectReason::RISK_LIMIT);  // as the core refuses on stale data
                    continue;
                }
                core_.intent(CoreInput{in, 1U, in.strategy_id, 1U}, now_, sink);
            }
            while (reports_.pop(r)) {
                work = true;
                host_->on_report(r, intents_);
            }
            if (!work && host_->poll(now_, intents_, book_.incomplete()) == 0) {  // channels empty: what may go now?
                break;
            }
        }
        return static_cast<std::size_t>(orders_sent_ - before);
    }

    // Feed -> core quote -> strategy stage -> pump.
    [[nodiscard]] std::size_t run_strategy(uint64_t now_ns) noexcept {
        now_ = now_ns;
        ++md_seq_;
        auto sink = core_sink();
        if (LLTS_UNLIKELY(book_.incomplete())) {
            // An order did not fit and this pipeline has no snapshot to rebuild from: stale until reset().
            ++incomplete_book_packets_;
            core_.quote(book_.to_book5_snapshot(md_seq_, now_ns, 0, protocol::FLAG_END_OF_PACKET | protocol::FLAG_STALE),
                        now_ns, sink);
            return pump();
        }
        core_.quote(book_.to_book5_snapshot(md_seq_, now_ns), now_ns, sink);
        const auto depth = book_.template top_depth<5>();
        const protocol::EventHeader trig =
            protocol::make_header<protocol::MarketBook5Snapshot>(md_seq_, now_ns, 0, protocol::FLAG_END_OF_PACKET);
        (void)host_->on_book(depth, trig, intents_);
        return pump();
    }

    template <typename S>
    static void decide(S& s, const md::BookDepth<5>& depth, int64_t pos, uint64_t now_ns,
                       strategy::DecisionBatch& batch) noexcept {
        if constexpr (strategy::is_strategy_group_v<S>) {
            std::apply([&](auto&... m) noexcept { (decide(m, depth, 0, now_ns, batch), ...); }, s.members);
        } else if constexpr (strategy::HasBookDepthHook<S>) {
            s.on_book_depth(depth, pos, now_ns, batch);
        } else {
            s.on_book_update(depth.tob, pos, now_ns, batch);
        }
    }

    [[nodiscard]] protocol::OrderIntent preview_intent(protocol::Side side, int64_t px, uint32_t qty) const noexcept {
        protocol::OrderIntent in{};
        in.client_order_id = kDryRunClordId;
        in.price_ticks = px;
        in.qty = qty;
        in.instrument_id = cfg_.instrument_id;
        in.side = static_cast<uint8_t>(side);
        in.action = static_cast<uint8_t>(protocol::OrderAction::NEW);
        in.strategy_id = cfg_.strategy_id;
        return in;
    }

    [[nodiscard]] uint64_t encode_dry(protocol::Side side, int64_t px, uint32_t qty) noexcept {
        const exec::OuchEnterOrder m{.client_order_id = kDryRunClordId,
                                     .side = side,
                                     .qty = qty,
                                     .instrument_id = cfg_.instrument_id,
                                     .price_ticks = px,
                                     .tif = cfg_.default_tif,
                                     .order_type = exec::OuchOrderType::LIMIT,
                                     .stp_mode = cfg_.stp_mode,
                                     .strategy_id = cfg_.strategy_id,
                                     .firm_id = cfg_.firm_id,
                                     .account_id = cfg_.account_id};
        const std::size_t n = exec::OuchCodec::encode_enter(m, dry_frame_.data(), dry_frame_.size());
        return n > 0 ? dry_frame_[0] : 0U;
    }

    // Dry-run clord id: never produced by OrderIdGenerator (epoch/strategy/gateway bits all set).
    static constexpr uint64_t kDryRunClordId = ~0ULL - 1ULL;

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
            const auto st = md::ItchDecoder::decode<TuningT::kDecodeHints>(r.payload, r.len, msg, r.seq, now_ns, 1,
                                                                           r.flags);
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
        return eop_triggered ? run_strategy(now_ns) : 0;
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
                (void)book_.add_order(msg.add_order.order_ref, msg.add_order.side, msg.add_order.price_ticks,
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
                (void)book_.replace_order(msg.order_replace.orig_order_ref, msg.order_replace.new_order_ref,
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

    ClockT& clock_;
    StrategyT& strategy_;
    TransportT& transport_;
    PipelineConfig cfg_{};
    BookT book_{};
    CoreT core_;
    LedgerT ledger_{};
    std::optional<HostT> host_{};
    exec::OuchVenueAdapter adapter_{0};
    FifoChannel<protocol::OrderIntent, kChannelCap> intents_{};
    FifoChannel<protocol::ExecutionReport, kChannelCap> reports_{};
    std::array<uint8_t, 2048> rx_buf_{};
    std::array<RawMsg, kMaxBatchMsgs> raw_{};
    std::array<uint8_t, exec::kOuchEnterOrderSize> dry_frame_{};
    uint64_t md_seq_{0};
    uint64_t now_{0};
    bool tx_ok_{false};
    bool in_mass_cancel_{false};

    uint64_t md_packets_processed_{0};
    uint64_t itch_msgs_processed_{0};
    uint64_t exec_reports_processed_{0};
    uint64_t orders_sent_{0};
    uint64_t send_failures_{0};
    uint64_t dry_runs_{0};
    uint64_t dry_run_sink_{0};
    uint64_t mass_cancels_{0};
    uint64_t mass_cancel_frames_{0};
    uint64_t late_change_rejects_{0};
    uint64_t locked_refusals_{0};
    uint64_t incomplete_book_packets_{0};
    uint64_t incomplete_book_refusals_{0};
};

}  // namespace llts::core
