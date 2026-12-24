#pragma once

// What an ord-gw may put on the wire under the message limits (risk::RatePermits), and what waits.
//
// Every message needs a permit of the account AND of this connection. Without one:
//   cancel          waits in line, goes before everything else, and is never given up. It is marked in
//                   the SHM order view, so a restarted gateway continues with the same line.
//   NEW / REPLACE   is held back in arrival order. The usual checks (exit gate, epoch, age, duplicates)
//                   run when it is about to be sent, so nothing stale goes out late.
// The order ring is read on while something is held back; otherwise cancels would be stuck behind it.
//   cancel of a held NEW          neither is sent, the order is answered as canceled
//   recall of a held REPLACE      it is refused, the core then cancels the original
//   reconciliation request        waits behind the held orders, as it would in the ring
//
// Single-threaded: used by the thread that sends. No allocation after construction. Without limits
// (`on()` false) nothing here is used.

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <vector>

#include "llts/core/multi_strategy_core.hpp"
#include "llts/protocol/canonical_events.hpp"
#include "llts/risk/rate_window.hpp"
#include "llts/supervisor/node_control.hpp"

namespace llts::sup {

// Time until the last cancel that waits now is sent (one connection's, or all). 0: none waits.
// For status output: copies the permits.
[[nodiscard]] inline uint64_t cancels_done_in_ns(const NodeControl& nc, uint64_t now) {
    std::vector<uint64_t> scratch(risk::kMaxRateLimit);
    uint64_t all = 0, last = now;
    for (unsigned v = 0; v < kNumVenues; ++v) {
        const uint64_t n = nc.gw_cancels_waiting[v].load(std::memory_order_acquire);
        all += n;
        last = std::max(last, nc.venue_permits[v].nth_from(n, now, scratch.data()));
    }
    return std::max(last, nc.account_permits.nth_from(all, now, scratch.data())) - now;
}

class GwSendGate {
public:
    struct Permit {
        risk::RatePermits::Permit account, venue;
    };

    GwSendGate(NodeControl& nc, unsigned venue)
        : nc_(nc), v_(venue), account_(nc.account_permits), venue_(nc.venue_permits[venue]),
          on_(account_.on() || venue_.on()) {
        if (!on_) {
            return;
        }
        openings_ = std::make_unique<std::array<Held, kOpenings>>();
        cancels_ = std::make_unique<std::array<uint64_t, kCancels>>();
    }

    [[nodiscard]] bool on() const noexcept { return on_; }

    // A new gateway process: whatever its predecessor had claimed may just have been sent, and the
    // cancels it had in line are still owed, in the same order.
    void take_over(uint64_t now) {
        if (!on_) {
            return;
        }
        account_.settle(v_, 0, now);
        venue_.settle(v_, 0, now);
        for (const GwOrderEntry& e : view().e) {
            if (e.used != 0 && e.cancel == GwCancel::WAITING && !gw_terminal(e.status)) {
                push_cancel(e.clord);
                ++waiting_;
                seq_ = std::max(seq_, e.cancel_seq);
                since_ = std::min(since_, e.cancel_ns);
            }
        }
        std::sort(cancels_->begin(), cancels_->begin() + static_cast<std::ptrdiff_t>(c_tail_), [&](uint64_t a, uint64_t b) {
            return view().find(a)->cancel_seq < view().find(b)->cancel_seq;
        });
        publish_counts();
    }

    // ---- permits ------------------------------------------------------------------------------
    [[nodiscard]] bool claim_open(uint64_t now, Permit& p) noexcept {
        if (waiting_ != 0 || cancels_elsewhere() || !venue_.claim_open(v_, now, p.venue)) {
            return false;
        }
        return both(account_.claim_open(v_, now, p.account), p);
    }
    void sent(const Permit& p, uint64_t now) noexcept {
        account_.sent(p.account, now);
        venue_.sent(p.venue, now);
    }
    void give_back(const Permit& p) noexcept {
        account_.give_back(p.account);
        venue_.give_back(p.venue);
    }

    // ---- traffic --------------------------------------------------------------------------------
    // Sink:
    //   bool opening(const OrderIntent&)   send or refuse it now; false = no permit, keep it
    //   void send_cancel(GwOrderEntry&)    write the cancel (its permit is claimed)
    //   void overflow(const OrderIntent&)  held back too many: refuse it
    //   void withdrawn(const OrderIntent&) a held NEW that was canceled: answer CANCELED
    //   void recalled(const OrderIntent&)  a held REPLACE the core wants back: refuse it
    //   void unknown(const OrderIntent&)   cancel of an order that is not live here
    //   void request(const ControlCommand&)
    // Clock: () -> now in ns, read for every message.
    template <typename Sink>
    void opening(const protocol::OrderIntent& o, Sink& s) {
        if (o_head_ == o_tail_ && s.opening(o)) {
            return;
        }
        if (!push(Held{Held::OPENING, o, {}}, kOpenings - kForRequests)) {
            s.overflow(o);
            return;
        }
        nc_.gw_openings_delayed[v_].fetch_add(1, std::memory_order_relaxed);
        publish_counts();
    }
    enum class Request : uint8_t {
        NOW,     // nothing is held back
        QUEUED,  // behind the held orders
        FULL,    // leave it in the ring
    };
    [[nodiscard]] Request request(const protocol::ControlCommand& c) noexcept {
        if (o_head_ == o_tail_) {
            return Request::NOW;
        }
        return push(Held{Held::REQUEST, {}, c}, kOpenings) ? Request::QUEUED : Request::FULL;
    }
    template <typename Clock, typename Sink>
    void cancel(const protocol::OrderIntent& o, Clock&& clock, Sink& s) {
        protocol::OrderIntent held;
        if ((o.header.flags & core::kFlagRecallReplace) != 0) {
            if (take(protocol::OrderAction::REPLACE, o.client_order_id, held)) {
                s.recalled(held);
            }
            return;
        }
        if (take(protocol::OrderAction::NEW, o.client_order_id, held)) {
            nc_.gw_openings_withdrawn[v_].fetch_add(1, std::memory_order_relaxed);
            s.withdrawn(held);
            return;
        }
        GwOrderEntry* e = view().find(o.client_order_id);
        if (e == nullptr || gw_terminal(e->status)) {
            s.unknown(o);
            return;
        }
        if (e->cancel != GwCancel::WAITING) {
            e->cancel_ns = o.header.ts_ns;
            line_up(*e);
            if (send_cancels(1, clock, s) == 0) {
                nc_.gw_cancels_delayed[v_].fetch_add(1, std::memory_order_relaxed);
            }
            publish_counts();
        }
    }
    // Cancels first, then what was held back, as far as the permits go. Returns messages handled.
    template <typename Clock, typename Sink>
    std::size_t release(std::size_t max, Clock&& clock, Sink& s) {
        if (waiting_ == 0 && o_head_ == o_tail_) {
            return 0;
        }
        std::size_t n = send_cancels(max, clock, s);
        while (n < max && o_head_ != o_tail_) {
            Held& h = (*openings_)[o_head_ % kOpenings];
            if (h.kind == Held::REQUEST) {
                const protocol::ControlCommand c = h.command;
                pop_opening();
                ++n;
                s.request(c);
                break;  // the caller stops sending until it is answered
            }
            if (h.kind == Held::OPENING && !s.opening(h.order)) {
                break;
            }
            n += h.kind == Held::OPENING ? 1U : 0U;
            pop_opening();
        }
        publish_counts();
        return n;
    }

    // The order ended: nothing is left to cancel.
    void order_done(GwOrderEntry& e) noexcept {
        if (on_ && e.cancel == GwCancel::WAITING) {
            e.cancel = GwCancel::NONE;
            --waiting_;
            nc_.gw_cancels_pruned[v_].fetch_add(1, std::memory_order_relaxed);
            publish_counts();
        }
    }
    // The venue has the order live although a cancel was sent before the snapshot was taken: that
    // cancel was lost, or refused. Send it again.
    void cancel_was_lost(GwOrderEntry& e) noexcept {
        if (on_ && e.cancel == GwCancel::SENT && !gw_terminal(e.status)) {
            line_up(e);
            since_ = std::min(since_, e.cancel_ns);
            publish_counts();
        }
    }

    [[nodiscard]] std::size_t cancels_waiting() const noexcept { return waiting_; }
    [[nodiscard]] std::size_t openings_waiting() const noexcept { return o_tail_ - o_head_; }

private:
    struct Held {
        enum Kind : uint8_t { TAKEN = 0, OPENING = 1, REQUEST = 2 };
        Kind kind{TAKEN};
        protocol::OrderIntent order{};
        protocol::ControlCommand command{};
    };
    static constexpr std::size_t kOpenings = 4096;
    static constexpr std::size_t kForRequests = 64;
    // Twice the view: an order whose cancel was pruned stays in line until it comes to the front.
    static constexpr std::size_t kCancels = 2 * kGwOrderCap;

    [[nodiscard]] GwOrderView& view() noexcept { return nc_.gw_orders[v_]; }

    bool both(bool account_ok, const Permit& p) noexcept {
        if (!account_ok) {
            venue_.give_back(p.venue);
        }
        return account_ok;
    }

    void line_up(GwOrderEntry& e) noexcept {
        push_cancel(e.clord);
        e.cancel_seq = ++seq_;
        e.cancel = GwCancel::WAITING;
        ++waiting_;
    }
    void push_cancel(uint64_t clord) noexcept {
        if (c_tail_ - c_head_ == kCancels) {  // forget the pruned ones
            std::size_t to = c_head_;
            for (std::size_t i = c_head_; i != c_tail_; ++i) {
                const uint64_t c = (*cancels_)[i % kCancels];
                if (const GwOrderEntry* e = view().find(c); e != nullptr && e->cancel == GwCancel::WAITING) {
                    (*cancels_)[to++ % kCancels] = c;
                }
            }
            c_tail_ = to;
        }
        (*cancels_)[c_tail_++ % kCancels] = clord;
    }
    template <typename Clock, typename Sink>
    std::size_t send_cancels(std::size_t max, Clock& clock, Sink& s) {
        std::size_t n = 0;
        while (n < max && waiting_ != 0) {
            GwOrderEntry* e = view().find((*cancels_)[c_head_ % kCancels]);
            if (e == nullptr || e->cancel != GwCancel::WAITING) {
                ++c_head_;
                continue;
            }
            Permit p;
            const uint64_t now = clock();
            if (!venue_.claim_cancel(v_, now, p.venue)) {
                need_account(false);
                break;
            }
            if (!both(account_.claim_cancel(v_, now, p.account), p)) {
                need_account(true);
                break;
            }
            s.send_cancel(*e);
            sent(p, clock());
            e->cancel = GwCancel::SENT;  // after the write: a crash in between sends it twice, never not at all
            --waiting_;
            ++c_head_;
            ++n;
        }
        return n;
    }

    bool push(const Held& h, std::size_t room) noexcept {
        if (o_tail_ - o_head_ >= room) {
            return false;
        }
        (*openings_)[o_tail_++ % kOpenings] = h;
        return true;
    }
    void pop_opening() noexcept {
        ++o_head_;
        while (o_head_ != o_tail_ && (*openings_)[o_head_ % kOpenings].kind == Held::TAKEN) {
            ++o_head_;
        }
    }
    // Remove the held NEW `clord`, or the held REPLACE of `clord`.
    bool take(protocol::OrderAction action, uint64_t clord, protocol::OrderIntent& out) noexcept {
        for (std::size_t i = o_head_; i != o_tail_; ++i) {
            Held& h = (*openings_)[i % kOpenings];
            if (h.kind != Held::OPENING || h.order.action != static_cast<uint8_t>(action) ||
                (action == protocol::OrderAction::NEW ? h.order.client_order_id : h.order.orig_client_order_id) != clord) {
                continue;
            }
            out = h.order;
            h.kind = Held::TAKEN;
            if (i == o_head_) {
                pop_opening();
            }
            publish_counts();
            return true;
        }
        return false;
    }

    // Another connection's cancels come before our orders as well, if it is the account's limit they
    // wait for and their session is up.
    [[nodiscard]] bool cancels_elsewhere() const noexcept {
        for (unsigned u = 0; u < kNumVenues; ++u) {
            if (u != v_ && nc_.gw_cancels_need_account[u].load(std::memory_order_acquire) != 0 &&
                nc_.session_active[u].load(std::memory_order_acquire) != 0) {
                return true;
            }
        }
        return false;
    }
    void need_account(bool on) noexcept {
        nc_.gw_cancels_need_account[v_].store(on ? 1U : 0U, std::memory_order_release);
    }

    void publish_counts() noexcept {
        if (waiting_ == 0) {
            need_account(false);
        }
        const GwOrderEntry* first = nullptr;
        for (; waiting_ != 0; ++c_head_) {
            first = view().find((*cancels_)[c_head_ % kCancels]);
            if (first != nullptr && first->cancel == GwCancel::WAITING) {
                break;
            }
        }
        since_ = waiting_ != 0 ? since_ : risk::kRateNever;
        nc_.gw_cancels_since_ns[v_].store(waiting_ != 0 ? std::min(since_, first->cancel_ns) : 0U, std::memory_order_relaxed);
        nc_.gw_cancels_waiting[v_].store(waiting_, std::memory_order_release);
        nc_.gw_openings_waiting[v_].store(o_tail_ - o_head_, std::memory_order_relaxed);
    }

    NodeControl& nc_;
    unsigned v_;
    risk::RatePermits& account_;
    risk::RatePermits& venue_;
    bool on_;
    std::unique_ptr<std::array<Held, kOpenings>> openings_;
    std::unique_ptr<std::array<uint64_t, kCancels>> cancels_;
    std::size_t o_head_{0}, o_tail_{0};
    std::size_t c_head_{0}, c_tail_{0};
    std::size_t waiting_{0};
    uint32_t seq_{0};
    // Decision time of the oldest cancel that is in line again (it is behind younger ones), until the
    // line is empty.
    uint64_t since_{risk::kRateNever};
};

}  // namespace llts::sup
