#pragma once

// Offline deterministic replay of one llts_node capture (hybrid journaling):
//
//   1. manifest           version + capture id; anything else is refused (VERSION / MISSING).
//   2. market/ (md-gw)    raw A/B datagrams, arbiter polls and snapshot-recovery inputs with
//                         their receive timestamps, per md-gw generation. Re-run through the
//                         same arbiter / gap recovery / L3 book -> every publication rebuilt.
//   3. journal/ (core)    the core's single-writer WAL. Every MARKET_READ must match a rebuilt
//                         publication byte-for-byte (CRC over the 256 B snapshot) and is fed
//                         to the decisions; every recorded output (orders, strategy reports,
//                         reconcile corrections, adoptions) must be regenerated in the same
//                         order with identical bytes; CORE_STATE must match at the end.
//
// Missing / damaged / foreign-format segments are refused (CORRUPT, VERSION), never skipped.
// A GAP record stops verification there: the prefix is verified, the rest is explicitly
// unauditable (status GAP). A capture without CORE_STATE (node crashed) is INCOMPLETE.

#include <cstdarg>
#include <cstdio>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "llts/persistence/node_decisions.hpp"
#include "llts/persistence/node_market.hpp"

namespace llts::capture {

enum class ReplayStatus : int {
    OK = 0,
    GAP = 1,          // verified up to an explicit GAP marker; suffix unauditable
    INCOMPLETE = 2,   // verified, but the capture has no final CORE_STATE / MD_END (crash)
    MISSING = 3,      // manifest or a directory missing
    VERSION = 4,      // capture / record / segment format version not supported
    CORRUPT = 5,      // segment missing, reordered, damaged, torn mid-log, bad record
    MISMATCH = 6,     // replay diverged from the recorded history
};

inline const char* to_string(ReplayStatus s) {
    switch (s) {
        case ReplayStatus::OK: return "OK";
        case ReplayStatus::GAP: return "GAP";
        case ReplayStatus::INCOMPLETE: return "INCOMPLETE";
        case ReplayStatus::MISSING: return "MISSING";
        case ReplayStatus::VERSION: return "VERSION";
        case ReplayStatus::CORRUPT: return "CORRUPT";
        case ReplayStatus::MISMATCH: return "MISMATCH";
    }
    return "?";
}

struct ReplayReport {
    ReplayStatus status{ReplayStatus::OK};
    std::string detail;
    uint64_t core_records{0}, market_records{0};
    uint64_t verified_through{0};  // last core WAL seq whose effects were verified
    uint64_t md_generations{0}, md_publications{0}, md_ignored{0};
    uint64_t core_starts{0}, market_reads{0}, market_consumed{0}, intents{0}, reports{0}, controls{0}, recons{0};
    uint64_t drop_copies{0};  // GW-01 venue drop-copy fills re-applied
    uint64_t hw_records{0};   // HAL-01 hardware publish / audit records re-applied
    uint64_t outputs_verified{0}, orders_verified{0};
    uint64_t gap_first{0}, gap_count{0};
    bool state_verified{false};
    State final_state{};
};

namespace detail {

struct Rec {
    uint64_t seq, ts;
    Kind kind;
    std::vector<uint8_t> data;
};

inline ReplayStatus scan_status(persistence::JournalScanStatus s) {
    switch (s) {
        case persistence::JournalScanStatus::OK: return ReplayStatus::OK;
        case persistence::JournalScanStatus::FORMAT_MISMATCH:
        case persistence::JournalScanStatus::SCHEMA_MISMATCH: return ReplayStatus::VERSION;
        default: return ReplayStatus::CORRUPT;  // incl. a torn tail: never silently shortened
    }
}

// Compares regenerated outputs with the next recorded records.
struct ReplaySink {
    const std::vector<Rec>& log;
    std::size_t& pos;
    ReplayReport& rep;
    bool failed{false}, gap{false}, crashed{false};

    bool expect(Kind k, const void* p, std::size_t n) {
        if (failed || gap || crashed) {
            return false;
        }
        if (pos >= log.size()) {
            // The WAL ends after an input but before its output (core killed with no restart,
            // or the newest segment lost its tail). Nothing after this point is verifiable and
            // there is no CORE_STATE, so the verdict is INCOMPLETE, not MISMATCH.
            crashed = true;
            return false;
        }
        const Rec& r = log[pos];
        if (r.kind == Kind::GAP) {
            gap = true;  // the live core could not enqueue this output either
            return false;
        }
        if (r.kind == Kind::CORE_START) {
            // Live core was killed (e.g. SIGKILL) after recording the input and before emitting
            // this output; the next record (CORE_START) restores from the committed prefix.
            crashed = true;
            return false;
        }
        if (r.kind != k || r.data.size() != n || std::memcmp(r.data.data(), p, n) != 0) {
            fail("seq %llu: recorded kind %u (%zu B) != regenerated kind %u (%zu B)",
                 static_cast<unsigned long long>(r.seq), static_cast<unsigned>(r.kind), r.data.size(),
                 static_cast<unsigned>(k), n);
            return false;
        }
        ++pos;
        ++rep.outputs_verified;
        return true;
    }
    void fail(const char* fmt, ...) __attribute__((format(printf, 2, 3))) {
        if (failed) {
            return;
        }
        failed = true;
        char buf[256];
        va_list ap;
        va_start(ap, fmt);
        std::vsnprintf(buf, sizeof(buf), fmt, ap);
        va_end(ap);
        rep.detail = buf;
    }
    bool order(const protocol::OrderIntent& o, bool) {
        const bool ok = expect(Kind::ORDER_INTENT_WAL, &o, sizeof(o));
        rep.orders_verified += ok ? 1U : 0U;
        return ok;
    }
    void notify(const protocol::ExecutionReport& r, int32_t owner) {
        const Output out{r, owner};
        (void)expect(Kind::STRATEGY_OUTPUT, &out, sizeof(out));
    }
    template <class T>
    void record(Kind k, const T& v) {
        (void)expect(k, &v, sizeof(v));
    }
};

}  // namespace detail

inline ReplayReport replay_capture(const std::string& dir) {
    using detail::Rec;
    ReplayReport rep{};
    auto fail = [&](ReplayStatus s, std::string why) {
        rep.status = s;
        rep.detail = std::move(why);
        return rep;
    };
    Manifest man{};
    if (!read_manifest(dir, man)) {
        return fail(ReplayStatus::MISSING, "manifest missing or unreadable");
    }
    if (man.version != kVersion) {
        return fail(ReplayStatus::VERSION, "capture version " + std::to_string(man.version) + " not supported");
    }
    const std::string jdir = dir + "/journal", mdir = dir + "/market";
    if (Journal::list_segments(jdir).empty() || Journal::list_segments(mdir).empty()) {
        return fail(ReplayStatus::MISSING, "journal/ or market/ has no segments");
    }

    // ---- pass 1: core WAL ----
    std::vector<Rec> log;
    const auto js = Journal::scan_directory(jdir, [&](uint64_t seq, uint64_t ts, Kind k, const uint8_t* p, uint16_t n) {
        log.push_back(Rec{seq, ts, k, std::vector<uint8_t>(p, p + n)});
    });
    rep.core_records = log.size();
    if (js.status != persistence::JournalScanStatus::OK) {
        return fail(detail::scan_status(js.status), "core journal scan failed at segment " +
                                                         std::to_string(js.affected_segment_id) + " offset " +
                                                         std::to_string(js.affected_offset));
    }
    std::unordered_set<uint64_t> wanted;
    for (const Rec& r : log) {
        Read rd{};
        if (r.kind == Kind::MARKET_READ && decode(r.data.data(), static_cast<uint16_t>(r.data.size()), rd)) {
            wanted.insert(rd.seq);
        }
    }

    // ---- pass 2: md-gw raw capture -> rebuilt publications ----
    std::unordered_map<uint64_t, protocol::MarketBook5Snapshot> pubs;
    std::unique_ptr<Market> market;
    bool md_ok = true, md_end = false;
    std::string md_err;
    const auto ms = Journal::scan_directory(mdir, [&](uint64_t seq, uint64_t ts, Kind k, const uint8_t* p, uint16_t n) {
        ++rep.market_records;
        if (!md_ok) {
            return;
        }
        if (k == Kind::MD_START) {
            Start st{};
            if (!decode(p, n, st) || st.version != kVersion || st.capture_id != man.capture_id) {
                md_ok = false;
                md_err = "MD_START version / capture id mismatch at seq " + std::to_string(seq);
                return;
            }
            if (market) {
                rep.md_ignored += market->ignored;
            }
            market = std::make_unique<Market>(st.generation);
            md_end = false;
            ++rep.md_generations;
            return;
        }
        if (k == Kind::MD_END) {
            md_end = true;
            return;
        }
        if (!market || !market->apply(k, ts, p, n, [&](const protocol::MarketBook5Snapshot& s) {
                ++rep.md_publications;
                if (wanted.count(s.header.seq) != 0) {
                    pubs[s.header.seq] = s;
                }
            })) {
            md_ok = false;
            md_err = "unexpected market record kind " + std::to_string(static_cast<unsigned>(k)) + " at seq " +
                     std::to_string(seq);
        }
    });
    if (market) {
        rep.md_ignored += market->ignored;
    }
    if (ms.status != persistence::JournalScanStatus::OK) {
        return fail(detail::scan_status(ms.status), "market capture scan failed at segment " +
                                                         std::to_string(ms.affected_segment_id) + " offset " +
                                                         std::to_string(ms.affected_offset));
    }
    if (!md_ok) {
        return fail(md_err.find("version") != std::string::npos ? ReplayStatus::VERSION : ReplayStatus::CORRUPT, md_err);
    }

    // ---- pass 3: decisions ----
    auto d = std::make_unique<Decisions>();
    std::size_t pos = 0;
    detail::ReplaySink sink{log, pos, rep};
    bool have_state = false;
    uint64_t last_read = 0;
    while (pos < log.size()) {
        const std::size_t at = pos;
        const Rec& r = log[pos++];
        const auto* p = r.data.data();
        const auto n = static_cast<uint16_t>(r.data.size());
        protocol::ControlCommand c{};
        protocol::ExecutionReport er{};
        Input in{};
        Read rd{};
        Start st{};
        Gap g{};
        OnVenue<protocol::ExecutionReport> row{};
        OnVenue<protocol::ControlCommand> end{};
        State s{};
        bool ok = true;
        d->advance(r.ts);
        switch (r.kind) {
            case Kind::CORE_START:
                ok = decode(p, n, st);
                if (ok && (st.version != kVersion || st.capture_id != man.capture_id)) {
                    return fail(ReplayStatus::VERSION, "CORE_START version / capture id mismatch at seq " +
                                                           std::to_string(r.seq));
                }
                if (ok && rep.core_starts++ > 0) {
                    // A replacement core restored from exactly this prefix (WAL + retained ring).
                    d = std::make_unique<Decisions>();
                    for (std::size_t i = 0; i < at; ++i) {
                        const Rec& q = log[i];
                        if (!d->restore(q.ts, q.kind, q.data.data(), static_cast<uint16_t>(q.data.size()), man.capture_id)) {
                            d = std::make_unique<Decisions>();  // live core faulted and started empty too
                            break;
                        }
                    }
                    (void)d->eng.mark_all_unknown();
                }
                if (ok) {
                    d->set_epoch(st.epoch);  // SUP-04: this incarnation's fencing epoch
                }
                break;
            case Kind::MARKET_READ: {
                ok = decode(p, n, rd);
                const auto it = ok ? pubs.find(rd.seq) : pubs.end();
                if (it == pubs.end()) {
                    return fail(ReplayStatus::MISMATCH, "MARKET_READ seq " + std::to_string(r.seq) +
                                                            ": publication not reproducible from market capture");
                }
                if (reference(it->second).crc != rd.crc || it->second.exchange_seq != rd.exchange_seq ||
                    core::mark_of(it->second) != rd.mark) {
                    return fail(ReplayStatus::MISMATCH, "MARKET_READ seq " + std::to_string(r.seq) +
                                                            ": rebuilt snapshot differs from what the core read");
                }
                if (rd.seq <= last_read || rd.consumed == 0) {
                    return fail(ReplayStatus::MISMATCH, "MARKET_READ seq " + std::to_string(r.seq) +
                                                            ": publication order not monotonic");
                }
                last_read = rd.seq;
                d->quote(it->second, r.ts, sink);
                ++rep.market_reads;
                rep.market_consumed += rd.consumed;
                break;
            }
            case Kind::STRATEGY_INPUT:
                ok = decode(p, n, in);
                if (ok) {
                    d->intent(in, r.ts, sink);
                    rep.intents += in.ring != core::kClockRing ? 1U : 0U;
                }
                break;
            case Kind::ORDER_EXEC_APPLIED:
                ok = decode(p, n, er);
                if (ok) {
                    d->report(er, sink);
                    ++rep.reports;
                }
                break;
            case Kind::CONTROL_APPLIED:
                ok = decode(p, n, c);
                if (ok) {
                    d->control(c, sink);
                    ++rep.controls;
                }
                break;
            case Kind::CONTROL_IGNORED:
                ok = decode(p, n, c);
                break;
            case Kind::RECON_REQUEST:
                ok = decode(p, n, c);
                if (ok) {
                    d->start_recon(c);
                    ++rep.recons;
                }
                break;
            case Kind::RECON_ROW:
                ok = decode(p, n, row);
                if (ok) {
                    d->recon_row(row.venue, row.ev);
                }
                break;
            case Kind::DROP_COPY:
                ok = decode(p, n, row);
                if (ok) {
                    (void)d->drop_copy(row.venue, row.ev, sink);
                    ++rep.drop_copies;
                }
                break;
            case Kind::HW_PUBLISH:
            case Kind::HW_AUDIT:
                // HAL-01: hardware credit decisions are ledger updates (no output).
                ok = d->restore(r.ts, r.kind, p, n, man.capture_id);
                if (ok) {
                    ++rep.hw_records;
                }
                break;
            case Kind::RECON_END:
                ok = decode(p, n, end);
                if (ok) {
                    (void)d->recon_end(end.venue, end.ev, r.ts, sink);
                }
                break;
            case Kind::GAP:
                ok = decode(p, n, g) && g.first == r.seq;
                if (ok) {
                    rep.gap_first = g.first;
                    rep.gap_count = g.count;
                    rep.verified_through = r.seq - 1;
                    rep.final_state = d->state();
                    rep.status = ReplayStatus::GAP;
                    rep.detail = "explicit GAP at seq " + std::to_string(r.seq) + ": " + std::to_string(g.count) +
                                 " record(s) never journaled; suffix unauditable";
                    if (pos != log.size()) {
                        return fail(ReplayStatus::CORRUPT, "records after GAP marker");
                    }
                    return rep;
                }
                break;
            case Kind::CORE_STATE:
                ok = decode(p, n, s);
                if (ok) {
                    const State mine = d->state();
                    rep.final_state = mine;
                    if (std::memcmp(&mine, &s, sizeof(s)) != 0) {
                        return fail(ReplayStatus::MISMATCH, "final core state differs (crc recorded " +
                                                                std::to_string(s.crc) + " replayed " +
                                                                std::to_string(mine.crc) + ")");
                    }
                    rep.state_verified = true;
                    have_state = true;
                }
                break;
            default:
                if (is_output(r.kind)) {
                    return fail(ReplayStatus::MISMATCH, "recorded output at seq " + std::to_string(r.seq) +
                                                            " (kind " + std::to_string(static_cast<unsigned>(r.kind)) +
                                                            ") was not regenerated");
                }
                ok = false;
        }
        if (!ok) {
            return fail(ReplayStatus::CORRUPT, "undecodable record kind " + std::to_string(static_cast<unsigned>(r.kind)) +
                                                   " at seq " + std::to_string(r.seq));
        }
        if (sink.failed) {
            rep.status = ReplayStatus::MISMATCH;
            return rep;
        }
        if (sink.gap) {
            sink.gap = false;  // the GAP record itself is processed next
        }
        if (sink.crashed) {
            sink.crashed = false;  // CORE_START itself is processed next and restores from committed prefix
        }
        rep.verified_through = log[pos - 1].seq;
    }
    if (rep.final_state.crc == 0 && !have_state) {
        rep.final_state = d->state();
    }
    if (!have_state || !md_end) {
        rep.status = ReplayStatus::INCOMPLETE;
        rep.detail = !have_state ? "no CORE_STATE (core did not shut down cleanly)" : "no MD_END (md-gw did not shut down cleanly)";
    }
    return rep;
}

inline void print(const ReplayReport& r, FILE* out = stdout) {
    std::fprintf(out,
                 "replay: status=%s core_records=%llu market_records=%llu verified_through=%llu md_generations=%llu "
                 "md_publications=%llu md_ignored=%llu core_starts=%llu market_reads=%llu market_consumed=%llu intents=%llu "
                 "reports=%llu "
                 "controls=%llu recons=%llu outputs_verified=%llu orders_verified=%llu gap_first=%llu gap_count=%llu "
                 "state_verified=%d position=%lld live=%llu crc=%u\n",
                 to_string(r.status), static_cast<unsigned long long>(r.core_records),
                 static_cast<unsigned long long>(r.market_records), static_cast<unsigned long long>(r.verified_through),
                 static_cast<unsigned long long>(r.md_generations), static_cast<unsigned long long>(r.md_publications),
                 static_cast<unsigned long long>(r.md_ignored), static_cast<unsigned long long>(r.core_starts),
                 static_cast<unsigned long long>(r.market_reads), static_cast<unsigned long long>(r.market_consumed),
                 static_cast<unsigned long long>(r.intents),
                 static_cast<unsigned long long>(r.reports), static_cast<unsigned long long>(r.controls),
                 static_cast<unsigned long long>(r.recons), static_cast<unsigned long long>(r.outputs_verified),
                 static_cast<unsigned long long>(r.orders_verified), static_cast<unsigned long long>(r.gap_first),
                 static_cast<unsigned long long>(r.gap_count), r.state_verified ? 1 : 0,
                 static_cast<long long>(r.final_state.position), static_cast<unsigned long long>(r.final_state.live),
                 r.final_state.crc);
    if (!r.detail.empty()) {
        std::fprintf(out, "replay: detail: %s\n", r.detail.c_str());
    }
}

}  // namespace llts::capture
