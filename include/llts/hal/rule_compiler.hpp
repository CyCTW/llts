#pragma once

// Phase 5 — Rule Compiler: high-level trigger rules (text DSL or C++ aggregates) ->
// validated -> HalTriggerRule bank image + HalOrderTemplate images; and back (disassembler).
//
// Text DSL (one statement per line, `#` comments, key=value tokens):
//
//   template buy7 id=0 instrument=7 side=BUY tif=IOC firm=1 account=42 strategy=3
//   risk instrument=7 max_order_qty=50 band=900000..1100000 buy_headroom=100 sell_headroom=100
//   rule snipe_ask slot=0 instrument=7 watch=ask op=<= trigger=1000000 min_qty=100 \
//        order_qty=10 offset=0 quota=40 template=buy7 one_shot=1 clordid=0x5000 epoch=1
//
// Static validation (any failure rejects the whole program; nothing reaches hardware):
//   * capacity: <= 16 rules per bank, <= 8 templates, unique names / slots / template ids
//   * ranges: trigger > 0, order_qty > 0, quota >= order_qty, min_qty >= 0, order price > 0
//   * one_shot=0 requires allow_repeat=1 (anti-runaway default)
//   * rule/template instrument must agree
//   * risk: order_qty <= max_order_qty, trigger and worst-case order price inside the band,
//     sum(quota) per instrument & side <= headroom handed out by the software risk ledger
//   * conflicts: two rules on the same instrument & watched side whose trigger regions
//     intersect (the lower slot would silently shadow the other) and overlapping ClOrdID ranges
//
// The golden reference (`GoldenInterpreter`) executes the validated *program* directly —
// no bit formats involved — so it is an independent oracle for the binary backends.

#include <algorithm>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <cstdlib>
#include <string>
#include <string_view>
#include <vector>

#include "llts/hal/hal_contract.hpp"
#include "llts/hal/hal_frames.hpp"
#include "llts/md/itch_codec.hpp"

namespace llts::hal {

struct RuleSpec {
    std::string name;
    int slot{-1};
    uint32_t instrument_id{0};
    WatchSide watch{WatchSide::ASK};
    CompareOp op{CompareOp::LE};
    int64_t trigger_price{0};
    int32_t min_qty{0};
    int32_t order_qty{0};
    int32_t price_offset{0};
    int32_t quota{0};
    std::string tmpl;
    bool one_shot{true};
    bool allow_repeat{false};
    uint64_t clordid_base{0};
    uint64_t epoch{0};
    int line{0};
};

struct TemplateDecl {
    std::string name;
    int id{-1};
    OrderTemplateSpec spec{};
    int line{0};
};

struct RiskLimits {
    uint32_t instrument_id{0};
    int32_t max_order_qty{0};      // 0 = unchecked
    int64_t band_lo{0};
    int64_t band_hi{0};            // 0 = no band
    int64_t buy_headroom{-1};      // -1 = unchecked
    int64_t sell_headroom{-1};
    int line{0};
};

struct RuleProgram {
    std::vector<TemplateDecl> templates;
    std::vector<RiskLimits> risk;
    std::vector<RuleSpec> rules;
};

struct CompileError {
    int line{0};
    std::string msg;
};

struct CompiledBank {
    std::array<HalTriggerRule, kRulesPerBank> rules{};
    std::array<HalOrderTemplate, kNumTemplates> templates{};
    std::array<bool, kNumTemplates> template_used{};
    uint32_t rule_count{0};
};

namespace detail {

inline std::string fmt(const char* f, auto... args) {
    char buf[256];
    std::snprintf(buf, sizeof(buf), f, args...);
    return std::string(buf);
}

inline bool parse_int(std::string_view s, int64_t& out) {
    if (s.empty()) {
        return false;
    }
    std::string tmp(s);
    char* end = nullptr;
    const bool neg = tmp[0] == '-';
    const char* start = tmp.c_str() + (neg ? 1 : 0);
    const unsigned long long v = std::strtoull(start, &end, 0);
    if (end == start || *end != '\0') {
        return false;
    }
    out = neg ? -static_cast<int64_t>(v) : static_cast<int64_t>(v);
    return true;
}

inline bool parse_u64(std::string_view s, uint64_t& out) {
    if (s.empty() || s[0] == '-') {
        return false;
    }
    std::string tmp(s);
    char* end = nullptr;
    out = std::strtoull(tmp.c_str(), &end, 0);
    return end != tmp.c_str() && *end == '\0';
}

inline bool parse_mac(std::string_view s, std::array<uint8_t, 6>& mac) {
    unsigned v[6];
    std::string tmp(s);
    if (std::sscanf(tmp.c_str(), "%x:%x:%x:%x:%x:%x", &v[0], &v[1], &v[2], &v[3], &v[4], &v[5]) != 6) {
        return false;
    }
    for (int i = 0; i < 6; ++i) {
        if (v[i] > 255) {
            return false;
        }
        mac[static_cast<std::size_t>(i)] = static_cast<uint8_t>(v[i]);
    }
    return true;
}

inline bool parse_ip(std::string_view s, uint32_t& ip) {
    unsigned a = 0, b = 0, c = 0, d = 0;
    std::string tmp(s);
    if (std::sscanf(tmp.c_str(), "%u.%u.%u.%u", &a, &b, &c, &d) != 4 || a > 255 || b > 255 || c > 255 || d > 255) {
        return false;
    }
    ip = (a << 24) | (b << 16) | (c << 8) | d;
    return true;
}

inline std::string mac_str(const std::array<uint8_t, 6>& m) {
    return fmt("%02x:%02x:%02x:%02x:%02x:%02x", m[0], m[1], m[2], m[3], m[4], m[5]);
}
inline std::string ip_str(uint32_t ip) {
    return fmt("%u.%u.%u.%u", ip >> 24, (ip >> 16) & 255U, (ip >> 8) & 255U, ip & 255U);
}

inline const char* tif_name(exec::OuchTif t) {
    switch (t) {
        case exec::OuchTif::DAY: return "DAY";
        case exec::OuchTif::IOC: return "IOC";
        case exec::OuchTif::FOK: return "FOK";
        case exec::OuchTif::GTC: return "GTC";
        case exec::OuchTif::POST_ONLY: return "POST_ONLY";
    }
    return "?";
}

inline bool regions_intersect(CompareOp a_op, int64_t a, CompareOp b_op, int64_t b) {
    if (a_op == b_op) {
        return true;  // two half-lines in the same direction always overlap
    }
    // LE a  vs  GE b  -> overlap iff b <= a
    const int64_t le = a_op == CompareOp::LE ? a : b;
    const int64_t ge = a_op == CompareOp::GE ? a : b;
    return ge <= le;
}

}  // namespace detail

class RuleCompiler {
public:
    // ------------------------------------------------------------------ parse
    static bool parse(std::string_view text, RuleProgram& prog, std::vector<CompileError>& errs) {
        int line_no = 0;
        std::size_t pos = 0;
        std::string logical;
        int logical_line = 0;
        while (pos <= text.size()) {
            std::size_t nl = text.find('\n', pos);
            if (nl == std::string_view::npos) {
                nl = text.size();
            }
            std::string_view raw = text.substr(pos, nl - pos);
            pos = nl + 1;
            ++line_no;
            const std::size_t hash = raw.find('#');
            if (hash != std::string_view::npos) {
                raw = raw.substr(0, hash);
            }
            std::string_view t = trim(raw);
            bool cont = false;
            if (!t.empty() && t.back() == '\\') {
                cont = true;
                t = trim(t.substr(0, t.size() - 1));
            }
            if (logical.empty()) {
                logical_line = line_no;
            }
            if (!t.empty()) {
                if (!logical.empty()) {
                    logical.push_back(' ');
                }
                logical.append(t);
            }
            if (!cont && !logical.empty()) {
                parse_statement(logical, logical_line, prog, errs);
                logical.clear();
            }
            if (nl == text.size()) {
                break;
            }
        }
        return errs.empty();
    }

    // ------------------------------------------------------------------ validate
    // Assigns template ids / rule slots (declaration order when not explicit) and runs every
    // static check. The program is unchanged except for those assignments.
    static bool validate(RuleProgram& prog, std::vector<CompileError>& errs) {
        const std::size_t before = errs.size();
        if (prog.templates.size() > kNumTemplates) {
            errs.push_back({0, detail::fmt("too many templates: %zu > %u", prog.templates.size(), kHalNumTemplates)});
        }
        if (prog.rules.size() > kRulesPerBank) {
            errs.push_back({0, detail::fmt("bank capacity exceeded: %zu rules > %u", prog.rules.size(), kHalRulesPerBank)});
        }
        // template ids
        std::array<bool, kNumTemplates> tid_used{};
        for (auto& t : prog.templates) {
            if (t.id >= static_cast<int>(kNumTemplates)) {
                errs.push_back({t.line, detail::fmt("template '%s': id %d out of range", t.name.c_str(), t.id)});
            } else if (t.id >= 0) {
                if (tid_used[static_cast<std::size_t>(t.id)]) {
                    errs.push_back({t.line, detail::fmt("template '%s': duplicate id %d", t.name.c_str(), t.id)});
                }
                tid_used[static_cast<std::size_t>(t.id)] = true;
            }
        }
        for (auto& t : prog.templates) {
            if (t.id < 0) {
                for (std::size_t i = 0; i < kNumTemplates; ++i) {
                    if (!tid_used[i]) {
                        tid_used[i] = true;
                        t.id = static_cast<int>(i);
                        break;
                    }
                }
            }
            t.spec.template_id = static_cast<uint16_t>(t.id < 0 ? 0 : t.id);
        }
        for (std::size_t i = 0; i < prog.templates.size(); ++i) {
            for (std::size_t j = i + 1; j < prog.templates.size(); ++j) {
                if (prog.templates[i].name == prog.templates[j].name) {
                    errs.push_back({prog.templates[j].line, detail::fmt("duplicate template name '%s'", prog.templates[j].name.c_str())});
                }
            }
        }
        // rule slots
        std::array<bool, kRulesPerBank> slot_used{};
        for (auto& r : prog.rules) {
            if (r.slot >= static_cast<int>(kRulesPerBank)) {
                errs.push_back({r.line, detail::fmt("rule '%s': slot %d out of range", r.name.c_str(), r.slot)});
            } else if (r.slot >= 0) {
                if (slot_used[static_cast<std::size_t>(r.slot)]) {
                    errs.push_back({r.line, detail::fmt("rule '%s': duplicate slot %d", r.name.c_str(), r.slot)});
                }
                slot_used[static_cast<std::size_t>(r.slot)] = true;
            }
        }
        for (auto& r : prog.rules) {
            if (r.slot < 0) {
                for (std::size_t i = 0; i < kRulesPerBank; ++i) {
                    if (!slot_used[i]) {
                        slot_used[i] = true;
                        r.slot = static_cast<int>(i);
                        break;
                    }
                }
            }
        }
        for (std::size_t i = 0; i < prog.rules.size(); ++i) {
            for (std::size_t j = i + 1; j < prog.rules.size(); ++j) {
                if (prog.rules[i].name == prog.rules[j].name) {
                    errs.push_back({prog.rules[j].line, detail::fmt("duplicate rule name '%s'", prog.rules[j].name.c_str())});
                }
            }
        }
        // per-rule checks
        for (const auto& r : prog.rules) {
            const char* n = r.name.c_str();
            const TemplateDecl* t = find_template(prog, r.tmpl);
            if (t == nullptr) {
                errs.push_back({r.line, detail::fmt("rule '%s': unknown template '%s'", n, r.tmpl.c_str())});
            } else if (t->spec.instrument_id != r.instrument_id) {
                errs.push_back({r.line, detail::fmt("rule '%s': instrument %u != template '%s' instrument %u", n,
                                                    r.instrument_id, t->name.c_str(), t->spec.instrument_id)});
            }
            if (r.trigger_price <= 0) {
                errs.push_back({r.line, detail::fmt("rule '%s': trigger price must be > 0", n)});
            }
            if (r.order_qty <= 0) {
                errs.push_back({r.line, detail::fmt("rule '%s': order_qty must be > 0", n)});
            }
            if (r.min_qty < 0) {
                errs.push_back({r.line, detail::fmt("rule '%s': min_qty must be >= 0", n)});
            }
            if (r.quota < r.order_qty || r.quota <= 0) {
                errs.push_back({r.line, detail::fmt("rule '%s': quota %d cannot cover one order of %d", n, r.quota, r.order_qty)});
            }
            if (!r.one_shot && !r.allow_repeat) {
                errs.push_back({r.line, detail::fmt("rule '%s': one_shot=0 requires allow_repeat=1", n)});
            }
            const int64_t worst_px = r.trigger_price + r.price_offset;
            if (worst_px <= 0) {
                errs.push_back({r.line, detail::fmt("rule '%s': order price trigger%+d <= 0", n, r.price_offset)});
            }
            if (r.clordid_base == 0) {
                errs.push_back({r.line, detail::fmt("rule '%s': clordid base must be non-zero", n)});
            }
            if (const RiskLimits* lim = find_risk(prog, r.instrument_id)) {
                if (lim->max_order_qty > 0 && r.order_qty > lim->max_order_qty) {
                    errs.push_back({r.line, detail::fmt("rule '%s': order_qty %d > max_order_qty %d", n, r.order_qty, lim->max_order_qty)});
                }
                if (lim->band_hi > 0) {
                    if (r.trigger_price < lim->band_lo || r.trigger_price > lim->band_hi) {
                        errs.push_back({r.line, detail::fmt("rule '%s': trigger %lld outside band [%lld, %lld]", n,
                                                            static_cast<long long>(r.trigger_price), static_cast<long long>(lim->band_lo),
                                                            static_cast<long long>(lim->band_hi))});
                    }
                    // LE fires at prices <= trigger -> highest order price is trigger+offset;
                    // GE fires at prices >= trigger -> lowest order price is trigger+offset. The
                    // HW never fires outside the region, so these are the band-relevant bounds.
                    if (worst_px < lim->band_lo || worst_px > lim->band_hi) {
                        errs.push_back({r.line, detail::fmt("rule '%s': worst-case order price %lld outside band", n,
                                                            static_cast<long long>(worst_px))});
                    }
                }
            }
        }
        // quota vs headroom per instrument & side
        for (const auto& lim : prog.risk) {
            int64_t buy = 0;
            int64_t sell = 0;
            for (const auto& r : prog.rules) {
                const TemplateDecl* t = find_template(prog, r.tmpl);
                if (t == nullptr || r.instrument_id != lim.instrument_id) {
                    continue;
                }
                (t->spec.side == protocol::Side::BUY ? buy : sell) += r.quota;
            }
            if (lim.buy_headroom >= 0 && buy > lim.buy_headroom) {
                errs.push_back({lim.line, detail::fmt("instrument %u: HW buy quota %lld exceeds risk headroom %lld", lim.instrument_id,
                                                      static_cast<long long>(buy), static_cast<long long>(lim.buy_headroom))});
            }
            if (lim.sell_headroom >= 0 && sell > lim.sell_headroom) {
                errs.push_back({lim.line, detail::fmt("instrument %u: HW sell quota %lld exceeds risk headroom %lld", lim.instrument_id,
                                                      static_cast<long long>(sell), static_cast<long long>(lim.sell_headroom))});
            }
        }
        // conflicts
        for (std::size_t i = 0; i < prog.rules.size(); ++i) {
            for (std::size_t j = i + 1; j < prog.rules.size(); ++j) {
                const RuleSpec& a = prog.rules[i];
                const RuleSpec& b = prog.rules[j];
                if (a.instrument_id == b.instrument_id && a.watch == b.watch &&
                    detail::regions_intersect(a.op, a.trigger_price, b.op, b.trigger_price)) {
                    errs.push_back({b.line, detail::fmt("conflict: rules '%s' and '%s' watch overlapping price regions on instrument %u",
                                                        a.name.c_str(), b.name.c_str(), a.instrument_id)});
                }
                const uint64_t a_n = a.order_qty > 0 ? static_cast<uint64_t>(a.quota / a.order_qty) : 1;
                const uint64_t b_n = b.order_qty > 0 ? static_cast<uint64_t>(b.quota / b.order_qty) : 1;
                if (a.clordid_base < b.clordid_base + b_n && b.clordid_base < a.clordid_base + a_n) {
                    errs.push_back({b.line, detail::fmt("conflict: rules '%s' and '%s' have overlapping ClOrdID ranges",
                                                        a.name.c_str(), b.name.c_str())});
                }
            }
        }
        return errs.size() == before;
    }

    // ------------------------------------------------------------------ compile
    static bool compile(RuleProgram& prog, CompiledBank& out, std::vector<CompileError>& errs) {
        if (!validate(prog, errs)) {
            return false;
        }
        out = CompiledBank{};
        for (const auto& t : prog.templates) {
            const auto tid = static_cast<std::size_t>(t.id);
            out.templates[tid] = make_order_template(t.spec);
            out.template_used[tid] = true;
        }
        for (const auto& r : prog.rules) {
            HalTriggerRule& h = out.rules[static_cast<std::size_t>(r.slot)];
            h = HalTriggerRule{};
            h.instrument_id = r.instrument_id;
            h.rule_id = static_cast<uint16_t>(r.slot);
            h.template_id = static_cast<uint16_t>(find_template(prog, r.tmpl)->id);
            h.trigger_price_ticks = r.trigger_price;
            h.min_trigger_qty = r.min_qty;
            h.allocated_qty_quota = r.quota;
            h.consumed_qty = 0;
            h.enabled = 1;
            h.compare_op = static_cast<uint8_t>(r.op);
            h.trigger_side = static_cast<uint8_t>(r.watch);
            h.one_shot = r.one_shot ? 1 : 0;
            h.base_client_order_id = r.clordid_base;
            h.rule_epoch = r.epoch;
            h.order_qty = r.order_qty;
            h.order_price_offset = r.price_offset;
            h.fired_count = 0;
            ++out.rule_count;
        }
        return true;
    }

    // Convenience: text -> bank.
    static bool compile_text(std::string_view text, RuleProgram& prog, CompiledBank& out, std::vector<CompileError>& errs) {
        if (!parse(text, prog, errs)) {
            return false;
        }
        return compile(prog, out, errs);
    }

    // ------------------------------------------------------------------ disassemble
    static std::string disassemble(const CompiledBank& bank) {
        std::string s = "# llts rule bank (disassembled)\n";
        for (std::size_t i = 0; i < kNumTemplates; ++i) {
            if (!bank.template_used[i]) {
                continue;
            }
            const HalOrderTemplate& t = bank.templates[i];
            const uint8_t* f = t.frame_bytes;
            const uint8_t* ouch = f + kOrderPayloadOff + exec::kSoupHeaderSize;
            std::array<uint8_t, 6> dmac{};
            std::array<uint8_t, 6> smac{};
            std::memcpy(dmac.data(), f, 6);
            std::memcpy(smac.data(), f + 6, 6);
            const uint8_t* ip = f + kEthHdr;
            const uint8_t* tcp = ip + kIpv4Hdr;
            const protocol::Side side = md::wire_to_side(ouch[exec::OuchEnterOffsets::kSide]);
            s += detail::fmt("template t%u id=%u instrument=%u side=%s tif=%s order_type=%u stp=%u strategy=%u firm=%u",
                             static_cast<unsigned>(t.template_id), static_cast<unsigned>(t.template_id),
                             common::load_be32(ouch + exec::OuchEnterOffsets::kInstrumentId),
                             side == protocol::Side::BUY ? "BUY" : "SELL",
                             detail::tif_name(static_cast<exec::OuchTif>(ouch[exec::OuchEnterOffsets::kTif])),
                             static_cast<unsigned>(ouch[exec::OuchEnterOffsets::kOrderType]),
                             static_cast<unsigned>(ouch[exec::OuchEnterOffsets::kStpMode]),
                             static_cast<unsigned>(ouch[exec::OuchEnterOffsets::kStrategyId]),
                             common::load_be32(ouch + exec::OuchEnterOffsets::kFirmId));
            s += detail::fmt(" account=%llu", static_cast<unsigned long long>(common::load_be64(ouch + exec::OuchEnterOffsets::kAccountId)));
            s += " dst_mac=" + detail::mac_str(dmac) + " src_mac=" + detail::mac_str(smac);
            s += " src_ip=" + detail::ip_str(common::load_be32(ip + 12)) + " dst_ip=" + detail::ip_str(common::load_be32(ip + 16));
            s += detail::fmt(" src_port=%u dst_port=%u tcp_ack=%u ip_id=%u\n", common::load_be16(tcp), common::load_be16(tcp + 2),
                             common::load_be32(tcp + 8), common::load_be16(ip + 4));
        }
        for (std::size_t i = 0; i < kRulesPerBank; ++i) {
            const HalTriggerRule& r = bank.rules[i];
            if (r.enabled == 0) {
                continue;
            }
            s += detail::fmt(
                "rule r%zu slot=%zu instrument=%u watch=%s op=%s trigger=%lld min_qty=%d order_qty=%d offset=%d quota=%d "
                "template=t%u one_shot=%u allow_repeat=%u clordid=0x%llx epoch=%llu\n",
                i, i, r.instrument_id, r.trigger_side == 1 ? "ask" : "bid", r.compare_op == 1 ? ">=" : "<=",
                static_cast<long long>(r.trigger_price_ticks), r.min_trigger_qty, r.order_qty, r.order_price_offset,
                r.allocated_qty_quota, static_cast<unsigned>(r.template_id), static_cast<unsigned>(r.one_shot),
                r.one_shot != 0 ? 0U : 1U, static_cast<unsigned long long>(r.base_client_order_id),
                static_cast<unsigned long long>(r.rule_epoch));
        }
        return s;
    }

    static const TemplateDecl* find_template(const RuleProgram& prog, const std::string& name) {
        for (const auto& t : prog.templates) {
            if (t.name == name) {
                return &t;
            }
        }
        return nullptr;
    }
    static const RiskLimits* find_risk(const RuleProgram& prog, uint32_t inst) {
        for (const auto& r : prog.risk) {
            if (r.instrument_id == inst) {
                return &r;
            }
        }
        return nullptr;
    }

private:
    static std::string_view trim(std::string_view s) {
        while (!s.empty() && (s.front() == ' ' || s.front() == '\t' || s.front() == '\r')) {
            s.remove_prefix(1);
        }
        while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\r')) {
            s.remove_suffix(1);
        }
        return s;
    }

    static void parse_statement(const std::string& stmt, int line, RuleProgram& prog, std::vector<CompileError>& errs) {
        std::vector<std::string_view> tok;
        std::string_view sv(stmt);
        while (!sv.empty()) {
            const std::size_t sp = sv.find_first_of(" \t");
            std::string_view w = sv.substr(0, sp);
            if (!w.empty()) {
                tok.push_back(w);
            }
            if (sp == std::string_view::npos) {
                break;
            }
            sv.remove_prefix(sp + 1);
        }
        if (tok.empty()) {
            return;
        }
        const std::string_view kind = tok[0];
        std::size_t first_kv = 1;
        std::string name;
        if ((kind == "rule" || kind == "template") && tok.size() >= 2 && tok[1].find('=') == std::string_view::npos) {
            name = std::string(tok[1]);
            first_kv = 2;
        }
        auto bad = [&](std::string_view key, std::string_view val) {
            errs.push_back({line, detail::fmt("bad value for '%.*s': '%.*s'", static_cast<int>(key.size()), key.data(),
                                              static_cast<int>(val.size()), val.data())});
        };
        if (kind == "template") {
            TemplateDecl t;
            t.name = name;
            t.line = line;
            if (name.empty()) {
                errs.push_back({line, "template needs a name"});
            }
            for (std::size_t i = first_kv; i < tok.size(); ++i) {
                std::string_view k;
                std::string_view v;
                if (!split_kv(tok[i], k, v)) {
                    errs.push_back({line, detail::fmt("expected key=value, got '%.*s'", static_cast<int>(tok[i].size()), tok[i].data())});
                    continue;
                }
                int64_t n = 0;
                uint64_t u = 0;
                if (k == "id" && detail::parse_int(v, n) && n >= 0 && n < 65536) {
                    t.id = static_cast<int>(n);
                } else if (k == "instrument" && detail::parse_int(v, n) && n >= 0 && n <= 0xFFFFFFFFLL) {
                    t.spec.instrument_id = static_cast<uint32_t>(n);
                } else if (k == "side" && (v == "BUY" || v == "SELL")) {
                    t.spec.side = v == "BUY" ? protocol::Side::BUY : protocol::Side::SELL;
                } else if (k == "tif" && parse_tif(v, t.spec.tif)) {
                } else if (k == "order_type" && detail::parse_int(v, n) && n >= 0 && n <= 1) {
                    t.spec.order_type = static_cast<exec::OuchOrderType>(n);
                } else if (k == "stp" && detail::parse_int(v, n) && n >= 0 && n <= 2) {
                    t.spec.stp_mode = static_cast<exec::StpMode>(n);
                } else if (k == "strategy" && detail::parse_int(v, n) && n >= 0 && n <= 255) {
                    t.spec.strategy_id = static_cast<uint8_t>(n);
                } else if (k == "firm" && detail::parse_int(v, n) && n >= 0 && n <= 0xFFFFFFFFLL) {
                    t.spec.firm_id = static_cast<uint32_t>(n);
                } else if (k == "account" && detail::parse_u64(v, u)) {
                    t.spec.account_id = u;
                } else if (k == "dst_mac" && detail::parse_mac(v, t.spec.net.dst_mac)) {
                } else if (k == "src_mac" && detail::parse_mac(v, t.spec.net.src_mac)) {
                } else if (k == "src_ip" && detail::parse_ip(v, t.spec.net.src_ip)) {
                } else if (k == "dst_ip" && detail::parse_ip(v, t.spec.net.dst_ip)) {
                } else if (k == "src_port" && detail::parse_int(v, n) && n >= 0 && n < 65536) {
                    t.spec.net.src_port = static_cast<uint16_t>(n);
                } else if (k == "dst_port" && detail::parse_int(v, n) && n >= 0 && n < 65536) {
                    t.spec.net.dst_port = static_cast<uint16_t>(n);
                } else if (k == "tcp_ack" && detail::parse_int(v, n) && n >= 0 && n <= 0xFFFFFFFFLL) {
                    t.spec.net.tcp_ack = static_cast<uint32_t>(n);
                } else if (k == "ip_id" && detail::parse_int(v, n) && n >= 0 && n < 65536) {
                    t.spec.net.ip_id = static_cast<uint16_t>(n);
                } else {
                    bad(k, v);
                }
            }
            prog.templates.push_back(t);
        } else if (kind == "rule") {
            RuleSpec r;
            r.name = name;
            r.line = line;
            if (name.empty()) {
                errs.push_back({line, "rule needs a name"});
            }
            for (std::size_t i = first_kv; i < tok.size(); ++i) {
                std::string_view k;
                std::string_view v;
                if (!split_kv(tok[i], k, v)) {
                    errs.push_back({line, detail::fmt("expected key=value, got '%.*s'", static_cast<int>(tok[i].size()), tok[i].data())});
                    continue;
                }
                int64_t n = 0;
                uint64_t u = 0;
                const bool is_i32 = detail::parse_int(v, n) && n >= INT32_MIN && n <= INT32_MAX;
                if (k == "slot" && is_i32) {
                    r.slot = static_cast<int>(n);
                } else if (k == "instrument" && detail::parse_int(v, n) && n >= 0 && n <= 0xFFFFFFFFLL) {
                    r.instrument_id = static_cast<uint32_t>(n);
                } else if (k == "watch" && (v == "bid" || v == "ask")) {
                    r.watch = v == "ask" ? WatchSide::ASK : WatchSide::BID;
                } else if (k == "op" && (v == "<=" || v == ">=")) {
                    r.op = v == ">=" ? CompareOp::GE : CompareOp::LE;
                } else if (k == "trigger" && detail::parse_int(v, n)) {
                    r.trigger_price = n;
                } else if (k == "min_qty" && is_i32) {
                    r.min_qty = static_cast<int32_t>(n);
                } else if (k == "order_qty" && is_i32) {
                    r.order_qty = static_cast<int32_t>(n);
                } else if (k == "offset" && is_i32) {
                    r.price_offset = static_cast<int32_t>(n);
                } else if (k == "quota" && is_i32) {
                    r.quota = static_cast<int32_t>(n);
                } else if (k == "template") {
                    r.tmpl = std::string(v);
                } else if (k == "one_shot" && (v == "0" || v == "1")) {
                    r.one_shot = v == "1";
                } else if (k == "allow_repeat" && (v == "0" || v == "1")) {
                    r.allow_repeat = v == "1";
                } else if (k == "clordid" && detail::parse_u64(v, u)) {
                    r.clordid_base = u;
                } else if (k == "epoch" && detail::parse_u64(v, u)) {
                    r.epoch = u;
                } else {
                    bad(k, v);
                }
            }
            prog.rules.push_back(r);
        } else if (kind == "risk") {
            RiskLimits lim;
            lim.line = line;
            bool have_inst = false;
            for (std::size_t i = 1; i < tok.size(); ++i) {
                std::string_view k;
                std::string_view v;
                if (!split_kv(tok[i], k, v)) {
                    errs.push_back({line, "expected key=value"});
                    continue;
                }
                int64_t n = 0;
                if (k == "instrument" && detail::parse_int(v, n) && n >= 0 && n <= 0xFFFFFFFFLL) {
                    lim.instrument_id = static_cast<uint32_t>(n);
                    have_inst = true;
                } else if (k == "max_order_qty" && detail::parse_int(v, n) && n >= 0 && n <= INT32_MAX) {
                    lim.max_order_qty = static_cast<int32_t>(n);
                } else if (k == "band") {
                    const std::size_t dd = v.find("..");
                    int64_t lo = 0;
                    int64_t hi = 0;
                    if (dd == std::string_view::npos || !detail::parse_int(v.substr(0, dd), lo) ||
                        !detail::parse_int(v.substr(dd + 2), hi) || lo > hi) {
                        bad(k, v);
                    } else {
                        lim.band_lo = lo;
                        lim.band_hi = hi;
                    }
                } else if (k == "buy_headroom" && detail::parse_int(v, n) && n >= 0) {
                    lim.buy_headroom = n;
                } else if (k == "sell_headroom" && detail::parse_int(v, n) && n >= 0) {
                    lim.sell_headroom = n;
                } else {
                    bad(k, v);
                }
            }
            if (!have_inst) {
                errs.push_back({line, "risk needs instrument="});
            }
            prog.risk.push_back(lim);
        } else {
            errs.push_back({line, detail::fmt("unknown statement '%.*s'", static_cast<int>(kind.size()), kind.data())});
        }
    }

    static bool split_kv(std::string_view t, std::string_view& k, std::string_view& v) {
        const std::size_t eq = t.find('=');
        if (eq == std::string_view::npos || eq == 0) {
            return false;
        }
        k = t.substr(0, eq);
        v = t.substr(eq + 1);
        return true;
    }

    static bool parse_tif(std::string_view v, exec::OuchTif& out) {
        static constexpr exec::OuchTif kAll[] = {exec::OuchTif::DAY, exec::OuchTif::IOC, exec::OuchTif::FOK,
                                                 exec::OuchTif::GTC, exec::OuchTif::POST_ONLY};
        for (exec::OuchTif t : kAll) {
            if (v == detail::tif_name(t)) {
                out = t;
                return true;
            }
        }
        return false;
    }
};

// ------------------------------------------------------------------------------------------
// Golden reference: interprets the validated program at the semantic level (named rules,
// Phase 1 ItchDecoder for the market data, full TCP checksum recompute for the frames).
// ------------------------------------------------------------------------------------------
class GoldenInterpreter {
public:
    explicit GoldenInterpreter(HalOutputSink* sink) noexcept : sink_(sink) {}

    void set_templates(const std::vector<TemplateDecl>& t) { templates_ = t; }
    void configure(uint32_t wd_timeout, uint32_t tcp_seq, uint16_t udp_port) noexcept {
        wd_timeout_ = wd_timeout;
        tcp_seq_ = tcp_seq;
        udp_port_ = udp_port;
        session_latched_ = false;
        last_mold_seq_ = contig_mold_seq_ = 0;
    }
    void set_arm(bool a) noexcept { set_arm_kill(a, kill_); }
    void set_kill(bool k) noexcept { set_arm_kill(arm_, k); }
    void heartbeat() noexcept { wd_count_ = 0; }

    // Install a freshly validated program as the new active bank.
    void install(const RuleProgram& prog) {
        live_.clear();
        for (const auto& r : prog.rules) {
            live_.push_back(LiveRule{r, 0, 0, true});
        }
        std::sort(live_.begin(), live_.end(), [](const LiveRule& a, const LiveRule& b) { return a.spec.slot < b.spec.slot; });
        bank_ ^= 1U;
        ++version_;
        audit(protocol::HwAuditCode::BANK_COMMIT, audit_rule_key(version_, kHalBankCommitRule), last_mold_seq_,
              static_cast<int64_t>(contig_mold_seq_), 0, 0, static_cast<uint8_t>(bank_));
    }

    void tick(uint32_t n) noexcept {
        for (uint32_t i = 0; i < n; ++i) {
            now_ += kHalTickNs;
            ++wd_count_;
            if (arm_ && !tripped_ && wd_timeout_ != 0 && wd_count_ >= wd_timeout_) {
                tripped_ = true;
                audit(protocol::HwAuditCode::WATCHDOG_TRIP, 0, 0, 0, 0, 0, 0);
            }
        }
    }

    void on_frame(const uint8_t* p, std::size_t len) {
        if (len < kEthHdr + kIpv4Hdr + kUdpHdr + kMoldHdr) {
            return;
        }
        if (common::load_be16(p + 12) != 0x0800 || p[kEthHdr + 9] != 17) {
            return;
        }
        const uint8_t* udp = p + kEthHdr + kIpv4Hdr;
        if (common::load_be16(udp + 2) != udp_port_) {
            return;
        }
        const uint8_t* mold = udp + kUdpHdr;
        if (session_latched_ && std::memcmp(mold, expected_session_.data(), expected_session_.size()) != 0) {
            return;
        }
        const uint64_t mseq = common::load_be64(mold + 10);
        const uint16_t mcnt = common::load_be16(mold + 18);
        if (mseq == 0 || mcnt == 0 || mcnt == 0xFFFFU) {
            return;
        }
        if (!session_latched_) {
            std::memcpy(expected_session_.data(), mold, expected_session_.size());
            session_latched_ = true;
        }
        const uint64_t seq_end = mseq + static_cast<uint64_t>(mcnt) - 1ULL;
        if (seq_end > last_mold_seq_) {
            last_mold_seq_ = seq_end;
        }
        if (mseq <= contig_mold_seq_ + 1ULL && seq_end > contig_mold_seq_) {
            contig_mold_seq_ = seq_end;
        }
        if (len < kEthHdr + kIpv4Hdr + kUdpHdr + kMoldHdr + 2) {
            return;
        }
        if (mcnt != 1) {
            return;
        }
        const std::size_t msg_len = common::load_be16(mold + 20);
        const std::size_t avail = len - (kEthHdr + kIpv4Hdr + kUdpHdr + kMoldHdr + 2);
        if (msg_len != md::kItchAddOrderSize || avail < msg_len) {
            return;
        }
        md::ItchDecoded d;
        if (md::ItchDecoder::decode(mold + 22, msg_len, d) != md::ItchDecodeStatus::OK ||
            d.type != md::ItchMsgType::ADD_ORDER) {
            return;
        }
        const md::ItchAddOrder& a = d.add_order;
        LiveRule* hit = nullptr;
        for (auto& lr : live_) {
            const RuleSpec& r = lr.spec;
            if (!lr.enabled || r.instrument_id != a.instrument_id) {
                continue;
            }
            const protocol::Side want = r.watch == WatchSide::ASK ? protocol::Side::SELL : protocol::Side::BUY;
            const bool px = r.op == CompareOp::GE ? a.price_ticks >= r.trigger_price : a.price_ticks <= r.trigger_price;
            if (a.side == want && px && static_cast<int64_t>(a.shares) >= r.min_qty) {
                hit = &lr;
                break;
            }
        }
        if (hit == nullptr) {
            return;
        }
        const RuleSpec& r = hit->spec;
        const TemplateDecl* t = nullptr;
        for (const auto& td : templates_) {
            if (td.name == r.tmpl) {
                t = &td;
            }
        }
        const uint64_t clordid = r.clordid_base + hit->fired;
        const int64_t px = a.price_ticks + r.price_offset;
        uint8_t reasons = 0;
        reasons |= arm_ ? 0 : kHalBlockDisarmed;
        reasons |= kill_ ? kHalBlockKilled : 0;
        reasons |= tripped_ ? kHalBlockWatchdog : 0;
        reasons |= (static_cast<int64_t>(hit->consumed) + r.order_qty > r.quota) ? kHalBlockQuota : 0;
        reasons |= t == nullptr ? kHalBlockBadTemplate : 0;
        const uint64_t key = audit_rule_key(version_, static_cast<uint16_t>(r.slot));
        if (reasons != 0) {
            audit(protocol::HwAuditCode::RISK_BLOCKED, key, clordid, px, r.order_qty, a.instrument_id, reasons);
            return;
        }
        hit->consumed += r.order_qty;
        ++hit->fired;
        if (r.one_shot) {
            hit->enabled = false;
        }
        uint8_t frame[kOrderFrameLen];
        build_order_frame(t->spec, clordid, static_cast<uint32_t>(r.order_qty), px, tcp_seq_, frame);
        tcp_seq_ += static_cast<uint32_t>(exec::OuchEnterOrderTemplate::kFramedSize);
        if (sink_ != nullptr) {
            sink_->on_tx_frame(frame, kOrderFrameLen);
        }
        audit(protocol::HwAuditCode::RULE_FIRED, key, clordid, px, r.order_qty, a.instrument_id, static_cast<uint8_t>(bank_));
    }

private:
    struct LiveRule {
        RuleSpec spec;
        int32_t consumed;
        uint32_t fired;
        bool enabled;
    };

    void set_arm_kill(bool a, bool k) noexcept {
        if (k && !kill_) {
            audit(protocol::HwAuditCode::KILL_ASSERTED, 0, 0, 0, 0, 0, 0);
        }
        if (a && !arm_) {
            tripped_ = false;
            wd_count_ = 0;
        }
        arm_ = a;
        kill_ = k;
    }

    void audit(protocol::HwAuditCode code, uint64_t key, uint64_t clordid, int64_t px, int32_t qty, uint32_t inst,
               uint8_t flags) noexcept {
        protocol::HwAuditEvent e{};
        e.header = protocol::EventHeader{++seq_, now_, static_cast<uint16_t>(protocol::EventType::HW_AUDIT), 0,
                                         kHalAuditSrcId, protocol::kSchemaVersion, 1};
        e.hw_ts_ns = now_;
        e.trigger_rule_id = key;
        e.client_order_id = clordid;
        e.price_ticks = px;
        e.qty = qty;
        e.instrument_id = static_cast<uint16_t>(inst);
        e.audit_code = static_cast<uint8_t>(code);
        e.hw_flags = flags;
        if (sink_ != nullptr) {
            sink_->on_audit(e);
        }
    }

    HalOutputSink* sink_;
    std::vector<TemplateDecl> templates_;
    std::vector<LiveRule> live_;
    bool arm_{false};
    bool kill_{false};
    bool tripped_{false};
    uint32_t wd_timeout_{kHalWdTimeoutDefault};
    uint64_t wd_count_{0};
    uint32_t tcp_seq_{0};
    uint16_t udp_port_{static_cast<uint16_t>(kIngUdpPortDefault)};
    uint32_t bank_{0};
    uint32_t version_{0};
    uint64_t now_{0};
    uint64_t seq_{0};
    uint64_t last_mold_seq_{0};
    uint64_t contig_mold_seq_{0};
    bool session_latched_{false};
    std::array<uint8_t, 10> expected_session_{};
};

}  // namespace llts::hal
