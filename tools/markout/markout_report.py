#!/usr/bin/env python3
"""Phase 6 markout / adverse-selection report (pure Python, no third-party deps).

Reads the per-fill CSV written by `llts_backtest study` (DIR/fills.csv) and produces:
  * markout curves (SVG) grouped by queue model, by latency, and by side x liquidity x strategy
  * a markdown summary (adverse selection per group, volume-weighted, ticks/share)

Usage:
  python3 tools/markout/markout_report.py --fills DIR/fills.csv --out-dir website/public/phase6 \
      [--md-out DIR/markout_summary.md]

markout(h) = side * (mid(t+h) - fill_px), side = +1 buy / -1 sell, ticks per share, positive = good.
"""
import argparse
import csv
import math
import os
from collections import defaultdict

HORIZONS = ["0", "100us", "1ms", "10ms", "100ms", "1s"]

# Reference categorical palette (dataviz skill palette.md, light mode), fixed order.
CAT = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]
# Sequential single hue (blue), light -> dark, for ordered magnitudes (latency).
SEQ = ["#9ec5f4", "#6ea6eb", "#4189e0", "#257de0", "#1b5fae", "#123f75"]
TEXT1, TEXT2, GRID, SURFACE = "#191919", "#666666", "#e6e6e6", "#ffffff"


class Agg:
    __slots__ = ("fills", "qty", "edge", "mo", "mo_qty", "mo_sq", "mo_n")

    def __init__(self):
        self.fills = 0
        self.qty = 0
        self.edge = 0.0
        self.mo = [0.0] * len(HORIZONS)
        self.mo_qty = [0] * len(HORIZONS)
        self.mo_sq = [0.0] * len(HORIZONS)
        self.mo_n = [0] * len(HORIZONS)

    def add(self, row):
        q = int(row["qty"])
        self.fills += 1
        self.qty += q
        self.edge += float(row["edge"]) * q
        for i, h in enumerate(HORIZONS):
            v = row["mo_" + h]
            if v != "":
                x = float(v)
                self.mo[i] += x * q
                self.mo_qty[i] += q
                self.mo_sq[i] += x * x
                self.mo_n[i] += 1

    def markout(self, i):
        return self.mo[i] / self.mo_qty[i] if self.mo_qty[i] else float("nan")

    def stderr(self, i):  # per-fill standard error (unweighted), for honesty in the table
        n = self.mo_n[i]
        if n < 2:
            return float("nan")
        mean = self.mo[i] / self.mo_qty[i]
        var = max(self.mo_sq[i] / n - mean * mean, 0.0)
        return math.sqrt(var / n)

    def edge_ticks(self):
        return self.edge / self.qty if self.qty else float("nan")


def load(path):
    groups = defaultdict(Agg)
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            keys = [
                (row["strategy"], row["venue"], row["latency"], "all"),
                (row["strategy"], row["venue"], row["latency"], row["side"] + "/" + row["liquidity"]),
                (row["strategy"], row["venue"], row["latency"], row["liquidity"]),
            ]
            for k in keys:
                groups[k].add(row)
    return groups


def svg_line_chart(path, title, subtitle, series, y_label="markout (ticks / share)"):
    """series: list of (label, color, [y per horizon]). Static SVG; legend + direct end labels."""
    W, H = 760, 420
    ml, mr, mt, mb = 70, 150, 64, 56
    pw, ph = W - ml - mr, H - mt - mb
    ys = [y for _, _, vals in series for y in vals if not math.isnan(y)]
    lo, hi = min(ys + [0.0]), max(ys + [0.0])
    pad = (hi - lo) * 0.08 or 0.5
    lo, hi = lo - pad, hi + pad
    step = nice_step((hi - lo) / 6)
    lo = math.floor(lo / step) * step
    hi = math.ceil(hi / step) * step

    def X(i):
        return ml + pw * i / (len(HORIZONS) - 1)

    def Y(v):
        return mt + ph * (hi - v) / (hi - lo)

    out = [f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
           f'font-family="-apple-system, Segoe UI, Helvetica, Arial, sans-serif" role="img" aria-label="{esc(title)}">',
           f'<rect width="{W}" height="{H}" fill="{SURFACE}"/>',
           f'<text x="{ml}" y="26" font-size="16" font-weight="600" fill="{TEXT1}">{esc(title)}</text>',
           f'<text x="{ml}" y="46" font-size="12" fill="{TEXT2}">{esc(subtitle)}</text>']
    v = lo
    while v <= hi + 1e-9:
        y = Y(v)
        stroke = "#b3b3b3" if abs(v) < 1e-9 else GRID
        out.append(f'<line x1="{ml}" x2="{ml + pw}" y1="{y:.1f}" y2="{y:.1f}" stroke="{stroke}" stroke-width="1"/>')
        out.append(f'<text x="{ml - 8}" y="{y + 4:.1f}" font-size="11" text-anchor="end" fill="{TEXT2}">{v:.2f}</text>')
        v += step
    for i, h in enumerate(HORIZONS):
        out.append(f'<text x="{X(i):.1f}" y="{mt + ph + 20}" font-size="11" text-anchor="middle" fill="{TEXT2}">'
                   f'+{h}</text>')
    out.append(f'<text x="{ml + pw / 2}" y="{H - 12}" font-size="12" text-anchor="middle" fill="{TEXT2}">'
               f'horizon after fill</text>')
    out.append(f'<text transform="translate(18,{mt + ph / 2}) rotate(-90)" font-size="12" text-anchor="middle" '
               f'fill="{TEXT2}">{esc(y_label)}</text>')
    # lines
    ends = []
    for label, color, vals in series:
        pts = [(X(i), Y(y)) for i, y in enumerate(vals) if not math.isnan(y)]
        if not pts:
            continue
        d = " ".join(f"{'M' if k == 0 else 'L'}{x:.1f},{y:.1f}" for k, (x, y) in enumerate(pts))
        out.append(f'<path d="{d}" fill="none" stroke="{color}" stroke-width="2" stroke-linejoin="round"/>')
        for (x, y), val in zip(pts, [y for y in vals if not math.isnan(y)]):
            out.append(f'<circle cx="{x:.1f}" cy="{y:.1f}" r="4" fill="{color}" stroke="{SURFACE}" stroke-width="2">'
                       f'<title>{esc(label)}: {val:+.3f} ticks</title></circle>')
        ends.append([pts[-1][1], label, color])
    # direct end labels, de-collided
    ends.sort()
    for k in range(1, len(ends)):
        if ends[k][0] - ends[k - 1][0] < 14:
            ends[k][0] = ends[k - 1][0] + 14
    for y, label, color in ends:
        out.append(f'<rect x="{ml + pw + 10}" y="{y - 5:.1f}" width="10" height="10" rx="2" fill="{color}"/>')
        out.append(f'<text x="{ml + pw + 25}" y="{y + 4:.1f}" font-size="12" fill="{TEXT1}">{esc(label)}</text>')
    out.append("</svg>")
    with open(path, "w") as f:
        f.write("\n".join(out) + "\n")


def nice_step(raw):
    if raw <= 0:
        return 0.25
    e = 10 ** math.floor(math.log10(raw))
    for m in (1, 2, 2.5, 5, 10):
        if raw <= m * e:
            return m * e
    return 10 * e


def esc(s):
    return str(s).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace('"', "&quot;")


def curve(g, key):
    a = g.get(key)
    return [a.markout(i) for i in range(len(HORIZONS))] if a else [float("nan")] * len(HORIZONS)


def fmt(x, nd=3):
    return "—" if x is None or (isinstance(x, float) and math.isnan(x)) else f"{x:+.{nd}f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--fills", required=True)
    ap.add_argument("--out-dir", required=True)
    ap.add_argument("--md-out", default=None)
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    g = load(args.fills)

    venues = ["full", "L3", "L2-front", "L2-prorata", "L2-back"]
    vlabel = {"full": "full (true impact)", "L3": "L3 exact queue", "L2-front": "L2 cancel=front",
              "L2-prorata": "L2 cancel=prorata", "L2-back": "L2 cancel=back"}
    for lat in ("zero", "measured"):
        svg_line_chart(os.path.join(args.out_dir, f"mm_markout_queue_{lat}.svg"),
                       f"Market maker markout by queue model — latency: {lat}",
                       "volume-weighted, all fills; same recording, same strategy code",
                       [(vlabel[v], CAT[i], curve(g, ("mm", v, lat, "all"))) for i, v in enumerate(venues)])
    lats = ["zero", "1us", "10us", "100us", "1ms"]
    svg_line_chart(os.path.join(args.out_dir, "mm_markout_latency.svg"),
                   "Market maker markout vs one-way latency (L3 queue model)",
                   "constant one-way latency on md, order and exec paths",
                   [(f"latency {l}", SEQ[i + 1 if i < 5 else 5], curve(g, ("mm", "L3", l, "all")))
                    for i, l in enumerate(lats)])
    svg_line_chart(os.path.join(args.out_dir, "markout_by_liquidity.svg"),
                   "Adverse selection: passive vs aggressive fills (L3, measured latency)",
                   "MM passive / MM aggressive (latency-induced crosses) / imbalance taker",
                   [("MM passive", CAT[0], curve(g, ("mm", "L3", "measured", "passive"))),
                    ("MM aggressive", CAT[1], curve(g, ("mm", "L3", "measured", "aggressive"))),
                    ("taker aggressive", CAT[2], curve(g, ("taker", "L3", "measured", "aggressive")))])

    lines = ["| strategy | venue | latency | group | fills | qty | edge | +1ms | +10ms | +100ms | +1s (± s.e.) |",
             "| :--- | :--- | :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |"]
    order = sorted(g.keys(), key=lambda k: (k[0], ["zero", "1us", "10us", "100us", "1ms", "measured"].index(k[2])
                                            if k[2] in ["zero", "1us", "10us", "100us", "1ms", "measured"] else 9,
                                            venues.index(k[1]) if k[1] in venues else 9, k[3]))
    for k in order:
        if k[3] not in ("all", "buy/passive", "sell/passive", "buy/aggressive", "sell/aggressive"):
            continue
        a = g[k]
        lines.append(f"| {k[0]} | {k[1]} | {k[2]} | {k[3]} | {a.fills} | {a.qty} | {fmt(a.edge_ticks())} | "
                     f"{fmt(a.markout(2))} | {fmt(a.markout(3))} | {fmt(a.markout(4))} | "
                     f"{fmt(a.markout(5))} (±{a.stderr(5):.3f}) |")
    md = "\n".join(lines) + "\n"
    if args.md_out:
        with open(args.md_out, "w") as f:
            f.write(md)
    print(md)
    print("wrote SVGs to", args.out_dir)


if __name__ == "__main__":
    main()
