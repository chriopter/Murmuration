#!/usr/bin/env python3
"""Draws docs/performance.svg for the README: scaling by node count beside one node against plain SQLite.

Same look as the other README pictures (dashed frames, Inter, purple/blue/amber, light and dark in one file).
Run from the repo root: python3 docs/bench/charts.py
"""
import json, pathlib

BENCH = pathlib.Path(__file__).parent
OUT = BENCH.parent / "performance.svg"

# Yos/s through the whole mesh (Yo hub, mixed route, 0 errors in every point shown).
SCALING = [
    ("Hetzner", "c1", [(1, 2398), (2, 5164), (4, 9548), (8, 15874)]),
    ("local", "c2", [(1, 3523), (2, 7610), (4, 13742), (8, 21064)]),
    ("Lightsail", "c3", [(1, 1353), (2, 3216), (3, 4332)]),
]
# (label, plain operation, Murmur operation) in vanilla-vs-murmur.json
PAIRS = [
    ("read by id", "plain row get", "Murmur get"),
    ("write, one by one", "plain single", "Murmur single"),
    ("write, 64 at once", "plain grouped 64", "Murmur concurrent 64"),
]

STYLE = """<style>
.frame{fill:#f6f8fa;stroke:#c9c2d6;stroke-width:1.5;stroke-dasharray:6 5} .fl{font-size:12px;font-weight:700;fill:#6a6178;letter-spacing:.06em}
.h{font-size:15px;font-weight:700;fill:#1d1824} .s{font-size:12.5px;fill:#4a4258} .t{font-size:11.5px;fill:#6a6178}
.v{font-size:12px;font-weight:700;fill:#1d1824} .big{font-size:20px;font-weight:700;fill:#1d1824}
.grid{stroke:#e4dfec;stroke-width:1} .axis{stroke:#c9c2d6;stroke-width:1.5}
.c1{stroke:#3f7cab;fill:#3f7cab} .c2{stroke:#8a5cc4;fill:#8a5cc4} .c3{stroke:#c58a2c;fill:#c58a2c} .sq{fill:#c9c2d6}
.lin{stroke:#6a6178;stroke-width:1.5;stroke-dasharray:5 5;fill:none} .dot{stroke:#f6f8fa;stroke-width:2}
@media (prefers-color-scheme: dark) {
.frame{fill:#0d1117;stroke:#3d3550} .fl,.t{fill:#a89eb8} .h,.v,.big{fill:#ece6f3} .s{fill:#bdb3cc}
.grid{stroke:#231f2c} .axis{stroke:#3d3550} .lin{stroke:#a89eb8}
.c1{stroke:#6fa8d0;fill:#6fa8d0} .c2{stroke:#c79bf0;fill:#c79bf0} .c3{stroke:#e3a84c;fill:#e3a84c} .sq{fill:#5a5070} .dot{stroke:#0d1117} }
</style>"""


def k(n):
    return f"{n/1000:.0f}k" if n >= 10000 else f"{n/1000:.1f}k"


def scaling(x0, y0, w, h):
    o = [f'<rect class="frame" x="{x0}" y="{y0}" width="{w}" height="{h}" rx="14"/>',
         f'<text class="fl" x="{x0+16}" y="{y0+22}">STRAY WITH PARITY (2 COPIES, 2 ZONES) · ROWS/S BY NODES</text>']
    L, R, T, B = x0 + 52, x0 + w - 118, y0 + 48, y0 + h - 62
    nmax, ymax = 8, 30000
    X = lambda n: L + (n - 1) / (nmax - 1) * (R - L)
    Y = lambda v: B - v / ymax * (B - T)
    for v in range(0, ymax + 1, 6000):
        o.append(f'<line class="grid" x1="{L}" x2="{R}" y1="{Y(v):.1f}" y2="{Y(v):.1f}"/>')
        o.append(f'<text class="t" x="{L-8}" y="{Y(v)+4:.1f}" text-anchor="end">{k(v) if v else 0}</text>')
    o.append(f'<line class="axis" x1="{L}" x2="{R}" y1="{B}" y2="{B}"/>')
    for n in (1, 2, 4, 8):
        o.append(f'<text class="t" x="{X(n):.1f}" y="{B+17}" text-anchor="middle">{n}</text>')
    o.append(f'<text class="t" x="{R+14}" y="{B+17}">nodes</text>')
    # one linear guide per series, drawn first so the measured lines sit on top
    for _, c, pts in SCALING:
        b, n = pts[0][1], pts[-1][0]
        o.append(f'<line class="lin" x1="{X(1):.1f}" y1="{Y(b):.1f}" x2="{X(n):.1f}" y2="{Y(b*n):.1f}"/>')
    labels = []
    for name, c, pts in SCALING:
        d = " ".join(f'{"M" if i == 0 else "L"}{X(n):.1f},{Y(v):.1f}' for i, (n, v) in enumerate(pts))
        o.append(f'<path class="{c}" d="{d}" fill="none" stroke-width="3" stroke-linejoin="round" style="fill:none"/>')
        for n, v in pts:
            o.append(f'<circle class="{c} dot" cx="{X(n):.1f}" cy="{Y(v):.1f}" r="5"/>')
        n, v = pts[-1]
        labels.append([Y(v), X(n), name, c, v, v / (pts[0][1] * n)])
    labels.sort()
    for i in range(1, len(labels)):
        labels[i][0] = max(labels[i][0], labels[i - 1][0] + 36)
    for ly, lx, name, c, v, eff in labels:
        tx = R + 14 if lx >= R - 1 else lx + 12
        o.append(f'<text class="v" x="{tx:.1f}" y="{ly:.1f}"><tspan class="{c}" style="stroke:none">●</tspan> {name}</text>')
        o.append(f'<text class="t" x="{tx:.1f}" y="{ly+15:.1f}">{k(v)}/s · {eff:.0%} linear</text>')
    o.append(f'<line class="lin" x1="{L+4}" x2="{L+28}" y1="{T+4}" y2="{T+4}"/><text class="t" x="{L+34}" y="{T+8}">perfectly linear from one node</text>')
    o.append(f'<text class="t" x="{x0+16}" y="{y0+h-12}">Synced writes go through the leader and do not grow with nodes.</text>')
    return o


def sqlite(x0, y0, w, h):
    data = json.loads((BENCH / "vanilla-vs-murmur.json").read_text())
    rows = {m["operation"]: m for m in data["plain"] + data["no_parity"]}
    o = [f'<rect class="frame" x="{x0}" y="{y0}" width="{w}" height="{h}" rx="14"/>',
         f'<text class="fl" x="{x0+16}" y="{y0+22}">ONE NODE · STRAY WITHOUT PARITY VS SQLITE</text>',
         f'<rect class="sq" x="{x0+16}" y="{y0+36}" width="10" height="10" rx="2"/><text class="t" x="{x0+31}" y="{y0+45}">SQLite</text>',
         f'<rect class="c1" x="{x0+84}" y="{y0+36}" width="10" height="10" rx="2"/><text class="t" x="{x0+99}" y="{y0+45}">Murmur</text>']
    vmax = max(rows[p]["ops_per_s"] for _, p, _ in PAIRS)
    bw = w - 32 - 120
    for i, (label, p, m) in enumerate(PAIRS):
        y = y0 + 68 + i * 72
        pv, mv = rows[p]["ops_per_s"], rows[m]["ops_per_s"]
        o.append(f'<text class="h" x="{x0+16}" y="{y+12}" style="font-size:13px">{label}</text>')
        o.append(f'<text class="big" x="{x0+w-16}" y="{y+40}" text-anchor="end">{mv/pv:.0%}</text>')
        for j, (v, c) in enumerate([(pv, "sq"), (mv, "c1")]):
            by = y + 20 + j * 19
            bwid = max(v / vmax * bw, 3)
            o.append(f'<rect class="{c}" x="{x0+16}" y="{by}" width="{bwid:.1f}" height="14" rx="4"/>')
            o.append(f'<text class="t" x="{x0+16+bwid+6:.1f}" y="{by+11}">{k(v)}/s</text>')
    par = {m["operation"]: m for m in data["three_node_parity"]}
    sw = par["Murmur single"]["ops_per_s"] / rows["plain single"]["ops_per_s"]
    cw = par["Murmur concurrent 64"]["ops_per_s"] / rows["plain grouped 64"]["ops_per_s"]
    o.append(f'<text class="t" x="{x0+16}" y="{y0+h-28}">With 3 copies the writer also ships them:</text>')
    o.append(f'<text class="t" x="{x0+16}" y="{y0+h-12}">one by one {sw:.0%}, 64 at once {cw:.0%} of SQLite.</text>')
    return o


if __name__ == "__main__":
    W, H = 946, 360
    body = scaling(12, 12, 560, 336) + sqlite(584, 12, 350, 336)
    alt = ("Left: stray rows with parity (2 copies) per second by node count, close to the linear guide: Hetzner 2.4k to 15.9k from 1 to 8 nodes, "
           "local 3.5k to 21k, Lightsail 1.4k to 4.3k from 1 to 3. Synced writes go through the leader and do not grow with nodes. Right: one node, stray without parity, against plain SQLite: "
           "read by id 92 %, single writes 86 %, 64 concurrent writes 73 %.")
    OUT.write_text(f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
                   f'font-family="Inter, -apple-system, Segoe UI, Helvetica, Arial, sans-serif" role="img" aria-label="{alt}">\n'
                   f'{STYLE}\n{"".join(body)}\n</svg>\n')
    print(OUT)
