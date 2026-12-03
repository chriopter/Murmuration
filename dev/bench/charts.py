#!/usr/bin/env python3
"""Draws dev/img/performance.svg for the README, in the style of dev/img/example-18.svg:
one row per mode (stray with parity, stray without parity, synced), each with its chart and its config.

Run from the repo root: python3 dev/bench/charts.py
"""
import json, pathlib

BENCH = pathlib.Path(__file__).parent
OUT = BENCH.parent / "img" / "performance.svg"

# Yo hub on Hetzner (2 vCPU per node), stray rows with parity.nodes = 2 in 2 zones, constant load per node,
# 0 errors in every point. Murmur 6699dd1, send-only, each step measured twice: (nodes, first, second).
PASSES = [(4, 6550, 6397), (8, 13107, 12830), (12, 17938, 17078), (16, 23183, 22146)]
SCALING = [(n, (a + b) // 2) for n, a, b in PASSES]
PAIRS = [  # (label, plain operation, Murmur operation) in vanilla-vs-murmur.json
    ("read by id", "plain row get", "Murmur get"),
    ("write, one by one", "plain single", "Murmur single"),
    ("write, 64 at once", "plain grouped 64", "Murmur concurrent 64"),
]

STYLE = """<style>
.bg{fill:#ffffff;stroke:#d0d7de} .h{font-size:14px;font-weight:700;fill:#1d1824}
.rn{font:700 17px ui-monospace,Menlo,Consolas,monospace;fill:#1d1824} .d{font-size:14px;fill:#4a4258} .t{font-size:12px;fill:#6a6178}
.synt{font-size:13.5px;font-weight:700;fill:#8a5cc4} .strt{font-size:13.5px;font-weight:700;fill:#c58a2c}
.sep{stroke:#d8d2e2;stroke-width:1} .grid{stroke:#ece8f1;stroke-width:1} .axis{stroke:#c9c2d6;stroke-width:1.4}
.code{fill:#f6f8fa;stroke:#d0d7de} .cfg{font:12.5px ui-monospace,Menlo,Consolas,monospace;fill:#1d1824} .tk{fill:#8a5cc4} .ky{fill:#1d1824} .strv,.numv{fill:#0a5fb4} .cm{fill:#8a8494;font-style:italic}
.str{fill:#c58a2c} .strl{fill:none;stroke:#c58a2c;stroke-width:3;stroke-linejoin:round} .lin{fill:none;stroke:#8a8494;stroke-width:1.5;stroke-dasharray:5 5}
.sq{fill:#c9c2d6} .dot{fill:#c58a2c;stroke:#ffffff;stroke-width:2} .big{font-size:19px;font-weight:700;fill:#1d1824} .v{font-size:12px;font-weight:700;fill:#1d1824}
@media (prefers-color-scheme: dark) {
.bg{fill:#0d1117;stroke:#30363d} .h,.rn,.ky,.cfg,.big,.v{fill:#ece6f3} .d{fill:#bdb3cc} .t{fill:#a89eb8} .sep{stroke:#30363d} .grid{stroke:#1c2129} .axis{stroke:#3d3550}
.synt,.tk{fill:#c79bf0} .strt{fill:#e3a84c} .code{fill:#161b22;stroke:#30363d} .strv,.numv{fill:#79c0ff} .cm{fill:#8b949e}
.str{fill:#e3a84c} .strl{stroke:#e3a84c} .lin{stroke:#8b949e} .sq{fill:#4a4258} .dot{fill:#e3a84c;stroke:#0d1117} }
</style>"""

W = 878
LX, KW, CX, CW = 22, 270, 330, 532  # left third: label with its config below; right two thirds: chart


def k(n):
    return f"{n/1000:.0f}k" if n >= 10000 else f"{n/1000:.1f}k"


def config(y, lines):
    h = 14 + 18 * len(lines)
    o = [f'<rect class="code" x="{LX}" y="{y}" width="{KW}" height="{h}" rx="6"/>']
    for i, line in enumerate(lines):
        o.append(f'<text class="cfg" x="{LX+12}" y="{y+22+18*i}">{line}</text>')
    return o


def label(y, name, tag, tagcls, lines):
    o = [f'<text class="rn" x="{LX}" y="{y}">{name}</text>',
         f'<text class="{tagcls}" x="{LX + 10.5*len(name) + 8:.0f}" y="{y}">{tag}</text>']
    for i, line in enumerate(lines):
        o.append(f'<text class="d" x="{LX}" y="{y+20+18*i}">{line}</text>')
    return o


def scaling(y0):
    o = label(y0 + 30, "message", "stray + parity", "strt",
              ["2 copies in 2 zones. The write", "is local, copies follow. More", "nodes take more, a bit below", "linear (dashed)"])
    o += config(y0 + 122, ['<tspan class="tk">[tables.message]</tspan>',
                          '<tspan class="ky">type</tspan> = <tspan class="strv">"stray"</tspan>',
                          '<tspan class="ky">parity.nodes</tspan> = <tspan class="numv">2</tspan>',
                          '<tspan class="ky">parity.zones</tspan> = <tspan class="numv">2</tspan>'])
    L, R, T, B = CX + 36, CX + CW - 8, y0 + 20, y0 + 222
    nmax, ymax = 16, 30000
    X = lambda n: L + n / nmax * (R - L)
    Y = lambda v: B - v / ymax * (B - T)
    for v in range(0, ymax + 1, 10000):
        o.append(f'<line class="grid" x1="{L}" x2="{R}" y1="{Y(v):.1f}" y2="{Y(v):.1f}"/>')
        o.append(f'<text class="t" x="{L-8}" y="{Y(v)+4:.1f}" text-anchor="end">{k(v) if v else 0}</text>')
    o.append(f'<line class="axis" x1="{L}" x2="{R}" y1="{B}" y2="{B}"/>')
    for n, _ in SCALING:
        o.append(f'<text class="t" x="{X(n):.1f}" y="{B+16}" text-anchor="middle">{n}</text>')
    o.append(f'<text class="t" x="{R}" y="{B+32}" text-anchor="end">nodes → rows per second (Hetzner, 2 vCPU each)</text>')
    b, n0 = SCALING[0][1], SCALING[0][0]
    o.append(f'<line class="lin" x1="{X(n0):.1f}" y1="{Y(b):.1f}" x2="{X(nmax):.1f}" y2="{Y(b*nmax/n0):.1f}"/>')
    d = " ".join(f'{"M" if i == 0 else "L"}{X(n):.1f},{Y(v):.1f}' for i, (n, v) in enumerate(SCALING))
    o.append(f'<path class="strl" d="{d}"/>')
    for n, v in SCALING:
        o.append(f'<circle class="dot" cx="{X(n):.1f}" cy="{Y(v):.1f}" r="5"/>')
    n, v = SCALING[-1]
    o.append(f'<text class="v" x="{L+8}" y="{T+12}">{k(v)}/s on {n} nodes</text>')
    return o, 270


def sqlite(y0):
    data = json.loads((BENCH / "vanilla-vs-murmur.json").read_text())
    rows = {m["operation"]: m for m in data["plain"] + data["no_parity"]}
    o = label(y0 + 30, "news", "stray, one node", "strt",
              ["no copies: a write is one", "SQLite INSERT, so it runs", "close to plain SQLite"])
    o += config(y0 + 104, ['<tspan class="tk">[tables.news]</tspan>',
                          '<tspan class="ky">type</tspan> = <tspan class="strv">"stray"</tspan>',
                          '<tspan class="cm"># one node, no parity</tspan>'])
    vmax = max(rows[p]["ops_per_s"] for _, p, _ in PAIRS)
    bw = CW - 130
    o.append(f'<rect class="sq" x="{CX}" y="{y0+14}" width="10" height="10" rx="2"/><text class="t" x="{CX+15}" y="{y0+23}">plain SQLite</text>')
    o.append(f'<rect class="str" x="{CX+100}" y="{y0+14}" width="10" height="10" rx="2"/><text class="t" x="{CX+115}" y="{y0+23}">Murmur</text>')
    for i, (lab, p, m) in enumerate(PAIRS):
        y = y0 + 38 + i * 50
        pv, mv = rows[p]["ops_per_s"], rows[m]["ops_per_s"]
        o.append(f'<text class="h" x="{CX}" y="{y+11}" style="font-size:12.5px">{lab}</text>')
        for j, (val, c) in enumerate([(pv, "sq"), (mv, "str")]):
            by = y + 17 + j * 14
            w = max(val / vmax * bw, 3)
            o.append(f'<rect class="{c}" x="{CX}" y="{by}" width="{w:.1f}" height="11" rx="3"/>')
            o.append(f'<text class="t" x="{CX+w+6:.1f}" y="{by+10}" style="font-size:11px">{k(val)}/s</text>')
        o.append(f'<text class="big" x="{CX+CW-8}" y="{y+36}" text-anchor="end">{mv/pv:.0%}</text>')
    return o, 198


def synced(y0):
    o = label(y0 + 30, "account", "synced", "synt",
              ["agreed by a majority via", "the leader"])
    o += config(y0 + 86, ['<tspan class="tk">[tables.account]</tspan>',
                          '<tspan class="ky">type</tspan> = <tspan class="strv">"synced"</tspan>'])
    o.append(f'<text class="d" x="{CX}" y="{y0+62}">One leader orders every write, so more nodes</text>')
    o.append(f'<text class="d" x="{CX}" y="{y0+80}">do not make it faster. For rare unique writes;</text>')
    o.append(f'<text class="d" x="{CX}" y="{y0+98}">reads are local on every node.</text>')
    return o, 152


if __name__ == "__main__":
    body, y = [], 6
    for i, part in enumerate((scaling, sqlite, synced)):
        if i:
            body.append(f'<line class="sep" x1="16" y1="{y}" x2="{W-16}" y2="{y}"/>')
        o, h = part(y)
        body += o
        y += h
    H = y + 6
    alt = ("stray with parity (2 copies, 2 zones): rows per second grow with nodes, 6.5k on 4 to 22.7k on 16 (Hetzner, sublinear). "
           "stray on one node without parity against plain SQLite: read by id 92 %, writes one by one 86 %, 64 at once 73 %. "
           "synced: agreed via the leader, more nodes do not make these writes faster.")
    OUT.write_text(f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {W} {H}" width="{W}" height="{H}" '
                   f'font-family="Inter, -apple-system, Segoe UI, Helvetica, Arial, sans-serif" role="img" aria-label="{alt}">\n'
                   f'{STYLE}\n<rect class="bg" x="1" y="1" width="{W-2}" height="{H-2}" rx="12"/>\n{"".join(body)}\n</svg>\n')
    print(OUT)
