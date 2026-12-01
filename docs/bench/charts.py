#!/usr/bin/env python3
"""Draws the README's benchmark pictures in the style of docs/example-18.svg and sets their ?v= in README.md:
docs/hammer.svg (Hetzner, from cloud.json, see cloud.py) and docs/performance.svg (one row per mode with its config).

Run from the repo root: python3 docs/bench/charts.py
"""
import hashlib, json, math, pathlib, re

BENCH = pathlib.Path(__file__).parent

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
.sq{fill:#c9c2d6} .dot{fill:#c58a2c;stroke:#ffffff;stroke-width:2} .ring{fill:#ffffff;stroke:#c58a2c;stroke-width:2} .badl{stroke:#c4453a;stroke-width:2;fill:none} .bad{fill:#c4453a;stroke:#ffffff;stroke-width:2} .badring{fill:#ffffff;stroke:#c4453a;stroke-width:2} .badt{font-size:12px;font-weight:700;fill:#c4453a} .oldl{stroke:#7a5fb0;stroke-width:1.4;fill:none} .old{fill:#7a5fb0} .oldt{font-size:12px;font-weight:700;fill:#7a5fb0} .kill{stroke:#8a8494;stroke-width:1.5} .down{fill:#8a8494;fill-opacity:.13} .big{font-size:19px;font-weight:700;fill:#1d1824} .v{font-size:12px;font-weight:700;fill:#1d1824}
@media (prefers-color-scheme: dark) {
.bg{fill:#0d1117;stroke:#30363d} .h,.rn,.ky,.cfg,.big,.v{fill:#ece6f3} .d{fill:#bdb3cc} .t{fill:#a89eb8} .sep{stroke:#30363d} .grid{stroke:#1c2129} .axis{stroke:#3d3550}
.synt,.tk{fill:#c79bf0} .strt{fill:#e3a84c} .code{fill:#161b22;stroke:#30363d} .strv,.numv{fill:#79c0ff} .cm{fill:#8b949e}
.str{fill:#e3a84c} .strl{stroke:#e3a84c} .lin{stroke:#8b949e} .sq{fill:#4a4258} .dot{fill:#e3a84c;stroke:#0d1117} .ring{fill:#0d1117;stroke:#e3a84c} .badl{stroke:#ff8178} .bad{fill:#ff8178;stroke:#0d1117} .badring{fill:#0d1117;stroke:#ff8178} .badt{fill:#ff8178} .oldl{stroke:#b89df0} .old,.oldt{fill:#b89df0} .kill{stroke:#8b949e} .down{fill:#8b949e} }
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


HW = 946
ORDER = ["fsn1", "nbg1", "hel1", "ash", "hil", "sin"]
PLACE = {"fsn1": "Falkenstein", "ash": "Ashburn", "hil": "Hillsboro", "sin": "Singapore"}
t = lambda cls, x, y, text, more="": f'<text class="{cls}" x="{x:.1f}" y="{y:.1f}"{more}>{text}</text>'
MID, END = ' text-anchor="middle"', ' text-anchor="end"'
ms = lambda v: f"{v/1000:.1f} s" if v >= 1000 else f"{v:.0f} ms"


def delivery(runs, x0, y0, to, w):
    """One receiving location: a line from p50 (filled) to p99 (ring) per route, clean over lossy."""
    L, R, T, step = x0 + 102, x0 + w - 48, y0 + 26, 27
    X = lambda v: L + math.log10(v) / 4 * (R - L)  # 1 ms to 10 s
    rows = lambda run: sorted((r for r in run["hammer"]["routes_detail"] if r["to"] == to),
                              key=lambda r: (not r["same_node"], ORDER.index(r["via"])))
    clean, lossy = rows(runs["clean"]), rows(runs["lossy"])
    assert [(r["via"], r["same_node"]) for r in clean] == [(r["via"], r["same_node"]) for r in lossy]
    B = T + step * len(clean)
    o = [t("h", x0, y0 + 12, f"received in {PLACE[to]} ({to})")]
    for v, lab in ((1, "1 ms"), (10, "10"), (100, "100"), (1000, "1 s"), (10000, "10 s")):
        o.append(f'<line class="grid" x1="{X(v):.1f}" x2="{X(v):.1f}" y1="{T}" y2="{B}"/>')
        o.append(t("t", X(v), B + 15, lab, MID))
    for i, (c, l) in enumerate(zip(clean, lossy)):
        y = T + step * i + 13
        name = "same node" if c["same_node"] else f'via {c["via"]}' + (" ✕" if c["via_killed_node"] else "")
        o.append(t("t", L - 10, y + 4, name, END))
        for r, dy, line, dot, ring in ((c, -5, "strl", "dot", "ring"), (l, 5, "badl", "bad", "badring")):
            o.append(f'<line class="{line}" style="stroke-width:2" x1="{X(r["p50_ms"]):.1f}" x2="{X(r["p99_ms"]):.1f}" y1="{y+dy}" y2="{y+dy}"/>'
                     f'<circle class="{dot}" style="stroke-width:1" cx="{X(r["p50_ms"]):.1f}" cy="{y+dy}" r="4"/>'
                     f'<circle class="{ring}" style="stroke-width:1.5" cx="{X(r["p99_ms"]):.1f}" cy="{y+dy}" r="3.5"/>')
        # One number per row, the worst p99 of both runs, where it is a second or more
        if max(c["p99_ms"], l["p99_ms"]) >= 1000:
            o.append(t("badt", X(l["p99_ms"]) + 8, y + 9, ms(l["p99_ms"])))
        elif c["p99_ms"] == runs["clean"]["hammer"]["worst_p99"]["ms"]:
            o.append(t("v", X(c["p99_ms"]) + 9, y, f'{c["p99_ms"]:.1f} ms'))
    return o, B + 22


def backlog(runs, x0, y0, w):
    L, R, T, B = x0 + 40, x0 + w, y0 + 50, y0 + 232
    end = max(p[0] for r in runs.values() for p in r["backlog"]["points_s_copies_location"])
    X = lambda s: L + s / end * (R - L)
    Y = lambda v: B - math.log10(1 + v) / math.log10(20001) * (B - T)
    o = [t("h", x0, y0 + 12, "Copies still owed, worst node of 16"),
         t("t", x0, y0 + 28, "log scale; every node asked about every 10 s")]
    for v in (0, 10, 100, 1000, 10000):
        o.append(f'<line class="grid" x1="{L}" x2="{R}" y1="{Y(v):.1f}" y2="{Y(v):.1f}"/>')
        o.append(t("t", L - 8, Y(v) + 4, f"{v//1000}k" if v >= 1000 else v, END))
    ks = runs["clean"]["kills"]  # drawn once: all runs must have killed the same places at the same time
    for a, b in (pair for n in ("earlier", "lossy") for pair in zip(ks, runs[n]["kills"], strict=True)):
        assert a["location"] == b["location"] and abs(a["at_s"] - b["at_s"]) <= 5 and abs(a["restart_s"] - b["restart_s"]) <= 5
    for i, kl in enumerate(ks):
        o.append(f'<rect class="down" x="{X(kl["at_s"]):.1f}" width="{X(kl["restart_s"])-X(kl["at_s"]):.1f}" y="{T}" height="{B-T}"/>')
        o.append(f'<line class="kill" x1="{X(kl["at_s"]):.1f}" x2="{X(kl["at_s"]):.1f}" y1="{T}" y2="{B}"/>')
        who = "leader" if kl["node"] == "leader" else "node"
        o.append(t("v", X(kl["restart_s"] if i == 0 else kl["at_s"]), T - 6, f'kill -9 {who} {kl["location"]}', END if i == 0 else ""))
    for s in range(0, int(end) + 1, 300):
        o.append(t("t", X(s), B + 16, f"{s//60}" + (" min" if s else ""), MID))
    for name, cls in (("earlier", "oldl"), ("lossy", "badl"), ("clean", "strl")):
        d = " ".join(f'{"M" if i == 0 else "L"}{X(p[0]):.1f},{Y(p[1]):.1f}' for i, p in enumerate(runs[name]["backlog"]["points_s_copies_location"]))
        o.append(f'<path class="{cls}" style="stroke-width:1.8;stroke-linejoin:round" d="{d}"/>')
    o.append(f'<line class="axis" x1="{L}" x2="{R}" y1="{B}" y2="{B}"/>')
    for name, cls, at in (("earlier", "oldt", None), ("lossy", "badt", None), ("clean", "strt", (X(860), Y(1.5)))):
        bl = runs[name]["backlog"]
        if at:
            o.append(t(cls, *at, f'worst {bl["max"]:,} in {bl["max_location"]}', END + ' style="font-size:12px"'))
        else:
            o.append(t(cls, X(bl["max_at_s"]) + 8, Y(bl["max"]) + (4 if name == "earlier" else -6), f'{bl["max"]:,} in {bl["max_location"]}'))
    return o, B + 22


def nodes(runs, x0, y0, w):
    L, R, T, B = x0 + 40, x0 + w - 12, y0 + 50, y0 + 232
    good = {n: [[s for s in p["steps"] if s["valid"]] for p in r["scaling"]] for n, r in runs.items()}
    b = good["clean"][0][0]["rows_per_s"] / 4
    assert good["clean"][0][0]["nodes"] == 4
    top = 30000
    X = lambda n: L + (n - 2) / 14 * (R - L)
    Y = lambda v: B - v / top * (B - T)
    o = [t("h", x0, y0 + 12, "Rows accepted per second, send-only, by nodes"),
         t("t", x0, y0 + 28, "dashed: linear from 4 nodes; two passes")]
    for v in range(0, top + 1, 10000):
        o.append(f'<line class="grid" x1="{L}" x2="{R}" y1="{Y(v):.1f}" y2="{Y(v):.1f}"/>')
        o.append(t("t", L - 8, Y(v) + 4, k(v) if v else 0, END))
    for n in (4, 8, 12, 16):
        o.append(t("t", X(n), B + 16, f"{n} nodes" if n == 16 else n, END if n == 16 else MID))
    o.append(f'<line class="axis" x1="{L}" x2="{R}" y1="{B}" y2="{B}"/>')
    o.append(f'<line class="lin" x1="{X(4):.1f}" y1="{Y(4*b):.1f}" x2="{X(16):.1f}" y2="{Y(16*b):.1f}"/>')
    for steps in good["earlier"]:
        d = " ".join(f'{"L" if j else "M"}{X(s["nodes"]):.1f},{Y(s["rows_per_s"]):.1f}' for j, s in enumerate(steps))
        o.append(f'<path class="oldl" d="{d}"/>')
        o += [f'<circle class="old" cx="{X(s["nodes"]):.1f}" cy="{Y(s["rows_per_s"]):.1f}" r="2.5"/>' for s in steps]
    for i, steps in enumerate(good["clean"]):
        d = " ".join(f'{"L" if j else "M"}{X(s["nodes"]):.1f},{Y(s["rows_per_s"]):.1f}' for j, s in enumerate(steps))
        o.append(f'<path class="strl" style="stroke-width:{2.5 if i == 0 else 1.5}" d="{d}"/>')
    for i, steps in enumerate(good["clean"]):
        for s in steps:
            o.append(f'<circle class="{"dot" if i == 0 else "ring"}" cx="{X(s["nodes"]):.1f}" cy="{Y(s["rows_per_s"]):.1f}" r="{5 if i == 0 else 3}"/>')
    for i, steps in enumerate(good["lossy"]):
        for s in steps:
            o.append(f'<circle class="{"bad" if i == 0 else "badring"}" cx="{X(s["nodes"])-(14 if i == 0 else 6):.1f}" cy="{Y(s["rows_per_s"]):.1f}" r="{4.5 if i == 0 else 3}"/>')
    both = lambda i: " and ".join(f'{p[i]["rows_per_s"]:,}' for p in good["clean"])
    o.append(t("v", X(16), Y(good["clean"][1][-1]["rows_per_s"]) + 44, both(-1), END))
    x = [steps[-1]["rows_per_s"] / steps[0]["rows_per_s"] for steps in good["clean"]]
    o.append(t("v", X(16), Y(good["clean"][1][-1]["rows_per_s"]) + 60, f"{min(x):.1f}x on 4x the nodes", END))
    o.append(t("v", X(4) + 12, Y(good["clean"][0][0]["rows_per_s"]) + 14, both(0)))
    lossy_at = sorted({s["nodes"] for p in good["lossy"] for s in p})
    if lossy_at == [4]:
        vals = " and ".join(f'{s["rows_per_s"]:,}' for p in good["lossy"] for s in p)
        o.append(t("badt", X(16), Y(2600), f"lossy run: {vals} on 4 nodes,", END) + t("badt", X(16), Y(500), "drawn beside; larger steps not valid", END))
    linear = 16 * b
    o.append(t("t", X(16), Y(linear) - 6, f"linear: {linear:,.0f}", END))
    return o, B + 22


def hammer(runs):
    rs = [runs[n] for n in ("clean", "lossy", "earlier")]
    three = lambda f: " / ".join(f(r["hammer"]) for r in rs)
    pct = {n: [x[2] for w in runs[n]["loss"]["location_packets_loss_pct"].values() for x in w] for n in runs}
    assert not any(pct["clean"] + pct["earlier"]), "a run called clean lost packets"
    lost = sorted(x for x in pct["lossy"] if x)
    o = [t("rn", 22, 36, "1.1 million messages, 16 nodes, 6 places, 2 kills, 3 runs"),
         t("d", 22, 57, f'Accepted {three(lambda h: format(h["accepted"], ","))}. Lost {three(lambda h: str(h["lost"]))}. '
                        f'Failed sends, all through killed nodes: {three(lambda h: format(h["failed_sends"], ","))}. (legend order)')]
    for x, y, dot, ring, line, text in (
            (22, 76, "dot", "ring", "strl", f'Murmur {runs["clean"]["murmur"]}, clean links (filled p50, ring p99)'),
            (400, 76, "bad", "badring", "badl", f'Murmur {runs["lossy"]["murmur"]}, {lost[0]:g} to {lost[-1]:g} % packet loss Hillsboro–Singapore'),
            (22, 96, "old", "old", "oldl", f'Murmur {runs["earlier"]["murmur"]}, clean links, earlier run (lower charts only; its worst p99: {runs["earlier"]["hammer"]["worst_p99"]["ms"]:.1f} ms)')):
        o.append(f'<line class="{line}" style="stroke-width:2" x1="{x+4}" x2="{x+38}" y1="{y}" y2="{y}"/><circle class="{dot}" style="stroke-width:1" cx="{x+4}" cy="{y}" r="4"/>'
                 f'<circle class="{ring}" style="stroke-width:1.5" cx="{x+38}" cy="{y}" r="3.5"/>')
        o.append(t("t", x + 48, y + 4, text))
    o.append(t("t", HW - 22, 100, "✕ a killed node", END))
    o.append(f'<line class="sep" x1="16" y1="112" x2="{HW-16}" y2="112"/>')
    half = (HW - 22 * 2 - 30) / 2
    y = 126
    for pair in (("fsn1", "ash"), ("hil", "sin")):
        ends = []
        for i, to in enumerate(pair):
            part, e = delivery(runs, 22 + i * (half + 30), y, to, half)
            o += part
            ends.append(e)
        y = max(ends) + 16
    o.append(f'<line class="sep" x1="16" y1="{y-2}" x2="{HW-16}" y2="{y-2}"/>')
    y += 14
    a, e1 = backlog(runs, 22, y, half)
    b, e2 = nodes(runs, 22 + half + 30, y, half)
    return o + a + b, max(e1, e2) + 12


def alts(runs, sq):
    c, e, l = runs["clean"], runs["earlier"], runs["lossy"]
    f = lambda n: " and ".join(f'{s["rows_per_s"]:,}' for p in c["scaling"] for s in p["steps"] if s["valid"] and s["nodes"] == n)
    h = lambda r: (f'accepted {r["hammer"]["accepted"]:,}, lost {r["hammer"]["lost"]}, failed sends {r["hammer"]["failed_sends"]:,}, '
                   f'worst p99 {r["hammer"]["worst_p99"]["ms"]:,.1f} ms, most copies owed by one node {r["backlog"]["max"]:,}')
    return {
        "hammer": (f'Hammer on 16 Hetzner nodes with two kill -9. Murmur {c["murmur"]}, clean links: {h(c)}. Murmur {e["murmur"]}, clean links: {h(e)}. '
                   f'Murmur {l["murmur"]}, lossy link: {h(l)}. Rows per second on {c["murmur"]}, two passes: {f(4)} on 4 nodes, {f(8)} on 8, '
                   f'{f(12)} on 12, {f(16)} on 16, below the linear line.'),
        "performance": ("stray on one node without parity against plain SQLite: read by id " + sq
                        + " synced: agreed via the leader, more nodes do not make these writes faster."),
    }


def write(name, w, h, body, alt):
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h:.0f}" width="{w}" height="{h:.0f}" '
           f'font-family="Inter, -apple-system, Segoe UI, Helvetica, Arial, sans-serif" role="img" aria-label="{alt}">\n'
           f'{STYLE}\n<rect class="bg" x="1" y="1" width="{w-2}" height="{h-2:.0f}" rx="12"/>\n{"".join(body)}\n</svg>\n')
    (BENCH.parent / f"{name}.svg").write_text(svg)
    readme = BENCH.parent.parent / "README.md"
    img = f'<img src="docs/{name}.svg?v={hashlib.sha256(svg.encode()).hexdigest()[:8]}" width="{w}" alt="{alt}">'
    text, n = re.subn(rf'<img src="docs/{name}\.svg[^>]*>', lambda _: img, readme.read_text())
    print(f"docs/{name}.svg", "README updated" if n else "NOT IN README")
    readme.write_text(text)


if __name__ == "__main__":
    runs = json.loads((BENCH / "cloud.json").read_text())
    data = json.loads((BENCH / "vanilla-vs-murmur.json").read_text())
    rows = {m["operation"]: m["ops_per_s"] for m in data["plain"] + data["no_parity"]}
    pct = [f"{rows[m]/rows[p]:.0%}".replace("%", " %") for _, p, m in PAIRS]
    alt = alts(runs, f"{pct[0]}, writes one by one {pct[1]}, 64 at once {pct[2]}.")
    body, H = hammer(runs)
    write("hammer", HW, H, body, alt["hammer"])
    body, y = [], 6
    for i, part in enumerate((sqlite, synced)):
        if i:
            body.append(f'<line class="sep" x1="16" y1="{y}" x2="{W-16}" y2="{y}"/>')
        o, h = part(y)
        body += o
        y += h
    write("performance", W, y + 6, body, alt["performance"])
