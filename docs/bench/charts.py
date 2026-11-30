#!/usr/bin/env python3
"""Draws the README benchmark charts as static SVG, one light and one dark file each.

Run from the repo root: python3 docs/bench/charts.py
Numbers come from docs/bench/*.md / *.json (see the README for the method).
"""
import json, pathlib

OUT = pathlib.Path(__file__).parent

THEMES = {
    "light": dict(bg="#ffffff", text="#191919", muted="#666666", grid="#e6e6e6", axis="#b3b3b3",
                  s=["#257de0", "#f47230", "#00b894"], gray="#9c9c9c"),
    "dark": dict(bg="#0d1117", text="#efefef", muted="#9c9c9c", grid="#262b33", axis="#4a4f57",
                 s=["#338ced", "#e76624", "#00a888"], gray="#6b6b6b"),
}
FONT = "-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif"

# Yos/s delivered through the whole mesh (mixed route, 0 errors in every point shown).
SCALING = [
    ("Hetzner, 2 vCPU per node", [(1, 2398), (2, 5164), (4, 9548), (8, 15874)]),
    ("Local RAM disk, 2 cores per node", [(1, 3523), (2, 7610), (4, 13742), (8, 21064)]),
    ("AWS Lightsail, 2 vCPU per node", [(1, 1353), (2, 3216), (3, 4332)]),
]
# One node, stray table without parity, against plain SQLite with the same pragmas and rows.
SQLITE = json.loads((OUT / "vanilla-vs-murmur.json").read_text()) if (OUT / "vanilla-vs-murmur.json").exists() else None


def esc(s):
    return s.replace("&", "&amp;").replace("<", "&lt;")


def fmt(n):
    return f"{n/1000:.0f}k" if n >= 10000 else f"{n/1000:.1f}k" if n >= 1000 else str(int(n))


def svg(w, h, t, body, title):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" viewBox="0 0 {w} {h}" '
            f'font-family="{FONT}" role="img" aria-label="{esc(title)}">'
            f'<rect width="{w}" height="{h}" rx="12" fill="{t["bg"]}"/>{body}</svg>\n')


def scaling(t):
    W, H, L, R, T, B = 760, 420, 64, 210, 64, 52
    xmax = max(x for _, pts in SCALING for x, _ in pts)
    ymax = 24000
    X = lambda x: L + (x - 1) / (xmax - 1) * (W - L - R)
    Y = lambda y: H - B - y / ymax * (H - T - B)
    o = [f'<text x="{L}" y="30" font-size="17" font-weight="700" fill="{t["text"]}">Throughput grows with every node</text>',
         f'<text x="{L}" y="50" font-size="12.5" fill="{t["muted"]}">Yos per second through the whole mesh · dashed = perfectly linear from one node</text>']
    for v in range(0, ymax + 1, 4000):
        o.append(f'<line x1="{L}" x2="{W-R}" y1="{Y(v):.1f}" y2="{Y(v):.1f}" stroke="{t["grid"]}" stroke-width="1"/>')
        o.append(f'<text x="{L-10}" y="{Y(v)+4:.1f}" font-size="11.5" text-anchor="end" fill="{t["muted"]}">{fmt(v) if v else 0}</text>')
    for x in range(1, xmax + 1):
        o.append(f'<text x="{X(x):.1f}" y="{H-B+20}" font-size="11.5" text-anchor="middle" fill="{t["muted"]}">{x}</text>')
    o.append(f'<line x1="{L}" x2="{W-R}" y1="{Y(0)}" y2="{Y(0)}" stroke="{t["axis"]}"/>')
    o.append(f'<text x="{(L+W-R)/2:.0f}" y="{H-12}" font-size="12" text-anchor="middle" fill="{t["muted"]}">nodes</text>')
    labels = []
    for i, (name, pts) in enumerate(SCALING):
        c = t["s"][i]
        base = pts[0][1]
        last = pts[-1][0]
        o.append(f'<line x1="{X(1):.1f}" y1="{Y(base):.1f}" x2="{X(last):.1f}" y2="{Y(min(base*last, ymax)):.1f}" '
                 f'stroke="{c}" stroke-width="1.5" stroke-dasharray="4 4" opacity="0.45"/>')
        d = " ".join(f'{"M" if j == 0 else "L"}{X(x):.1f},{Y(y):.1f}' for j, (x, y) in enumerate(pts))
        o.append(f'<path d="{d}" fill="none" stroke="{c}" stroke-width="2.5" stroke-linejoin="round"/>')
        for x, y in pts:
            o.append(f'<circle cx="{X(x):.1f}" cy="{Y(y):.1f}" r="4.5" fill="{c}" stroke="{t["bg"]}" stroke-width="2"/>')
        x, y = pts[-1]
        eff = y / (base * x)
        labels.append([Y(y), X(x), name, f"{y:,} Yos/s · {eff:.0%} of linear".replace(",", " ")])
    labels.sort()
    for k in range(1, len(labels)):
        labels[k][0] = max(labels[k][0], labels[k-1][0] + 34)
    for ly, lx, name, val in labels:
        o.append(f'<text x="{W-R+14}" y="{ly-2:.1f}" font-size="12" font-weight="600" fill="{t["text"]}">{esc(name.split(",")[0])}</text>')
        o.append(f'<text x="{W-R+14}" y="{ly+13:.1f}" font-size="11.5" fill="{t["muted"]}">{esc(val)}</text>')
    return svg(W, H, t, "".join(o), "Throughput by number of nodes")


def sqlite(t):
    if not SQLITE:
        return None
    rows = {m["operation"]: m for m in SQLITE["plain"] + SQLITE["no_parity"]}
    pairs = [(label, rows[p], rows[m]) for label, p, m in SQLITE_PAIRS if p in rows and m in rows]
    W, rowh, L, R, T = 760, 62, 170, 150, 78
    H = T + rowh * len(pairs) + 40
    vmax = max(max(p["ops_per_s"], m["ops_per_s"]) for _, p, m in pairs)
    Xw = lambda v: v / vmax * (W - L - R)
    o = [f'<text x="24" y="30" font-size="17" font-weight="700" fill="{t["text"]}">Murmur runs at SQLite speed</text>',
         f'<text x="24" y="50" font-size="12.5" fill="{t["muted"]}">Operations per second, one node, stray table without parity · same rows, same pragmas, same disk</text>',
         f'<rect x="{L}" y="60" width="10" height="10" rx="2" fill="{t["gray"]}"/><text x="{L+16}" y="69" font-size="11.5" fill="{t["muted"]}">plain SQLite</text>',
         f'<rect x="{L+110}" y="60" width="10" height="10" rx="2" fill="{t["s"][0]}"/><text x="{L+126}" y="69" font-size="11.5" fill="{t["muted"]}">Murmur</text>']
    for i, (label, p, m) in enumerate(pairs):
        y = T + i * rowh + 8
        o.append(f'<text x="{L-14}" y="{y+22}" font-size="12.5" font-weight="600" text-anchor="end" fill="{t["text"]}">{esc(label)}</text>')
        for j, (v, c) in enumerate([(p["ops_per_s"], t["gray"]), (m["ops_per_s"], t["s"][0])]):
            by = y + j * 20
            o.append(f'<rect x="{L}" y="{by}" width="{max(Xw(v),2):.1f}" height="16" rx="4" fill="{c}"/>')
            o.append(f'<text x="{L+Xw(v)+8:.1f}" y="{by+12.5}" font-size="11.5" fill="{t["muted"]}">{fmt(v)}/s</text>')
        ratio = m["ops_per_s"] / p["ops_per_s"]
        o.append(f'<text x="{W-24}" y="{y+24}" font-size="15" font-weight="700" text-anchor="end" fill="{t["text"]}">{ratio:.0%}</text>')
    return svg(W, H, t, "".join(o), "Murmur vs plain SQLite")


# (label, plain operation, Murmur operation) as named in vanilla-vs-murmur.json
SQLITE_PAIRS = [
    ("Read by id", "plain row get", "Murmur get"),
    ("Write, one by one", "plain single", "Murmur single"),
    ("Write, 64 at once", "plain grouped 64", "Murmur concurrent 64"),
]

if __name__ == "__main__":
    for mode, t in THEMES.items():
        (OUT / f"scaling-{mode}.svg").write_text(scaling(t))
        s = sqlite(t)
        if s:
            (OUT / f"sqlite-{mode}.svg").write_text(s)
    print("ok")
