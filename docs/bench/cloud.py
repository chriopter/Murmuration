#!/usr/bin/env python3
"""Reads the logs of the Hetzner runs and writes docs/bench/cloud.json: numbers and location codes only,
no addresses, host names or message contents.

Run from the repo root: python3 -I docs/bench/cloud.py [LOG_DIR]   (LOG_DIR default: ~/.cache/yo-cloud)
To publish another run, change its directory in RUNS.
"""
import json, pathlib, re, sys

RUNS = {"clean": "r11-out", "earlier": "r10-out", "lossy": "r10b-out"}
LOGS = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else pathlib.Path.home() / ".cache/yo-cloud")
OUT = pathlib.Path(__file__).parent / "cloud.json"

loc = lambda label: label.split("-h")[0]


def jsonl(path):
    return [json.loads(l) for l in path.read_text().splitlines() if l.strip()]


def newest(run, pattern):
    found = sorted(run.glob(pattern), key=lambda p: p.stat().st_mtime)
    if not found:
        sys.exit(f"{run.name}: no {pattern}")
    return found[-1]


def status(geo):
    """Copies still owed, one point per poll round: the node with the most. Seconds since the first poll."""
    samples = jsonl(geo / "status.jsonl")
    t0, rounds, seen = samples[0]["t"], [], set()
    for s in samples:
        if not rounds or s["loc"] in seen:
            rounds.append([])
            seen = set()
        seen.add(s["loc"])
        rounds[-1].append(s)
    answered = [s for s in samples if "pending_parity_copies" in s]
    points = []
    for r in rounds:
        ok = [s for s in r if "pending_parity_copies" in s]
        if ok:
            top = max(ok, key=lambda s: s["pending_parity_copies"])
            points.append([top["t"] - t0, top["pending_parity_copies"], loc(top["loc"])])
    gaps = [b[0]["t"] - a[0]["t"] for a, b in zip(rounds, rounds[1:])]
    worst = max(points, key=lambda p: p[1])
    leaders, now = [], None
    for s in answered:
        if s["role"] == "leader" and s["loc"] != now:
            now = s["loc"]
            leaders.append([s["t"] - t0, loc(now)])
    return {"rounds": len(rounds), "seconds_between_rounds": [min(gaps), max(gaps)],
            "samples": len(samples), "unanswered": len(samples) - len(answered),
            "unanswered_at": sorted({loc(s["loc"]) for s in samples if "pending_parity_copies" not in s}),
            "report_slots_of_5_s": next(x["rounds"] for x in jsonl(geo / "results.jsonl") if x["kind"] == "raft"),
            "max": worst[1], "max_at_s": worst[0], "max_location": worst[2],
            "samples_over_1000": sum(s["pending_parity_copies"] > 1000 for s in answered),
            "last_round_max": max(s["pending_parity_copies"] for s in rounds[-1]),
            "leader_seen": leaders, "points_s_copies_location": points}


def kills(geo):
    out = []
    for l in (geo / "chaos.txt").read_text().splitlines():
        m = re.match(r"t\+(\d+) (kill -9|restart) (?:(non-leader|leader) )?([a-z]+\d*)-h\d+$", l)
        if not m:
            sys.exit(f"chaos.txt: unexpected line: {l}")
        if m[2] == "kill -9":
            out.append({"at_s": int(m[1]), "node": m[3], "location": m[4]})
        else:
            last = out[-1]
            if last["location"] != m[4] or "restart_s" in last:
                sys.exit(f"chaos.txt: restart without its kill: {l}")
            last["restart_s"] = int(m[1])
    return out


def hammer(run, geo):
    hosts = [l.split() for l in (geo / "hosts.txt").read_text().splitlines()]
    homes = {h[1]: h[2] for h in hosts if h[0] == "home"}
    routes, sent, missed, dead = [], 0, 0, {h for _, h in re.findall(r"kill -9 (non-leader|leader) (\S+)", (geo / "chaos.txt").read_text())}
    for f in sorted(geo.glob("flow-*.jsonl")):
        m = re.match(r"flow-(.+)-via-(.+)\.jsonl", f.name)
        reps = [j for j in jsonl(f) if "phases" in j]
        first, last = reps[0], reps[-1]
        p = last["phases"][0]
        sent += p["offered"]
        missed += p["client_missed"]
        routes.append({"to": m[1], "via": loc(m[2]), "same_node": homes[m[1]] == m[2], "via_killed_node": m[2] in dead,
                       "accepted": last["accepted_unique"], "received": last["received_unique"], "lost": last["lost"],
                       "missing_after_60_s": first["lost"], "duplicates": last["dups"],
                       "failed_sends": last["errors"], "p50_ms": p["delivery_ms"]["p50"],
                       "p99_ms": p["delivery_ms"]["p99"], "max_ms": p["delivery_ms"]["max"]})
    total = lambda k: sum(r[k] for r in routes)
    failed = sum(sum(r["failed_sends"].values()) for r in routes)
    worst = lambda k: max(routes, key=lambda r: r[k])
    pick = lambda r, k: {"ms": r[k], "to": r["to"], "via": r["via"]}
    if sent != total("accepted") + failed + missed:
        sys.exit("sends do not add up")
    return {"seconds": jsonl(next(geo.glob("flow-*.jsonl")))[-1]["phases"][0]["seconds"], "routes": len(routes),
            "planned_sends": sent, "never_sent": missed, "accepted": total("accepted"), "received": total("received"),
            "lost": total("lost"), "missing_after_60_s": total("missing_after_60_s"), "duplicates": total("duplicates"),
            "failed_sends": failed,
            "failed_sends_via_killed_nodes": sum(sum(r["failed_sends"].values()) for r in routes if r["via_killed_node"]),
            "worst_p99": pick(worst("p99_ms"), "p99_ms"), "slowest_message": pick(worst("max_ms"), "max_ms"),
            "slowest_not_via_killed": pick(max((r for r in routes if not r["via_killed_node"]), key=lambda r: r["max_ms"]), "max_ms"),
            "routes_detail": routes}


def loss(run, out):
    """Packet loss from one Hillsboro node to five other nodes, pinged before and after the hammer."""
    where = {f[4]: f[5] for f in (l.split() for l in (run / "hosts.tsv").read_text().splitlines()) if f[1] == "hub"}
    res = {}
    for when in ("before", "after"):
        res[when] = sorted([where[a], int(n), float(p)] for a, n, p in
                           re.findall(r"(\S+) (\d+) packets transmitted.*? ([\d.]+)% packet loss",
                                      (out / f"loss-{when}.txt").read_text()))
    return {"from": "hil", "location_packets_loss_pct": res}


def scaling(run):
    passes = []
    for d in sorted(run.glob("steps-[0-9]*")):
        steps = []
        for k in sorted(d.glob("k-*")):
            empty = [p.name for p in k.glob("win-*.json") if not p.read_text().strip()]
            n = int(k.name[2:])
            if empty or not (k / "meta.json").exists():
                steps.append({"nodes": n, "valid": False, "why": f"{len(empty)} CPU sample missing, the script stopped"})
                continue
            gens = [json.loads(p.read_text().splitlines()[-1]) for p in sorted(k.glob("gen-*.json"))]
            wins = [json.loads(p.read_text()) for p in sorted(k.glob("win-*-hub-*.json"))]
            loads = [json.loads(p.read_text()) for p in sorted(k.glob("win-*-load-*.json"))]
            s = json.loads((k / "meta.json").read_text())["seconds"]
            rate = lambda a, b: round(sum(sum(g["per_second"][a:b]) for g in gens) / (b - a))
            errors, steal = sum(g["errors"] for g in gens), max(w["steal_pct"] for w in wins + loads)
            busy = max(w["host_busy_pct"] for w in loads)
            receivers = {str(g.get("receivers")) for g in gens}
            if receivers != {"off"}:
                sys.exit(f"{k}: not send-only")
            steps.append({"nodes": n, "valid": errors == 0 and steal <= 5 and busy <= 85, "rows_per_s": rate(2, s),
                          "rows_per_s_second_half": rate(s // 2, s), "errors": errors, "accepted": sum(g["ok"] for g in gens),
                          "node_cpu_pct_avg": round(sum(w["proc_cpu_pct"] for w in wins) / len(wins), 1),
                          "node_cpu_pct_max": max(w["proc_cpu_pct"] for w in wins), "cpus": max(w["cpus"] for w in wins),
                          "load_host_busy_pct_max": busy})
        ok = {s["nodes"]: s["rows_per_s"] for s in steps if s["valid"]}
        passes.append({"steps": steps, "x_from_4_to_16_nodes": round(ok[16] / ok[4], 2) if 4 in ok and 16 in ok else None})
    return passes


def read(name, outdir):
    out = LOGS / outdir
    progress = (out / "progress.log").read_text().splitlines()
    if not progress or not progress[-1].endswith(" end"):
        sys.exit(f"{outdir} is still running: its numbers are not final")
    started = [m[1] for l in progress if (m := re.search(r" up (\w+) load ", l))]
    run = LOGS / started[-1]
    script = (LOGS / f"full-{outdir.removesuffix('-out')}.sh").read_text()
    if "RECEIVE=0" not in script:
        sys.exit("the scaling steps were not send-only")
    types = re.search(r"^types=(\S+)", script, re.M)[1].split(",")
    locs = re.search(r"^locs=(\S+)", script, re.M)[1].split(",")
    geo = newest(run, "geo-*")
    conf = (run / "conf/hub-1/murmur.toml").read_text()
    msg = conf[conf.index("[tables.message]"):conf.index("[tables.message_blob]")]
    nodes = {}
    for l, t in zip(locs, types):
        nodes.setdefault(l, []).append(t)
    return {"run": name, "murmur": re.search(r"HEAD\) == (\w+)", script)[1], "nodes": len(locs), "nodes_by_location": nodes,
            "load_hosts": [re.search(r"for lt in (\w+);", script)[1], len(re.search(r"LOAD_LOCATIONS=(\S+)", script)[1].split(","))],
            "rate_per_route": int(re.search(r"RATE=(\d+)", script)[1]),
            "message_copies": int(re.search(r"parity\.nodes = (\d+)", msg)[1]),
            "message_zones": int(re.search(r"parity\.zones = (\d+)", msg)[1]), "voters": int(re.search(r"voters = (\d+)", conf)[1]),
            "each_node_its_own_zone": len({re.search(r'zone = "([^"]+)"', p.read_text())[1] for p in run.glob("conf/hub-*/murmur.toml")}) == len(locs),
            "hammer": hammer(run, geo), "kills": kills(geo), "backlog": status(geo), "loss": loss(run, out), "scaling": scaling(run)}


if __name__ == "__main__":
    text = json.dumps({n: read(n, d) for n, d in RUNS.items()}, indent=1)
    text = re.sub(r"\[\s+([^\[\]{}]*?)\s+\]", lambda m: "[" + re.sub(r"\s*\n\s*", " ", m[1]) + "]", text)
    if re.search(r"\d+\.\d+\.\d+\.\d+|/home/|[\w.]+@\w|yo-bench", text):
        sys.exit("cloud.json would contain an address or a host name")
    OUT.write_text(text + "\n")
    print(OUT)
