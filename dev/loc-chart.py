#!/usr/bin/env python3
"""Draw the lines-of-code chart for README.md: python3 -I dev/loc-chart.py (stdlib and Chromium).

Writes the numbers into dev/loc-chart.html and renders it with headless Chromium to dev/loc-chart.png, which the README
shows: a line of lines per commit without tests, and one bar of today's code by part (the library's big modules, the
CLI in src/bin/), each label under its part.

Each commit on main (first parents, from the first with code) counts its tree: lines of source, blanks and comments
included, binary files skipped. Marks name notable commits on the line. Test code counts apart as Tests: files in
test directories or named as tests, and in Rust files the top-level test items. Only committed main history counts,
never the working tree.
"""
from pathlib import Path
import json
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SOURCE = {".rs", ".proto", ".sql", ".sh", ".py"}
TITLE = "Lines of code per commit, without tests"
# Today's parts, in the bar's order, and the brackets over them.
GROUPS = (("Library", ("Node", "Synchronized", "Stray", "Mesh", "Auth", "Rest")), ("CLI", ("CLI",)),
          ("Tests", ("Tests",)))
COLORS = {"Node": "#e3a84c", "Synchronized": "#e67e22", "Stray": "#9b59b6", "Mesh": "#3498db", "Auth": "#2ecc71",
          "Rest": "#7fb3e0", "CLI": "#f1c40f", "Tests": "#59636e"}
# Commits marked on the line: (commit, label).
MARKS = (("fc009a8", "PQ node trust (round 21)"),)
# The library's modules by part; any other file in src/ is Rest. The proto was in proto/ before it moved to src/.
MODULES = (("src/bin/", "CLI"), ("src/node.rs", "Node"), ("src/node/", "Node"), ("src/synchronized.rs", "Synchronized"),
           ("src/stray.rs", "Stray"), ("src/mesh.rs", "Mesh"), ("src/mesh.proto", "Mesh"), ("src/codec.rs", "Mesh"),
           ("proto/", "Mesh"),
           ("src/auth.rs", "Auth"), ("src/", "Rest"))


def part(path):
    """Which part of Murmur a source file belongs to, or None (dev/, docs/ and the like are not counted)."""
    if Path(path).suffix.lower() not in SOURCE:
        return None
    if is_test(path):
        return "Tests"
    return next((name for prefix, name in MODULES if path.startswith(prefix)), None)


def is_test(path):
    """Test code: anything under a tests/test/testdata/fuzz directory, or a file named as a test."""
    parts = path.lower().split("/")
    stem = Path(path).stem.lower()
    return (any(p in ("tests", "test", "testdata", "fuzz") for p in parts[:-1])
            or stem.endswith(("_test", "_tests", "test", "tests")) or stem.startswith("test_"))


def test_lines(lines):
    """Lines of a rustfmt-formatted file's top-level test items: from a `#[cfg(test)]`, `#[test]` or `#[tokio::test`
    in the first column to the item's end, the next line that starts with `}` or ends with `;` in the first column."""
    n, inside = 0, False
    for line in lines:
        inside = inside or line.startswith((b"#[cfg(test)]", b"#[test]", b"#[tokio::test"))
        n += inside
        if inside and (line.startswith(b"}") or (line[:1].isalpha() and line.rstrip().endswith((b";", b"}")))):
            inside = False
    return n


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args])


def counts_at(commit):
    """Lines per part in the tree of one commit, test code under Tests."""
    totals = {}
    names = [n.decode("utf-8", "surrogateescape") for n in git("ls-tree", "-r", "-z", "--name-only", commit).split(b"\0") if n]
    wanted = [n for n in names if part(n)]
    if not wanted:
        return totals
    blobs = subprocess.run(["git", "-C", str(ROOT), "cat-file", "--batch"], check=True, capture_output=True,
                           input="".join(f"{commit}:{n}\n" for n in wanted).encode()).stdout
    at = 0
    for name in wanted:
        header_end = blobs.index(b"\n", at)
        size = int(blobs[at:header_end].split()[2])
        body = blobs[header_end + 1:header_end + 1 + size]
        at = header_end + 1 + size + 1
        if b"\0" in body[:8000]:
            continue
        lines = body.split(b"\n")
        kind = part(name)
        tests = len(lines) if kind == "Tests" else test_lines(lines) if name.endswith(".rs") else 0
        totals[kind] = totals.get(kind, 0) + len(lines) - tests
        totals["Tests"] = totals.get("Tests", 0) + tests
    return totals


def code(counts):
    return sum(n for kind, n in counts.items() if kind != "Tests")


def history():
    """The line: a point per commit on main (x = 0, 1, …), skipping the design commits before any code, and the marks
    at their commits."""
    commits = git("log", "main", "--first-parent", "--reverse", "--format=%H").decode().split()
    if not commits:
        raise SystemExit("main has no commits")
    values = [code(counts_at(c)) for c in commits]
    start = next((i for i, v in enumerate(values) if v), 0)
    commits, values = commits[start:], values[start:]
    points = [[i, v] for i, v in enumerate(values)]
    points[0].append(True)
    marks = []
    for ref, label in MARKS:
        full = git("rev-parse", ref).decode().strip()
        if full in commits:
            marks.append({"x": commits.index(full), "label": label})
    n = len(points)
    return {"points": points, "dots": list(range(n)), "xmax": n - 1, "marks": marks, "bands": [],
            "xlabels": [[0, "commit 1"], [n - 1, f"commit {n}"]]}


def main():
    data = history()
    today = counts_at("main")
    data.update(title=TITLE, colors=COLORS,
                groups=[[name, [[p, today.get(p, 0)] for p in parts]] for name, parts in GROUPS])
    page = (ROOT / "dev" / "loc-chart.html").read_text().replace("DATA", json.dumps(data))
    browser = shutil.which("chromium") or shutil.which("google-chrome-stable") or shutil.which("google-chrome")
    if not browser:
        raise SystemExit("needs Chromium to render the chart")
    with tempfile.TemporaryDirectory() as tmp:
        html = Path(tmp) / "chart.html"
        html.write_text(page)
        out = ROOT / "dev" / "loc-chart.png"
        subprocess.run([browser, "--headless=new", f"--user-data-dir={tmp}/profile", "--disable-gpu", "--hide-scrollbars",
                        "--force-device-scale-factor=2", "--window-size=900,440", f"--screenshot={out}", str(html)],
                       check=True, capture_output=True, timeout=60)
    readme = ROOT / "README.md"
    text = readme.read_text()
    start, end = "<!-- loc -->", "<!-- /loc -->"
    if start not in text or end not in text:
        raise SystemExit("README.md has no <!-- loc --> … <!-- /loc --> block")
    block = f"{start}\n![Lines of code: per commit and by part](dev/loc-chart.png)\n{end}"
    before, rest = text.split(start, 1)
    after = rest.split(end, 1)[1]
    readme.write_text(before + block + after)


if __name__ == "__main__":
    main()
