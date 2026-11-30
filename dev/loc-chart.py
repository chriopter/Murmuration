#!/usr/bin/env python3
"""Draw the lines-of-code chart for README.md: python3 -I dev/loc-chart.py (stdlib and Chromium).

Writes the numbers into dev/loc-chart.html and renders it with headless Chromium to dev/loc-chart.png, which the README
shows: a line of lines per commit without tests, and one bar of today's code by part, each label under its part.

Each commit on main (first parents) counts its tree: lines of
source per part (Library in src/, CLI in src/bin/), blanks and comments included, binary files skipped. Test code counts apart
as Tests: files in test directories or named as tests, and in Rust files the top-level test items. Only
committed main history counts, never the working tree.
"""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import math
import subprocess

ROOT = Path(__file__).resolve().parents[1]
# By part of the project: the server (hub, admin page), the shared core, the apps (iOS, Android, YoGPT), tests (tests/,
# tests/fuzz/ and test files anywhere). Development scripts (dev/ and the like) are not counted.
KINDS = ("Library", "CLI", "Tests")
COLORS = ("#bc7540", "#468bc2", "#589663")
EXTENSIONS = {".rs": "Rust"}
OTHER = {".sql", ".sh", ".py"}


def part(path):
    """Which part of Murmur a source file belongs to, or None."""
    if is_test(path):
        return "Tests"
    if path.startswith("src/bin/"):
        return "CLI"
    if path.startswith("src/"):
        return "Library"
    return None


def is_test(path):
    """Test code: anything under a tests/test/androidTest directory, or a file named as a test."""
    parts = path.lower().split("/")
    stem = Path(path).stem.lower()
    return (any(p in ("tests", "test", "androidtest", "testdata", "fuzz") for p in parts[:-1])
            or stem.endswith(("_test", "_tests", "test", "tests")) or stem.startswith("test_"))


def git(*args):
    return subprocess.check_output(["git", "-C", str(ROOT), *args])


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


def counts_at(commit):
    """Lines per part in the tree of one commit. A Rust file's top-level test items are tests, as are files in test
    directories."""
    totals = dict.fromkeys(KINDS, 0)
    names = [n.decode("utf-8", "surrogateescape") for n in git("ls-tree", "-r", "-z", "--name-only", commit).split(b"\0") if n]
    wanted = [n for n in names if Path(n).suffix.lower() in EXTENSIONS or Path(n).suffix.lower() in OTHER]
    wanted = [n for n in wanted if part(n)]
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
        if kind != "Tests" and name.endswith(".rs"):
            tests = test_lines(lines)
            totals[kind] += len(lines) - tests
            totals["Tests"] += tests
        else:
            totals[kind] += len(lines)
    return totals


def history():
    """The parts' lines after each commit on main (first parents)."""
    commits = git("log", "main", "--first-parent", "--reverse", "--format=%H").decode().split()
    if not commits:
        raise SystemExit("main has no commits")
    return [(c, counts_at(c)) for c in commits]


def main():
    import json
    import os
    import shutil
    import tempfile
    points = history()
    code = lambda counts: sum(n for kind, n in counts.items() if kind != "Tests")
    points = [p for p in points if code(p[1])] or points  # skip the design commits before any code
    today = points[-1][1]
    data = {"days": [code(c) for _, c in points],
            "groups": [["Murmur", [["Library", today["Library"]], ["CLI", today["CLI"]]]],
                       ["Tests", [["Tests", today["Tests"]]]]]}
    page = (ROOT / "dev" / "loc-chart.html").read_text().replace("DATA", json.dumps(data))
    browser = shutil.which("chromium") or shutil.which("google-chrome-stable") or shutil.which("google-chrome")
    if not browser:
        raise SystemExit("needs Chromium to render the chart")
    with tempfile.TemporaryDirectory() as tmp:
        html = Path(tmp) / "chart.html"
        html.write_text(page)
        out = ROOT / "dev" / "loc-chart.png"
        subprocess.run([browser, "--headless=new", f"--user-data-dir={tmp}/profile", "--disable-gpu", "--hide-scrollbars",
                        "--force-device-scale-factor=2", "--window-size=900,410", f"--screenshot={out}", str(html)],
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
