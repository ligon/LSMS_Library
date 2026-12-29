#!/usr/bin/env python
"""Refuse a build that does not ship the committed coverage snapshot (GH #2093).

``ll.coverage()`` in an installed wheel reads ``lsms_library/coverage_snapshot.csv``,
a git-ignored copy of ``.coder/coverage/latest.csv`` that ``make
package-snapshot`` stages before ``poetry build``.  A build run without that step
ships no snapshot, or a stale copy left from an earlier build.  This check
compares every wheel and sdist in DIST with the journal of the checkout it runs
in, byte for byte, and fails if either is missing or different.  It also fails a
wheel that carries a top-level ``.coder/`` directory, which would install into
``site-packages`` beside the package.

Usage: python scripts/check_wheel_snapshot.py dist
Standard library only, so it runs before any dependency is installed.
"""
from __future__ import annotations

import sys
import tarfile
import zipfile
from pathlib import Path

MEMBER = "lsms_library/coverage_snapshot.csv"
JOURNAL = Path(".coder/coverage/latest.csv")


def _wheel(path: Path, want: bytes) -> list[str]:
    with zipfile.ZipFile(path) as z:
        names = z.namelist()
        problems = [f"{path.name}: carries {n}" for n in names if n.startswith(".coder/")]
        if MEMBER not in names:
            return problems + [f"{path.name}: no {MEMBER}"]
        if z.read(MEMBER) != want:
            problems.append(f"{path.name}: {MEMBER} differs from {JOURNAL}")
        return problems


def _sdist(path: Path, want: bytes) -> list[str]:
    with tarfile.open(path) as t:
        members = [m for m in t.getmembers() if m.name.split("/", 1)[-1] == MEMBER]
        if not members:
            return [f"{path.name}: no {MEMBER}"]
        if not members[0].isfile():
            return [f"{path.name}: {MEMBER} is not a regular file"]
        if t.extractfile(members[0]).read() != want:
            return [f"{path.name}: {MEMBER} differs from {JOURNAL}"]
        return []


def main(argv: list[str]) -> int:
    dist = Path(argv[1] if len(argv) > 1 else "dist")
    want = JOURNAL.read_bytes()
    wheels, sdists = sorted(dist.glob("*.whl")), sorted(dist.glob("*.tar.gz"))
    if not wheels:
        print(f"check_wheel_snapshot: no wheel in {dist}", file=sys.stderr)
        return 1
    problems = [p for w in wheels for p in _wheel(w, want)]
    problems += [p for s in sdists for p in _sdist(s, want)]
    for p in problems:
        print(f"check_wheel_snapshot: {p}", file=sys.stderr)
    if problems:
        print("check_wheel_snapshot: run `make package-snapshot` before building",
              file=sys.stderr)
        return 1
    print(f"check_wheel_snapshot: {len(wheels)} wheel(s), {len(sdists)} sdist(s) "
          f"carry {MEMBER} ({len(want)} bytes, equal to {JOURNAL})")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
