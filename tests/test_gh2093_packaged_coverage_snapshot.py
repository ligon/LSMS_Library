"""GH #2093 (ruling 2026-12-21): a wheel ships the coverage snapshot.

``lsms_library/coverage_snapshot.csv`` is a git-ignored copy of
``.coder/coverage/latest.csv`` that ``make package-snapshot`` stages before a
build; ``pyproject.toml`` includes it explicitly, and
``scripts/check_wheel_snapshot.py`` refuses a wheel or sdist whose copy
differs from the journal.  ``ll.coverage()`` reads it LAST, after an explicit
path, the environment variable and a checkout's own journal.

Data-free.  A real ``poetry build`` and an install from an empty directory
are recorded in the ledger (``sweep-framework-small-20261221.md``).
"""
from __future__ import annotations

import importlib.util
import subprocess
import tarfile
import zipfile
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import coverage_matrix as cov

REPO = Path(__file__).resolve().parents[1]
MEMBER = "lsms_library/coverage_snapshot.csv"


def _snap(path, tier="sane", n=7):
    frame = pd.DataFrame(
        [{"country": "C", "feature": "foo", "wave": "w1", "tier": tier,
          "coverage": "declared", "n_rows": n, "detail": "ok"}],
        columns=cov.COLUMNS)
    frame.to_csv(path, index=False)
    return path


@pytest.fixture
def wheel_layout(tmp_path, monkeypatch):
    """No checkout anywhere: an empty cwd, no ``.coder`` beside the package,
    no environment override, and a packaged copy that is a known file."""
    monkeypatch.delenv("LSMS_COVERAGE_SNAPSHOT", raising=False)
    cwd = tmp_path / "empty"
    cwd.mkdir()
    monkeypatch.chdir(cwd)
    site = tmp_path / "site"
    site.mkdir()
    monkeypatch.setattr(cov, "_repo_root", lambda: site)
    packaged = _snap(tmp_path / "packaged.csv", tier="builds", n=3)
    monkeypatch.setattr(cov, "packaged_snapshot_path", lambda: packaged)
    return {"cwd": cwd, "site": site, "packaged": packaged}


def test_the_package_copy_is_generated_never_tracked():
    """One tracked copy (the journal), so nothing drifts between commits; the
    unattended refresh stages only the journal (bin/coverage_lib.sh)."""
    try:
        tracked = subprocess.run(["git", "ls-files", "--error-unmatch", MEMBER],
                                 cwd=REPO, capture_output=True)
        ignored = subprocess.run(["git", "check-ignore", "-q", MEMBER],
                                 cwd=REPO, capture_output=True)
    except FileNotFoundError:
        pytest.skip("git not available")
    if ignored.returncode == 128:
        pytest.skip("not a git checkout")
    assert tracked.returncode != 0, f"{MEMBER} is tracked"
    assert ignored.returncode == 0, f"{MEMBER} is not git-ignored"
    assert cov.packaged_snapshot_path().name == cov.PACKAGED_SNAPSHOT
    assert cov.packaged_snapshot_path().parent == Path(cov.__file__).resolve().parent


def test_the_build_includes_stages_and_checks_it():
    """pyproject includes it for wheel and sdist; the Makefile and the publish
    workflow stage it before building and check the result."""
    text = (REPO / "pyproject.toml").read_text()
    assert f'{{ path = "{MEMBER}", format = ["sdist", "wheel"] }}' in text
    make = (REPO / "Makefile").read_text()
    assert "build: setup package-snapshot" in make
    assert "cp .coder/coverage/latest.csv lsms_library/coverage_snapshot.csv" in make
    assert "scripts/check_wheel_snapshot.py dist" in make
    publish = (REPO / ".github/workflows/publish.yml").read_text()
    staged = publish.index("make package-snapshot")
    built = publish.index("poetry build", staged)
    assert publish.index("scripts/check_wheel_snapshot.py dist", built) > built


def _checker():
    spec = importlib.util.spec_from_file_location(
        "check_wheel_snapshot", REPO / "scripts" / "check_wheel_snapshot.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _dist(tmp_path, wheel_bytes, sdist_bytes=None, extra=()):
    dist = tmp_path / "dist"
    dist.mkdir(parents=True)
    with zipfile.ZipFile(dist / "lsms_library-0-py3-none-any.whl", "w") as z:
        if wheel_bytes is not None:
            z.writestr(MEMBER, wheel_bytes)
        for name in extra:
            z.writestr(name, b"x")
    if sdist_bytes is not None:
        src = tmp_path / "src" / "lsms_library-0" / "lsms_library"
        src.mkdir(parents=True)
        (src / "coverage_snapshot.csv").write_bytes(sdist_bytes)
        with tarfile.open(dist / "lsms_library-0.tar.gz", "w:gz") as t:
            t.add(src.parent, arcname="lsms_library-0")
    return dist


def test_the_check_passes_the_journal_and_refuses_anything_else(tmp_path, monkeypatch):
    check = _checker()
    journal = tmp_path / ".coder" / "coverage" / "latest.csv"
    journal.parent.mkdir(parents=True)
    journal.write_bytes(b"country,feature\nC,foo\n")
    monkeypatch.chdir(tmp_path)
    good = journal.read_bytes()
    assert check.main(["x", str(_dist(tmp_path / "a", good, good))]) == 0
    assert check.main(["x", str(_dist(tmp_path / "b", None, good))]) == 1      # not staged
    assert check.main(["x", str(_dist(tmp_path / "c", b"stale", good))]) == 1  # stale copy
    assert check.main(["x", str(_dist(tmp_path / "d", good, b"stale"))]) == 1  # sdist stale
    assert check.main(["x", str(_dist(tmp_path / "e", good, good,
                                      extra=[".coder/coverage/latest.csv"]))]) == 1
    assert check.main(["x", str(tmp_path / "e" / "missing")]) == 1             # no wheel


def test_a_wheel_reads_the_packaged_snapshot(wheel_layout):
    assert cov._read_snapshot_path() == wheel_layout["packaged"]
    df = ll.coverage()
    assert df.loc[0, "tier"] == "builds" and int(df.loc[0, "n_rows"]) == 3
    assert isinstance(df["tier"].dtype, pd.CategoricalDtype)


def test_a_checkout_in_the_working_directory_wins(wheel_layout):
    local = wheel_layout["cwd"] / ".coder" / "coverage"
    local.mkdir(parents=True)
    _snap(local / "latest.csv", tier="sane", n=11)
    assert int(ll.coverage().loc[0, "n_rows"]) == 11


def test_a_checkout_beside_the_package_wins(wheel_layout):
    beside = wheel_layout["site"] / ".coder" / "coverage"
    beside.mkdir(parents=True)
    _snap(beside / "latest.csv", tier="sane", n=13)
    assert int(ll.coverage().loc[0, "n_rows"]) == 13


def test_the_environment_wins_and_a_missing_one_is_reported(wheel_layout, monkeypatch, tmp_path):
    monkeypatch.setenv("LSMS_COVERAGE_SNAPSHOT", str(_snap(tmp_path / "env.csv", n=17)))
    assert int(ll.coverage().loc[0, "n_rows"]) == 17
    monkeypatch.setenv("LSMS_COVERAGE_SNAPSHOT", str(tmp_path / "missing.csv"))
    with pytest.raises(FileNotFoundError, match="missing.csv"):
        ll.coverage()


def test_an_explicit_path_wins_and_a_missing_one_is_reported(wheel_layout, tmp_path):
    assert int(ll.coverage(snapshot=_snap(tmp_path / "x.csv", n=19)).loc[0, "n_rows"]) == 19
    with pytest.raises(FileNotFoundError, match="absent.csv"):
        ll.coverage(snapshot=tmp_path / "absent.csv")


def test_no_snapshot_anywhere_still_raises(wheel_layout, monkeypatch, tmp_path):
    monkeypatch.setattr(cov, "packaged_snapshot_path", lambda: tmp_path / "none.csv")
    with pytest.raises(FileNotFoundError):
        ll.coverage()


def test_nothing_writes_to_the_packaged_copy(wheel_layout):
    """``save_snapshot`` resolves the checkout path, never the package copy."""
    assert cov.default_snapshot_path() != wheel_layout["packaged"]
    assert "packaged_snapshot_path" not in cov.save_snapshot.__code__.co_names
