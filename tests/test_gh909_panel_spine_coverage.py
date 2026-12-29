"""GH #909: ``diagnostics._compute_panel_spine`` must not trust a partial
L2-country ``household_roster.parquet``.

The parquet is served only when its ``lsms_cache_waves`` manifest (GH #891)
covers every declared wave; a partial or unstamped parquet sends the spine
through the API path, and the provenance string says how many waves the
parquet covered.  GH #2468: nor an outdated one, whose stored content hash is
not the current one.
"""
from __future__ import annotations

import pandas as pd
import pytest

from lsms_library import diagnostics
from lsms_library.local_tools import to_parquet
from lsms_library.paths import data_root


class _Stub:
    name = "Stubland"
    waves = ["w1", "w2", "w3"]

    def __init__(self):
        self.api_calls = 0

    def _table_cache_hash(self, table, waves):
        assert waves == self.waves
        return f"now-{table}"

    def household_roster(self):
        self.api_calls += 1
        return _roster(self.waves)


def _roster(waves):
    idx = pd.MultiIndex.from_tuples(
        [(w, f"hh{k}", "1") for w in waves for k in range(3)],
        names=["t", "i", "pid"])
    return pd.DataFrame({"Age": 1.0}, index=idx)


@pytest.fixture
def private_root(tmp_path, monkeypatch):
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    data_root.cache_clear()          # memoised; re-read the env var
    root = data_root("Stubland")
    assert str(root).startswith(str(tmp_path)), root
    (root / "var").mkdir(parents=True)
    yield root / "var" / "household_roster.parquet"
    data_root.cache_clear()


def _write(path, waves, *, stamp, hash_="now-household_roster"):
    to_parquet(_roster(waves), path, absolute_path=True, cache_hash=hash_,
               cache_waves=list(waves) if stamp else None)


def test_full_manifest_serves_the_parquet(private_root):
    _write(private_root, ["w1", "w2", "w3"], stamp=True)
    c = _Stub()
    spine, prov = diagnostics._compute_panel_spine(c)
    assert c.api_calls == 0
    assert prov == "cached household_roster.parquet [3 of 3 waves]"
    assert set(spine.index.get_level_values("t")) == {"w1", "w2", "w3"}


def test_partial_manifest_takes_the_api_path(private_root):
    _write(private_root, ["w3"], stamp=True)          # household_roster(waves=['w3'])
    c = _Stub()
    spine, prov = diagnostics._compute_panel_spine(c)
    assert c.api_calls == 1, "a one-wave parquet must not be trusted as the spine"
    assert prov == "household_roster (API)"
    assert set(spine.index.get_level_values("t")) == {"w1", "w2", "w3"}


def test_unstamped_parquet_takes_the_api_path(private_root):
    _write(private_root, ["w1", "w2", "w3"], stamp=False)   # pre-#891: no manifest
    c = _Stub()
    _, prov = diagnostics._compute_panel_spine(c)
    assert c.api_calls == 1 and prov == "household_roster (API)"


def test_parquet_covers_waves_counts(private_root):
    assert diagnostics._parquet_covers_waves(private_root, ["w1", "w2"]) == (False, 0, 2)
    _write(private_root, ["w1"], stamp=True)
    assert diagnostics._parquet_covers_waves(private_root, ["w1", "w2"]) == (False, 1, 2)
    assert diagnostics._parquet_covers_waves(private_root, ["w1"]) == (True, 1, 1)


@pytest.mark.parametrize("stored", ["before-the-edit", None])
def test_an_outdated_parquet_takes_the_api_path(private_root, stored):
    """All waves are there, but the inputs changed since (GH #2468), or no hash says."""
    _write(private_root, ["w1", "w2", "w3"], stamp=True, hash_=stored)
    c = _Stub()
    _, prov = diagnostics._compute_panel_spine(c)
    assert c.api_calls == 1 and prov == "household_roster (API)"


def test_a_country_without_a_hash_is_read_as_the_ordinary_read_does(private_root, monkeypatch):
    _write(private_root, ["w1", "w2", "w3"], stamp=True)
    monkeypatch.setattr(_Stub, "_table_cache_hash", lambda self, table, waves: None)
    c = _Stub()
    assert diagnostics._compute_panel_spine(c)[1].startswith("cached household_roster.parquet")
    assert c.api_calls == 0


@pytest.mark.parametrize("stored, served", [("now-cluster_features", True), ("before-the-edit", False)])
def test_the_last_resort_must_be_current_too(private_root, monkeypatch, stored, served):
    def fails(self):
        raise RuntimeError("no roster")
    monkeypatch.setattr(_Stub, "household_roster", fails)
    _write(private_root.with_name("cluster_features.parquet"), ["w1"], stamp=False, hash_=stored)
    spine, prov = diagnostics._compute_panel_spine(_Stub())
    assert (spine is not None) is served
    assert prov.startswith("cached cluster_features" if served else "not checked: no household_roster")
    assert prov.endswith("household_roster failed: RuntimeError: no roster")


@pytest.mark.parametrize("check", ["_check_panel_attrition_monotonic", "_check_ids_applied_consistently",
                                   "_check_panel_ids_targets_exist", "_check_id_walk_idempotent"])
def test_a_failed_rebuild_does_not_read_as_a_pass(private_root, monkeypatch, check):
    """An outdated parquet is refused; if the rebuild fails too, nothing was checked."""
    def fails(self):
        raise RuntimeError("no roster")
    monkeypatch.setattr(_Stub, "household_roster", fails)
    _write(private_root, ["w1", "w2", "w3"], stamp=True, hash_="before-the-edit")
    c = _Stub()
    c.panel_ids, c.updated_ids = {("w2", "b"): ("w1", "a")}, {"w2": {"b": "a"}}
    result = getattr(diagnostics, check)(c)
    assert result.status == "warn" and "RuntimeError: no roster" in result.message
