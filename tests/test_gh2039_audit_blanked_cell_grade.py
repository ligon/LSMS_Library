"""GH #2039: the Feature audit grades a cell blanked by
``reduce_to_agreed(on_conflict='na')`` the same on a first build and on a
cache replay.

The library's two warning classes are pinned on purpose
(``tests/test_gh868_reduce_to_agreed_ledger.py``: cold
``GrainConflictWarning``, replayed ``GrainCollapseWarning``), so the harness
grades by the REPORT's kind: ``grain_conflict`` C on both paths, attributed to
the same (country, table); a destructive collapse stays ``grain_collapse`` B.
Source-free; the synthetic frame is the issue's.
"""
from __future__ import annotations

import json
from types import SimpleNamespace
import warnings

import pandas as pd
import pytest

from bench.feature_audit import scan
from lsms_library.build_transforms import GrainConflictWarning, reduce_to_agreed
from lsms_library.country import (GrainCollapseWarning, _GRAIN_LEDGER, _record_grain_report,
                                  _replay_grain_audit, grain_reports)


@pytest.fixture(autouse=True)
def _empty_ledger():
    saved = {k: list(v) for k, v in _GRAIN_LEDGER.items()}
    _GRAIN_LEDGER.clear()
    yield
    _GRAIN_LEDGER.clear()
    _GRAIN_LEDGER.update(saved)


def _frame():
    idx = pd.MultiIndex.from_tuples([(1, "x"), (1, "x"), (1, "y")], names=["t", "v"])
    return pd.DataFrame({"Region": ["A", "B", "A"]}, index=idx)


def _cold():
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        reduce_to_agreed(_frame(), on_conflict="na", country="Invented",
                         table="cluster_features")
    (w,) = [w for w in caught if issubclass(w.category, GrainConflictWarning)]
    return w


def _replayed(report):
    _GRAIN_LEDGER.clear()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _replay_grain_audit([report], "Invented", "cluster_features")
    (w,) = [w for w in caught if issubclass(w.category, GrainCollapseWarning)]
    return w


def _grade(w, snapshot=frozenset()):
    findings = scan._warnings_to_findings("2-kwargs", "food_expenditures", [w],
                                          {"market": "Region"}, candidates=["Invented"])
    scan._attribute_blanked(findings, set(snapshot))
    (f,) = findings
    return f


def test_a_blanked_cell_grades_the_same_cold_and_replayed():
    before = scan._blanked_snapshot()
    cold_w = _cold()
    cold = _grade(cold_w, before)
    (report,) = grain_reports("Invented", "cluster_features")
    assert report["kind"] == "cells_blanked"

    warm = _grade(_replayed(report))
    for f in (cold, warm):
        assert (f.check, f.severity, f.country) == ("grain_conflict", "C", "Invented")
        assert f.metrics == {"table": "cluster_features", "kind": "cells_blanked"}
    assert cold.fingerprint == warm.fingerprint and cold.detail == warm.detail
    # No example group, identifier or raw warning text leaves the harness.
    for f in (cold, warm):
        blob = json.dumps(f.to_record())
        assert "Offending" not in blob and "('x'" not in blob and "1, 'x'" not in blob


def test_the_drained_report_grades_the_same_cold_and_replayed():
    _cold()
    cold = scan._ledger_findings("1a-sanity", "cluster_features", country="Invented")
    (report,) = grain_reports("Invented", "cluster_features")
    _replayed(report)
    warm = scan._ledger_findings("1a-sanity", "cluster_features", country="Invented")
    for (f,) in (cold, warm):
        assert (f.check, f.severity) == ("grain_conflict_report", "C")
        assert f.metrics["kind"] == "cells_blanked" and f.metrics["cells_blanked"] == 1
    assert warm[0].metrics["from_cache"] is True and cold[0].metrics["from_cache"] is False


def test_genuine_row_loss_stays_grain_collapse_b():
    report = {"country": "Invented", "table": "household_roster", "wave": "2020",
              "levels": ["t", "i", "pid"], "rows": 10, "dropped": 3, "destroyed": 3,
              "conflicting_groups": 2, "nan_key_rows": 0, "site": "x"}
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        _record_grain_report(report)
    (w,) = caught
    f = _grade(w)
    assert (f.check, f.severity) == ("grain_collapse", "B")
    (d,) = scan._ledger_findings("1a-sanity", "household_roster", country="Invented")
    assert (d.check, d.severity) == ("grain_report", "B")


def test_an_ambiguous_cold_warning_is_left_unattributed():
    before = scan._blanked_snapshot()
    w = _cold()
    reduce_to_agreed(_frame(), on_conflict="na", country="Other", table="cluster_features")
    f = _grade(w, before)
    assert f.check == "grain_conflict" and f.country is None and f.metrics["table"] is None


def test_phase_1a_attributes_the_cold_warning_through_the_real_cell(monkeypatch):
    def build(*a, **kw):
        return reduce_to_agreed(_frame(), on_conflict="na", country="Invented",
                                table="cluster_features")
    monkeypatch.setattr(scan.ll, "Country", lambda name: name)
    monkeypatch.setattr(scan, "load_feature", build)
    monkeypatch.setattr(scan, "is_this_feature_sane",
                        lambda *a, **kw: SimpleNamespace(checks=[]))
    monkeypatch.setattr(scan, "_null_read_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_scale_findings", lambda *a: [])
    findings, _, _ = scan._scan_one_country("cluster_features", "Invented")
    by = {f.check: f for f in findings}
    assert by["grain_conflict"].metrics["table"] == "cluster_features"
    assert by["grain_conflict_report"].severity == "C"
    assert "grain_report" not in by
