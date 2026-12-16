"""GH #1986. Offline checks using invented Feature answers only."""
import json
import warnings

import pandas as pd
import pytest

from bench.feature_audit import scan


def _frame(*rows, measure="Expenditure"):
    """Create one synthetic purchase per dict, overriding any dimension."""
    keys = dict(country="A", t="first", v=None, i="private-household",
                j="apple", u="bag", s="purchased", currency="LCU")
    return pd.DataFrame([{**keys, measure: 10.0, **row} for row in rows]).set_index(list(keys))


def _audit(monkeypatch, base, answer, *, feature="food_expenditures", declared=(),
           announce=False):
    def build(*args, **kwargs):
        assert kwargs == {"labels": "Aggregate"}
        if announce:
            warnings.warn(f"{feature}: labels='Aggregate' unavailable for "
                          f"{len(declared)} country(ies) {list(declared)}")
            warnings.warn("unrelated warning")
        answer.attrs["labels_unavailable"] = list(declared)
        return answer

    monkeypatch.setitem(scan.KWARG_GRID, feature, [{"labels": "Aggregate"}])
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: build)
    findings = scan.phase2_kwargs(feature, ["A", "B", "C"], base, {})
    assert not any(f.status == "error" for f in findings)
    assert "private-household" not in json.dumps([f.to_record() for f in findings])
    return findings


def _one(findings, check):
    finding, = [f for f in findings if f.check == check]
    return finding


def _conserved(findings):
    assert not any(f.check == "reaggregate_conservation" for f in findings)


def test_declared_exclusion_once_and_duplicate_fold_with_null_cluster(monkeypatch):
    base = _frame({}, {"j": "pear"}, {"country": "B"}, {"country": "B", "j": "pear"})
    result = _frame({"j": "fruit", "Expenditure": 20 + 2e-12})
    findings = _audit(monkeypatch, base, result, declared=["B"], announce=True)
    _conserved(findings)
    unavailable = _one(findings, "labels_unavailable")
    assert unavailable.expected is True
    assert unavailable.metrics == {"countries": ["B"], "excluded_rows": 2}
    assert _one(findings, "runtime_warning").detail == "unrelated warning"
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.status == "pass"
    assert coverage.metrics["common_keys"] == coverage.metrics["common_rounds"] == 1
    assert coverage.metrics["missing_keys"] == coverage.metrics["extra_keys"] == 0
    assert _one(findings, "kwarg_changes_rowcount").metrics == {
        "baseline": 2, "got": 1, "delta": -1}


def test_exclusions_do_not_mask_unexpected_country_or_round(monkeypatch):
    base = _frame({}, {"country": "B"}, {"country": "C"}, {"t": "second"})
    findings = _audit(monkeypatch, base, _frame({}), declared=["B"])
    _conserved(findings)
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.status == "warn" and coverage.expected is False
    assert coverage.metrics["missing_countries"] == ["C"]
    assert coverage.metrics["missing_rounds"] == coverage.metrics["missing_keys"] == 2
    assert coverage.metrics["common_keys"] == 1
    assert not any(f.check == "kwarg_changes_rowcount" for f in findings)


@pytest.mark.parametrize("declared,expected", [(["A"], True), ([], False)])
def test_empty_feature_is_no_comparison(monkeypatch, declared, expected):
    findings = _audit(monkeypatch, _frame({}), pd.DataFrame(), declared=declared)
    _conserved(findings)
    coverage = _one(findings, "reaggregate_coverage")
    assert (coverage.status, coverage.expected) == ("warn", expected)
    assert coverage.metrics["common_keys"] == 0
    assert any(f.check == "assembly_nonempty" for f in findings) is not expected


def test_empty_intersection_is_not_success_or_drift(monkeypatch):
    findings = _audit(monkeypatch, _frame({}), _frame({"country": "B"}))
    _conserved(findings)
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.status == "warn" and coverage.expected is False
    assert coverage.metrics["common_keys"] == 0
    assert coverage.metrics["missing_countries"] == ["A"]
    assert coverage.metrics["extra_countries"] == ["B"]


def test_empty_baseline_has_no_comparison(monkeypatch):
    findings = _audit(monkeypatch, pd.DataFrame(), _frame({}))
    _conserved(findings)
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.status == "warn" and coverage.metrics["common_keys"] == 0


@pytest.mark.parametrize("axis", ["country", "t", "v", "i", "s", "u", "currency", "period"])
def test_equal_and_opposite_changes_in_distinct_cells_cannot_cancel(monkeypatch, axis):
    base = _frame({}, {axis: "B"})
    if axis == "currency":
        base = base.reset_index(axis)  # Exercise column currency and column period.
    answer = base.copy()
    answer["Expenditure"] = [19, 1]
    findings = _audit(monkeypatch, base, answer)
    assert _one(findings, "reaggregate_coverage").status == "pass"
    drift = _one(findings, "reaggregate_conservation")
    assert drift.status == "warn" and drift.expected is False
    assert drift.metrics == {"column": "Expenditure", "common_keys": 2,
                             "changed_keys": 2, "invalid_keys": 0}


def test_lost_key_extra_key_and_drift_at_once(monkeypatch):
    base = _frame({}, {"currency": "XYZ"})
    result = _frame({"Expenditure": 7}, {"u": "crate"})
    findings = _audit(monkeypatch, base, result)
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.status == "warn"
    assert coverage.metrics["missing_keys"] == coverage.metrics["extra_keys"] == 1
    assert coverage.metrics["missing_rounds"] == coverage.metrics["extra_rounds"] == 0
    assert _one(findings, "reaggregate_conservation").metrics["changed_keys"] == 1


@pytest.mark.parametrize("old,new,changed", [
    (None, None, False), (None, 0, True), (0, 3, True),
    ("12", 12, False), ("not numeric", None, True),
])
def test_zero_null_and_numeric_text(monkeypatch, old, new, changed):
    findings = _audit(monkeypatch, _frame({"Expenditure": old}), _frame({"Expenditure": new}))
    assert any(f.check == "reaggregate_conservation" for f in findings) is changed


@pytest.mark.parametrize("feature,measure,checked", [
    ("food_quantities", "Quantity", True),
    ("food_acquired", "Quantity", True),
    ("food_acquired", "Expenditure", True),
    ("assets", "Value", True),
    ("assets", "Quantity", False),
    ("assets", "Purchase Price", False),
    ("food_prices", "Price", False),
    ("community_prices", "Price", False),
])
def test_respect_feature_additive_contract(monkeypatch, feature, measure, checked):
    base = _frame({}, measure=measure)
    answer = _frame({measure: 50.0}, measure=measure)
    findings = _audit(monkeypatch, base, answer, feature=feature)
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.metrics["columns"] == ([measure] if checked else [])
    assert any(f.check == "reaggregate_conservation" for f in findings) is checked


@pytest.mark.parametrize("loss", ["currency", "Expenditure"])
def test_missing_axis_or_measure_is_coverage_loss(monkeypatch, loss):
    base = _frame({})
    answer = (base.droplevel(loss) if loss == "currency"
              else base.rename(columns={loss: "other"}))
    findings = _audit(monkeypatch, base, answer)
    assert _one(findings, "reaggregate_coverage").status == "warn"
    _conserved(findings)


def test_bad_declaration_does_not_hide_changed_values(monkeypatch):
    findings = _audit(monkeypatch, _frame({}), _frame({"Expenditure": 99}), declared=["A"])
    assert _one(findings, "labels_unavailable").metrics["excluded_rows"] == 0
    assert _one(findings, "reaggregate_coverage").metrics["declared_but_present"] == ["A"]
    assert _one(findings, "reaggregate_conservation").metrics["changed_keys"] == 1


def test_resume_rechecks_legacy_pooled_marker_only_for_affected_sweeps(tmp_path):
    path = tmp_path / "food_expenditures.jsonl"
    for phases, reusable in [({"1"}, True), ({"1", "2"}, False)]:
        scope = scan._feature_scope("food_expenditures", None, phases, None, False)
        marker = {"phase": scan.COMPLETE_PHASE, "status": "complete", "scope": scope}
        path.write_text(json.dumps(marker))
        assert scan._is_complete(path, scope) is reusable
        marker["aggregate_check"] = scan._LABEL_CHECK_VERSION
        path.write_text(json.dumps(marker))
        assert scan._is_complete(path, scope)
