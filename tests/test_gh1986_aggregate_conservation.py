"""GH #1986. Offline checks using invented Feature answers only."""
import json
import warnings

import numpy as np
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


def test_only_one_warning_matching_the_declared_countries_is_consumed(monkeypatch):
    feature = "food_expenditures"
    prefix = f"{feature}: labels='Aggregate' unavailable for 1 country(ies) "

    def build(*args, **kwargs):
        warnings.warn(prefix + "['C']")
        warnings.warn(prefix + "['B'] -- they curate no such label column")
        warnings.warn(prefix + "['B']")
        result = _frame({})
        result.attrs["labels_unavailable"] = ["B"]
        return result

    monkeypatch.setitem(scan.KWARG_GRID, feature, [{"labels": "Aggregate"}])
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: build)
    findings = scan.phase2_kwargs(feature, ["A", "B", "C"], _frame({}, {"country": "B"}), {})
    assert _one(findings, "labels_unavailable").metrics["excluded_rows"] == 1
    assert [f.detail for f in findings if f.check == "runtime_warning"] == [
        prefix + "['C']", prefix + "['B']"]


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


def test_missing_baseline_and_malformed_answer_still_fail_assembly(monkeypatch):
    findings = _audit(monkeypatch, None, _frame({}).droplevel("country"))
    assert _one(findings, "missing_country_level").status == "fail"
    assert not any(f.status == "pass" for f in findings)
    _conserved(findings)


@pytest.mark.parametrize("baseline", ["missing", "error", "available"])
def test_standalone_phase_two_records_comparison_before_resume(monkeypatch, tmp_path, baseline):
    feature = "food_expenditures"
    calls = []

    def build(*args, **kwargs):
        calls.append(kwargs)
        if not kwargs:
            if baseline == "error":
                raise ValueError("private-household")
            if baseline == "missing":
                return None
        return _frame({})

    monkeypatch.setitem(scan.KWARG_GRID, feature, [{"labels": "Aggregate"}])
    monkeypatch.setattr(scan, "declaring_countries", lambda *args: ["A"])
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: build)
    for _ in range(2):
        scan.run([feature], ["A"], {"2"}, None, None, jobs=1, out_dir=str(tmp_path))
    assert calls == [{}, {"labels": "Aggregate"}]
    text = (tmp_path / f"{feature}.jsonl").read_text()
    assert "private-household" not in text
    coverage, marker = map(json.loads, text.splitlines())
    assert coverage["check"] == "reaggregate_coverage"
    failed = baseline != "available"
    assert coverage["status"] == ("warn" if failed else "pass")
    assert coverage["metrics"]["common_keys"] == (0 if failed else 1)
    if failed:
        assert coverage["expected"] is False and "baseline" in coverage["detail"]
    assert marker["phase"] == scan.COMPLETE_PHASE and marker["records"] == 1


@pytest.mark.parametrize("axis", ["country", "t", "v", "i", "s", "u", "currency", "period",
                                  "visit", "recall_days", "size", "UnitSize"])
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


@pytest.mark.parametrize("where", ["baseline", "result"])
@pytest.mark.parametrize("axis", ["currency", "i", "visit", "size"])
def test_conflicting_columns_cannot_inherit_an_index_key(monkeypatch, where, axis):
    base = _frame({}, {})
    if axis not in base.index.names:
        base = base.assign(**{axis: 1}).set_index(axis, append=True)
    conflict = base.assign(**{axis: ["A", "B"]}, Expenditure=[19, 1])
    pair = (conflict, base) if where == "baseline" else (base, conflict)
    findings = _audit(monkeypatch, *pair)
    assert _one(findings, "reaggregate_coverage").status == "warn"
    _conserved(findings)


@pytest.mark.parametrize("dtype", ["object", "Int64"])
@pytest.mark.parametrize("axis", ["i", "t", "visit"])
def test_nullable_identifiers_remain_exact_through_grouping_and_merge(monkeypatch, dtype, axis):
    def frame(ids):
        data = _frame(*[{} for _ in ids]).reset_index()
        data[axis] = pd.array(ids, dtype=dtype)
        return data.set_index(list(_frame({}).index.names))

    a, b = 2**53, 2**53 + 1
    findings = _audit(monkeypatch, frame([a, None]), frame([b, None]))
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.status == "warn"
    assert coverage.metrics["common_keys"] == 1
    assert coverage.metrics["missing_keys"] == coverage.metrics["extra_keys"] == 1
    if axis == "t":
        assert coverage.metrics["missing_rounds"] == coverage.metrics["extra_rounds"] == 1
    _conserved(findings)
    base = frame([b, a, None])
    findings = _audit(monkeypatch, base, base.assign(Expenditure=[1, 19, 10]))
    assert _one(findings, "reaggregate_coverage").metrics["common_keys"] == 3
    assert _one(findings, "reaggregate_conservation").metrics["changed_keys"] == 2
    assert str(a) not in json.dumps([f.to_record() for f in findings])


@pytest.mark.parametrize("value", [0, None])
def test_redistributed_rows_change_cardinality_without_changing_amounts(monkeypatch, value):
    base = _frame({"i": 1}, {"i": 1, "Expenditure": value}, {"i": 2})
    answer = _frame({"i": 1}, {"i": 2, "Expenditure": value}, {"i": 2})
    findings = _audit(monkeypatch, base, answer)
    _conserved(findings)
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.status == "pass" and coverage.metrics["changed_rowcounts"] == 2
    assert _one(findings, "kwarg_changes_rowcount").metrics["delta"] == 0


@pytest.mark.parametrize("dtype", ["int64", "Int64", "object"])
def test_large_positive_bills_cannot_wrap_to_a_negative_total(monkeypatch, dtype):
    base = _frame({}, {}, {}).assign(Expenditure=pd.array([2**62] * 3, dtype=dtype))
    answer = _frame({"Expenditure": -(2**62)})
    findings = _audit(monkeypatch, base, answer)
    assert _one(findings, "reaggregate_conservation").metrics["changed_keys"] == 1


@pytest.mark.parametrize("values", [(float("inf"), float("-inf"), None),
                                    ("inf", "-inf", None), (1e308, 1e308, -1e308)])
def test_nonfinite_amounts_cannot_cancel_to_a_null_sum(monkeypatch, values):
    base = _frame(*[{"Expenditure": v} for v in values])
    answer = _frame({"Expenditure": None})
    findings = _audit(monkeypatch, base, answer)
    assert _one(findings, "reaggregate_conservation").metrics["invalid_keys"] == 1


@pytest.mark.parametrize("dtype", ["float32", "Float32", "float64", "Float64"])
@pytest.mark.parametrize("pair", [(12.3, 45.6), (5000.1, 10.2)])
def test_single_rounding_is_distinct_from_one_step_opposite_shifts(monkeypatch, dtype, pair):
    # Concatenating countries can promote both frames before the audit.
    parts = np.asarray(pair, dtype=np.float32)
    expected = np.float32(parts.astype(float).sum())
    base = _frame(*[{"i": i, "j": j} for i in range(3) for j in ("a", "b")])
    base["Expenditure"] = pd.array(np.tile(parts, 3), dtype=dtype)
    answer = _frame(*[{"i": i} for i in range(3)])
    answer["Expenditure"] = pd.array([expected] * 3, dtype=dtype)
    findings = _audit(monkeypatch, base, answer)
    _conserved(findings)
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.metrics["float32_rounding_keys"] == {"Expenditure": 3}

    for step in (np.spacing(expected), np.float32(1.0)):
        answer["Expenditure"] = pd.array([expected, expected + step, expected - step], dtype=dtype)
        findings = _audit(monkeypatch, base, answer)
        coverage = _one(findings, "reaggregate_coverage")
        assert coverage.metrics["float32_rounding_keys"] == {"Expenditure": 1}
        assert _one(findings, "reaggregate_conservation").metrics["changed_keys"] == 2


@pytest.mark.parametrize("parts,returned,dtype", [
    ([12.3, 45.6], [np.float32(57.9)], "float64"),  # true doubles
    ([2**24, 1], [2**24], "int64"),
    ([2**24, 1], [2**24], "float64"),
    ([np.float32(12.3), np.float32(45.6)], [np.float32(57.9), 0], "Float32"),
    ([np.float32(12.3), np.float32(45.6), "invalid"], [np.float32(57.9)], "object"),
])
def test_single_rounding_never_excuses_other_changes(monkeypatch, parts, returned, dtype):
    base = _frame(*[{} for _ in parts]).assign(Expenditure=pd.array(parts, dtype=dtype))
    answer = _frame(*[{} for _ in returned]).assign(Expenditure=pd.array(returned, dtype=dtype))
    findings = _audit(monkeypatch, base, answer)
    assert "float32_rounding_keys" not in _one(findings, "reaggregate_coverage").metrics
    assert _one(findings, "reaggregate_conservation").metrics["changed_keys"] == 1


@pytest.mark.parametrize("phases", ["2", "12"])
@pytest.mark.parametrize("side", ["baseline", "result"])
@pytest.mark.parametrize("duplicate", ["numeric", "mixed", "currency", "country"])
def test_duplicate_names_warn_once_and_other_checks_finish(
        monkeypatch, tmp_path, phases, side, duplicate):
    feature = "food_expenditures"
    base = _frame({}).assign(Independent=1.0)
    if duplicate == "country":
        bad = base.assign(extra="A").set_index("extra", append=True)
        bad = bad.rename_axis(index={"extra": "country"})
    elif duplicate == "currency":
        source = base.reset_index("currency")
        bad = pd.concat([source, source[["currency"]].assign(currency="XYZ")], axis=1)
    else:
        extra = base[["Expenditure"]]
        if duplicate == "mixed":
            extra = extra.astype("string")
        bad = pd.concat([base, extra], axis=1)

    def build(*args, **kwargs):
        if "basis" in kwargs:
            return base.assign(Independent=np.nan)
        return bad if (side == "baseline") == (not kwargs) else base

    monkeypatch.setattr(scan, "declaring_countries", lambda *args: ["A"])
    monkeypatch.setattr(scan, "phase1a_country_sanity", lambda *args: ([], {}))
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: build)
    monkeypatch.setitem(scan.KWARG_GRID, feature, [{"labels": "Aggregate"}, {"basis": "total"}])
    scan.run([feature], ["A"], set(phases), None, None, jobs=1, out_dir=str(tmp_path))
    text = (tmp_path / f"{feature}.jsonl").read_text()
    assert "private-household" not in text
    rows = [json.loads(line) for line in text.splitlines()]
    assert rows.pop()["phase"] == scan.COMPLETE_PHASE
    assert not any(r["status"] == "error" for r in rows)
    coverage, = [r for r in rows if "basis" not in r["kwargs"]]
    assert coverage["check"] == "reaggregate_coverage" and coverage["status"] == "warn"
    label = "Expenditure" if duplicate in {"numeric", "mixed"} else duplicate
    assert coverage["metrics"]["ambiguous_" + side] == [label]
    assert {r["check"] for r in rows if "basis" in r["kwargs"]} == {
        "all_nan_column", "kwarg_all_nan"}


def test_duplicate_unrelated_column_keeps_valid_amount_check(monkeypatch):
    base = _frame({}).assign(extra="a")
    duplicate = pd.concat([base, base[["extra"]]], axis=1)
    findings = _audit(monkeypatch, duplicate, _frame({"Expenditure": 9}))
    assert _one(findings, "reaggregate_coverage").metrics["ignored_duplicate_columns"] == 1
    assert _one(findings, "reaggregate_conservation").metrics["changed_keys"] == 1


@pytest.mark.parametrize("side", ["baseline", "result"])
def test_duplicate_amount_still_allows_independent_quantity_check(monkeypatch, side):
    base = _frame({"Quantity": 2.0})
    answer = base.assign(Quantity=3.0)
    if side == "baseline":
        base = pd.concat([base, base[["Expenditure"]]], axis=1)
    else:
        answer = pd.concat([answer, answer[["Expenditure"]]], axis=1)
    findings = _audit(monkeypatch, base, answer, feature="food_acquired")
    coverage = _one(findings, "reaggregate_coverage")
    assert coverage.metrics["ambiguous_" + side] == ["Expenditure"]
    assert coverage.status == "warn" and coverage.metrics["columns"] == ["Quantity"]
    assert _one(findings, "reaggregate_conservation").metrics["column"] == "Quantity"


def test_ambiguous_fields_do_not_hide_an_independent_comparability_warning(monkeypatch):
    frame = _frame({}, {"country": "B"}).reset_index("currency")
    frame = frame.assign(Quantity_kg=[1.0, 100.0], color="ambiguous")
    frame = pd.concat([frame, frame[["currency", "color"]]], axis=1)
    monkeypatch.setitem(scan.diagnostics._DECLARED_VOCABULARIES, "food_acquired",
                        {"color": ({"red"}, {})})
    findings = scan.phase1c_comparability("food_acquired", frame)
    assert [f.check for f in findings] == ["comparability_scale"]
    assert findings[0].metrics["column"] == "Quantity_kg"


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
    assert coverage.status == "pass" and coverage.metrics["changed_rowcounts"] == 0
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
        marker["aggregate_check"] = 2
        path.write_text(json.dumps(marker))
        assert scan._is_complete(path, scope) is reusable
        marker["aggregate_check"] = 3
        path.write_text(json.dumps(marker))
        assert scan._is_complete(path, scope) is reusable
        marker["aggregate_check"] = scan._LABEL_CHECK_VERSION
        path.write_text(json.dumps(marker))
        assert scan._is_complete(path, scope)
