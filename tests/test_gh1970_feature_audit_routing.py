"""Source-free tests for GH #1970: the Feature audit harness routes the
batch-4 and #1983 warning classes by type and drains the new attrs reports.

No served value is involved; the harness only.  Precedents:
``tests/test_gh1744_feature_audit_site_q.py`` (the Site Q taxonomy) and
``tests/test_gh1906_feature_audit_harness.py`` (fake builds through the real
phase functions).
"""
from __future__ import annotations

import json
from types import SimpleNamespace
import warnings

import pandas as pd
import pytest

from bench.feature_audit import scan
from lsms_library.country import LabelAmbiguousWarning
from lsms_library.errors import FoodExpenditureCoverageWarning
from lsms_library.missing_codes import SuspectCodeWarning, ValueLabelWarning
from lsms_library.quantity_audit import (QuantityImplausibleWarning,
                                         ReportedKgFactorPriceWarning,
                                         SurveyKgPriceWarning)

SECRET = "hh-00042"     # stands in for a survey row identity in a message


def _typed(category, msg=f"Invented/food_acquired: row {SECRET} flagged"):
    return scan._typed_warning_finding("2-kwargs", "food_acquired", category, msg,
                                       "Invented", {})


@pytest.mark.parametrize("category,check", [
    (ReportedKgFactorPriceWarning, "reported_kg_factor_price"),
    (SurveyKgPriceWarning, "survey_kg_price"),
    (QuantityImplausibleWarning, "quantity_implausible"),
])
def test_site_q_classes_route_to_their_own_check(category, check):
    f = _typed(category)
    assert (f.check, f.severity, f.expected) == (check, "C", False)
    assert SECRET not in f.detail


@pytest.mark.parametrize("category", [
    ReportedKgFactorPriceWarning, SurveyKgPriceWarning, QuantityImplausibleWarning])
def test_a_site_q_screen_that_failed_does_not_promise_rows(category):
    f = _typed(category, f"Invented/food_acquired: screen could not run (ValueError {SECRET}).")
    assert (f.status, f.severity, f.metrics) == ("warn", "C", {"audit_failed": True})
    assert f.detail == scan._SITE_Q_FAILED
    ran = _typed(category)
    assert ran.detail.endswith(scan._SITE_Q_ROWS) and ran.metrics == {}


def test_the_reported_factor_row_precedes_its_parent():
    classes = [cls for cls, _, _ in scan._SITE_Q_WARNING_TAXONOMY]
    assert classes.index(ReportedKgFactorPriceWarning) < classes.index(SurveyKgPriceWarning)


@pytest.mark.parametrize("category,check,expected", [
    (FoodExpenditureCoverageWarning, "food_expenditure_coverage", True),
    (LabelAmbiguousWarning, "labels_ambiguous", True),
    (ValueLabelWarning, "value_label", False),
])
def test_disclosures_route_by_type_with_a_fixed_detail(category, check, expected):
    f = _typed(category)
    assert (f.check, f.status, f.severity, f.expected) == (check, "warn", "C", expected)
    assert SECRET not in f.detail and "Invented" not in f.detail


def test_a_suspect_code_routes_by_type_and_names_its_table():
    msg = ("Invented/food_acquired/2018-19/s07b.dta/s07bq03a: 4 cell(s) hold suspect "
           "code 9999 (tier C, dont_know); counted, not decoded.")
    f = _typed(SuspectCodeWarning, msg)
    assert (f.check, f.severity, f.expected) == ("suspect_code", "C", False)
    assert f.metrics["table"] == "food_acquired"
    assert "9999" not in f.detail


def test_a_disclosure_is_no_longer_an_unknown_runtime_warning():
    captured = []
    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        warnings.warn("food_expenditures(basis='total') has observed acquisitions "
                      "still without expenditure value (Invented 2018-19 produced: 3).",
                      FoodExpenditureCoverageWarning)
    findings = scan._warnings_to_findings("2-kwargs", "food_expenditures", captured,
                                          {"basis": "total"}, candidates=["Invented"])
    assert [f.check for f in findings] == ["food_expenditure_coverage"]


# ---------------------------------------------------------------------------
# attrs drains
# ---------------------------------------------------------------------------

def _coverage():
    role = {"source": {"value_question": "not_asked", "file": "s07b.dta",
                       "locator": f"row {SECRET}"},
            "acquisition_rows": 10, "input_value_present": 2, "input_zero": 1,
            "observed_missing_input": 7, "imputed": 3, "imputed_from_input_zero": 0,
            "remaining_unvalued": 4}
    return {"Invented": {"2018-19": {"result": "served", "roles": {"produced": role}}}}


def _ambiguous():
    return {"Invented": {"labels": "Original", "column": "Original", "n_ambiguous": 2,
                         "n_values": 9, "rows": 30, "row_share": 0.25,
                         "n_table_ambiguous": 5,
                         "ambiguous": {SECRET: {"served": "x", "targets": ["x", "y"],
                                                "rows": 30}}}}


def _frame(**attrs):
    df = pd.DataFrame({"Expenditure": [1.0]},
                      index=pd.MultiIndex.from_tuples([("Invented", "2018-19", "a")],
                                                      names=["country", "t", "i"]))
    df.attrs.update(attrs)
    return df


def test_phase_2_drains_coverage_ambiguity_and_units_counts_only():
    df = _frame(food_expenditure_coverage=_coverage(), labels_ambiguous=_ambiguous(),
                units_unavailable=["Other"])
    out = {f.check: f for f in scan._attrs_findings("2-kwargs", "food_expenditures", df,
                                                   scan.PHASE_2_ATTRS)}
    assert set(out) == {"food_expenditure_coverage_report", "labels_ambiguous_report",
                        "units_unavailable"}
    cov = out["food_expenditure_coverage_report"]
    assert cov.country == "Invented" and cov.expected is True
    role = cov.metrics["waves"]["2018-19"]["roles"]["produced"]
    assert role["remaining_unvalued"] == 4 and role["value_question"] == "not_asked"
    amb = out["labels_ambiguous_report"]
    assert (amb.metrics["n_ambiguous"], amb.metrics["rows"]) == (2, 30)
    assert out["units_unavailable"].metrics == {"countries": ["Other"]}
    # Neither the example dict nor a source locator leaves the drain.
    blob = json.dumps([f.to_record() for f in out.values()])
    assert SECRET not in blob and "s07b.dta" not in blob


def test_a_flat_country_frame_ambiguity_report_is_attributed():
    df = _frame(labels_ambiguous=_ambiguous()["Invented"])
    (f,) = scan._attrs_findings("1a-sanity", "food_acquired", df, ("labels_ambiguous",),
                               country="Invented")
    assert f.country == "Invented" and f.metrics["n_values"] == 9


@pytest.mark.parametrize("by_tier,status", [({"A": 5, "B": 1}, "pass"),
                                            ({"A": 5, "C": 2}, "warn")])
def test_phase_1a_drains_missing_codes(by_tier, status):
    df = _frame(missing_codes={"Invented": {"scope": "source files read", "cells": 7,
                                            "by_tier": by_tier,
                                            "by_meaning": {"dont_know": 7},
                                            "variables": 2}})
    (f,) = scan._attrs_findings("1a-sanity", "household_roster", df, scan.PHASE_1A_ATTRS,
                               country="Invented")
    assert (f.check, f.status, f.country) == ("missing_codes_report", status, "Invented")
    assert f.metrics["by_tier"] == by_tier


def test_no_attrs_no_findings():
    assert scan._attrs_findings("2-kwargs", "x", _frame(), scan.PHASE_2_ATTRS) == []
    assert scan._attrs_findings("2-kwargs", "x", None, scan.PHASE_2_ATTRS) == []


# ---------------------------------------------------------------------------
# Through the real phase functions, with a fake build
# ---------------------------------------------------------------------------

@pytest.fixture
def fake(monkeypatch):
    state = {}

    def build(*args, **kwargs):
        for msg, cat in state.get("warn", ()):
            warnings.warn(msg, cat)
        return state["frame"]

    monkeypatch.setattr(scan.ll, "Country", lambda name: name)
    monkeypatch.setattr(scan, "load_feature", build)
    monkeypatch.setattr(scan.ll, "Feature", lambda feature: build)
    monkeypatch.setattr(scan, "is_this_feature_sane",
                        lambda *a, **kw: SimpleNamespace(checks=[]))
    monkeypatch.setattr(scan, "_null_read_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_scale_findings", lambda *a: [])
    monkeypatch.setattr(scan, "_assembly_invariants", lambda *a, **kw: [])
    return state


def test_phase_2_consumes_the_units_warning_once(fake):
    names = ["Other"]
    msg = (f"food_prices: units='kgprice' unavailable for 1 country(ies) {names} -- "
           f"their food_acquired carries no ['Price'] column")
    fake["frame"] = _frame(units_unavailable=names)
    fake["warn"] = [(msg, UserWarning), (msg, UserWarning)]
    findings = scan._scan_one_kwarg("food_prices", ["Invented", "Other"],
                                    {"units": "kgprice"}, None, {}, None, {})
    checks = [f.check for f in findings]
    assert checks.count("units_unavailable") == 1
    # The second, independent copy of the warning is still reported.
    assert checks.count("runtime_warning") == 1


def test_phase_1a_drains_the_country_frames_missing_codes(fake):
    fake["frame"] = _frame(missing_codes={"Invented": {"cells": 3, "by_tier": {"C": 3},
                                                       "by_meaning": {"x": 3},
                                                       "variables": 1}})
    findings, _, _ = scan._scan_one_country("household_roster", "Invented")
    (f,) = [f for f in findings if f.check == "missing_codes_report"]
    assert f.status == "warn" and f.country == "Invented"
