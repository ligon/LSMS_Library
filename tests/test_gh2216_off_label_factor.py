"""GH #2216: a reported factor more than 10x from its unit's STATED mass is refused.

Ruling @ligon 2026-12-20, in every country.  The rule lives in
``transformations._reported_factor_rules``, so it judges a reported
``KgFactor``, a shipped table's factor and a sale's ``KgFactor_sold`` alike,
each against the unit it is applied to.  Mass labels only: a volume, an
unsized container, a missing unit and a declared ``u_kg`` are not judged.

One exception: a report of exactly 1 below the band is served and stays named in
``kg_used_off_label``, because the count is then probably in kilograms already.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import (
    KG_FACTOR_REFUSED_ATTR, KG_SOLD_REFUSED_ATTR, KG_USED_OFF_LABEL_ATTR, SURVEY_KG_LABEL_BAND,
    SURVEY_MEDIAN_MIN_REPORTS, _reported_factor_rules, _screen_reported_factors,
    harvest_kg, harvest_kg_factors, sold_kg_factors)

IDX = ["t", "i", "plot", "j", "u"]


def _frame(rows, **extra):
    df = pd.DataFrame(rows, columns=["i", "u", "Quantity", "KgFactor"])
    df = df.assign(t="2009-10", plot="1", j="Maize", **extra).set_index(IDX)
    df["KgFactor"] = df["KgFactor"].astype("float64")
    return df


@pytest.mark.parametrize("unit, report, refused", [
    ("Sack (100 kgs)", 3.0, True),      # 0.03x
    ("Sack (100 kgs)", 9.9, True),
    ("Sack (100 kgs)", 10.0, False),    # the band is inclusive
    ("Sack (100 kgs)", 95.0, False),
    ("Basket (2 kg)", 20.0, False),     # 10x, inclusive
    ("Basket (2 kg)", 90.0, True),
    ("Sack (100 kgs)", 1.0, False),     # exactly 1: the count is probably in kg
    ("Sack (100 kgs)", 1.01, True),
    ("Sack (100 kgs)", 0.99, True),
    ("Gram", 1.0, True),                # the exception is for a LOW report only
    ("Gram", 100.0, True),
    ("Gram", 0.001, False),
    ("Litre", 200.0, False),            # a volume states no mass
    ("Jerrican (20 lts)", 1.5, False),
    ("Sack (unspecified)", 0.5, False),
    ("Unknown", 85.0, False),
])
def test_the_rule_judges_a_report_against_a_stated_mass_only(unit, report, refused):
    df = _frame([("h", unit, 2.0, report)])
    screened, rejected = _screen_reported_factors(df, df["KgFactor"])
    assert rejected.tolist() == [refused]
    assert np.isnan(screened[0]) if refused else screened[0] == report
    assert _reported_factor_rules(df, df["KgFactor"])[1]["off_label"].tolist() == [refused]


def test_the_band_is_the_report_only_band():
    assert SURVEY_KG_LABEL_BAND == (0.1, 10.0)


def test_a_refused_report_falls_to_the_median_then_to_the_label():
    """The order of the layers is unchanged: ``survey_median`` before ``metric``."""
    lone = harvest_kg_factors(_frame([("h", "Sack (100 kgs)", 2.0, 3.0)])).iloc[0]
    assert (lone.KgFactorSource, lone.kg_per_unit) == ("metric", 100.0)
    assert (lone.kg_reported_refused, lone.kg_reported_refused_reason) == (3.0, "off_label")

    rows = [(f"m{k}", "Sack (100 kgs)", 1.0, 80.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    f = harvest_kg_factors(_frame(rows + [("h", "Sack (100 kgs)", 2.0, 3.0)]))
    assert (f.iloc[-1].KgFactorSource, f.iloc[-1].kg_per_unit) == ("survey_median", 80.0)


def test_a_report_of_exactly_one_is_served_and_stays_named():
    """1,200 "sacks" of maize at 1 kg stay 1,200 kg, not 120,000."""
    rows = [(f"m{k}", "Sack (100 kgs)", 1.0, 100.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    df = _frame(rows + [("h", "Sack (100 kgs)", 1200.0, 1.0), ("x", "Gram", 5.0, 1.0)])
    f = harvest_kg_factors(df)
    h, x = f.iloc[-2], f.iloc[-1]
    assert (h.KgFactorSource, h.kg_per_unit) == ("reported", 1.0)
    assert h.kg_used_off_label and h.kg_label_ratio == pytest.approx(0.01)
    assert not h.kg_reported_rejected
    assert (x.KgFactorSource, x.kg_per_unit) == ("metric", 0.001)
    rec = f.attrs[KG_USED_OFF_LABEL_ATTR]
    assert (rec["low"], rec["high"], rec["by_source"]) == (1, 0, {"reported": 1})
    assert harvest_kg(df)["Harvest_kg"].max() == 1200.0


def test_the_waves_median_is_judged_too():
    """A row with no report of its own, served the median of reports of 1: named as well."""
    rows = [(f"m{k}", "Sack (100 kgs)", 1.0, 1.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    f = harvest_kg_factors(_frame(rows + [("none", "Sack (100 kgs)", 1.0, np.nan)]))
    last = f.iloc[-1]
    assert (last.KgFactorSource, last.kg_per_unit) == ("survey_median", 1.0)
    assert last.kg_used_off_label and last.kg_label_ratio == pytest.approx(0.01)
    assert f.attrs[KG_USED_OFF_LABEL_ATTR]["by_source"] == {
        "reported": SURVEY_MEDIAN_MIN_REPORTS, "survey_median": 1}


def test_a_sold_factor_of_exactly_one_is_kept_too():
    df = _frame([("a", "Kg", 1.0, 1.0)], Unit_sold=["Sack (100 kgs)"],
                Quantity_sold=[700.0], KgFactor_sold=[1.0])
    f = sold_kg_factors(df)
    assert (f.KgFactorSoldSource.iloc[0], f.kg_per_sold_unit.iloc[0]) == ("supplied", 1.0)


def test_a_refused_report_enters_no_median():
    rows = [(f"g{k}", "Sack (100 kgs)", 1.0, 80.0) for k in range(SURVEY_MEDIAN_MIN_REPORTS)]
    rows += [(f"b{k}", "Sack (100 kgs)", 1.0, 3.0) for k in range(2 * SURVEY_MEDIAN_MIN_REPORTS)]
    f = harvest_kg_factors(_frame(rows + [("none", "Sack (100 kgs)", 1.0, np.nan)]))
    assert f.iloc[-1].kg_per_unit == 80.0


def test_the_older_reasons_keep_their_rows_and_the_record_counts_the_new_one():
    f = harvest_kg_factors(_frame([
        ("k", "Kg", 1.0, 100.0), ("y", "Sack (100 kgs)", 1.0, 2018.0),
        ("m", "Gram", 1.0, 5000.0), ("o", "Gram", 0.0, 100.0),
        ("ok", "Sack (100 kgs)", 1.0, 90.0)]))
    assert [None if pd.isna(x) else x for x in f.kg_reported_refused_reason] == [
        "kg_unit_not_one", "year_like", "above_max", "off_label", None]
    rec = f.attrs[KG_FACTOR_REFUSED_ATTR]["reported"]
    assert rec["by_reason"] == {"kg_unit_not_one": 1, "year_like": 1, "above_max": 1,
                                "off_label": 1}
    assert (rec["rows"], rec["rows_with_quantity"]) == (4, 3)
    assert f.attrs["kg_factor_sources"]["reported_implausible"] == 4


def test_a_declared_mass_is_not_a_label():
    """Only the label's own mass judges: a declared 50 kg ``Debe`` refuses nothing."""
    f = harvest_kg_factors(_frame([("h", "Debe", 1.0, 2.0)]), unit_kg={"Debe": 50.0})
    assert (f.iloc[0].KgFactorSource, f.iloc[0].kg_per_unit) == ("reported", 2.0)


def test_u_as_a_column_is_judged_the_same():
    df = _frame([("h", "Gram", 1.0, 100.0), ("k", "Sack (50 kgs)", 1.0, 45.0)])
    a = harvest_kg_factors(df)
    b = harvest_kg_factors(df.reset_index("u"))
    assert a.kg_per_unit.tolist() == b.kg_per_unit.tolist() == [0.001, 45.0]


def test_a_shipped_factor_is_judged_against_the_row_it_is_applied_to():
    df = _frame([("h", "Sack (100 kgs)", 1.0, np.nan), ("g", "Sack (50 kgs)", 1.0, np.nan)])
    table = pd.DataFrame({"j": ["Maize"] * 2, "u": ["Sack (100 kgs)", "Sack (50 kgs)"],
                          "KgFactor": [2.0, 48.0]}).set_index(["j", "u"])
    f = harvest_kg_factors(df, shipped_factors=table)
    assert f.KgFactorSource.tolist() == ["metric", "shipped"]
    assert f.kg_shipped_refused_reason.iloc[0] == "off_label"
    assert f.attrs["kg_factor_sources"]["shipped_implausible"] == 1


def test_a_sold_factor_is_judged_against_the_sold_unit():
    """``KgFactor_sold`` is judged against ``Unit_sold``, never the harvest ``u``."""
    df = _frame([("a", "Kg", 1.0, 1.0), ("b", "Sack (100 kgs)", 1.0, 100.0)],
                Unit_sold=["Sack (100 kgs)", "Kg"], Quantity_sold=[2.0, 2.0],
                KgFactor_sold=[4.0, 1.0])
    f = sold_kg_factors(df)
    assert [None if pd.isna(x) else x for x in f.kg_sold_refused_reason] == ["off_label", None]
    assert f.kg_per_sold_unit.tolist() == [100.0, 1.0]
    assert f.attrs[KG_SOLD_REFUSED_ATTR]["by_reason"]["off_label"] == 1


def test_harvest_kg_serves_the_label_mass_for_a_refused_report():
    kg = harvest_kg(_frame([("h", "Gram", 5000.0, 100.0)]))
    assert kg["Harvest_kg"].tolist() == [5.0]
