"""GH #1755: a REPORTED ``KgFactor`` against the mass its unit's sale prices imply.

Ruling @ligon 2026-12-11 (R1-R42 "defaults"; R20 b): extend the report-only
GH #1559 price screen to a reported ``KgFactor`` on crops; prices stay
comparison evidence (no price-implied rung).  Disclosure, not alteration: the
screen names rows on Site Q's channels and returns its input unchanged; it
READS ``transformations._screen_reported_factors`` to say whether a factor
passes the existing rules (``accepted``) or is already refused (``rejected``).

The synthetic frames are the #1559 test's Niger shape with a ``KgFactor``
column (Mali 2017-18 carries one, ``s7fq13d``, GH #1749).  What the screen
names on the real data is pinned at the bottom, cache-gated.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as R
from lsms_library import quantity_audit as Q
from lsms_library.quantity_audit import (
    QuantityImplausibleError,
    QuantityImplausibleWarning,
    ReportedKgFactorPriceWarning,
    SurveyKgPriceWarning,
    audit_reported_kg_factor_prices,
    check_quantities,
    quantity_reports,
    reported_kg_factor_price_factors,
    survey_kg_price_factors,
)

INDEX = ["t", "i", "plot_id", "crop", "u", "condition"]
SITE = "reported-kg-factor-price"
SURVEY_SITE = "survey-kg-price"


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.delenv("LSMS_QUANTITY_STRICT", raising=False)
    Q._clear_quantity_reports()
    yield
    Q._clear_quantity_reports()


def _row(i, u, *, t="2017-18", crop="Mil", condition="unknown_condition",
         q=np.nan, factor=np.nan, kg=None, sold=np.nan, value=np.nan,
         unit_sold=None, plot="1_1"):
    row = {"t": t, "i": i, "plot_id": plot, "crop": crop, "u": u,
           "condition": condition, "Quantity": q, "KgFactor": factor,
           "Quantity_sold": sold, "Value_sold": value, "Unit_sold": unit_sold,
           "Condition_sold": None}
    if kg is not None:
        row["Quantity_kg"] = kg
    return row


def _frame(rows):
    df = pd.DataFrame(rows).set_index(INDEX)
    for c in ("Quantity", "KgFactor", "Quantity_sold", "Value_sold", "Quantity_kg"):
        if c in df.columns:
            df[c] = df[c].astype("float64")
    return df


def _market(t="2017-18", crop="Mil", *, kg_price=200.0, tiya_price=500.0,
            n_kg=10, n_sack=6, n_tiya=10):
    """Kg and 100 kg sack sales at ``kg_price``/kg; Tiya sales at ``tiya_price``:
    2.5 kg a tiya.  Sale rows report no factor of their own."""
    rows = []
    for k in range(n_kg):
        p = kg_price * (1 + 0.01 * (k - n_kg / 2))
        rows.append(_row(f"mkg{k}", "Kg", t=t, crop=crop, q=10.0, sold=10.0,
                         value=10.0 * p, unit_sold="Kg"))
    for k in range(n_sack):
        rows.append(_row(f"msac{k}", "Sac de 100 kg", t=t, crop=crop, q=2.0, sold=2.0,
                         value=2.0 * 100 * kg_price, unit_sold="Sac de 100 kg"))
    for k in range(n_tiya):
        p = tiya_price * (1 + 0.01 * (k - n_tiya / 2))
        rows.append(_row(f"mti{k}", "Tiya", t=t, crop=crop, q=10.0, sold=10.0,
                         value=10.0 * p, unit_sold="Tiya"))
    return rows


def _harvests(*, n=20, factor=2.5, extra=(), t="2017-18", crop="Mil"):
    rows = [_row(f"h{k}", "Tiya", t=t, crop=crop, q=10.0, factor=factor) for k in range(n)]
    rows.extend(extra)
    return rows


def _site(reports=None, site=SITE):
    reports = quantity_reports() if reports is None else reports
    return [r for r in reports if r.get("site") == site]


def _named(reports):
    return sorted((r["wave"], r["direction"], o["i"], o["value"], o["status"])
                  for r in reports for o in r["offenders"])


# ---------------------------------------------------------------------------
# The rule
# ---------------------------------------------------------------------------

def test_names_high_low_and_rejected_and_changes_nothing():
    df = _frame(_market() + _harvests(extra=[
        _row("big", "Tiya", q=10.0, factor=30.0),     # 12x, passes the rules
        _row("small", "Tiya", q=10.0, factor=0.2),    # 1/12.5
        _row("cart", "Tiya", q=3.0, factor=1000.0),   # 400x, above KG_FACTOR_MAX
    ]))
    before = df.copy()
    with pytest.warns(ReportedKgFactorPriceWarning):
        out = check_quantities(df, country="Testland", table="crop_production")
    assert out is df
    pd.testing.assert_frame_equal(df, before)
    reports = _site(quantity_reports(country="Testland", table="crop_production"))
    assert _named(reports) == [("2017-18", "high", "big", 30.0, "accepted"),
                               ("2017-18", "high", "cart", 1000.0, "rejected"),
                               ("2017-18", "low", "small", 0.2, "accepted")]
    for r in reports:
        assert r["column"] == "KgFactor" and r["table"] == "crop_production"
        assert r["band"] == [0.1, 10.0]
        assert r["n_judged"] == 23 and r["rows"] == len(df)
        assert r["n_judged_accepted"] == 22 and r["n_judged_rejected"] == 1
        for o in r["offenders"]:
            assert o["implied"] == pytest.approx(2.5, rel=0.02)
            assert o["rung"] == "t,j,u" and o["u"] == "Tiya"
            assert o["survey_kg_on_row"] is False
    high = next(r for r in reports if r["direction"] == "high")
    assert high["n_implausible"] == 2
    assert high["n_implausible_accepted"] == 1 and high["n_implausible_rejected"] == 1
    # No survey kilograms in the frame, so the #1559 screen has nothing to say.
    assert _site(site=SURVEY_SITE) == []


def test_ordinary_factors_are_silent():
    df = _frame(_market() + _harvests(factor=3.5))
    assert audit_reported_kg_factor_prices(df, country="X") == []
    factors = reported_kg_factor_price_factors(df)
    judged = factors["reported_over_implied"].dropna()
    assert len(judged) == 20 and judged.between(1.3, 1.5).all()
    assert set(factors["reported_factor_status"].dropna()) == {"accepted"}


def test_the_warning_is_site_q_s_and_the_lever_is_site_q_s(monkeypatch):
    assert issubclass(ReportedKgFactorPriceWarning, SurveyKgPriceWarning)
    assert issubclass(ReportedKgFactorPriceWarning, QuantityImplausibleWarning)
    df = _frame(_market() + _harvests(extra=[_row("big", "Tiya", q=10.0, factor=30.0)]))
    monkeypatch.setenv("LSMS_QUANTITY_STRICT", "1")
    with pytest.raises(QuantityImplausibleError):
        check_quantities(df, country="X", table="crop_production")


def test_each_screen_has_its_own_guard(monkeypatch):
    df = _frame(_market() + _harvests(extra=[_row("big", "Tiya", q=10.0, factor=30.0)]))

    def boom(*args, **kwargs):
        raise RuntimeError("injected")

    original = Q.audit_survey_kg_prices
    monkeypatch.setattr(Q, "audit_survey_kg_prices", boom)
    with pytest.warns(SurveyKgPriceWarning) as caught:
        check_quantities(df, country="X", table="crop_production")
    assert any("could not run" in str(w.message) for w in caught)
    assert len(_site()) == 1
    Q._clear_quantity_reports()
    monkeypatch.setattr(Q, "audit_survey_kg_prices", original)
    monkeypatch.setattr(Q, "audit_reported_kg_factor_prices", boom)
    with pytest.warns(ReportedKgFactorPriceWarning, match="could not run"):
        check_quantities(df, country="X", table="crop_production")
    assert _site() == []


def test_only_crop_production_is_screened():
    df = _frame(_market() + _harvests(extra=[_row("big", "Tiya", q=10.0, factor=30.0)]))
    assert audit_reported_kg_factor_prices(df, country="X", table="food_acquired") == []


@pytest.mark.parametrize("change", ["no_factor_column", "zero_factor", "zero_quantity",
                                    "stated_mass_unit", "no_sales"])
def test_what_is_not_judged(change):
    extra = [_row("big", "Tiya", q=10.0, factor=30.0)]
    rows = _market() + _harvests(extra=extra)
    if change == "zero_factor":
        rows[-1]["KgFactor"] = 0.0
    elif change == "zero_quantity":
        rows[-1]["Quantity"] = 0.0
    elif change == "stated_mass_unit":
        rows[-1]["u"] = "Sac de 100 kg"
    elif change == "no_sales":
        rows = _harvests(extra=extra)
    df = _frame(rows)
    if change == "no_factor_column":
        df = df.drop(columns="KgFactor")
    assert audit_reported_kg_factor_prices(df, country="X") == []


def test_a_row_with_survey_kilograms_is_judged_on_each_site_once():
    """The #1559 screen judges the row's Quantity_kg, this one its KgFactor; the
    two are filed apart and each counts the row once."""
    rows = _market() + _harvests(extra=[
        _row("both", "Tiya", q=10.0, factor=30.0, kg=500.0),   # 12x and 20x
    ])
    for r in rows:
        r.setdefault("Quantity_kg", np.nan)
    df = _frame(rows)
    with pytest.warns(SurveyKgPriceWarning):
        check_quantities(df, country="X", table="crop_production")
    ours, theirs = _site(), _site(site=SURVEY_SITE)
    assert [o["i"] for r in ours for o in r["offenders"]] == ["both"]
    assert [o["i"] for r in theirs for o in r["offenders"]] == ["both"]
    assert ours[0]["offenders"][0]["survey_kg_on_row"] is True
    assert ours[0]["column"] == "KgFactor" and theirs[0]["column"] == "kg_survey"


def test_the_survey_screen_is_unmoved_by_the_shared_reference():
    """The refactor (one reference for both screens) leaves #1559's output as it was."""
    rows = _market() + _harvests(extra=[_row("both", "Tiya", q=10.0, factor=30.0, kg=500.0)])
    for r in rows:
        r.setdefault("Quantity_kg", np.nan)
    df = _frame(rows)
    survey = survey_kg_price_factors(df)
    ours = reported_kg_factor_price_factors(df)
    pd.testing.assert_series_equal(survey["kg_price_implied"].dropna(),
                                   ours.loc[survey["kg_price_implied"].notna(), "kg_price_implied"])
    assert list(survey.columns) == [
        "kg_survey", "kg_price_implied", "kg_price_rung", "kg_price_n_unit", "kg_price_n_kg",
        "kg_price_unit_price", "kg_price_kg_price", "survey_over_implied", "kg_price_flag"]


def test_a_feature_frame_keeps_countries_apart():
    a = _frame(_market() + _harvests(extra=[_row("big", "Tiya", q=10.0, factor=30.0)]))
    b = _frame(_market(tiya_price=5000.0) + _harvests(factor=25.0))
    pooled = pd.concat({"A": a, "B": b}, names=["country"])
    reports = audit_reported_kg_factor_prices(pooled, country="?")
    assert [(r["country"], o["i"]) for r in reports for o in r["offenders"]] == [("A", "big")]


# ---------------------------------------------------------------------------
# The cache: report-only code on the read path, in no build fingerprint
# ---------------------------------------------------------------------------

_ENTRY_POINTS = ("lsms_library.quantity_audit.audit_reported_kg_factor_prices",
                 "lsms_library.quantity_audit.reported_kg_factor_price_factors",
                 "lsms_library.quantity_audit.check_quantities")
_TOKEN = "_REPORTED_KG_FACTOR_PRICE_SITE"


def _a_future_build_callable(df):
    """A module-level build-path caller of the screen, the call site the exclusion
    defends against (see the #1559 test's twin)."""
    return audit_reported_kg_factor_prices(df, country="X")


def test_the_entry_points_are_excluded():
    for name in _ENTRY_POINTS:
        assert name in R._EXCLUDED_CALLABLES, name


def test_the_exclusion_keeps_the_screen_out_and_this_test_can_fail(monkeypatch):
    with_exclusion = R._closure_parts(_a_future_build_callable, set())
    assert not [p for p in with_exclusion if _TOKEN in p]
    monkeypatch.setattr(R, "_EXCLUDED_CALLABLES",
                        R._EXCLUDED_CALLABLES - set(_ENTRY_POINTS))
    without = R._closure_parts(_a_future_build_callable, set())
    assert [p for p in without if _TOKEN in p], "the probe is vacuous"


def test_no_shipped_fingerprint_contains_the_screen():
    seen, parts = set(), []
    for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    assert parts
    assert not [p.split("=")[0] for p in parts
                if _TOKEN in p or "reported_kg_factor_price" in p]
