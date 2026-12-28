"""Tests for phase-2 currency conversion (lsms_library.conversion).

Mostly data-free (the factor table + the convert() engine on synthetic frames);
the Country/Feature numeraire= sugar is cache-gated and skips without microdata.

See lsms_library/conversion.py and conversion_factors.org.
"""
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import convert, Country, Feature
from lsms_library.conversion import (
    conversion_targets,
    _load_factors,
    _wave_to_year,
)
from lsms_library.currency import CURRENCY_LEVEL


@pytest.fixture(autouse=True)
def _no_real_interview_dates(monkeypatch):
    """Keep unit tests data-free: don't auto-load Country.interview_date().

    Patched to {}, convert(interview_dates=None) falls back to the wave-nominal
    date for every row (the historical behavior); tests needing real
    per-household as-of selection pass an explicit interview_dates map.
    """
    import lsms_library.conversion as _cv
    monkeypatch.setattr(_cv, "_interview_dates", lambda country, waves, strict: {})


# ---------------------------------------------------------------------------
# Factor table
# ---------------------------------------------------------------------------

def test_factor_table_loads_with_parsed_date():
    f = _load_factors()
    assert {"Country", "Date", "_date", "FX", "PPP-2017"}.issubset(f.columns)
    assert pd.api.types.is_datetime64_any_dtype(f["_date"])


def test_w5_postharvest_rates_are_scoped_to_automatically_loaded_dates(monkeypatch):
    """#2221. Preserve the date memo and caller overrides, even in pooled frames."""
    from lsms_library import conversion

    dates = {("a", "2021-22"): pd.Timestamp("2014-07-10"),
             ("a", "2018-19"): pd.Timestamp("2014-01-02"),
             ("b", "2021-22"): pd.Timestamp("2022-05-12")}
    original = dates.copy()
    monkeypatch.setattr(conversion, "_interview_dates", lambda country, waves, strict: dates)
    # EthiopiaRHS shares the currency and rate table values, but not the exception.
    rows = [("Ethiopia", "2021-22", "a"), ("EthiopiaRHS", "2021-22", "a"),
            ("Ethiopia", "2018-19", "a"), ("Ethiopia", "2021-22", "b"),
            ("Ethiopia", "2021-22", "c"), ("Ethiopia", "2021-22", "a")]
    idx = pd.MultiIndex.from_tuples(rows, names=["country", "t", "i"])
    frame = pd.DataFrame({"Expenditure": 100., "Quantity": 3.}, index=idx)
    converted = convert(frame, "FX")
    assert converted.Expenditure.tolist() == pytest.approx(
        [100 / rate for rate in (51.756, 19.586, 19.586, 51.756, 51.756, 51.756)])
    # The row without a date takes the fieldwork midpoint (#2197).
    # Only the two 2014 W5 observations get the annual proxy (#2221).
    assert converted.attrs["conversion"]["date_sources"] == {
        "interview_date": 5, "row_date": 0,
        "fieldwork_midpoint": 1, "wave_nominal": 0,
    }
    assert converted.Quantity.equals(frame.Quantity)
    assert converted.attrs["conversion"]["annual_proxy"] == {
        "country": "Ethiopia", "wave": "2021-22", "recorded_year": 2014,
        "factor_year": 2022, "rows": 2,
    }
    assert dates == original
    single = frame.iloc[[0]].droplevel("country")
    single.attrs["country"] = "Ethiopia"
    assert convert(single, "PPP-2017").Expenditure.iloc[0] == pytest.approx(100 / 22.124)
    for supplied, rate in [(dates, 6.349), ({"Ethiopia": dates}, 6.349), ({}, 16.524)]:
        result = convert(single, "PPP-2017", interview_dates=supplied)
        assert result.Expenditure.iloc[0] == pytest.approx(100 / rate)
        assert "annual_proxy" not in result.attrs["conversion"]
    assert dates == original


@pytest.mark.parametrize("annual", [2022, "2022", None])
def test_w5_postharvest_requires_the_annual_rate(monkeypatch, annual):
    """A rate for January or a previous year cannot substitute for the annual rate."""
    from lsms_library import conversion

    dates = {("a", "2021-22"): pd.Timestamp("2014-01-01"),
             ("b", "2021-22"): pd.Timestamp("2022-06-01")}
    monkeypatch.setattr(conversion, "_interview_dates", lambda country, waves, strict: dates)
    rows = [(2014, 2), (2021, 3), ("2022-01", 4), ("2022-03-15", 5)]
    if annual is not None:
        rows.append((annual, 6))
    factors = pd.DataFrame(rows, columns=["Date", "FX"])
    factors["Country"] = "Ethiopia"
    factors["_date"] = factors.Date.map(conversion._parse_date)
    monkeypatch.setattr(conversion, "_load_factors", lambda: factors)
    index = pd.MultiIndex.from_tuples(list(dates), names=["i", "t"])
    frame = pd.DataFrame({"Expenditure": [30., 30.]}, index=index)
    if annual is None:
        # A missing wave year and a missing proxy factor for the same
        # country must both be reportable in one warning.
        frame.loc[("c", "undated"), "Expenditure"] = 30.
        with pytest.warns(UserWarning, match="no factor.*Ethiopia.*2022"):
            out = convert(frame, "FX", country="Ethiopia")
        assert pd.isna(out.Expenditure.iloc[0])
        assert pd.isna(out.Expenditure.iloc[2])
    else:
        out = convert(frame, "FX", country="Ethiopia")
        assert out.Expenditure.iloc[0] == 5.
    assert out.Expenditure.iloc[1] == 6.


def test_conversion_keeps_the_ordinary_record_and_the_annual_proxy():
    from lsms_library.feature import _ATTRS_CARRIERS

    carrier = next(c for c in _ATTRS_CARRIERS if c.name == "conversion")
    result = pd.DataFrame()
    ordinary = {"conversion": {"to": "FX"}}
    affected = {"conversion": {"to": "FX", "annual_proxy": {"rows": 4}}}
    carrier.attach(result, [{}, ordinary])
    assert result.attrs["conversion"] == ordinary["conversion"]
    assert "annual_proxy" not in result.attrs["conversion"]
    carrier.attach(result, [ordinary, affected])
    assert result.attrs["conversion"] == affected["conversion"]


def test_conversion_targets_excludes_helpers():
    t = conversion_targets()
    assert "PPP-2017" in t and "FX" in t
    assert "CPI" not in t          # helper, not a divisor target
    assert "Currency" not in t and "Date" not in t


def test_country_keyed_not_currency_keyed():
    """Mali and Niger share FX (XOF) but must have distinct PPP (country-level)."""
    f = _load_factors()

    def cell(country, year, col):
        return f.loc[(f["Country"] == country) & (f["Date"] == year), col].iloc[0]

    assert cell("Mali", 2018, "FX") == cell("Niger", 2018, "FX")          # shared XOF
    assert cell("Mali", 2018, "PPP-2017") != cell("Niger", 2018, "PPP-2017")


@pytest.mark.parametrize("wave,year", [
    ("2005-06", 2005), ("2018-19", 2018), ("2019", 2019), ("2008-15", 2008),
])
def test_wave_to_year(wave, year):
    assert _wave_to_year(wave) == year


# ---------------------------------------------------------------------------
# convert(): synthetic frames (no microdata)
# ---------------------------------------------------------------------------

def _uganda_frame():
    idx = pd.MultiIndex.from_tuples(
        [("h1", "2019-20", "rice"), ("h2", "2019-20", "maize")],
        names=["i", "t", "j"],
    )
    df = pd.DataFrame({"Expenditure": [1_287_000.0, 2_574_000.0]}, index=idx)
    df.attrs["country"] = "Uganda"
    df.attrs["id_converted"] = True
    return df


def test_convert_ppp_exact_and_relabel():
    out = convert(_uganda_frame(), to="PPP-2017")   # Uganda 2019 factor = 1287.0
    assert list(out["Expenditure"]) == [1000.0, 2000.0]
    assert CURRENCY_LEVEL in out.columns or CURRENCY_LEVEL in out.index.names
    label = (out[CURRENCY_LEVEL] if CURRENCY_LEVEL in out.columns
             else out.index.get_level_values(CURRENCY_LEVEL))
    assert set(pd.unique(label)) == {"PPP-2017"}
    assert out.attrs["conversion"]["to"] == "PPP-2017"
    assert out.attrs.get("id_converted") is True   # preserved across convert


def test_convert_country_recovery_modes():
    # via attrs
    assert convert(_uganda_frame(), to="FX")["Expenditure"].notna().all()
    # via explicit arg (attrs stripped)
    df = _uganda_frame(); df.attrs.clear()
    assert convert(df, to="FX", country="Uganda")["Expenditure"].notna().all()
    # via 'country' index level
    fidx = pd.MultiIndex.from_tuples([("Uganda", "h1", "2019-20", "rice")],
                                     names=["country", "i", "t", "j"])
    fdf = pd.DataFrame({"Expenditure": [1_287_000.0]}, index=fidx)
    assert convert(fdf, to="PPP-2017")["Expenditure"].iloc[0] == 1000.0
    # none available -> error
    df2 = _uganda_frame(); df2.attrs.clear()
    with pytest.raises(ValueError):
        convert(df2, to="FX")


def test_convert_mali_niger_country_level_ppp():
    idx = pd.MultiIndex.from_tuples(
        [("Mali", "h1", "2018-19", "rice"), ("Niger", "h2", "2018-19", "rice")],
        names=["country", "i", "t", "j"])
    df = pd.DataFrame({"Expenditure": [1985.0, 2509.0]}, index=idx)
    out = convert(df, to="PPP-2017")
    # 1985 / 198.5 == 10 ; 2509 / 250.9 == 10  (distinct divisors, same real value)
    assert out["Expenditure"].round(3).tolist() == [10.0, 10.0]
    fx = convert(df, to="FX")     # shared XOF divisor 555.4
    assert fx["Expenditure"].iloc[0] != out["Expenditure"].iloc[0]


def test_convert_redenomination_wave_uses_contemporaneous_factor():
    # GhanaLSS 2005-06 is old cedi (GHC); the table holds the contemporaneous
    # GHC factor (rebased x 10,000), so the wave converts (no longer NA).
    idx = pd.MultiIndex.from_tuples([("h1", "2005-06", "rice")], names=["i", "t", "j"])
    df = pd.DataFrame({"Expenditure": [37272.0]}, index=idx)
    df.attrs["country"] = "GhanaLSS"
    out = convert(df, to="PPP-2017")
    # PPP-2017(GhanaLSS, 2005) = 3727.2 GHC/intl$  ->  37272 / 3727.2 = 10.0
    assert out["Expenditure"].iloc[0] == pytest.approx(10.0, rel=1e-3)
    assert out["Expenditure"].notna().all()


def test_convert_tajikistan_1999_fx_ok_ppp_na():
    # 1999 is pre-reform TJR; FX is present (contemporaneous), but WDI has no
    # 1999 Tajikistan CPI, so PPP-2017 is NA + a 'no factor' warning.
    idx = pd.MultiIndex.from_tuples([("h1", "1999", "rice")], names=["i", "t", "j"])
    df = pd.DataFrame({"Expenditure": [1237.8]}, index=idx)
    df.attrs["country"] = "Tajikistan"
    assert convert(df, to="FX")["Expenditure"].iloc[0] == pytest.approx(1.0, rel=1e-3)
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        ppp = convert(df, to="PPP-2017")
    assert ppp["Expenditure"].isna().all()
    assert any("no factor" in str(x.message) for x in w)


def test_convert_missing_factor_is_na():
    idx = pd.MultiIndex.from_tuples([("h1", "1850", "rice")], names=["i", "t", "j"])
    df = pd.DataFrame({"Expenditure": [10.0]}, index=idx)
    df.attrs["country"] = "Uganda"
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        out = convert(df, to="FX")
    assert out["Expenditure"].isna().all()
    assert any("no factor" in str(x.message) for x in w)


def test_convert_bad_target_raises():
    with pytest.raises(ValueError):
        convert(_uganda_frame(), to="NOPE")


def test_convert_no_monetary_columns_noop():
    idx = pd.MultiIndex.from_tuples([("h1", "2019-20", "rice")], names=["i", "t", "j"])
    df = pd.DataFrame({"HouseholdSize": [4]}, index=idx)
    df.attrs["country"] = "Uganda"
    with warnings.catch_warnings(record=True):
        warnings.simplefilter("always")
        out = convert(df, to="FX")
    assert "HouseholdSize" in out.columns and out["HouseholdSize"].iloc[0] == 4


# ---------------------------------------------------------------------------
# As-of by interview date
# ---------------------------------------------------------------------------

def test_convert_asof_per_household_interview_date():
    # Same wave, two households interviewed in different calendar years -> each
    # gets its contemporaneous (as-of) factor.  Uganda PPP-2017: 2018=1251.1,
    # 2019=1287.0.
    idx = pd.MultiIndex.from_tuples(
        [("h1", "2018-19", "rice"), ("h2", "2018-19", "rice")],
        names=["i", "t", "j"])
    df = pd.DataFrame({"Expenditure": [1_000_000.0, 1_000_000.0]}, index=idx)
    df.attrs["country"] = "Uganda"
    idates = {("h1", "2018-19"): pd.Timestamp("2018-11-15"),
              ("h2", "2018-19"): pd.Timestamp("2019-03-10")}
    out = convert(df, to="PPP-2017", interview_dates=idates)
    v = out["Expenditure"].tolist()
    assert v[0] == pytest.approx(1_000_000 / 1251.1, rel=1e-3)   # 2018 factor
    assert v[1] == pytest.approx(1_000_000 / 1287.0, rel=1e-3)   # 2019 factor
    assert v[0] != v[1]


def test_convert_falls_back_to_wave_year_without_interview_date():
    idx = pd.MultiIndex.from_tuples(
        [("h1", "2018-19", "rice"), ("h2", "2018-19", "rice")],
        names=["i", "t", "j"])
    df = pd.DataFrame({"Expenditure": [1_000_000.0, 1_000_000.0]}, index=idx)
    df.attrs["country"] = "Uganda"
    out = convert(df, to="PPP-2017", interview_dates={})   # no dates -> wave year 2018
    v = out["Expenditure"].tolist()
    assert v[0] == v[1] == pytest.approx(1_000_000 / 1251.1, rel=1e-3)


# ---------------------------------------------------------------------------
# Country API guards (fire before any data load)
# ---------------------------------------------------------------------------

def test_country_numeraire_guards():
    uga = Country("Uganda", preload_panel_ids=False)
    with pytest.raises(ValueError):   # mutually exclusive with currency=
        uga.food_expenditures(currency="index", numeraire="PPP-2017")
    with pytest.raises(TypeError):    # non-monetary table
        uga.household_roster(numeraire="PPP-2017")
    with pytest.raises(ValueError):   # unknown target
        uga.food_expenditures(numeraire="NOPE")


# ---------------------------------------------------------------------------
# End-to-end (cache-gated)
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_country_numeraire_end_to_end():
    uga = Country("Uganda", preload_panel_ids=False)
    try:
        ppp = uga.food_expenditures(numeraire="PPP-2017")
    except Exception as exc:
        pytest.skip(f"food_expenditures unavailable: {exc}")
    if ppp.empty:
        pytest.skip("food_expenditures empty (no microdata)")
    assert CURRENCY_LEVEL in ppp.index.names
    assert set(ppp.index.get_level_values(CURRENCY_LEVEL).unique()) == {"PPP-2017"}
    assert ppp.attrs["conversion"]["to"] == "PPP-2017"


@pytest.mark.requires_s3
def test_feature_numeraire_end_to_end():
    try:
        f = Feature("food_expenditures")(["Mali", "Niger"], numeraire="PPP-2017")
    except Exception as exc:
        pytest.skip(f"Feature unavailable: {exc}")
    if f.empty or CURRENCY_LEVEL not in f.index.names:
        pytest.skip("Mali/Niger food_expenditures unavailable")
    assert set(f.index.get_level_values(CURRENCY_LEVEL).unique()) == {"PPP-2017"}
