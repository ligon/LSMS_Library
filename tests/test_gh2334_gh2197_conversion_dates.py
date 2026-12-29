"""Unit tests for GH #2334 (per-table row collection dates) and GH #2197
(fieldwork-midpoint currency-conversion fallbacks).
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.conversion import (
    DATE_SOURCES,
    _conversion_table,
    _load_factors,
    _load_fieldwork_windows,
    convert,
    conversion_targets,
    merge_attrs,
)
from lsms_library.paths import countries_root


def _factor(country: str, year: int, target: str) -> float:
    f = _load_factors()
    sub = f[(f["Country"] == country) & (f["_date"].dt.year == year)]
    return float(sub[target].iloc[0])


# ---------------------------------------------------------------------------
# GH #2334: market_prices row collection dates & unmarked-table Year safety
# ---------------------------------------------------------------------------

def _synthetic_market_prices(country: str = "Mali") -> pd.DataFrame:
    idx = pd.MultiIndex.from_tuples(
        [
            ("2021-22", "Bamako", "Urban", "Rice", "Kg", "row:0"),
            ("2021-22", "Bamako", "Urban", "Rice", "Kg", "row:1"),
            ("2021-22", "Bamako", "Urban", "Rice", "Kg", "row:2"),
            ("2021-22", "Bamako", "Urban", "Rice", "Kg", "row:3"),
        ],
        names=["t", "Region", "Rural", "j", "u", "price_obs"],
    )
    df = pd.DataFrame(
        {
            "Price": [1000.0, 1000.0, 1000.0, 1000.0],
            "Quantity": [1.0, 1.0, 1.0, 1.0],
            "Year": pd.array([2021, 2022, 2022, pd.NA], dtype="Int64"),
            "Month": pd.array([12, 6, pd.NA, pd.NA], dtype="Int64"),
        },
        index=idx,
    )
    df.attrs["country"] = country
    return df


@pytest.mark.parametrize("target", conversion_targets())
def test_market_prices_converts_each_row_by_declared_year_for_all_targets(
    monkeypatch, target
):
    monkeypatch.setattr("lsms_library.conversion._interview_dates", lambda *a, **k: {})
    df = _synthetic_market_prices("Mali")
    with _conversion_table("market_prices"):
        out = convert(df, to=target, country="Mali")

    f21 = _factor("Mali", 2021, target)
    f22 = _factor("Mali", 2022, target)
    assert f21 != f22
    assert out["Price"].tolist() == pytest.approx(
        [1000.0 / f21, 1000.0 / f22, 1000.0 / f22, 1000.0 / f21]
    )
    assert out.attrs["conversion"]["date_sources"] == {
        "interview_date": 0,
        "row_date": 3,
        "fieldwork_midpoint": 0,
        "wave_nominal": 1,
    }


def test_market_prices_rejects_sentinel_years_and_nonfinite_values(monkeypatch):
    """Missing-code sentinels (9998/9999) and +/-inf never silently select the latest factor."""
    monkeypatch.setattr("lsms_library.conversion._interview_dates", lambda *a, **k: {})
    idx = pd.MultiIndex.from_tuples(
        [
            ("2021-22", "Bamako", "Urban", "Rice", "Kg", f"row:{k}")
            for k in range(5)
        ],
        names=["t", "Region", "Rural", "j", "u", "price_obs"],
    )
    df = pd.DataFrame(
        {
            "Price": [1000.0] * 5,
            "Year": [9998, 9999, np.inf, -np.inf, 2022],
            "Month": [12, 99, np.inf, 1, 6],
        },
        index=idx,
    )
    out = convert(df, to="FX", country="Mali", table="market_prices")
    f21 = _factor("Mali", 2021, "FX")
    f22 = _factor("Mali", 2022, "FX")
    assert out["Price"].tolist() == pytest.approx(
        [1000.0 / f21, 1000.0 / f21, 1000.0 / f21, 1000.0 / f21, 1000.0 / f22]
    )
    assert out.attrs["conversion"]["date_sources"] == {
        "interview_date": 0,
        "row_date": 1,
        "fieldwork_midpoint": 0,
        "wave_nominal": 4,
    }


def test_market_prices_month_resolves_monthly_factors(monkeypatch):
    """Month (1-12) participates in the as-of join whenever monthly factors exist."""
    base = _load_factors()
    extra = pd.DataFrame(
        [
            {
                "Country": "Mali",
                "Currency": "XOF",
                "Date": "2022-06",
                "_date": pd.Timestamp("2022-06-01"),
                "FX": 700.0,
            }
        ]
    )
    augmented = (
        pd.concat([base, extra], ignore_index=True)
        .sort_values("_date")
        .reset_index(drop=True)
    )
    monkeypatch.setattr("lsms_library.conversion._load_factors", lambda: augmented)
    monkeypatch.setattr("lsms_library.conversion._interview_dates", lambda *a, **k: {})

    df = _synthetic_market_prices("Mali")
    out = convert(df, to="FX", country="Mali", table="market_prices")
    f21 = _factor("Mali", 2021, "FX")
    f22_jan = float(
        base[(base["Country"] == "Mali") & (base["_date"] == pd.Timestamp("2022-01-01"))][
            "FX"
        ].iloc[0]
    )
    # Row 0: 2021-12 -> f21; Row 1: 2022-06 -> 700.0; Row 2: 2022 (Month NA -> Jan 1) -> f22_jan
    assert out["Price"].tolist()[:3] == pytest.approx(
        [1000.0 / f21, 1000.0 / 700.0, 1000.0 / f22_jan]
    )


def test_unmarked_table_year_column_is_never_used_as_collection_date(monkeypatch):
    """GH #2334 Proposal #2: shocks.Year is shock year, never a conversion date."""
    monkeypatch.setattr("lsms_library.conversion._interview_dates", lambda *a, **k: {})
    idx = pd.MultiIndex.from_tuples(
        [("2018-19", "h1", "Drought"), ("2018-19", "h2", "Flood")],
        names=["t", "i", "Shock"],
    )
    shocks_like = pd.DataFrame(
        {"Value": [1000.0, 1000.0], "Year": [2011, 2019]},
        index=idx,
    )
    f18 = _factor("Uganda", 2018, "FX")
    f11 = _factor("Uganda", 2011, "FX")
    f19 = _factor("Uganda", 2019, "FX")
    assert len({f18, f11, f19}) == 3

    for kw in ({}, {"table": "shocks"}):
        out = convert(shocks_like, to="FX", country="Uganda", **kw)
        assert out["Value"].tolist() == pytest.approx([1000.0 / f18, 1000.0 / f18])
        assert out.attrs["conversion"]["date_sources"]["row_date"] == 0
        assert out.attrs["conversion"]["date_sources"]["wave_nominal"] == 2


def test_country_and_feature_market_prices_numeraire_carry_date_sources(monkeypatch):
    """Country and Feature numeraire= on market_prices convert per row and carry attrs."""
    mali_df = _synthetic_market_prices("Mali").iloc[:2].copy()
    bfa_df = _synthetic_market_prices("Burkina_Faso").iloc[:2].copy()
    frames = {"Mali": mali_df, "Burkina_Faso": bfa_df}

    monkeypatch.setattr(
        ll.Country,
        "_serve_with_proven_empty_visits",
        lambda self, waves, name, currency=None: ll.currency.attach_currency(
            frames[self.name], self.name, name, currency or "index"
        )
        if currency
        else frames[self.name].copy(),
    )

    c_out = ll.Country("Mali", preload_panel_ids=False).market_prices(numeraire="FX")
    f21_m, f22_m = _factor("Mali", 2021, "FX"), _factor("Mali", 2022, "FX")
    assert c_out["Price"].tolist() == pytest.approx([1000.0 / f21_m, 1000.0 / f22_m])
    assert c_out.attrs["conversion"]["date_sources"]["row_date"] == 2

    # Single-country Feature('market_prices') through real Country('Mali').
    feat_mali = ll.Feature("market_prices")(["Mali"], numeraire="PPP-2017")
    p21_m, p22_m = _factor("Mali", 2021, "PPP-2017"), _factor("Mali", 2022, "PPP-2017")
    assert feat_mali.loc["Mali", "Price"].tolist() == pytest.approx(
        [1000.0 / p21_m, 1000.0 / p22_m]
    )
    assert feat_mali.attrs["conversion"]["date_sources"]["row_date"] == 2

    # Two-country Feature('market_prices') pooling Mali + Burkina_Faso.
    monkeypatch.setattr(
        "lsms_library.feature._discover_countries_for_table",
        lambda table_name: ["Mali", "Burkina_Faso"],
    )

    class _FakeCountry:
        def __init__(self, name, **kwargs):
            self.name = name

        def market_prices(self, currency=None, numeraire=None):
            base = ll.currency.attach_currency(
                frames[self.name], self.name, "market_prices", "index"
            )
            with _conversion_table("market_prices"):
                return convert(base, to=numeraire, country=self.name)

    monkeypatch.setattr(ll, "Country", _FakeCountry)
    feat_out = ll.Feature("market_prices")(["Mali", "Burkina_Faso"], numeraire="PPP-2017")
    p21_b, p22_b = (
        _factor("Burkina_Faso", 2021, "PPP-2017"),
        _factor("Burkina_Faso", 2022, "PPP-2017"),
    )
    assert feat_out.loc["Mali", "Price"].tolist() == pytest.approx(
        [1000.0 / p21_m, 1000.0 / p22_m]
    )
    assert feat_out.loc["Burkina_Faso", "Price"].tolist() == pytest.approx(
        [1000.0 / p21_b, 1000.0 / p22_b]
    )
    assert feat_out.attrs["conversion"] == {
        "to": "PPP-2017",
        "source": "lsms_library/conversion/conversion_factors.org",
        "date_sources": {
            "interview_date": 0,
            "row_date": 4,
            "fieldwork_midpoint": 0,
            "wave_nominal": 0,
        },
    }


# ---------------------------------------------------------------------------
# GH #2197: fieldwork-midpoint fallbacks (observed in-window + curated YAML)
# ---------------------------------------------------------------------------

def test_curated_fieldwork_windows_have_valid_dates_evidence_and_active_countries():
    windows = _load_fieldwork_windows()
    assert len(windows) == 6
    root = countries_root()
    registered = set(ll.countries())
    for (ctry, wave), rec in windows.items():
        assert ctry in registered, f"Unregistered/inert country {ctry} in fieldwork_windows.yml"
        assert (root / ctry / wave).is_dir(), f"Missing wave dir {ctry}/{wave}"
        assert rec["start"] <= rec["midpoint"] <= rec["end"]
        assert len(rec["evidence"]) >= 20
    # Ethiopia 2013-14 is intentionally held out (CONTENTS.org:4099-4102).
    assert ("Ethiopia", "2013-14") not in windows


def test_ethiopia_w5_undated_households_and_median_outlier_robustness(monkeypatch):
    """GH #2197 motivating case + median robustness against single-household clock typos."""
    served_dates = {
        ("rural_1", "2021-22"): pd.Timestamp("2022-04-10"),
        ("rural_2", "2021-22"): pd.Timestamp("2022-06-20"),
        ("clock_outlier", "2021-22"): pd.Timestamp("2014-01-01"),
    }
    monkeypatch.setattr(
        "lsms_library.conversion._interview_dates",
        lambda country, waves, strict: served_dates if country == "Ethiopia" else {},
    )
    idx = pd.MultiIndex.from_tuples(
        [
            ("rural_1", "2021-22", "teff"),
            ("urban_undated", "2021-22", "teff"),
        ],
        names=["i", "t", "j"],
    )
    df = pd.DataFrame({"Expenditure": [1000.0, 1000.0]}, index=idx)
    out = convert(df, to="FX", country="Ethiopia")

    fx21 = _factor("Ethiopia", 2021, "FX")
    fx22 = _factor("Ethiopia", 2022, "FX")
    assert fx21 != fx22
    assert out["Expenditure"].tolist() == pytest.approx([1000.0 / fx22, 1000.0 / fx22])
    assert out.attrs["conversion"]["date_sources"] == {
        "interview_date": 1,
        "row_date": 0,
        "fieldwork_midpoint": 1,
        "wave_nominal": 0,
    }

    # On an uncurated wave (Uganda 2018-19), one 2017-01-01 shoulder typo beside
    # majority 2019 fieldwork timestamps does not pull the wave median out of 2019.
    uga_dates = {
        ("u1", "2018-19"): pd.Timestamp("2017-01-01"),
        ("u2", "2018-19"): pd.Timestamp("2019-04-10"),
        ("u3", "2018-19"): pd.Timestamp("2019-05-15"),
    }
    monkeypatch.setattr(
        "lsms_library.conversion._interview_dates",
        lambda country, waves, strict: uga_dates if country == "Uganda" else {},
    )
    uga_df = pd.DataFrame(
        {"Expenditure": [1000.0]},
        index=pd.MultiIndex.from_tuples([("undated_hh", "2018-19", "beans")], names=["i", "t", "j"]),
    )
    uga_out = convert(uga_df, to="FX", country="Uganda")
    assert uga_out["Expenditure"].iloc[0] == pytest.approx(
        1000.0 / _factor("Uganda", 2019, "FX")
    )


def test_curated_window_applies_to_community_prices_and_holds_ethiopia_2013_14(monkeypatch):
    """Ethiopia 2018-19 / 2021-22 and Togo 2018 use curated midpoints, while
    Ethiopia 2013-14 stays at wave_nominal (2013) per CONTENTS.org:4099-4102."""
    calls = []

    def _no_call(country, waves, strict):
        calls.append((country, waves))
        return {}

    monkeypatch.setattr("lsms_library.conversion._interview_dates", _no_call)

    cp_idx = pd.MultiIndex.from_tuples(
        [
            ("2013-14", "ea1", "Teff", "Kg"),
            ("2018-19", "ea1", "Teff", "Kg"),
            ("2021-22", "ea1", "Teff", "Kg"),
        ],
        names=["t", "v", "j", "u"],
    )
    cp = pd.DataFrame({"Price": [1000.0, 1000.0, 1000.0]}, index=cp_idx)
    out_cp = convert(cp, to="FX", country="Ethiopia", table="community_prices")
    assert calls == []
    assert out_cp["Price"].tolist() == pytest.approx(
        [
            1000.0 / _factor("Ethiopia", 2013, "FX"),
            1000.0 / _factor("Ethiopia", 2019, "FX"),
            1000.0 / _factor("Ethiopia", 2022, "FX"),
        ]
    )
    assert out_cp.attrs["conversion"]["date_sources"] == {
        "interview_date": 0,
        "row_date": 0,
        "fieldwork_midpoint": 2,
        "wave_nominal": 1,
    }

    # Explicit interview_dates={} forces wave-nominal fallback on all 3 waves.
    nominal_cp = convert(
        cp, to="FX", country="Ethiopia", table="community_prices", interview_dates={}
    )
    assert nominal_cp["Price"].tolist() == pytest.approx(
        [
            1000.0 / _factor("Ethiopia", 2013, "FX"),
            1000.0 / _factor("Ethiopia", 2018, "FX"),
            1000.0 / _factor("Ethiopia", 2021, "FX"),
        ]
    )
    assert nominal_cp.attrs["conversion"]["date_sources"]["wave_nominal"] == 3

    togo = pd.DataFrame(
        {"Price": [1000.0]},
        index=pd.MultiIndex.from_tuples([("2018", "v1", "Rice", "Kg")], names=["t", "v", "j", "u"]),
    )
    togo_out = convert(togo, to="FX", country="Togo")
    assert togo_out["Price"].iloc[0] == pytest.approx(1000.0 / _factor("Togo", 2019, "FX"))
    assert togo_out.attrs["conversion"]["date_sources"]["fieldwork_midpoint"] == 1


def test_interview_date_unavailable_warning_names_fieldwork_midpoint_when_curated(monkeypatch):
    from lsms_library.conversion import _interview_dates

    _interview_dates.cache_clear()

    class _BrokenEthiopia:
        data_scheme = ["interview_date"]
        waves = ["2013-14", "2021-22"]

        def interview_date(self, waves=None):
            raise FileNotFoundError("synthetic missing dta")

    monkeypatch.setattr(ll, "Country", lambda name, **kw: _BrokenEthiopia())
    try:
        for waves, fallback in [
            (("2021-22",), "fieldwork-midpoint"),
            (("2013-14",), "wave-nominal"),
            (("2013-14", "2021-22"), "fieldwork-midpoint where documented, otherwise wave-nominal"),
        ]:
            with pytest.warns(UserWarning, match=f"falling back to {fallback} dates"):
                assert _interview_dates("Ethiopia", waves, False) == {}
    finally:
        _interview_dates.cache_clear()


def test_merge_conversion_attrs_deepcopies_proxy_and_refuses_mixed_targets():
    inner = {"2021-22": {"rows": 18}}
    s1 = {
        "conversion": {
            "to": "FX",
            "source": "lsms_library/conversion/conversion_factors.org",
            "date_sources": {k: i + 1 for i, k in enumerate(DATE_SOURCES)},
            "annual_proxy": {"Ethiopia": inner},
        }
    }
    s2 = {
        "conversion": {
            "to": "FX",
            "source": "lsms_library/conversion/conversion_factors.org",
            "date_sources": {k: 10 for k in DATE_SOURCES},
        }
    }
    merged = merge_attrs([s1, s2])
    assert merged == {
        "to": "FX",
        "source": "lsms_library/conversion/conversion_factors.org",
        "date_sources": {
            "interview_date": 11,
            "row_date": 12,
            "fieldwork_midpoint": 13,
            "wave_nominal": 14,
        },
        "annual_proxy": {"Ethiopia": {"2021-22": {"rows": 18}}},
    }
    merged["annual_proxy"]["Ethiopia"]["2021-22"]["rows"] = 99
    assert inner["2021-22"]["rows"] == 18

    with pytest.raises(ValueError, match="distinct target numeraires"):
        merge_attrs([s1, {"conversion": {"to": "PPP-2017"}}])
