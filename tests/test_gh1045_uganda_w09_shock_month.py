"""GH #1045: preserve Uganda 2009-10's distinct shock month prefix."""
from __future__ import annotations

import runpy
import sys

import pandas as pd
import pytest

from lsms_library import datetime_parse as DP, local_tools
from lsms_library.paths import countries_root


SCRIPT = countries_root() / "Uganda" / "2009-10" / "_" / "shocks.py"


@pytest.fixture(autouse=True)
def _isolate_reports(monkeypatch):
    monkeypatch.setattr(DP, "_DATETIME_LEDGER", {})


def _run(monkeypatch, rows, cover_rows, written):
    shock = pd.DataFrame(rows, columns=["HHID", "h16q00", "h16q02a", "h16q02b"])
    shock["h16q02a"] = shock["h16q02a"].astype("category")
    # Invented occurrence answer No with recorded follow-ups (GH #1917): THE
    # RULE serves every row; the stock path emits the rows with a month and a
    # dated cover, and the rest are appended with no Year, Onset or Derivation
    # (pinned in tests/test_gh1917_uganda_shocks_occurrence.py).
    shock = shock.assign(
        h16q01="No", h16q3a="Yes", h16q3b="No", h16q3c=None, h16q3d="Yes",
        h16q4a="Used savings", h16q4b="Other (specify)", h16q4c=None,
    )
    cover = pd.DataFrame(cover_rows, columns=["HHID", "h1bq2c", "h1bq2b"])
    cover["h1bq2a"] = 32  # The cover day is deliberately unused.
    frames = {"../Data/GSEC16.dta": shock, "../Data/GSEC1.dta": cover}

    def reader(path, convert_categoricals=True):
        assert convert_categoricals
        return frames[str(path)].copy(deep=True)

    def writer(frame, name, **kwargs):
        written.append((frame.copy(deep=True), name, kwargs))

    with monkeypatch.context() as patch:
        patch.setattr(local_tools, "get_dataframe", reader)
        patch.setattr(local_tools, "to_parquet", writer)
        patch.setattr(sys, "path", sys.path.copy())
        runpy.run_path(str(SCRIPT))


def test_w09_prefix_and_duration_branches_preserve_exact_typed_output(monkeypatch):
    # Identifier, admitted label, duration, cover year/month, inferred year/onset.
    # Long durations and spellings are invented stock-domain controls.
    cases = [
        ("long-below", "Feb (annotated)", 13.0, 2010, 1, 2010, -1),
        ("long-boundary", "FEBRUARY", 13.0, 2010, 3, 2009, 13),
        ("long-floor", "January", 25.0, 2010, 2, 2009, 13),
        ("twelve-gap-two", "Mar!", 12.0, 2010, 1, 2008, 22),
        ("twelve-gap-one", "Feb", 12.0, 2010, 1, 2009, 11),
        ("later-month", "November (note)", 2.0, 2010, 6, 2009, 7),
        ("earlier-month", "May-fragment", 2.0, 2010, 6, 2010, 1),
        ("same-zero", "jul", 0.0, 2010, 7, 2010, 0),
        ("same-one", "Janvier", 1.0, 2010, 1, 2010, 0),
        ("same-two", "AUGUST", 2.0, 2010, 8, 2009, 12),
        ("no-duration", "December", None, 2010, 12, 2009, 12),
    ]
    rows = [(hh, hh, month, duration) for hh, month, duration, *_ in cases]
    covers = [(hh, year, month) for hh, _, _, year, month, _, _ in reversed(cases)]
    written = []
    _run(monkeypatch, rows, covers, written)
    ((out, name, _),) = written
    assert name == "shocks.parquet"
    keys = [row[0] for row in cases]
    n = len(keys)
    expected = pd.DataFrame({
        "i": keys,
        "t": ["2009-10"] * n,
        "Shock": pd.Categorical(keys),
        "Year": pd.array([row[5] for row in cases], dtype="Int64"),
        # GH #1917: the month as recorded (admitted by the stock route).
        "Month": pd.array([2, 2, 1, 3, 2, 11, 5, 7, 1, 8, 12], dtype="Int64"),
        "Onset": pd.array([row[6] for row in cases], dtype="Int64"),
        "Duration": pd.Series([row[2] for row in cases], dtype="float64"),
        "AffectedIncome": pd.array([True] * n, dtype="boolean"),
        "AffectedAssets": pd.array([False] * n, dtype="boolean"),
        "AffectedProduction": pd.array([pd.NA] * n, dtype="boolean"),
        "AffectedConsumption": pd.array([True] * n, dtype="boolean"),
        "HowCoped0": pd.Categorical(["Used savings"] * n),
        "HowCoped1": pd.Categorical(["Other (specify)"] * n),
        "HowCoped2": pd.Categorical.from_codes(
            [-1] * n, categories=pd.Index([], dtype="object")),
        "Experienced": pd.array([False] * n, dtype="boolean"),
        # GH #1917: every Year here is estimated, and the row says so.
        "Derivation": pd.array(["Uganda::shocks::year-inferred"] * n, dtype="string"),
    }).set_index(["i", "t", "Shock"])
    pd.testing.assert_frame_equal(out, expected, check_exact=True)


def test_w09_cover_filter_and_duplicate_valid_dates_remain_distinct(monkeypatch):
    written = []
    _run(monkeypatch, [
        ("twice", "one", "February", 1.0),
        ("missing-shock", "none", None, 2.0),
        ("missing-year", "none", "May", 2.0),
        ("missing-month", "none", "June", 2.0),
        ("unmatched", "none", "July", 2.0),
    ], [
        ("twice", 2010, 1), ("twice", 2010, None), ("twice", 2010, 2),
        ("missing-shock", 2010, 13), ("missing-year", None, 6),
        ("missing-month", 2010, None), ("unrelated", 2010, 13),
    ], written)
    ((out, _, _),) = written
    # The stock rows: one per dated cover of "twice".  GH #1917: the rows it
    # drops (no month, a cover with no date, no cover) are served after them,
    # with their recorded month and no estimate.
    stock = [("twice", "2009-10", "one")] * 2
    appended = [(hh, "2009-10", "none") for hh in
                ("missing-shock", "missing-year", "missing-month", "unmatched")]
    assert out.index.tolist() == stock + appended
    assert out["Year"].tolist()[:2] == [2009, 2010]
    assert out["Onset"].tolist()[:2] == [11, 0]
    tail = out.iloc[2:]
    assert tail["Year"].isna().all() and tail["Onset"].isna().all()
    assert tail["Derivation"].isna().all()
    assert tail["Month"].tolist() == [pd.NA, 5, 6, 7]


@pytest.mark.parametrize("token", [" January", "Ja", "01", "Unknown"])
def test_w09_unadmitted_prefix_refuses_even_before_unmatched_key_drops(monkeypatch, token):
    written = []
    with pytest.raises(ValueError):
        _run(monkeypatch, [("bad", "one", token, 2.0),
                          ("valid", "two", "May", 2.0)],
             [("valid", 2010, 6)], written)
    assert not written
    assert DP.datetime_reports("Uganda", "shocks") == []


@pytest.mark.parametrize("token", ["", 7])
def test_w09_matched_missing_prefix_still_refuses_after_month_assembly(monkeypatch, token):
    written = []
    with pytest.raises(AttributeError, match="NaTType.*attribute 'n'"):
        _run(monkeypatch, [("valid", "one", "May", 2.0),
                          ("no-prefix", "two", token, 2.0)],
             [("valid", 2010, 6), ("no-prefix", 2010, 6)], written)
    assert not written


def test_w09_bad_matched_cover_month_is_not_silently_dropped(monkeypatch):
    written = []
    with pytest.raises(ValueError):
        _run(monkeypatch, [("a", "one", "May", 2.0)], [("a", 2010, 13)], written)
    assert not written


def test_w09_writer_reports_only_legacy_admitted_months_before_merge(monkeypatch):
    written = []
    _run(monkeypatch, [
        ("valid", "one", "Feb (note)", 13.0),
        ("missing-label", "excluded", None, 2.0),
        ("number-with-no-prefix", "no-cover", 7, 2.0),
        ("empty-with-no-prefix", "no-cover", "", 2.0),
    ], [("valid", 2010, 1)], written)
    ((out, name, options),) = written
    assert name == "shocks.parquet"
    # GH #1917: the rows the cover lacks are served after the stock row.  Their
    # month is the stock admission's: neither 7 nor "" has a three-letter
    # prefix, so both are NA, as the report counts them (missing).
    assert out.index.tolist() == [("valid", "2009-10", "one"),
                                  ("missing-label", "2009-10", "excluded"),
                                  ("number-with-no-prefix", "2009-10", "no-cover"),
                                  ("empty-with-no-prefix", "2009-10", "no-cover")]
    assert out[["Year", "Onset", "Duration"]].iloc[0].tolist() == [2010, -1, 13.0]
    assert out["Derivation"].tolist() == ["Uganda::shocks::year-inferred"] + [pd.NA] * 3
    assert out["Month"].tolist() == [2, pd.NA, pd.NA, pd.NA]
    assert out.iloc[1:][["Year", "Onset"]].isna().all().all()
    assert not {"start_date", "end_date", "h16q02a"} & set(out.columns)
    report, = options["datetime_audit"]
    assert (report["country"], report["table"], report["wave"], report["column"],
            report["kind"]) == ("Uganda", "shocks", "2009-10", "h16q02a", "month")
    assert (report["n"], report["parsed"], report["missing"],
            report["imputed_month"], report["imputed_day"]) == (3, 1, 2, 0, 0)
    assert DP.partial_date_inputs().empty

    DP._clear_datetime_reports()
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2010-11"])
    assert DP.datetime_reports() == []
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2009-10"])
    assert DP.datetime_reports() == [{**report, "from_cache": True}]
    assert DP.wave_datetime_audit("Uganda", "shocks", "2009-10") is None
