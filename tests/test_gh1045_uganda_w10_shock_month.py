"""GH #1045: preserve the stock Uganda 2010-11 shock producer and audit scope."""
from __future__ import annotations

import runpy
import sys

import pandas as pd
import pytest

from lsms_library import datetime_parse as DP, local_tools
from lsms_library.paths import countries_root


SCRIPT = countries_root() / "Uganda" / "2010-11" / "_" / "shocks.py"


@pytest.fixture(autouse=True)
def _isolate_reports(monkeypatch):
    monkeypatch.setattr(DP, "_DATETIME_LEDGER", {})


def _run(monkeypatch, rows, cover_rows, written):
    shock = pd.DataFrame(rows, columns=["HHID", "h16q00", "h16q02a", "h16q02b"])
    shock["h16q02a"] = shock["h16q02a"].astype("category")
    # There is no reported shock-year input. The observed output Year is
    # derived by the script from the cover and the two shock answers.
    # Invented occurrence answer No with recorded follow-ups (GH #1917): THE
    # RULE serves every row; the stock path emits the rows with a month and a
    # dated cover, and the rest are appended with no Year, Onset or Derivation
    # (pinned in tests/test_gh1917_uganda_shocks_occurrence.py).
    shock = shock.assign(
        h16q01="No", h16q3a="Yes", h16q3b="No", h16q3c=None, h16q3d="Yes",
        h16q4a="Used savings", h16q4b="Other (specify)", h16q4c=None,
    )
    cover = pd.DataFrame(cover_rows, columns=["HHID", "year", "month"]).assign(day=32)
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


def test_w10_stock_duration_branches_preserve_exact_typed_year_and_onset(monkeypatch):
    # hh, shock month, duration, cover year and month, derived year, onset.
    # The published duration marginal ends at 12. Longer values are
    # invented to characterize the stock code domain, not native incidence.
    cases = [
        ("long-below-threshold", "February", 13.0, 2010, 1, 2010, -1),
        ("long-at-threshold", "February", 13.0, 2010, 3, 2009, 13),
        ("long-above-threshold", "February", 13.0, 2010, 4, 2009, 14),
        ("long-two-year-floor", "January", 25.0, 2010, 2, 2009, 13),
        ("twelve-gap-one", "February", 12.0, 2010, 1, 2009, 11),
        ("twelve-gap-two", "March", 12.0, 2010, 1, 2008, 22),
        ("twelve-same-month", "April", 12.0, 2010, 4, 2009, 12),
        ("short-earlier-month", "March", 2.0, 2010, 6, 2010, 3),
        ("short-later-month", "November", 2.0, 2010, 6, 2009, 7),
        ("same-zero-months", "July", 0.0, 2010, 7, 2010, 0),
        ("same-one-month", "May", 1.0, 2011, 5, 2011, 0),
        ("same-two-months", "August", 2.0, 2010, 8, 2009, 12),
        ("same-duration-missing", "December", None, 2010, 12, 2009, 12),
    ]
    rows = [(hh, hh, month, duration) for hh, month, duration, *_ in cases]
    covers = [(hh, y, m) for hh, _, _, y, m, _, _ in reversed(cases)]
    written = []
    _run(monkeypatch, rows, covers, written)
    ((out, name, _),) = written
    assert name == "shocks.parquet"

    keys = [row[0] for row in cases]
    n = len(keys)
    expected = pd.DataFrame({
        "i": keys,
        "t": ["2010-11"] * n,
        "Shock": pd.Categorical(keys),
        "Year": pd.array([row[5] for row in cases], dtype="Int64"),
        # GH #1917: the month as recorded (admitted by the stock route).
        "Month": pd.array([2, 2, 2, 1, 2, 3, 4, 3, 11, 7, 5, 8, 12], dtype="Int64"),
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


def test_w10_filters_missing_shock_and_cover_operands_before_inference(monkeypatch):
    rows = [(hh, "one", month, 1.0) for hh, month in [
        ("valid", "February"), ("no-month", None), ("unmatched", "May"),
        ("no-cover-year", "April"), ("no-cover-month", "June"),
    ]]
    written = []
    _run(monkeypatch, rows, [
        ("valid", 2011, 1), ("no-month", 2010, 13), ("no-cover-year", None, 4),
        ("no-cover-month", 2010, None), ("unrelated-cover", 2010, 13),
    ], written)
    ((out, _, _),) = written
    # The inference still sees only the dated row.  GH #1917: the others are
    # served after it, with their recorded month and no estimate.
    assert out.index.tolist() == [(hh, "2010-11", "one") for hh in (
        "valid", "no-month", "unmatched", "no-cover-year", "no-cover-month")]
    assert out["Year"].tolist() == [2010] + [pd.NA] * 4
    assert out["Onset"].tolist() == [11] + [pd.NA] * 4
    assert out["Month"].tolist() == [2, pd.NA, 5, 4, 6]
    assert out["Derivation"].tolist() == ["Uganda::shocks::year-inferred"] + [pd.NA] * 4


def test_w10_cover_duplicates_keep_both_dates_but_not_a_missing_date(monkeypatch):
    written = []
    _run(monkeypatch, [("twice", "one", "February", 1.0)],
         [("twice", 2011, 1), ("twice", 2011, None), ("twice", 2011, 2)],
         written)
    ((out, _, _),) = written
    assert out.index.tolist() == [("twice", "2010-11", "one")] * 2
    assert out["Year"].tolist() == [2010, 2011]
    assert out["Onset"].tolist() == [11, 0]


@pytest.mark.parametrize("token", ["Jan", "Janvier", "January trailing", 1])
def test_w10_malformed_shock_month_refuses_even_without_cover(monkeypatch, token):
    written = []
    with pytest.raises(ValueError):
        _run(monkeypatch, [("malformed", "one", token, 2.0),
                          ("valid", "two", "May", 2.0)],
             [("valid", 2010, 6)], written)
    assert not written
    assert DP.datetime_reports("Uganda", "shocks") == []


def test_w10_bad_matched_cover_month_refuses_before_missing_date_filter(monkeypatch):
    written = []
    with pytest.raises(ValueError):
        _run(monkeypatch, [("a", "one", "May", 2.0)], [("a", 2010, 13)], written)
    assert not written


def test_w10_matched_empty_label_leaves_no_inferred_year_and_refuses(monkeypatch):
    written = []
    with pytest.raises(AttributeError, match="NaTType.*attribute 'n'"):
        _run(monkeypatch, [("valid", "one", "May", 2.0),
                          ("empty", "two", "", 2.0)],
             [("valid", 2010, 6), ("empty", 2010, 6)], written)
    assert not written


def test_w10_admitted_numeric_month_can_be_audited_in_shadow(monkeypatch):
    """Measure the proposed numeric input without changing what stock consumes."""
    months = ["january", "FEBRUARY", "March", "April", "May", "June", "July",
              "August", "September", "October", "November", "December"]
    rows = [(str(i), "one", token, 0.0) for i, token in enumerate(months, 1)]
    rows += [("empty-unmatched", "blank", "", 2.0),
             ("system-missing", "none", None, 1.0)]
    covers = [(str(i), 2010, 6) for i in range(1, 13)]
    calls = []
    written = []
    convert = pd.to_datetime

    def observe(*args, **kwargs):
        result = convert(*args, **kwargs)
        if kwargs.get("format") == "%B":
            stock = result.dt.month
            parsed = DP.parse_datetime(
                stock, calendar="gregorian", kind="month", country="Uganda",
                table="shocks", wave="2010-11", column="h16q02a")
            pd.testing.assert_series_equal(
                parsed.values.astype(stock.dtype), stock, check_exact=True)
            calls.append(parsed)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(DP, "_DATETIME_LEDGER", {})
        patch.setattr(pd, "to_datetime", observe)
        _run(monkeypatch, rows, covers, written)
        assert DP.partial_date_inputs().empty

    ((frame, _, _),) = written
    # GH #1917: the two rows the stock path drops are served after it.
    assert frame.index.get_level_values("i").tolist() == [str(i) for i in range(1, 13)] + [
        "empty-unmatched", "system-missing"]
    assert frame["Month"].tolist() == list(range(1, 13)) + [pd.NA, pd.NA]
    (observed,) = calls
    assert observed.values.tolist() == list(range(1, 13)) + [pd.NA]
    report, = observed.reports
    assert (report["n"], report["parsed"], report["missing"],
            report["imputed_month"], report["imputed_day"]) == (13, 12, 1, 0, 0)


def test_w10_writer_stamps_only_admitted_source_months_and_replays_only_w10(monkeypatch):
    written = []
    _run(monkeypatch, [
        ("valid", "one", "February", 13.0),
        ("missing-label", "excluded", None, 2.0),
        ("empty-unmatched", "no-cover", "", 2.0),
    ], [("valid", 2010, 1)], written)
    ((frame, name, options),) = written
    assert name == "shocks.parquet"
    # GH #1917: the two rows the stock path drops are served after it.
    assert frame.index.tolist() == [("valid", "2010-11", "one"),
                                    ("missing-label", "2010-11", "excluded"),
                                    ("empty-unmatched", "2010-11", "no-cover")]
    assert frame[["Year", "Onset", "Duration"]].iloc[0].tolist() == [2010, -1, 13.0]
    assert frame["Derivation"].tolist() == ["Uganda::shocks::year-inferred", pd.NA, pd.NA]
    assert not {"start_date", "end_date", "h16q02a"} & set(frame.columns)
    report, = options["datetime_audit"]
    assert (report["country"], report["table"], report["wave"], report["column"],
            report["kind"]) == ("Uganda", "shocks", "2010-11", "h16q02a", "month")
    assert (report["n"], report["parsed"], report["missing"],
            report["imputed_month"], report["imputed_day"]) == (2, 1, 1, 0, 0)
    assert DP.partial_date_inputs().empty

    DP._clear_datetime_reports()
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2011-12"])
    assert DP.datetime_reports() == []
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2010-11"])
    assert DP.datetime_reports() == [{**report, "from_cache": True}]
    assert DP.wave_datetime_audit("Uganda", "shocks", "2010-11") is None
