"""GH #1045: preserve the stock Uganda 2018-19 shock producer on invented data."""
from __future__ import annotations

import runpy
import sys

import pandas as pd
import pytest

from lsms_library import datetime_parse as DP, local_tools
from lsms_library.paths import countries_root


SCRIPT = countries_root() / "Uganda" / "2018-19" / "_" / "shocks.py"


@pytest.fixture(autouse=True)
def _isolate_reports(monkeypatch):
    monkeypatch.setattr(DP, "_DATETIME_LEDGER", {})


def _run(monkeypatch, rows, cover_rows, written):
    shocks = pd.DataFrame(rows, columns=["hhid", "s16qa01", "s16q02y",
                                         "s16q02a", "s16q02b"])
    shocks["s16q02a"] = shocks["s16q02a"].astype("category")
    shocks = shocks.assign(
        s16q01="No", s10q03a="Yes", s16q03b="No", s16q03c=None, s16q03d="Yes",
        s16q04a="Used savings", s16q04b="Did nothing", s16q04c=None,
    )
    cover = pd.DataFrame(cover_rows, columns=["hhid", "year", "month"]).assign(day=32)
    frames = {"../Data/GSEC16.dta": shocks, "../Data/GSEC1.dta": cover}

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


def test_w18_preserves_stock_replacement_and_exact_typed_output(monkeypatch):
    rows = [
        ("first", "corrected-year", 20018, "February", 0.0),
        ("year-one", "excluded-before-parse", 1, "Janvier", 2.0),
        # Invented defensive sentinel on a different row with a valid year.
        # The legacy replacement spans all columns, not just the year.
        ("normal", "sentinel-duration", 2018, "May", 20018.0),
        ("no-year", "excluded-before-parse", None, "Jan", 2.0),
        ("unmatched", "excluded-at-cover-merge", 2018, None, 2.0),
        ("first", "zero", 2018, "January", None),
        ("last", "cross-year", 2017, "december", 14.0),
    ]
    covers = [
        ("outsider", 2018, 13),
        ("last", 2019, 1),
        ("year-one", 2018, 13),
        ("normal", 2019, 11),
        ("no-year", 2018, 13),
        ("first", 2018, 1),
    ]
    written = []
    _run(monkeypatch, rows, covers, written)
    ((out, name, options),) = written
    assert name == "shocks.parquet"
    expected = pd.DataFrame({
        "i": ["first", "normal", "first", "last"],
        "t": ["2018-19"] * 4,
        "Shock": pd.Categorical(["corrected-year", "sentinel-duration", "zero",
                                 "cross-year"]),
        "Year": pd.array([2018, 2018, 2018, 2017], dtype="Int64"),
        "Onset": pd.array([-1, 18, 0, 13], dtype="Int64"),
        "Duration": pd.Series([0.0, 2018.0, None, 14.0], dtype="float64"),
        "AffectedIncome": pd.array([True] * 4, dtype="boolean"),
        "AffectedAssets": pd.array([False] * 4, dtype="boolean"),
        "AffectedProduction": pd.array([pd.NA] * 4, dtype="boolean"),
        "AffectedConsumption": pd.array([True] * 4, dtype="boolean"),
        "HowCoped0": pd.Categorical(["Used savings"] * 4),
        "HowCoped1": pd.Categorical(["Did nothing"] * 4),
        "HowCoped2": pd.Categorical.from_codes(
            [-1] * 4, categories=pd.Index([], dtype="object")),
        "Experienced": pd.array([False] * 4, dtype="boolean"),
    }).set_index(["i", "t", "Shock"])
    pd.testing.assert_frame_equal(out, expected, check_exact=True)
    report, = options["datetime_audit"]
    assert (report["country"], report["table"], report["wave"], report["column"],
            report["kind"]) == ("Uganda", "shocks", "2018-19", "s16q02a", "month")
    assert (report["n"], report["parsed"], report["missing"],
            report["imputed_month"], report["imputed_day"]) == (5, 4, 1, 0, 0)
    assert DP.partial_date_inputs().empty

    DP._clear_datetime_reports()
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2019-20"])
    assert DP.datetime_reports() == []
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2018-19"])
    assert DP.datetime_reports() == [{**report, "from_cache": True}]
    assert DP.wave_datetime_audit("Uganda", "shocks", "2018-19") is None


def test_w18_duplicate_cover_dates_keep_both_offsets(monkeypatch):
    written = []
    _run(monkeypatch, [("a", "one", 2018, "July", 0.0)],
         [("a", 2018, 8), ("a", 2018, 6)], written)
    ((out, _, _),) = written
    assert out.index.tolist() == [("a", "2018-19", "one")] * 2
    assert out["Onset"].tolist() == [1, -1]


@pytest.mark.parametrize(("shock_month", "cover_year", "cover_month"), [
    (None, 2018, 6),
    ("May", 2018, None),
    ("May", None, 6),
])
def test_w18_matched_missing_endpoint_still_refuses(
        monkeypatch, shock_month, cover_year, cover_month):
    written = []
    with pytest.raises(AttributeError, match="NaTType.*attribute 'n'"):
        _run(monkeypatch, [("a", "one", 2018, shock_month, 2.0)],
             [("a", cover_year, cover_month)], written)
    assert not written


@pytest.mark.parametrize("token", ["Jan", "Janvier", " March ", 1])
def test_w18_malformed_shock_month_refuses_before_inner_join(monkeypatch, token):
    written = []
    with pytest.raises(ValueError):
        _run(monkeypatch, [("bad", "one", 2018, token, 2.0),
                          ("valid", "two", 2018, "May", 2.0)],
             [("valid", 2018, 6)], written)
    assert not written


def test_w18_malformed_matched_cover_month_still_refuses(monkeypatch):
    written = []
    with pytest.raises(ValueError):
        _run(monkeypatch, [("a", "one", 2018, "May", 2.0)],
             [("a", 2018, 13)], written)
    assert not written
