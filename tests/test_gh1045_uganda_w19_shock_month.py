"""Pin the actual Uganda 2019-20 Wave producer on invented cooked frames."""
from __future__ import annotations

import runpy
import sys

import pandas as pd
import pytest

from lsms_library import datetime_parse as DP, local_tools
from lsms_library.paths import countries_root


SCRIPT = countries_root() / "Uganda" / "2019-20" / "_" / "shocks.py"


def _shocks(rows):
    frame = pd.DataFrame(rows, columns=["hhid", "s16qa01", "s16q02y",
                                        "s16q02a", "s16q02b"])
    frame["s16q02a"] = frame["s16q02a"].astype("category")
    # Invented occurrence No with recorded follow-ups: under THE RULE (GH #1917)
    # every row is served; the stock path emits the dated rows that reach the
    # cover, and the rest are appended after them.
    return frame.assign(
        s16q01="No", s10q03a="Yes", s16q03b="No", s16q03c=None, s16q03d="Yes",
        s16q04a="Used savings", s16q04b="Did nothing", s16q04c=None,
    )


def _cover(rows):
    # W19's released year/month cover operands are strings, and day is unused.
    return pd.DataFrame(rows, columns=["hhid", "year", "month"]).assign(day="32")


@pytest.fixture(autouse=True)
def _isolate_reports(monkeypatch):
    monkeypatch.setattr(DP, "_DATETIME_LEDGER", {})


def _run(monkeypatch, rows, cover_rows, written):
    frames = {"../Data/HH/gsec16.dta": _shocks(rows),
              "../Data/HH/gsec1.dta": _cover(cover_rows)}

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


def test_w19_preserves_signed_offsets_exact_rows_and_output_dtypes(monkeypatch):
    rows = [
        ("a", "negative", 2019, "December", 0.0),
        ("no-year", "excluded-before-parse", None, "January", 2.0),
        ("b", "earlier", 2017, "december", 14.0),
        ("unmatched", "excluded-before-onset", 2019, None, 2.0),
        ("c", "earliest", 2016, "May", 3.0),
        ("a", "zero", 2019, "November", None),
        ("repeat", "same-key", 2020, "January", 2.0),
    ]
    covers = [
        ("repeat", "2020", "02"),
        ("no-year", "bad", "bad"),
        ("c", "2019", "11"),
        ("b", "2019", "11"),
        ("a", "2019", "11"),
        ("unrelated", "2020", "13"),
    ]
    written = []
    _run(monkeypatch, rows, covers, written)
    ((out, name, options),) = written
    assert name == "shocks.parquet"

    # GH #1917: the no-year and unmatched rows are served after the stock rows,
    # with no Onset; the reported year is served where there is one.
    n = 7
    expected = pd.DataFrame({
        "i": ["a", "b", "c", "a", "repeat", "no-year", "unmatched"],
        "t": ["2019-20"] * n,
        "Shock": pd.Categorical(["negative", "earlier", "earliest", "zero",
                                 "same-key", "excluded-before-parse",
                                 "excluded-before-onset"]),
        "Year": pd.array([2019, 2017, 2016, 2019, 2020, pd.NA, 2019], dtype="Int64"),
        "Month": pd.array([12, 12, 5, 11, 1, 1, pd.NA], dtype="Int64"),
        "Onset": pd.array([-1, 23, 42, 0, 1, pd.NA, pd.NA], dtype="Int64"),
        "Duration": pd.Series([0, 14, 3, None, 2, 2, 2], dtype="float64"),
        "AffectedIncome": pd.array([True] * n, dtype="boolean"),
        "AffectedAssets": pd.array([False] * n, dtype="boolean"),
        "AffectedProduction": pd.array([pd.NA] * n, dtype="boolean"),
        "AffectedConsumption": pd.array([True] * n, dtype="boolean"),
        "HowCoped0": pd.Categorical(["Used savings"] * n),
        "HowCoped1": pd.Categorical(["Did nothing"] * n),
        "HowCoped2": pd.Categorical.from_codes(
            [-1] * n, categories=pd.Index([], dtype="object")),
        "Experienced": pd.array([False] * n, dtype="boolean"),
    }).set_index(["i", "t", "Shock"])
    pd.testing.assert_frame_equal(out, expected, check_exact=True)
    report, year = options["datetime_audit"]
    assert (year["column"], year["wave"], year["n"], year["missing"],
            year["out_of_range"], year["outside_window"]) == ("Year", "2019-20", 7, 1, 0, 2)
    assert (report["country"], report["table"], report["wave"], report["column"],
            report["kind"]) == ("Uganda", "shocks", "2019-20", "s16q02a", "month")
    # Audit the prejoin admission, including an unmatched missing operand.
    assert (report["n"], report["parsed"], report["missing"],
            report["imputed_month"], report["imputed_day"]) == (7, 6, 1, 0, 0)
    assert DP.partial_date_inputs().empty

    DP._clear_datetime_reports()
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2015-16"])
    assert DP.datetime_reports() == []
    DP.replay_datetime_audit([report], "Uganda", "shocks", waves=["2019-20"])
    assert DP.datetime_reports() == [{**report, "from_cache": True}]
    assert DP.wave_datetime_audit("Uganda", "shocks", "2019-20") is None


def test_w19_repeated_cover_key_keeps_both_own_months(monkeypatch):
    written = []
    _run(monkeypatch, [("a", "one", 2019, "June", 0.0)],
         [("a", "2019", "07"), ("a", "2019", "06")], written)
    ((out, _, _),) = written
    assert out.index.tolist() == [("a", "2019-20", "one")] * 2
    assert out["Onset"].tolist() == [1, 0]


@pytest.mark.parametrize(("shock_month", "cover_year", "cover_month"), [
    (None, "2019", "06"),
    ("May", "2019", None),
    ("May", None, "06"),
])
def test_w19_matched_blank_endpoint_still_refuses_before_write(
        monkeypatch, shock_month, cover_year, cover_month):
    written = []
    with pytest.raises(AttributeError, match="NaTType.*attribute 'n'"):
        _run(monkeypatch, [("a", "one", 2019, shock_month, 2.0)],
             [("a", cover_year, cover_month)], written)
    assert not written


@pytest.mark.parametrize("token", ["Jan", "Janvier", " March ", 1])
def test_w19_malformed_shock_label_refuses_even_if_unmatched(monkeypatch, token):
    written = []
    # A valid matched row keeps the build nonempty if a permissive parser
    # wrongly accepts the malformed input and the inner join then drops it.
    with pytest.raises(ValueError):
        _run(monkeypatch, [("bad", "one", 2019, token, 2.0),
                           ("valid", "two", 2019, "May", 2.0)],
             [("valid", "2019", "06")], written)
    assert not written


def test_w19_bad_matched_cover_month_still_refuses(monkeypatch):
    written = []
    with pytest.raises(ValueError):
        _run(monkeypatch, [("a", "one", 2019, "May", 2.0)],
             [("a", "2019", "13")], written)
    assert not written
