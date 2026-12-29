"""#1948. Exercise all seven month producers on invented Section 16 records."""
import runpy
import sys
import warnings

import pandas as pd
import pytest

from lsms_library import country, datetime_parse as dates, local_tools
from lsms_library._formatting_leaf import load_callable
from lsms_library.shock_events import ShockDateWarning
from tests.test_gh1917_uganda_shocks_occurrence import (
    MONTH_WAVES, RULE, UGANDA, WAVES, YEAR_INFERRED, _grid,
)


@pytest.fixture(autouse=True)
def isolate(monkeypatch):
    monkeypatch.setattr(dates, "_DATETIME_LEDGER", {})
    monkeypatch.delenv("LSMS_DATE_STRICT", raising=False)


def test_month_period_has_no_day_and_does_not_complete_a_partial_pair(monkeypatch):
    period = load_callable(RULE, "month_period")
    index = [9, 2, 7, 11, 3]
    years = pd.Series(["1904", "2014", "2015", None, "2019"], index=index)
    months = pd.Series(["12", "01", None, "09", "02"], index=index)
    expected = pd.Series(["1904-12", "2014-01", None, None, "2019-02"],
                         index=index, dtype="period[M]")
    convert = pd.to_datetime

    def no_day(data, *args, **kwargs):
        assert not isinstance(data, (dict, pd.DataFrame))
        return convert(data, *args, **kwargs)

    monkeypatch.setattr(pd, "to_datetime", no_day)
    pd.testing.assert_series_equal(period(years, months), expected)
    pd.testing.assert_series_equal(period(years[:0], months[:0]), expected[:0])


@pytest.mark.parametrize("month", [0, 13, 1.5, "January", "bad"])
def test_bad_cover_component_does_not_roll_to_the_next_period(month):
    with pytest.raises(ValueError):
        load_callable(RULE, "month_period")(pd.Series([2014]), pd.Series([month]))


def test_cover_compatibility_is_separate_from_reported_shock_screening():
    # Synthetic characterization only. Do not silently assign new meanings to
    # exceptional cover numbers in the switch to monthly arithmetic.
    year = pd.Series([2104.0, 2010.0, 2010.1])
    month = pd.Series([1.0, 2.1, 1.0])
    old = pd.to_datetime(dict(year=year, month=month, day=1)).dt.to_period("M")
    pd.testing.assert_series_equal(load_callable(RULE, "month_period")(year, month), old)


@pytest.mark.parametrize("wave", WAVES[1:])
def test_actual_labels_monthly_offsets_and_strict_wave_replay(tmp_path, monkeypatch, wave):
    frames = _grid(wave)
    source = next(f for p, f in frames.items() if p.lower().endswith("/gsec16.dta"))
    cover_path = next(p for p in frames if p.lower().endswith("/gsec1.dta"))
    cover = frames[cover_path]
    column = "s16q02a" if "s16q02a" in source else "h16q02a"
    prefix = wave == "2009-10"
    y, m = ("h1bq2c", "h1bq2b") if prefix else ("year", "month")
    # Reverse the cover to make a positional join visible. The final cover
    # really does supply digits as strings.
    end_year = int(cover[y].iloc[0])
    end_months = [2, 6, 12]
    cover[m] = ["02", "06", "12"] if wave == "2019-20" else end_months
    frames[cover_path] = cover.iloc[::-1]
    labels = ["September (note)" if prefix else "September", "FEBRUARY", "aPRiL"]
    source[column] = source[column].astype(object)
    source.loc[:2, column] = labels
    if wave not in MONTH_WAVES:
        # Early recorded years stay on the row and have their own warning.
        source.loc[0, "s16q02y" if column.startswith("s") else "h16q2y"] = 1904
    path = tmp_path / "shocks.parquet"
    parse, write = dates.parse_datetime, local_tools.to_parquet
    calls, outputs = [], []

    def trace(data, **spec):
        calls.append((list(data.iloc[:3]), spec))
        return parse(data, **spec)

    def writer(frame, name, **kw):
        assert name == path.name
        outputs.append(frame.copy(deep=True))
        write(frame, path, absolute_path=True, **kw)

    with monkeypatch.context() as patch, warnings.catch_warnings():
        patch.setenv("LSMS_DATE_STRICT", "1")
        patch.setattr(sys, "path", sys.path.copy())
        patch.setattr(dates, "parse_datetime", trace)
        patch.setattr(local_tools, "get_dataframe", lambda p: frames[p].copy(deep=True))
        patch.setattr(local_tools, "to_parquet", writer)
        warnings.filterwarnings("ignore", message="Uganda/2015-16 shocks: unresolved")
        runpy.run_path(str(UGANDA / wave / "_" / "shocks.py"))

    (tokens, spec), = calls
    assert tokens == ([v[:3] for v in labels] if prefix else labels)
    assert spec == dict(country="Uganda", table="shocks", wave=wave, column=column,
                        calendar="gregorian", kind="month")
    out, = outputs
    dated = out.iloc[:3]
    assert dated.Month.tolist() == [9, 2, 4]
    expected = (end_year - dated.Year) * 12 + end_months - dated.Month
    pd.testing.assert_series_equal(dated.Onset, expected, check_names=False)
    if wave in MONTH_WAVES:
        assert dated.Derivation.eq(YEAR_INFERRED).all()
        assert out.Derivation.notna().sum() == 3
    else:
        assert "Derivation" not in out and dated.Year.iloc[0] == 1904
    reports = local_tools.read_parquet_datetime_audit(path)
    assert reports == dates.wave_datetime_audit("Uganda", "shocks", wave)
    assert [r["site"] for r in reports] == (
        ["parse_datetime"] if wave in MONTH_WAVES else ["parse_datetime", "shock_date"])
    assert all(r["wave"] == wave and not r["imputed_day"] and not r["imputed_month"]
               for r in reports)
    assert reports[0]["parsed"] == out.Month.notna().sum()

    dates._clear_datetime_reports()
    monkeypatch.setenv("LSMS_DATE_STRICT", "1")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        country._replay_wave_stamp(path, "Uganda", "shocks", "2005-06")
        assert not caught and not dates.datetime_reports()
        country._replay_wave_stamp(path, "Uganda", "shocks", wave)
    assert [w.category for w in caught] == ([] if wave in MONTH_WAVES else [ShockDateWarning])
    assert dates.datetime_reports() == [dict(r, from_cache=True) for r in reports]
    assert dates.partial_date_inputs().empty

    # An actual parser defect remains strict and local to the requested wave.
    bad = dict(reports[0], parsed=reports[0]["parsed"] - 1, out_of_range=1)
    dates.replay_datetime_audit([bad], "Uganda", "shocks", waves=["2005-06"])
    with pytest.raises(dates.DatetimeParseError):
        dates.replay_datetime_audit([bad], "Uganda", "shocks", waves=[wave])
