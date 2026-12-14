"""Uganda's raw shock evidence and calendar components, GH #1957."""
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import datetime_parse as dates, local_tools
from lsms_library._formatting_leaf import load_callable
from lsms_library.shock_events import ShockDateWarning, ShockMembershipError
from tests.test_gh1917_uganda_shocks_occurrence import (
    MONTH_WAVES, RULE, SERVED, UNSERVED_2005, WAVES, _by_key, _grid, _run,
)


@pytest.fixture(autouse=True)
def fresh_ledger(monkeypatch):
    monkeypatch.setattr(dates, "_DATETIME_LEDGER", {})


def _source(frames):
    return next(f for path, f in frames.items() if path.lower().endswith("gsec16.dta"))


@pytest.mark.parametrize("field", UNSERVED_2005)
def test_unanswered_occurrence_cannot_lose_hidden_evidence(monkeypatch, field):
    frames = _grid("2005-06")
    src = _source(frames)
    src.loc[src.HHID == "bare-na", field] = 0
    with pytest.raises(ShockMembershipError, match="1 shock.*no occurrence answer"):
        _run(monkeypatch, "2005-06", frames)


@pytest.mark.parametrize("filler", [0, False, 99, "Dont know"])
def test_no_with_only_a_filler_is_a_row(monkeypatch, filler):
    frames = _grid("2005-06")
    src = _source(frames)
    src.loc[src.HHID == "bare-no", "h16q9"] = filler
    src.loc[src.HHID == "bare-na", "h16q4"] = "  "
    keys, rows = _by_key(_run(monkeypatch, "2005-06", frames))
    assert sorted(keys) == sorted([*SERVED, "bare-no"])
    assert not bool(rows.loc["bare-no", "Experienced"])
    assert not set(UNSERVED_2005).intersection(rows)


@pytest.mark.parametrize(("wave", "year", "earliest"), [
    ("2005-06", "h16q5", 2000), ("2013-14", "h16q2y", 2012),
    ("2015-16", "h16q2y", 2014), ("2018-19", "s16q02y", 2017),
    ("2019-20", "s16q02y", 2018),
])
def test_early_year_is_kept_and_impossible_year_counted(monkeypatch, wave, year, earliest):
    frames = _grid(wave)
    src = _source(frames)
    src.loc[:2, year] = [1904, earliest, 2104]
    keys, rows = _by_key(_run(monkeypatch, wave, frames))
    assert sorted(keys) == sorted(SERVED)
    assert rows.loc["dated-yes", "Year"] == 1904
    assert rows.loc["dated-no", "Year"] == earliest
    assert rows.loc["dated-na", ["Year", "Onset"]].isna().all()
    if wave != "2005-06":
        assert rows.loc["dated-na", "Month"] == 5
        assert rows.loc["dated-yes", "Onset"] > 100 * 12
    reports = dates.wave_datetime_audit("Uganda", "shocks", wave)
    year_report, = [r for r in reports if r["column"] == "Year"]
    assert year_report["window_start"] == earliest
    assert year_report["n"] == len(SERVED)
    assert year_report["out_of_range"] == year_report["outside_window"] == 1
    dates._clear_datetime_reports()
    with pytest.warns(ShockDateWarning, match="1 recorded year.*1 recorded year.*kept") as caught:
        dates.replay_datetime_audit(reports, "Uganda", "shocks", waves=[wave])
    assert len(caught) == 1


def test_year_nonanswer_is_distinct_from_an_impossible_year(monkeypatch):
    wave = "2018-19"
    frames = _grid(wave)
    src = _source(frames)
    src["s16q02y"] = src["s16q02y"].astype(object)
    src.loc[:2, "s16q02y"] = [9999, "Don't know", 1]
    _, rows = _by_key(_run(monkeypatch, wave, frames))
    dated = rows.loc[["dated-yes", "dated-no", "dated-na"]]
    assert dated[["Year", "Onset"]].isna().all().all()
    assert dated["Month"].tolist() == [5, 5, 5]
    reports = dates.wave_datetime_audit("Uganda", "shocks", wave)
    year, = [r for r in reports if r["column"] == "Year"]
    assert year["sentinel"] == 2 and year["out_of_range"] == 1


@pytest.mark.parametrize("wave", WAVES[1:])
def test_impossible_month_keeps_other_evidence_and_never_rolls(monkeypatch, wave):
    frames = _grid(wave)
    src = _source(frames)
    month = "h16q02a" if "h16q02a" in src else "s16q02a"
    src[month] = src[month].astype(object)
    src.loc[:1, month] = ["13", 0]
    duration = "h16q02b" if "h16q02b" in src else "s16q02b"
    src.loc[0, duration] = 25.0
    keys, rows = _by_key(_run(monkeypatch, wave, frames))
    assert sorted(keys) == sorted(SERVED)
    bad = rows.loc[["dated-yes", "dated-no"]]
    assert bad[["Month", "Onset"]].isna().all().all()
    assert bad["Duration"].tolist() == [25.0, 3.0]
    assert bad["Experienced"].tolist() == [True, False]
    assert rows.loc["dated-na", "Month"] == 5
    if wave in MONTH_WAVES:
        assert bad[["Year", "Derivation"]].isna().all().all()
        monkeypatch.setattr(local_tools, "get_dataframe", lambda path:
                            frames["../Data/" + Path(path).name].copy())
        inputs = load_callable(RULE, "inputs_shock_year")(wave)
        assert inputs.index.get_level_values("i").tolist() == ["dated-na"]
    else:
        assert bad["Year"].tolist() == [2014, 2014]
    reports = dates.wave_datetime_audit("Uganda", "shocks", wave)
    bad_month, = [r for r in reports if r["column"] == "Month"]
    labels, = [r for r in reports if r["column"] == month]
    assert bad_month["n"] == bad_month["out_of_range"] == 2
    assert labels["parsed"] == (1 if wave in MONTH_WAVES else 4)
    assert not any(r["imputed_month"] or r["imputed_day"] for r in reports)
    dates._clear_datetime_reports()
    dates.replay_datetime_audit(reports, "Uganda", "shocks", waves=["2005-06"])
    assert dates.datetime_reports("Uganda", "shocks") == []
    with pytest.warns(ShockDateWarning) as caught:
        dates.replay_datetime_audit(reports, "Uganda", "shocks", waves=[wave])
    assert sum("2 recorded month" in str(w.message) for w in caught) == 1


@pytest.mark.parametrize("wave", WAVES[1:])
def test_only_an_impossible_month_still_serves_the_shock(monkeypatch, wave):
    frames = _grid(wave)
    key = next(k for k in frames if k.lower().endswith("gsec16.dta"))
    src = frames[key] = frames[key].iloc[:1].copy()
    src["h16q02a" if "h16q02a" in src else "s16q02a"] = 13
    out = _run(monkeypatch, wave, frames)
    assert len(out) == 1 and bool(out.Experienced.iloc[0])
    assert out[["Month", "Onset"]].isna().all().all()


@pytest.mark.parametrize("wave", ["2013-14", "2015-16", "2018-19", "2019-20"])
def test_only_an_impossible_year_still_serves_the_month(monkeypatch, wave):
    frames = _grid(wave)
    key = next(k for k in frames if k.lower().endswith("gsec16.dta"))
    src = frames[key] = frames[key].iloc[:1].copy()
    src["h16q2y" if "h16q2y" in src else "s16q02y"] = 1
    out = _run(monkeypatch, wave, frames)
    assert len(out) == 1 and out.Month.tolist() == [5]
    assert out[["Year", "Onset"]].isna().all().all()


@pytest.mark.parametrize("year,month,matched,expected_year,expected_month", [
    (float("nan"), 13, True, None, None),
    (2013, 13, False, 2013, None),
    (float("nan"), "May", True, None, 5),
    (2013, "May", False, 2013, 5),
    (1, 13, False, None, None),
])
def test_2013_preserves_the_only_shock_when_no_row_can_be_dated(
        monkeypatch, year, month, matched, expected_year, expected_month):
    frames = _grid("2013-14")
    key = "../Data/GSEC16.dta"
    src = frames[key] = frames[key].iloc[:1].copy()
    src["h16q2y"] = year
    src["h16q02a"] = month
    if not matched:
        cover = frames["../Data/GSEC1.dta"]
        frames["../Data/GSEC1.dta"] = cover.loc[~cover.HHID.isin(src.HHID)]
    out = _run(monkeypatch, "2013-14", frames)
    assert len(out) == 1
    row = out.iloc[0]
    assert bool(row.Experienced) and pd.isna(row.Onset)
    assert pd.isna(row.Year) if expected_year is None else row.Year == expected_year
    assert pd.isna(row.Month) if expected_month is None else row.Month == expected_month
    reports = dates.wave_datetime_audit("Uganda", "shocks", "2013-14")
    assert sum(r["out_of_range"] for r in reports) == int(month == 13) + int(year == 1)
