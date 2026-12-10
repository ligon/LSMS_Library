"""GH #1917: Uganda ``shocks`` rows are the shocks the household reported.

Every Uganda wave script used to keep a ``GSEC16`` row only when its timing
field (reported year, or the month where no year is asked) was recorded, so a
Yes with that field blank was dropped: 88 rows over six waves.  The rule now
(``countries/Uganda/_/uganda_shocks.py``): a row is served when the occurrence
answer is Yes, or when the timing field is recorded whatever the answer says.
``Experienced`` is the answer as recorded; an untimed Yes has ``Year`` and
``Onset`` NA.

The wave scripts run for real here on invented frames through their reader and
writer seam, as in the GH #1045 / #1434 tests; the ``requires_s3`` oracle reads
the released files.
"""
from __future__ import annotations

import runpy
import sys
import warnings
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import datetime_parse as DP, local_tools
from lsms_library._formatting_leaf import load_callable
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

UGANDA = countries_root() / "Uganda"
RULE = UGANDA / "_" / "uganda_shocks.py"
WAVES = ("2005-06", "2009-10", "2010-11", "2011-12", "2013-14", "2015-16",
         "2018-19", "2019-20")


@pytest.fixture(autouse=True)
def _isolate_reports(monkeypatch):
    monkeypatch.setattr(DP, "_DATETIME_LEDGER", {})


# --- the rule itself --------------------------------------------------------

def test_occurrence_reads_both_spellings_and_keeps_unanswered_na():
    occurrence = load_callable(RULE, "occurrence")
    got = occurrence(pd.Series(["yes", "No", " YES ", None, "no"], dtype=object), "w")
    assert got.dtype.name == "boolean"
    assert got.tolist() == [True, False, True, pd.NA, False]
    cat = pd.Series(pd.Categorical(["Yes", None, "No"]))
    assert occurrence(cat, "w").tolist() == [True, pd.NA, False]


@pytest.mark.parametrize("values", [["Yes", "Maybe"], ["Yes", 1]])
def test_occurrence_refuses_an_unknown_label(values):
    with pytest.raises(ValueError, match="unrecognised occurrence labels"):
        load_callable(RULE, "occurrence")(pd.Series(values, dtype=object), "w")


def test_occurrence_refuses_a_column_with_no_answer():
    with pytest.raises(ValueError, match="empty on every row"):
        load_callable(RULE, "occurrence")(pd.Series([None, None], dtype=object), "w")


def test_untimed_is_yes_with_a_blank_timing_field_only():
    untimed = load_callable(RULE, "untimed")
    df = pd.DataFrame({
        "Experienced": pd.array([True, True, False, pd.NA], dtype="boolean"),
        "year": [2010, None, None, None],
    })
    assert untimed(df, "year").tolist() == [False, True, False, False]


# --- every wave script on invented frames -------------------------------------
# Rows, by household: "dated-yes" (Yes, timed), "dated-no" (No, timed: served
# as before, Experienced False), "dated-na" (unanswered, timed: Experienced
# NA), "undated-yes" (Yes, untimed, followed up), "bare-yes" (Yes, untimed, no
# follow-up at all), "undated-no" and "undated-na" (untimed, not a row even
# with a coping answer).  The untimed households are in no cover.

FOLLOW = dict(effect=("Yes", "No", "Yes", "No"), coping=("Used savings", "Sold assets", None))
ROWS = [  # key, answer, timed, followed up
    ("dated-yes", "Yes", True, True),
    ("dated-no", "No", True, True),
    ("dated-na", None, True, True),
    ("undated-yes", "Yes", False, True),
    ("bare-yes", "Yes", False, False),
    ("undated-no", "No", False, True),
    ("undated-na", None, False, True),
]
SERVED = ["dated-yes", "dated-no", "dated-na", "undated-yes", "bare-yes"]
ANSWER = {"dated-yes": True, "dated-no": False, "dated-na": pd.NA,
          "undated-yes": True, "bare-yes": True}
DATED = {"dated-yes", "dated-no", "dated-na"}


def _grid(wave):
    """The wave's GSEC16 shape with ROWS, and its cover(s)."""
    out = []
    for key, answer, timed, followed in ROWS:
        eff = FOLLOW["effect"] if followed else (None,) * 4
        cop = FOLLOW["coping"] if followed else (None,) * 3
        out.append((key, answer, timed, eff, cop))
    if wave == "2005-06":
        yes_no = {"Yes": "yes", "No": "no", None: None}
        shocks = pd.DataFrame({
            "HHID": [k for k, *_ in out],
            "h16q2": ["drought"] * len(out),
            "h16q3": [yes_no[a] for _, a, *_ in out],
            "h16q5": [2004.0 if t else None for _, _, t, *_ in out],
            "h16q6": [3.0 if e[0] else None for *_, e, _ in out],
            "h16q7a": ["use savings" if c[0] else None for *_, c in out],
            "h16q7b": ["sell assets" if c[0] else None for *_, c in out],
            "h16q7c": [None] * len(out),
        })
        return {"../Data/GSEC16.dta": shocks}
    if wave in ("2018-19", "2019-20"):
        hh, shock, occ, month, year, dur = "hhid", "s16qa01", "s16q01", "s16q02a", "s16q02y", "s16q02b"
        eff_cols = ("s10q03a", "s16q03b", "s16q03c", "s16q03d")
        cop_cols = ("s16q04a", "s16q04b", "s16q04c")
    else:
        hh, shock, occ, month, year, dur = "HHID", "h16q00", "h16q01", "h16q02a", "h16q2y", "h16q02b"
        eff_cols = ("h16q3a", "h16q3b", "h16q3c", "h16q3d")
        cop_cols = ("h16q4a", "h16q4b", "h16q4c")
    has_year = wave in ("2013-14", "2015-16", "2018-19", "2019-20")
    frame = {
        hh: [k for k, *_ in out],
        shock: ["Drought"] * len(out),
        occ: [a for _, a, *_ in out],
        # The month is recorded on every followed-up row: in a year wave an
        # untimed row is one without a YEAR, and it may still name a month.
        month: pd.Categorical(["May" if (t or (has_year and e[0])) else None
                               for _, _, t, e, _ in out]),
        dur: [3.0 if e[0] else None for *_, e, _ in out],
    }
    if has_year:
        frame[year] = [2014.0 if t else None for _, _, t, *_ in out]
    for i, col in enumerate(eff_cols):
        frame[col] = [e[i] for *_, e, _ in out]
    for i, col in enumerate(cop_cols):
        frame[col] = [c[i] for *_, c in out]
    shocks = pd.DataFrame(frame)
    dated = [k for k, _, t, *_ in out if t]
    if wave == "2009-10":
        cover = pd.DataFrame({"HHID": dated, "h1bq2c": [2010] * 3, "h1bq2b": [6] * 3,
                              "h1bq2a": [32] * 3})
        return {"../Data/GSEC16.dta": shocks, "../Data/GSEC1.dta": cover}
    if wave == "2015-16":
        cover = pd.DataFrame({"hh": dated, "HHID": [k.upper() for k in dated],
                              "year": [2016.0] * 3, "month": [1.0] * 3})
        ag = pd.DataFrame({"hh": ["other"], "HHID": ["OTHER"], "year": [2016.0], "month": [1.0]})
        return {"../Data/GSEC16.dta": shocks, "../Data/gsec1.dta": cover, "../Data/AGSEC1.dta": ag}
    cover = pd.DataFrame({hh: dated, "year": [2014] * 3, "month": [6] * 3})
    if wave == "2019-20":
        cover = cover.astype({"year": str, "month": str})
        return {"../Data/HH/gsec16.dta": shocks, "../Data/HH/gsec1.dta": cover}
    return {"../Data/GSEC16.dta": shocks, "../Data/GSEC1.dta": cover}


def _run(monkeypatch, wave, frames):
    written = []

    def reader(path, convert_categoricals=True, **kwargs):
        assert convert_categoricals
        return frames[str(path)].copy(deep=True)

    def writer(frame, name, **kwargs):
        written.append((frame.copy(deep=True), name))

    with monkeypatch.context() as patch, warnings.catch_warnings():
        warnings.simplefilter("ignore")  # 2015-16 warns for the bridge-less untimed keys
        patch.setattr(local_tools, "get_dataframe", reader)
        patch.setattr(local_tools, "to_parquet", writer)
        patch.setattr(sys, "path", sys.path.copy())
        runpy.run_path(str(UGANDA / wave / "_" / "shocks.py"))
    ((out, name),) = written
    assert name == "shocks.parquet"
    return out


@pytest.mark.parametrize("wave", WAVES)
def test_every_reported_shock_is_a_row_and_dated_rows_are_kept(monkeypatch, wave):
    out = _run(monkeypatch, wave, _grid(wave))
    keys = out.index.get_level_values("i").astype(str).str.lower().tolist()
    assert sorted(keys) == sorted(SERVED), keys
    assert out.index.is_unique
    rows = out.reset_index().assign(key=keys).set_index("key")
    assert rows["Experienced"].dtype.name == "boolean"
    assert {k: (pd.NA if pd.isna(v) else bool(v))
            for k, v in rows["Experienced"].items()} == ANSWER
    for key in SERVED:
        if key in DATED:
            assert pd.notna(rows.loc[key, "Year"]), (wave, key)
        else:
            # Neither reported nor inferred: no Year and no Onset.
            assert pd.isna(rows.loc[key, "Year"]) and pd.isna(rows.loc[key, "Onset"]), (wave, key)
    # The untimed Yes keeps its other answers as recorded.
    assert rows.loc["undated-yes", "Duration"] == 3.0
    assert rows.loc["undated-yes", "HowCoped0"] == ("Relied on savings" if wave == "2005-06"
                                                    else "Used savings")
    if wave != "2005-06":
        assert rows.loc["undated-yes", ["AffectedIncome", "AffectedAssets"]].tolist() == [True, False]
    bare = rows.loc["bare-yes"].drop(["i", "t", "Shock", "Experienced"])
    assert bare.isna().all(), bare


@pytest.mark.parametrize("wave", ["2009-10", "2010-11", "2011-12"])
def test_month_waves_infer_no_year_for_a_row_without_a_month(monkeypatch, wave):
    """``shock_yr`` returns a year from the duration alone when the month is
    blank (its long-duration branches); an untimed row must not reach it."""
    frames = _grid(wave)
    shocks = frames["../Data/GSEC16.dta"]
    shocks.loc[shocks["HHID"] == "undated-yes", "h16q02b"] = 25.0
    out = _run(monkeypatch, wave, frames)
    row = out.xs("undated-yes", level="i")
    assert row["Year"].isna().all() and row["Onset"].isna().all()
    assert row["Duration"].tolist() == [25.0]


@pytest.mark.parametrize("wave", WAVES)
def test_a_missing_occurrence_column_refuses(monkeypatch, wave):
    frames = _grid(wave)
    gsec16 = next(k for k in frames if k.lower().endswith("gsec16.dta"))
    occ = {"2005-06": "h16q3", "2018-19": "s16q01", "2019-20": "s16q01"}.get(wave, "h16q01")
    frames[gsec16] = frames[gsec16].drop(columns=occ)
    with pytest.raises(KeyError):
        _run(monkeypatch, wave, frames)


# --- the released files ------------------------------------------------------

SOURCE = {  # file, occurrence, timing
    "2005-06": ("GSEC16.dta", "h16q3", "h16q5"),
    "2009-10": ("GSEC16.dta", "h16q01", "h16q02a"),
    "2010-11": ("GSEC16.dta", "h16q01", "h16q02a"),
    "2011-12": ("GSEC16.dta", "h16q01", "h16q02a"),
    "2013-14": ("GSEC16.dta", "h16q01", "h16q2y"),
    "2015-16": ("GSEC16.dta", "h16q01", "h16q2y"),
    "2018-19": ("GSEC16.dta", "s16q01", "s16q02y"),
    "2019-20": ("HH/gsec16.dta", "s16q01", "s16q02y"),
}
# Yes rows still not served, for reasons other than the timing filter (stock
# behaviour, CONTENTS.org 2026-12-07): 2010-11 drops 3 dated rows of
# households whose cover has no interview month; 2018-19 drops 2 rows of
# households absent from GSEC1 and 1 row whose year is recorded as 1.
NOT_SERVED = {"2010-11": 3, "2018-19": 3}
UNTIMED_YES = {"2005-06": 7, "2009-10": 6, "2010-11": 16, "2011-12": 13,
               "2013-14": 10, "2015-16": 36, "2018-19": 0, "2019-20": 0}
DATED_NO = {"2005-06": 1, "2010-11": 3, "2011-12": 2, "2013-14": 1}


@pytest.mark.requires_s3
def test_served_rows_are_the_reported_shocks_of_the_release():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        served = ll.Country("Uganda").shocks()
    for wave, (name, occ, timing) in SOURCE.items():
        src = get_dataframe(str(UGANDA / wave / "Data" / name))
        answer = src[occ].astype(object).map(
            lambda v: pd.NA if pd.isna(v) else str(v).strip().lower())
        yes = answer.eq("yes").fillna(False)
        untimed_yes = int((yes & src[timing].isna()).sum())
        dated_no = int((answer.eq("no").fillna(False) & src[timing].notna()).sum())
        assert untimed_yes == UNTIMED_YES[wave], wave
        assert dated_no == DATED_NO.get(wave, 0), wave
        got = served[served.index.get_level_values("t") == wave]
        flag = got["Experienced"]
        assert int(flag.eq(True).sum()) == int(yes.sum()) - NOT_SERVED.get(wave, 0), wave
        assert int(flag.eq(False).sum()) == dated_no and int(flag.isna().sum()) == 0, wave
        assert int((flag.eq(True) & got["Year"].isna()).sum()) == untimed_yes, wave
        assert int(got["Onset"].notna().sum()) <= int(got["Year"].notna().sum()), wave
