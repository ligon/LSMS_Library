"""GH #1917: Uganda ``shocks`` rows are the shocks the household reported.

Every Uganda wave script used to keep a ``GSEC16`` row only when its timing
field (reported year, or the month where no year is asked) was recorded, so a
Yes with that field blank was dropped: 88 rows over six waves.  THE RULE now
(ruling 2026-12-10, ``countries/Uganda/_/uganda_shocks.py``): a row is served
when the occurrence answer is Yes, or when ANY follow-up asked only of
experienced shocks (year, month, duration, effects, coping) is recorded,
whatever the answer says.  A follow-up counts whether or not the table serves
it (ruling 2026-12-11, item 4): 2005-06's ``h16q4``, ``h16q8a-c`` and ``h16q9``
are read only as evidence.  A blank string is not an answer.
``Experienced`` is the answer as recorded.  A row
the stock path cannot date (no timing field, or a household the cover lacks)
is served with ``Onset`` NA, and with ``Year`` NA where the year is estimated
(2009-10 to 2011-12) or recorded out of range (2018-19 ``1``).

``Month`` (1-12) is served as recorded in every wave that asks it (2009-10 on).
2009-10 to 2011-12 ask no year: their ``Year`` is ESTIMATED, registered as
``Uganda::shocks::year-inferred``, and every estimated row carries that key in
``Derivation``.

The wave scripts run for real here on invented frames through their reader and
writer seam, as in the GH #1045 / #1434 tests; the ``requires_s3`` oracles read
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


def test_served_is_yes_or_any_recorded_follow_up():
    served = load_callable(RULE, "served")
    df = pd.DataFrame({
        "Experienced": pd.array([True, True, False, False, pd.NA, pd.NA], dtype="boolean"),
        "year": [2010, None, None, None, None, None],
        "coping": [None, None, "Sold assets", None, "Sold assets", None],
    })
    # Yes always; No or unanswered only with a follow-up; never a bare No.
    assert served(df, ["year", "coping"]).tolist() == [True, True, True, False, True, False]


def test_a_blank_string_is_not_an_answer_and_a_missing_column_raises():
    served = load_callable(RULE, "served")
    df = pd.DataFrame({
        "Experienced": pd.array([False, False, False, pd.NA], dtype="boolean"),
        "coping": ["", "  ", "Sold assets", " "],
        "count": [None, None, None, 0.0],
    })
    # '' and whitespace are no answer; a recorded 0 is one.
    assert served(df, ["coping", "count"]).tolist() == [False, False, True, True]
    with pytest.raises(KeyError):
        served(df, ["coping", "absent"])


def test_unreached_names_the_served_rows_the_stock_path_did_not_emit():
    unreached = load_callable(RULE, "unreached")
    src = pd.DataFrame({"hh": ["a", "a", "b"], "shock": ["x", "y", "x"]})
    emitted = pd.DataFrame({"i": ["a"], "Shock": ["y"]})
    assert unreached(src, emitted, ["hh", "shock"]).tolist() == [True, False, True]
    with pytest.raises(ValueError, match="repeated"):
        unreached(pd.concat([src, src.iloc[:1]]), emitted, ["hh", "shock"])


# --- every wave script on invented frames -------------------------------------
# Rows, by household: "dated-yes" (Yes, timed), "dated-no" (No, timed:
# Experienced False), "dated-na" (unanswered, timed: Experienced NA),
# "undated-yes" (Yes, untimed, followed up), "bare-yes" (Yes, untimed, no
# follow-up at all), "undated-no" and "undated-na" (untimed, followed up: rows
# under THE RULE, the 4-row class of the release), and "bare-no" / "bare-na"
# (untimed, no follow-up: not rows).  The untimed households are in no cover.

FOLLOW = dict(effect=("Yes", "No", "Yes", "No"), coping=("Used savings", "Sold assets", None))
ROWS = [  # key, answer, timed, followed up
    ("dated-yes", "Yes", True, True),
    ("dated-no", "No", True, True),
    ("dated-na", None, True, True),
    ("undated-yes", "Yes", False, True),
    ("bare-yes", "Yes", False, False),
    ("undated-no", "No", False, True),
    ("undated-na", None, False, True),
    ("bare-no", "No", False, False),
    ("bare-na", None, False, False),
]
SERVED = ["dated-yes", "dated-no", "dated-na", "undated-yes", "bare-yes",
          "undated-no", "undated-na"]
ANSWER = {"dated-yes": True, "dated-no": False, "dated-na": pd.NA,
          "undated-yes": True, "bare-yes": True, "undated-no": False,
          "undated-na": pd.NA}
DATED = {"dated-yes", "dated-no", "dated-na"}
MONTH_WAVES = ("2009-10", "2010-11", "2011-12")
YEAR_INFERRED = "Uganda::shocks::year-inferred"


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
            # Read only as evidence (ruling 2026-12-11, item 4); shape only here.
            "h16q4": [None] * len(out),
            "h16q8a": [None] * len(out),
            "h16q8b": [None] * len(out),
            "h16q8c": [None] * len(out),
            "h16q9": [None] * len(out),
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


def _plain(frame):
    """``frame`` on a plain-string ``(t, i, Shock)`` index, sorted."""
    flat = frame.reset_index()
    flat[["t", "i", "Shock"]] = flat[["t", "i", "Shock"]].astype(str)
    return flat.set_index(["t", "i", "Shock"]).sort_index()


def _by_key(out):
    keys = out.index.get_level_values("i").astype(str).str.lower().tolist()
    return keys, out.reset_index().assign(key=keys).set_index("key")


@pytest.mark.parametrize("wave", WAVES)
def test_every_reported_shock_is_a_row_and_dated_rows_are_kept(monkeypatch, wave):
    out = _run(monkeypatch, wave, _grid(wave))
    keys, rows = _by_key(out)
    assert sorted(keys) == sorted(SERVED), keys
    assert out.index.is_unique
    assert rows["Experienced"].dtype.name == "boolean"
    assert {k: (pd.NA if pd.isna(v) else bool(v))
            for k, v in rows["Experienced"].items()} == ANSWER
    for key in SERVED:
        if key in DATED:
            assert pd.notna(rows.loc[key, "Year"]), (wave, key)
        else:
            # Neither reported nor inferred: no Year and no Onset.
            assert pd.isna(rows.loc[key, "Year"]) and pd.isna(rows.loc[key, "Onset"]), (wave, key)
    # An untimed row, Yes or not, keeps its other answers as recorded.
    for key in ("undated-yes", "undated-no", "undated-na"):
        assert rows.loc[key, "Duration"] == 3.0, (wave, key)
        assert rows.loc[key, "HowCoped0"] == ("Relied on savings" if wave == "2005-06"
                                              else "Used savings"), (wave, key)
        if wave != "2005-06":
            assert rows.loc[key, ["AffectedIncome", "AffectedAssets"]].tolist() == [True, False]
    bare = rows.loc["bare-yes"].drop(["i", "t", "Shock", "Experienced"])
    assert bare.isna().all(), bare


@pytest.mark.parametrize("wave", WAVES)
def test_month_and_derivation_columns_and_dtypes(monkeypatch, wave):
    out = _run(monkeypatch, wave, _grid(wave))
    _, rows = _by_key(out)
    # The wave parquet's own dtypes (2005-06 writes float64, as before); the
    # served frame is Int64 in every wave through the declared schema.
    want = "float64" if wave == "2005-06" else "Int64"
    assert out["Year"].dtype.name == want and out["Onset"].dtype.name == want
    if wave == "2005-06":
        # 2005-06 asks a year (h16q5) and no month; its year is reported.
        assert not {"Month", "Derivation"} & set(out.columns)
        return
    assert out["Month"].dtype.name == "Int64"
    has_year = wave not in MONTH_WAVES
    for key in SERVED:
        # The month is served as recorded: on every dated row, and in a wave
        # that asks the year, on an undated row that records one.
        month = 5 if key in DATED or (has_year and key.startswith("undated")) else pd.NA
        got = rows.loc[key, "Month"]
        assert (pd.isna(got) and pd.isna(month)) or got == month, (wave, key, got)
    if not has_year:
        assert out["Derivation"].dtype.name == "string"
        for key in SERVED:
            want = YEAR_INFERRED if key in DATED else pd.NA
            got = rows.loc[key, "Derivation"]
            assert (pd.isna(got) and pd.isna(want)) or got == want, (wave, key, got)
    else:
        assert "Derivation" not in out.columns


@pytest.mark.parametrize("wave", WAVES[1:])
def test_a_household_the_cover_lacks_is_served_without_onset(monkeypatch, wave):
    """A timed row of a household the interview cover lacks: the stock inner
    merge dropped it (2010-11: 3 Yes rows, 2018-19: 2).  THE RULE serves it,
    with the year the household reported, no estimated year and no Onset."""
    frames = _grid(wave)
    gsec16 = next(k for k in frames if k.lower().endswith("gsec16.dta"))
    hh = "hhid" if wave in ("2018-19", "2019-20") else "HHID"
    src = frames[gsec16]
    row = src[src[hh] == "dated-no"].assign(**{hh: "nocover-no"})
    frames[gsec16] = pd.concat([src, row], ignore_index=True)
    out = _run(monkeypatch, wave, frames)
    _, rows = _by_key(out)
    got = rows.loc["nocover-no"]
    assert got["Experienced"] is False or got["Experienced"] == False  # noqa: E712
    assert pd.isna(got["Onset"]) and got["Month"] == 5 and got["Duration"] == 3.0
    if wave in MONTH_WAVES:
        assert pd.isna(got["Year"]) and pd.isna(got["Derivation"])
    else:
        assert got["Year"] == 2014
    # The rows the stock path emits are untouched.
    assert sorted(k for k in rows.index if k != "nocover-no") == sorted(SERVED)


def test_2018_19_year_recorded_as_one_is_served_with_year_na(monkeypatch):
    """2018-19's stock path drops ``s16q02y == 1`` (one Yes row in the held
    release).  It is a shock the household reported, so it is served; a year of
    1 is out of range, so ``Year`` is NA (ruling 2026-12-10), counted in
    CONTENTS.org, never coerced or passed through."""
    frames = _grid("2018-19")
    src = frames["../Data/GSEC16.dta"]
    src.loc[src["hhid"] == "dated-yes", "s16q02y"] = 1.0
    out = _run(monkeypatch, "2018-19", frames)
    _, rows = _by_key(out)
    got = rows.loc["dated-yes"]
    assert bool(got["Experienced"]) and pd.isna(got["Year"]) and pd.isna(got["Onset"])
    assert got["Month"] == 5 and got["Duration"] == 3.0
    assert sorted(rows.index) == sorted(SERVED)


@pytest.mark.parametrize("wave", MONTH_WAVES)
def test_month_wave_year_is_the_registered_derivation(monkeypatch, wave):
    """Every branch of the estimated year: the served Year and Onset are what
    the registered ``function`` gives on the registered ``inputs`` shape."""
    import itertools
    months = ("January", "May", "June", "July", "December")
    durations = (None, 0.0, 1.0, 2.0, 11.0, 12.0, 13.0, 25.0, 40.0)
    combos = list(itertools.product(months, durations))
    hh = [f"h{n:03d}" for n in range(len(combos))]
    shocks = pd.DataFrame({
        "HHID": hh, "h16q00": ["Drought"] * len(hh), "h16q01": ["Yes"] * len(hh),
        "h16q02a": pd.Categorical([m for m, _ in combos]),
        "h16q02b": [d for _, d in combos],
    })
    for col in ("h16q3a", "h16q3b", "h16q3c", "h16q3d", "h16q4a", "h16q4b", "h16q4c"):
        shocks[col] = None
    end_year, end_month = (2010, 6) if wave == "2009-10" else (2011, 6)
    ycol, mcol = ("h1bq2c", "h1bq2b") if wave == "2009-10" else ("year", "month")
    cover = pd.DataFrame({"HHID": hh, ycol: [end_year] * len(hh), mcol: [end_month] * len(hh)})
    out = _run(monkeypatch, wave, {"../Data/GSEC16.dta": shocks, "../Data/GSEC1.dta": cover})
    assert out["Derivation"].eq(YEAR_INFERRED).all() and len(out) == len(combos)
    inputs = shocks[["HHID", "h16q00", "h16q01", "h16q02a", "h16q02b"]].merge(cover, on="HHID")
    inputs = inputs.assign(t=wave, i=inputs["HHID"], Shock=inputs["h16q00"]).set_index(
        ["t", "i", "Shock"])
    derive = load_callable(RULE, "derive_shock_year")
    want = derive(inputs)
    got = _plain(out[["Year", "Onset"]])
    pd.testing.assert_frame_equal(got, _plain(want), check_exact=True)
    # Spot-check the construction (interview month June): short durations put
    # a later month in the year before and an earlier one in the interview
    # year; 13 months is the year before unless the month is not before the
    # interview month (duration // 12 back, plus one); 40 months is
    # 40 // 12 = 3 back plus one, whatever the month.
    by = dict(zip(combos, out["Year"].tolist()))
    assert by[("July", 2.0)] == end_year - 1 and by[("May", 2.0)] == end_year
    assert by[("June", 1.0)] == end_year and by[("June", 2.0)] == end_year - 1
    assert by[("January", 13.0)] == end_year - 1 and by[("July", 13.0)] == end_year
    assert by[("January", 40.0)] == end_year - 2 and by[("June", 40.0)] == end_year - 2
    assert by[("December", 12.0)] == end_year - 2 and by[("July", 12.0)] == end_year - 1


def test_the_estimated_year_is_registered():
    import importlib
    D = importlib.import_module("lsms_library.derivations")
    rec = D.derivation_records("Uganda")[YEAR_INFERRED]
    assert list(rec.waves) == list(MONTH_WAVES)
    assert list(rec.columns) == ["Year", "Onset"]
    assert rec.resolve("function") is not None and rec.resolve("inputs") is not None
    assert {a["basis"] for a in rec.assumptions} == {"variable-label", "modelling-choice"}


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


# --- 2005-06: follow-ups read only as evidence (ruling 2026-12-11, item 4) ----

UNSERVED_2005 = ("h16q4", "h16q8a", "h16q8b", "h16q8c", "h16q9")


def test_2005_06_unserved_follow_ups_are_evidence_and_are_not_served(monkeypatch):
    """Q3 routes "2= No (>> NEXT ROW)", so columns 4-9 are put only to a Yes.

    The count (Q4), the expected coping (Q8a-c) and the expected difficulty
    (Q9) make a No a row exactly as a served follow-up does; none is served.
    A blank string is not an answer.
    """
    keys = ["count-no", "plan-no", "harder-no", "blank-no", "bare-no", "bare-yes"]
    blank = [None] * len(keys)
    shocks = pd.DataFrame({
        "HHID": keys,
        "h16q2": ["drought"] * len(keys),
        "h16q3": ["no"] * 5 + ["yes"],
        "h16q4": [2.0, None, None, None, None, None],
        "h16q5": blank, "h16q6": blank,
        "h16q7a": blank, "h16q7b": blank, "h16q7c": blank,
        "h16q8a": [None, "use savings", None, "", None, None],
        "h16q8b": blank, "h16q8c": blank,
        "h16q9": [None, None, "much harder", None, None, None],
    })
    out = _run(monkeypatch, "2005-06", {"../Data/GSEC16.dta": shocks})
    got, rows = _by_key(out)
    assert sorted(got) == ["bare-yes", "count-no", "harder-no", "plan-no"]
    assert rows.loc[["count-no", "plan-no", "harder-no"], "Experienced"].eq(False).all()
    assert bool(rows.loc["bare-yes", "Experienced"]) is True
    assert not set(UNSERVED_2005) & set(out.columns)
    served_cols = ["Year", "Duration", "HowCoped0", "HowCoped1", "HowCoped2"]
    assert out[served_cols].isna().all().all()


@pytest.mark.requires_s3
def test_2005_06_unserved_follow_ups_change_no_row_in_the_release():
    """Measured 2026-12-11: no not-Yes row rests on an unserved follow-up alone.

    Q4 is recorded on 1 not-Yes row (3041000406, death of the head, answered
    No), which records Q5 and Q7a-b too and was served before; Q8a-c and Q9
    on none.
    """
    src = get_dataframe(str(UGANDA / "2005-06" / "Data" / "GSEC16.dta"))
    not_yes = ~_answer(src["h16q3"]).eq("yes").fillna(False)
    carrying = {c: int((not_yes & src[c].notna()).sum()) for c in UNSERVED_2005}
    assert carrying == {"h16q4": 1, "h16q8a": 0, "h16q8b": 0, "h16q8c": 0, "h16q9": 0}
    served_cols = ["h16q5", "h16q6", "h16q7a", "h16q7b", "h16q7c"]
    only = not_yes & src[list(UNSERVED_2005)].notna().any(axis=1) \
        & ~src[served_cols].notna().any(axis=1)
    assert int(only.sum()) == 0
    # Q8 and Q9 hold an answer only where Q3 is Yes: the routing holds in the data.
    assert all(int((~not_yes & src[c].notna()).sum()) > 0 for c in UNSERVED_2005)


# --- the released files ------------------------------------------------------

SOURCE = {  # file, occurrence, month, follow-ups (every answer put only to a Yes)
    "2005-06": ("GSEC16.dta", "h16q3", None,
                ["h16q4", "h16q5", "h16q6", "h16q7a", "h16q7b", "h16q7c",
                 "h16q8a", "h16q8b", "h16q8c", "h16q9"]),
    **{w: ("GSEC16.dta", "h16q01", "h16q02a",
           (["h16q2y"] if w in ("2013-14", "2015-16") else [])
           + ["h16q02a", "h16q02b", "h16q3a", "h16q3b", "h16q3c", "h16q3d",
              "h16q4a", "h16q4b", "h16q4c"])
       for w in ("2009-10", "2010-11", "2011-12", "2013-14", "2015-16")},
    **{w: (name, "s16q01", "s16q02a",
           ["s16q02y", "s16q02a", "s16q02b", "s10q03a", "s16q03b", "s16q03c",
            "s16q03d", "s16q04a", "s16q04b", "s16q04c"])
       for w, name in (("2018-19", "GSEC16.dta"), ("2019-20", "HH/gsec16.dta"))},
}
# Measured on the held release, 2026-12-10, base d6d176407 -> this branch.
SERVED_ROWS = {"2005-06": 3651, "2009-10": 2673, "2010-11": 1561, "2011-12": 1302,
        "2013-14": 1584, "2015-16": 1059, "2018-19": 1475, "2019-20": 1252}
# No answered, a follow-up recorded: Experienced False.  The +4 of the ruling
# are 2010-11 1, 2011-12 1, 2013-14 2; the rest were served before.
ANSWERED_NO = {"2005-06": 1, "2010-11": 4, "2011-12": 3, "2013-14": 3}
# Yes rows with no Year: untimed (no year, or no month where none is asked),
# plus 2010-11's 3 rows whose cover has no interview month (no estimate) and
# 2018-19's 1 row whose year is recorded as 1 (out of range, served NA).
YES_NO_YEAR = {"2005-06": 7, "2009-10": 6, "2010-11": 19, "2011-12": 13,
               "2013-14": 10, "2015-16": 36, "2018-19": 1}
ESTIMATED = {"2009-10": 2667, "2010-11": 1541, "2011-12": 1288}


def _answer(values):
    return values.astype(object).map(lambda v: pd.NA if pd.isna(v) else str(v).strip().lower())


@pytest.mark.requires_s3
def test_served_rows_are_the_rule_applied_to_the_release():
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        served = ll.Country("Uganda").shocks()
    for wave, (name, occ, month, followups) in SOURCE.items():
        src = get_dataframe(str(UGANDA / wave / "Data" / name))
        answer = _answer(src[occ])
        yes = answer.eq("yes").fillna(False)
        rule = yes | src[followups].notna().any(axis=1)
        got = served[served.index.get_level_values("t") == wave]
        assert len(got) == int(rule.sum()) == SERVED_ROWS[wave], wave
        flag = got["Experienced"]
        # Every Yes is a row; every other row is a No with a follow-up.
        assert int(flag.eq(True).sum()) == int(yes.sum()), wave
        assert int(flag.eq(False).sum()) == int((rule & answer.eq("no").fillna(False)).sum()) \
            == ANSWERED_NO.get(wave, 0), wave
        assert int(flag.isna().sum()) == int((rule & answer.isna()).sum()) == 0, wave
        assert int((flag.eq(True) & got["Year"].isna()).sum()) == YES_NO_YEAR.get(wave, 0), wave
        assert int(got["Onset"].notna().sum()) <= int(got["Year"].notna().sum()), wave
        # Month: as recorded, on every served row that records one.
        if month is None:
            assert got["Month"].isna().all(), wave
        else:
            recorded = src.loc[rule, month].dropna().astype(str).str[:3].str.title()
            months = pd.to_datetime(recorded, format="%b").dt.month
            assert got["Month"].dropna().astype(int).value_counts().sort_index().to_dict() == \
                months.value_counts().sort_index().to_dict(), wave
        keyed = got["Derivation"].eq(YEAR_INFERRED).fillna(False)
        assert int(keyed.sum()) == ESTIMATED.get(wave, 0), wave
        assert int(got["Derivation"].notna().sum()) == int(keyed.sum()), wave
        if wave in ESTIMATED:
            # Exactly the estimated rows carry the key.
            assert keyed.eq(got["Year"].notna()).all(), wave


@pytest.mark.requires_s3
def test_2018_19_year_recorded_as_one_in_the_release():
    """The release records one 2018-19 shock year as 1 (raw ``s16q02y == 1``,
    answered Yes).  It is served with ``Year`` NA -- out of range, not coerced
    and not passed through -- and its month as recorded."""
    src = get_dataframe(str(UGANDA / "2018-19" / "Data" / "GSEC16.dta"))
    one = src[src["s16q02y"].eq(1)]
    assert len(one) == 1 and _answer(one["s16q01"]).tolist() == ["yes"]
    # It is the wave's only Yes row with no reported year to serve.
    assert int((_answer(src["s16q01"]).eq("yes").fillna(False) & src["s16q02y"].isna()).sum()) == 0
    import lsms_library as ll
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        got = ll.Country("Uganda").shocks(waves=["2018-19"])
    row = got[got["Year"].isna()]
    assert len(row) == 1 and bool(row["Experienced"].iloc[0]) and row["Onset"].isna().all()
    month = pd.to_datetime(str(one["s16q02a"].iloc[0]), format="%B").month
    assert row["Month"].tolist() == [month]


@pytest.mark.requires_s3
def test_the_registered_inputs_join_and_reproduce_the_estimated_year():
    import importlib
    import lsms_library as ll
    D = importlib.import_module("lsms_library.derivations")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        c = ll.Country("Uganda")
        served = c.shocks()
        inputs = c.derivation_inputs(YEAR_INFERRED)
    assert inputs.index.names == ["t", "i", "Shock"] and inputs.index.is_unique
    keyed = served[served["Derivation"].eq(YEAR_INFERRED).fillna(False)]
    keyed = keyed.reorder_levels(["t", "i", "Shock"])[["Year", "Onset"]]
    assert set(inputs.index) == set(keyed.index)
    rec = D.derivation_records("Uganda")[YEAR_INFERRED]
    want = rec.resolve("function")(inputs)
    pd.testing.assert_frame_equal(_plain(keyed), _plain(want), check_exact=True)
