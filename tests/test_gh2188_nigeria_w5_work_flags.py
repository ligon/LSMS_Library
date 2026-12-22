"""GH #2188: Nigeria W5 (2024Q1) seven-day work flags from the direct questions.

Ruling @ligon 2026-12-21: W5 ``people_last7days`` takes its work flags from the
direct seven-day questions, as W1-W4 do -- ``wage_work`` from ``s4aq4`` ("work
for someone else who is not a member of this HH"), ``farm_work`` = ``s4aq10`` OR
``s4aq11``, ``SOB_work`` = ``s4aq6`` OR ``s4aq8``.  "Any Yes is Yes. A No needs
both answers No. Anything else is NA."  The WB do-file indicator (a main
occupation code, ``s4aq40_code > 0``, zeroed only where ``s4aq32 == 2``) is no
longer served.  The four flags are nullable Boolean in every wave (GH #2184,
"type at the source").  Second ruling, same day ("read s4aq9"): a business
helper (``s4aq8`` Yes, ``s4aq6`` No) is served the hours of the help,
``s4aq9``, in ``SB_hrs``; the other hours are unchanged.

1. the W5 builder on synthetic frames (data-free);
2. the W1-W4 builder: same values, Boolean dtype (data-free);
3. the served table (data-gated; warm cache only, never cold-builds).
"""
from __future__ import annotations

import importlib.util
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root

NIGERIA = countries_root() / "Nigeria"
FLAGS = ("farm_work", "SOB_work", "wage_work", "working_age")


def _nigeria():
    spec = importlib.util.spec_from_file_location("nigeria", NIGERIA / "_" / "nigeria.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules.setdefault("nigeria", mod)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def ng():
    return _nigeria()


def _w5(**rows):
    """One synthetic sect4a row per keyword; every unspecified answer blank,
    working age Yes."""
    base = {"s4aq1": 1, "s4aq4": np.nan, "s4aq5": np.nan, "s4aq6": np.nan,
            "s4aq7": np.nan, "s4aq8": np.nan, "s4aq9": np.nan, "s4aq10": np.nan,
            "s4aq11": np.nan, "s4aq12": np.nan, "s4aq32": np.nan,
            "s4aq40_code": np.nan, "s4aq41_code": np.nan}
    recs = []
    for k, (name, answers) in enumerate(rows.items()):
        rec = dict(base, hhid=float(100 + k), indiv=1.0)
        rec.update(answers)
        recs.append((name, rec))
    df = pd.DataFrame([r for _, r in recs], index=[n for n, _ in recs])
    return df


def _built(ng, df):
    """The builder's frame, indexed by the synthetic row's name."""
    out = ng.people_last7days_from_s4aq("2024Q1", df)
    name = {str(int(h)): n for n, h in zip(df.index, df["hhid"])}
    out = out.reset_index()
    out.index = [name[i] for i in out["i"]]
    return out


# --------------------------------------------------------------------------
# 1. the W5 builder (data-free)
# --------------------------------------------------------------------------

def test_self_employed_farmer_with_an_occupation_code_is_not_a_wage_worker(ng):
    """The issue's case: a main occupation (coded) but no work for a nonmember.
    The do-file indicator said wage work; the direct question says No."""
    df = _w5(farmer={"s4aq4": 2, "s4aq10": 1, "s4aq12": 30,
                     "s4aq40_code": 6111, "s4aq41_code": 111})
    got = _built(ng, df).loc["farmer"]
    assert bool(got["wage_work"]) is False
    assert bool(got["farm_work"]) is True
    assert got["wage_hrs"] == 0.0 and got["farm_hrs"] == 30.0
    # Industry is served only for wage workers.
    assert pd.isna(got["Industry"])


def test_business_helper_is_SOB_work(ng):
    df = _w5(helper={"s4aq6": 2, "s4aq8": 1, "s4aq9": 12, "s4aq4": 2,
                     "s4aq10": 2, "s4aq11": 2})
    got = _built(ng, df).loc["helper"]
    assert bool(got["SOB_work"]) is True
    assert bool(got["farm_work"]) is False and bool(got["wage_work"]) is False
    # Ruling 2026-12-21 ("read s4aq9"): the helper's own hours.
    assert got["SB_hrs"] == 12.0


def test_business_hours_by_answer_pair(ng):
    """SB_hrs: s4aq7 for an operator, s4aq9 for a helper (s4aq6 No, s4aq8 Yes),
    0 where both are No.  A member who operates AND helps keeps s4aq7 (the
    two are not summed); a helper with no s4aq9 is NA, not 0."""
    df = _w5(operator={"s4aq6": 1, "s4aq7": 30, "s4aq8": 2},
             both={"s4aq6": 1, "s4aq7": 30, "s4aq8": 1, "s4aq9": 5},
             helper={"s4aq6": 2, "s4aq7": 99, "s4aq8": 1, "s4aq9": 21},
             helper_no_hours={"s4aq6": 2, "s4aq8": 1},
             neither={"s4aq6": 2, "s4aq8": 2, "s4aq9": 7},
             blank={"s4aq6": np.nan, "s4aq8": 1, "s4aq9": 4},
             child={"s4aq1": 2, "s4aq6": 2, "s4aq8": 1, "s4aq9": 3})
    got = _built(ng, df)["SB_hrs"]
    assert got["operator"] == 30.0
    assert got["both"] == 30.0
    assert got["helper"] == 21.0
    assert pd.isna(got["helper_no_hours"])
    assert got["neither"] == 0.0
    # s4aq6 unanswered: the pre-ruling rule stands (s4aq7, here blank).
    assert pd.isna(got["blank"])
    assert got["child"] == 0.0


def test_farm_helper_is_farm_work(ng):
    df = _w5(farmhelp={"s4aq10": 2, "s4aq11": 1, "s4aq12": 8, "s4aq4": 2, "s4aq6": 2,
                       "s4aq8": 2})
    got = _built(ng, df).loc["farmhelp"]
    assert bool(got["farm_work"]) is True and got["farm_hrs"] == 8.0
    assert bool(got["SOB_work"]) is False


def test_either_answer_yes_is_yes_and_no_needs_both(ng):
    df = _w5(q10yes={"s4aq10": 1, "s4aq11": np.nan, "s4aq6": 1, "s4aq8": np.nan},
             q10no_q11no={"s4aq10": 2, "s4aq11": 2, "s4aq6": 2, "s4aq8": 2},
             q10no_q11blank={"s4aq10": 2, "s4aq11": np.nan, "s4aq6": 2, "s4aq8": np.nan},
             q10no_q11yes={"s4aq10": 2, "s4aq11": 1, "s4aq6": 2, "s4aq8": 1})
    got = _built(ng, df)
    assert got.loc["q10yes", ["farm_work", "SOB_work"]].tolist() == [True, True]
    assert got.loc["q10no_q11no", ["farm_work", "SOB_work"]].tolist() == [False, False]
    assert got.loc["q10no_q11blank", ["farm_work", "SOB_work"]].isna().all()
    # The old W5 code let a No in s4aq10 overwrite a Yes in s4aq11.
    assert got.loc["q10no_q11yes", ["farm_work", "SOB_work"]].tolist() == [True, True]


def test_unanswered_working_age_row_is_NA(ng):
    df = _w5(blank={})
    got = _built(ng, df).loc["blank"]
    assert got[["farm_work", "SOB_work", "wage_work"]].isna().all()
    assert bool(got["working_age"]) is True


def test_wage_work_reads_s4aq4_not_the_occupation(ng):
    df = _w5(wage={"s4aq4": 1, "s4aq5": 40, "s4aq41_code": 4600},
             coded_no_answer={"s4aq40_code": 7212, "s4aq32": 1},
             paid_job_no={"s4aq4": 1, "s4aq32": 2})
    got = _built(ng, df)
    assert bool(got.loc["wage", "wage_work"]) is True
    assert got.loc["wage", "wage_hrs"] == 40.0 and got.loc["wage", "Industry"] == "Services"
    # An occupation code without an answer to s4aq4 is NA, not a wage worker.
    assert pd.isna(got.loc["coded_no_answer", "wage_work"])
    # s4aq32 (wants a paid job) no longer overrides the direct report.
    assert bool(got.loc["paid_job_no", "wage_work"]) is True


def test_under_five_is_False_everywhere(ng):
    df = _w5(child={"s4aq1": 2})
    got = _built(ng, df).loc["child"]
    assert got[list(FLAGS)].tolist() == [False, False, False, False]
    assert (got[["farm_hrs", "SB_hrs", "wage_hrs"]] == 0.0).all()


def test_flags_are_nullable_boolean(ng):
    df = _w5(a={"s4aq4": 1}, b={})
    out = ng.people_last7days_from_s4aq("2024Q1", df)
    for col in FLAGS:
        assert str(out[col].dtype) == "boolean", col


# --------------------------------------------------------------------------
# 2. the W1-W4 builder: values unchanged, Boolean dtype (data-free)
# --------------------------------------------------------------------------

def test_s3q_builder_serves_the_same_values_as_Boolean(ng):
    df = pd.DataFrame({"hhid": [1.0, 2.0, 3.0, 4.0], "indiv": [1.0, 1.0, 1.0, 1.0],
                       "s3q1": [1, 1, 2, 1], "s3q4": [1, 2, 1, np.nan],
                       "s3q5": [2, 1, 1, np.nan], "s3q6": [np.nan, 2, 1, 1],
                       "s3q4b": [10, np.nan, 5, np.nan], "s3q5b": [np.nan, 4, 3, np.nan],
                       "s3q6b": [np.nan, np.nan, 2, 6], "s3q14": [np.nan] * 4})
    out = ng.people_last7days_from_s3q("2019Q1", df)
    for col in FLAGS:
        assert str(out[col].dtype) == "boolean", col
    got = out.reset_index().set_index("i")
    assert got.loc["1", ["wage_work", "farm_work"]].tolist() == [True, False]
    assert pd.isna(got.loc["1", "SOB_work"])
    assert got.loc["3", list(FLAGS)].tolist() == [False, False, False, False]
    assert pd.isna(got.loc["4", "wage_work"]) and bool(got.loc["4", "SOB_work"]) is True


def test_concat_of_waves_writes_to_arrow(ng):
    pa = pytest.importorskip("pyarrow")
    w5 = ng.people_last7days_from_s4aq("2024Q1", _w5(a={"s4aq4": 1}, b={}))
    w4 = ng.people_last7days_from_s3q("2019Q1", pd.DataFrame(
        {"hhid": [9.0], "indiv": [1.0], "s3q1": [1], "s3q4": [np.nan], "s3q5": [1],
         "s3q6": [2], "s3q4b": [np.nan], "s3q5b": [3], "s3q6b": [np.nan],
         "s3q14": [np.nan]}))
    both = pd.concat([w4, w5])
    for col in FLAGS:
        assert str(both[col].dtype) == "boolean", col
    table = pa.Table.from_pandas(both)
    for col in FLAGS:
        assert table.schema.field(col).type == pa.bool_(), col


# --------------------------------------------------------------------------
# 3. the served table (data-gated; warm cache only)
# --------------------------------------------------------------------------

#: Households with a True flag in 2024Q1 (cold build, sect4a_harvestw5: 4,716
#: households).  Before the ruling: wage 3,842, farm 2,194, business 2,246; the
#: reporter's table (#2188) and the cold base build agree.
SERVED_HH_2024Q1 = {"wage_work": 1291, "farm_work": 2259, "SOB_work": 2293}


def _warm_frame():
    from lsms_library.local_tools import (data_root, read_parquet_cache_hash,
                                          read_parquet_cache_waves)
    path = data_root() / "Nigeria" / "var" / "people_last7days.parquet"
    if not path.exists():
        pytest.skip("no warm Nigeria people_last7days parquet")
    import lsms_library as ll
    country = ll.Country("Nigeria")
    coverage = read_parquet_cache_waves(path)
    if coverage is not None and set(country.waves) - set(coverage):
        pytest.skip("partial warm Nigeria people_last7days parquet")
    if read_parquet_cache_hash(path) != country._table_cache_hash(
            "people_last7days", country.waves):
        pytest.skip("warm Nigeria people_last7days parquet is stale for this checkout")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return ll.Country("Nigeria", assume_cache_fresh=True).people_last7days()


@pytest.mark.requires_s3
def test_served_w5_household_counts():
    df = _warm_frame()
    w5 = df[np.asarray(df.index.get_level_values("t")) == "2024Q1"]
    i = w5.index.get_level_values("i")
    for col, n in SERVED_HH_2024Q1.items():
        assert int(pd.Series(i[w5[col].fillna(False).to_numpy(bool)]).nunique()) == n, col
    for col in FLAGS:
        assert str(df[col].dtype) == "boolean", col


#: 2024Q1 rows with positive SB_hrs: 3,303 operators, plus the 377 business
#: helpers served s4aq9 (ruling 2026-12-21, "read s4aq9"; cold build).
SB_POSITIVE_2024Q1 = 3680


@pytest.mark.requires_s3
def test_served_w5_helper_hours():
    df = _warm_frame()
    w5 = df[np.asarray(df.index.get_level_values("t")) == "2024Q1"]
    sb = w5["SB_hrs"]
    assert int((sb > 0).sum()) == SB_POSITIVE_2024Q1
    # Every business worker now carries hours.
    assert int((w5["SOB_work"].fillna(False).to_numpy(bool)
                & (sb == 0).fillna(False).to_numpy(bool)).sum()) == 0
