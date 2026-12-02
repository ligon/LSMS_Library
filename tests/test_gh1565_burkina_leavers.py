"""GH #1565: Burkina Faso 2021-22 serves its panel leavers as flagged roster rows.

Ruling @ligon 2026-12-01, the Guinea-Bissau form: the 4,161 people (1,733 households)
the panel s01 lists as no longer members (s01q00aa NON) are served in
``household_roster`` with ``Departed`` True, ``MonthsSpent`` NA (so
``household_characteristics`` and household size do not change) and the coded reason
s01q00b in the optional ``DepartureReason``, filled only on those rows.  ``Departed`` is
a canonical optional column.

Pure tests need no data.  The served tests carry ``requires_s3``; their oracle reads
s01 through ``get_dataframe`` and imports nothing from the wave's ``mapping.py``.
"""
from __future__ import annotations

import importlib.util
import pathlib
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import roster_to_characteristics


def _tests_conftest():
    path = pathlib.Path(__file__).with_name("conftest.py")
    spec = importlib.util.spec_from_file_location("lsms_tests_conftest", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


requires_s3 = pytest.mark.requires_s3  # registered marker: -m "not requires_s3" deselects

COUNTRY = "Burkina_Faso"
WAVE = "2021-22"
OLD = "2018-19"
ROOT = countries_root() / COUNTRY
WAVE_DIR = ROOT / WAVE / "_"
LEAVERS = 4161
LEAVER_HOUSEHOLDS = 1733
ACTIVE = 69452          # the 2021-22 rows served before this change


@pytest.fixture(scope="module")
def mapping():
    spec = importlib.util.spec_from_file_location("bfa_2021_mapping_1565", WAVE_DIR / "mapping.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ----------------------------------------------------------------------- config

def test_departed_is_a_canonical_optional_bool():
    info = yaml.safe_load((pathlib.Path(ll.__file__).parent / "data_info.yml").read_text())
    col = info["Columns"]["household_roster"]["Departed"]
    assert col["type"] == "bool" and col["optional"] is True


def test_the_reason_is_an_optional_country_column():
    scheme = yaml.safe_load((ROOT / "_" / "data_scheme.yml").read_text(encoding="utf-8"))
    roster = scheme["Data Scheme"]["household_roster"]
    assert roster["DepartureReason"] == {"type": "str", "optional": True}
    assert "Departed" not in roster, "canonical (data_info.yml), not redeclared here"


def test_the_wave_reads_the_membership_question_and_the_reason():
    info = yaml.safe_load((WAVE_DIR / "data_info.yml").read_text(encoding="utf-8"))
    myvars = info["household_roster"]["df_main"]["myvars"]
    assert myvars["StillMember"] == "s01q00aa"
    assert myvars["DepartureReason"] == "s01q00b"


# ------------------------------------------------------------------------- rule

def test_leavers_are_flagged_and_only_they_carry_a_reason(mapping):
    departed, reason = mapping.departed_members(
        pd.Series(["OUI", "NON", None, " non ", "OUI"]),
        pd.Series([None, "Mariage", None, "Etait visiteur", None]),
        pd.Series([12.0, np.nan, 0.0, np.nan, 12.0]))
    # Unasked (None) is a member, as in Guinea-Bissau.
    assert departed.tolist() == [False, True, False, True, False]
    assert str(departed.dtype) == "boolean"
    assert reason.tolist()[1] == "Mariage" and reason.tolist()[3] == "Etait visiteur"
    assert reason.isna().tolist() == [True, False, True, False, True]


def test_a_reason_on_a_member_is_refused(mapping):
    with pytest.raises(ValueError, match="s01q00b"):
        mapping.departed_members(pd.Series(["OUI"]), pd.Series(["Mariage"]),
                                 pd.Series([12.0]))


def test_a_leavers_months_answer_is_refused_not_withheld(mapping):
    with pytest.raises(ValueError, match="registered derivation key"):
        mapping.departed_members(pd.Series(["NON"]), pd.Series(["Mariage"]),
                                 pd.Series([12.0]))


def test_an_unknown_membership_answer_is_refused(mapping):
    with pytest.raises(ValueError, match="unknown answers"):
        mapping.departed_members(pd.Series(["PEUT-ETRE"]), pd.Series([None]),
                                 pd.Series([np.nan]))


def test_a_leaver_with_no_months_changes_no_household_count():
    """The residence filter drops a leaver (MonthsSpent NA, Age NA), so the counts are
    those of the members alone."""
    idx = pd.MultiIndex.from_tuples(
        [("2021-22", "1", "h1", "1"), ("2021-22", "1", "h1", "2"), ("2021-22", "1", "h1", "3")],
        names=["t", "v", "i", "pid"])
    roster = pd.DataFrame({"Sex": ["M", "F", pd.NA], "Age": [40.0, 35.0, np.nan],
                           "MonthsSpent": [12.0, 12.0, np.nan],
                           "Departed": pd.array([False, False, True], dtype="boolean")},
                          index=idx)
    members = roster[~roster["Departed"]]
    pd.testing.assert_frame_equal(roster_to_characteristics(roster),
                                  roster_to_characteristics(members))


# ----------------------------------------------------------------------- served

def _served(table, waves=(WAVE,)):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        return getattr(ll.Country(COUNTRY), table)(waves=list(waves))


def _s01():
    path = ROOT / WAVE / "Data" / "Panel" / "s01_me_bfa2021.dta"
    return get_dataframe(path, convert_categoricals=True)


@pytest.fixture(scope="module")
def roster():
    return _served("household_roster", waves=(OLD, WAVE))


@requires_s3
def test_the_leavers_are_served_beside_the_members(roster):
    r = roster.xs(WAVE, level="t")
    gone = r["Departed"].astype("boolean")
    assert gone.notna().all()
    assert int(gone.sum()) == LEAVERS
    assert len(r) - LEAVERS == ACTIVE
    assert r.index.get_level_values("i")[gone.to_numpy()].nunique() == LEAVER_HOUSEHOLDS
    assert not r.index.duplicated().any()


@requires_s3
def test_a_leaver_is_blank_but_for_the_flag_and_the_reason(roster):
    r = roster.xs(WAVE, level="t")
    gone = r[r["Departed"].astype("boolean").to_numpy()]
    for col in ("Sex", "Age", "Relationship", "MonthsSpent"):
        assert gone[col].isna().all(), col
    assert gone["DepartureReason"].notna().all()
    stay = r[~r["Departed"].astype("boolean").to_numpy()]
    assert stay["DepartureReason"].isna().all()


@requires_s3
def test_the_reasons_are_the_files(roster):
    """Oracle: s01's own labels on its NON rows (14 codes, the coded Other included)."""
    s01 = _s01()
    left = s01[s01["s01q00aa"].astype("string").str.strip().str.upper().eq("NON").fillna(False)]
    want = left["s01q00b"].astype("string").str.strip().value_counts().sort_index()
    r = roster.xs(WAVE, level="t")
    got = r["DepartureReason"].dropna().value_counts().sort_index()
    assert len(left) == LEAVERS
    assert got.to_dict() == want.to_dict()


@requires_s3
def test_2018_19_does_not_ask(roster):
    old = roster.xs(OLD, level="t")
    assert old["Departed"].isna().all() and old["DepartureReason"].isna().all()


@requires_s3
def test_household_characteristics_count_the_members_only(roster):
    """The served roster, leavers and all, gives the counts its members alone give."""
    members = roster[~roster["Departed"].astype("boolean").fillna(False).to_numpy()]
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pd.testing.assert_frame_equal(roster_to_characteristics(roster),
                                      roster_to_characteristics(members))
        hc = _served("household_characteristics", waves=(OLD, WAVE))
    assert len(hc.xs(WAVE, level="t")) == len(roster_to_characteristics(members).xs(WAVE, level="t"))
