"""Malawi IHS4 / IHS5 FIES helpers decode an unlabelled answer by their own codebook (#2078).

The released module T files label hh_t13..hh_t20 1 no, 2 yes, 3 DON'T KNOW,
4 refused (2016-17 and 2019-20; Malawi/_/CONTENTS.org, GH #2077).  IHPS 2013
(2013-14) codes the same items 1 YES, 2 NO.  The Wave path reads the labels,
so no served value depends on the digits; these tests pin what an unlabelled
digit, integer or float means if one ever reaches a later helper.
"""
import math
import runpy
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools

_MALAWI = Path(__file__).resolve().parents[1] / "lsms_library" / "countries" / "Malawi"
LATER = ("2016-17", "2019-20")
ITEMS = ["Worried", "HealthyDiet", "FewFoods", "SkippedMeal",
         "AteLess", "RanOut", "Hungry", "WholeDay"]


def _helpers(year):
    return runpy.run_path(str(_MALAWI / year / "_" / "mapping.py"))


def _is_na(value):
    return value is pd.NA


@pytest.mark.parametrize("year", LATER)
@pytest.mark.parametrize("value", [1, "1", " 1 ", 1.0, "1.0", np.int64(1), np.float32(1.0), np.float64(1.0)])
def test_later_waves_decode_code_one_as_no(year, value):
    assert _helpers(year)["_fies_yesno"](value) is False


@pytest.mark.parametrize("year", LATER)
@pytest.mark.parametrize("value", [2, "2", 2.0, "2.0", np.int8(2), np.float64(2.0)])
def test_later_waves_decode_code_two_as_yes(year, value):
    assert _helpers(year)["_fies_yesno"](value) is True


@pytest.mark.parametrize("year", LATER)
@pytest.mark.parametrize("value", [3, "3", 3.0, 4, "4", 4.0, np.int64(4)])
def test_later_waves_keep_dont_know_and_refused_missing(year, value):
    assert _is_na(_helpers(year)["_fies_yesno"](value))


@pytest.mark.parametrize("year", LATER)
@pytest.mark.parametrize("value", [0, 5, "5", "0", 1.5, "2.5", -1, "-1", math.inf, 99])
def test_later_waves_refuse_a_number_the_codebook_does_not_list(year, value):
    helpers = _helpers(year)
    with pytest.raises(helpers["FiesCodeError"], match="not an IHS"):
        helpers["_fies_yesno"](value)


@pytest.mark.parametrize("year", LATER)
def test_fies_code_error_subclasses_exception_directly(year):
    # CLAUDE.md "A Failure Must Not Read as Absence": a subclass is a
    # statement.  A direct Exception subclass is never one of the builtins a
    # fallback reads as a failed build (FileNotFoundError, KeyError,
    # ValueError, RuntimeError), whatever a later handler catches.
    assert _helpers(year)["FiesCodeError"].__bases__ == (Exception,)


@pytest.mark.parametrize("year,labels", [
    ("2016-17", ("yes", "no", "DON'T KNOW", "refused")),
    ("2019-20", ("YES", "NO", "DON'T KNOW", "REFUSED")),
])
def test_later_waves_keep_their_label_handling(year, labels):
    f = _helpers(year)["_fies_yesno"]
    yes, no, unknown, refused = labels
    assert f(yes) is True and f(f" {yes} ") is True
    assert f(no) is False
    assert _is_na(f(unknown)) and _is_na(f(refused))
    # Nulls and unrecognised text stay missing, as before.
    for value in (None, np.nan, pd.NA, "", "nan", "maybe"):
        assert _is_na(f(value)), value
    # Booleans are not codes: True is not "1 no".
    assert f(True) is True and f(False) is False
    assert f(np.bool_(True)) is True and f(np.bool_(False)) is False


@pytest.mark.parametrize("year", LATER)
def test_issue_example_scores_eight_negative_answers_as_zero(year):
    score = _helpers(year)["fies_score"]
    # GH #2078's own example: every representation of eight IHS4/IHS5 "no".
    assert [score(pd.Series([x] * 8)) for x in ("no", 1, "1", 1.0)] == [0, 0, 0, 0]
    assert [score(pd.Series([x] * 8)) for x in ("yes", 2, "2", 2.0)] == [8, 8, 8, 8]
    assert _is_na(score(pd.Series([3, 4.0, "4", None, np.nan, 3, 3, 4])))
    assert score(pd.Series([4, 2, 1, 2, None, 3, "2", 1.0])) == 3


def test_ihps_2013_keeps_its_own_coding():
    # The control: IHPS 2013 labels 1 YES, 2 NO.  Its helper is unchanged.
    helpers = _helpers("2013-14")
    f = helpers["_fies_yesno"]
    assert f("YES") is True and f("NO") is False
    assert f(1) is True and f("1") is True
    assert f(2) is False and f("2") is False
    assert _is_na(f(None))
    assert "FiesCodeError" not in helpers
    assert helpers["fies_score"](pd.Series(["YES"] * 8)) == 8


@pytest.mark.parametrize("year,prefix", [("2016-17", "cs-17-"), ("2019-20", "cs-19-")])
def test_wave_path_decodes_unlabelled_codes(monkeypatch, tmp_path, year, prefix):
    # Real YAML, ID rules, hooks and Wave cache; only the source read is
    # replaced, by the native codes a convert_categoricals=False read gives.
    forms = [[1.0] * 8, [2.0] * 8, [3.0] * 8, [4.0] * 8, [np.nan] * 8,
             [4.0, 2.0, 1.0, 2.0, np.nan, 3.0, 2.0, 1.0]]
    raw = pd.DataFrame(forms, columns=[f"hh_t{k}" for k in range(13, 21)])
    ids = range(201, 201 + len(raw))
    raw["case_id"] = ids
    reads = []

    def read(path, **kwargs):
        assert Path(path).name.lower() == "hh_mod_t.dta"
        reads.append(path)
        return raw.copy()

    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    got = Country("Malawi")[year].food_security().sort_index()
    assert len(reads) == 1
    assert got.index.tolist() == [(year, f"{prefix}{i}") for i in ids]
    codebook = {1.0: False, 2.0: True}
    expected = pd.DataFrame(
        [[codebook.get(code) for code in form] for form in forms],
        index=got.index, columns=ITEMS, dtype="boolean",
    )
    expected["FIES_score"] = pd.array([0, 8, None, None, None, 3], dtype="Int64")
    pd.testing.assert_frame_equal(got[expected.columns], expected, check_exact=True)


@pytest.mark.parametrize("year", LATER)
def test_wave_path_refuses_an_unlisted_code(monkeypatch, tmp_path, year):
    raw = pd.DataFrame([[2.0] * 7 + [7.0]], columns=[f"hh_t{k}" for k in range(13, 21)])
    raw["case_id"] = [301]
    monkeypatch.setattr(local_tools, "get_dataframe", lambda path, **kwargs: raw.copy())
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    with pytest.raises(Exception, match="not an IHS") as exc:
        Country("Malawi")[year].food_security()
    assert type(exc.value).__name__ == "FiesCodeError"


@pytest.mark.parametrize("year", LATER)
@pytest.mark.parametrize("value,shown", [("9", "'9'"), (" -1 ", "' -1 '"), ("0.5", "'0.5'"),
                                         (9, "9"), (9.0, "9.0")])
def test_the_error_quotes_the_value_as_read(year, value, shown):
    """A text code is quoted as read ('9'), not as the float it parsed to (9.0)."""
    helpers = _helpers(year)
    with pytest.raises(helpers["FiesCodeError"]) as exc:
        helpers["_fies_yesno"](value)
    assert str(exc.value).startswith(f"FIES answer {shown} is not an IHS")


@pytest.mark.parametrize("year", LATER)
@pytest.mark.parametrize("value", ["5e0", ".5", "inf", "1,0", 1 + 0j])
def test_other_numeric_spellings_read_as_missing(year, value):
    """The comment's rule: only decimal-digit text is parsed; these read as missing."""
    assert _is_na(_helpers(year)["_fies_yesno"](value))
