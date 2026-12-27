"""Mali EAC-I explicit nonresponse stays distinct from zero and a skip."""

from contextlib import nullcontext
import importlib.util
import runpy
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools, missing_codes
from lsms_library.paths import countries_root
from lsms_library.transformations import rcsi


WAVE = "2014-15"
MALI = countries_root() / "Mali"
STRATEGIES = ["LessPreferred", "LimitPortion", "ReduceMeals", "RestrictAdults", "BorrowFood"]


def test_housing_marks_only_an_explicit_missing_answer():
    housing = ll.Country("Mali")[WAVE].formatting_functions["housing"]
    frame = pd.DataFrame({"Roof": ["Manquant", None, "Thatch", " "],
                          "Floor": ["Earth", "Manquant", None, ""]})
    out = housing(frame)
    expected = pd.DataFrame({"RoofMissingCode": [True, None, False, None],
                             "FloorMissingCode": [False, True, None, None]}, dtype="boolean")
    pd.testing.assert_frame_equal(out[expected.columns], expected)
    assert out["Roof"].dropna().tolist() == ["Thatch"]
    assert out["Floor"].dropna().tolist() == ["Earth"]


def test_coping_distinguishes_missing_codes_from_skips_and_invalid_days(monkeypatch):
    spec = importlib.util.spec_from_file_location("mali", MALI / "_" / "mali.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(sys.modules, "mali", module)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    raw = pd.DataFrame({
        "grappe": [50001, 50001], "menage": [1, 2],
        "s17q02a": [None, 0], "s17q02b": [None, 1], "s17q02c": [9, 2],
        "s17q02d": [8, 3], "s17q02e": [None, 7],
    }, index=[17, 8])
    mask = pd.DataFrame({"s17q02a": [True, False], "s17q02b": [True, False]}, index=raw.index)
    mask.attrs[missing_codes.SKIP_ONLY_ATTR] = {"s17q02b": (0,)}
    monkeypatch.setattr(missing_codes, "collect_masks", lambda: nullcontext([mask]))
    monkeypatch.setattr(local_tools, "get_dataframe", lambda *args, **kwargs: raw.copy())
    tables = []
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, path: tables.append(df))
    runpy.run_path(str(MALI / WAVE / "_" / "food_coping.py"))
    out, = tables
    assert len(out) == 7 and out.index.is_unique
    missing = out[out["DaysMissingCode"]]
    assert set(missing.index.get_level_values("Strategy")) == {"LessPreferred", "ReduceMeals"}
    assert missing["Days"].isna().all()
    assert sorted(out.loc[~out["DaysMissingCode"], "Days"]) == [0, 1, 2, 3, 7]
    assert rcsi(out)["rCSI"].tolist() == [26.]


def _released(stem):
    data = local_tools.get_dataframe(MALI / WAVE / "Data" / f"{stem}.dta",
                                     convert_categoricals=False, missing_codes=False)
    ids = ["EACI14_" + f"{int(g)}0{int(m):02d}" for g, m in zip(data.grappe, data.menage)]
    assert len(set(ids)) == len(ids) == 3804
    return data.assign(i=ids).set_index("i").sort_index()


@pytest.mark.requires_s3
def test_all_five_coping_answers_and_only_complete_scores():
    source = _released("EACIMEN_p2")
    raw = source[[f"s17q02{x}" for x in "abcde"]].astype("Int64")
    raw.columns = STRATEGIES
    assert raw.isin([*range(8), 9]).all().all()
    missing = raw.eq(9)
    assert missing.sum().tolist() == [149, 151, 152, 153, 154]
    assert (missing.any(axis=1).sum(), missing.all(axis=1).sum()) == (159, 146)

    out = ll.Country("Mali").food_coping(waves=[WAVE])
    assert len(out) == 19020 and out.index.is_unique
    assert out["Days"].eq(0).sum() == 15839
    for field, expected in [("Days", raw.mask(missing)), ("DaysMissingCode", missing)]:
        observed = out.reset_index().pivot(index="i", columns="Strategy", values=field)
        pd.testing.assert_frame_equal(observed[STRATEGIES].sort_index(), expected,
                                      check_names=False, check_index_type=False,
                                      check_column_type=False)
    scores = rcsi(out)["rCSI"].droplevel("t").sort_index()
    expected = raw[~missing.any(axis=1)].mul([1, 1, 1, 3, 2]).sum(axis=1)
    assert len(scores) == len(expected) == 3645
    pd.testing.assert_series_equal(scores, expected, check_dtype=False, check_names=False,
                                   check_index_type=False, check_exact=True)


@pytest.mark.requires_s3
def test_all_housing_keys_and_both_material_indicators():
    raw = _released("EACIMEN_p1")
    pooled = ll.Country("Mali").housing()
    fields = ["RoofMissingCode", "FloorMissingCode"]
    assert pooled.loc[pooled.index.get_level_values("t") != WAVE, fields].isna().all().all()
    observed = pooled.xs(WAVE, level="t").reset_index().set_index("i").sort_index()
    assert len(observed) == 3804 and observed.index.is_unique
    for field, question, count in [("Roof", "s07q11", 22), ("Floor", "s07q12", 20)]:
        assert raw[question].notna().all()
        expected = raw[question].eq(9)
        assert expected.sum() == count
        flag = observed[field + "MissingCode"]
        assert str(flag.dtype) == "boolean" and flag.notna().all()
        for actual in [flag, observed[field].isna()]:
            pd.testing.assert_series_equal(actual.astype(bool), expected.astype(bool),
                                           check_names=False, check_index_type=False)
    assert observed[fields].all(axis=1).sum() == 17
    assert observed[fields].any(axis=1).sum() == 25
