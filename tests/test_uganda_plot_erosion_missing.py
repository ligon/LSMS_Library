"""A missing numeric report is not a report of no erosion protection."""
import ast
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import get_formatting_functions


def _driver(wave, role, monkeypatch):
    uga = Path(ll.__file__).resolve().parent / "countries" / "Uganda"
    location = uga / wave / "_"
    monkeypatch.chdir(location)
    tree = ast.parse((location / "plot_features.py").read_text())
    target = f"colmap_2{role.lower()}"
    assignments = [
        node for node in tree.body
        if isinstance(node, ast.Assign) and len(node.targets) == 1
        and isinstance(node.targets[0], ast.Name) and node.targets[0].id == target
    ]
    assert len(assignments) == 1
    expr = assignments[0].value
    assert isinstance(expr, ast.Call) and expr.func.id == "dict"
    colmap = {kw.arg: ast.literal_eval(kw.value) for kw in expr.keywords}
    functions = get_formatting_functions(uga / "_" / "uganda.py", "_uga_erosion_contract")
    return colmap, functions["plot_features_for_wave"]


def _measure(wave, role, monkeypatch, raw_erosion, size):
    colmap, helper = _driver(wave, role, monkeypatch)
    src = pd.DataFrame({
        colmap["hhid"]: ["H0012345"] * size,
        colmap["parcel_id"]: range(1, size + 1),
        colmap["area_est"]: [2.0] * size,
    })
    if raw_erosion is not None:
        src[colmap["erosion"]] = raw_erosion
    df = helper(wave, src if role == "A" else None, src if role == "B" else None, colmap)
    assert df.index.is_unique
    assert df.index.get_level_values("plot_id").tolist() == [f"{i}_{role}" for i in range(1, size + 1)]
    assert df["Area"].tolist() == df["SelfReportedArea"].tolist()
    return df["ErosionProtection"].reset_index(drop=True)


@pytest.mark.parametrize("role, source_column", [("A", "a2aq22a"), ("B", "a2bq20a")])
def test_numeric_erosion_preserves_missing_report(role, source_column, monkeypatch):
    colmap, _ = _driver("2015-16", role, monkeypatch)
    assert colmap["erosion"] == source_column
    got = _measure("2015-16", role, monkeypatch, pd.array([None, 8, 1], dtype="Int64"), 3)
    pd.testing.assert_series_equal(
        got, pd.Series([None, False, True], name="ErosionProtection", dtype="boolean"),
        check_exact=True,
    )


@pytest.mark.parametrize("role", ["A", "B"])
def test_erosion_omitted_column_stays_missing(role, monkeypatch):
    got = _measure("2015-16", role, monkeypatch, None, 1)
    pd.testing.assert_series_equal(
        got, pd.Series([None], name="ErosionProtection", dtype="boolean"), check_exact=True,
    )


@pytest.mark.parametrize("role", ["A", "B"])
def test_legacy_erosion_text_placeholders_stay_missing(role, monkeypatch):
    text = pd.array([None, " ", "0", "-", ".", "none", "c"], dtype="string")
    got = _measure("2009-10", role, monkeypatch, text, len(text))
    pd.testing.assert_series_equal(
        got, pd.Series([None, None, None, None, None, None, True],
                       name="ErosionProtection", dtype="boolean"), check_exact=True,
    )
