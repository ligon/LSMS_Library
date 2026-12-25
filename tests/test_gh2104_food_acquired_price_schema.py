"""GH #2104: ``food_acquired.Price`` is an optional survey field, not an
API-derived one.

The canonical entry used to carry ``api_derived: true`` and a note saying a
missing purchase price is back-calculated in ``_finalize_result``.  No such
fill exists, so the marker told schema readers (and ``diagnostics``'
absent-column check) that a price would appear when none does.  These tests
pin the corrected entry, that the finaliser writes no ``Price``, how a
declared-but-absent ``Price`` is now graded, and what the additive collapse
serves: a summed row's ``Price`` is blank and every other row keeps its own
(ruling Q-2104 (c), 2026-12-20), which the note discloses.
"""
from __future__ import annotations

import ast
from pathlib import Path

import pandas as pd
import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
INFO = ROOT / "lsms_library" / "data_info.yml"


def _price_entry():
    with open(INFO, encoding="utf-8") as f:
        return yaml.safe_load(f)["Columns"]["food_acquired"]["Price"]


def test_price_is_optional_and_not_api_derived():
    entry = _price_entry()
    assert entry["optional"] is True
    assert "api_derived" not in entry and "required" not in entry
    assert entry["type"] == "float" and entry["monetary"] is True
    note = " ".join(entry["note"].split())
    assert "back-calculated in `_finalize_result`; no such fill exists" in note
    assert "UnitsUnavailableError" in note and "unitvalue" in note


def test_diagnostics_no_longer_skips_an_absent_price():
    from lsms_library import diagnostics
    assert "Price" not in diagnostics._API_DERIVED_COLUMNS.get("food_acquired", set())
    # Kinship stays API-derived: the marker still means what it says there.
    assert {"Generation", "Distance", "Affinity"} <= diagnostics._API_DERIVED_COLUMNS[
        "household_roster"]


@pytest.mark.parametrize("columns,declared_optional,status", [
    (["Quantity", "Expenditure", "Price"], set(), "pass"),
    (["Quantity", "Expenditure"], set(), "fail"),       # declared, required, absent
    (["Quantity", "Expenditure"], {"Price"}, "pass"),   # the country said optional
])
def test_a_declared_price_is_graded_by_the_country_scheme(columns, declared_optional, status):
    from lsms_library import diagnostics
    scheme = {"food_acquired": {"index": ["t", "i", "j", "u", "s"],
                                "columns": {"Quantity": "float", "Expenditure": "float",
                                            "Price": "float"},
                                "optional": declared_optional}}
    df = pd.DataFrame({c: [1.0] for c in columns})
    check = diagnostics._check_declared_columns(df, scheme, "food_acquired")
    assert check.status == status, check.detail


def _assigned_names(func):
    """Column names a function writes by subscript or ``assign(name=...)``."""
    names = set()
    for node in ast.walk(func):
        targets = []
        if isinstance(node, (ast.Assign, ast.AugAssign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
        for t in targets:
            if isinstance(t, ast.Subscript) and isinstance(t.slice, ast.Constant):
                names.add(t.slice.value)
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "assign"):
            names.update(k.arg for k in node.keywords if k.arg)
    return names


def test_the_finaliser_writes_no_price():
    tree = ast.parse((ROOT / "lsms_library" / "country.py").read_text(encoding="utf-8"))
    finalize = next(n for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef) and n.name == "_finalize_result")
    written = _assigned_names(finalize)
    assert "country" in written        # the detector does see the finaliser's writes
    assert "Price" not in written


def _frame():
    idx = pd.MultiIndex.from_tuples(
        [("w", "h1", "maize", "kg", "purchased"),
         ("w", "h1", "maize", "kg", "purchased"),     # a duplicate key: summed
         ("w", "h2", "maize", "kg", "purchased"),     # a recorded quote, kept
         ("w", "h3", "maize", "kg", "purchased")],    # no quote, kept blank
        names=["t", "i", "j", "u", "s"])
    return pd.DataFrame({"Quantity": [2.0, 3.0, 4.0, 5.0],
                         "Expenditure": [10.0, 30.0, 20.0, 50.0],
                         "Price": [6.0, 9.0, 7.0, float("nan")]}, index=idx)


def _collapse(route, df):
    from lsms_library.country import _normalize_dataframe_index
    from lsms_library.feature import _collapse_duplicate_index
    if route == "country":
        return _normalize_dataframe_index(df, {"index": "(t, i, j, u, s)"}, "w",
                                          "food_acquired", "Invented")
    return _collapse_duplicate_index(df, "food_acquired", "Invented")


@pytest.mark.parametrize("route", ["country", "feature"])
def test_a_summed_row_serves_a_blank_price_and_no_other_row_moves(route):
    """Ruling Q-2104 (c) (maintainer, 2026-12-20): a summed group has no single
    recorded price, so its Price is blank; every other row of the frame keeps
    its recorded Price or its blank.  (Until the ruling, one duplicate key made
    the additive collapse re-derive Price as Expenditure / Quantity on every
    row of the frame: h1 8.0, h2 5.0, h3 10.0.)"""
    out = _collapse(route, _frame())
    price = out["Price"].droplevel(["t", "j", "u", "s"])
    assert pd.isna(price["h1"])                      # summed: no single quote
    assert price["h2"] == 7.0                        # its quote, kept
    assert pd.isna(price["h3"])                      # its blank, kept
    measures = out[["Quantity", "Expenditure"]].droplevel(["t", "j", "u", "s"])
    assert measures.loc["h1"].tolist() == [5.0, 40.0]   # the measures still sum


@pytest.mark.parametrize("route", ["country", "feature"])
def test_a_summed_row_is_blank_even_where_its_quotes_agree(route):
    """The ruling blanks every summed group; two equal quotes are still two
    observations, not one price for the summed quantity."""
    df = _frame()
    df.iloc[1, df.columns.get_loc("Price")] = 6.0
    price = _collapse(route, df)["Price"].droplevel(["t", "j", "u", "s"])
    assert pd.isna(price["h1"]) and price["h2"] == 7.0


def test_a_frame_with_unique_keys_keeps_its_quotes_and_blanks():
    """The core collapses only a frame with a duplicate key; Feature calls its
    collapse only then too (feature.py, `_collapse_duplicate_index` callers)."""
    out = _collapse("country", _frame().iloc[1:])    # no duplicate key left
    price = out["Price"].droplevel(["t", "j", "u", "s"])
    assert price["h1"] == 9.0 and price["h2"] == 7.0 and pd.isna(price["h3"])


@pytest.mark.parametrize("route", ["country", "feature"])
@pytest.mark.parametrize("measure,total", [("Quantity", 5.0), ("Expenditure", 40.0)])
@pytest.mark.parametrize("quotes", [[6.0, 6.0], [6.0, 9.0], [6.0, float("nan")]])
def test_summing_one_measure_also_blanks_the_quote(route, measure, total, quotes):
    frame = _frame()[[measure, "Price"]].copy()
    frame.iloc[:2, 1] = quotes
    frame["Detail"] = [None, "reported", None, None]
    out = _collapse(route, frame).droplevel(["t", "j", "u", "s"])
    assert out.loc["h1", measure] == total
    assert pd.isna(out.loc["h1", "Price"])
    assert out.loc["h1", "Detail"] == "reported"
    assert out.loc["h2", "Price"] == 7.0 and pd.isna(out.loc["h3", "Price"])


@pytest.mark.parametrize("route", ["country", "feature"])
def test_no_price_is_blanked_without_an_additive_measure(route):
    frame = _frame()[["Price"]].copy()
    frame.iloc[1, 0] = frame.iloc[0, 0]
    out = _collapse(route, frame).droplevel(["t", "j", "u", "s"])
    assert out.loc["h1", "Price"] == 6.0
