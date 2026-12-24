"""Malawi 2019-20 food: unit 23, OTHER (SPECIFY), is weighed by its text.

The IHS5 factor file prints code 23 once per written text.  The build averaged
those texts, so 109 lines of soya flour in grams were served as 64 tonnes.
A text the file does not print has no published weight (GH #2457, decision B).
The rule and its order are in ``malawi.attach_specify_factors`` (GH #2457).
"""
from __future__ import annotations

import ast
import importlib.util
import sys

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.paths import countries_root, data_root

ROOT = countries_root() / "Malawi"
SOURCES = ("consumed", "bought", "produced", "gifted")


@pytest.fixture(scope="module")
def malawi():
    path = ROOT / "_" / "malawi.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("malawi_other_unit", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(path.parent))
    return module


ITEMS = pd.DataFrame({"item_code": ["1", "2"], "item": ["Flour", "Mango"], "factor_code": ["1", "2"],
                      "factor_item": ["FLOUR", "MANGO"], "units": [None, None]}, dtype="string")
PUBLISHED = pd.DataFrame([
    ("North", "FLOUR", "23", "OTHER (SPECIFY)", "CUP", 0.5),
    ("North", "FLOUR", "23", "OTHER (SPECIFY)", "5L BUCKET", 4.5),
    ("Central", "FLOUR", "23", "OTHER (SPECIFY)", "CUP", 0.7),
    ("Central", "FLOUR", "23", "OTHER (SPECIFY)", "PLATE", 0.9),
    ("North", "FLOUR", "9", "PIECE", "", 0.2),
    ("North", "FLOUR", "51", "PACKET", "", 0.3),
    ("North", "FLOUR", "60", "PACKET", "", 0.6),
    ("North", "FLOUR", "4A", "PAIL SMALL", "", 2.0),
    ("North", "FLOUR", "36", "PACKET 500G", "", 0.48),
    ("North", "MANGO", "9", "PIECE", "", 0.25),
    ("North", "MANGO", "8", "BUNCH", "", 1.5),
], columns=["region", "item_name", "unit_code", "unit_name", "Otherunit", "factor"])


def _factors(malawi, lines):
    """``lines`` = [(region, item number, unit code, text)]."""
    df = pd.DataFrame(lines, columns=["m", "item_code", "code", "text"])
    for src in SOURCES:
        df[f"unitcode_{src}"], df[f"unitsdetail_{src}"] = df.code, df.text
    coded = PUBLISHED.assign(unit_code=PUBLISHED.unit_code.mask(PUBLISHED.unit_code.eq("23")))
    table = malawi.published_food_factors(coded, ITEMS, by="item_code")
    df = malawi.attach_food_factors(df, table, ITEMS, by="item_code", food="item_code")
    by_text, by_name = malawi.specify_text_factors(PUBLISHED, ITEMS, by="item_code")
    df = malawi.attach_specify_factors(df, by_text, by_name, food="item_code")
    got = [[None if pd.isna(x) else round(x, 6) for x in df[f"cfactor_{src}"]] for src in SOURCES]
    assert all(g == got[0] for g in got)
    return got[0]


@pytest.mark.parametrize("line, want", [
    (("North", "1", "23", "CUP"), 0.5),            # the file's figure for this text,
    (("Central", "1", "23", " cup "), 0.7),        # food and region
    (("North", "1", "23", "5L BUCKET"), 4.5),      # printed, so before the metric reading
    (("Central", "1", "23", "5L BUCKET"), None),   # printed for another region only: metric
    (("North", "1", "23", "GRAMS"), None),
    (("North", "1", "23", "90 GRAM"), None),
    (("North", "1", "23", "PACKET OF 125 GRAMS"), None),
    (("North", "1", "23", "PACKET 500G"), None),   # the amount it states, before the unit's figure
    (("North", "1", "23", "PIECE"), 0.2),          # a unit with its own code
    (("North", "2", "23", "BUNCH"), 1.5),          # ... where the food had no figure
    (("North", "1", "23", "PACKET"), None),        # two codes have this name
    (("North", "1", "23", "PLATE"), None),         # printed for another region
    (("North", "1", "23", "PIECES"), None),        # another word
    (("North", "1", "23", "PAIL (SMALL)"), 2.0),   # brackets and spaces aside
    (("North", "1", "23", "PAIL"), None),
    (("North", "1", "23", "SATCHET"), None),       # no average over other texts
    (("North", "1", "23", None), None),
    (("North", "2", "23", "BASIN"), None),
    (("North", "1", "9", "GRAMS"), 0.2),           # the text counts beside code 23 only
])
def test_the_order(malawi, line, want):
    assert _factors(malawi, [line]) == [want]


def test_the_texts_read_as_something_else(malawi):
    """Each is a clear amount; 350 litres of juice is left without a unit."""
    tree = ast.parse((ROOT / "2019-20" / "_" / "food_acquired.py").read_text())
    node, = [n.value for n in tree.body if isinstance(n, ast.Assign)
             and getattr(n.targets[0], "id", "") == "SPECIFY_TEXTS"]
    read = {k.value: getattr(v, "value", None) if isinstance(v, ast.Constant) else None
            for k, v in zip(node.keys, node.values)}
    assert read.pop("350L BOTTLE") is None
    assert not {t: r for t, r in read.items()
                if malawi._states_metric_amount(malawi._clean_freetext_unit(t))
                or not malawi._states_metric_amount(malawi._clean_freetext_unit(r))}


# --- what is served ----------------------------------------------------------

@pytest.fixture(scope="module")
def food():
    if not (data_root("Malawi") / "var" / "food_acquired.parquet").exists():
        pytest.skip("Malawi food is not built here")
    return Country("Malawi", preload_panel_ids=False).food_acquired(waves=["2019-20"])


def test_no_metric_text_has_a_published_weight(food):
    u = food.index.get_level_values("u")
    for label in ("Grams", "90 Gram", "50 Gram", "Kilograms", "50 Kg"):
        assert food.Quantity_kg[u == label].isna().all(), label


@pytest.mark.parametrize("item, unit, low, high", [
    ("Soyabean Flour", "Cup", 0.4, 0.6), ("Mango", "Piece", 0.1, 0.5), ("Banana", "Piece", 0.05, 0.3)])
def test_a_text_reads_its_own_figure(food, item, unit, low, high):
    x = food[(food.index.get_level_values("u") == unit)
             & (food.index.get_level_values("j").str.lower() == item.lower())]
    per = (x.Quantity_kg / x.Quantity).dropna().astype(float)
    assert len(per) and per.between(low, high).all()
