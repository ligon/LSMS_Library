"""Malawi 2019-20 food: unit 23, OTHER (SPECIFY), is weighed by its text.

The IHS5 factor file prints code 23 once per written text.  The build averaged
those texts, so 109 lines of soya flour in grams were served as 64 tonnes.
The rule and its order are in ``malawi.attach_specify_factors`` (GH #2457).
"""
from __future__ import annotations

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
    ("North", "MANGO", "9", "PIECE", "", 0.25),
    ("North", "MANGO", "8", "BUNCH", "", 1.5),
], columns=["region", "item_name", "unit_code", "unit_name", "Otherunit", "factor"])


def _factors(malawi, lines, keep_average=True):
    """``lines`` = [(region, item number, unit code, text)]."""
    df = pd.DataFrame(lines, columns=["m", "item_code", "code", "text"])
    for src in SOURCES:
        df[f"unitcode_{src}"], df[f"unitsdetail_{src}"] = df.code, df.text
    other = PUBLISHED.unit_code.eq("23")
    mean = PUBLISHED[other].groupby(["region", "item_name", "unit_code"], as_index=False).factor.mean()
    table = malawi.published_food_factors(pd.concat([PUBLISHED[~other], mean]), ITEMS, by="item_code")
    df = malawi.attach_food_factors(df, table, ITEMS, by="item_code", food="item_code")
    by_text, by_name = malawi.specify_text_factors(PUBLISHED, ITEMS, by="item_code")
    df = malawi.attach_specify_factors(df, table, by_text, by_name, food="item_code",
                                       keep_average=keep_average)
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
    (("North", "1", "23", "PIECE"), 0.2),          # a unit with its own code
    (("North", "2", "23", "BUNCH"), 1.5),          # ... where the food had no figure
    (("North", "1", "23", "PACKET"), 2.5),         # two codes have this name: the average
    (("North", "1", "23", "PLATE"), 2.5),          # printed for another region: the average
    (("North", "1", "23", "PIECES"), 2.5),         # only an exact name
    (("North", "1", "23", None), 2.5),             # masked later, as Unknown (GH #1074)
    (("North", "2", "23", "BASIN"), None),
    (("North", "1", "9", "GRAMS"), 0.2),           # the text counts beside code 23 only
])
def test_the_order(malawi, line, want):
    assert _factors(malawi, [line]) == [want]


def test_without_the_average(malawi):
    """The other answer to decision B of GH #2457 touches only unprinted texts."""
    lines = [("North", "1", "23", t) for t in ("CUP", "GRAMS", "PIECE", "SATCHET")]
    lines.append(("North", "1", "9", None))
    assert _factors(malawi, lines) == [0.5, None, 0.2, 2.5, 0.2]
    assert _factors(malawi, lines, keep_average=False) == [0.5, None, 0.2, None, 0.2]


# --- what is served ----------------------------------------------------------

@pytest.fixture(scope="module")
def food():
    if not (data_root("Malawi") / "2019-20" / "_" / "food_acquired.parquet").exists():
        pytest.skip("Malawi 2019-20 food is not built here")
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
