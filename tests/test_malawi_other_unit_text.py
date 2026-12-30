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


@pytest.mark.parametrize("text, label", [
    ("5L BUCKET", "BUCKET (LITRES: 5)"), ("10l bucket", "BUCKET (LITRES: 10)"),
    ("2 LITRE", "VOLUME (LITRES: 2)"), ("0.5 LITRE BOTTLE", "BOTTLE (LITRES: 0.5)"),
    ("500 ML PACKET", "PACKET (MILLILITRES: 500)"), ("300 MILLILITRE CUP", "CUP (MILLILITRES: 300)"),
    ("LITRES", "LITRES (VOLUME)"), ("MILLILITRE", "MILLILITRE (VOLUME)")])
def test_a_volume_of_a_solid_is_not_read_as_a_weight(malawi, text, label):
    assert malawi.solid_volume_label(text) == label
    assert not malawi._states_metric_amount(malawi._clean_freetext_unit(label))


@pytest.mark.parametrize("text", ["50 KG BAG", "GRAMS", "PACKET (1/2 LT / 1/2 KG)", "BASIN", "PAIL (LARGE)"])
def test_other_texts_stay(malawi, text):
    assert malawi.solid_volume_label(text) == text


@pytest.fixture(scope="module")
def driver():
    return importlib.import_module("lsms_library.countries.Malawi.2019-20._.food_acquired")


CORRECTED = [  # every entry of SPECIFY_TEXTS, for a liquid: unit and quantity served for 2
    ("90 ZZGRAM PACKET", "kg", 0.18), ("KKILOGRAM", "Kilogram", 2), ("1 KG PACKET", "kg", 2),
    ("LITRE'S", "Litres", 2), ("HALF LITER", "kg", 1), ("HALF LITR", "kg", 1),
    ("QUOTER LITRE BOTTLE", "kg", 0.5), ("QUOTER LITTLER BOTTLE", "kg", 0.5),
    ("MILTERS", "Millilitres", 2), ("MILLTRE", "Millilitre", 2), ("350L BOTTLE", "Unknown", 2)]
KG, FACTOR, VOLUME = (f"Malawi::food_acquired::{n}-in-unit-text" if n != "factor" else
                      "Malawi::food_acquired::kg-factor-of-unit-text" for n in ("kg", "factor", "volume"))
SERVED = {"bought": "purchased", "produced": "produced", "gifted": "inkind"}


def _serve(driver, monkeypatch, texts, food="803", code="23"):
    """The served rows of one household per text, 2 units from every source."""
    n = len(texts)
    df = pd.DataFrame({"j": [f"h{k}" for k in range(n)], "i": "Cooking oil" if food == "803" else "Sugar",
                       "item_code": pd.array([int(food)] * n, dtype="Int64"), "m": "North",
                       "food_obs": [f"xs:{k}" for k in range(n)], "expenditure": 1.0})
    for src in SOURCES:
        df[f"quantity_{src}"], df[f"unitcode_{src}"] = 2.0, code
        df[f"units_{src}"], df[f"unitsdetail_{src}"] = "OTHER (SPECIFY)", texts
    items = ITEMS.assign(item_code=[food, "2"])
    monkeypatch.chdir(ROOT / "2019-20" / "_")
    return driver.derive_unit_text(driver.weigh_food_lines(df, PUBLISHED, items)).reset_index()


@pytest.mark.parametrize("source", SERVED.values())
def test_every_correction_is_applied(driver, monkeypatch, source):
    assert {t for t, *_ in CORRECTED} == set(driver.SPECIFY_TEXTS)
    got = _serve(driver, monkeypatch, [t for t, *_ in CORRECTED])
    got = got[got.s.eq(source)].set_index("i")
    for k, (text, unit, quantity) in enumerate(CORRECTED):
        row = got.loc[f"h{k}"]
        assert (row.u.lower(), round(row.Quantity, 6)) == (unit.lower(), quantity), text
        assert pd.isna(row.Derivation) if unit == "Unknown" else row.Derivation == KG, text


@pytest.mark.parametrize("text, key", [
    ("CUP", FACTOR), ("5L BUCKET", FACTOR), ("PIECE", FACTOR), ("GRAMS", KG), ("PACKET OF 125 GRAMS", KG),
    ("10L BUCKET", VOLUME), ("MILLILITRE", VOLUME), ("BASIN", None), (None, None)])
def test_the_key_says_how_the_text_was_read(driver, monkeypatch, text, key):
    got = _serve(driver, monkeypatch, [text], food="1")
    assert len(got) == 3 and all((pd.isna(k) and key is None) or k == key for k in got.Derivation)


def test_a_printed_figure_keeps_the_text(driver, monkeypatch):
    got = _serve(driver, monkeypatch, ["5L BUCKET"], food="1")
    assert got.u.eq("5L Bucket").all() and got.Quantity_kg.eq(9.0).all()


def test_a_listed_code_has_no_key(driver, monkeypatch):
    assert _serve(driver, monkeypatch, ["GRAMS"], food="1", code="9").Derivation.isna().all()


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


def _volumes(x):
    return x[x.index.get_level_values("u").astype(str).str.contains(r"\((?:Litres|Millilitres): |\(Volume\)")]


def test_volumes_of_solid_foods_have_no_weight(food):
    """The pairs in no_kg_factor.yml are the ones served, and only in this round."""
    malawi = Country("Malawi", preload_panel_ids=False)
    new = _volumes(food)
    assert len(new) == 87 and new.Quantity_kg.isna().all() and new.Derivation.eq(VOLUME).all()
    levels = new.index.get_level_values
    # #2017 adds a whole-food declaration independently of these unit pairs.
    assert set(malawi._no_kg_factor_cells()) == (
        set(zip(levels("j"), levels("u"))) | {("Other", None)})
    assert set(_volumes(malawi.food_acquired()).index.get_level_values("t")) == {"2019-20"}
    assert len(_volumes(malawi.food_quantities(units="kgs", waves=["2019-20"]))) == 87  # in their own unit


@pytest.mark.parametrize("key, rows, lines", [(KG, 1000, 1000), (FACTOR, 1702, 1702), (VOLUME, 87, 87)])
def test_the_inputs_give_the_served_rows(food, key, rows, lines):
    raw = Country("Malawi", preload_panel_ids=False).derivation_inputs(key)
    served = food[food.Derivation.astype("string").str.contains(key, regex=False).fillna(False)]
    levels = ["t", "i", "j", "u", "s"]
    ours = served.reset_index().set_index(levels).index
    theirs = raw.reset_index().set_index(levels).index
    assert (len(served), len(raw)) == (rows, lines)
    assert set(ours) == set(theirs)
    codes = pd.concat([raw[c].astype("string") for c in ("hh_g04b_oth", "hh_g06b_oth", "hh_g07b_oth")])
    assert codes.str.strip().ne("").any()
