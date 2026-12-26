"""GH #2398: each Malawi food line reads its own food's published kilograms.

2010-11, 2013-14 and 2016-17 read the IHS3 factors
(``2010-11/_/ihs3_conversions.csv``), 2019-20 the released IHS5 file.  Which
published food a household food reads is written out, wave by wave, in
``<wave>/_/kg_factor_items.csv``.  Until #2398 it was the nearest spelling
(fresh fish read by fresh milk, white sugar by white beans), and 2013-14's
padded unit codes ('09', '06B') never met the published '9', '6B'.

The first part reads configuration only and runs everywhere.
"""
from __future__ import annotations

import importlib.util
import re
import runpy
import sys
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root

ROOT = countries_root() / "Malawi"
IHS3_WAVES = ["2010-11", "2013-14", "2016-17"]
WAVES = IHS3_WAVES + ["2019-20"]
REGIONS = ["North", "Central", "Southern"]


@pytest.fixture(scope="module")
def malawi():
    path = ROOT / "_" / "malawi.py"
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location("malawi_gh2398", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    finally:
        sys.path.remove(str(path.parent))
    return module


REVIEWED_2019 = {
    "RICE UNSPECIFIED", "BUNS, SCONES YELLOW", "PIGEONPEA (NANDOLO), FRESH", "SOYBEAN FLOUR",
    "OKRA", "CHICKEN (TRADITIONALLY), BRED LIVE", "SUGAR, WHITE"}


def _items(wave):
    return pd.read_csv(ROOT / wave / "_" / "kg_factor_items.csv", dtype="string")


def _published():
    return pd.read_csv(ROOT / "2010-11/_/ihs3_conversions.csv")


def _letters(name):
    return re.sub("[^a-z]", "", name.lower())


def _cells_north(*cells):
    """Appendix D read directly: a food's own printed number for the North."""
    p = _published()
    out = []
    for food, unit in cells:
        row = p[(p.region == "North") & (p.item_name == food)
                & (p.unit_code.astype(str).str.lower().str.zfill(len(unit)) == unit)]
        out.append(float(row.factor.item()))
    return out


def _cells(table, food, unit):
    return [table.get((r, food, unit)) for r in REGIONS]


# --- the written lists -----------------------------------------------------

@pytest.mark.parametrize("wave", WAVES)
def test_a_pair_has_one_item_number(wave):
    """The fish are the only foods whose number differs from the published
    one: 2016-17 numbers each by variety (5021 for a dried fish, 502)."""
    items = _items(wave)
    paired = items.dropna(subset=["item", "factor_item"])
    other = paired[paired.item_code != paired.factor_code]
    want = {("5021", "502"), ("5031", "503"), ("5033", "503")}
    assert set(zip(other.item_code, other.factor_code)) == (want if wave == "2016-17" else set())
    assert not items.dropna(subset=["item"]).duplicated(["item_code", "factor_item"]).any()


@pytest.mark.parametrize("wave,foods,without", [
    ("2010-11", 124, 53), ("2013-14", 124, 53), ("2016-17", 141, 71), ("2019-20", 142, 35)])
def test_every_food_is_listed_with_or_without_a_factor(wave, foods, without):
    """A lost line stops the build ("foods missing from kg_factor_items.csv"), but only
    where there is data to build.  Beef of 2010-11 is one: listed, with no factor."""
    items = _items(wave).dropna(subset=["item_code"])
    assert items["item_code"].nunique() == foods
    assert items.loc[items["factor_item"].isna(), "item_code"].nunique() == without


@pytest.mark.parametrize("wave", IHS3_WAVES)
def test_a_pair_is_one_food_by_name(wave):
    paired = _items(wave).dropna(subset=["item", "factor_item"])
    differ = paired[paired.item.map(_letters) != paired.factor_item.map(_letters)]
    fish = {"5021", "5031", "5033"} if wave == "2016-17" else set()
    assert set(differ.item_code) == fish
    assert len(paired) == (70 if wave == "2016-17" else 71)


def test_2019_20_names_that_differ_are_the_ones_reviewed():
    """Same number in the released file, another name: listed so that a new one
    is read by someone."""
    paired = _items("2019-20").dropna(subset=["item", "factor_item"])
    differ = paired[paired.item.map(_letters) != paired.factor_item.map(_letters)]
    assert set(differ.factor_item) == REVIEWED_2019


@pytest.mark.parametrize("wave", WAVES)
def test_no_wave_matches_food_names_by_spelling(wave):
    source = (ROOT / wave / "_" / "food_acquired.py").read_text()
    source += (ROOT / "_" / "malawi.py").read_text()
    assert "conversion_table_matching" not in source and "difflib" not in source


# --- the factors a line reads ----------------------------------------------

@pytest.fixture(scope="module")
def tables(malawi):
    return {w: malawi.published_food_factors(_published(), _items(w)) for w in IHS3_WAVES}


def test_groundnut_flour_reads_only_its_own_row(tables):
    """PDF p. 19, item 305.  The plain groundnut (304) also has units 4, 10
    and 21, which the document does not give for flour."""
    flour = tables["2016-17"].xs("Groundnut flour", level="item")
    assert set(flour.index.get_level_values("unit")) == {"06", "06a", "06b", "07", "16"}
    assert _cells(tables["2016-17"], "Groundnut flour", "06a") == [0.06, 0.08, 0.05]
    assert _cells(tables["2016-17"], "Groundnut flour", "06b") == [0.06, 0.09, 0.08]


def test_foods_without_a_published_factor_get_none(tables):
    foods = set(tables["2016-17"].index.get_level_values("item"))
    assert not foods & {
        "Fresh milk", "Groundnut (shelled)", "Groundnut (unshelled)",
        "Groundnut fresh (unshelled)", "Fresh fish (medium variety)",
        "Sun dried fish (medium variety)", "Sun dried fish (small variety)", "Smoked fish (large variety)",
        "Smoked fish (medium variety)", "Smoked fish (small variety)"}
    assert "Fresh milk" not in set(tables["2010-11"].index.get_level_values("item"))


def test_fish_by_variety_reads_the_documents_variety(tables):
    """PDF pp. 13-14 print the variety beside the unit: dried pieces 9A-9C and
    heaps 10A-10C are the large variety; fresh pieces 9A-9C are the large and
    heaps 10A-10C the small.  The figures are Appendix D's, p. 20.  A small
    dried fish by the heap 10A must not read the large variety's."""
    table = tables["2016-17"]
    units = {food: set(g.index.get_level_values("unit"))
             for food, g in table.groupby(level="item") if "fish (" in food and "variety" in food}
    assert units == {
        "Sun dried fish (large variety)": {"09a", "09b", "09c", "10a", "10b", "10c"},
        "Fresh fish (large variety)": {"09a", "09b", "09c"},
        "Fresh fish (small variety)": {"10a", "10b", "10c"}}
    assert _cells(table, "Sun dried fish (large variety)", "09b") == [0.21, 0.13, 0.19]
    assert _cells(table, "Sun dried fish (large variety)", "10a") == [0.08, 0.06, 0.06]
    assert _cells(table, "Fresh fish (small variety)", "10a") == [0.17, 0.29, 0.22]
    assert _cells(table, "Fresh fish (large variety)", "09c") == [0.77, 0.71, 0.52]


def _lines(foods, units, region="North"):
    df = pd.DataFrame({"i": foods, "m": region})
    for src in ("consumed", "bought", "produced", "gifted"):
        df[f"unitcode_{src}"] = units
    return df


def test_unit_codes_meet_in_any_spelling(malawi, tables):
    items = _items("2013-14")
    lines = _lines(["Eggs"] * 5 + ["Bean, brown"] * 3,
                   ["09", "9", " 9 ", pd.NA, "01", "06B", "6b", "6B"])
    got = malawi.attach_food_factors(lines, tables["2013-14"], items)
    want = [0.07, 0.07, 0.07, None, None] + [0.23] * 3
    for src in ("consumed", "bought", "produced", "gifted"):
        assert [None if pd.isna(x) else x for x in got[f"cfactor_{src}"]] == want
    # The raw code stays: 2013-14 compares it, padded, with other lists.
    assert got["unitcode_bought"].tolist()[0] == "09"


def test_a_food_the_list_does_not_name_is_refused(malawi, tables):
    with pytest.raises(ValueError, match="Fresh mlik"):
        malawi.attach_food_factors(_lines(["Fresh mlik"], ["9"]), tables["2013-14"], _items("2013-14"))


def test_a_list_that_skips_a_published_food_is_refused(malawi):
    items = _items("2010-11")
    with pytest.raises(ValueError, match="Eggs"):
        malawi.published_food_factors(_published(), items[items.item != "Eggs"])


def test_two_published_foods_for_one_line_are_refused(malawi):
    """The averaging #2398 removed: groundnut beside groundnut flour."""
    items = _items("2016-17")
    items.loc[items.factor_item.eq("Groundnut"), "item"] = "Groundnut flour"
    with pytest.raises(ValueError, match="two published factors"):
        malawi.published_food_factors(_published(), items)


# --- the wave scripts, run on a few made-up households -----------------------

SOURCES = {"consumed": "03", "bought": "04", "produced": "06", "gifted": "07"}
HALVES = {   # household files: (food module, cover page, id column)
    "2010-11": [("hh_mod_g1.dta", "hh_mod_a_filt.dta", "case_id")],
    "2013-14": [("HH_MOD_G1_13.dta", "HH_MOD_A_FILT_13.dta", "y2_hhid")],
    "2016-17": [("hh_mod_g1.dta", "hh_mod_a_filt.dta", "case_id"),
                ("hh_mod_g1_16.dta", "hh_mod_a_filt_16.dta", "y3_hhid")],
    "2019-20": [("HH_MOD_G1.dta", "hh_mod_a_filt.dta", "case_id"),
                ("hh_mod_g1_19.dta", "hh_mod_a_filt_19.dta", "y4_hhid")],
}


def _run(monkeypatch, malawi, wave, lines, factors=None):
    """Run the wave's real script on ``lines`` = [(household food, unit code)],
    two units of each bought in the North.  Returns [kilograms per unit].  A
    third entry is the item number, where the name does not settle it; a fourth
    the text written beside the unit."""
    names = dict(_items(wave).dropna(subset=["item"])[["item", "item_code"]].itertuples(index=False))
    codes = [int(line[2] if len(line) > 2 and line[2] else names[line[0].capitalize()]) for line in lines]
    texts = [line[3] if len(line) > 3 else "" for line in lines]
    lines = [line[:2] for line in lines]
    inputs, ids = {"ihs_foodconversion_factor_2020.dta": factors}, []
    for food_file, cover, key in HALVES[wave]:
        hh = [f"1{len(ids)}{n:02d}" for n in range(len(lines))]
        ids.append(hh)
        g = pd.DataFrame({key: hh, "hh_g02": [food for food, _ in lines]})
        for src, q in SOURCES.items():
            bought = src == "bought"
            g[f"hh_g{q}a"] = 2.0 if bought else 0.0
            g[f"hh_g{q}b"] = [u if bought else "" for _, u in lines]
            for text in ("_label", "_oth", "_os"):
                g[f"hh_g{q}b{text}"] = texts if bought and text == "_oth" else ""
        g["hh_g05"] = 100.0
        inputs[food_file] = g
        inputs[cover] = pd.DataFrame({key: hh, "region": "North"})
    if wave == "2013-14":
        inputs["HH_MOD_G1_13.dta"] = g.drop(columns=[c for c in g if c.endswith(("_label", "_oth"))])

    def read(path, **kwargs):
        frame = inputs[Path(path).name].copy()
        if kwargs.get("convert_categoricals") is False and "hh_g02" in frame:
            frame["hh_g02"] = codes
        return frame

    written = {}
    folder = ROOT / wave / "_"
    monkeypatch.chdir(folder)
    monkeypatch.setattr(sys, "path", list(sys.path))
    monkeypatch.setitem(sys.modules, "malawi", malawi)
    monkeypatch.setattr(local_tools, "get_dataframe", read)
    monkeypatch.setattr(local_tools, "to_parquet", lambda frame, name: written.update({name: frame}))
    runpy.run_path(str(folder / "food_acquired.py"), run_name="__main__")
    out = written["food_acquired.parquet"].xs("purchased", level="s")
    per_unit = (out.Quantity_kg.astype(float) / out.Quantity.astype(float)).droplevel(["t", "j", "u"])
    assert per_unit.index.is_unique
    assert out.Expenditure.eq(100).all()
    got = [[None if pd.isna(x) else round(x, 6) for x in
            (per_unit[[i for i in per_unit.index if str(i).endswith(h)][0]] for h in hh)] for hh in ids]
    assert all(half == got[0] for half in got)
    return got[0]


def test_2010_11_script(monkeypatch, malawi):
    assert _run(monkeypatch, malawi, "2010-11", [
        ("Eggs", "9"), ("Fresh fish", "9A"), ("Fresh milk", "9")]) == [
        0.07, *_cells_north(("Fresh fish", "09a")), None]


def test_2013_14_script_reads_padded_codes(monkeypatch, malawi):
    """The household file pads the code; the document does not."""
    assert _run(monkeypatch, malawi, "2013-14", [
        ("Eggs", "09"), ("Bean, brown", "06B"), ("Fresh fish", "10A"), ("Fresh milk", "09")]) == [
        0.07, *_cells_north(("Bean, brown", "06b"), ("Fresh fish", "10a")), None]


def test_2016_17_script_keeps_foods_apart(monkeypatch, malawi):
    assert _run(monkeypatch, malawi, "2016-17", [
        ("Groundnut flour", "6A"), ("Groundnut flour", "10"), ("Fresh milk", "9"),
        ("Sun Dried fish (Small Variety)", "10A"), ("Sun Dried fish (Medium Variety)", "10A"),
        ("Fresh fish (Large Variety)", "9A"), ("Fresh fish (Large Variety)", "10A")]) == [
        0.06, None, None, None, None,
        *_cells_north(("Fresh fish", "09a")), None]


def test_2019_20_script_joins_on_the_item_number(monkeypatch, malawi):
    items = _items("2019-20").dropna(subset=["factor_item"])
    published = pd.DataFrame(
        [(name, str(900 + n), 1.0) for n, name in enumerate(items.factor_item.unique())]
        + [("OKRA", "10A", 0.2), ("SUGAR, WHITE", "22", 0.5), ("SUGAR, WHITE", "1", 7.0),
           ("FRESH FISH", "9", 0.3), ("GROUND NUT (NUTS)", "6A", 0.4),
           ("GROUNDNUT (SHELLED)", "6A", 0.6), ("OTHER (SPECIFY)", "10", 0.8),
           ("PORK, FILLET", "9", 0.9), ("BEEF, HAM", "9", 0.7)],
        columns=["item_name", "unit_code", "factor"]).assign(region="North", Otherunit="")
    published["unit_name"] = "UNIT " + published.unit_code
    assert set(published.item_name) == set(items.factor_item)
    assert _run(monkeypatch, malawi, "2019-20", [
        ("Okra / therere", "10A"), ("Sugar", "22"), ("Bean, white", "1"), ("Fresh milk", "9"),
        ("Groundnut (shelled)", "6A"), ("Pork", "9"), ("Beef", "9"),
        # Ten foods have this label; the published one is 414, other vegetables.
        ("Other (specify)", "10", 414), ("Other (specify)", "10", 117)], published) == [
        0.2, 0.5, None, None, 0.6, None, None, 0.8, None]


def test_2019_20_script_reads_the_specify_text(monkeypatch, malawi):
    """Unit 23, OTHER (SPECIFY): the file prints one figure per text."""
    items = _items("2019-20").dropna(subset=["factor_item"])
    soya, okra = "SOYBEAN FLOUR", "OKRA"
    published = pd.DataFrame(
        [(name, str(900 + n), f"UNIT {n}", "", 1.0) for n, name in enumerate(items.factor_item.unique())]
        + [(soya, "23", "OTHER (SPECIFY)", "CUP", 0.5), (soya, "23", "OTHER (SPECIFY)", "BASIN", 4.5),
           (soya, "9", "PIECE", "", 0.2), (okra, "23", "OTHER (SPECIFY)", "BASIN", 3.0)],
        columns=["item_name", "unit_code", "unit_name", "Otherunit", "factor"]).assign(region="North")
    flour = ("Soyabean flour", "23", None)
    assert _run(monkeypatch, malawi, "2019-20", [
        (*flour, "CUP"), (*flour, "GRAMS"), (*flour, "PIECE"), (*flour, "SATCHET"), (*flour, "350L BOTTLE"),
        ("Okra / therere", "23", None, "CUP")], published) == [0.5, None, 0.2, None, None, None]


# --- cache keys --------------------------------------------------------------

@pytest.mark.parametrize("wave", WAVES)
def test_an_edit_to_a_waves_list_makes_that_waves_food_stale(monkeypatch, wave):
    import os
    target = os.path.realpath(ROOT / wave / "_" / "kg_factor_items.csv")
    country = Country("Malawi", preload_panel_ids=False)
    before = {w: country[w]._input_hash("food_acquired") for w in WAVES}
    real = local_tools.cached_file_hash

    def edited(path):
        h = real(path)
        return h + "X" if h and os.path.realpath(path) == target else h

    monkeypatch.setattr(local_tools, "cached_file_hash", edited)
    monkeypatch.setattr("lsms_library.country.cached_file_hash", edited)
    moved = {w for w in WAVES if country[w]._input_hash("food_acquired") != before[w]}
    assert moved == {wave}
