"""Historic EHCVM label projections and current-output screens (#794, #926).

Configuration and invented inputs cover both lookup directions. The held
checks compare individual label lookups, never two served pipelines.
"""
from __future__ import annotations

import re
import runpy
import sys
import warnings
from collections import Counter
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from lsms_library import Country, ehcvm, local_tools as tools
from lsms_library import _ehcvm_mojibake_curated_encodings_audit as audit
from lsms_library.country import (
    LabelAmbiguousError, LabelPassThroughError, _augment_numeric_code_keys,
)
from lsms_library.paths import countries_root

requires_s3 = pytest.mark.requires_s3


# These recorded spellings have overlapping signatures.
MIXED = 'Huile d\xe2____arachide "s\xc3\xa9gal"'
LIGATURE = 'Viande de b\xc5__uf'
SPOON = 'cuill\xc3\xa8re \xc3\xa0&nbsp; soupe'

# Reviewed Original -> Preferred pairs. Escape both sides as in the #794
# Burkina guard. Keep country-specific targets even where the input agrees.
COMMON = {
    'Arachide grill\xc3\xa9e': 'Arachide grill\xe9e',
    'Arachides fra\xc3\xaeches en coques': 'Arachides fra\xeeches en coques',
    'Arachides s\xc3\xa9ch\xc3\xa9es en coques': 'Arachides s\xe9ch\xe9es en coques',
    'Atti\xc3\xa9ke': 'Atti\xe9ke',
    'Beurre de karit\xc3\xa9': 'Beurre de karit\xe9',
    'Bi\xc3\xa8res industrielles': 'Bi\xe8res industrielles',
    'Caf\xc3\xa9': 'Caf\xe9',
    'Canne \xc3\xa0 sucre': 'Canne \xe0 sucre',
    'Chocolat \xc3\xa0 croquer, p\xc3\xa2te \xc3\xa0 tartiner': 'Chocolat \xe0 croquer, p\xe2te \xe0 tartiner',
    'Concentr\xc3\xa9 de tomate': 'Concentr\xe9 de tomate',
    'Farine de bl\xc3\xa9 local ou import\xc3\xa9': 'Farine de bl\xe9 local ou import\xe9',
    'Farine de ma\xc3\xafs': 'Farine de ma\xefs',
    'G\xc3\xa2teaux': 'G\xe2teaux',
    'Lait caill\xc3\xa9, yaourt': 'Lait caill\xe9, yaourt',
    'Lait concentr\xc3\xa9 non-sucr\xc3\xa9': 'Lait concentr\xe9 non-sucr\xe9',
    'Lait concentr\xc3\xa9 sucr\xc3\xa9': 'Lait concentr\xe9 sucr\xe9',
    'Lait et farines pour b\xc3\xa9b\xc3\xa9': 'Lait et farines pour b\xe9b\xe9',
    'Ni\xc3\xa9b\xc3\xa9/Haricots secs': 'Ni\xe9b\xe9/Haricots secs',
    "P\xc3\xa2te d'arachide": "P\xe2te d'arachide",
    'P\xc3\xa2tes alimentaires': 'P\xe2tes alimentaires',
    'S\xc3\xa9same': 'S\xe9same',
    'Th\xc3\xa9': 'Th\xe9',
    'Tomate fra\xc3\xaeche': 'Tomate fra\xeeche',
    'Tomate s\xc3\xa9ch\xc3\xa9e': 'Tomate s\xe9ch\xe9e',
    'Viande de ch\xc3\xa8vre': 'Viande de ch\xe8vre',
}
BENIN_TOGO = {
    'Arachides d\xc3\xa9cortiqu\xc3\xa9es ou pil\xc3\xa9es': 'Arachides d\xe9cortiqu\xe9es',
    'Ar\xc3\xb4me (Maggi, Jumbo, etc.)': 'Ar\xf4me (Maggi, Jumbo, etc.)',
    'Autre l\xc3\xa9gumes frais n.d.a': 'Autre l\xe9gumes frais n.d.a',
    'Autres l\xc3\xa9gumes secs n.d.a': 'Autres l\xe9gumes secs n.d.a',
    'Carpe fra\xc3\xaeche': 'Carpes fra\xeeches',
    'Chinchard fum\xc3\xa9': 'Autres poissons fum\xe9s',
    'Eau min\xc3\xa9rale/ filtr\xc3\xa9e': 'Eau min\xe9rale/ filtr\xe9e',
    'Noix de karit\xc3\xa9': 'Noix de karit\xe9',
    'Past\xc3\xa8que, Melon': 'Past\xe8que, Melon',
    'Riz import\xc3\xa9 longs grains': 'Riz import\xe9 non parfum\xe9',
    LIGATURE: 'Viande de b\u0153uf',
}
BENIN_SENEGAL = {
    'Autres c\xc3\xa9r\xc3\xa9ales': 'Autres c\xe9r\xe9ales',
    'Autres farines de c\xc3\xa9r\xc3\xa9ales': 'Autres farines de c\xe9r\xe9ales',
    'Ma\xc3\xafs en grain': 'Ma\xefs en grain',
    'Ma\xc3\xafs en \xc3\xa9pi': 'Ma\xefs en \xe9pi',
}
SENEGAL_TOGO = {
    'Bl\xc3\xa9': 'Bl\xe9',
    'Huile de palme raffin\xc3\xa9e': 'Huile de palme raffin\xe9e',
}
SENEGAL_UNITS = {
    'Bo\xc3\xaete': 'Bo\xeete',
    'Cuill\xc3\xa8re \xc3\xa0 caf\xc3\xa9': 'Cuill\xe8re \xe0 caf\xe9',
    'Y\xc3\xa9ll': 'Y\xe9ll',
    SPOON: 'Cuill\xe8re \xe0 soupe',
    'r\xc3\xa9gime': 'R\xe9gime',
    'unit\xc3\xa9': 'Unit\xe9',
    'verre \xc3\xa0  th\xc3\xa9': 'Verre \xe0 th\xe9',
}
FOOD = {
    "Benin": COMMON | BENIN_SENEGAL | BENIN_TOGO | {
        'Ad\xc3\xa9m\xc3\xa8 / Ninnouwi (Feuilles crin-crin)': 'Autres l\xe9gumes en feuilles',
        'Autres huiles n.d.a. (ma\xc3\xafs, huile palmiste, etc.)': 'Autres huiles n.d.a. (ma\xefs, huile palmiste, etc.)',
        'Bi\xc3\xa8res et vins traditionnels (Tchappalo, Tchoucoutou, vin de palme etc.)': 'Bi\xe8res et vins traditionnels (dolo, vin de palme, vin de raphia, vin de cajou, etc.)',
        'Marquereau (salomon) fum\xc3\xa9': 'Autres poissons fum\xe9s',
        'Poissons s\xc3\xa9ch\xc3\xa9s / frits': 'Poisson s\xe9ch\xe9',
        'Riz Import\xc3\xa9 grains bris\xc3\xa9s': 'Riz import\xe9 non parfum\xe9',
        'Riz local N\xc3\xa9rica': 'Autre Riz local',
        'Riz local parfum\xc3\xa9, 841 (wannon)': 'Autre Riz local',
    },
    "Senegal": COMMON | BENIN_SENEGAL | SENEGAL_TOGO | {
        'Arachides d\xc3\xa9cortiqu\xc3\xa9es ou pil\xc3\xa9es (noflaye)': 'Arachides d\xe9cortiqu\xe9es ou pil\xe9es',
        'Ar\xc3\xb4me (Maggi, Jumbo, etc.)': 'Ar\xf4me',
        'Autre l\xc3\xa9gumes frais n.d.a (y compris les fleurs blanches de bissap)': 'Autres l\xe9gumes frais',
        'Autres huiles n.d.a. (ma\xc3\xafs, huile palmiste, etc.)': 'Autres huiles',
        'Autres l\xc3\xa9gumes secs n.d.a': 'Autres l\xe9gumes secs',
        'Autres poissons fum\xc3\xa9s (kong fum\xc3\xa9, yaboy ou obo fum\xc3\xa9)': 'Autres poissons fum\xe9s',
        'Bi\xc3\xa8res et vins traditionnels (soum soum, sung, vin de palme, vin de raphia, etc.)': 'Bi\xe8res et vins traditionnels',
        'Eau min\xc3\xa9rale/ filtr\xc3\xa9e': 'Eau min\xe9rale',
        'Feuilles de haricot/ni\xc3\xa9b\xc3\xa9': 'Feuilles de haricot',
        'Feuilles de n\xc3\xa9b\xc3\xa9day (moringa)': 'Feuilles de moringa',
        "Huile d'arachide raffin\xc3\xa9e": "Huile d'arachide raffin\xe9e",
        'Huile de soja / v\xc3\xa9g\xc3\xa9tale (e.g., Ninaal, Jaara, etc.)': 'Huile de soja',
        MIXED: "Huile d'arachide artisanale",
        'Past\xc3\xa8que, Melon': 'Past\xe8que',
        'Poisson fum\xc3\xa9 k\xc3\xa9tiakh (sardinelle)': 'Poisson fum\xe9 k\xe9tiakh',
        'Poisson s\xc3\xa9ch\xc3\xa9 (tambadiang, kong, etc.)': 'Poisson s\xe9ch\xe9',
        'Riz import\xc3\xa9 bris\xc3\xa9': 'Riz import\xe9 bris\xe9',
        'Riz import\xc3\xa9 entier': 'Riz import\xe9 entier',
        'Riz local bris\xc3\xa9': 'Riz local bris\xe9',
        'Taro (diab\xc3\xa9r\xc3\xa9), macabo': 'Taro, macabo',
        LIGATURE: 'Viande de boeuf',
    },
    "Togo": COMMON | BENIN_TOGO | SENEGAL_TOGO | {
        'Ad\xc3\xa9m\xc3\xa8 (Feuilles crin-crin)': 'Autres l\xe9gumes en feuilles',
        'Anchois fum\xc3\xa9': 'Autres poissons fum\xe9s',
        'Autres huiles n.d.a. (ma\xc3\xafs, soja, huile palmiste, etc.)': 'Autres huiles n.d.a. (ma\xefs, huile palmiste, etc.)',
        'Bi\xc3\xa8res et vins traditionnels (dolo, vin de palme, vin de raphia, etc.)': 'Bi\xe8res et vins traditionnels (dolo, vin de palme, vin de raphia, vin de cajou, etc.)',
        "Feuilles d'oseille (dakoumou, bissap/floer\xc3\xa8)": "Feuilles d'oseille",
        'Ma\xc3\xafs en grains': 'Ma\xefs en grain',
        'Ma\xc3\xafs en \xc3\xa9pis': 'Ma\xefs en \xe9pi',
        'Poisson s\xc3\xa9ch\xc3\xa9': 'Poisson s\xe9ch\xe9',
        'Riz import\xc3\xa9 bris\xc3\xa9': 'Riz import\xe9 non parfum\xe9',
        'Riz local (Kovi\xc3\xa9)': 'Autre Riz local',
    },
}


SOURCES = {
    ("Benin", "2018-19"): "s07b_me_ben2018.dta",
    ("Benin", "2021-22"): "s07b_me_ben2021.dta",
    ("Senegal", "2018-19"): "s07b_me_sen2018.dta",
    ("Senegal", "2021-22"): "s07b_me_sen2021.dta",
    ("Togo", "2018"): "../Data1/s07b_me_tgo2018.dta",
    ("Togo", "2021-22"): "s07b_me_tgo2021.dta",
}


def _flagged(mapping):
    return {k: v for k, v in mapping.items() if audit.review_signal(k)}


def _bindings(country, year):
    wave = country[year]
    spec = wave.resources["food_acquired"]
    return wave.column_mapping("food_acquired", spec)


@pytest.mark.parametrize("name,keys,reversible,twins,local_units,merged_units", [
    ("Benin", 254, 47, 39, 97, 107),
    ("Senegal", 315, 50, 0, 120, 130),
    ("Togo", 251, 47, 36, 13, 23),
])
def test_configured_pairs_and_twins(name, keys, reversible, twins, local_units, merged_units):
    country = Country(name)
    tables = country.categorical_mapping
    products = audit.forward_lookup(tables["harmonize_food"])
    units = audit.forward_lookup(tables["u"])
    assert len(products) == keys
    assert _flagged(products) == FOOD[name]
    assert _flagged(units) == (SENEGAL_UNITS if name == "Senegal" else {})
    assert not any(map(audit.review_signal, products.values()))
    assert not any(map(audit.review_signal, units.values()))

    path = country.file_path / "_" / "categorical_mapping.org"
    local = audit.forward_lookup(tools.df_from_orgfile(path, name="u", encoding="utf-8"))
    assert (len(local), len(units)) == (local_units, merged_units)
    assert local.items() <= units.items()
    assert ehcvm.served_unit_labels(name, units).tolist() == list(units.values())

    for lookup, expected, same in [
        (products, reversible, twins),
        (units, 7 if name == "Senegal" else 0, 0),
    ]:
        decoded = [clean for k in lookup if (clean := audit.reverse_once(k)) != k]
        assert len(decoded) == expected
        assert sum(k in lookup for k in decoded) == same
        paired = audit.paired_lookup(lookup)
        assert len(paired) == len(lookup) - same
        for k, v in lookup.items():
            assert paired[audit.reverse_once(k)] == v


@pytest.mark.parametrize("name,year", SOURCES)
def test_wave_load_bindings(name, year):
    country = Country(name)
    assert country.resources["Data Scheme"]["food_acquired"].get("materialize") != "make"
    bindings = _bindings(country, year)
    edit = bindings.pop("df_edit")
    assert edit.__name__ == "food_acquired"
    assert Path(edit.__code__.co_filename).resolve() == country[year].file_path / "_" / "mapping.py"
    assert list(bindings) == [SOURCES[name, year]]
    idx = bindings[SOURCES[name, year]]["idxvars"]
    products = audit.forward_lookup(country.categorical_mapping["harmonize_food"])
    source, lookup = idx["j"]
    assert source == ["s07bq01"]
    assert list(lookup.items()) == list(products.items())

    # u is formatted on its way to the additive Country table. The 2018
    # Togo codebook is numeric, unlike the later wave's spelling overrides.
    column, transform = idx["u"]
    if (name, year) == ("Togo", "2018"):
        codebook = country[year].categorical_mapping["ehcvm_units"]
        assert column == ["s07bq03b"]
        assert transform == codebook.set_index("Code")["Preferred Label"].to_dict()
        assert 114 not in transform
        decode = country[year].formatting_functions["_decode_unit"]
        assert list(map(decode, ["659", "660", "662", "114"])) == ["Main", "Quartier", "Tête", "114"]
    elif (name, year) == ("Benin", "2021-22"):
        assert column == ["s07bq03b"]
        assert transform == {
            "tongolo avec 1 brassée": "Tohoungolo (Avec 1 brassée)",
            "tongolo avec 2 brassées": "Tohoungolo (Avec 2 brassées)",
        }
    elif (name, year) == ("Togo", "2021-22"):
        assert column == ["s07bq03b"]
        assert transform == {
            "Alvéole / Plateau": "Alvéole", "Avec os au tas": "Avec os en tas",
            "boîte": "Boîte", "Cuillère": "Cuillere", "morceau": "Morceau",
            "panier": "Panier", "sachet": "Sachet", "tas": "Tas", "unité": "Unité",
        }
    else:
        assert column == "s07bq03b" and transform is tools.format_id


def _original_outcomes(country, products):
    """One invented occurrence per Preferred label. Check the full ordered report."""
    originals = {}
    for raw, preferred in products.items():
        originals.setdefault(preferred, []).append(raw)
    probe = pd.DataFrame({"Quantity": 1.0}, index=pd.MultiIndex.from_arrays(
        [list(originals)], names=["j"]))
    with pytest.raises(LabelAmbiguousError) as exc:
        Country._relabel_j(country, probe, "Original", reaggregate=False)
    report = exc.value.report
    conflicts = report["ambiguous"]
    assert report["n_values"] == len(originals)
    assert report["n_table_ambiguous"] == report["n_ambiguous"] == len(conflicts)
    assert conflicts == {
        label: {"targets": names, "served": names[-1], "rows": 1}
        for label, names in originals.items() if len(names) > 1
    }
    # A refused call returns no frame. Exercise the remaining labels separately.
    single = probe.loc[~probe.index.get_level_values("j").isin(conflicts)]
    out = Country._relabel_j(country, single, "Original", reaggregate=False)
    assert "labels_unmatched" not in out.attrs
    returned = dict(zip(single.index.get_level_values("j"), out.index.get_level_values("j")))
    assert returned == {k: v[0] for k, v in originals.items() if len(v) == 1}
    return conflicts, returned


@pytest.mark.parametrize("name,total,before,after,changed_reports,changed_spellings", [
    ("Benin", 184, 59, 27, 9, 3),
    ("Senegal", 177, 134, 134, 50, 0),
    ("Togo", 179, 60, 30, 12, 3),
])
def test_replacing_shared_keys_changes_original(name, total, before, after,
                                               changed_reports, changed_spellings):
    country = Country(name)
    current = audit.forward_lookup(country.categorical_mapping["harmonize_food"])
    paired = audit.paired_lookup(current)
    assert set(current.values()) == set(paired.values())
    alternate = pd.DataFrame(paired.items(), columns=["Original Label", "Preferred Label"])
    model = SimpleNamespace(name=name, categorical_mapping={"harmonize_food": alternate})
    old, returned = _original_outcomes(country, current)
    new, proposed = _original_outcomes(model, paired)
    assert len(old) + len(returned) == total
    assert (len(old), len(new)) == (before, after)
    assert new.keys() <= old.keys()
    assert len(old.keys() & proposed.keys()) == before - after
    assert sum(new[k] != old[k] for k in new) == changed_reports
    assert sum(proposed[k] != returned[k] for k in returned) == changed_spellings


def test_projection_rejects_malformed_or_competing_rows():
    table = pd.DataFrame({"Original Label": ["cafÃ©", "café"],
                          "Preferred Label": ["one", "two"]})
    with pytest.raises(KeyError):
        audit.forward_lookup(table.rename(columns={"Preferred Label": "Aggregate Label"}))
    with pytest.raises(KeyError):
        audit.forward_lookup(table.rename(columns={"Original Label": "Aggregate Label"}))
    with pytest.raises(ValueError, match="Duplicate"):
        audit.forward_lookup(pd.concat([table, table]))
    for bad in (None, "", "---", 12):
        with pytest.raises(ValueError, match="Invalid text"):
            audit.forward_lookup(table.assign(**{"Preferred Label": [bad, "two"]}))
    with pytest.raises(ValueError, match="Competing"):
        audit.paired_lookup(audit.forward_lookup(table))


def test_aggregate_column_and_supplement_are_separate_from_original():
    table = pd.DataFrame({"Aggregate Label": ["Group Ã©", "Group Ã©"],
                          "Original Label": ["coffee", "coffÃ©e"],
                          "Preferred Label": ["Brew", "Brew"]})
    extra = pd.DataFrame({"Preferred Label": ["Outside"], "Aggregate Label": ["Extra"]})
    model = SimpleNamespace(name="Example", categorical_mapping={
        "harmonize_food": table, "food_label_supplement": extra})
    assert audit.forward_lookup(table) == {"coffee": "Brew", "coffÃ©e": "Brew"}
    probe = pd.DataFrame({"j": ["Brew", "Outside"], "s": ["inkind", "inkind"],
                          "Quantity": [1, 2]}).set_index(["j", "s"])
    out = Country._relabel_j(model, probe, "Aggregate", reaggregate=False)
    assert out.index.get_level_values("j").tolist() == ["Group Ã©", "Extra"]
    assert "labels_unmatched" not in out.attrs


def test_strict_unmatched_check_precedes_original_ambiguity(monkeypatch):
    country = Country("Senegal")
    probe = pd.DataFrame({"j": [FOOD["Senegal"][MIXED], "Synthetic absent product"],
                          "Quantity": [1, 2]}).set_index(["j"])
    monkeypatch.setenv("LSMS_LABELS_STRICT", "1")
    with pytest.raises(LabelPassThroughError):
        country._relabel_j(probe, "Original", reaggregate=False)
    with pytest.raises(LabelAmbiguousError):
        country._relabel_j(probe.iloc[:1], "Original", reaggregate=False)


def test_exact_hit_is_distinct_from_equal_fallback():
    current = {"cafÃ©": "café", "9": "nine"}
    counts = Counter(["cafÃ©", "cafÃ©", " cafÃ© ", 9, "9", "café"])
    paired = audit.paired_lookup(current)
    assert audit.lookup_change(counts, current, current, decode_input=True) == (2, 0, 1)
    assert audit.lookup_change(counts, current, paired, decode_input=False) == (2, 1, 2)
    assert audit.lookup_change(counts, current, paired, decode_input=True) == (0, 1, 1)
    assert audit.lookup_change({"cafÃ©": 1}, current, {}, decode_input=True) == (1, 0, 0)


def test_senegal_grabber_looks_up_before_formatting(monkeypatch):
    """The padded miss changes even in the pair. All rows here are invented."""
    name, year = "Senegal", "2018-19"
    transform = _bindings(Country(name), year)[SOURCES[name, year]]["idxvars"]["j"]
    source, current = transform
    paired = audit.paired_lookup(current)
    raw = "Past\xc3\xa8que, Melon"
    data = pd.DataFrame({"s07bq01": [raw, MIXED, LIGATURE, 773300, None, f" {raw} "],
                         "q": [1., 2., 3., 4., None, 5.]})
    data["house"] = "invented-" + data.index.astype(str)

    def grab(mapping, decode):
        frame = data.copy()
        if decode:
            frame["s07bq01"] = frame["s07bq01"].map(audit.reverse_once)
        monkeypatch.setattr(tools, "get_dataframe", lambda *a, **kw: frame)
        return tools.df_data_grabber("invented.dta", {"i": "house", "j": (source, mapping)},
                                     Quantity="q")

    before = grab(current, False)
    assert before.index.get_level_values("j")[:4].tolist() == [
        "Pastèque", "Huile d'arachide artisanale", "Viande de boeuf", "773300",
    ]
    assert grab(current, True).index[0][1] == "Pastèque, Melon"
    assert grab(paired, False).index[0][1] == raw
    after = grab(paired, True)
    pd.testing.assert_frame_equal(before.iloc[:-1], after.iloc[:-1], check_exact=True)
    assert before.index[-1][1] == raw and after.index[-1][1] == "Pastèque, Melon"


@pytest.mark.parametrize("name,product,unit,sized", [
    ("Senegal", MIXED, SPOON, "Cuillère à soupe (Petit)"),
    ("Benin", LIGATURE, "sachet", "Sachet (Petit)"),
])
def test_s05_uses_household_spelling_by_code_and_keeps_description(name, product, unit, sized):
    """Exercise the separate price lookup on invented codes and two quote slots."""
    price = Country(name)["2018-19"].formatting_functions["community_prices_s05"]
    codes = pd.DataFrame({"grappe": ["invented-market"], "vague": 1, "s05q01": 880099,
                          "s05q02": 7700991, "s05q03": 3., "s05q04": 5.})
    community = {"s05q01": {880099: "Example description"}}
    household = {"s07bq01": {880099: product}, "s07bq03b": {770099: unit},
                 "s07bq03c": {1: "Petit"}}
    out = price(codes, community, household).reset_index()
    assert out["j"].tolist() == [FOOD[name][product]] * 2
    assert out["u"].tolist() == [sized] * 2
    assert out["Description"].tolist() == ["Example description"] * 2
    assert out["variety"].tolist() == ["unknown_variety"] * 2
    assert out["obs"].tolist() == [1, 2] and out["Price"].tolist() == [3., 5.]


def test_historical_search_and_current_screen_are_distinct():
    assert audit.historical_signature("Âne") and not audit.review_signal("Âne")
    assert audit.historical_signature(MIXED) and not audit.historical_signature(LIGATURE)
    assert audit.reverse_once(MIXED) == MIXED and audit.reverse_once(LIGATURE) == LIGATURE
    assert audit.reverse_once(SPOON) == "cuillère à&nbsp; soupe"
    assert audit.review_signal("lâ____huile")
    assert audit.review_signal("café Ã©")
    # Use the reader's file-level rule, including its double-encoding exclusion.
    c1 = ["\x85", "b\x9cuf", "\x8cufs"]
    assert tools._cp1252_redecode_map(c1 + ["b\xc5\x93uf"]) == dict(zip(c1, ["…", "bœuf", "Œufs"]))
    assert tools._cp1252_redecode_map(c1 + ["\x81"]) == {}
    frame = pd.DataFrame({"j": [MIXED, "Âne", "Plain"], "u": [SPOON, "Kg", "Packet (250 g)"],
                          "Description": ["Oil", "Animal", "b\x9cuf"]}).set_index(["j", "u"])
    assert audit.flagged_rows(frame) == 1
    assert audit.flagged_rows(frame, prices=True) == 2


# Only these explicit readers are under test. The corpus inventory, including
# the Togo notes from a different extract, is a point-in-time observation.
@pytest.mark.parametrize("name,tables,high,octets", [
    ("GhanaSPS", {"unit09": 44, "harmonizedunit": 47}, 38, {0xa0}),
    ("Senegal", {"unitlabels": 61}, 14, {0xe0, 0xe8, 0xe9, 0xee}),
])
def test_standalone_unit_readers(name, tables, high, octets):
    path = countries_root() / name / "_" / "units.org"
    raw = path.read_bytes()
    with pytest.raises(UnicodeDecodeError):
        raw.decode("utf-8")
    high_bytes = [b for b in raw if b >= 128]
    assert len(high_bytes) == high and set(high_bytes) == octets
    assert raw.decode("iso-8859-1") == raw.decode("cp1252")
    original = tools.all_dfs_from_orgfile(path, encoding="iso-8859-1")
    other = tools.all_dfs_from_orgfile(path, encoding="cp1252")
    assert {k: len(v) for k, v in original.items()} == tables
    assert list(original) == list(other)
    for key, table in original.items():
        assert table["Code" if "Code" in table else "Preferred Label"].is_unique
        for actual in (other[key], tools.df_from_orgfile(path, name=key, encoding="iso-8859-1"),
                       tools.df_from_orgfile(path, name=key, encoding="cp1252")):
            pd.testing.assert_frame_equal(actual, table, check_exact=True)
            assert actual.attrs == table.attrs


def test_explicit_codecs_diverge_on_a_custom_unit_table(tmp_path):
    # These two files happen to have no bytes in the C1 range. A custom
    # reader input need not share that property.
    path = tmp_path / "units.org"
    path.write_bytes(b"#+NAME: unitlabels\n| Code | Preferred Label |\n|---+---|\n| 42 | A\x96B |\n")
    for codec, label in [("iso-8859-1", "A\x96B"), ("cp1252", "A–B")]:
        table = tools.df_from_orgfile(path, name="unitlabels", encoding=codec)
        assert table.set_index("Code")["Preferred Label"].to_dict() == {42: label}


def _ghana_food_input(year):
    """Invented purchases, one per vocabulary input plus a missing unit."""
    path = countries_root() / "GhanaSPS" / "_" / "units.org"
    if year == "2009-10":
        codes = tools.df_from_orgfile(path, name="unit09", encoding="iso-8859-1")["Code"]
        frame = pd.DataFrame({"s11a_f": [*codes, None], "itname": "Test food"})
        frame["hhno"] = "synthetic-" + frame.index.astype(str)
        for stem in ("b", "c", "d"):
            for suffix in ("i", "ii", "iii"):
                frame[f"s11a_{stem}{suffix}"] = int(stem == "c")
    else:
        labels = tools.df_from_orgfile(path, name="harmonizedunit", encoding="iso-8859-1")[year]
        unit, item = ("unit", "foodlongname") if year == "2013-14" else ("unitname", "foodname")
        frame = pd.DataFrame({unit: [*labels[labels != ""], ""], item: "Test food"})
        frame["FPrimary"] = "synthetic-" + frame.index.astype(str)
        for stem in ("purchased", "produced", "receivedgift"):
            frame[stem + "quant"] = frame[stem + "cedis"] = int(stem == "purchased")
    return frame


def test_ghana_unit_calls_and_synthetic_food_and_harvest(monkeypatch):
    """Run all seven unit reads. Only the survey and parquet boundaries are synthetic."""
    country = Country("GhanaSPS")
    assert country.resources["Data Scheme"]["food_acquired"]["materialize"] == "make"
    root = country.file_path
    inputs = {year: _ghana_food_input(year) for year in ("2009-10", "2013-14", "2017-18")}
    real_read = tools.df_from_orgfile

    def exercise(codec):
        calls = []

        def read(path, **kwargs):
            if Path(path).resolve() == root / "_" / "units.org":
                assert kwargs["encoding"] == "ISO-8859-1"
                calls.append(kwargs["name"])
                kwargs["encoding"] = codec
            return real_read(path, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(sys, "path", sys.path.copy())
            patch.setattr(tools, "df_from_orgfile", read)
            harvest = SimpleNamespace(**runpy.run_path(str(root / "_" / "ghanasps.py")))
            patch.setitem(sys.modules, "ghanasps", harvest)
            codes = harvest.w1_unit_labels()
            vocabulary = harvest.harvest_unit_vocabulary()
            assert calls == ["unit09", "harmonizedunit", "harmonizedunit"]
            assert len(codes) == 44 and len(vocabulary) == 47
            assert codes[27] == "Ball" and codes[14] == "Kilogram"
            frames = []
            patch.setattr(tools, "to_parquet", lambda df, path: frames.append(df))
            for year, data in inputs.items():
                calls.clear()
                patch.chdir(root / year / "_")
                patch.setattr(tools, "get_dataframe", lambda *a, **kw: data.copy())
                runpy.run_path("food_acquired.py")
                assert calls == (["unit09"] if year == "2009-10" else []) + ["harmonizedunit"]
                out = frames[-1]
                units = out.index.get_level_values("u")
                assert len(out) == len(data) and units.isna().sum() == 1
                assert set(units.dropna()) <= set(vocabulary)
                assert {"Ball", "Kilogram"} <= set(units)
                if year == "2009-10":
                    expected = data.set_index("hhno")["s11a_f"].map(codes)
                    actual = out.reset_index().set_index("i")["u"]
                    pd.testing.assert_series_equal(actual.sort_index(), expected.sort_index(),
                                                   check_names=False)
                mapped = country._apply_categorical_mappings(out.copy())
                assert "Kg" in mapped.index.get_level_values("u")
                assert "Kilogram" not in mapped.index.get_level_values("u")
            return codes, vocabulary, frames

    codes, vocabulary, frames = exercise("iso-8859-1")
    other_codes, other_vocabulary, others = exercise("cp1252")
    assert list(codes.items()) == list(other_codes.items()) and vocabulary == other_vocabulary
    assert len(frames) == len(others) == 3
    for expected, actual in zip(frames, others):
        pd.testing.assert_frame_equal(actual, expected, check_exact=True)
        assert actual.attrs == expected.attrs


def test_ghanalss_dashes_are_outside_the_food_maps():
    path = countries_root() / "GhanaLSS" / "1998-99" / "_" / "categorical_mapping.org"
    utf8, legacy = [tools.df_from_orgfile(path, name="harmonize_food", encoding=c)
                    for c in ("utf-8", "iso-8859-1")]
    # food_acquired.py reads Code_8h and Code_9b -> Preferred Label.
    columns = ["Code_8h", "Code_9b", "Preferred Label"]
    pd.testing.assert_frame_equal(utf8[columns], legacy[columns], check_exact=True)
    diff = utf8["Label_8h"].ne(legacy["Label_8h"]) & utf8["Label_8h"].notna()
    assert set(utf8.loc[diff, "Label_8h"]) == {"Cassava –roots", "Cassava –gari"}
    assert set(legacy.loc[diff, "Label_8h"]) == {"Cassava \xe2\x80\x93roots", "Cassava \xe2\x80\x93gari"}


# Release-specific projections. Verify incidence with the numeric read and
# category card independently of the labelled read. Keep per-key counts and
# any unmatched inputs private, including in assertion failures.
def _read_projection(wave, filename, columns):
    path = (wave.file_path / "Data" / filename).resolve()
    card = tools.get_dataframe(path, categories_only=True)
    # The panel has a tier-B decision on the bill (#2054). The reader
    # requires that column even for a projection. Do not examine its values.
    requested = columns + (["s07bq08"] if filename.startswith("Panel/") else [])
    with tools.local_source_only(path):
        labels = tools.get_dataframe(path, columns=requested)
        codes = tools.get_dataframe(path, columns=requested, convert_categoricals=False)
    sizes = len(labels), len(codes)
    assert sizes[0] == sizes[1] > 0
    counts = {}
    for column in columns:
        dictionary = card[column]
        predicted = Counter()
        for code, n in Counter(codes[column].dropna()).items():
            predicted[dictionary.get(code, code)] += n
        actual = Counter(labels[column].dropna())
        if predicted != actual:
            pytest.fail(f"{wave.folder}/{filename}: category counts disagree for {column}")
        counts[column] = actual
    return len(labels), card, counts


def _check_changes(counts, mapping, *, reader_loss, reader_changes, reversible_rows):
    """Only aggregate differences should appear in a failed assertion."""
    paired = audit.paired_lookup(mapping)
    reader = audit.lookup_change(counts, mapping, mapping, decode_input=True)
    crosswalk = audit.lookup_change(counts, mapping, paired, decode_input=False)
    both = audit.lookup_change(counts, mapping, paired, decode_input=True)
    assert reader == (reader_loss, 0, reader_changes)
    assert crosswalk == (reversible_rows, 0, reversible_rows)
    assert both == (0, 0, 0)


def _check_projection(counts, card, mapping, expected, *, unused=(),
                      reader_loss=0, reader_changes=0, reversible_rows=0):
    # Both directions matter. Some unused category entries have no org key.
    if set(filter(audit.review_signal, card.values())) != set(expected) | set(unused):
        pytest.fail("Unexpected review spellings in the category dictionary")
    if set(filter(audit.review_signal, counts)) != set(expected):
        pytest.fail("Observed review spellings differ from the expected occupied keys")
    assert all(counts[k] > 0 and mapping.get(k) == v for k, v in expected.items())
    assert all(k not in mapping and k not in counts for k in unused)
    assert sum(n for k, n in counts.items() if audit.reverse_once(k) != k) == reversible_rows
    _check_changes(counts, mapping, reader_loss=reader_loss, reader_changes=reader_changes,
                   reversible_rows=reversible_rows)


@requires_s3
@pytest.mark.parametrize("name,year,rows,null_j,null_u,unmapped_units", [
    ("Benin", "2018-19", 187672, 0, 0, 0),
    ("Benin", "2021-22", 1333313, 0, 1129107, 10296),
    ("Senegal", "2018-19", 214528, 0, 155, 0),
    ("Senegal", "2021-22", 219771, 53, 53, 0),
    ("Togo", "2021-22", 110686, 0, 0, 19575),
])
def test_held_s07b_lookup_projection(name, year, rows, null_j, null_u, unmapped_units):
    country = Country(name)
    filename = SOURCES[name, year]
    idx = _bindings(country, year)[filename]["idxvars"]
    total, card, counts = _read_projection(country[year], filename, ["s07bq01", "s07bq03b"])
    products = counts["s07bq01"]
    product_map = idx["j"][1]
    assert total == rows
    assert total - products.total() == null_j
    assert all(k in product_map for k in products)
    if year == "2021-22":
        _check_projection(products, card["s07bq01"], product_map, {})
    elif name == "Benin":
        _check_projection(products, card["s07bq01"], product_map, FOOD[name],
                          unused=["Bl\xc3\xa9"], reader_loss=15541,
                          reader_changes=14480, reversible_rows=58881)
        assert products[LIGATURE] == 1579
    else:
        _check_projection(products, card["s07bq01"], product_map, FOOD[name],
                          unused=["Noix de karit\xc3\xa9"], reader_loss=63420,
                          reader_changes=18253, reversible_rows=63420)
        historical = {k for k in products if audit.historical_signature(k)}
        assert len(historical) == 51
        assert sum(products[k] for k in historical) == 63989
        assert products[MIXED] == 569 and products[LIGATURE] == 2503
        assert sum(products[k] for k in FOOD[name]) == 66492

    # Unlike j, the Country u lookup follows the wave transform and format_id.
    # Keep the mapped base distinct from a later sized label.
    transform = idx["u"][1]
    units = Counter()
    for k, n in counts["s07bq03b"].items():
        value = transform.get(k, k) if isinstance(transform, dict) else transform(k)
        units[tools.format_id(value)] += n
    assert total - units.total() == null_u and None not in units
    unit_map = _augment_numeric_code_keys(audit.forward_lookup(country.categorical_mapping["u"]))
    assert sum(n for k, n in units.items() if k not in unit_map) == unmapped_units
    served = ehcvm.served_unit_labels(name, units)
    assert all(v == unit_map.get(k, k) for k, v in zip(units, served, strict=True))
    if (name, year) == ("Senegal", "2018-19"):
        _check_projection(units, card["s07bq03b"], unit_map, SENEGAL_UNITS,
                          reader_loss=41000, reader_changes=38443, reversible_rows=41000)
    else:
        _check_projection(units, card["s07bq03b"], unit_map, {})
    if name == "Togo":
        # The later card labels 114. The 2018 hook does not infer a label for it.
        assert card["s07bq03b"][114] == "Caisse"


@requires_s3
def test_held_togo_2018_partial_category_cards():
    country = Country("Togo")
    filename = SOURCES["Togo", "2018"]
    idx = _bindings(country, "2018")[filename]["idxvars"]
    rows, card, counts = _read_projection(
        country["2018"], filename, ["s07bq01", "s07bq03b"])
    items, units = counts["s07bq01"], counts["s07bq03b"]
    assert rows == items.total() == units.total() == 112087
    products, book = idx["j"][1], idx["u"][1]
    assert (len(items), len(card["s07bq01"])) == (138, 136)
    assert all((k in products) == isinstance(k, str) for k in items)
    assert sum(n for k, n in items.items() if k in products) == 112075
    _check_projection(items, card["s07bq01"], products, FOOD["Togo"],
                      reader_loss=15745, reader_changes=15500, reversible_rows=38363)
    assert items[LIGATURE] == 877
    assert (len(units), len(card["s07bq03b"])) == (38, 15)
    assert card["s07bq03b"].items() <= book.items()
    assert len(set(units) & set(card["s07bq03b"].values())) == 13
    assert sum(n for k, n in units.items() if isinstance(k, str)) == 93991
    assert sum(n for k, n in units.items() if k in book) == 16071
    assert {k for k in units if k not in book and not isinstance(k, str)} == {114, 659, 660, 662}


@requires_s3
def test_held_burkina_four_passages_after_cp1252_repair():
    country = Country("Burkina_Faso")
    bindings = _bindings(country, "2014")
    observed = Counter()
    targets = {"Cube (Maggi, Jumbo,…)": "Cube alimentaire",
               "Viandes de bœufs fraîches": "Viande de boeuf",
               "Œufs": "Oeufs", "Feuilles (oseilles, baobab, boulvaka…": "Feuilles"}
    passages = [(171236, 171236), (166913, 159969), (164366, 156135), (168463, 158593)]
    for passage, (rows, hits) in enumerate(passages, start=1):
        filename = f"emc2014_p{passage}_conso7jours_16032015.dta"
        source, lookup = bindings[filename]["idxvars"]["j"]
        assert source == ["product"]
        assert targets.items() <= lookup.items()
        total, card, counts = _read_projection(country["2014"], filename, source)
        assert total == counts["product"].total() == rows
        assert sum(n for k, n in counts["product"].items() if k in lookup) == hits
        assert not any(map(audit.review_signal, card["product"].values()))
        assert not any(map(audit.review_signal, counts["product"]))
        observed.update(counts["product"])
    assert [observed[k] for k in targets] == [39173, 6937, 3617, 35282]


@requires_s3
@pytest.mark.parametrize("year,filename,rows,entities", [
    ("2018-19", "s07b_me_bfa2018.dta", 136888, 0),
    ("2021-22", "Panel/s07b_me_bfa2021.dta", 584087, 6454),
    ("2021-22", "Cross_Section/s07b_me_bfa2021.dta", 1298856, 14352),
])
def test_held_burkina_product_bindings(year, filename, rows, entities):
    country = Country("Burkina_Faso")
    columns, mapping = _bindings(country, year)[filename]["idxvars"]["j"]
    assert columns == ["s07bq01"]
    assert mapping == audit.forward_lookup(country.categorical_mapping["harmonize_food"])
    total, card, counts = _read_projection(country[year], filename, columns)
    products = counts["s07bq01"]
    assert total == products.total() == rows
    assert sum(n for k, n in products.items() if isinstance(k, str) and "&nbsp;" in k) == entities
    if year == "2018-19":
        # Exact pairs are frozen separately by test_gh794_burkina_format118_keys.
        damaged = {k: v for k, v in mapping.items() if audit.reverse_once(k) != k}
        assert len(damaged) == 45
        _check_projection(products, card["s07bq01"], mapping, damaged,
                          reader_loss=10479, reader_changes=4149, reversible_rows=48634)
        assert sum(n for k, n in products.items() if audit.historical_signature(k)) == 47240
        assert products["Viande de b\xc5\x93uf"] == 1394
        assert all((k in mapping) == isinstance(k, str) for k in products)
        assert any(not isinstance(k, str) for k in products)
    else:
        _check_projection(products, card["s07bq01"], mapping, {
            "Canne à&nbsp; sucre": "Canne à sucre",
            "Chocolat à&nbsp; croquer, pâte à&nbsp; tartiner": "Chocolat à croquer, pâte à tartiner",
        })
        assert all(k in mapping for k in products)


# Current-output screens. Counts here are acquisition rows or quote slots,
# never raw S07B records. A zero is specific to the tested signatures.
def _screen_country(name, expected, *, prices=False):
    country = Country(name)
    load = country.community_prices if prices else country.food_acquired
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        frame = load(waves=list(expected))
    # Avoid exposing warning payloads. Build-time warnings can be absent
    # on cache hits. Other survey warnings (e.g. quantity) are out of scope.
    warning_names = {w.category.__name__ for w in caught}
    assert warning_names.isdisjoint({
        "CategoricalKeyMismatchWarning", "LabelPassThroughWarning",
        "LabelAmbiguousWarning", "DegradedCacheWarning", "SampleUnavailableWarning",
    })
    if "UnicodeWarning" in warning_names:
        assert name == "Burkina_Faso"
    if "StatedLabelOverruledWarning" in warning_names:
        assert name == "Benin"
    assert frame.attrs["country"] == name
    assert {"population", "derivations", "sampling"} <= frame.attrs.keys()
    if not frame.index.is_unique:
        pytest.fail(f"{name}: duplicate served keys")
    years = set(frame.index.get_level_values("t"))
    assert years == set(expected)
    for year, sizes in expected.items():
        wave = frame.xs(year, level="t")
        j, u = (wave.index.get_level_values(x) for x in ("j", "u"))
        observed = len(wave), j.nunique(), u.nunique()
        assert observed == sizes
        assert not j.hasnans and not u.hasnans
        if prices:
            assert not wave["Description"].isna().any()
        else:
            assert "recall" in wave.attrs
            assert set(wave.index.get_level_values("s")) == {"inkind", "produced", "purchased"}
        flagged = audit.flagged_rows(wave, prices=prices)
        assert flagged == 0
    return frame


@requires_s3
@pytest.mark.parametrize("name,expected", [
    ("Benin", {"2018-19": (188349, 132, 216), "2021-22": (204957, 157, 172)}),
    ("Senegal", {"2018-19": (215660, 139, 135), "2021-22": (220855, 172, 124)}),
    ("Togo", {"2021-22": (111648, 151, 82)}),
])
def test_held_current_food_screen(name, expected):
    _screen_country(name, expected)


def _burkina_groups(values):
    # Include both OE and the ligature, so an extra category cannot hide
    # behind a successful exact Oeufs match.
    pattern = re.compile(r"viande.*uf|cube|feuill|\bb?(?:oe|œ)uf", re.I)
    return {k for k in values.unique() if pattern.search(k)}


@requires_s3
def test_held_burkina_current_food_and_price_screens():
    food = _screen_country("Burkina_Faso", {
        "2014": (672718, 63, 24), "2018-19": (138429, 130, 77), "2021-22": (221481, 153, 84),
    })
    common = {"Feuilles d'oseille", "Feuilles de baobab", "Feuilles de haricot",
              "Oeufs", "Viande de boeuf"}
    j = food.xs("2014", level="t").index.get_level_values("j")
    expected = {"Cube alimentaire": 39065, "Feuilles": 36995, "Viande de boeuf": 6906, "Oeufs": 3599}
    assert _burkina_groups(j) == expected.keys()
    assert all((j == label).sum() == rows for label, rows in expected.items())
    for year, beef in [("2018-19", 1399), ("2021-22", 2081)]:
        j = food.xs(year, level="t").index.get_level_values("j")
        assert _burkina_groups(j) == common | {"Autres feuilles", "Cube alimentaire", "Feuilles locales"}
        assert (j == "Viande de boeuf").sum() == beef
    prices = _screen_country("Burkina_Faso", {"2018-19": (138534, 92, 88)}, prices=True)
    assert prices["Description"].nunique() == 99
    assert _burkina_groups(prices["Description"]) == common
    assert _burkina_groups(prices.index.get_level_values("j")) == common
    slots = prices["SourceRow"].value_counts()
    if slots.sum() != len(prices) or not slots.eq(2).all():
        pytest.fail("Expected two price slots per identified source row")

    # On these fixed slots, identify the spelling by product code, not
    # by inverting Preferred. Only the household-present branch is in scope
    # for the hypothetical controls. Preserve the S05 fallback unchanged.
    country = Country("Burkina_Faso")
    wave = country["2018-19"]
    source = wave.file_path / "Data" / "s07b_me_bfa2018.dta"
    card = tools.get_dataframe(source, categories_only=True)
    labels = wave.formatting_functions["_price_labels"](card, "s07bq01")
    raw = prices["SourceProductCode"].map(labels)
    fallback_rows = raw.isna().sum()
    assert fallback_rows == 6566
    # _price_base uses the named resolver. Its index passes through
    # format_id, unlike the Wave dictionary made with set_index directly.
    mapping = tools._get_packaged_categorical_mapping(
        tablename="harmonize_food", idxvars="Original Label",
        dirs=[str(wave.file_path / "_"), str(country.file_path / "_")],
        **{"Preferred Label": "Preferred Label"},
    )
    literal = audit.forward_lookup(country.categorical_mapping["harmonize_food"])
    assert literal.keys() - mapping.keys() == {"11.0", "15.0"}
    assert mapping.keys() - literal.keys() == {"11", "15"}
    assert list(mapping.items()) == [(tools.format_id(k), v) for k, v in literal.items()]
    current = raw.fillna(prices["Description"]).map(lambda k: mapping.get(k, k).strip())
    if not current.eq(prices.index.get_level_values("j")).all():
        pytest.fail("Burkina price products disagree with the household/fallback lookup")
    counts = Counter(raw.dropna())
    assert counts.total() == 131968 and all(k in mapping for k in counts)
    _check_changes(counts, mapping, reader_loss=5882, reader_changes=3052, reversible_rows=44004)
