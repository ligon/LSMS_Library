"""Burkina's installed label table and real warm Country/Feature asset reads."""
from collections import defaultdict
from hashlib import sha256
from pathlib import Path
import warnings

import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

import lsms_library
from lsms_library import Country, Feature, catalog, paths
from lsms_library.country import (AssetLabelCollisionWarning, LabelPassThroughError,
                                  LabelPassThroughWarning, Wave)
from lsms_library.local_tools import to_parquet


COUNTRY = "Burkina_Faso"
EMC, W1, W2 = "2014", "2018-19", "2021-22"
KEY = ["t", "i", "j"]
PAYLOAD = ["Quantity", "Age", "Value", "Purchase Price"]
EMC_CODES = [str(code) for code in range(201, 227)]
BOAT = "Pirogue et hors-bord (bateaux de plaisance)"
AC = {
    W1: ("Climatiseurs/splits", "Air Conditioner / Split System", "Air Conditioner"),
    W2: ("Climatiseurs/Splits amovibles", "Portable Air Conditioner / Split System",
         "Air Conditioner"),
}
ITEMS = [
    ("Tablette", "Tablet", "Computer"),
    ("Ordinateur", "Computer", "Computer"),
    ("Salon  (Fauteuils et table basse)", "Living Room Set (Armchairs and Coffee Table)",
     "Furniture"),
    ("Table \u00e0 manger  (table + chaises)", "Dining Table and Chairs", "Furniture"),
    ("Armoires et autres meubles", "Cupboards and Other Furniture", "Furniture"),
    ("Cuisini\u00e8re \u00e0 gaz ou \u00e9lectrique", "Gas or Electric Cooker", "Cooker"),
    ("R\u00e9chaud (plaque) \u00e0 gaz ou \u00e9lectrique", "Gas or Electric Hotplate", "Cooker"),
    ("Four \u00e0 micro-onde ou \u00e9lectrique", "Microwave or Electric Oven", "Cooker"),
    ("Foyers am\u00e9lior\u00e9s", "Improved Stove", "Cooker"),
]
WITNESSES = {EMC: {code: (code, code) for code in EMC_CODES}}
for wave in (W1, W2):
    WITNESSES[wave] = {raw: (preferred, coarse) for raw, preferred, coarse in
                       [*ITEMS, AC[wave], (BOAT, BOAT, BOAT)]}


def invented_assets():
    # Deliberately non-monotone order, including a seven-digit household.
    rows = [(wave, "0910070", raw, n + 1, n + 7, n * 13 + 5, n * 19 + 3)
            for wave, items in reversed(WITNESSES.items()) for n, raw in enumerate(items)]
    rows += [(W2, "zero", "Tablette", None, 7, 0, 100),
             (W2, "zero", "Ordinateur", 1, None, None, 20),
             (W2, "missing", "Tablette", 2, None, None, None),
             (W2, "missing", "Ordinateur", None, 8, None, None),
             (W1, "0910072", "Tablette", 3, 1, 12, 9)]
    raw = pd.DataFrame(rows, columns=KEY + PAYLOAD).set_index(KEY).astype("Float64")
    raw.attrs["id_converted"] = True
    return raw


def seed_cache(country, frame, coverage):
    path = paths.data_root(COUNTRY) / "var" / "assets.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    block = frame[frame.index.get_level_values("t").isin(coverage)].copy()
    to_parquet(block, path, absolute_path=True,
               cache_hash=country._table_cache_hash("assets", list(coverage)),
               cache_waves=list(coverage))
    return path


@pytest.fixture
def installed(tmp_path, monkeypatch):
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT",
                       str(Path(lsms_library.__file__).parent / "countries"))
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    for option in ("LSMS_GRAIN_STRICT", "LSMS_NO_CACHE", "LSMS_LABELS_STRICT"):
        monkeypatch.delenv(option, raising=False)
    caches = (paths.countries_root, paths.data_root, catalog._country_dirs, catalog._all_features)
    for cache in caches:
        cache.cache_clear()

    def forbidden(*args, **kwargs):
        pytest.fail("The invented warm asset cache must not read any other table or build")

    monkeypatch.setattr(Wave, "grab_data", forbidden)
    monkeypatch.setattr(Country, "_join_v_from_sample", forbidden)
    yield Country(COUNTRY), invented_assets()
    for cache in caches:
        cache.cache_clear()


@pytest.mark.parametrize("coverage,requested", [
    ((EMC, W1, W2), (EMC, W1, W2)),
    ((EMC, W1, W2), (W2,)),
    ((W2,), (W2,)),
    ((EMC,), (EMC,)),
])
@pytest.mark.parametrize("currency", [None, "index", "column"])
def test_burkina_warm_preferred_preserves_items_and_aggregate_is_value_only(
        installed, coverage, requested, currency):
    country, raw = installed
    path = seed_cache(country, raw, coverage)
    initial = sha256(path.read_bytes()).digest()
    expected = raw[raw.index.get_level_values("t").isin(requested)]
    feature = Feature("assets")
    options = {"waves": list(requested), "currency": currency}

    with warnings.catch_warnings():
        warnings.simplefilter("error", AssetLabelCollisionWarning)
        preferred = country.assets(**options)
        with pytest.warns(LabelPassThroughWarning, match="leaves .* UNRENAMED"):
            aggregate = country.assets(labels="Aggregate", **options)
        pooled = feature([COUNTRY], **options).xs(COUNTRY, level="country")
        with pytest.warns(LabelPassThroughWarning, match="leaves .* UNRENAMED"):
            coarse = feature([COUNTRY], labels={"j": "Aggregate"}, **options).xs(
                COUNTRY, level="country")

    assert preferred.index.is_unique and aggregate.index.is_unique
    assert sha256(path.read_bytes()).digest() == initial
    names, values = [], defaultdict(list)
    unmatched = []
    for (wave, household, item), value in expected["Value"].items():
        name, bucket = WITNESSES[wave][item]
        names.append((wave, household, name))
        operands = values[(wave, household, bucket)]
        if pd.notna(value):
            operands.append(value)
        if wave == EMC or item == BOAT:
            unmatched.append(item)

    assert list(zip(*(preferred.index.get_level_values(k) for k in KEY))) == names
    assert_frame_equal(preferred[PAYLOAD].reset_index(drop=True),
                       expected[PAYLOAD].reset_index(drop=True), check_exact=True)
    assert_frame_equal(pooled.reorder_levels(preferred.index.names), preferred)
    assert_frame_equal(coarse.reorder_levels(aggregate.index.names), aggregate)
    assert "labels_unmatched" not in preferred.attrs
    report = aggregate.attrs["labels_unmatched"]
    assert report["n_unmatched"] == len(set(unmatched))
    assert report["rows"] == len(unmatched)
    assert report["examples"] == sorted(set(unmatched))[:10]
    assert coarse.attrs["labels_unmatched"] == {COUNTRY: report}

    assert list(aggregate) == ["Value"] + (["currency"] if currency == "column" else [])
    for output in (preferred, aggregate):
        if currency == "index":
            assert set(output.index.get_level_values("currency")) == {"XOF"}
        elif currency == "column":
            assert set(output["currency"]) == {"XOF"}
    sale = aggregate["Value"]
    if currency == "index":
        sale = sale.droplevel("currency")
    sale = sale.reorder_levels(KEY)
    assert set(sale.index) == set(values)
    for key, operands in values.items():
        if operands:
            assert sale[key] == sum(operands)
        else:
            assert pd.isna(sale[key])


def test_burkina_strict_aggregate_rejects_unmapped_emc_but_default_keeps_codes(
        installed, monkeypatch):
    country, raw = installed
    seed_cache(country, raw, (EMC,))
    monkeypatch.setenv("LSMS_LABELS_STRICT", "1")
    out = country.assets(waves=[EMC])
    assert list(out.index.get_level_values("j")) == EMC_CODES
    with pytest.raises(LabelPassThroughError, match="leaves 26 of 26 'j' values UNRENAMED"):
        country.assets(labels="Aggregate", waves=[EMC])
