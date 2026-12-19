"""Mali's complete EHCVM item cards on an invented pre-finalize cache (GH #1710)."""
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import warnings

import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

import lsms_library
from lsms_library import Country, Feature, catalog, paths
from lsms_library.country import (
    AssetLabelCollisionWarning,
    LabelPassThroughError,
    LabelPassThroughWarning,
    Wave,
    _categorical_key_column,
)
from lsms_library.local_tools import to_parquet


W18, W21 = "2018-19", "2021-22"
OLD_WAVES = ("2014-15", "2017-18")
KEY = ["t", "i", "j"]
SERVED_KEY = ["i", "t", "j"]
PAYLOAD = ["Quantity", "Age", "Value", "Purchase Price"]
UNMATCHED = "Uncurated fixture asset"

# Native display label, decided Preferred label, exact historical coarse target.
# The two complete questionnaire cards are independently pinned by their
# metadata digests, not inferred from the live country mapping.
CARD_2018 = (
    ('Salon  (Fauteuils et table basse)', 'Living Room Set (Armchairs and Coffee Table)', 'Furniture'),
    ('Table \xe0 manger  (table + chaises)', 'Dining Table and Chairs', 'Furniture'),
    ('Lit', 'Bed', 'Bed'),
    ('Matelas simple', 'Simple Mattress', 'Mattress'),
    ('Armoires et autres meubles', 'Cupboards and Other Furniture', 'Furniture'),
    ('Tapis', 'Carpet', 'Carpet'),
    ('Fer \xe0 repasser \xe9lectrique', 'Electric Iron', 'Iron'),
    ('Fer \xe0 repasser \xe0 charbon', 'Charcoal Iron', 'Iron'),
    ('Cuisini\xe8re \xe0 gaz ou \xe9lectrique', 'Gas or Electric Cooker', 'Cooker'),
    ('Bonbonne de gaz', 'Gas Cylinder', 'Gas Cylinder'),
    ('R\xe9chaud (plaque) \xe0 gaz ou \xe9lectrique', 'Gas or Electric Hotplate', 'Cooker'),
    ('Four \xe0 micro-onde ou \xe9lectrique', 'Microwave or Electric Oven', 'Cooker'),
    ('Foyers am\xe9lior\xe9s', 'Improved Stove', 'Cooker'),
    ('Robot de cuisine \xe9lectrique (Moulinex)', 'Electric Food Processor (Moulinex)', 'Appliances'),
    ('Mixeur/Presse-fruits non \xe9lectrique', 'Manual Mixer / Juicer', 'Appliances'),
    ('R\xe9frig\xe9rateur', 'Refrigerator', 'Refrigerator'),
    ('Cong\xe9lateur', 'Freezer', 'Freezer'),
    ('Ventilateur sur pied', 'Pedestal Fan', 'Fan'),
    ('Radio simple/Radiocassette', 'Basic Radio / Radio Cassette', 'Radio'),
    ('Appareil TV', 'TV', 'TV'),
    ('Magn\xe9toscope/CD/DVD', 'Video Recorder / CD / DVD', 'DVD/CD Player'),
    ('Antenne parabolique / d\xe9codeur', 'Parabolic Antenna / Decoder', 'Satellite Dish'),
    ('Lave-linge, s\xe8che linge', 'Washing Machine / Clothes Dryer', 'Washing Machine'),
    ('Aspirateur', 'Vacuum Cleaner', 'Appliances'),
    ('Climatiseurs/splits', 'Air Conditioner / Split System', 'Air Conditioner'),
    ('Tondeuse \xe0 gazon et autre article de jardinage', 'Lawn Mower and Other Gardening Equipment', 'Other'),
    ('Groupe \xe9lectrog\xe8ne', 'Generator', 'Generator'),
    ('Voiture personnelle', 'Personal Car', 'Car'),
    ('Cyclomoteur/V\xe9lomoteur, motocyclette', 'Moped / Motorized Bicycle / Motorcycle', 'Motorcycle'),
    ('Bicyclette', 'Bicycle', 'Bicycle'),
    ('Appareil photo', 'Still Camera', 'Camera'),
    ('Camescope', 'Camcorder', 'Camera'),
    ('Cha\xeene Hi Fi', 'Hi-Fi System', 'DVD/CD Player'),
    ('T\xe9l\xe9phone fixe', 'Phone (Landline)', 'Phone (Landline)'),
    ('T\xe9l\xe9phone portable', 'Phone (Mobile)', 'Phone (Mobile)'),
    ('Tablette', 'Tablet', 'Computer'),
    ('Ordinateur', 'Computer', 'Computer'),
    ('Imprimante/Fax', 'Printer / Fax', 'Electronics'),
    ('Cam\xe9ra Vid\xe9o', 'Video Camera', 'Camera'),
    ('Pirogue et hors-bord (bateaux de plaisance)', 'Canoe and Outboard Boat (Recreational)', 'Boat'),
    ('Fusils de chasse', 'Hunting Guns', 'Other'),
    ('Guitare', 'Guitar', 'Musical Instrument'),
    ('Piano et autre appareil de musique', 'Piano and Other Musical Equipment', 'Musical Instrument'),
    ('Immeuble/Maison', 'Building / House', 'House'),
    ('Terrain non b\xe2ti', 'Land Without Buildings', 'Land'),
)
CARD_2021_OVERRIDES = {
    25: ('Climatiseurs/Splits amovibles', 'Portable Air Conditioner / Split System', 'Air Conditioner'),
    30: ('Bicyclette, v\xe9lo de course', 'Bicycle / Racing Bicycle', 'Bicycle'),
}
CARD_DIGESTS = {
    W18: "9d7f376b84597c00e2ec65b0eee3c77071a6fe588acd73a93f15123173065a70",
    W21: "f867720d6bfde07fec74a295d5f50c31134d215da4d076470088588d4214f136",
}
CARDS = {
    W18: CARD_2018,
    W21: tuple(CARD_2021_OVERRIDES.get(code, item)
               for code, item in enumerate(CARD_2018, 1)),
}
LABELS = {wave: {native: (fine, coarse) for native, fine, coarse in card}
          for wave, card in CARDS.items()}


def test_effective_country_map_keeps_every_item_in_both_cards_and_old_targets():
    country = Country("Mali")
    effective = country.categorical_mapping["harmonize_assets"]
    assert _categorical_key_column(effective) == "Original Label"
    expected = {native: (fine, coarse) for card in CARDS.values()
                for native, fine, coarse in card}
    assert len(expected) == len({fine for fine, _ in expected.values()}) == 47
    actual = effective.set_index("Original Label")[["Preferred Label", "Aggregate Label"]]
    assert actual.index.is_unique
    # Packaged global rows may remain as defaults for other input labels. Only
    # exactly the two Mali cards are given explicit coarse targets in this map.
    coarse_is_present = actual["Aggregate Label"].fillna("").astype(str).str.strip().ne("")
    assert set(actual.index[coarse_is_present]) == set(expected)
    assert actual.loc[list(expected)].apply(tuple, axis=1).to_dict() == expected

    for wave, card in CARDS.items():
        binding = {code: triple[0] for code, triple in enumerate(card, 1)}
        assert len(set(binding.values())) == 45
        assert sha256(json.dumps(binding, sort_keys=True).encode()).hexdigest() == CARD_DIGESTS[wave]
        assert actual.loc[list(binding.values()), "Preferred Label"].nunique() == 45

    assert [code for code, (older, newer) in enumerate(zip(*CARDS.values()), 1)
            if older[0] != newer[0]] == [25, 30]
    for code in (25, 30):
        older, newer = CARD_2018[code - 1], CARD_2021_OVERRIDES[code]
        assert older[1] != newer[1] and older[2] == newer[2]


@pytest.fixture
def asset_cache(tmp_path, monkeypatch):
    """Write a normal hash/manifest-stamped L2 cache, with no native or Sample read."""
    countries = Path(lsms_library.__file__).parent / "countries"
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(countries))
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_LABELS_STRICT", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    caches = (paths.countries_root, paths.data_root, catalog._country_dirs,
              catalog._all_features)
    for clearable in caches:
        clearable.cache_clear()

    def forbidden(*args, **kwargs):
        pytest.fail("A pre-finalize asset cache read must not use a producer or Sample")

    monkeypatch.setattr(Wave, "grab_data", forbidden)
    monkeypatch.setattr(Country, "_join_v_from_sample", forbidden)
    country = Country("Mali")
    path = tmp_path / "Mali" / "var" / "assets.parquet"
    path.parent.mkdir(parents=True)

    def stock_state():
        return sha256(path.read_bytes()).hexdigest(), path.stat().st_mtime_ns

    def seed(*, unmatched=False):
        # Two invented IDs already in their served coordinates. This exercises
        # preserving i, not the native panel walk or identity by numeric overlap.
        rows = [(wave, household, native, n + 1, n + 9, n * 11 + 5, n * 31 + 3)
                for wave, household in ((W21, "EHCVM21_1230045"), (W18, "1230045"))
                for n, (native, _, _) in enumerate(CARDS[wave])]
        # Codes with different fine names but a same coarse camera bucket
        # exercise additive Value mixed zero/missing and wholly missing groups.
        camera = "Appareil photo"
        rows += [(W18, "0000001", camera, 0, None, 0, None),
                 (W18, "0000001", "Camescope", 1, 8, None, 7),
                 (W18, "0000002", camera, 2, 8, None, 100),
                 (W18, "0000002", "Camescope", None, None, None, 2),
                 (W18, "0000003", camera, None, None, None, None)]
        if unmatched:
            rows.append((W21, "EHCVM21_1230045", UNMATCHED, 9, 8, 7, 6))
        decoded = pd.DataFrame(rows, columns=KEY + PAYLOAD).set_index(KEY).astype("Float64")
        decoded.attrs["id_converted"] = True
        to_parquet(decoded, path, absolute_path=True,
                   cache_hash=country._table_cache_hash("assets", country.waves),
                   cache_waves=country.waves)
        return decoded.dropna(how="all"), stock_state()

    yield country, seed, stock_state
    for clearable in caches:
        clearable.cache_clear()


@pytest.mark.parametrize("currency", [None, "index", "column"])
def test_country_and_feature_use_full_item_grain_and_opt_in_value_only(asset_cache, currency):
    country, seed, stock_state = asset_cache
    decoded, before = seed()
    feature = Feature("assets")
    with warnings.catch_warnings():
        warnings.simplefilter("error", AssetLabelCollisionWarning)
        preferred = country.assets(currency=currency)
        aggregate = country.assets(labels="Aggregate", currency=currency)
        assert_frame_equal(country.assets(labels="Preferred Label", currency=currency), preferred)
        assert_frame_equal(country.assets(labels={"j": "Aggregate Label"}, currency=currency),
                           aggregate)
        preferred_feature = feature(["Mali"], currency=currency).xs("Mali", level="country")
        aggregate_feature = feature(["Mali"], labels={"j": "Aggregate"}, currency=currency).xs(
            "Mali", level="country")
        for wave in CARDS:
            one_wave = country.assets(waves=[wave], currency=currency)
            assert_frame_equal(one_wave, preferred[preferred.index.get_level_values("t") == wave])

    expected_positions = []
    expected_buckets = defaultdict(list)
    for (wave, household, native), value in decoded["Value"].items():
        fine, coarse = LABELS[wave][native]
        expected_positions.append((wave, household, fine))
        operands = expected_buckets[wave, household, coarse]
        if pd.notna(value):
            operands.append(value)

    assert preferred.index.is_unique and aggregate.index.is_unique
    assert list(preferred) == PAYLOAD + (["currency"] if currency == "column" else [])
    assert list(zip(*(preferred.index.get_level_values(k) for k in KEY))) == expected_positions
    assert_frame_equal(preferred[PAYLOAD].reset_index(drop=True),
                       decoded[PAYLOAD].reset_index(drop=True), check_exact=True, check_dtype=False)
    assert list(aggregate) == ["Value"] + (["currency"] if currency == "column" else [])
    values = aggregate["Value"]
    assert preferred.index.names == SERVED_KEY + (["currency"] if currency == "index" else [])
    assert values.index.names == preferred.index.names
    if currency == "index":
        assert set(values.index.get_level_values("currency")) == {"XOF"}
        values = values.droplevel("currency")
    if currency == "column":
        assert set(aggregate["currency"]) == {"XOF"}
    values = values.reorder_levels(KEY)
    assert set(values.index) == set(expected_buckets)
    for key, operands in expected_buckets.items():
        if operands:
            assert values[key] == sum(operands)
        else:
            assert pd.isna(values[key])
    assert values[W18, "0000001", "Camera"] == 0
    assert pd.isna(values[W18, "0000002", "Camera"])
    assert values.sum() == decoded["Value"].sum()
    assert "labels_unmatched" not in aggregate.attrs

    assert_frame_equal(preferred_feature.reorder_levels(preferred.index.names), preferred)
    assert_frame_equal(aggregate_feature.reorder_levels(aggregate.index.names), aggregate)
    assert stock_state() == before


def test_unmatched_label_keeps_invented_value_and_discloses_it(asset_cache, monkeypatch):
    country, seed, stock_state = asset_cache
    _, before = seed(unmatched=True)
    key = "EHCVM21_1230045", W21, UNMATCHED
    assert country.assets(currency=None).loc[key, "Value"] == 7
    with pytest.raises(LabelPassThroughError, match=UNMATCHED):
        country.assets(labels="Aggregate", currency=None)

    monkeypatch.setenv("LSMS_LABELS_STRICT", "0")
    with pytest.warns(LabelPassThroughWarning, match=UNMATCHED):
        aggregate = country.assets(labels="Aggregate", currency=None)
    assert aggregate.loc[key, "Value"] == 7
    assert aggregate.attrs["labels_unmatched"]["examples"] == [UNMATCHED]
    with pytest.warns(LabelPassThroughWarning, match=UNMATCHED):
        combined = Feature("assets")(["Mali"], labels="Aggregate", currency=None)
    assert combined.attrs["labels_unmatched"]["Mali"]["examples"] == [UNMATCHED]
    assert stock_state() == before


def test_no_old_eaci_assets_declaration_or_cache_reinterpretation(asset_cache):
    country, seed, stock_state = asset_cache
    _, before = seed()
    for wave in OLD_WAVES:
        assert wave in country.waves and "assets" not in country[wave].resources
        assert country.assets(waves=[wave], currency=None).empty
        aggregate = country.assets(waves=[wave], labels="Aggregate", currency=None)
        assert aggregate.empty and list(aggregate.columns) == ["Value"]
        assert aggregate.index.names == SERVED_KEY
    for wave, expected in ((W18, "123045"), (W21, "EHCVM21_123045")):
        resource = country[wave]
        source = resource.column_mapping("assets", resource.resources["assets"])
        sources = [entry for name, entry in source.items() if name.endswith(".dta")]
        assert len(sources) == 1
        axes = sources[0]["idxvars"]
        assert axes["j"][0] == "s12q01"
        assert axes["i"][0] == ["grappe", "menage"]
        assert axes["i"][1](pd.Series([123, 45])) == expected
    assert stock_state() == before
