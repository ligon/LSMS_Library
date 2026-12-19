"""Niger's real map on invented pre-finalize asset rows (GH #1710)."""
from collections import defaultdict
from pathlib import Path
import warnings

import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

import lsms_library
from lsms_library import Country, Feature, catalog, paths
from lsms_library.country import AssetLabelCollisionWarning, Wave


W1, W2, W3, W4 = "2011-12", "2014-15", "2018-19", "2021-22"
KEY = ["t", "i", "j"]
PAYLOAD = ["Quantity", "Age", "Value", "Purchase Price"]

# Independent named witnesses from the registered cards (ledger #1710 sec. 3).
# Together these exercise same-wave distinctions, cross-wave alias and scope
# decisions, and the old label targets without deriving expected from the map.
WITNESSES = {
    W1: [
        ("Armchair", "Armchair", "Furniture"),
        ("Dining table and chairs", "Dining Table and Chairs", "Furniture"),
        ("Living room set", "Living Room Set", "Furniture"),
        ("Bed and mattress", "Bed and Mattress", "Bed"),
        ("Simple bed", "Simple Bed", "Bed"),
        ("Gas stove", "Gas Hotplate", "Gas Cooker"),
        ("Gas Cooker", "Gas Cooker", "Gas Cooker"),
        ("Refrigerator/freezer", "Refrigerator / Freezer", "Refrigerator"),
        ("Air conditioner", "Air Conditioner", "Air Conditioner"),
        ("166", "Unlabelled Asset (2011-12 Code 166)", "Other"),
    ],
    W2: [
        ("Fauteuil", "Armchair", "Furniture"),
        ("Table", "Table", "Furniture"),
        ("Table \u00e0 manger complet (table + chaises)", "Dining Table and Chairs", "Furniture"),
        ("Lit + Matelas", "Bed and Mattress", "Bed"),
        ("Lit simple", "Simple Bed", "Bed"),
        ("R\u00e9chaud \u00e0 gaz", "Gas Hotplate", "Gas Cooker"),
        ("Cuisini\u00e8re \u00e0 gaz", "Gas Cooker", "Gas Cooker"),
        ("R\u00e9frig\u00e9rateur/Cong\u00e9lateur", "Refrigerator / Freezer", "Refrigerator"),
        ("Bicyclette", "Bicycle", "Bicycle"),
    ],
    W3: [
        ("Salon  (Fauteuils et table basse)", "Living Room Set (Armchairs and Coffee Table)",
         "Furniture"),
        ("Table \u00e0 manger  (table + chaises)", "Dining Table and Chairs", "Furniture"),
        ("Armoires et autres meubles", "Cupboards and Other Furniture", "Furniture"),
        ("Climatiseurs/splits", "Air Conditioner / Split System", "Air Conditioner"),
        ("R\u00e9frig\u00e9rateur", "Refrigerator", "Refrigerator"),
        ("Cong\u00e9lateur", "Freezer", "Freezer"),
        ("Ventilateur sur pied", "Pedestal Fan", "Fan"),
    ],
    W4: [
        ("Appareil photo", "Still Camera", "Camera"),
        ("Camescope", "Camcorder", "Camera"),
        ("Cam\u00e9ra Vid\u00e9o", "Video Camera", "Camera"),
        ("Tablette", "Tablet", "Computer"),
        ("Ordinateur", "Computer", "Computer"),
        ("Cuisini\u00e8re \u00e0 gaz ou \u00e9lectrique", "Gas or Electric Cooker", "Cooker"),
        ("R\u00e9chaud (plaque) \u00e0 gaz ou \u00e9lectrique", "Gas or Electric Hotplate", "Cooker"),
        ("Four \u00e0 micro-onde ou \u00e9lectrique", "Microwave or Electric Oven", "Cooker"),
        ("Foyers am\u00e9lior\u00e9s", "Improved Stove", "Cooker"),
        ("Climatiseurs/Splits amovibles", "Portable Air Conditioner / Split System",
         "Air Conditioner"),
    ],
}


@pytest.fixture
def decoded_assets(tmp_path, monkeypatch):
    """Supply only the pre-label cache response, never a native/panel read."""
    countries = Path(lsms_library.__file__).parent / "countries"
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(countries))
    monkeypatch.setenv("LSMS_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    monkeypatch.setenv("LSMS_LABELS_STRICT", "1")
    monkeypatch.delenv("LSMS_NO_CACHE", raising=False)
    caches = (paths.countries_root, paths.data_root, catalog._country_dirs,
              catalog._all_features)
    for cache in caches:
        cache.cache_clear()

    # Non-monotone key order, different values for every payload field,
    # and an invented 2014 parent/split-off pair with the same item code.
    source = [
        (wave, "example", raw, n + 1, n + 9, n * 11 + 5, n * 31 + 3)
        for wave, witnesses in reversed(WITNESSES.items())
        for n, (raw, _, _) in enumerate(witnesses)
    ]
    source.extend([
        (W1, "zero", "Armchair", 0, None, 0, None),
        (W1, "zero", "Dining table and chairs", 1, 8, None, 7),
        (W1, "unknown-value", "Armchair", 2, 8, None, 100),
        (W1, "unknown-value", "Dining table and chairs", None, None, None, 2),
        (W1, "hollow", "Armchair", None, None, None, None),
        (W2, "9910070", "Fauteuil", 1, 9, 11, 13),
        (W2, "9910072", "Fauteuil", 2, 7, 17, 19),
    ])
    decoded = pd.DataFrame(source, columns=KEY + PAYLOAD).set_index(KEY)
    decoded.attrs["id_converted"] = True

    def synthetic_read(self, method, path, waves):
        assert self.name == "Niger" and method == "assets" and path.is_relative_to(tmp_path)
        return self._restrict_to_waves(decoded.copy(deep=True), waves), None, None

    def forbidden_build(*args, **kwargs):
        pytest.fail("The invented cache response must not lead to a wave build")

    monkeypatch.setattr(Country, "_read_l2_country_cache", synthetic_read)
    monkeypatch.setattr(Wave, "grab_data", forbidden_build)
    yield decoded.dropna(how="all")
    for cache in caches:
        cache.cache_clear()


@pytest.mark.parametrize("currency", [None, "index", "column"])
def test_country_and_feature_use_niger_item_identity_and_old_value_buckets(
        decoded_assets, currency):
    by_wave = {w: {raw: (preferred, coarse) for raw, preferred, coarse in rows}
               for w, rows in WITNESSES.items()}
    country = Country("Niger")
    with warnings.catch_warnings():
        warnings.simplefilter("error", AssetLabelCollisionWarning)
        preferred = country.assets(currency=currency)
        aggregated = country.assets(labels="Aggregate", currency=currency)
        feature = Feature("assets")
        preferred_feature = feature(["Niger"], currency=currency).xs("Niger", level="country")
        aggregated_feature = feature(["Niger"], labels={"j": "Aggregate"},
                                     currency=currency).xs("Niger", level="country")
        for wave in WITNESSES:
            single = country.assets(waves=[wave], currency=currency)
            assert_frame_equal(single, preferred[preferred.index.get_level_values("t") == wave])

    expected_preferred, expected_coarse = [], defaultdict(list)
    for (wave, household, original), value in decoded_assets["Value"].items():
        item, coarse = by_wave[wave][original]
        expected_preferred.append((wave, household, item))
        operands = expected_coarse[(wave, household, coarse)]
        if pd.notna(value):
            operands.append(value)

    assert preferred.index.is_unique and aggregated.index.is_unique
    for output in (preferred, preferred_feature):
        assert list(zip(*(output.index.get_level_values(k) for k in KEY))) == expected_preferred
        assert_frame_equal(output[PAYLOAD].reset_index(drop=True),
                           decoded_assets[PAYLOAD].reset_index(drop=True), check_dtype=False,
                           check_exact=True)
    for output in (aggregated, aggregated_feature):
        assert list(output) == ["Value"] + (["currency"] if currency == "column" else [])
        ordered = output["Value"].reorder_levels(KEY + (["currency"] if currency == "index" else []))
        if currency == "index":
            assert set(ordered.index.get_level_values("currency")) == {"XOF"}
            ordered = ordered.droplevel("currency")
        if currency == "column":
            assert set(output["currency"]) == {"XOF"}
        assert set(ordered.index) == set(expected_coarse)
        for key, operands in expected_coarse.items():
            assert ordered[key] == sum(operands) if operands else pd.isna(ordered[key])
        assert "labels_unmatched" not in output.attrs
    assert_frame_equal(preferred_feature.reorder_levels(preferred.index.names), preferred)
    assert_frame_equal(aggregated_feature.reorder_levels(aggregated.index.names), aggregated)
