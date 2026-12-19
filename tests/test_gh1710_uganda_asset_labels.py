"""Uganda's sealed stock asset cards and paired invented warm public reads (GH #1710)."""
from collections import defaultdict
from contextlib import contextmanager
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
    load_categorical_level,
)
from lsms_library.local_tools import to_parquet


# Ledger 1710-uganda-asset-labels §§2-4. Questionnaire metadata only from the
# eight frozen item cards (no raw records); the pinned digests bind code to text.
CARD_2005 = {1: 'house',
 2: 'other buildings',
 3: 'furniture',
 4: 'furnishings',
 5: 'bednets',
 6: 'hh appliances',
 7: 'electronic equipment',
 8: 'generators',
 9: 'solar panel/electric inverters',
 10: 'biycle',
 11: 'motor cycle',
 12: 'other transport equiptment',
 13: 'jewelly watches',
 14: 'mobile phone',
 15: 'other hh assets',
 101: 'hoe',
 102: 'ploughs',
 103: 'pangas',
 104: 'wheel barrows',
 105: 'other agricultural equipment',
 106: 'transport equipment for enterprise',
 107: 'other enterprise equipment'}
CARD_2010 = {1: 'House',
 2: 'Other buildings',
 3: 'Land',
 4: 'Furniture/furnishigs',
 5: 'Household appliances',
 6: 'Television',
 7: 'Radio/Cassette',
 8: 'Generators',
 9: 'Solar panel/electric inverters',
 10: 'Bicycle',
 11: 'Motor cycle',
 12: 'Motor vehicle',
 13: 'Boat',
 14: 'Other Transport equipment',
 15: 'Jewelry and Watches',
 16: 'Mobile phone',
 17: 'Computer',
 18: 'Internet Access',
 19: 'Other electronic equipment',
 20: 'Other household assets e.g. lawn mowers, etc.',
 21: 'Other 1 (specify)',
 22: 'Other 2 (specify)'}
W09_VARIANTS = {2: 'Other Buildings',
 4: 'Furniture/Furnishings',
 5: 'Household Appliances e.g. Kettle, Flat iron, etc.',
 6: 'Televsion',
 7: 'Radio/ Cassette'}
W13_VARIANTS = {3: 'Non-Agricultural Land'}
W18_VARIANTS = {1: 'Owner occupied House',
 2: 'Other Buildings',
 3: 'Non-agricultural land',
 4: 'Furniture/Furnishings',
 5: 'Household Appliances e.g. Kettle, Flat iron, etc',
 7: 'Cassette/DVD/CD',
 13: 'Boat /Canoe',
 17: 'Computer - Desktop/Laptop/Tablet/iPad',
 18: 'Internet access',
 20: 'Other household assets e.g. lawn mowers, etc',
 23: 'Cooker',
 24: 'Refrigerator',
 25: 'Washing machine/Driers',
 26: 'Radio',
 27: 'Home theatre / music system',
 28: 'Fixed phone'}
CARD_DIGESTS = {'2005-06': '2dfaf7bcefd95dc938a283fd7b8a85b8df54273f3e8b3f7d3f44b315e52f8e1a',
 '2009-10': '9229c84bc6b46dabc04274f022cc271cbabfb1cf9094a55fd61fb71a0e0ad8b0',
 '2010-11': '52142b0db0b360af5fa9eeacef94d870242a6ec00ace26312c6da35d43a178ec',
 '2011-12': '52142b0db0b360af5fa9eeacef94d870242a6ec00ace26312c6da35d43a178ec',
 '2013-14': '9e3ccc169b13fed559aedf7a11a2b19570e0d487221aae85b9373e37a5cc2586',
 '2015-16': '9e3ccc169b13fed559aedf7a11a2b19570e0d487221aae85b9373e37a5cc2586',
 '2018-19': '82dc41cfd44f3d658acaf0ccfb5686107104dec75e12367d9197325875b4bce7',
 '2019-20': '82dc41cfd44f3d658acaf0ccfb5686107104dec75e12367d9197325875b4bce7'}
assert set(W13_VARIANTS) == {3}
CARDS = {
    "2005-06": CARD_2005,
    "2009-10": {**CARD_2010, **W09_VARIANTS},
    "2010-11": CARD_2010,
    "2011-12": CARD_2010,
    "2013-14": {**CARD_2010, **W13_VARIANTS},
    "2015-16": {**CARD_2010, **W13_VARIANTS},
    "2018-19": {**CARD_2010, **W18_VARIANTS},
    "2019-20": {**CARD_2010, **W18_VARIANTS},
}
UGANDA = "Uganda"
PKG = Path(lsms_library.__file__).parent
UGANDA_GENERAL = PKG / "countries" / UGANDA / "_"
KEY = ["t", "i", "j"]
UNLABELLED = ("113", "114", "115")
SERIALIZED_UNLABELLED = ("113.0", "114.0", "115.0")
UNMAPPED_SPELLING = "Internet access"
UNMAPPED_CARD_SPELLINGS = {UNMAPPED_SPELLING, "Washing machine/Driers"}
UNMAPPED = {*UNLABELLED, *UNMAPPED_CARD_SPELLINGS}

# These witnesses are choices, not outputs read back from the local map. The
# exact labels precluding all historical co-reports must survive Preferred.
WITNESSES = {
    "furniture": "Furniture",
    "furnishings": "Furnishings",
    "Furniture/Furnishings": "Furniture / Furnishings",
    "Furniture/furnishigs": "Furniture / Furnishings",
    "hh appliances": "Household Appliances",
    "other hh assets": "Other Household Assets",
    "other transport equiptment": "Other Transport Equipment",
    "transport equipment for enterprise": "Transport Equipment for Enterprise",
    "Household appliances": "Household Appliances",
    "Household Appliances e.g. Kettle, Flat iron, etc.": "Household Appliances",
    "Household Appliances e.g. Kettle, Flat iron, etc": "Household Appliances",
    "Other household assets e.g. lawn mowers, etc.": "Other Household Assets",
    "Other household assets e.g. lawn mowers, etc": "Other Household Assets",
    "Internet Access": "Internet Access",
    UNMAPPED_SPELLING: UNMAPPED_SPELLING,
    "Washing machine/Driers": "Washing machine/Driers",
    "Other electronic equipment": "Other Electronic Equipment",
    "Other 1 (specify)": "Other 1 (Specify)",
    "Other 2 (specify)": "Other 2 (Specify)",
    "Television": "TV",
    "Televsion": "TV",
    "Home theatre / music system": "Home Theatre / Music System",
    "Radio/Cassette": "Radio / Cassette",
    "Radio": "Radio",
    "Cassette/DVD/CD": "Cassette / DVD / CD",
    "Computer - Desktop/Laptop/Tablet/iPad": "Computer - Desktop/Laptop/Tablet/iPad",
    "Computer": "Computer",
    "Boat /Canoe": "Boat / Canoe",
    "Boat": "Boat",
    "Owner occupied House": "Owner-Occupied House",
    "House": "House",
    "Land": "Land",
    "Non-agricultural land": "Non-Agricultural Land",
    "Solar panel/electric inverters": "Solar Panel / Electric Inverters",
}


def global_preferred():
    # The exact inherited baseline has no Uganda table or special key. Its
    # checked-in global map is independent of the candidate local override.
    table = load_categorical_level(PKG, packaged_level=Path("."))["harmonize_assets"]
    key = _categorical_key_column(table)
    assert key == "Original Label"
    return table.set_index(key)["Preferred Label"].to_dict()


def local_text():
    return (UGANDA_GENERAL / "categorical_mapping.org").read_text()


def other_mappings(text):
    # Uganda's asset block is the last named table. Keep all earlier metadata
    # equal when constructing the paired synthetic baseline.
    return text.split("\n# GH #1710. Literal labels from Uganda", 1)[0]


def test_every_stock_card_remains_injective_and_keeps_its_old_coarse_bucket():
    actual = Country(UGANDA).categorical_mapping["harmonize_assets"]
    assert _categorical_key_column(actual) == "Original Label"
    data = actual.set_index("Original Label")
    assert data.index.is_unique
    inherited = global_preferred()
    got_preferred = data["Preferred Label"].to_dict()
    old_buckets = data["Aggregate Label"].dropna().to_dict()
    all_card_keys = {raw for card in CARDS.values() for raw in card.values()}
    explicit = all_card_keys - UNMAPPED_CARD_SPELLINGS
    assert len(explicit) == 62
    audited = explicit | set(SERIALIZED_UNLABELLED)
    assert set(old_buckets) == audited
    assert old_buckets == {raw: inherited[raw] for raw in audited}
    assert tuple(got_preferred[raw] for raw in SERIALIZED_UNLABELLED) == SERIALIZED_UNLABELLED
    assert all(old_buckets[raw] == "Other" for raw in SERIALIZED_UNLABELLED)
    outside = inherited.keys() - audited
    assert len(outside) == 82
    assert {raw: got_preferred[raw] for raw in outside} == {
        raw: inherited[raw] for raw in outside
    }
    assert not (UNMAPPED & set(got_preferred))
    assert {raw: got_preferred.get(raw, raw) for raw in WITNESSES} == WITNESSES
    for wave, card in CARDS.items():
        digest = sha256(json.dumps({str(k): v for k,v in card.items()},
                                   sort_keys=True).encode()).hexdigest()
        assert digest == CARD_DIGESTS[wave]
        assert len(set(card.values())) == len(card)
        assert len({got_preferred.get(raw, raw) for raw in card.values()}) == len(card)
    assert CARD_2005[6] == "hh appliances"
    assert CARDS["2019-20"][6] == "Television"
    assert {got_preferred.get(card[18],card[18]) for wave,card in CARDS.items()
            if wave != "2005-06"} == {"Internet Access", UNMAPPED_SPELLING}


def invented_assets(nonadditive):
    rows = [(wave, "invented-card", raw, float(n * 17 + 7), float(n + 1))
            for wave, card in reversed(CARDS.items()) for n,raw in enumerate(reversed(card.values()))]
    rows += [("2005-06", "undocumented", int(code), 9.0, 2.0)
             for code in UNLABELLED]
    if nonadditive:
        # A downstream aggregation probe, not a native stock-output claim:
        # actual Ugandan Wave leaves exclude zero and missing stock Value.
        rows += [("2005-06", "invented-zero", "furniture", 0.0, 3.0),
                 ("2005-06", "invented-zero", "furnishings", None, 4.0),
                 ("2005-06", "invented-missing", "furniture", None, 5.0),
                 ("2005-06", "invented-missing", "furnishings", None, 6.0)]
    frame = pd.DataFrame(rows, columns=KEY + ["Value", "Age"]).set_index(KEY).astype("Float64")
    if not nonadditive:
        frame = frame[["Value"]]
    frame.attrs["id_converted"] = True
    return frame


@contextmanager
def installed_assets(tmp_path, monkeypatch, arm, raw):
    config = tmp_path / arm / "config"
    general = config / UGANDA / "_"
    general.mkdir(parents=True)
    # Owned synthetic registry, same !make marker as the product, and eight
    # declared stand-ins. No real Wave sources, Make rules or panel JSON.
    (general / "data_scheme.yml").write_text(
        "Waves: " + json.dumps(list(CARDS)) + "\nData Scheme:\n  assets: !make\n")
    text = local_text()
    assert "\n# GH #1710. Literal labels from Uganda" in text
    (general / "categorical_mapping.org").write_text(
        text if arm == "candidate" else other_mappings(text))
    for wave in CARDS:
        leaf = config / UGANDA / wave / "_"
        leaf.mkdir(parents=True)
        (leaf / "assets.py").write_text("# declaration only; forbidden to run\n")
    data = tmp_path / arm / "data"
    path = data / UGANDA / "var" / "assets.parquet"
    path.parent.mkdir(parents=True)

    caches = paths.countries_root, paths.data_root, catalog._country_dirs, catalog._all_features

    def forbidden(*args, **kwargs):
        pytest.fail("Invented warm asset cache cannot read a native, panel or Sample producer")

    # The stock accessor checks panel declaration before the warm cache. Allow
    # only the genuine declared-absence path on our owned registry.
    stock_probe = Country._compute_panel_ids

    def checked_panel_absence(country):
        assert country.file_path.resolve() == general.parent.resolve()
        assert "panel_ids" not in country.data_scheme
        return stock_probe(country)

    with monkeypatch.context() as env:
        env.setenv("LSMS_COUNTRIES_ROOT", str(config))
        env.setenv("LSMS_DATA_DIR", str(data))
        env.setenv("LSMS_BUILD_BACKEND", "dvc")
        for flag in ("LSMS_NO_CACHE", "LSMS_GRAIN_STRICT", "LSMS_LABELS_STRICT"):
            env.delenv(flag, raising=False)
        for cache in caches:
            cache.cache_clear()
        try:
            env.setattr(Wave, "grab_data", forbidden)
            env.setattr(Country, "_compute_panel_ids", checked_panel_absence)
            env.setattr(Country, "_join_v_from_sample", forbidden)
            country = Country(UGANDA)
            assert country.file_path.resolve() == general.parent.resolve()
            assert country.waves == list(CARDS)
            assert all("assets" in country[wave].data_scheme for wave in CARDS)
            digest = country._table_cache_hash("assets", country.waves)
            assert digest is not None
            to_parquet(raw, path, absolute_path=True, cache_hash=digest, cache_waves=country.waves)

            def state():
                f = path.stat()
                return f.st_ino, f.st_size, f.st_mtime_ns, sha256(path.read_bytes()).digest()

            initial = state()
            yield country, Feature("assets")
            assert state() == initial
            assert list(path.parent.iterdir()) == [path]
        finally:
            for cache in caches:
                cache.cache_clear()


def rows_on_axes(output):
    return [tuple(str(v) for v in row) for row in
            zip(*(output.index.get_level_values(axis) for axis in KEY))]


def assert_currency(out, mode):
    if mode == "index":
        assert out.index.get_level_values("currency").unique().tolist() == ["UGX"]
    elif mode == "column":
        assert out["currency"].unique().tolist() == ["UGX"]


def test_paired_warm_public_value_only_matches_old_bucket_math(tmp_path, monkeypatch):
    _paired_public(tmp_path, monkeypatch, currency=None, nonadditive=False)


@pytest.mark.parametrize("currency", ["index", "column"])
def test_paired_warm_public_currency_and_nonadditive_payload(tmp_path, monkeypatch, currency):
    _paired_public(tmp_path, monkeypatch, currency=currency, nonadditive=True)


def _paired_public(tmp_path, monkeypatch, *, currency, nonadditive):
    raw = invented_assets(nonadditive)
    inherited = global_preferred()
    with installed_assets(tmp_path, monkeypatch, "baseline", raw) as (base, feature):
        with pytest.warns(AssetLabelCollisionWarning):
            legacy = base.assets(currency=currency)
        with pytest.warns(AssetLabelCollisionWarning):
            legacy_feature = feature([UGANDA], currency=currency).xs(UGANDA, level="country")
        assert_frame_equal(legacy_feature.reorder_levels(legacy.index.names), legacy)
        assert not legacy.index.is_unique

    with installed_assets(tmp_path, monkeypatch, "candidate", raw) as (candidate, feature):
        with warnings.catch_warnings():
            warnings.simplefilter("error", AssetLabelCollisionWarning)
            preferred = candidate.assets(currency=currency)
            preferred_feature = feature([UGANDA], currency=currency).xs(UGANDA, level="country")
            with pytest.warns(LabelPassThroughWarning, match="leaves .* UNRENAMED"):
                aggregate = candidate.assets(labels="Aggregate", currency=currency)
            with pytest.warns(LabelPassThroughWarning, match="leaves .* UNRENAMED"):
                aggregate_feature = feature([UGANDA], labels={"j": "Aggregate"},
                                            currency=currency).xs(UGANDA, level="country")
        assert_frame_equal(preferred_feature.reorder_levels(preferred.index.names), preferred)
        assert_frame_equal(aggregate_feature.reorder_levels(aggregate.index.names), aggregate)
        labels = candidate.categorical_mapping["harmonize_assets"]
        preferred_for_raw = labels.set_index("Original Label")["Preferred Label"].to_dict()

    assert preferred.index.is_unique
    assert len(preferred) == len(legacy) == len(raw)
    assert list(preferred) == list(legacy)
    assert_frame_equal(preferred.reset_index(drop=True), legacy.reset_index(drop=True), check_exact=True)
    assert preferred.attrs == legacy.attrs and preferred.attrs["id_converted"] is True
    legacy_axes = rows_on_axes(legacy)
    preferred_axes = rows_on_axes(preferred)
    raw_keys = [(wave, household, str(item)) for wave,household,item in raw.index]
    assert legacy_axes == [(w, i, inherited.get(j,j)) for w,i,j in raw_keys]
    assert preferred_axes == [(w, i, preferred_for_raw.get(j,j)) for w,i,j in raw_keys]
    for (w,i,j), (_,_,fine) in zip(raw_keys, preferred_axes, strict=True):
        if j in WITNESSES:
            assert WITNESSES[j] == fine
    assert list(aggregate.columns) == ["Value"] + (["currency"] if currency == "column" else [])
    for received in (legacy, preferred, aggregate):
        assert_currency(received,currency)

    # Use the paired *actual old public* output, not the new table, to form
    # independent first-occurrence groups and min_count=1 arithmetic.
    operands = defaultdict(list)
    for key,value in zip(legacy_axes,legacy["Value"],strict=True):
        group = operands[key]
        if pd.notna(value):
            group.append(value)
    assert aggregate.index.is_unique
    assert rows_on_axes(aggregate) == list(operands)
    for actual, grouped in zip(aggregate["Value"],operands.values(),strict=True):
        if grouped:
            assert actual == sum(grouped)
        else:
            assert pd.isna(actual)
    report = aggregate.attrs["labels_unmatched"]
    assert report["examples"] == sorted(UNMAPPED)
    assert report["rows"] == 7 and report["n_unmatched"] == 5
    assert aggregate_feature.attrs["labels_unmatched"] == {UGANDA: report}
    if nonadditive:
        expected = dict(zip(rows_on_axes(aggregate), aggregate["Value"], strict=True))
        assert expected["2005-06", "invented-zero", "Furniture"] == 0.0
        assert pd.isna(expected["2005-06", "invented-missing", "Furniture"])


def test_strict_aggregate_keeps_the_legacy_unmatched_boundary(tmp_path, monkeypatch):
    raw = invented_assets(False)
    with installed_assets(tmp_path, monkeypatch, "candidate", raw) as (country, _):
        monkeypatch.setenv("LSMS_LABELS_STRICT", "1")
        assert UNMAPPED <= set(country.assets().index.get_level_values("j"))
        with pytest.raises(LabelPassThroughError, match="leaves 5 of .* 'j' values UNRENAMED"):
            country.assets(labels="Aggregate")


def test_stock_serialized_unknown_decimals_stay_distinct_in_preferred(tmp_path, monkeypatch):
    """The 2005-06 mixed object item index serializes floats, not integer strings."""
    first, later = "2005-06", "2010-11"
    tokens = SERIALIZED_UNLABELLED
    slots = ("Other 1 (specify)", "Other 2 (specify)")
    rows = [
        (first, household, float(token), value, 7.0)
        for household, values in (("same-household", (2.0, 4.0, 8.0)),
                                   ("zero", (0.0, None, None)),
                                   ("missing", (None, None, None)))
        for token, value in zip(tokens, values, strict=True)
    ]
    rows += [(first, "bare-spellings", key, 10.0, 7.0) for key in UNLABELLED]
    rows += [(later, "known-other", item, float(n), 7.0)
             for item, n in zip(slots, (9, 11), strict=True)]
    # Age is only an invented witness that stock finalization keeps an item
    # with missing Value. Neither this nor a zero claims native Wave eligibility.
    raw = pd.DataFrame(rows, columns=KEY + ["Value", "Age"]).set_index(KEY).astype("Float64")
    raw.attrs["id_converted"] = True

    with installed_assets(tmp_path, monkeypatch, "candidate", raw) as (country, feature):
        artifact = paths.data_root(UGANDA) / "var" / "assets.parquet"
        stored = pd.read_parquet(artifact)
        storage_order = rows_on_axes(stored)
        assert tuple(row[-1] for row in storage_order[:3]) == tokens
        assert tuple(row[-1] for row in storage_order[9:12]) == UNLABELLED
        with warnings.catch_warnings(record=True) as seen:
            warnings.simplefilter("always", AssetLabelCollisionWarning)
            preferred = country.assets(currency=None)
            preferred_feature = feature([UGANDA], currency=None).xs(UGANDA, level="country")
        # On 9e3 the first three stored decimal strings all arrive as Other,
        # a collision the separate bare-integer control does not exercise.
        expected_labels = [row[-1] for row in storage_order[:-2]] + [
            "Other 1 (Specify)", "Other 2 (Specify)"]
        assert preferred.index.get_level_values("j").tolist() == expected_labels
        assert preferred.index.is_unique
        assert not any(issubclass(w.category, AssetLabelCollisionWarning) for w in seen)
        assert_frame_equal(preferred_feature.reorder_levels(preferred.index.names), preferred)
        assert_frame_equal(preferred[["Value", "Age"]].reset_index(drop=True),
                           stored[["Value", "Age"]].reset_index(drop=True), check_exact=True)

        with pytest.warns(LabelPassThroughWarning, match="leaves .* UNRENAMED"):
            aggregate = country.assets(labels="Aggregate", currency=None)
        with pytest.warns(LabelPassThroughWarning, match="leaves .* UNRENAMED"):
            aggregate_feature = feature([UGANDA], labels="Aggregate", currency=None).xs(
                UGANDA, level="country")
        assert_frame_equal(aggregate_feature.reorder_levels(aggregate.index.names), aggregate)
        assert list(aggregate.columns) == ["Value"]
        sums = dict(zip(rows_on_axes(aggregate), aggregate["Value"], strict=True))
        assert len(sums) == 7
        assert sums[first, "same-household", "Other"] == sum((2.0, 4.0, 8.0))
        assert sums[first, "zero", "Other"] == 0.0
        assert pd.isna(sums[first, "missing", "Other"])
        assert {key: sums[first, "bare-spellings", key] for key in UNLABELLED} == {
            key: 10.0 for key in UNLABELLED}
        assert sums[later, "known-other", "Other"] == sum((9.0, 11.0))
        assert aggregate.attrs["labels_unmatched"]["examples"] == list(UNLABELLED)

    # Isolate an unknown-only cache too. On 9e3 this route by itself can yield
    # an Other sum, while including the known later slots in the mixed arm
    # above collides with the unknown same-name Aggregate guard.
    earlier_only = raw.iloc[:9].copy()
    with installed_assets(tmp_path / "unknown-only", monkeypatch, "candidate", earlier_only) as (
            country, feature):
        with warnings.catch_warnings():
            warnings.simplefilter("error", AssetLabelCollisionWarning)
            warnings.simplefilter("error", LabelPassThroughWarning)
            preferred = country.assets(waves=[first], currency=None)
            pool = feature([UGANDA], waves=[first], currency=None).xs(UGANDA, level="country")
            aggregate = country.assets(waves=[first], labels="Aggregate", currency=None)
            pooled = feature([UGANDA], waves=[first], labels="Aggregate", currency=None).xs(
                UGANDA, level="country")
        assert preferred.index.is_unique
        assert preferred.index.get_level_values("j").tolist() == list(tokens) * 3
        assert_frame_equal(pool.reorder_levels(preferred.index.names), preferred)
        assert_frame_equal(pooled.reorder_levels(aggregate.index.names), aggregate)
        assert aggregate.columns.tolist() == ["Value"]
        values = dict(zip(rows_on_axes(aggregate), aggregate["Value"], strict=True))
        assert set(values) == {(first, who, "Other") for who in ("same-household", "zero", "missing")}
        assert values[first, "same-household", "Other"] == 14.0
        assert values[first, "zero", "Other"] == 0.0
        assert pd.isna(values[first, "missing", "Other"])
