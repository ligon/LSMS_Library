"""Invented, decoded inputs for the asset Aggregate read path (GH #1710)."""
from contextlib import ExitStack
import warnings
from unittest.mock import patch

import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

from lsms_library import Country, Feature, catalog, conversion, paths
from lsms_library.country import (AssetLabelCollisionWarning, LabelPassThroughError,
                                  LabelPassThroughWarning)
from lsms_library.errors import LabelUnavailableError
from lsms_library.null_read_audit import NullReadWarning


W1, W2 = "2018-19", "2021-22"
LEVELS = ["t", "i", "j"]
ROWS = [
    (W1, "hh1", "truck recorded", 10, 2, 7, 3),
    (W1, "hh1", "van recorded", 12, 1, 9, 5),
    (W1, "hh2", "truck recorded", 0, 1, 2, 1),
    (W1, "hh2", "van recorded", None, 1, 3, 2),
    (W2, "hh1", "truck recorded", 41, 3, 5, 9),
    (W2, "hh1", "van recorded", 29, 2, 1, 1),
    (W1, "hh3", "truck recorded", None, 1, 9, 6),
    (W1, "hh3", "van recorded", None, 1, 6, 4),
    (W1, "hh1", "chair recorded", 2, 9, 4, 20),
    (W1, "hh1", "table recorded", 6, 3, 8, 40),
    (W1, "hh1", "torch recorded", 1, 1, 9, 50),
]
LABELS = {
    "truck recorded": ("Truck", "Truck/Van"),
    "van recorded": ("Van", "Truck/Van"),
    "chair recorded": ("Chair", "Furniture"),
    "table recorded": ("Table", "Furniture"),
    "torch recorded": ("Torch", "Torch"),
}


def assets(rows=ROWS):
    frame = pd.DataFrame(
        rows, columns=LEVELS + ["Value", "Quantity", "Age", "Purchase Price"]
    ).set_index(LEVELS)
    frame = frame.astype({"Value": "Float64", "Quantity": "Int64", "Age": "Float64",
                          "Purchase Price": "Float64"})
    frame.attrs["fixture_payload"] = {"decoded": True}
    return frame


def maps(labels=LABELS, *, aggregate=True):
    table = pd.DataFrame(
        [(raw, *variants) for raw, variants in labels.items()],
        columns=["Original Label", "Preferred Label", "Aggregate Label"],
    )
    if not aggregate:
        table = table.drop(columns="Aggregate Label")
    # The fake food table demonstrates asset requests do not enter _relabel_j.
    food = pd.DataFrame({"Preferred Label": ["Truck"], "Aggregate Label": ["food"]})
    return {"harmonize_assets": table, "food_items": food}


@pytest.fixture
def installed(tmp_path, monkeypatch):
    """Edit only invented registration paths and supply a private fake cache gate."""
    root = tmp_path / "countries"
    data = tmp_path / "data"
    data.mkdir()
    monkeypatch.setenv("LSMS_COUNTRIES_ROOT", str(root))
    monkeypatch.setenv("LSMS_DATA_DIR", str(data))
    monkeypatch.setenv("LSMS_BUILD_BACKEND", "dvc")
    for option in ("LSMS_GRAIN_STRICT", "LSMS_NO_CACHE", "LSMS_LABELS_STRICT",
                   "LSMS_NULL_INDEX_STRICT"):
        monkeypatch.delenv(option, raising=False)
    caches = (paths.countries_root, paths.data_root, catalog._country_dirs,
              catalog._all_features)
    for cache in caches:
        cache.cache_clear()
    for cname in ("Uganda", "Mali", "Niger"):
        scheme = root / cname / "_" / "data_scheme.yml"
        scheme.parent.mkdir(parents=True)
        scheme.write_text(
            f"Waves: [{W1}, {W2}]\nData Scheme:\n"
            "  assets:\n    index: (t, i, j)\n    Value: float\n"
            "    Quantity: int\n    Age: float\n    Purchase Price: float\n"
        )
    yield root
    for cache in caches:
        cache.cache_clear()


def phase(labels_by_country=None, raw=None):
    tables = labels_by_country if labels_by_country is not None else {
        "Uganda": maps(), "Mali": maps(), "Niger": maps(aggregate=False),
    }
    if raw is None:
        raw = assets()

    def read(self, method, cache_path, waves):
        assert method == "assets" and cache_path.name == "assets.parquet"
        provided = raw[self.name] if isinstance(raw, dict) else raw
        supply = self._restrict_to_waves(provided.copy(deep=True), waves)
        return supply, None, None

    stack = ExitStack()
    stack.enter_context(patch.object(Country, "categorical_mapping",
                                     property(lambda self: tables[self.name])))
    stack.enter_context(patch.object(Country, "_read_l2_country_cache", read))
    return stack


def old_coarse_totals(frame):
    # Independent old-Preferred oracle: the pre-split schema mapped the four
    # vehicle/furniture source keys straight to the coarse labels.
    old_labels = {"truck recorded": "Truck/Van", "van recorded": "Truck/Van",
                  "chair recorded": "Furniture", "table recorded": "Furniture",
                  "torch recorded": "Torch"}
    grouped = {}
    for (t, i, j), sale in frame["Value"].items():
        key = (t, i, old_labels[j])
        grouped.setdefault(key, [])
        if pd.notna(sale):
            grouped[key].append(sale)
    return {key: sum(vals) if vals else None for key, vals in grouped.items()}


def assert_old_coarse(out, raw):
    expected = old_coarse_totals(raw)
    got = out.reorder_levels(LEVELS)["Value"]
    assert got.index.is_unique
    assert set(got.index) == expected.keys()
    for key, total in expected.items():
        assert pd.isna(got[key]) if total is None else got[key] == total


def test_default_preserves_items_and_payload_aggregate_matches_old_coarse(installed):
    raw = assets()
    with phase(raw=raw):
        u = Country("Uganda")
        fine = u.assets()
        assert_frame_equal(fine, u.assets(labels="Preferred Label"))
        agg = u.assets(labels="Aggregate")
        assert_frame_equal(agg, u.assets(labels="Aggregate Label"))
        assert_frame_equal(agg, u.assets(labels={"j": "Aggregate"}))
    assert fine.index.is_unique
    assert len(fine) == len(raw)
    assert fine.index.get_level_values("j").tolist() == [
        LABELS[j][0] for j in raw.index.get_level_values("j")
    ]
    assert_frame_equal(fine.reset_index(drop=True), raw.reset_index(drop=True),
                       check_dtype=False)
    assert list(agg.columns) == ["Value"]
    assert agg.attrs == fine.attrs
    assert agg.attrs["fixture_payload"] == {"decoded": True}
    assert_old_coarse(agg, raw)


def test_warning_only_old_preferred_collision_stays_unchanged(installed):
    broad = {raw: (agg, agg) for raw, (_, agg) in LABELS.items()}
    with phase({"Uganda": maps(broad)}):
        with pytest.warns(AssetLabelCollisionWarning):
            result = Country("Uganda").assets()
    assert not result.index.is_unique
    assert len(result) == len(ROWS)


@pytest.mark.parametrize("currency", [None, "index", "column"])
def test_currency_and_feature_axes_match_country(installed, currency):
    with phase():
        singles = {name: Country(name).assets(labels="Aggregate", currency=currency)
                   for name in ("Uganda", "Mali")}
        pooled = Feature("assets")(["Uganda", "Mali"], labels="Aggregate",
                                   currency=currency)
    assert pooled.index.is_unique
    assert list(pooled.index.names) == ["country", *LEVELS] + (
        ["currency"] if currency == "index" else []
    )
    assert pooled.index.get_level_values("country").unique().tolist() == ["Uganda", "Mali"]
    for name, country in singles.items():
        view = pooled.xs(name, level="country")
        assert_frame_equal(view, country.reorder_levels(view.index.names))
        if currency == "column":
            assert view["currency"].unique().tolist() == ["UGX" if name == "Uganda" else "XOF"]


def test_missing_and_malformed_curation_have_distinct_feature_dispositions(installed):
    no_key = maps()
    no_key["harmonize_assets"] = no_key["harmonize_assets"].drop(columns="Preferred Label")
    with phase({"Uganda": maps(), "Mali": no_key, "Niger": maps(aggregate=False)}):
        with pytest.raises(LabelUnavailableError, match="Aggregate Label"):
            Country("Niger").assets(labels="Aggregate")
        with pytest.raises(KeyError, match="Preferred Label") as exc:
            Country("Mali").assets(labels="Aggregate")
        assert not isinstance(exc.value, LabelUnavailableError)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            got = Feature("assets")(["Uganda", "Mali", "Niger"], labels="Aggregate",
                                    currency=None)
    assert got.attrs["labels_unavailable"] == ["Niger"]
    assert got.index.get_level_values("country").unique().tolist() == ["Uganda"]
    assert len(caught) == 2
    assert sum("unavailable" in str(w.message) and "Niger" in str(w.message)
               for w in caught) == 1
    assert sum("Failed to load assets for Mali: KeyError" in str(w.message)
               for w in caught) == 1


@pytest.mark.parametrize("currency", [None, "index", "column"])
@pytest.mark.parametrize("has_value", [True, False])
def test_zero_row_answer_projects_value_without_curation_or_reread(
        installed, monkeypatch, currency, has_value):
    genuine_empty = assets().iloc[:0]
    if not has_value:
        genuine_empty = genuine_empty.drop(columns="Value")
    if currency is not None:
        genuine_empty["currency"] = pd.array([], dtype="string")
    if currency == "index":
        genuine_empty = genuine_empty.set_index("currency", append=True)
    genuine_empty.attrs["empty_witness"] = {"state": "decoded"}
    requests = []

    def known_empty(self, waves, name, *, currency):
        requests.append((self.name, tuple(waves), name, currency))
        return genuine_empty

    def no_curation(self):
        pytest.fail("The served empty answer must not consult categorical mapping")

    monkeypatch.setattr(Country, "_serve_with_proven_empty_visits", known_empty)
    monkeypatch.setattr(Country, "categorical_mapping", property(no_curation))
    country = Country("Niger")
    baseline = country.assets(waves=[W1], currency=currency)
    aggregate = country.assets(waves=[W1], labels="Aggregate", currency=currency)
    assert requests == [("Niger", (W1,), "assets", currency)] * 2
    assert_frame_equal(baseline, genuine_empty)
    assert list(baseline.columns) == list(genuine_empty.columns)
    expected = ["Value"] + (["currency"] if currency == "column" else [])
    assert list(aggregate.columns) == expected
    assert aggregate["Value"].dtype == "Float64"
    if currency == "column":
        assert aggregate["currency"].dtype == genuine_empty["currency"].dtype
    pd.testing.assert_index_equal(aggregate.index, genuine_empty.index, exact=True)
    assert len(aggregate) == 0
    assert aggregate.attrs == genuine_empty.attrs


@pytest.mark.parametrize("scheme_value", ["", "    Value: {type: float, optional: true}\n"])
def test_quantity_only_asset_value_is_unavailable_to_feature(installed, scheme_value):
    scheme = installed / "Mali" / "_" / "data_scheme.yml"
    scheme.write_text(scheme.read_text().replace("    Value: float\n", scheme_value))
    quantity_only = assets().drop(columns="Value")
    with phase(raw={"Uganda": assets(), "Mali": quantity_only}):
        normal = Country("Mali").assets()
        assert "Value" not in normal.columns
        assert normal["Quantity"].tolist() == quantity_only["Quantity"].tolist()
        assert len(normal) == len(quantity_only)
        with pytest.raises(LabelUnavailableError, match="Mali/assets:.*requires a 'Value' column"):
            Country("Mali").assets(labels="Aggregate")
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            result = Feature("assets")(["Uganda", "Mali"], labels="Aggregate", currency=None)
    assert result.index.get_level_values("country").unique().tolist() == ["Uganda"]
    assert result.attrs["labels_unavailable"] == ["Mali"]
    assert len(caught) == 1
    assert "unavailable" in str(caught[0].message) and "Mali" in str(caught[0].message)
    assert "Failed to load" not in str(caught[0].message)


def test_missing_required_asset_value_is_a_structural_error(installed):
    no_value = assets().drop(columns="Value")
    with phase(raw={"Uganda": assets(), "Mali": no_value}):
        with pytest.raises(KeyError, match="Mali/assets: required column 'Value'") as exc:
            Country("Mali").assets(labels="Aggregate")
        assert type(exc.value) is KeyError
        with pytest.warns(UserWarning, match=r"Failed to load assets for Mali: KeyError.*Value"):
            result = Feature("assets")(["Uganda", "Mali"], labels="Aggregate", currency=None)
    assert result.index.get_level_values("country").unique().tolist() == ["Uganda"]
    assert "labels_unavailable" not in result.attrs


@pytest.mark.parametrize("selection", ["Aggregate", "Aggregate Label", {"j": "Aggregate"}])
def test_one_round_asset_view_requires_the_original_measure(installed, selection):
    # A sole round, without sibling rows that could supply the Value column.
    scheme = installed / "Mali" / "_" / "data_scheme.yml"
    scheme.write_text(scheme.read_text().replace(f"[{W1}, {W2}]", f"[{W1}]"))
    country = Country("Mali")
    raw = assets().xs(W1, level="t", drop_level=False)
    no_value = raw.drop(columns="Value")
    with phase(raw=no_value):
        with pytest.raises(KeyError, match="Mali/assets: required column 'Value'"):
            country.assets(waves=[W1], labels=selection)
        # The failed aggregate request must not leak into the default view.
        with pytest.warns(NullReadWarning, match="Value"):
            ordinary = country.assets(waves=[W1])
        assert len(ordinary) == len(no_value)
        assert ordinary.Value.dtype == "Float64" and ordinary.Value.isna().all()
    supplied = raw.copy()
    supplied["Value"] = pd.array([pd.NA] * len(raw), dtype="Float64")
    with phase(raw=supplied), pytest.warns(NullReadWarning, match="Value"):
        result = country.assets(waves=[W1], labels=selection)
    assert_old_coarse(result, supplied)


def test_bare_make_can_supply_value_even_without_required_column_declaration(installed):
    scheme = installed / "Uganda" / "_" / "data_scheme.yml"
    scheme.write_text(f"Waves: [{W1}, {W2}]\nData Scheme:\n  assets: !make\n")
    with phase():
        result = Country("Uganda").assets(labels="Aggregate")
    assert_old_coarse(result, assets())


def test_blank_falls_through_with_existing_disclosure_and_strict_policy(installed, monkeypatch):
    blank = {**LABELS, "torch recorded": ("Torch", " ")}
    with phase({"Uganda": maps(blank), "Mali": maps()}):
        with pytest.warns(LabelPassThroughWarning, match="Torch"):
            result = Country("Uganda").assets(labels="Aggregate")
        assert result.attrs["labels_unmatched"]["examples"] == ["Torch"]
        assert_old_coarse(result, assets())
        with pytest.warns(LabelPassThroughWarning, match="Torch"):
            pooled = Feature("assets")(["Uganda", "Mali"], labels="Aggregate", currency=None)
        assert list(pooled.attrs["labels_unmatched"]) == ["Uganda"]
        monkeypatch.setenv("LSMS_LABELS_STRICT", "1")
        with pytest.raises(LabelPassThroughError, match="Torch"):
            Country("Uganda").assets(labels="Aggregate")


@pytest.mark.parametrize("target", ["Truck/Van", None])
def test_missing_usable_labels_or_unmapped_target_collision(installed, target):
    if target is None:
        altered = {raw: (pref, None) for raw, (pref, _) in LABELS.items()}
        expected, match = LabelUnavailableError, "usable"
    else:
        altered = {**LABELS, "torch recorded": (target, None)}
        expected, match = ValueError, "unmapped.*Aggregate group"
    with phase({"Uganda": maps(altered)}):
        with pytest.raises(expected, match=match):
            Country("Uganda").assets(labels="Aggregate")


@pytest.mark.parametrize(("targets", "match"), [
    (("Truck/Van", "Cargo"), "Conflicting Aggregate labels"),
    ((20, 30), "requires text"),
])
def test_contradictory_or_non_text_mapping_is_loud(installed, targets, match):
    altered = {**LABELS, "truck recorded": ("Vehicle", targets[0]),
              "van recorded": ("Vehicle", targets[1])}
    with phase({"Uganda": maps(altered)}):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", AssetLabelCollisionWarning)
            with pytest.raises(ValueError, match=match):
                Country("Uganda").assets(labels="Aggregate")


def test_currency_index_separates_currencies_column_refuses_duplicate_key(installed):
    table = maps()
    fine = pd.DataFrame(
        [(W1, "hh1", "Truck", 10, "AAA"), (W1, "hh1", "Van", 20, "BBB")],
        columns=LEVELS + ["Value", "currency"],
    ).set_index(LEVELS)
    with phase({"Uganda": table}):
        u = Country("Uganda")
        indexed = u._aggregate_asset_labels(fine.set_index("currency", append=True))
        assert indexed.index.is_unique
        assert indexed["Value"].tolist() == [10, 20]
        assert indexed.index.get_level_values("currency").tolist() == ["AAA", "BBB"]
        with pytest.raises(ValueError, match="cannot combine currencies"):
            u._aggregate_asset_labels(fine)


def test_aggregation_retains_null_key_and_numeric_input_policy(installed):
    fixed = pd.DataFrame(
        [(W1, "hh1", "Truck", "2.5"), (W1, "hh1", "Van", "1.25"),
         (W1, "hh2", None, "0")],
        columns=LEVELS + ["Value"],
    ).set_index(LEVELS)
    with phase():
        u = Country("Uganda")
        result = u._aggregate_asset_labels(fixed)
        assert result["Value"].tolist() == [3.75, 0.0]
        assert pd.isna(result.index.get_level_values("j")[-1])
        fixed.iloc[0, 0] = "not a number"
        with pytest.raises(ValueError, match="cannot aggregate"):
            u._aggregate_asset_labels(fixed)


def test_market_and_numeraire_receive_the_aggregate_before_conversion(installed, monkeypatch):
    order = []
    basis = "synthetic-basis"

    def market(self, frame, *, column, table):
        order.append(("market", column, table))
        assert frame.index.get_level_values("currency").unique().tolist() == ["UGX"]
        assert_old_coarse(frame.droplevel("currency"), assets())
        return frame.assign(m="synthetic-market").set_index("m", append=True)

    def convert(frame, *, to, country):
        order.append(("numeraire", to, country))
        source = frame.droplevel("currency")
        assert_old_coarse(source.droplevel("m"), assets())
        return source.assign(Value=lambda f: f["Value"] * 2, currency=to).set_index(
            "currency", append=True
        )

    monkeypatch.setattr(Country, "_add_market_index", market)
    monkeypatch.setattr(conversion, "conversion_targets", lambda: (basis,))
    monkeypatch.setattr(conversion, "convert", convert)
    with phase():
        result = Feature("assets")(["Uganda"], labels="Aggregate", market="Region",
                                   numeraire=basis)
    assert result.index.is_unique
    assert set(result.index.names) == {"country", *LEVELS, "m", "currency"}
    assert result.index.get_level_values("currency").unique().tolist() == [basis]
    assert order == [("market", "Region", "assets"), ("numeraire", basis, "Uganda")]
