"""Dimension-aware food annotations on synthetic native reports."""

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as T
from lsms_library._food_iu import IU_COLUMNS, annotate_food, annotate_reported, explicit_unit


def food(units, counts, **columns):
    df = pd.DataFrame(dict(t="A", i="h", j="grain", u=units, s="purchased",
                           Quantity=counts, **columns))
    return df.set_index(["t", "i", "j", "u", "s"])


def test_exact_unit_vocabulary_uses_the_existing_scales_but_separates_dimensions():
    for label, scale in T.KNOWN_METRIC.items():
        dimension = "L" if label in T._FLUID_UNITS else "kg"
        assert explicit_unit(label) == (dimension, scale)


@pytest.mark.parametrize("label,unit,scale", [
    (" kg ", "kg", 1), ("Gramme", "kg", .001), ("tonne", "kg", 1_000),
    ("Metric ton", "kg", 1_000), ("2 metric tonnes", "kg", 2_000),
    ("Packet (1/4 kg)", "kg", .25), ("500 g Bag", "kg", .5),
    ("L", "L", 1), ("ltr", "L", 1), ("Mili Liter", "L", .001),
    ("1,5 L carton", "L", 1.5), ("25 cl", "L", .25),
    ("Bottle (250 milliliters)", "L", .25), ("Tin (1/2 lts)", "L", .5),
    ("Cubic Centimeter", "L", .001), ("250 cm³", "L", .25),
])
def test_definition_and_standard_error(label, unit, scale):
    assert explicit_unit(label) == (unit, scale)
    result = annotate_food(food([label], [4])).iloc[0]
    assert result["Quantity_iu"] == pytest.approx(4 * scale)
    assert result["iu"] == unit
    assert result["Quantity_iu_se"] == 0
    assert result["iu_source"] == "exact"
    assert result["iu_rung"] == "metric"


# Issue 2035: Burkina Faso EMC 2014's codebook spellings, the labels it serves
# for them, and Malawi's bare English other-specify answers.
NAMED_FRACTIONS = [
    ("demi kg", "kg", .5), ("Demi-Kg", "kg", .5),
    ("quart de kg", "kg", .25), ("Quart-Kg", "kg", .25),
    ("demi litre", "L", .5), ("Demi-Litre", "L", .5),
    ("quart de litre", "L", .25), ("Quart-Litre", "L", .25),
    ("Half Kg", "kg", .5), ("Quarter Kg", "kg", .25), ("Half Liter", "L", .5),
]


@pytest.mark.parametrize("label,unit,scale", NAMED_FRACTIONS)
def test_a_named_fraction_of_a_metric_unit_is_an_exact_size(label, unit, scale):
    assert explicit_unit(label) == (unit, scale)
    assert explicit_unit(f"  {label.upper()} ") == (unit, scale)
    # Repeated inner spaces collapse too (PR 2171 review: no test held this).
    assert explicit_unit(label.replace(" ", "   ")) == (unit, scale)
    result = annotate_food(food([label, label], [4, 0])).reset_index()
    np.testing.assert_allclose(result["Quantity_iu"], [4 * scale, 0])
    assert result["iu"].tolist() == [unit] * 2
    assert result["Quantity_iu_se"].tolist() == [0, 0]
    assert result["iu_source"].tolist() == ["exact"] * 2
    assert result["iu_rung"].tolist() == ["metric"] * 2


def test_named_fractions_keep_the_reports_and_stay_out_of_the_kg_modes():
    # EMC 2014: three passage-1 blocks with a unit, a later passage without.
    index = pd.MultiIndex.from_tuples([
        ("2014", "h1", "Riz", "Demi-Kg", "purchased", 1),
        ("2014", "h1", "Riz", "Demi-Kg", "purchased", 2),
        ("2014", "h1", "Huile", "Quart-Litre", "produced", 1),
        ("2014", "h2", "Sucre", "Quart-Kg", "inkind", 1),
        ("2014", "h2", "Lait", "Demi-Litre", "purchased", 1),
        ("2014", "h2", "Riz", "Unknown", "purchased", 3),
    ], names=["t", "i", "j", "u", "s", "visit"])
    native = pd.DataFrame({"Quantity": [3., 0., 2., 1., 4., np.nan],
                           "Expenditure": [450., np.nan, np.nan, np.nan, 800., 300.]},
                          index=index)
    result = annotate_food(native)
    assert result.index.equals(native.index)
    pd.testing.assert_frame_equal(result[native.columns], native)
    np.testing.assert_allclose(result["Quantity_iu"], [1.5, 0, .5, .25, 2, np.nan])
    assert result["iu"].tolist()[:5] == ["kg", "kg", "L", "kg", "L"]
    assert result["iu_source"].tolist() == ["exact"] * 5 + ["unsupported"]
    # The shared kg vocabulary is untouched (KNOWN_METRIC and its parser).
    for label, _, _ in NAMED_FRACTIONS:
        assert label.lower() not in T.KNOWN_METRIC
        assert T._parse_explicit_metric(label) is None


def test_senegal_quarter_and_half_litre_read_as_stated_litres():
    # The lookup has no country scope. Senegal's EHCVM codes 565 and 566 serve
    # these spellings, size-free (2026-12-18: +4,650 reports under units='iu').
    from lsms_library.local_tools import df_from_orgfile
    from lsms_library.paths import countries_root

    u = df_from_orgfile(countries_root() / "Senegal" / "_" / "categorical_mapping.org",
                        name="u").set_index("Original Label")["Preferred Label"]
    assert u["565. Quart de litre"] == "Quart de litre"
    assert u["566. Démi litre"] == "Demi-litre"
    assert explicit_unit("Quart de litre") == ("L", .25)
    assert explicit_unit("Demi-litre") == ("L", .5)
    # A sized container (GH #1224's "<unit> (<Size>)") is not a stated size.
    for sized in ("Quart de litre (Petit)", "Demi-litre (Grand)"):
        assert explicit_unit(sized) is None


def test_a_named_fraction_anchors_a_capeau_dercon_fit():
    from lsms_library.metrology import Metrology

    data = pd.DataFrame(dict(
        t="2014", i=range(6), j="Riz", s="purchased", v="A", Quantity=1.,
        u=["Demi-Kg"] * 3 + ["Sachet"] * 3, Expenditure=[250.] * 3 + [100.] * 3,
    )).set_index(["t", "i", "j", "u", "s", "v"])
    fit = Metrology.capeau_dercon(data, country="Burkina_Faso", currency="XOF")
    price = fit.prices().iloc[0]
    assert (price.unit, price.price_status) == ("kg", "estimated")
    assert price.price == pytest.approx(500)
    k = fit.conversions().set_index("u")
    assert (k.loc["Demi-Kg", "factor_status"], k.loc["Demi-Kg", "factor"]) == ("exact", .5)
    assert k.loc["Sachet", "price_equivalent"] == pytest.approx(.2)


@pytest.mark.parametrize("label", [
    "Packet (1/4 L or 1/4 kg)", "above 1 kg", "Jar (1 - 2 L)", "1/0 kg",
    "2x500g", "500 g x 2", "100. Kg", "1 kg or 2 kg", "0 ml", "basket",
    "6 bottles of 500 ml", "Pack of 6 (500ml)", "2 packets of 500 g",
    "1/2 of 20 kg bag", "2 or 5 kg", "1 à 3 kg", "approx. 10 kg", "10kg+",
    "1 kg/ltr", "1 kg / 4", "≥ 1 kg", "≤ 2 kg",
    "1kg or more", "2kg or less", "100 g max", "at  least 5 kg",
    "1 litre or smaller", "half of a 5 kg sack", "quarter of 1 litre",
    "moins de 5 kg", "3 kg et plus", "au moins 3 kg", "jusqu’à 5 kg",
    "la moitié d'un sac de 5 kg", "environ 1 L", "2 L maximum",
    "Halfsack (5kg)", "halfof2 kg", "demibouteille de 1 L", "two 500 ml bottles",
    "paire de boîtes de 250 g", "quarterbag (2kg)", "dozen eggs 60 g each",
    "5 kg and up", "5 kg & down", "3 L upwards", "max1kg", "above1kg",
    "approx1kg", "under1kg", "at least1kg", "UP TO1kg", "environ1L",
    "two500ml", "deux500g", "upto2L", "atleast5kg", "morethan5kg",
    "plusde1kg", "moinsde2kg", "around500g", "min2 kg", "up to5 kg",
    "-2 kg", "1 kg/L", "kg or 1 L", "less than 1 litre", "ton", None, pd.NA,
    # Issue 2035: a partial container or a sized local measure is not a
    # named fraction of a metric unit, whatever word it shares with one.
    "Demi-Yorouba", "Quart-Yorouba", "demi yoruba", "demi baguette", "half bottle",
    "quarter bag", "Half Loaf", "Litre (Quart)", "Kg (Demi)", "demi sac de 50 kg",
    "half kg or more", "2 half kg", "demi-kg x 2", "quart de litre ou plus",
    "half of 1 kg", "Half Kg packet of 2", "quarter-kg bag (2 kg)",
])
def test_an_ambiguous_or_absent_size_is_not_an_exact_conversion(label):
    assert explicit_unit(label) is None
    result = annotate_food(food([label], [2]))
    assert result[["Quantity_iu", "iu", "Quantity_iu_se"]].isna().all().all()
    assert result["iu_source"].item() == "unsupported"


@pytest.mark.parametrize("reader", [annotate_reported, annotate_food])
def test_duplicate_reports_are_positional_and_totals_are_not_factors(reader):
    df = food(
        ["tin", "tin", "Unknown", None, "kg", "litre", "g", "tin"],
        [2, 3, 4, 2, 3, 2, 500, 0],
        Quantity_kg=pd.array([9, 17, 5, 4, 42, 1.8, .5, 0], dtype="Float64"),
        Price=42.5, Derivation=pd.NA, Bill_id=range(8),
    )
    df.attrs.update(country="Example", id_converted=True, details={"flag": "kept"})
    original = df.copy()
    result = reader(df)
    assert not result.index.is_unique
    assert result.attrs == original.attrs
    assert list(result) == [*original.columns, *IU_COLUMNS]
    pd.testing.assert_frame_equal(result[original.columns], original)
    pd.testing.assert_frame_equal(df, original)
    np.testing.assert_allclose(result["Quantity_iu"], [9, 17, 5, 4, 3, 2, .5, 0])
    assert result["iu"].tolist() == ["kg"] * 5 + ["L", "kg", "kg"]
    assert result["iu_source"].tolist() == ["survey_kg"] * 4 + ["exact"] * 3 + ["survey_kg"]
    assert result["iu_rung"].tolist() == (
        ["survey_kg"] * 4 + ["metric_vs_survey_kg", "metric", "metric", "survey_kg"]
    )
    np.testing.assert_allclose(result["Quantity_iu_se"], [np.nan] * 4 + [0, 0, 0, np.nan])


@pytest.mark.parametrize("reader", [annotate_reported, annotate_food])
def test_money_invalid_and_missing_counts_never_mint_a_quantity(reader):
    df = food(
        [" Value ", "Value", "kg", "tin", "g", "L", "kg", "g", "tin", "tin"],
        pd.array([90, 120, None, None, -3, -1, np.inf, 0, 1, 2], dtype="Float64"),
        Expenditure=90, Quantity_kg=[9, 1, None, 8, None, 2, 1, None, -2, np.inf],
    )
    result = reader(df)
    pd.testing.assert_frame_equal(result[df.columns], df)
    zero = result.iloc[7]
    assert (zero["Quantity_iu"], zero["iu"], zero["Quantity_iu_se"]) == (0, "kg", 0)
    other = result.iloc[[0, 1, 2, 3, 4, 5, 6, 8, 9]]
    assert other[["Quantity_iu", "iu", "Quantity_iu_se"]].isna().all().all()
    assert set(other["iu_source"]) == {"unsupported"}
    assert set(other["iu_rung"]) == {"none"}


def test_declared_factors_apply_only_to_mass_and_vetoes_only_to_inference():
    native = food(["Sack", "Sack", "kg", "L", "1/2 L", "Unknown", "Value"], [3] * 7,
                  Quantity_kg=[4, None, None, None, None, None, None])
    result = annotate_food(
        native, no_kg=[("grain", None)],
        unit_kg={"sack": 2, "kg": .75, "L": 42, "1/2 L": 3, "Unknown": 7, "Value": 1},
    )
    np.testing.assert_allclose(result["Quantity_iu"], [4, 6, 2.25, 3, 1.5, np.nan, np.nan])
    assert result["iu_source"].tolist() == [
        "survey_kg", "declared", "declared", "exact", "exact", "unsupported", "unsupported",
    ]
    np.testing.assert_allclose(result["Quantity_iu_se"], [np.nan] * 3 + [0, 0, np.nan, np.nan])


def test_small_float32_rounding_is_not_a_survey_conflict():
    native = food(["g", "g", "g"], [300., 300., 0.],
                  Quantity_kg=np.array([.3, 300., 1e-12], dtype="float32"))
    out = annotate_food(native)
    assert out.iu_rung.tolist() == ["metric", "metric_vs_survey_kg", "metric_vs_survey_kg"]
    assert out.Quantity_iu.tolist() == [.3, .3, 0.]


def test_volumes_with_reported_kg_cannot_anchor_another_units_price():
    native = food(["L", "Bottle (500ml)", "tin"], [1, 2, 3],
                  Expenditure=[10, 20, 60], Quantity_kg=[.9, .75, None])
    # Show why dropping the density shortcut alone cannot enforce this rule.
    raw = T.food_kg_factors(native, volume_as_mass=False)
    assert raw["KgFactorSource"].iloc[-1] == "unit"
    result = annotate_food(native, unit_kg={"L": .9, "Bottle (500ml)": .375})
    assert result["iu"].iloc[:2].tolist() == ["L", "L"]
    np.testing.assert_allclose(result["Quantity_iu"], [1, 1, np.nan])
    assert result["iu_source"].iloc[-1] == "unsupported"


def test_unusable_totals_and_contradictory_labels_supply_no_price_evidence():
    native = food(["kg", "bag", "bag", "L or 1 kg"], [2, 3, 4, 1],
                  Expenditure=[100, 300, 400, 100], Quantity_kg=[8, 0, None, 1])
    result = annotate_food(native)
    assert result["iu_rung"].tolist() == ["metric_vs_survey_kg", "none", "none", "none"]
    np.testing.assert_allclose(result["Quantity_iu"], [2, np.nan, np.nan, np.nan])
    # Even with a good baseline, a known bad survey total is not a request
    # to substitute a price estimate. The other bag still has one.
    updated = native.assign(Quantity_kg=[2, 0, None, 1])
    estimated = annotate_food(updated)
    np.testing.assert_allclose(estimated["Quantity_iu"], [2, np.nan, 8, np.nan])


def test_a_country_mass_override_cannot_anchor_prices_at_the_wrong_scale():
    native = food(["pound", "tin"], [1, 2], Expenditure=[50, 200])
    result = annotate_food(native, unit_kg={"pound": .5})
    assert result["iu_source"].tolist() == ["declared", "unsupported"]
    np.testing.assert_allclose(result["Quantity_iu"], [.5, np.nan])


def priced_reports(n, source):
    """Wave B reports one bag per two kilograms at its own prices."""
    rows = [("A", "h", "bag", "produced", 3, None)] * 2
    for i in range(n):
        rows.extend([
            ("B", str(i), "kg", source, 2, 100),
            ("B", str(i), "bag", source, 4, 400),
        ])
    data = pd.DataFrame(rows, columns=["t", "i", "u", "s", "Quantity", "Expenditure"])
    return data.assign(j="grain").set_index(["t", "i", "j", "u", "s"])


@pytest.mark.parametrize("n,source,rung", [
    (1, "purchased", "unit"), (10, "purchased", "item_unit"),
    (1, "produced", "unit_nonpurchase"), (10, "produced", "item_unit_nonpurchase"),
])
def test_price_equivalents_keep_ladder_rungs_and_wave_slices(n, source, rung):
    native = priced_reports(n, source)
    result = annotate_food(native)
    subset = annotate_food(native, serve_waves=["A"])
    pd.testing.assert_frame_equal(subset, result.iloc[:2])
    assert subset["iu_source"].tolist() == ["price_equivalent"] * 2
    assert subset["iu_rung"].tolist() == [rung] * 2
    assert subset["iu"].tolist() == ["kg"] * 2
    assert subset["Quantity_iu"].tolist() == [6] * 2
    assert subset["Quantity_iu_se"].isna().all()
    assert annotate_food(native.iloc[:2])["Quantity_iu"].isna().all()
    pd.testing.assert_frame_equal(annotate_food(native, serve_waves=[]), result.iloc[:0])


def test_tight_baseline_remains_distinguishable():
    native = priced_reports(5, "purchased")
    # Only three agreeing kg reports, although there are five priced bags.
    kg = native.index.get_level_values("u") == "kg"
    reduced = native.loc[~(kg & native.index.get_level_values("i").isin(["3", "4"]))]
    result = annotate_food(reduced, serve_waves=["A"])
    assert set(result["iu_rung"]) == {"item_unit_tight"}
    assert result["Quantity_iu_se"].isna().all()


def test_inference_can_be_vetoed_for_a_cell_or_disabled_entirely():
    native = priced_reports(10, "purchased")
    for options in ({"no_kg": [(" GRAIN ", " BAG ")]}, {"allow_inferred": False}):
        result = annotate_food(native, **options)
        bag = result.index.get_level_values("u") == "bag"
        assert set(result.loc[bag, "iu_source"]) == {"unsupported"}
        assert result.loc[bag, ["iu", "Quantity_iu", "Quantity_iu_se"]].isna().all().all()
        assert set(result.loc[~bag, "iu_source"]) == {"exact"}


def test_reported_path_never_uses_country_or_price_evidence(monkeypatch):
    def unexpected(*args, **kwargs):
        pytest.fail("A reported-only view must not consult any ladder")

    monkeypatch.setattr(T, "food_kg_factors", unexpected)
    monkeypatch.setattr(T, "_declared_kg_factors", unexpected)
    native = priced_reports(10, "purchased")
    native.attrs["unit_kg"] = {"bag": 7}
    result = annotate_reported(native)
    bag = result.index.get_level_values("u") == "bag"
    assert set(result.loc[bag, "iu_source"]) == {"unsupported"}
    assert set(result.loc[~bag, "iu_source"]) == {"exact"}


@pytest.mark.parametrize("reader", [annotate_reported, annotate_food])
def test_respect_native_columns_and_empty_schema(reader):
    native = food(["g"], [100]).reset_index("u")
    result = reader(native)
    pd.testing.assert_frame_equal(result[native.columns], native)
    assert result["Quantity_iu"].item() == .1
    pd.testing.assert_frame_equal(reader(native.iloc[:0]), result.iloc[:0])
    with pytest.raises(ValueError, match="Quantity_iu"):
        reader(result)
