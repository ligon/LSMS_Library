"""Synthetic checks on the paired comparison. No survey data required."""
import numpy as np
import pandas as pd
import pytest

from bench.research import metrology_race as race


def test_one_denominator_for_accuracy_but_separate_coverage():
    frame = pd.DataFrame({"local": [-1., 0., 2., np.nan],
                          "hierarchy": [1., 1., 1., 100.]},
                         index=pd.Index(["a", "b", "b", "c"], name="place"))
    scores = race._scores(frame)
    assert scores.supported.tolist() == [3, 4]
    assert scores.paired.tolist() == [3, 3]
    assert scores.medae.tolist() == [1., 1.]
    assert scores.mae.tolist() == [1., 1.]
    assert scores.signed.tolist() == [0., 1.]
    assert scores.mad.tolist() == [1., 0.]
    sensitivity = race._paired(frame, "place").loc["local"]
    assert sensitivity.groups == 2 and sensitivity.ties == 2
    assert sensitivity.omit_min == sensitivity.omit_max == 0


def test_prices_use_exactly_one_quote_per_district_and_the_same_villages():
    villagers = pd.MultiIndex.from_product([["food"], ["y"], list("abcd")], names=race.CELL)
    pred = pd.DataFrame({"local": [1., 4., np.nan, np.nan],
                         "pooled": [2., 8., 100., 6.]}, index=villagers)
    geo = pd.DataFrame({"Region": "region", "District": list("xxxyy")},
                       index=pd.MultiIndex.from_product([["y"], list("abcde")], names=["t", "v"]))
    quotes = geo.reset_index().assign(j="food", u="Kg", Price=[2., 2., 2., 3., 3.])
    quotes = quotes.set_index(["t", "v", "j", "u"])[["Price"]]
    errors = race._district_errors(pred, quotes, geo)
    assert len(errors) == 2
    # The pooled-only village c must not affect the common price for x.
    np.testing.assert_allclose(errors.local, [0., np.nan], atol=1e-14)
    np.testing.assert_allclose(errors.pooled, np.log([2., 2.]))
    quotes.iloc[2, 0] = 5.
    with pytest.raises(ValueError, match="Conflicting quotes"):
        race._district_errors(pred, quotes, geo)


def test_purchases_drop_survey_weights_and_disputed_unit_labels():
    t = ["1994a"] * 7 + ["1995"]
    u = ["Kg", "litre", "31", "Unknown", "Value", "Sini", "Efigne", "Efigne"]
    reports = pd.DataFrame(dict(t=t, v="a", j="Coffee", u=u, i=list(range(8)), s="purchased",
                                Quantity=1., Expenditure=4., Quantity_kg=999.))
    reports = reports.set_index(["i", "t", "v", "j", "u", "s"])
    geo = pd.DataFrame({"Region": "R", "District": "W"},
                       index=pd.MultiIndex.from_product([sorted(set(t)), ["a"]], names=["t", "v"]))
    subset = race._purchases(reports, geo, ["Coffee"], erhs=True)
    assert subset.index.get_level_values("i").tolist() == [0, 5, 7]
    assert list(subset.columns) == ["Quantity", "Expenditure", "Region", "District"]


def _paired_purchases():
    # Identical households in two rounds, a new price each round, fixed 3 kg vessel.
    rows = [(t, str(i), u, p * units)
            for t, p in zip(race.NIGER_WAVES, [2., 10.])
            for i in range(10)
            for u, units in [("Kg", 1), (race.WHOLE, 3), ("Tiya (Demi)", 1.5)]]
    return (pd.DataFrame(rows, columns=["t", "i", "u", "Expenditure"])
            .assign(v="a", j="food", Quantity=1., s="purchased", Region="R", District="W")
            .set_index(["i", "t", "v", "j", "u", "s"]))


def test_outer_fold_counts_training_anchors_only_and_checks_all_methods():
    food = _paired_purchases()
    metric = food.index.get_level_values("u") == "Kg"
    errors, n = race._holdouts(food, 2026, metric)
    assert errors.index.identical(food.index)
    assert list(errors.columns) == list(race.METHODS)
    np.testing.assert_array_equal(n, 8)
    np.testing.assert_allclose(errors, 0., atol=1e-12)


def test_paired_panel_retains_provenance_and_excludes_reconstructed_bills():
    native = _paired_purchases().drop(columns=["Region", "District"]).assign(Quantity_kg=999.)
    native["Derivation"] = pd.Series(pd.NA, index=native.index, dtype="string")
    native.iloc[-3, native.columns.get_loc("Derivation")] = (
        "Niger::food_acquired::flagged-purchase-local-median")
    native.iloc[-3, native.columns.get_loc("Expenditure")] = 1e6
    geo = pd.DataFrame({"Region": "R", "Rural": "Rural"},
                       index=pd.MultiIndex.from_product([race.NIGER_WAVES, ["a"]], names=["t", "v"]))
    food = race._purchases(native, geo, ["food"])
    assert "Quantity_kg" not in food and "Derivation" in food
    food = food.assign(area="R/Rural").set_index("area", append=True)
    predictions = race._tiya_predictions(food)
    np.testing.assert_allclose(predictions["price"], 10., atol=1e-12)
    np.testing.assert_allclose(predictions["mass"], 3., atol=1e-12)


def test_market_reference_uses_whole_tiya_in_grams_and_matching_price():
    raw = pd.DataFrame({
        "produit__id": [7, 7, 7, 7, 7, 7, 8, 95, 140],
        "region": "Tillaberi", "milieu": "Urbain",
        "variete__lab": ["Mil en Tiya"] * 5 + ["Mil en sac", "Sorgho en Tiya",
                                                "Poivron sec en Tiya", "Piment en poudre en Tiya"],
        "unite": ["g", "g", "Kg"] + ["g"] * 6,
        "quantite1": [2500., 2000., 2., 0., 10., 5000., 1., 2., 3.],
        "prix1": [500., 500., 20., 5., 0., 500., 5., 1., 1.],
    })
    lots = race._lots(raw, {7: "Mil", 95: "Poivron frais", 140: "Piment séché"})
    assert len(lots) == 2
    assert lots.Rural.eq("Urban").all() and lots.Region.eq("Tillabéri").all()
    np.testing.assert_allclose(lots.mass, [2.5, 2.])
    np.testing.assert_allclose(lots.price, [200., 250.])


def test_missing_local_estimates_remain_missing_and_logs_have_prediction_sign():
    food = _paired_purchases().assign(area="R/Rural").set_index("area", append=True)
    # The second round has no stated size. The first has both types.
    second = food.index.get_level_values("t") == race.NIGER_WAVES[-1]
    metric = food.index.get_level_values("u") == "Kg"
    fit = race._tiya_predictions(food[~(second & metric)])
    ref = pd.DataFrame({"j": "food", "Region": "R", "Rural": ["Urban", "Rural"],
                        "mass": 1.5, "price": 20.}).set_index(race.STRATUM)
    for target, expected in [("mass", np.log(2.)), ("price", -np.log(2.))]:
        actual = race._tiya_errors(fit, ref, target)
        assert actual.index.identical(ref.index)
        assert actual.loc[("food", "R", "Urban")].isna().all()
        assert actual.local.isna().all()
        np.testing.assert_allclose(actual.drop(columns="local").iloc[1], expected, atol=1e-12)


def test_one_reference_per_national_product_unit_rejects_ambiguous_sizes():
    rows = [("A", "basket", 3.), ("B", "basket", 3.),
            ("A", "sack", 5.), ("B", "sack", 50.), ("A", "Kg", 1.)]
    native = (pd.DataFrame(rows, columns=["v", "u", "Quantity_kg"])
              .assign(Quantity=1., j="grain", s="purchased", t="2021-22", i="1")
              .set_index(["t", "i", "v", "j", "u", "s"]))
    last = native[["Quantity"]].set_index(native.index.get_level_values("v").rename("area"),
                                          append=True)
    idx = pd.MultiIndex.from_product([["grain"], ["A", "B"], ["basket", "sack"]],
                                     names=["good", "market", "u"])
    equivalents = pd.DataFrame({"local": [3., 1., np.nan, 1.],
                                "hierarchy": [6., 1., 90., 1.]}, index=idx)
    scored = race._weight_schedule(native, last, equivalents)
    assert scored.index.tolist() == [("grain", "basket")]
    np.testing.assert_allclose(scored.iloc[0], [0., np.log(2.)], atol=1e-12)


def test_no_comparison_on_disjoint_locations():
    idx = pd.MultiIndex.from_product([["grain"], ["A", "B"]], names=["j", "market"])
    pred = pd.DataFrame({"first": [1., np.nan], "second": [np.nan, 3.]}, index=idx)
    with pytest.raises(ValueError, match="No common locations"):
        race._same_locations(pred, ["j"])
