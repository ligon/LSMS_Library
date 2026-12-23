"""Independent checks for the Niger producer-sale comparison."""
import numpy as np
import pandas as pd

from bench.research import metrology_sales as trial


def test_screen_requires_matching_sold_package_and_grain_form():
    first, last = trial.NIGER_WAVES
    sack = "Sac de 50 kg"
    # Same harmonized state, several raw states, a sale at farm level
    # with no corroborating harvest, and two distinct nominal sacks.
    crops = pd.DataFrame(dict(
        i=range(10), t=[first]*3 + [last]*7, v="1", crop="Mil",
        u=["Tiya"]*3 + ["Unknown", "Kg", "Tiya", "Tiya", "Tiya", sack, sack],
        Unit_sold=["Tiya"]*5 + [None, "Tiya", "Tiya", sack, sack],
        condition="shelled", Condition_sold=["shelled"]*6 + [None] + ["shelled"]*3,
        condition_native=["Grain", "Décortiqué", "Grain"] + [None]*7,
        condition_sold_native=["Grain", "Grain", "Décortiqué"] + [None]*7,
        Quantity_sold=pd.array([1.]*7 + [None, 2., 2.], dtype="double[pyarrow]"),
        Value_sold=20., Quantity_sold_kg=[None]*8 + [100., 50.], Quantity_kg=1e6,
        Derivation=pd.array(["source"] + [None]*9, dtype="string"),
    )).set_index(["i", "t", "v", "crop", "u", "condition"])
    geo = pd.DataFrame({"Region": "R", "Rural": "Urban"},
                       index=pd.MultiIndex.from_product([[first, last], ["1"]], names=["t", "v"]))
    a = trial._sales(crops, geo)
    assert a.index.get_level_values("i").tolist() == [0, 8, 9]
    assert not {"Quantity_kg", "Quantity_sold_kg"} & set(a)
    assert a.Derivation.dropna().tolist() == ["source"]
    assert trial._targets(a).u.tolist() == [trial.WHOLE, sack, sack]
    assert trial._targets(a, shared_tiya=False).u.tolist() == ["Tiya (crop)", sack, sack]
    kept = trial._sacks(crops, a)
    assert kept.index.get_level_values("i").tolist() == [0, 8]


def test_independent_product_medians_and_relative_errors_need_common_areas():
    food = pd.DataFrame(dict(t=trial.YEAR, u=[trial.WHOLE, "Tiya (Demi)"], j="Mil",
                             Region=["A", "B"], Rural="Rural")).set_index(["t", "j", "u"])
    lots = pd.DataFrame(dict(j="Mil", Region=["A", "A", "B"], Rural="Rural",
                             price=[3., 2., 8.], mass=[1., 5., 9.], prix1=[3., 10., 72.]))
    ref = trial._reference(food, lots)
    assert len(ref) == 1
    assert ref.iloc[0].to_dict() == dict(price=2.5, mass=3., native=6.5, reports=1)
    errors = pd.DataFrame(dict(a=[-1., 1., 30., 11., 11.], b=[0., 0., np.nan, 3., 5.]),
                          index=pd.Index(["x", "x", "x", "y", "y"], name="j"))
    np.testing.assert_allclose(trial._spatial(errors), [[-1, 0], [1, 0], [0, -1], [0, 1]])


def test_missing_cluster_buyers_use_other_sellers_and_never_invent_a_weight():
    good = "Niébé/Haricots secs"
    prices = np.arange(10., 20.)
    buyers = pd.DataFrame(dict(t=trial.YEAR, i=range(10), v=range(10), j=good,
                               u=trial.WHOLE, s="purchased", Region="region",
                               Quantity=2., Expenditure=2*prices))
    sellers = pd.DataFrame(dict(t=trial.YEAR, i=range(10, 20), v=range(10), crop=good,
                                Region="region", Unit_sold="Tiya",
                                Quantity_sold=5., Value_sold=5*prices*.75))
    # Cluster 0 has no independent seller when its buyer is held out.
    sellers.loc[0, "i"] = 0
    food = buyers.set_index(["t", "i", "v", "j", "u", "s"])
    sales = sellers.set_index(["t", "i", "v", "crop"])
    errors = trial._cluster_check(food, sales)
    assert errors.region.notna().sum() == 10
    assert errors.loc["0"].drop("region").isna().all()
    common = errors.dropna()
    assert len(common) == 9
    np.testing.assert_allclose(common.raw_sales, np.log(.75), atol=1e-12)
    np.testing.assert_allclose(common[["constant", "varying", "blend"]], 0., atol=1e-12)
    assert trial._sale_weight(food, sales.assign(Value_sold=1.)) == 0.


def test_outer_household_split_covers_each_buyer_and_both_rounds_once():
    buyers, sellers = [], []
    for t, p in zip(trial.NIGER_WAVES, [3., 4.]):
        for i in range(12):
            kg = i % 2 == 0
            buyers.append((t, i, "Kg" if kg else trial.WHOLE, p if kg else 2*p))
            sellers.append((t, i, "Tiya" if kg else "Kg", p if kg else p/2))
    food = pd.DataFrame(buyers, columns=["t", "i", "u", "Expenditure"])
    food = food.assign(j="Mil", s="purchased", Region="R", area="R/Urban", Quantity=1.)
    sales = pd.DataFrame(sellers, columns=["t", "i", "Unit_sold", "Value_sold"])
    sales = sales.assign(crop="Mil", Region="R", area="R/Urban", Quantity_sold=1.)
    food = food.set_index(["t", "i", "area", "j", "u", "s"])
    sales = sales.set_index(["t", "i", "area", "crop"])
    errors = trial._holdouts(food, sales)
    assert errors.index.identical(food.index)
    assert list(errors.columns) == list(trial.GAPS)
    np.testing.assert_allclose(errors, 0., atol=1e-12)


def test_earlier_targets_keep_kg_quotes_and_ratios_separate():
    # The second cluster has one quote only. Two votes for the first
    # cluster would make the price too low. Rural has no quotes at all.
    quotes = pd.DataFrame(dict(t="2018-19", v=["1", "1", "2", "1"], j="Mil",
                               u=[trial.WHOLE]*3 + ["Kg"], obs=[1, 2, 1, 1],
                               Quantity=1, Price=[8., 12., 30., 15.])).set_index(
        ["t", "v", "j", "u", "obs"])
    geo = pd.DataFrame(dict(t="2018-19", v=["1", "2"], Region="Tillabéri", Rural="Urban"))
    geo = geo.set_index(["t", "v"])
    weights = pd.DataFrame(dict(
        annee=[2018, 2018, 2021, 2018], produit="Mil", unite="Tiya",
        taille=["Entier"]*3 + ["Demi"], mu=[2000., 3000., 7000., 1000.],
        strate=["TillaberyUrbain", "TillaberyRural", "TillaberyUrbain", "TillaberyUrbain"]))
    early = trial._earlier_targets(quotes, geo, weights)
    assert early.loc["Mil", "Tillabéri", "Urban"].to_dict() == dict(
        mass=2., native=20., price=10., direct=15.)
    assert early.loc["Mil", "Tillabéri", "Rural"].dropna().to_dict() == dict(mass=3.)


def test_refit_uses_buyer_amounts_with_coded_and_inferred_sizes_only():
    # One reported kg and a reported pair of baskets. The large held-out
    # purchase cannot move the intercept. Sellers identify kg per basket.
    buyers = pd.DataFrame(dict(t=trial.YEAR, i=range(3), j="Mil", u=["Kg", trial.WHOLE, "Kg"],
                               s="purchased", Region="R", area="R/Urban", Quantity=[1., 2., 1.],
                               Expenditure=[20., 120., 1e6]))
    food = buyers.set_index(["t", "i", "area", "j", "u", "s"])
    sellers = pd.DataFrame(dict(t=trial.YEAR, i=[3, 4], crop="Mil", Unit_sold=["Kg", "Tiya"],
                                Region="R", area="R/Urban", Quantity_sold=1.,
                                Value_sold=[10., 30.]))
    sales = sellers.set_index(["t", "i", "area", "crop"])
    holdout = pd.Series([False, False, True], index=food.index)
    fit = trial._fit(food, sales, "constant", holdout=holdout, penalties=[(None, None)])
    np.testing.assert_allclose(trial._buyer_prices(fit, trial.YEAR), [20.])
