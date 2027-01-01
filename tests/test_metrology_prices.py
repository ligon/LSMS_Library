"""Within-wave price pooling. All survey examples here are synthetic."""
import numpy as np
import pandas as pd
import pytest

from bench.research import metrology_prices as trial, metrology_uganda as ug


BAG = "Bunch (Medium)"
TREE = (.5, 4., 8.)


def _rows(records):
    data = pd.DataFrame(records, columns=["t", "Region", "District", "v", "role", "u", "value"])
    return data.assign(i=np.arange(len(data)), j="Matoke", y=np.log(data.value))


def _panel():
    return _rows([
        ("I", "a", "x", 1, "B", "Kg", 10),
        ("I", "a", "x", 1, "B", BAG, 48),
        ("I", "a", "x", 1, "S", "Kg", 6),
        ("I", "a", "x", 2, "F", "Kg", 8),
        ("I", "a", "x", 2, "B", "Kg", 13),
        ("I", "a", "y", 1, "F", BAG, 68),
        ("I", "b", "x", 2, "B", "Sack (50 kgs)", 850),
        ("II", "a", "x", 2, "S", BAG, 68),
        ("II", "a", "x", 2, "B", "Kg", 26),
        ("II", "b", "z", 1, "B", BAG, 129),
        ("II", "b", "z", 1, "F", "Kg", 16),
        ("II", "b", "z", 1, "B", "Kg", 17),
        # Unseen local market, district, region, whole wave and a mass target.
        ("I", "a", "x", 3, "B", "Kg", 7),
        ("I", "a", "z", 1, "B", BAG, 99),
        ("I", "c", "x", 1, "B", "Kg", 3),
        ("III", "a", "x", 1, "B", "Kg", 51),
        ("I", "a", "x", 1, "K", BAG, 5),
    ])


@pytest.mark.parametrize("reweight", [False, True])
def test_matches_independent_dummy_regression_on_an_unbalanced_panel(reweight):
    d = _panel()
    learn = d.index < 12
    # Direct parameterization. Every nonsingleton sibling pair has one
    # free difference with opposite signs. No dummies for missing children.
    p = d.role != "K"
    first = p & d.t.eq("I")
    second = p & d.t.eq("II")
    a = d.Region.eq("a")
    sign = a.astype(int) - d.Region.eq("b").astype(int)
    district = d.District.eq("x").astype(int) - d.District.eq("y").astype(int)
    village = d.v.eq(1).astype(int) - d.v.eq(2).astype(int)
    x = np.column_stack([first, second, d.u == BAG, d.role == "S", d.role == "F",
                         first * sign, second * sign, first * a * district,
                         first * a * d.District.eq("x") * village]).astype(float)
    offset = (d.u == "Sack (50 kgs)").to_numpy() * np.log(50.)
    y = d.y.to_numpy() - offset
    # Both members of a pair pay the penalty.
    prior = np.sqrt(2 * np.diag([0.] * 5 + [TREE[0], *TREE]))

    def solve(w):
        return np.linalg.lstsq(np.vstack([x[learn] * w[:, None], prior]),
                               np.r_[y[learn] * w, np.zeros(x.shape[1])], rcond=None)[0]

    b = solve(np.ones(learn.sum()))
    if reweight:
        r = y[learn] - x[learn] @ b
        c = 1.345 * np.median(np.abs(r - np.median(r))) / .6744897501960817
        b = solve(np.sqrt(np.minimum(1., c / np.abs(r))))
    pred = trial._spatial(d, "split")(learn, TREE, reweight=reweight)
    compare = d.t.ne("III")
    np.testing.assert_allclose(pred[compare], (x @ b + offset)[compare], atol=1e-11)
    assert np.isnan(pred[~compare]).all()


@pytest.mark.parametrize("model", ["buyers", "split", "flex_split", "flex_kg"])
def test_wave_currency_shift_and_conversions_are_independent(model):
    d = _panel()
    learn = d.t.ne("III").to_numpy()
    change = (d.t.eq("I") & d.role.ne("K")).to_numpy() * np.log(37.)
    base = trial._spatial(d, model)(learn, TREE)
    moved = trial._spatial(d.assign(y=d.y + change), model)(learn, TREE)
    assert np.isfinite(base[-1]) and np.isnan(base[-2])
    np.testing.assert_allclose(moved, base + change, atol=1e-11, equal_nan=True)


def test_new_siblings_and_absent_prices_borrow_only_observed_ancestors():
    d = _rows([("I", "a", "x", 1, "B", "Kg", 1),
               ("I", "a", "x", 2, "B", "Kg", 16),
               ("I", "a", "x", 3, "B", "Kg", 42),
               ("II", "a", "x", 1, "B", "Kg", 17)])
    learn = d.index < 2
    fit = trial._spatial(d, "buyers")
    # Sibling effects are +/- log(4) / (1 + lambda). An observed
    # singleton at either higher level has no fitted deviation.
    np.testing.assert_allclose(fit(learn, (1., 2., 1.)), np.log([2., 8., 4., np.nan]))
    np.testing.assert_allclose(fit(learn, (1., 2., None)), np.log([4., 4., 4., np.nan]))
    with pytest.raises(ValueError, match="positive"):
        fit(learn, (1., 2., 0.))


def test_no_spurious_scale_from_packages_gaps_or_held_out_factors():
    d = _rows([("I", "a", "x", 1, "S", "Kg", 3),
               ("I", "a", "x", 1, "B", BAG, 45),
               ("I", "b", "x", 1, "B", "Kg", 9),
               ("I", "b", "x", 1, "K", BAG, 4)])
    fit = trial._spatial(d, "split")
    z = fit(d.index != 2, TREE)
    assert np.isfinite(z[:2]).all() and np.isnan(z[2:]).all()
    assert np.isfinite(fit(d.index != 3, TREE)).all()
    assert np.isnan(trial._spatial(d, "kg_only")(d.index != 2, TREE)).all()


def test_price_paths_never_merge_codes_reused_in_other_districts():
    d = _panel()
    d.loc[5, "Region"] = None
    with pytest.raises(ValueError, match="complete"):
        trial._spatial(d, "split")
    nested = trial._paths(d)
    assert 5 not in nested.index
    assert nested.v[0] == nested.v[1]
    assert nested.v[3] != nested.v[6] != nested.v[7]


@pytest.mark.parametrize("model", ["buyers", "flex_kg"])
def test_outer_household_cannot_choose_penalties_or_shift_its_own_prediction(model):
    # Shift every role and wave of the test households, including K.
    d = _panel()
    d = pd.concat([d.assign(i=k, y=d.y + k / 17) for k in range(6)], ignore_index=True)
    d.index = d.index * 2 + 1
    folds = d.i.to_numpy() % 3
    grid = {"flat": (None, None, None), "tree": TREE}
    test = folds == 0
    change = d.assign(y=d.y + test * np.linspace(-10., 10., len(d)))
    first, a = trial._crossfit(d, folds, model, grid)
    other, b = trial._crossfit(change, folds, model, grid)
    pd.testing.assert_frame_equal(a[a.fold == 0], b[b.fold == 0])
    lhs = first.loc[test].add(d.y[test], axis=0)
    rhs = other.loc[test].add(change.y[test], axis=0)
    assert lhs.mae.notna().any()
    pd.testing.assert_frame_equal(lhs, rhs, atol=1e-10)
    n = trial._training_counts(d, folds)
    assert n.iloc[0] == 3 * 4
    broken = folds.copy()
    broken[0] = 1
    with pytest.raises(ValueError, match="household"):
        trial._crossfit(d, broken, model, grid)


def test_country_limit_is_a_joint_wave_fixed_effect_regression():
    d = _panel()
    train = d.index < 12
    flat = trial._spatial(d, "split")(train, (None,) * 3)
    wave = ug._design(d.assign(v="one"), "split")(train)[0]
    np.testing.assert_allclose(flat, wave, equal_nan=True, atol=1e-10)
    with pytest.raises(ValueError, match="one product"):
        trial._spatial(d.assign(j=d.t), "buyers")
    with pytest.raises(ValueError, match="classified"):
        trial._spatial(d.assign(u="unknown"), "buyers")


def test_validation_uses_common_support_and_robust_to_floating_point_ties():
    errors = pd.DataFrame({"a": [0., 10., 0., np.nan], "b": [1., 1., 1., 100.]})
    assert trial._choose(errors) == "b"
    assert trial._choose(errors, "medae") == "a"
    assert trial._choose(pd.DataFrame([[1., 1. - 1.e-15]], columns=["a", "b"])) == "a"
    with pytest.raises(ValueError, match="shared"):
        trial._choose(errors.tail(1))


def test_erhs_converts_grams_and_predicts_an_unobserved_district():
    geo = pd.DataFrame(dict(t="I", v=[1, 2, 3], Region="North",
                            District=["a", "b", "c"])).set_index(["t", "v"])
    food = pd.DataFrame(dict(t="I", i=range(6), v=[1, 1, 1, 2, 2, 2], j="Salt",
                             s="purchased", u=["g", "Kg", "cup"] * 2,
                             Quantity=[500., 2., 1.] * 2, Expenditure=[1., 4., 5., 4., 16., 20.]))
    food = food.set_index(["i", "t", "v", "j", "u", "s"]).join(geo, on=["t", "v"])
    normalized = trial._erhs_rows(food)
    assert normalized.u.tolist() == ["Kg", "Kg", "cup"] * 2
    np.testing.assert_allclose(np.exp(normalized.y), [2., 2., 5., 8., 8., 20.])
    prices, choices = trial._erhs_spatial(food, geo)
    assert set(choices) == {"mae", "medae"}
    assert set(prices.columns) == set(trial.GRID)
    np.testing.assert_allclose(prices.loc[("Salt", "I", 3)], 4.)
    hold, frozen = trial._erhs_spatial(food, geo, validate=False)
    assert not frozen
    pd.testing.assert_frame_equal(prices, hold)


def test_within_scores_compare_geography_even_with_a_wrong_country_level():
    idx = pd.MultiIndex.from_product([["A", "B"], ["I"], range(3)], names=["j", "t", "District"])
    # For each good the second method gets all spatial differences
    # right, despite a large level error. Compare on identical districts.
    e = pd.DataFrame({"flat": [-2., 0., 2., 1., 2., 3.],
                      "tree": [15., 15., 15., -5., -5., np.nan]}, index=idx)
    scores = trial._within(e)
    assert scores.paired.tolist() == [5, 5]
    assert scores.gain.tolist() == pytest.approx([0., 1.])
    assert scores.loc["tree", "mae"] == 0.


def _erhs_panel():
    # Unequal numbers of reports in a panel with absent village-wave pairs.
    villages, purchases = [], []
    for k, wave in enumerate(["I", "II", "III"]):
        for v in range(5):
            village = f"v{v}"
            villages.append((wave, village, "R" + str(v // 3), "D" + str(v // 2)))
            if (k, v) in {(1, 1), (2, 4)}:
                continue
            for h, unit in enumerate(["Kg", "Scoop", "Scoop", "Kg", "Scoop"][:3 + v % 3]):
                price = 10 + k + v ** 2 + h * (4 if unit == "Scoop" else 1)
                purchases.append((f"hh{v}{h}", wave, village, "Barley", "purchased", unit,
                                  1., float(price)))
    geo = pd.DataFrame(villages, columns=["t", "v", "Region", "District"]).set_index(["t", "v"])
    keys = ["i", "t", "v", "j", "s", "u"]
    food = pd.DataFrame(purchases, columns=[*keys, "Quantity", "Expenditure"]).set_index(keys)
    return food.join(geo, on=["t", "v"]), geo


def test_full_unit_hierarchy_reproduces_public_prices_and_borrows_for_new_locations():
    food, geo = _erhs_panel()
    space = [.5, 1.5, 3.]
    time = [1., 2., 4., 8.]
    fit = trial.ll.Metrology.hierarchical_capeau_dercon(
        food, country="EthiopiaRHS", currency="ETB", market="v", unit="kg",
        hierarchy=["Region", "District"], penalties=[(space, time)])
    reference = fit.prices().rename(columns={"good": "j", "market": "v"})
    reference = reference.set_index(trial.race.CELL).price
    specs = {"Barley": dict(space=space, time=time)}
    estimates, _ = trial._erhs_spatial(food, geo, specs=specs, validate=False)
    np.testing.assert_allclose(estimates.free, reference.reindex(estimates.index), atol=1.e-9)
    assert estimates.free.isna().sum() == 2
    assert estimates.local8.notna().all()
    with pytest.raises(ValueError, match="cannot enter validation"):
        trial._erhs_spatial(food, geo, specs=specs)
    changed = geo.copy()
    changed.loc[("II", "v1"), "Region"] = "elsewhere"
    with pytest.raises(ValueError, match="stable"):
        trial._erhs_spatial(food, changed, specs=specs, validate=False)


def test_selected_unit_schedule_is_the_one_used_in_the_local_comparator():
    food, geo = _erhs_panel()
    public, spatial, specs = trial._matched_hcd(food, geo)
    old = trial.race._erhs_prices(food, ["hierarchy"])
    pd.testing.assert_series_equal(public.hierarchy, old.hierarchy.reindex(public.index))
    assert set(specs) == {"Barley"}
    assert spatial.free.count() == len(old)
    # Estimate earlier unit settings on a later slice with no new selection.
    choices = {"flat": "country", "historical": "local8"}
    frozen = trial._selected(spatial, choices)
    np.testing.assert_allclose(frozen.historical, spatial.local8)
    assert frozen.groupby(level="t").flat.nunique().eq(1).all()
    current = trial._public_prices(food, geo, spatial, choices["historical"])
    np.testing.assert_allclose(current.historical, frozen.historical)
    assert current.notna().all().all()
    calibration = trial._public_prices(food, geo, spatial)
    np.testing.assert_allclose(calibration, spatial[list(trial.GRID)], atol=1.e-9)


def test_volume_is_not_mass_and_an_unobserved_wave_has_no_price():
    food, _ = _erhs_panel()
    bad = food.reset_index().assign(u="Litre").set_index(food.index.names)
    with pytest.raises(ValueError, match="volume"):
        trial._erhs_rows(bad)
    d = _rows([("I", "a", "x", 1, "B", "Kg", 3),
               ("II", "a", "x", 1, "K", BAG, 5),
               ("II", "a", "x", 1, "B", "Kg", 4)])
    pred = trial._spatial(d, "flex_kg")(d.index < 2, TREE)
    np.testing.assert_allclose(np.exp(pred), [3., 5., np.nan], equal_nan=True)


def test_local_evidence_uses_the_quote_grain_and_only_paired_targets():
    food, _ = _erhs_panel()
    food = food[(food.index.get_level_values("t") == "I") &
                ((food.index.get_level_values("v") == "v0") |
                 (food.index.get_level_values("u") == "Scoop"))]
    index = pd.MultiIndex.from_tuples([("Barley", "I", "R0", "D0"),
                                        ("Barley", "I", "R0", "D1"),
                                        ("Barley", "I", "R1", "D3"),
                                        ("Barley", "II", "R0", "D0")], names=trial.race.DISTRICT)
    errors = pd.DataFrame({"a": [1., 2., 3., np.nan], "b": 0.}, index=index)
    groups = trial._evidence(food, errors)
    assert groups["stated weight"].a.tolist() == [1.]
    assert groups["only packages"].a.tolist() == [2.]
    assert groups["no purchase"].a.tolist() == [3.]


def test_market_check_separates_native_prices_from_weight_and_price_per_kg():
    from bench.research import metrology_sales as sales

    first, last = trial.race.NIGER_WAVES
    food = pd.DataFrame(dict(t=[first, last, last], i=[1, 2, 3], area="R/Urban",
                             j="Mil", u=[sales.WHOLE, sales.WHOLE, "Kg"], s="purchased",
                             Region="R", Quantity=1., Expenditure=[6., 10., 5.]))
    food = food.set_index(["t", "i", "area", "j", "u", "s"])
    ref = pd.DataFrame(dict(j=["Mil"], Region="R", Rural="Urban", price=5.,
                            mass=2., native=10.)).set_index(trial.race.STRATUM)
    grid = {"flat": (None, None), "area": (.5, 4.)}
    early = trial._niger_errors(food.iloc[:1], None, ref, first, None, grid)
    assert early["price"].isna().all().all()
    assert early["mass"].isna().all().all()
    np.testing.assert_allclose(early["native"], np.log(6. / 10.), atol=1.e-12)
    other = ref.reset_index().assign(Rural="Rural").set_index(trial.race.STRATUM)
    absent = trial._niger_errors(food.iloc[:1], None, other, first, None, grid)
    np.testing.assert_allclose(absent["native"], early["native"], atol=1.e-12)
    assert absent["price"].isna().all().all()
    actual = trial._niger_errors(food, None, ref, last, None, grid)
    for errors in actual.values():
        np.testing.assert_allclose(errors, 0., atol=1.e-12)
