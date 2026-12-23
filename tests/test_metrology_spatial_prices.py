"""Spatial HCD at the public boundary, metrology-spatial-prices §§3–5."""
import numpy as np
import pandas as pd
import pytest
from sklearn.model_selection import GroupKFold

from lsms_library import Metrology


def _food(rows):
    data = pd.DataFrame(rows, columns=["v", "t", "i", "u", "Quantity", "Expenditure"])
    return data.assign(j="rice", s="purchased", line=np.arange(len(data))).set_index(
        ["t", "v", "i", "j", "u", "s", "line"])


def _fit(food, price=(1.,), penalties=((None, None),), **options):
    return Metrology.hierarchical_capeau_dercon(
        food, country="X", currency="C", unit="kg", penalties=penalties,
        price_penalties=price, **options)


def _targets(*rows):
    targets = pd.DataFrame(rows, columns=["market", "t"])
    return targets.assign(country="X", period=targets.t, currency="C", good="rice", unit="kg",
                          stage="retail", form="as_reported", lot=1.)


def _choice(result):
    decision, = result.manifest["options"]["selection"]
    return decision


def test_spatial_prices_match_joint_dummies_on_unbalanced_unit_panel():
    # All four markets by period contain baskets. The incidence path
    # a–I–b–II–c has no cycle, so every interaction must be zero.
    food = _food([
        ("a", "I", 1, "kg", 1., 10.), ("a", "I", 2, "g", 500., 6.),
        ("a", "I", 3, "basket", 2., 70.), ("b", "I", 4, "basket", 1., 86.),
        ("b", "I", 5, "kg", 2., 40.), ("b", "II", 4, "kg", 1., 29.),
        ("b", "II", 6, "basket", 1., 107.), ("c", "II", 7, "basket", 1., 187.),
    ])
    # Eliminate both sibling sums and the sum over time by hand.
    geo = np.array([[1., 0.], [0., 1.], [-1., -1.]])

    def design(v, t):
        sign = 1. if v == ("a" if t == "I" else "b") else -1.
        wave = np.array([t == "I", t == "II"], dtype=float)
        return np.r_[wave, sign * wave], np.r_[1., geo["abc".index(v)], 1. if t == "I" else -1.]

    rows, y = [], []
    for r in food.reset_index().itertuples():
        x, u = design(r.v, r.t)
        rows.append(np.r_[x, u * (r.u == "basket")])
        offset = .001 if r.u == "g" else 1.
        y.append(np.log(r.Expenditure / r.Quantity / offset))
    penalty = np.zeros((6, 8))
    penalty[:2, 2:4] = np.eye(2) * np.sqrt(2 * .8)
    penalty[2:5, 5:7] = geo * np.sqrt(.7)
    penalty[-1, -1] = np.sqrt(2 * 1.5)
    coef = np.linalg.lstsq(np.vstack([rows, penalty]),
                           np.r_[y, np.zeros(len(penalty))], rcond=None)[0]
    settings = dict(price=(.8,), penalties=[(.7, (1.5, .3))])
    fit = _fit(food, **settings)
    basket = fit.conversions().query("u == 'basket'")
    assert len(basket) == 4
    for item in basket.itertuples():
        x, u = design(item.market, item.period)
        assert np.log(item.anchor_price) == pytest.approx(x @ coef[:4], abs=1e-12)
        assert np.log(item.price_equivalent) == pytest.approx(u @ coef[4:], abs=1e-12)
        assert item.factor_status == "price_equivalent_only"
    assert fit.prices().price_n.sum() == len(food)
    assert fit.prices().price_anchor_n.eq(4).all()

    # Multiplying every bill in just one period affects only its intercept.
    shifted = food.copy()
    shifted.loc[shifted.index.get_level_values("t") == "II", "Expenditure"] *= 23
    other = _fit(shifted, **settings)
    prices = fit.prices()
    np.testing.assert_allclose(other.prices().price / prices.price,
                               np.where(prices.period.eq("II"), 23., 1.), atol=1e-11)
    np.testing.assert_allclose(other.conversions().query("u == 'basket'").price_equivalent,
                               basket.price_equivalent, atol=1e-11)


def test_missing_paths_use_trained_ancestors_without_changing_support(tmp_path):
    food = _food([(v, "I", i, "kg", 1, price)
                  for i, (v, price) in enumerate(zip("abcd", [100, 400, 25, 25]))])
    food["region"] = list("AABB")
    targets = _targets(("a", "I"), ("e", "I"), ("f", "I"), ("e", "II"))
    targets["region"] = list("AACA")
    options = dict(price=(2., 1.), hierarchy=["region"])
    original = _fit(food, **options)
    fit = _fit(food, price_targets=targets, **options)
    prices = fit.prices().set_index(["market", "period"])
    assert len(prices) == 7
    assert fit.manifest["evidence_id"] == original.manifest["evidence_id"]
    assert fit.manifest["options"] == original.manifest["options"]
    assert len(fit.measurements("food_acquired", role="acquisition")) == len(food)
    assert prices.price_n.sum() == 4
    assert prices.loc[("e", "I"), "price_n"] == 0
    assert prices.loc[("e", "I"), "price_anchor_n"] == 4
    assert tuple(prices.loc[("e", "I"), "price_places"]) == tuple("abcd")
    assert tuple(prices.loc[("e", "I"), "price_periods"]) == ("I",)
    assert prices.loc[("e", "II"), "price_status"] == "unsupported"
    assert pd.isna(prices.loc[("e", "II"), "price"])
    national = np.sqrt(200 * 25)
    regional = np.sqrt(national * 200)
    assert prices.loc[("f", "I"), "price"] == pytest.approx(national)
    assert prices.loc[("e", "I"), "price"] == pytest.approx(regional)
    assert prices.loc[("a", "I"), "price"] == pytest.approx(regional / np.sqrt(2))
    path = tmp_path / "pooled.json"
    fit.save(path)
    reopened = Metrology.open(path, expected_id=fit.fit_id)
    pd.testing.assert_frame_equal(fit.prices(), reopened.prices())
    requests = targets.drop(columns="region")
    assert reopened.prices(requests).price.notna().sum() == 3


def test_anchors_follow_unpenalized_roots_and_ineligible_bills_are_only_targets():
    food = _food([
        ("a", "I", 1, "kg", 1., 40.), ("b", "I", 2, "basket", 1., 80.),
        ("c", "II", 3, "basket", 1., 120.), ("d", "II", 4, "kg", 1., 1.e6),
        ("e", "III", 5, "jar", 1., 17.), ("f", "IV", 4, "kg", 1., 300.),
    ])
    held = pd.Series(False, index=food.index)
    held.iloc[-1] = True
    fit = _fit(food, price=(None,), holdout=held)
    prices = fit.prices().set_index("market")
    assert prices.loc["d", "price_n"] == 0
    assert prices.loc["d", "price_anchor_n"] == 1
    assert tuple(prices.loc["d", "price_periods"]) == ("I", "II")
    np.testing.assert_allclose(prices.loc[list("abcd"), "price"], [40., 40., 60., 60.])
    assert prices.loc["e", "price_status"] == "unanchored"
    assert prices.loc["f", "price_status"] == "unsupported"
    assert prices.loc[["e", "f"], "price"].isna().all()
    jars = fit.conversions().query("u == 'jar'").set_index("market")
    assert jars.loc["e", "native_price"] == pytest.approx(17.)
    assert pd.isna(jars.loc["b", "native_price"])
    assert jars.price_equivalent.isna().all()
    alone = _fit(food, price=None, holdout=held)
    assert alone.prices().price.notna().sum() == 1
    assert "price_penalties" not in alone.manifest["options"]
    assert "price_selection" not in _choice(alone)


def _weighings():
    rows, totals = [], []
    for wave, multiplier in (("I", 1.), ("II", 1.2)):
        for area, price, size in (("a", 10., 2.), ("b", 50., 5.)):
            for home in range(6):
                i = area + str(home)
                count = home + 1
                level = price * multiplier * (1 + .02 * home)
                rows.append((area, wave, i, "kg", 1., level))
                rows.append((area, wave, i, "basket", count, level * count * size))
                totals.extend([np.nan, count * size])
    food = _food(rows)
    return food, pd.Series(totals, index=food.index)


def test_physical_score_can_use_a_package_without_a_local_price():
    food = _food([("a", "I", 1, "kg", 1., 10.), ("a", "I", 1, "bag", 2., 60.),
                  ("b", "I", 2, "bag", 2., 40.)])
    totals = pd.Series([np.nan, 6., 4.], index=food.index)
    fit = _fit(food, price=None, penalties=[(None, None), (.3, .6)], folds=2,
               criterion="physical_quantities", validation_quantities=totals)
    # Only the first household can anchor a bag. It predicts 6 kg for the
    # second household's two bags, even with no training purchases in b.
    choice = _choice(fit)
    assert choice["reports"] == choice["errors"] == 1
    for score in choice["scores"]:
        assert score["mae"] == pytest.approx(np.log(6. / 4.))

    held = pd.Series([False, False, True], index=food.index)
    refit = _fit(food, price=None, holdout=held)
    view = refit.measurements("food_acquired", role="acquisition")
    assert view.iloc[1].price_equivalent == pytest.approx(3.)
    assert view.iloc[2].price_status == "unsupported"
    assert pd.isna(view.iloc[2].equivalent_quantity)


def test_nested_price_and_quantity_scores_match_independent_refits():
    food, totals = _weighings()
    groups = pd.Series(food.index.get_level_values("i"), index=food.index)
    units = [(None, None), (.01, None)]
    prices = [(None,), (.05,), (12.,)]
    options = dict(penalties=units, validation_quantities=totals, criterion="physical_quantities",
                   folds=3, groups=groups, loss="medae", price_loss="mae")
    result = _fit(food, price=prices, **options)
    unit = _choice(result)
    price = unit["price_selection"]
    assert unit["selected"] == 1
    assert unit["reports"] == unit["errors"] == 24
    assert price["reports"] == price["errors"] == 24
    assert price["selected"] == 1
    assert price["reason"] == unit["reason"] == "cross_validation"
    assert result.manifest["options"]["price_loss"] == "mae"

    # Rebuild every outer training set. The unit choice for a price
    # fold must use only households in that fold's training partition.
    price_errors = [[] for _ in prices]
    unit_errors = [[] for _ in units]
    for fold, (_, check) in enumerate(GroupKFold(3).split(food, groups=groups)):
        holdout = pd.Series(False, index=food.index)
        holdout.iloc[check] = True
        for j, schedule in enumerate(prices):
            fresh = _fit(food, price=schedule, holdout=holdout, **options)
            assert price["unit_choices"][fold] == _choice(fresh)["selected"]
            view = fresh.measurements("food_acquired", role="acquisition")
            metric = totals.isna().to_numpy() & holdout.to_numpy()
            price_errors[j].extend(-np.log(view.check_ratio[metric]))
        for j, pair in enumerate(units):
            free = _fit(food, price=None, penalties=[pair], holdout=holdout, groups=groups)
            view = free.measurements("food_acquired", role="acquisition")
            native = totals.notna().to_numpy() & holdout.to_numpy()
            unit_errors[j].extend(np.log(view.equivalent_quantity[native].to_numpy()
                                         / totals[native].to_numpy()))
    for ref, selected in ((price_errors, price), (unit_errors, unit)):
        for errors, score in zip(ref, selected["scores"]):
            errors = np.asarray(errors)
            assert score["mae"] == pytest.approx(np.abs(errors).mean(), abs=1e-12)
            assert score["medae"] == pytest.approx(np.median(np.abs(errors)), abs=1e-12)
            assert score["median_error"] == pytest.approx(np.median(errors), abs=1e-12)
            mad = np.median(np.abs(errors - np.median(errors)))
            assert score["mad"] == pytest.approx(mad, abs=1e-12)
    view = result.measurements("food_acquired", role="acquisition")
    assert view.physical_quantity[totals.notna().to_numpy()].isna().all()


@pytest.mark.parametrize("unit, expected", [(None, 0), ("kg", 1)])
def test_price_fold_cannot_lend_its_dimension_vote_to_the_inner_fit(unit, expected):
    from sklearn.model_selection import KFold

    food = _food([
        ("a", "I", 1, "kg", 1., 100.),
        ("a", "I", 1, "basket", 1., 10.), ("a", "I", 1, "tin", 1., 10.),
        ("a", "I", 2, "basket", 1., 10.), ("a", "I", 2, "tin", 1., 10.),
        ("b", "I", 2, "basket", 1., 10.), ("b", "I", 2, "tin", 1., 90.),
        ("d", "I", 3, "kg", 1., 30.),
    ])
    options = dict(unit=unit, country="X", currency="C", folds=2,
                   criterion="unit_contrasts", penalties=[(None, None), (.01, None)])
    result = Metrology.hierarchical_capeau_dercon(
        food, price_penalties=[(None,), (1.,)], price_criterion="masked_prices", **options)
    price = _choice(result)["price_selection"]
    assert price["reports"] == 2
    # Holding out d leaves one metric buyer in a. Excluding that buyer
    # in the inner fold removes the last vote for kg unless supplied.
    homes = np.array([1, 3])
    for fold, (_, test) in enumerate(KFold(2, shuffle=True, random_state=0).split(homes)):
        held = pd.Series(food.index.get_level_values("i").isin(homes[test]), index=food.index)
        explicit = Metrology.hierarchical_capeau_dercon(food, holdout=held, **options)
        assert price["unit_choices"][fold] == _choice(explicit)["selected"]
        if 3 in homes[test]:
            assert price["unit_choices"][fold] == expected


@pytest.mark.parametrize("units", [[(None, None)], [(None, None), (.01, None)]])
def test_mixed_units_can_enter_a_price_fold_but_stay_out_of_final_prices(units):
    from sklearn.model_selection import KFold

    food = _food([
        ("a", "I", 1, "kg", 1., 10.), ("b", "I", 2, "kg", 1., 20.),
        ("c", "I", 3, "kg", 1., 10.), ("a", "I", 4, "basket", 1., 50.),
        ("b", "I", 5, "basket", 1., 100.), ("c", "I", 6, "basket", 1., 500.),
        ("a", "I", 1, "L", 1., 4.),
    ])
    options = dict(country="X", currency="C", penalties=units,
                   price_criterion="masked_prices", folds=3)
    schedules = [(None,), (.2,)]
    result = Metrology.hierarchical_capeau_dercon(food, price_penalties=schedules, **options)
    summary = result.manifest["options"]
    kg, = [item for item in summary["selection"] if item["unit"] == "kg"]
    price = kg["price_selection"]
    assert price["reports"] == 3
    assert "basket" not in set(result.conversions().u)
    for schedule, score in zip(schedules, price["scores"]):
        errors = []
        for fold, (_, test) in enumerate(KFold(3, shuffle=True, random_state=0).split(list("abc"))):
            i = int(test[0])
            hold = pd.Series(food.index.get_level_values("i") == i + 1, index=food.index)
            check = Metrology.hierarchical_capeau_dercon(
                food, price_penalties=schedule, holdout=hold, **options)
            chosen, = [r for r in check.manifest["options"]["selection"] if r["unit"] == "kg"]
            assert price["unit_choices"][fold] == chosen["selected"]
            p = check.prices().query("unit == 'kg'").set_index("market")
            errors.append(np.log(p.at["abc"[i], "price"] / [10., 20., 10.][i]))
        assert score["mae"] == pytest.approx(np.abs(errors).mean(), abs=1e-12)
    assert summary["tuning_only"] == 3 and summary["observations"] == 4


def test_training_override_does_not_admit_flagged_bills_or_measured_totals_to_cv():
    food, totals = _weighings()
    food["Derivation"] = None
    food.iloc[:2, food.columns.get_loc("Derivation")] = (
        "Niger::food_acquired::flagged-purchase-local-median")
    options = dict(eligible=pd.Series(True, index=food.index), folds=3,
                   criterion="physical_quantities", penalties=[(None, None), (.01, None)],
                   price=[(None,), (.05,), (12.,)])
    base = _fit(food, validation_quantities=totals, **options)
    changed = totals.copy()
    changed.iloc[1] *= 1.e6
    other = _fit(food, validation_quantities=changed, **options)
    assert _choice(base)["reports"] == _choice(base)["price_selection"]["reports"] == 23
    assert other.fit_id == base.fit_id

    options["validate_non_donors"] = True
    checked = _fit(food, validation_quantities=totals, **options)
    altered = _fit(food, validation_quantities=changed, **options)
    assert _choice(checked)["reports"] == _choice(checked)["price_selection"]["reports"] == 24
    assert checked.manifest["evidence_id"] != altered.manifest["evidence_id"]
    assert _choice(checked)["scores"] != _choice(altered)["scores"]


def test_outer_holdout_keeps_independent_checks_and_bills_out_of_both_grids():
    food, totals = _weighings()
    first = pd.Series(False, index=food.index)
    first.iloc[0] = True
    household = food.index.get_level_values("i") == "a0"
    options = dict(price=[(.1,), (None,)], penalties=[(None, None), (.2, .7)], folds=3,
                   criterion="physical_quantities", holdout=first)
    base = _fit(food, validation_quantities=totals, **options)
    food.loc[household, "Expenditure"] *= 1.e6
    totals.loc[household] = 1.e6
    changed = _fit(food, validation_quantities=totals, **options)
    assert base.manifest["options"] == changed.manifest["options"]
    assert base.manifest["evidence_id"] == changed.manifest["evidence_id"]
    np.testing.assert_allclose(base.prices().price, changed.prices().price)
    assert _choice(base)["reports"] == 22
    assert _choice(base)["price_selection"]["reports"] == 22

    # Even radically wrong external weights do not enter a fixed regression.
    fixed = dict(criterion="physical_quantities", penalties=[(.1, None)])
    first = _fit(food, validation_quantities=totals, **fixed)
    other = _fit(food, validation_quantities=totals * 100., **fixed)
    np.testing.assert_allclose(first.prices().price, other.prices().price)
    assert first.manifest["evidence_id"] != other.manifest["evidence_id"]


def test_masked_price_selection_one_geometric_mean_per_cell_and_fallback():
    food = _food([
        ("a", "I", 1, "g", 500., 5.), ("a", "I", 2, "kg", 1., 40.),
        ("b", "I", 3, "kg", 1., 30.), ("c", "I", 4, "kg", 1., 100.),
    ])
    result = _fit(food, price=[(None,), (.01,)], price_criterion="masked_prices", folds=3)
    selection = _choice(result)["price_selection"]
    assert selection["reports"] == 4
    assert selection["errors"] == 3
    # The country intercept can also change as deviations absorb different counts.
    ref = np.log([np.sqrt(30 * 100) / 20, (10 * 40 * 100)**(1 / 3) / 30,
                  (10 * 40 * 30)**(1 / 3) / 100])
    assert selection["scores"][0]["mae"] == pytest.approx(np.abs(ref).mean())
    # The remaining two villages have deviations +d and -d.
    x = [[1., 1.], [1., 1.], [1., -1.], [0., np.sqrt(.02)]]
    local = [ref[0]]
    for hidden, seen in [(30, 100), (100, 30)]:
        y = np.log([10., 40., seen, 1.])
        mu, _ = np.linalg.lstsq(x, y, rcond=None)[0]
        local.append(mu - np.log(hidden))
    assert selection["scores"][1]["mae"] == pytest.approx(np.abs(local).mean(), abs=1e-12)

    single = _fit(food.iloc[:2], price=[(None,), (1.,)], price_criterion="masked_prices")
    selection = _choice(single)["price_selection"]
    assert selection["selected"] == 0
    assert selection["reason"] == "no_metric_prices"
    assert selection["scores"] is None


@pytest.mark.parametrize("options, reason", [
    (dict(price=0), "positive finite"), (dict(price=[(-.1,)]), "positive finite"),
    (dict(price=[(np.inf,)]), "positive finite"), (dict(price=(True,)), "positive finite"),
    (dict(price=(1., 2.)), "Expected 1"), (dict(price=[]), "one or more"),
    (dict(price=[(1.,), 2.]), "vector"), (dict(price_loss="percent"), "price_loss"),
    (dict(price_criterion="unit_contrasts"), "price_criterion"),
    (dict(price=None, price_loss="mad"), "price_penalties"),
    (dict(price=None, price_targets=_targets(("x", "I"))), "price_penalties"),
    (dict(criterion="physical_quantities"), "validation_quantities"),
    (dict(price_targets=_targets(("a", "I"), ("a", "I"))), "complete and unique"),
    (dict(price_targets=_targets(("a", "I")).assign(lot=10.)), "lot=1"),
    (dict(price_targets=_targets(("a", "I")).assign(price=10.)), "exactly one"),
    (dict(price_targets=_targets(("a", "I")).assign(period="II")), "period=t"),
    (dict(price_targets=_targets((None, "I"))), "complete and unique"),
    (dict(price_targets=_targets(("a", "I"), ("b", "II")).assign(period="first"),
          period="first"), "survey round"),
    (dict(market="country"), "below country"),
])
def test_invalid_price_settings(options, reason):
    food = _food([("a", "I", 1, "kg", 1., 1.)])
    with pytest.raises(ValueError, match=reason):
        _fit(food, **options)


def test_target_geography_and_external_weights_are_checked():
    data, totals = _weighings()
    settings = dict(criterion="physical_quantities")
    with pytest.raises(ValueError, match="exact food index"):
        _fit(data, validation_quantities=totals.iloc[::-1], **settings)
    with pytest.raises(ValueError, match="positive finite"):
        _fit(data, validation_quantities=totals * 0., **settings)
    with pytest.raises(ValueError, match="physical_quantities"):
        _fit(data, validation_quantities=totals)
    with pytest.raises(TypeError, match="aligned Series"):
        _fit(data, validation_quantities=totals.to_numpy(), **settings)
    fit = _fit(data, validation_quantities=totals * np.nan, **settings,
               penalties=[(None, None), (.1, .1)])
    assert _choice(fit)["reason"] == "no_physical_quantities"
    options = dict(price=(1., 1.), hierarchy=["region"])
    request = _targets(("a", "I"))
    with pytest.raises(ValueError, match="stable"):
        _fit(data.assign(region="A"), **options, price_targets=request.assign(region="B"))
    with pytest.raises(ValueError, match="hierarchy labels"):
        _fit(data.assign(region="A"), **options, price_targets=request.assign(region=None))
    with pytest.raises(ValueError, match="exactly one"):
        _fit(data.assign(region="A"), **options, price_targets=request)


def test_default_period_uses_labels_across_categorical_dtypes():
    food = _food([("a", "I", 1, "kg", 1., 4.), ("c", "II", 2, "kg", 1., 6.)])
    targets = _targets(("b", "I"), ("b", "II"))
    # Both rows agree even though the stored codes differ and III is unused.
    categorical = targets.assign(
        t=pd.Categorical(targets.t, categories=["I", "II", "III"], ordered=True),
        period=pd.Categorical(targets.period, categories=["II", "I"]))
    fit = _fit(food, price_targets=categorical)
    assert fit.fit_id == _fit(food, price_targets=targets).fit_id
    np.testing.assert_allclose(fit.prices(categorical).price, [4., 6.])

    categorical.loc[0, "period"] = "II"
    with pytest.raises(ValueError, match="period=t"):
        _fit(food, price_targets=categorical)


def test_periods_within_wave_and_wholly_unobserved_targets():
    data = _food([("a", "I", 1, "kg", 1., 2.), ("b", "I", 2, "kg", 1., 8.)])
    period = pd.Series(["I:one", "I:two"], index=data.index)
    request = _targets(("b", "I"), ("a", "I"), ("a", "I"), ("x", "I"))
    request["period"] = ["I:one", "I:two", "I:three", "I:one"]
    request.loc[3, "good"] = "missing"
    fit = _fit(data, period=period, price_targets=request)
    prices = fit.prices(request)
    np.testing.assert_allclose(prices.price, [2., 8., np.nan, np.nan], equal_nan=True)
    assert prices.price_n.eq(0).all()
    assert prices.price_anchor_n.tolist() == [1, 1, 0, 0]
    empty = _fit(data, holdout=pd.Series(True, index=data.index),
                 price=[(None,), (.1,)], penalties=[(.1, 1.), (None, None)])
    assert empty.prices().price_status.eq("unsupported").all()


def test_unpriced_acquisition_is_a_target_and_keeps_its_reported_quantity():
    food = _food([("a", "I", 1, "kg", 1., 10.), ("a", "I", 2, "basket", 1., 20.),
                  ("b", "I", 3, "basket", 3., np.nan)]).reset_index()
    food.loc[2, "s"] = "produced"
    food = food.set_index(["t", "v", "i", "j", "u", "s", "line"])
    fit = _fit(food, price=1.)
    direct = _fit(food, price=None)
    request = _targets(("b", "I"))
    compared = Metrology.compare([direct, fit], "prices", request)
    assert pd.isna(compared.loc[(direct.fit_id, 0), "price"])
    assert compared.loc[(fit.fit_id, 0), "price"] == pytest.approx(10.)
    view = fit.measurements("food_acquired", role="acquisition").iloc[-1]
    assert view.native_quantity == 3 and pd.isna(view.native_value)
    assert view.price_n == view.native_n == 0
    assert view.native_price == pytest.approx(20.)
    assert view.equivalent_quantity == pytest.approx(6.)
    assert pd.isna(view.physical_quantity)
    assert view.evaluation == "unknown" and pd.isna(view.check_ratio)


def test_countries_keep_separate_dimension_currency_and_geographic_paths():
    grain = _food([("one", "I", 1, "kg", 1., 10.), ("two", "I", 2, "kg", 1., 20.)])
    oil = _food([("one", "I", 1, "ml", 500., 40.), ("two", "I", 2, "L", 1., 80.)])
    data = pd.concat({"X": grain.assign(region="A", currency="C"),
                      "Y": oil.assign(region="B", currency="D")}, names=["country"])
    row = _targets(("new", "I")).assign(region="A")
    targets = pd.concat([row, row.assign(country="Y", currency="D", unit="L", region="B"),
                         row.assign(currency="D"), row.assign(unit="L")], ignore_index=True)
    fit = Metrology.hierarchical_capeau_dercon(
        data, penalties=[(None, None)], price_penalties=(None, None),
        hierarchy=["region"], price_targets=targets)
    result = fit.prices(targets.drop(columns="region"))
    np.testing.assert_allclose(result.price, [np.sqrt(200), 80., np.nan, np.nan], equal_nan=True)
    assert result.price_anchor_n.tolist() == [2, 2, 0, 0]
