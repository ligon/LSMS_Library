"""Hierarchical CD on unbalanced panels, at the native purchase grain."""
import numpy as np
import pandas as pd
import pytest

from lsms_library import Metrology


def _food(lines):
    raw = pd.DataFrame(lines, columns=["v", "t", "i", "u", "Quantity", "Expenditure"])
    return raw.assign(j="rice", s="purchased", line=np.arange(len(raw))).set_index(
        ["t", "v", "i", "j", "u", "s", "line"])


def _fit(food, penalties=((1., 2.),), **kwargs):
    return Metrology.hierarchical_capeau_dercon(
        food, penalties=penalties, country="X", currency="C", **kwargs)


def _basket(result):
    return result.conversions().query("u == 'basket'").set_index(["market", "period"])


def _prices(result):
    return result.prices().set_index(["market", "period"]).price


@pytest.fixture
def unbalanced():
    # The sibling-period graph has one cycle (a,b by I,II), a leaf
    # (c,I), and a disconnected edge (d,III). Unequal report counts.
    return _food([
        ("a", "I", 1, "kg", 1, 100), ("a", "I", 2, "g", 500, 60),
        ("a", "I", 3, "basket", 2, 960), ("a", "I", 4, "basket", 1, 420),
        ("a", "I", 5, "basket", 1, 405),
        ("a", "II", 2, "kg", 1, 135), ("a", "II", 3, "basket", 1, 470),
        ("b", "I", 6, "kg", 1, 95), ("b", "I", 7, "basket", 2, 1950),
        ("b", "II", 6, "kg", 1, 255), ("b", "II", 8, "basket", 1, 1760),
        ("b", "II", 9, "kg", 2, 510), ("b", "II", 10, "basket", 2, 3730),
        ("c", "I", 11, "kg", 1, 40), ("c", "I", 12, "basket", 1, 120),
        ("d", "III", 13, "kg", 2, 340), ("d", "III", 14, "basket", 1, 500),
    ])


def test_fwl_matches_independent_joint_report_fit_with_gaps(unbalanced):
    # Eliminate restrictions by hand, include an unrestricted column for
    # each actual price, and solve the augmented LS on individual bills.
    frame = unbalanced.reset_index()
    cells = list(dict.fromkeys(zip(frame.v, frame.t)))
    space = np.vstack([np.eye(3), -np.ones(3)])
    time = np.vstack([np.eye(2), -np.ones(2)])

    def basis(place, period):
        sign = {"a": 1, "b": -1}.get(place, 0) * {"I": 1, "II": -1}.get(period, 0)
        return np.r_[1., space["abcd".index(place)], time[["I", "II", "III"].index(period)], sign]

    units = np.array([basis(*cell) for cell in cells])
    d = np.eye(len(cells))[[cells.index(cell) for cell in zip(frame.v, frame.t)]]
    x = np.column_stack([d, (d @ units) * (frame.u == "basket").to_numpy()[:, None]])
    y = np.log(frame.Expenditure / frame.Quantity) - np.log(np.where(frame.u == "g", .001, 1.))
    # Each of the four nonzero interactions costs 3 times its square.
    penalty = np.zeros((8, x.shape[1]))
    penalty[:4, -6:-3] = np.sqrt(.8) * space
    penalty[4:7, -3:-1] = np.sqrt(1.7) * time
    penalty[7, -1] = np.sqrt(4 * 3.)
    beta = np.linalg.lstsq(np.vstack([x, penalty]), np.r_[y, np.zeros(8)], rcond=None)[0]

    fit = _fit(unbalanced, penalties=[(.8, (1.7, 3.))])
    assert set(_prices(fit).index) == set(cells)
    np.testing.assert_allclose(np.log(_prices(fit).loc[cells]), beta[:len(cells)], atol=1e-12)
    equivalents = _basket(fit).price_equivalent.loc[cells]
    np.testing.assert_allclose(np.log(equivalents), units @ beta[len(cells):], atol=1e-12)
    assert fit.prices().price_n.sum() == len(frame)
    assert fit.prices().price_anchor_n.eq(8).all()
    assert _basket(fit).factor.isna().all()
    assert _basket(fit).factor_status.eq("price_equivalent_only").all()
    assert fit.prices().price_se_log.isna().all()
    assert _basket(fit).equivalent_se_log.isna().all()


def test_country_limit_matches_existing_scope_and_retains_pinned_views(unbalanced, tmp_path):
    old = Metrology.capeau_dercon(unbalanced, country="X", currency="C",
                                  scopes={"basket": "country"})
    fit = _fit(unbalanced, penalties=[(None, None)])
    np.testing.assert_allclose(_prices(old), _prices(fit))
    np.testing.assert_allclose(_basket(old).price_equivalent, _basket(fit).price_equivalent)
    assert fit.manifest["domain_id"] == old.manifest["domain_id"]
    assert fit.manifest["options"]["selection"][0]["reason"] == "fixed"
    path = tmp_path / "panel.json"
    fit.save(path)
    pinned = Metrology.open(path, expected_id=fit.fit_id)
    # Matching point estimates must still identify the two specifications.
    assert old.manifest["method"] == "capeau_dercon"
    assert pinned.manifest["method"] == "hierarchical_capeau_dercon"
    assert pinned.prices().method.eq("hierarchical_capeau_dercon").all()
    check = pinned.measurements("food_acquired", role="acquisition")
    assert check.physical_quantity.isna().all()
    assert check.equivalent_quantity.notna().sum() == 9
    metric = pinned.feature("food_acquired")(units="iu", allow_inferred=False)
    assert metric.Quantity_iu.notna().sum() == 8
    assert metric.Quantity_iu_se.dropna().eq(0.).all()


def test_no_overlap_does_not_create_a_time_interaction():
    # Two observed markets, two periods, three cells. One-pass double
    # demeaning of this L shape would leave a spurious interaction.
    food = _food([
        ("a", "I", 1, "kg", 1, 10), ("a", "I", 2, "basket", 1, 100),
        ("a", "II", 1, "kg", 1, 20), ("a", "II", 2, "basket", 1, 500),
        ("b", "I", 3, "kg", 1, 10), ("b", "I", 4, "basket", 1, 175),
    ])
    stable = _fit(food, [(1., (1., None))])
    varying = _fit(food, [(1., (1., .001))])
    np.testing.assert_allclose(_prices(stable), _prices(varying))
    np.testing.assert_allclose(_basket(stable).price_equivalent, _basket(varying).price_equivalent)
    assert ("b", "II") not in _prices(varying).index


@pytest.mark.parametrize("reverse", [False, True])
def test_unresolved_ridge_split_cannot_silently_change_a_prediction(reverse):
    data = _food([
        ("a", "I", 1, "kg", 1., 1.), ("a", "I", 2, "basket", 1., 1.),
        ("b", "II", 3, "kg", 1., 1.), ("b", "II", 4, "basket", 1., 9.),
        ("a", "II", 5, "kg", 1., 1.),
    ])
    if reverse:
        data = data.iloc[::-1]
    # The observed difference can be attributed to place or time. Equal
    # penalties split it evenly, predicting the geometric mean in a-II.
    for p in (.01, 1.e9):
        fit = _fit(data, [(p, (p, None))])
        assert _basket(fit).loc[("a", "II"), "price_equivalent"] == pytest.approx(3.)
    with pytest.raises(ArithmeticError, match="penalt"):
        _fit(data, [(1.e-16, (1.e-16, None))])

    # With just place effects the data themselves identify the split.
    fit = _fit(data, [(1.e-16, None)])
    assert _basket(fit).loc[("a", "II"), "price_equivalent"] == pytest.approx(1.)


@pytest.mark.parametrize("reverse", [False, True])
def test_weak_time_penalty_in_period_with_no_size_contrast(reverse):
    data = _food([
        ("a", "II", 1, "basket", 1., 1.), ("a", "I", 2, "basket", 1., 2.),
        ("a", "III", 3, "kg", 1., 1.), ("a", "III", 4, "basket", 1., 3.),
        ("a", "II", 5, "kg", 1., 6.),
    ])
    if reverse:
        data = data.iloc[::-1]
    # Period I has no price contrast. Its deviation is zero and the
    # equally weighted log sizes in II and III give a size of sqrt(3/6).
    fit = _fit(data, [(None, .1)], market="country")
    assert fit.prices().set_index("period").at["I", "price"] == pytest.approx(np.sqrt(8))
    with pytest.raises(ArithmeticError, match="penalt"):
        _fit(data, [(None, 1.e-16)], market="country")


def test_single_unit_cells_borrow_only_through_a_connected_root():
    food = _food([
        ("a", "I", 1, "kg", 1, 10), ("a", "I", 2, "basket", 1, 40),
        ("b", "II", 3, "basket", 2, 120),
        ("c", "III", 4, "tin", 1, 27), ("c", "III", 5, "box", 2, 108),
        ("d", "I", 6, "basket", 1, 900),
    ])
    held = pd.Series(food.index.get_level_values("v") == "d", index=food.index)
    fit = _fit(food, holdout=held)
    prices = fit.prices().set_index("market")
    assert prices.loc["b", "price"] == pytest.approx(15)
    assert prices.loc["b", "price_anchor_n"] == 1
    assert prices.loc["c", "price_status"] == "unanchored"
    assert prices.loc["c", "price_anchor_n"] == 0
    assert prices.loc["d", "price_status"] == "unsupported"
    assert prices.loc["d", "price_n"] == 0
    unknown = fit.conversions().query("market == 'c' and u in ('tin', 'box')").set_index("u")
    assert unknown.factor_status.eq("unanchored").all()
    assert unknown.price_equivalent.isna().all()
    assert unknown.native_price.to_dict() == pytest.approx({"tin": 27., "box": 54.})
    assert pd.isna(_basket(fit).loc[("d", "I"), "price_equivalent"])


def test_nested_geography_distinguishes_reused_district_labels():
    # At district level there are two contrasts, one per region, even
    # though the district names are both 1 and 2.
    lines = []
    for i, (v, q) in enumerate(zip("abcdef", (1., 2., 4., 8., 16., 32.))):
        lines += [(v, "I", 2*i, "kg", 1, 100), (v, "I", 2*i+1, "basket", 1, 100*q)]
    data = _food(lines)
    data["region"] = np.repeat(["N", "S"], 6)
    data["district"] = np.repeat([1, 1, 2, 1, 1, 2], 2)
    data = data.set_index("region", append=True)
    result = _fit(data, [((.1, .1, None), None)], hierarchy=("region", "district"))
    assert result.manifest["options"]["hierarchy"] == ["country", "region", "district", "v"]
    values = _basket(result).price_equivalent.to_numpy()
    assert values[0] == pytest.approx(values[1])
    assert values[3] == pytest.approx(values[4])
    assert values[0] < values[2] < values[3] < values[5]
    # Check the two levels of sibling restrictions and the objective.
    contrasts = np.array([[1, 1, 1, 0], [1, 1, 1, 0], [1, 1, -1, 0],
                          [1, -1, 0, 1], [1, -1, 0, 1], [1, -1, 0, -1]])
    # Two purchases per cell give the difference weight 1/2. Each
    # geographic contrast has two equal and opposite increments.
    target = np.log([1., 2., 4., 8., 16., 32.])
    gram = contrasts.T @ contrasts / 2 + np.diag([0., .2, .2, .2])
    predicted = contrasts @ np.linalg.solve(gram, contrasts.T @ target / 2)
    np.testing.assert_allclose(np.log(values), predicted)
    assert result.fit_id != _fit(data, [(1., None)]).fit_id


@pytest.fixture
def panel():
    # Each household buys both units each round in its home market.
    rows = []
    for place, size in (("a", 2.), ("b", 9.)):
        for period, drift, price in (("I", 1., 50.), ("II", 3., 110.), ("III", .4, 7.)):
            if place == "b" and period == "III":
                continue
            for i in range(8):
                h = place + str(i)
                rows.extend([(place, period, h, "kg", 1., price),
                             (place, period, h, "basket", 2., 2*price*size*drift)])
    return _food(rows)


@pytest.mark.parametrize("criterion", ["metric_prices", "unit_contrasts"])
def test_grouped_selection_and_asymmetric_price_shift(panel, criterion):
    grid = [(None, None), (.02, None), (.02, .02)]
    fit = _fit(panel, grid, folds=4, criterion=criterion)
    selection, = fit.manifest["options"]["selection"]
    if criterion == "unit_contrasts":
        assert selection["reports"] == len(panel)
        assert selection["contrasts"] == 4 * 5
    else:
        assert selection["reports"] == len(panel) // 2
        assert selection["contrasts"] is None
    assert selection["selected"] == 2
    mse = [s["mse"] for s in selection["scores"]]
    assert mse[2] < mse[1] < mse[0]
    shifted = panel.copy()
    mask = (shifted.index.get_level_values("v") == "a") & (
        shifted.index.get_level_values("t") == "II")
    shifted.loc[mask, "Expenditure"] *= 37
    other = _fit(shifted, grid, folds=4, criterion=criterion)
    changed, = other.manifest["options"]["selection"]
    assert changed["selected"] == selection["selected"]
    for first, second in zip(changed["scores"], selection["scores"]):
        assert first == pytest.approx(second, abs=1e-12)
    np.testing.assert_allclose(_basket(other).price_equivalent, _basket(fit).price_equivalent)
    ratios = _prices(other) / _prices(fit)
    assert ratios.pop(("a", "II")) == pytest.approx(37.)
    np.testing.assert_allclose(ratios, 1.)


def test_fold_scores_match_fresh_fits_on_individual_metric_purchases(panel):
    from sklearn.model_selection import GroupKFold

    # Unequal errors within each cell. Replacing these by a grouped mean
    # would change MAD even if the grouped least squares fit were exact.
    data = panel.copy()
    groups = pd.Series(data.index.get_level_values("i"), index=data.index)
    metric = data.index.get_level_values("u") == "kg"
    shifts = np.array([0., .2, -.3, 2., .5, -.4, .8, -.2])
    data.loc[metric, "Expenditure"] *= np.exp(np.tile(shifts, 5))
    grid = [(None, None), (.2, .5)]
    expected = []
    for pair in grid:
        errors = []
        for _, check in GroupKFold(3).split(data, groups=groups):
            held = pd.Series(False, index=data.index)
            held.iloc[check] = True
            fixed = _fit(data, [pair], holdout=held, groups=groups)
            view = fixed.measurements("food_acquired", role="acquisition")
            errors.extend(-np.log(view.check_ratio[metric].dropna()))
        e = np.asarray(errors)
        assert len(e) == metric.sum()
        expected.append(dict(mse=np.mean(e**2), mae=np.mean(abs(e)),
                             median_error=np.median(e), medae=np.median(abs(e)),
                             mad=np.median(abs(e - np.median(e)))))

    for loss in ("mse", "mae", "medae", "mad"):
        fit = _fit(data, grid, folds=3, groups=groups, loss=loss)
        selection, = fit.manifest["options"]["selection"]
        assert fit.manifest["options"]["loss"] == loss
        assert selection["selected"] == np.argmin([s[loss] for s in expected])
        for actual, target in zip(selection["scores"], expected):
            assert actual == pytest.approx(target, abs=1e-12)


@pytest.mark.parametrize("training_only", [False, True])
def test_masked_price_scores_hide_all_metric_buyers_and_weight_cells_equally(
        unbalanced, training_only):
    data = unbalanced
    keys = data.index.to_frame(index=False)
    metric = keys.u.ne("basket")
    options = {}
    if training_only:
        # Buyer 2's first report trains under an override. Mask that whole
        # buyer when checking buyer 1's price in the same cell.
        data["Derivation"] = pd.Series(pd.NA, index=data.index, dtype="string")
        data.iloc[1, data.columns.get_loc("Derivation")] = (
            "Niger::food_acquired::flagged-purchase-local-median")
        options["eligible"] = pd.Series(True, index=data.index)
    grid = [(None, None), (.5, .2)]
    fit = _fit(data, grid, criterion="masked_prices", loss="medae", folds=6, **options)
    selection, = fit.manifest["options"]["selection"]
    assert selection["folds"] == 6
    assert selection["reports"] == (7 if training_only else 8)
    assert selection["errors"] == 6
    for pair, score in zip(grid, selection["scores"]):
        errors = []
        for _, group in keys[metric].groupby(["v", "t"]):
            # Exclude all of each buyer's transactions across rounds.
            held = pd.Series(keys.i.isin(group.i).to_numpy(), index=data.index)
            fixed = _fit(data, [pair], holdout=held, **options)
            check = fixed.measurements("food_acquired", role="acquisition")
            errors.append(-np.log(check.check_ratio.iloc[group.index]).mean())
        assert score["medae"] == pytest.approx(np.median(np.abs(errors)))
        assert score["mae"] == pytest.approx(np.mean(np.abs(errors)))


@pytest.mark.parametrize("criterion", ["masked_prices", "metric_prices"])
def test_one_checkable_target_can_use_other_training_groups(criterion):
    data = _food([
        ("a", "I", 1, "kg", 1., 10.), ("a", "I", 2, "basket", 1., 100.),
        ("b", "I", 3, "kg", 1., 10.), ("b", "I", 4, "basket", 1., 1000.),
        ("c", "I", 5, "kg", 1., 10.), ("c", "I", 6, "basket", 1., 30.),
    ]).assign(region=["x", "x", "y", "y", "x", "x"])
    # Only buyer 5 can be scored. The other buyers can still supply
    # the missing market price through the common basket.
    held = pd.Series(data.index.get_level_values("i") == 5, index=data.index)
    data["Derivation"] = held.map(
        {True: None, False: "Niger::food_acquired::flagged-purchase-local-median"})
    options = dict(hierarchy=["region"], eligible=pd.Series(True, index=data.index))
    grid = [(None, None), (.01, None)]
    fit = _fit(data, grid, criterion=criterion, **options)
    decision, = fit.manifest["options"]["selection"]
    assert decision["folds"] == decision["reports"] == decision["errors"] == 1
    assert decision["reason"] == "cross_validation"
    assert decision["selected"] == 1
    for pair, score in zip(grid, decision["scores"]):
        check = _fit(data, [pair], holdout=held, **options)
        prediction = _prices(check).loc[("c", "I")]
        assert score["mae"] == pytest.approx(abs(np.log(prediction / 10.)))


@pytest.mark.parametrize("reverse", [False, True])
def test_relative_package_values_without_a_metric_anchor(reverse):
    data = _food([(v, "I", v + str(i), unit, 1., value)
                  for v, tin in (("a", 10.), ("b", 90.)) for i in range(4)
                  for unit, value in (("basket", 10.), ("tin", tin))])
    if reverse:
        data = data.iloc[::-1]  # reverse which package supplies the normalization
    fit = _fit(data, [(None, None), (.01, None)], unit="kg",
               criterion="unit_contrasts", folds=2)
    decision, = fit.manifest["options"]["selection"]
    assert decision["reports"] == decision["errors"] == 16
    assert decision["contrasts"] == 4
    assert decision["selected"] == 1
    # Two training buyers per market. The fitted log ratio deviates by
    # +/-d from log(3), minimizing 2 (log(3) - d)^2 + .01 d^2.
    pooled, varying = decision["scores"]
    assert pooled["mae"] == pytest.approx(np.log(3.) / 2.)
    assert varying["mae"] == pytest.approx(np.log(3.) / 2. * .01 / 2.01)
    assert fit.prices().price_status.eq("unanchored").all()
    assert fit.conversions().price_equivalent.isna().all()


def _one_voter(voter):
    return _food([
        ("a", "I", voter, "kg", 1., 100.),
        ("a", "I", 1, "basket", 1., 10.), ("a", "I", 1, "tin", 1., 10.),
        ("a", "I", 2, "basket", 1., 10.), ("a", "I", 2, "tin", 1., 10.),
        ("b", "I", 2, "basket", 1., 10.), ("b", "I", 2, "tin", 1., 90.),
    ])


@pytest.mark.parametrize("unit, expected", [(None, 4), ("kg", 6)])
def test_held_buyer_cannot_supply_the_only_dimension_vote(unit, expected):
    data = _one_voter(1)
    options = dict(unit=unit, criterion="unit_contrasts", folds=2)
    grid = [(None, None), (.01, None)]
    first = pd.Series(data.index.get_level_values("i") == 1, index=data.index)
    refit = _fit(data, grid, holdout=first, **options)
    assert refit.manifest["options"]["observations"] == (0 if unit is None else 4)
    fit = _fit(data, grid, **options)
    decision, = fit.manifest["options"]["selection"]
    assert decision["reports"] == decision["errors"] == expected
    assert decision["selected"] == (0 if unit is None else 1)
    if unit is None:
        # Only the second household is scorable. Both candidates predict
        # the same 1:1 ratio from the first household's single market.
        for score in decision["scores"]:
            assert score["mae"] == pytest.approx(np.log(9.) / 4.)


@pytest.mark.parametrize("voter, expected", [(1, 4), (3, 6)])
def test_automatic_dimension_votes_follow_groups_across_currencies(voter, expected):
    data = _one_voter(voter)
    # Purchase dimensions are common across currencies. The voter in
    # the other currency only counts if its household remains in training.
    money = pd.Series(["D"] + ["C"] * 6, index=data.index)
    fit = Metrology.hierarchical_capeau_dercon(
        data, country="X", currency=money, criterion="unit_contrasts",
        penalties=[(None, None), (.01, None)], folds=2)
    decision, = [d for d in fit.manifest["options"]["selection"] if d["currency"] == "C"]
    assert decision["reports"] == expected
    assert fit.prices().query("currency == 'C'").price_status.eq("unanchored").all()


@pytest.mark.parametrize("criterion", ["metric_prices", "masked_prices"])
@pytest.mark.parametrize("currency", ["C", "D"])
def test_mixed_dimensions_are_resolved_afresh_in_each_training_fold(criterion, currency):
    data = _food([
        ("a", "I", 1, "kg", 1., 10.), ("b", "I", 2, "kg", 1., 20.),
        ("c", "I", 3, "kg", 1., 10.), ("a", "I", 4, "basket", 1., 50.),
        ("b", "I", 5, "basket", 1., 100.), ("c", "I", 6, "basket", 1., 500.),
        ("a", "I", 1, "L", 1., 4.),
        ("a", "I", 1, "basket", 1., 9700.),  # held with the only litre
        ("z", "II", 7, "jar", 1., 27.),  # new package and market in the fold
    ])
    data["region"] = np.where(data.index.get_level_values("v") == "c", "Y", "X")
    money = pd.Series(["C"] * 6 + [currency, "C", "C"], index=data.index)
    grid = [(None, None), ((.01, None), None)]
    options = dict(country="X", currency=money, hierarchy=["region"],
                   criterion=criterion, folds=3)
    fit = Metrology.hierarchical_capeau_dercon(data, penalties=grid, **options)
    summary = fit.manifest["options"]
    decision, = [s for s in summary["selection"] if s["unit"] == "kg"]
    assert decision["errors"] == decision["reports"] == 1
    assert decision["selected"] == 1
    # Buyer 1 is the only litre voter. Only the fold excluding that
    # household can infer kg for baskets and predict a price in a.
    for pair, score in zip(grid, decision["scores"]):
        predictions = []
        for i, market in enumerate("abc", 1):
            hold = pd.Series(data.index.get_level_values("i") == i, index=data.index)
            refit = Metrology.hierarchical_capeau_dercon(
                data, penalties=[pair], holdout=hold, **options)
            prices = refit.prices().query("unit == 'kg'").set_index("market")
            predictions.append(prices.at[market, "price"])
        assert np.isfinite(predictions).tolist() == [True, False, False]
        assert score["mae"] == pytest.approx(abs(np.log(predictions[0] / 10.)))
    # Keep the final fit ambiguous while recording the evidence used in CV.
    assert summary["observations"] == 4 and summary["tuning_only"] == 4
    assert "basket" not in set(fit.conversions().u)
    assert "z" not in set(fit.prices().market)
    hidden = data.copy()
    hidden.iloc[7, hidden.columns.get_loc("Expenditure")] *= 4
    unseen = Metrology.hierarchical_capeau_dercon(hidden, penalties=grid, **options)
    assert unseen.manifest["evidence_id"] == fit.manifest["evidence_id"]
    assert unseen.manifest["options"]["selection"] == summary["selection"]
    changed = data.copy()
    changed.iloc[3, changed.columns.get_loc("Expenditure")] *= 4
    other = Metrology.hierarchical_capeau_dercon(changed, penalties=grid, **options)
    assert other.manifest["evidence_id"] != fit.manifest["evidence_id"]
    np.testing.assert_allclose(other.prices().price, fit.prices().price)


def test_held_buyer_cannot_link_units_from_separate_unanchored_components():
    data = _food([
        ("a", "I", 1, "basket", 1., 10.), ("b", "I", 2, "tin", 1., 90.),
        ("c", "I", 3, "basket", 1., 10.), ("c", "I", 3, "tin", 1., 90.),
        ("c", "I", 3, "kg", 1., 100.),
    ])
    fit = _fit(data, [(None, None), (.01, None)], unit="kg",
               criterion="unit_contrasts", folds=3)
    decision, = fit.manifest["options"]["selection"]
    assert decision["reports"] == decision["contrasts"] == 0
    assert decision["reason"] == "no_contrasts"


def test_mad_alone_does_not_measure_bias():
    from lsms_library.metrology._hierarchical import _scores

    scores = _scores([.3, .3, .3, .3, 1.])
    assert scores["mad"] == 0.
    assert scores["medae"] == scores["median_error"] == .3
    assert scores["mae"] > scores["medae"]


def test_outer_holdout_precedes_tuning_and_excludes_whole_dependency_groups(panel):
    data = panel.copy()
    held = pd.Series(False, index=data.index)
    held.iloc[0] = True
    groups = pd.Series(data.index.get_level_values("i"), index=data.index).replace("b1", "a0")
    settings = dict(penalties=[(None, None), (1., 1.)], folds=3, groups=groups, holdout=held)
    before = _fit(data, **settings)
    data.loc[groups.eq("a0"), "Expenditure"] *= 1000.
    after = _fit(data, **settings)
    assert before.manifest["evidence_id"] == after.manifest["evidence_id"]
    assert before.manifest["options"] == after.manifest["options"]
    np.testing.assert_allclose(_prices(before), _prices(after))
    checks = after.measurements("food_acquired", role="acquisition")
    assert checks.evaluation.eq("held_out").sum() == 10
    assert checks.check_ratio.notna().sum() == 10
    assert after.manifest["options"]["observations"] == len(data) - 10


def test_no_contrasts_are_reported_and_do_not_choose_a_weak_penalty():
    data = _food([("a", "I", 1, "kg", 1, 10), ("a", "I", 2, "basket", 1, 50)])
    fit = _fit(data, [(None, None), (.01, .1)], folds=3, criterion="unit_contrasts")
    record, = fit.manifest["options"]["selection"]
    assert (record["selected"], record["reason"], record["scores"]) == (0, "no_contrasts", None)
    assert record["reports"] == 0
    prices = _fit(data, [(None, None), (.01, .1)], folds=3)
    assert prices.manifest["options"]["selection"][0]["reason"] == "no_metric_prices"


def test_ancestry_for_holdout_only_unit_location_and_no_pseudocells():
    data = _food([
        ("a", "I", 1, "kg", 1., 10.), ("a", "I", 2, "basket", 1., 40.),
        ("b", "II", 3, "kg", 1., 20.), ("b", "II", 4, "basket", 2., 160.),
        ("c", "III", 5, "kg", 1., 30.), ("c", "III", 6, "basket", 1., 5000.),
    ]).assign(region=["north"] * 4 + ["south"] * 2)
    held = pd.Series(data.index.get_level_values("i") == 6, index=data.index)
    fit = _fit(data, hierarchy=["region"], holdout=held)
    assert len(fit.prices()) == 3
    new = _basket(fit).loc[("c", "III")]
    assert new.price_equivalent == pytest.approx(4.)
    assert new.native_price == pytest.approx(120.)
    assert new.native_n == 0 and new.factor_n == 2 and new.factor_anchor_n == 2
    assert new.factor_places == ("a", "b")
    assert new.factor_periods == ("I", "II")


def test_reused_household_and_market_ids_never_connect_countries(panel):
    # Same households, markets and package labels. Only one country
    # retains anchors in training. Even the dimensions differ.
    litres = panel.rename(index={"kg": "L"}, level="u").assign(region="north")
    kg = panel.assign(region="south")
    data = pd.concat({"A": kg, "B": litres}, names=["country"])
    keys = data.index.to_frame()
    held = keys.country.eq("A") & keys.i.eq("a0")
    eligible = ~(keys.country.eq("A") & keys.u.eq("kg"))
    settings = dict(unit=keys.country.map({"A": "kg", "B": "L"}), currency="C",
                    eligible=eligible, holdout=held, hierarchy=["region"],
                    penalties=[(None, None), (.1, .2)], folds=3)
    fit = Metrology.hierarchical_capeau_dercon(data, **settings)
    countries = fit.prices().groupby("country")
    assert countries.get_group("A").price_status.eq("unanchored").all()
    assert countries.get_group("B").price_status.eq("estimated").all()
    a, b = fit.manifest["options"]["selection"]
    assert (a["country"], a["unit"], a["reason"]) == ("A", "kg", "no_metric_prices")
    assert (b["country"], b["unit"], b["reports"]) == ("B", "L", 40)
    controls = fit.measurements("food_acquired", role="acquisition").xs("B", level="country")
    assert controls.evaluation.eq("in_fit").all()


def test_only_stated_sizes_and_no_usable_purchases():
    data = _food([("a", "I", 1, "kg", 1., 10.), ("a", "I", 2, "Gram", 500., 5.)])
    fit = _fit(data, market="country")
    assert fit.prices().price.item() == pytest.approx(10.)
    assert fit.conversions().factor_status.eq("exact").all()
    excluded = _fit(data, eligible=pd.Series(False, index=data.index))
    assert excluded.prices().price_status.item() == "unsupported"
    assert excluded.manifest["options"]["observations"] == 0
    assert excluded.conversions().native_price.isna().all()


@pytest.mark.parametrize("options, message", [
    (dict(penalties=[]), "penalty pairs"),
    (dict(penalties=[1.]), "penalty pair"),
    (dict(penalties=[([1., 2.], .1)]), "Expected 1"),
    (dict(penalties=[(.1, [1.])]), "Expected 2"),
    (dict(penalties=[(0., 1.)]), "positive finite"),
    (dict(penalties=[(1., np.inf)]), "positive finite"),
    (dict(penalties=[(True, 1.)]), "positive finite"),
    (dict(folds=1), "two folds"),
    (dict(criterion="bills"), "criterion"),
    (dict(loss="rms"), "validation loss"),
    (dict(hierarchy=["district"]), "Missing hierarchy"),
    (dict(hierarchy="region"), "distinct intermediate"),
    (dict(hierarchy=["v"]), "distinct intermediate"),
    (dict(hierarchy=["t"]), "distinct intermediate"),
])
def test_bad_hierarchy_settings_fail_early(unbalanced, options, message):
    with pytest.raises(ValueError, match=message):
        _fit(unbalanced, **options)


@pytest.mark.parametrize("bad, message", [(None, "complete labels"), ("east", "stable geographic")])
def test_inconsistent_market_membership_is_refused(unbalanced, bad, message):
    frame = unbalanced.assign(region="west")
    frame.iloc[0, -1] = bad
    with pytest.raises(ValueError, match=message):
        _fit(frame, hierarchy=["region"])
