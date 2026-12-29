"""Joint HCD on actual sale and purchase roles, metrology-sales §§3–5."""
import numpy as np
import pandas as pd
import pytest

from lsms_library import Metrology


def _food(rows):
    f = pd.DataFrame(rows, columns=["v", "t", "i", "u", "Expenditure"])
    return f.assign(Quantity=1., j="rice", s="purchased", visit=np.arange(len(f))).set_index(
        ["t", "i", "v", "j", "u", "s", "visit"])


def _sales(rows):
    f = pd.DataFrame(rows, columns=["v", "t", "i", "Unit_sold", "Value_sold"])
    # The sale's count, unit, value and form differ from the harvest's.
    return f.assign(Quantity_sold=1., Quantity=1e6, Quantity_kg=9.,
                    u="harvest pile", crop="paddy", condition="raw", Condition_sold="milled",
                    plot_id=np.arange(len(f))).set_index(["t", "i", "v", "crop", "u",
                                                          "condition", "plot_id"])


def _map(sales):
    return pd.DataFrame(dict(good="rice", form="as_reported", u=sales.Unit_sold),
                        index=sales.index)


def _joint(food, sales, gap=None, *, mapping=None, penalties=((None, None),), **kw):
    return Metrology.hierarchical_capeau_dercon(
        food, country="X", currency="C", sales=sales,
        sale_targets=_map(sales) if mapping is None else mapping,
        sale_gap=gap, penalties=penalties, **kw)


def _choice(result):
    choice, = result.manifest["options"]["selection"]
    return choice


def _prices(result):
    return result.prices().set_index(["market", "stage"])


@pytest.mark.parametrize("gap", [None, "separate", "constant", (1., 2.)])
def test_sale_role_anchors_shared_size_preserves_food_and_snapshot(gap, tmp_path):
    food = _food([("A", "I", 1, "basket", 90.), ("B", "I", 2, "basket", 60.)])
    sales = _sales([("A", "I", 3, "g", .01), ("A", "I", 4, "local basket", 30.),
                    ("C", "I", 5, "kg", 40.)])
    mapping = _map(sales).replace({"local basket": "basket"})
    fit = _joint(food, sales, gap, mapping=mapping)
    assert _choice(fit)["purchases"] == 2 and _choice(fit)["sales"] == 3
    p = _prices(fit)
    assert p.loc[("A", "retail"), "price"] == pytest.approx(30.)
    assert p.loc[("B", "retail"), "price"] == pytest.approx(20.)
    assert p.loc[("A", "producer"), "price"] == pytest.approx(10.)
    assert p.loc[("C", "producer"), "price"] == pytest.approx(40.)
    assert p.price_n.sum() == 5
    assert p.loc[("B", "retail"), "price_anchor_n"] == 1
    if gap is None or gap == "separate":
        assert _choice(fit)["gap"]["status"] == "separate"
        assert ("C", "retail") not in p.index and ("B", "producer") not in p.index
    else:
        assert _choice(fit)["gap"]["log_gap"] == pytest.approx(-np.log(3))
        assert p.loc[("C", "retail"), "price"] == pytest.approx(120.)
        assert p.loc[("C", "retail"), "price_n"] == 0
        assert p.loc[("B", "producer"), "price"] == pytest.approx(20./3.)
    path = tmp_path / "joint"
    fit.save(path)
    saved = Metrology.open(path, expected_id=fit.fit_id)
    sale = saved.measurements("crop_production", role="sale")
    assert sale.index.droplevel("country").equals(sales.index)
    assert sale.native_unit.tolist() == ["g", "basket", "kg"]
    assert sale.Unit_sold.tolist() == sales.Unit_sold.tolist()
    assert sale.native_quantity.tolist() == [1., 1., 1.]
    assert sale.equivalent_quantity.iloc[1] == pytest.approx(3.)
    assert sale.check_status.eq("in_fit").all()
    assert sale.physical_quantity.isna().all()
    reports = saved.feature("food_acquired")(units="iu")
    assert len(reports) == len(food)
    np.testing.assert_allclose(reports.Quantity_iu, 3.)
    assert saved.feature("food_acquired")(units="iu", allow_inferred=False).Quantity_iu.isna().all()


def test_gap_visible_only_around_a_cycle_and_other_component_has_no_scale():
    # Neither cell trades a common unit across stages. Swapping the units
    # identifies both the common log gap and the basket equivalent.
    food = _food([("a", "I", 1, "kg", 10.), ("b", "I", 2, "basket", 200.),
                  ("c", "I", 3, "tub", 18.)])
    sales = _sales([("a", "I", 4, "basket", 50.), ("b", "I", 5, "kg", 10.),
                    ("c", "I", 6, "sack", 54.)])
    fit = _joint(food, sales, "constant")
    gap = _choice(fit)["gap"]
    assert gap["log_gap"] == pytest.approx(np.log(.5))
    assert gap["mixed_cells"] == 3
    p = _prices(fit)
    assert p.loc[("a", "producer"), "price"] == pytest.approx(5.)
    assert p.loc[("b", "retail"), "price"] == pytest.approx(20.)
    assert p.loc["c"].price.isna().all()
    assert p.loc["c"].price_status.eq("unanchored").all()
    assert p.loc["c"].price_anchor_n.eq(0).all()
    u = fit.conversions().query("market == 'c' and u == 'sack'").set_index("stage")
    assert u.price_equivalent.isna().all()
    assert u.loc["retail", "native_price"] == pytest.approx(108.)


@pytest.mark.parametrize("gap", ["constant", (.1, .1)])
def test_gap_confounded_with_package_sizes_cannot_invent_a_price(gap):
    food = _food([("a", "I", 1, "kg", 10.), ("b", "I", 2, "g", .02)])
    sales = _sales([("a", "I", 3, "sack", 500.), ("b", "I", 4, "sack", 900.),
                    ("c", "II", 5, "kg", 30.)])
    result = _joint(food, sales, gap, penalties=[(.2, .1)])
    assert _choice(result)["gap"] == dict(status="unidentified", mixed_cells=2, log_gap=None)
    p = _prices(result)
    assert p.loc[("a", "producer"), "price_status"] == "unanchored"
    assert ("c", "retail") not in p.index
    assert result.conversions().query("u == 'sack'").price_equivalent.isna().all()
    expected = _joint(food, sales, "separate", penalties=[(.2, .1)])
    for table in ["prices", "conversions"]:
        pd.testing.assert_frame_equal(getattr(result, table)().drop(columns="fit_id"),
                                      getattr(expected, table)().drop(columns="fit_id"))


def test_weighted_fwl_with_two_unbalanced_stages_matches_direct_ridge():
    # Three mixed cells in a 2x2 panel. No independent interaction.
    # The omitted pair has sales only and can borrow both parent effects.
    buyers, sellers, rows, outcomes = [], [], [], []
    cells = [("a", "I"), ("a", "II"), ("b", "I"), ("b", "II")]
    rng = np.random.default_rng(91)
    for c, (v, t) in enumerate(cells):
        for z, lines in enumerate((buyers, sellers)):
            if not z and c == 3:
                continue
            for i in range(2 + c + z):
                basket = i % 2
                spatial, time = (1 if v == "a" else -1), (1 if t == "I" else -1)
                price = (5 + c) * (1 + basket * (1 + .25*c)) * (.75 ** z) * rng.uniform(.8, 1.2)
                unit = "basket" if basket else "kg"
                lines.append((v, t, len(rows), unit, price))
                design = np.r_[np.eye(4)[c], basket, basket*spatial, basket*time,
                               basket*spatial*time, z, z*spatial, z*time]
                rows.append(design)
                outcomes.append(np.log(price))
    # Two entries per main effect. The basket, unlike the gap, has
    # four observed interactions with alternating signs.
    penalty = np.diag(np.sqrt([0.]*5 + [2*.7, 2*.9, 4*1.1, 0., 2*.3, 2*.6]))
    coef = np.linalg.lstsq(np.vstack([rows, penalty]),
                           np.r_[outcomes, np.zeros(len(penalty))], rcond=None)[0]
    fit = _joint(_food(buyers), _sales(sellers), (.3, (.6, .1)),
                 penalties=[(.7, (.9, 1.1))])
    assert _choice(fit)["gap"]["log_gap"] == pytest.approx(coef[8])
    u = fit.conversions().query("u == 'basket'")
    assert len(u) == 8
    for row in u.itertuples():
        c = cells.index((row.market, row.period))
        a, b = (1 if c < 2 else -1), (1 if c % 2 == 0 else -1)
        expected = coef[c]
        if row.stage == "producer":
            expected += coef[8:] @ [1, a, b]
        assert np.log(row.anchor_price) == pytest.approx(expected, abs=1e-11)
        assert np.log(row.price_equivalent) == pytest.approx(
            coef[4:8] @ [1, a, b, a*b], abs=1e-11)
        assert pd.isna(row.equivalent_se_log)


@pytest.fixture
def matched_panel():
    buyers, sellers = [], []
    for t in ("I", "II"):
        for v, price in (("A", 10.), ("B", 32.)):
            for h in range(6):
                # The same household appears on both sides, in two rounds.
                i = v + str(h)
                size = (4. if v == "A" else 2.) * (1 if t == "I" else 2.)
                unit = "kg" if h < 3 else "basket"
                y = price * (1 if unit == "kg" else size)
                buyers.append((v, t, i, unit, y*(1 + h/100)))
                sellers.append((v, t, i, unit, y*.7))
    return _food(buyers), _sales(sellers)


@pytest.mark.parametrize("gap", ["separate", "constant", (1., (1., None))])
@pytest.mark.parametrize("on_sales", [False, True])
def test_holdout_spans_both_roles_waves_and_goods(matched_panel, gap, on_sales):
    food, sales = matched_panel
    # Distinct household IDs connected by supplied dependency groups.
    groups = pd.Series(food.index.get_level_values("i"), index=food.index)
    m = _map(sales).assign(group=sales.index.get_level_values("i"))
    m.loc[m.index.get_level_values("t") == "II", "good"] = "another crop"
    sales = sales.rename(index=lambda i: "sale-" + i, level="i")
    m.index = sales.index
    flags = pd.Series(False, index=food.index)
    if on_sales:
        m["holdout"] = False
        m.iloc[0, -1] = True
    else:
        flags.iloc[0] = True
    settings = dict(gap=gap, mapping=m, penalties=[(None, None), (.3, .4)], folds=3,
                    groups=groups, holdout=flags, unit="kg", loss="medae")
    base = _joint(food, sales, **settings)
    for table, role in [("food_acquired", "acquisition"), ("crop_production", "sale")]:
        original = base.measurements(table, role=role)
        held = original.group.eq("A0")
        assert held.sum() == 2 and original.evaluation.eq("held_out").equals(held)
        assert original.check_ratio[~held].isna().all()
        assert original.check_status[held].eq("compared").all()
    food = food.copy()
    sales = sales.copy()
    food.loc[groups.eq("A0"), "Expenditure"] *= 80.
    sales.loc[m.group.eq("A0"), "Value_sold"] *= 300.
    altered = _joint(food, sales, **settings)
    assert base.fit_id != altered.fit_id
    assert base.manifest["evidence_id"] == altered.manifest["evidence_id"]
    assert base.manifest["options"] == altered.manifest["options"]
    pd.testing.assert_frame_equal(base.prices().drop(columns="fit_id"),
                                  altered.prices().drop(columns="fit_id"))


@pytest.mark.parametrize("gap", ["separate", "constant", (1., 1.)])
def test_tuning_scores_only_buyers_and_rebuilds_the_gap_on_training(matched_panel, gap):
    from sklearn.model_selection import GroupKFold

    food, sales = matched_panel
    grid = [(None, None), (.3, .4)]
    groups = pd.Series(food.index.get_level_values("i"), index=food.index)
    # Add sale-only groups. They stay available in each training fold,
    # without changing the buyer split or adding validation targets.
    extra = _sales([("A", "I", "other", "kg", 21.)])
    extra = extra.rename(index={0: 100}, level="plot_id")
    sales = pd.concat([sales, extra])
    m = _map(sales).assign(group=sales.index.get_level_values("i"))
    fit = _joint(food, sales, gap, mapping=m, penalties=grid, groups=groups, folds=3)
    choice = _choice(fit)
    assert choice["reports"] == 12
    for j, penalty in enumerate(grid):
        errors = []
        for _, test in GroupKFold(3).split(food, groups=groups):
            held = pd.Series(False, index=food.index)
            held.iloc[test] = True
            trial = _joint(food, sales, gap, mapping=m, penalties=[penalty],
                           groups=groups, holdout=held)
            x = trial.measurements("food_acquired", role="acquisition")
            errors.extend(-np.log(x.check_ratio[x.native_unit.eq("kg")].dropna()))
        assert len(errors) == choice["errors"]
        assert choice["scores"][j]["mae"] == pytest.approx(np.mean(np.abs(errors)))


@pytest.mark.parametrize("criterion", ["masked_prices", "unit_contrasts"])
def test_other_validation_targets_do_not_count_sale_reports(criterion, matched_panel):
    food, sales = matched_panel
    fit = _joint(food, sales, "constant", penalties=[(None, None), (1., .2)],
                 folds=2, criterion=criterion)
    choice = _choice(fit)
    assert choice["folds"] == 2
    assert choice["reports"] <= len(food)
    if criterion == "masked_prices":
        # Every metric buyer sells as well. Removing that group's sales
        # leaves only baskets, and some folds may lose all anchors.
        assert choice["errors"] <= 4
    else:
        assert choice["contrasts"] > 0


def test_masking_a_price_removes_a_training_only_buyers_sales_in_both_waves(matched_panel):
    food, sales = matched_panel
    food["Derivation"] = pd.Series(pd.NA, index=food.index, dtype="string")
    food.iloc[0, food.columns.get_loc("Derivation")] = (
        "Niger::food_acquired::flagged-purchase-local-median")
    # This buyer has an unusual sale receipt in the second wave.
    sales.loc[sales.index.get_level_values("i") == "A0", "Value_sold"] *= [1., 500.]
    options = dict(eligible=pd.Series(True, index=food.index), criterion="masked_prices",
                   folds=4, gap="constant")
    grid = [(None, None), (1., .2)]
    choice = _choice(_joint(food, sales, penalties=grid, **options))
    assert choice["reports"] == 11
    assert choice["errors"] == 4
    keys = food.index.to_frame(index=False)
    for pair, score in zip(grid, choice["scores"]):
        errors = []
        for _, cell in keys[keys.u.eq("kg")].groupby(["v", "t"]):
            held = pd.Series(keys.i.isin(cell.i).to_numpy(), index=food.index)
            refit = _joint(food, sales, penalties=[pair], holdout=held, **options)
            checks = refit.measurements("food_acquired", role="acquisition")
            errors.append(-np.log(checks.check_ratio.iloc[cell.index]).mean())
        assert score["mae"] == pytest.approx(np.mean(np.abs(errors)))
        assert score["medae"] == pytest.approx(np.median(np.abs(errors)))


def test_reject_unmatched_or_unsafe_sale_inputs(matched_panel):
    food, sales = matched_panel
    m = _map(sales)
    with pytest.raises(ValueError, match="sale_targets"):
        _joint(food, sales, mapping=m.iloc[::-1])
    with pytest.raises(ValueError, match="sale_targets"):
        _joint(food, sales, mapping=m.drop(columns="form"))
    with pytest.raises(ValueError, match="sale_targets"):
        _joint(food, sales, groups=pd.Series("x", index=food.index))
    with pytest.raises(ValueError, match="sale_targets"):
        _joint(food, sales, period=pd.Series("x", index=food.index))
    with pytest.raises(ValueError, match="native crop_production"):
        _joint(food, sales.drop(columns="Value_sold"), mapping=m)
    # Missing Unit_sold invokes the crop CD fallback to "harvest pile".
    # The requested kg mapping cannot confer a size on that package.
    with pytest.raises(ValueError, match="stated unit"):
        _joint(food, sales.drop(columns="Unit_sold"), mapping=m)
    with pytest.raises(ValueError, match="stated unit"):
        _joint(food, sales, mapping=m.assign(u="bag"))
    with pytest.raises(ValueError, match="stated unit"):
        _joint(food, sales, mapping=m.assign(u="kg"))
    with pytest.raises(ValueError, match="nonmissing booleans"):
        _joint(food, sales, mapping=m.assign(holdout=1))
    with pytest.raises(ValueError, match="retail"):
        _joint(food, sales, stage="wholesale")
    with pytest.raises(ValueError, match="sale_gap"):
        _joint(food, sales, "farmgate")
    with pytest.raises(ValueError, match="positive finite"):
        _joint(food, sales, (0., 1.))
    with pytest.raises(ValueError, match="Supply sales"):
        Metrology.hierarchical_capeau_dercon(food, country="X", currency="C",
                                             penalties=[(1., 2.)], sale_gap="separate")


def test_unusable_units_bad_bills_and_nonpurchases_never_train():
    food = _food([("A", "I", 1, "kg", 10.), ("A", "I", 2, "kg", 1e5)])
    food = food.reset_index()
    food.loc[1, "s"] = "produced"
    food = food.set_index(["t", "i", "v", "j", "u", "s", "visit"])
    sales = _sales([("A", "I", i, u, value) for i, (u, value) in enumerate([
        (None, 3.), ("Unknown", 5.), ("Value", 3.), ("1–3 kg", 25.),
        ("kg", 0.), ("kg", 15.), ("kg", 4.), ("kg", 500.)])])
    # Where the sale lacks a unit, the harvest names no usable unit either.
    sales = sales.rename(index={"harvest pile": "Unknown"}, level="u")
    m = _map(sales)
    m.loc[m.u.isna() | m.u.isin(["Value", "Unknown"]), "u"] = "basket"
    m["eligible"] = True
    m.iloc[-1, -1] = False
    sales.iloc[-3, sales.columns.get_loc("Quantity_sold")] = 0.
    fit = _joint(food, sales, "constant", mapping=m)
    assert fit.manifest["options"]["observations"] == 2
    assert _choice(fit)["gap"]["log_gap"] == pytest.approx(np.log(.4))
    sale = fit.measurements("crop_production", role="sale")
    assert sale.native_unit.iloc[:4].isna().all()
    assert sale.evaluation.eq("in_fit").sum() == 1


def test_joint_preserves_the_crop_sale_role_and_borrows_only_a_missing_label():
    food = _food([("A", "I", "buyer", "kg", 10.)])
    sales = _sales([("A", "I", "one", None, 4.), ("A", "I", "two", "g", .004),
                    ("A", "I", "three", "kg", 0.), (None, "I", "four", "kg", 1e6)])
    sales = sales.rename(index={"harvest pile": "kg"}, level="u")
    sales.loc[sales.Value_sold.eq(0), "Quantity_sold"] = 0.
    mapping = _map(sales)
    mapping["u"] = mapping.u.fillna("kg")
    fit = _joint(food, sales, "constant", mapping=mapping)
    separate = Metrology.capeau_dercon_sales(sales, country="X", currency="C")
    role = fit.measurements("crop_production", role="sale")
    other = separate.measurements("crop_production", role="sale")
    pd.testing.assert_index_equal(role.index, other.index)
    assert len(role) == 2 and pd.isna(role.Unit_sold.iloc[0])
    assert role.u_source.tolist() == ["harvest-record", "recorded"]
    assert role.native_unit.tolist() == ["kg", "g"]
    assert not {"Quantity", "Quantity_kg", "KgFactor_sold"}.intersection(role)
    assert _choice(fit)["gap"]["log_gap"] == pytest.approx(np.log(.4))
    info = fit.manifest["options"]["sale_reports"]
    for key in ("sales", "unit_source", "without_unit", "incomplete_keys"):
        assert info[key] == separate.manifest["options"][key]
    assert info["incomplete_keys"] == 1
    # An absent match still excludes a usable harvest-record unit.
    unmatched = _joint(food, sales, mapping=_map(sales))
    assert _choice(unmatched)["sales"] == 1


@pytest.mark.parametrize("custom", [False, True])
def test_flag_on_unsold_harvest_withholds_all_roles(custom):
    food = _food([("A", "I", "a", "kg", 10.), ("A", "I", "b", "kg", 1000.)])
    sales = _sales([("A", "I", "c", "kg", 5.), ("A", "I", "b", "kg", 500.),
                    ("A", "II", "b", "kg", 0.)])
    sales.loc[sales.Value_sold.eq(0), "Quantity_sold"] = 0.
    mapping = _map(sales).assign(holdout=sales.Value_sold.eq(0))
    groups = None
    if custom:
        groups = pd.Series(["x", "y"], index=food.index)
        mapping["group"] = ["z", "y", "y"]
    fit = _joint(food, sales, "constant", mapping=mapping, groups=groups)
    assert _choice(fit)["purchases"] == _choice(fit)["sales"] == 1
    for table, role in [("food_acquired", "acquisition"), ("crop_production", "sale")]:
        reports = fit.measurements(table, role=role)
        assert reports.evaluation.tolist() == ["in_fit", "held_out"]
        assert reports.check_ratio.iloc[1] == pytest.approx(100.)


@pytest.mark.parametrize("override", [False, True])
@pytest.mark.parametrize("validate", [False, True])
def test_joint_keeps_sale_training_separate_from_validation(override, validate):
    food = _food([("A", "I", "a", "kg", 10.), ("A", "I", "b", "kg", 12.)])
    sales = _sales([("A", "I", "c", "kg", 5.), ("A", "I", "d", "kg", 500.),
                    ("A", "I", "e", "kg", 250.)])
    suspect = "Malawi::crop_production::sale-basis-from-price-overrule"
    sales["Derivation"] = pd.array([None, suspect, suspect], dtype="string")
    mapping = _map(sales).assign(holdout=[False, False, True])
    if override:
        mapping["eligible"] = True
    fit = _joint(food, sales, "constant", mapping=mapping,
                 eligible=pd.Series(True, index=food.index), validate_non_donors=validate)
    separate = Metrology.capeau_dercon_sales(sales, country="X", currency="C",
                                              holdout=mapping.holdout,
                                              eligible=mapping.get("eligible"),
                                              validate_non_donors=validate)
    role = fit.measurements("crop_production", role="sale")
    assert role.evaluation.tolist() == [
        "in_fit", "in_fit" if override else "unknown", "held_out" if validate else "unknown"]
    assert role.check_ratio.notna().sum() == int(validate)
    assert _choice(fit)["sales"] == (2 if override else 1)
    assert fit.manifest["options"]["sale_reports"]["provenance"] == (
        separate.manifest["options"]["provenance"])


def test_joint_counts_training_only_purchases_but_never_scores_them(matched_panel):
    food, sales = matched_panel
    suspect = "Niger::food_acquired::flagged-purchase-local-median"
    food["Derivation"] = pd.Series(pd.NA, index=food.index, dtype="string")
    food.iloc[0, food.columns.get_loc("Derivation")] = suspect
    result = _joint(food, sales, "constant", penalties=[(None, None), (1., 1.)],
                    eligible=pd.Series(True, index=food.index))
    selected = _choice(result)
    assert selected["purchases"] == len(food) and selected["sales"] == len(sales)
    assert selected["reports"] == (food.index.get_level_values("u") == "kg").sum() - 1
    assert result.manifest["options"]["provenance"]["admitted_by_eligible"] == 1


@pytest.mark.parametrize("voter, unit, expected", [(1, None, 4), (3, None, 6), (1, "kg", 6)])
def test_dimension_vote_from_sale_follows_the_household_across_periods(voter, unit, expected):
    food = _food([("a", "I", 1, "basket", 10.), ("a", "I", 1, "tin", 10.),
                  ("a", "I", 2, "basket", 10.), ("a", "I", 2, "tin", 10.),
                  ("b", "I", 2, "basket", 10.), ("b", "I", 2, "tin", 90.)])
    sales = _sales([("a", "II", voter, "kg", 100.)])
    fit = _joint(food, sales, "separate", unit=unit, criterion="unit_contrasts",
                 penalties=[(None, None), (.01, None)], folds=2)
    decision = _choice(fit)
    assert decision["reports"] == expected
    assert decision["selected"] == (0 if expected == 4 else 1)
    assert decision["sales"] == 1
    # The sale can establish the dimension, never a retail price level
    # in this example with no package shared by the two stages.
    assert fit.prices().query("stage == 'retail'").price_status.eq("unanchored").all()


@pytest.mark.parametrize("criterion", ["metric_prices", "masked_prices"])
def test_excluding_a_buyers_litre_sale_can_resolve_an_ambiguous_package(criterion):
    food = _food([("a", "I", 1, "kg", 10.), ("b", "I", 2, "kg", 20.),
                  ("c", "I", 3, "kg", 10.), ("a", "I", 4, "basket", 50.),
                  ("b", "I", 5, "basket", 100.), ("c", "I", 6, "basket", 500.)])
    sales = _sales([("a", "II", 1, "L", 4.)])
    grid = [(None, None), (.2, None)]
    fit = _joint(food, sales, penalties=grid, criterion=criterion, folds=3)
    summary = fit.manifest["options"]
    decision, = [s for s in summary["selection"] if s["unit"] == "kg"]
    assert decision["reports"] == 1
    assert summary["tuning_only"] == 3 and summary["observations"] == 4
    assert "basket" not in set(fit.conversions().u)
    for pair, score in zip(grid, decision["scores"]):
        mapping = _map(sales).assign(holdout=True)
        refit = _joint(food, sales, penalties=[pair], mapping=mapping)
        assert refit.manifest["options"]["observations"] == 5
        price = _prices(refit).at[("a", "retail"), "price"]
        assert score["mae"] == pytest.approx(abs(np.log(price / 10.)))


def test_sale_cannot_link_different_forms_or_different_currency():
    food = _food([("A", "I", 1, "kg", 10.), ("A", "I", 2, "basket", 12.)])
    sales = _sales([("A", "I", 3, "kg", 100.), ("A", "I", 4, "basket", 1000.)])
    for kw in (dict(mapping=_map(sales).assign(form="different")), dict()):
        different = bool(kw)
        sale = sales.assign(currency="C" if different else "X")
        fit = Metrology.hierarchical_capeau_dercon(
            food.assign(currency="C"), country="X", penalties=[(1., 1.)],
            sales=sale, sale_targets=kw.get("mapping", _map(sales)), sale_gap="constant")
        assert len(fit.manifest["options"]["selection"]) == 2
        assert all(c["gap"]["status"] == "unidentified"
                   for c in fit.manifest["options"]["selection"])
        baskets = fit.conversions().query("u == 'basket'").set_index("stage")
        assert baskets.loc["retail", "price_equivalent"] == pytest.approx(1.2)
        assert baskets.loc["producer", "price_equivalent"] == pytest.approx(10.)


def test_per_report_dimensions_periods_and_currencies_are_matched_explicitly():
    food = _food([("A", "I", 1, "kg", 10.), ("A", "I", 2, "L", 32.)])
    sales = _sales([("A", "I", 3, "kg", 5.), ("A", "I", 4, "L", 8.)])
    unit = pd.Series(["kg", "L"], index=food.index)
    period = pd.Series("I-harvest", index=food.index)
    with pytest.raises(ValueError, match="sale_targets"):
        _joint(food, sales, unit=unit)
    settings = dict(country="X", unit=unit, currency=pd.Series("C", index=food.index),
                    period=period, sale_gap="constant", penalties=[(None, None)],
                    sale_targets=_map(sales).assign(unit=["kg", "L"], period="I-harvest"))
    with pytest.raises(ValueError, match="sale currency"):
        Metrology.hierarchical_capeau_dercon(food, sales=sales, **settings)
    fit = Metrology.hierarchical_capeau_dercon(food, sales=sales.assign(currency="C"), **settings)
    assert fit.prices().period.unique().tolist() == ["I-harvest"]
    gaps = {c["unit"]: c["gap"]["log_gap"] for c in fit.manifest["options"]["selection"]}
    assert gaps == pytest.approx({"kg": np.log(.5), "L": np.log(.25)})


def test_seller_cannot_supply_a_dimension_across_currency():
    food = _food([("A", "I", 1, "basket", 10.)]).assign(currency="C")
    sales = _sales([("A", "I", 2, "kg", 5.)]).assign(currency="X")
    fit = Metrology.hierarchical_capeau_dercon(
        food, country="X", sales=sales, sale_targets=_map(sales), penalties=[(None, None)])
    buyer = fit.measurements("food_acquired", role="acquisition")
    assert buyer.unit.isna().all() and buyer.evaluation.eq("unknown").all()


@pytest.mark.parametrize("on_sales", [False, True])
def test_joint_matches_integer_and_float_ids_across_sources(on_sales):
    food = _food([(7, "I", 1, "kg", 10.), (7, "I", 2, "kg", 20.)])
    sales = _sales([(7., "I", 1., "kg", 5.), (7., "I", 3., "kg", 12.)])
    mapping = _map(sales).assign(holdout=[on_sales, False])
    held = pd.Series([not on_sales, False], index=food.index)
    fit = _joint(food, sales, "constant", mapping=mapping, holdout=held)
    assert _choice(fit)["gap"]["mixed_cells"] == 1
    assert _choice(fit)["gap"]["log_gap"] == pytest.approx(np.log(.6))
    for table, role in [("food_acquired", "acquisition"), ("crop_production", "sale")]:
        reports = fit.measurements(table, role=role)
        assert reports.evaluation.tolist() == ["held_out", "in_fit"]
        assert reports.market.tolist() == ["7", "7"]


def test_joint_preserves_text_ids_and_rejects_ambiguous_labels():
    food = _food([("A", "I", 1, "kg", 10.)])
    sales = _sales([("A", "I", "01", "kg", 5.)])
    fit = _joint(food, sales, "constant", mapping=_map(sales).assign(holdout=True))
    assert _choice(fit)["purchases"] == 1
    with pytest.raises(ValueError, match="Distinct i IDs"):
        _joint(food, sales.rename(index={"01": "1"}, level="i"))


def test_flagged_unsold_harvest_checks_raw_ids_against_buyers():
    food = _food([("A", "I", "1", "kg", 10.), ("A", "I", "2", "kg", 40.)])
    sales = _sales([("A", "I", 3, "kg", 8.), ("A", "II", 1, "kg", 0.)])
    sales.loc[sales.Value_sold.eq(0), "Quantity_sold"] = 0.
    mapping = _map(sales).assign(holdout=[False, True])
    with pytest.raises(ValueError, match="Distinct i IDs"):
        _joint(food, sales, mapping=mapping)
    # The inactive harvest has no bearing on an unflagged split. Custom
    # groups can also disambiguate, or intentionally link, the households.
    assert _prices(_joint(food, sales)).loc[("A", "retail"), "price"] == pytest.approx(20.)
    groups = pd.Series(["x", "y"], index=food.index)
    for label, expected in [("z", 20.), ("x", 40.)]:
        match = mapping.assign(group=["w", label])
        fit = _joint(food, sales, mapping=match, groups=groups)
        assert _prices(fit).loc[("A", "retail"), "price"] == pytest.approx(expected)


def test_unsold_holdout_preserves_large_integer_with_a_missing_harvest_id():
    first = 2**53
    food = _food([("A", "I", first, "kg", 10.), ("A", "I", first + 1, "kg", 40.)])
    sales = _sales([("A", "I", first, "kg", 8.), ("A", "II", first + 1, "kg", 0.),
                    ("A", "II", first + 2, "kg", 0.)])
    sales.index = sales.index.set_codes([0, 1, -1], level="i")
    sales.loc[sales.Value_sold.eq(0), "Quantity_sold"] = 0.
    mapping = _map(sales).assign(holdout=[False, True, True])
    fit = _joint(food, sales, mapping=mapping)
    assert _prices(fit).loc[("A", "retail"), "price"] == pytest.approx(10.)
    assert _choice(fit)["sales"] == 1


@pytest.mark.parametrize("missing", ["good", "form"])
@pytest.mark.parametrize("dimension", ["scalar", "aligned", "automatic"])
def test_unmatched_litre_sale_cannot_block_another_goods_mass_fit(missing, dimension):
    food = _food([("A", "I", 1, "kg", 10.), ("A", "I", 2, "kg", 40.)])
    sales = _sales([("A", "I", 3, "kg", 8.), ("A", "I", 1, "L", 3.)])
    mapping = _map(sales)
    unit = "kg" if dimension == "scalar" else None
    if dimension == "aligned":
        unit = pd.Series("kg", index=food.index)
        mapping["unit"] = "kg"
    if dimension != "automatic":
        with pytest.raises(ValueError, match="Incompatible dimensions"):
            _joint(food, sales, unit=unit, mapping=mapping)
    mapping.iloc[1, mapping.columns.get_loc(missing)] = None
    fit = _joint(food, sales, "constant", unit=unit, mapping=mapping)
    assert fit.manifest["options"]["observations"] == 3
    assert _choice(fit)["sales"] == 1
    assert _prices(fit).loc[("A", "retail"), "price"] == pytest.approx(20.)
    role = fit.measurements("crop_production", role="sale")
    assert role.Unit_sold.tolist() == ["kg", "L"]
    assert role.u_source.tolist() == ["recorded", "recorded"]
    assert pd.isna(role.native_unit.iloc[1])
    assert role.evaluation.tolist() == ["in_fit", "unknown"]
    # Eligibility for estimation and membership of a holdout are separate.
    held = _joint(food, sales, unit=unit, mapping=mapping.assign(holdout=[False, True]))
    buyer = held.measurements("food_acquired", role="acquisition")
    assert buyer.evaluation.tolist() == ["held_out", "in_fit"]


def test_stack_preserves_household_ids_above_double_precision():
    food = _food([("A", "I", 2**53, "kg", 10.), ("A", "I", 2**53 + 1, "kg", 15.)])
    sales = _sales([("A", "I", 1.5, "kg", 5.)])
    held = pd.Series([True, False], index=food.index)
    fit = _joint(food, sales, "constant", holdout=held)
    assert _choice(fit)["purchases"] == 1
    assert _prices(fit).loc[("A", "retail"), "price"] == pytest.approx(15.)
    buyer = fit.measurements("food_acquired", role="acquisition")
    assert buyer.group.nunique() == 2


def test_incomplete_crop_key_cannot_round_another_sellers_household_id():
    first = 2**53
    food = _food([("A", "I", first, "kg", 10.), ("A", "I", first + 1, "kg", 15.)])
    sales = _sales([("A", "I", first, "kg", 8.), ("A", "I", first + 1, "kg", 9.),
                    ("A", "I", first + 2, "kg", 100.)])
    sales.index = sales.index.set_codes([0, 1, -1], level="i")
    fit = _joint(food, sales, mapping=_map(sales).assign(holdout=[False, True, False]))
    assert fit.manifest["options"]["sale_reports"]["incomplete_keys"] == 1
    for table, role in [("food_acquired", "acquisition"), ("crop_production", "sale")]:
        reports = fit.measurements(table, role=role)
        assert reports.evaluation.tolist() == ["in_fit", "held_out"]


def test_gap_rank_agrees_with_dummy_variable_design_on_every_two_by_two_support():
    from itertools import product

    from lsms_library.metrology._hierarchical import _gap_identified

    # With two cells, two stages and a metric and a local unit there
    # are 255 nonempty supports, including disconnected components.
    cases = list(product(("A", "B"), (None, ("k", "sack")), ("producer", "retail")))
    for mask in range(1, 1 << len(cases)):
        edges, design = [], []
        for j, (cell, unit, stage) in enumerate(cases):
            if mask & (1 << j):
                edges.append((("p", "I", "I", cell, stage), unit))
                design.append([cell == "A", cell == "B", unit is not None, stage == "producer"])
        x = np.array(design, dtype=float)
        adds_rank = np.linalg.matrix_rank(x) > np.linalg.matrix_rank(x[:, :-1])
        assert _gap_identified(edges) == adds_rank


def test_identical_labels_in_different_countries_do_not_link():
    buyers = _food([("A", "I", "x", "kg", 6.), ("A", "I", "y", "kg", 6.)])
    sellers = _sales([("A", "I", "x", "kg", 4.), ("A", "I", "y", "kg", 4.)])
    food = pd.concat({"One": buyers, "Two": buyers}, names=["country"])
    sales = pd.concat({"One": sellers, "Two": sellers.assign(Value_sold=3.)},
                      names=["country"])
    fit = Metrology.hierarchical_capeau_dercon(
        food, currency="C", sale_gap="constant", penalties=[(None, None)],
        sales=sales, sale_targets=_map(sales),
        holdout=pd.Series([True, False, False, False], index=food.index))
    one, two = fit.manifest["options"]["selection"]
    assert one["sales"] == 1 and two["sales"] == 2
    assert one["gap"]["log_gap"] == pytest.approx(np.log(4/6))
    assert two["gap"]["log_gap"] == pytest.approx(np.log(3/6))


def test_spatial_prices_keep_a_separate_or_identified_sale_gap():
    # I has a common market a and a sale-only b. II contains only
    # purchases. The price basis is an independent pair in each wave.
    food = _food([("a", "I", 1, "kg", 10.), ("a", "I", 2, "basket", 30.),
                  ("a", "II", 1, "kg", 40.), ("b", "II", 5, "kg", 50.)])
    sales = _sales([("a", "I", 3, "kg", 7.), ("b", "I", 4, "kg", 14.),
                    ("b", "I", 5, "basket", 44.)])
    # Two wave dummies, two price contrasts, one unit and one gap.
    rows, y = [], []
    for data, stage in ((food, 0), (sales, 1)):
        for r in data.reset_index().itertuples():
            t = np.array([r.t == "I", r.t == "II"], float)
            is_basket = (r.Unit_sold if stage else r.u) == "basket"
            rows.append(np.r_[t, t * (1 if r.v == "a" else -1), is_basket, stage])
            y.append(np.log(r.Value_sold if stage else r.Expenditure))
    ridge = np.eye(6)[2:4] * np.sqrt(2 * .7)
    coef = np.linalg.lstsq(np.vstack([rows, ridge]), np.r_[y, 0., 0.], rcond=None)[0]
    result = _joint(food, sales, "constant", price_penalties=(.7,))
    gap = _choice(result)["gap"]
    assert gap["status"] == "estimated" and gap["mixed_cells"] == 1
    assert gap["log_gap"] == pytest.approx(coef[-1], abs=1e-12)
    prices = result.prices()
    assert len(prices) == 8
    assert prices.price_n.sum() == 7
    assert prices.price_anchor_n.sum() == 4 * 3 + 4 * 2
    for row in prices.itertuples():
        t = int(row.period == "II")
        estimate = coef[t] + coef[2 + t] * (1 if row.market == "a" else -1)
        if row.stage == "producer":
            estimate += coef[-1]
        assert np.log(row.price) == pytest.approx(estimate, abs=1e-12)

    split = _joint(food, sales, "separate", price_penalties=(.7,))
    assert len(split.prices()) == 5
    # With no co-located sales, spatial pooling alone cannot justify a gap.
    sparse = _joint(food, sales.iloc[1:], "constant", price_penalties=(.7,))
    assert _choice(sparse)["gap"]["status"] == "unidentified"
    assert len(sparse.prices()) == 4


def test_spatial_price_validation_excludes_sales_of_the_held_buyers(matched_panel):
    from sklearn.model_selection import GroupKFold

    food, sales = matched_panel
    grid = [(.05,), (None,)]
    settings = dict(folds=3, penalties=[(.1, .2), (None, None)])
    tuned = _joint(food, sales, "constant", price_penalties=grid, **settings)
    decision = _choice(tuned)["price_selection"]
    assert decision["reports"] == 12
    homes = food.index.get_level_values("i")
    metric = food.index.get_level_values("u") == "kg"
    for j, schedule in enumerate(grid):
        errors = []
        for _, indices in GroupKFold(3).split(food, groups=homes):
            held = pd.Series(False, index=food.index)
            held.iloc[indices] = True
            keep = ~sales.index.get_level_values("i").isin(homes[indices])
            other = _joint(food, sales.loc[keep], "constant", holdout=held,
                           price_penalties=schedule, **settings)
            view = other.measurements("food_acquired", role="acquisition")
            errors.extend(-np.log(view.check_ratio[metric].dropna()))
        assert decision["scores"][j]["mae"] == pytest.approx(np.abs(errors).mean(), abs=1e-12)
