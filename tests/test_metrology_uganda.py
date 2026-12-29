"""Ugandan source contrasts and physical checks. All examples are synthetic."""
import numpy as np
import pandas as pd
import pytest

from bench.research import metrology_uganda as trial
from lsms_library import Metrology


BUNCH = "Bunch (Medium)"
BASIN = "Plastic Basin (15 lts)"


def test_study_uses_same_unps_window_across_all_sources(monkeypatch):
    calls = {}
    panel = ["2009-10", "2010-11", "2011-12", "2013-14", "2015-16", "2018-19", "2019-20"]

    class Survey:
        def food_acquired(self, *, waves, labels):
            assert labels == "Aggregate"
            calls["food"] = waves

        def crop_production(self, *, waves):
            calls["crops"] = waves

        def sample(self, *, waves):
            calls["sample"] = waves
            return pd.DataFrame({"i": [1], "t": [panel[0]], "ea": ["A"],
                                 "Region": ["R"], "District": ["D"]}).set_index(["i", "t"])

    monkeypatch.setattr(trial.ll, "Country", lambda name: Survey())
    monkeypatch.setattr(trial, "_reports", lambda f, a: pd.DataFrame({"i": [1], "t": [panel[0]]}))
    assert trial._load().ea.tolist() == ["A"]
    assert calls == dict.fromkeys(["food", "crops", "sample"], panel)


def test_screen_matches_roles_forms_and_denominators():
    food = pd.DataFrame(dict(
        i=[1, 1, 2, 3, 4, 5, 6], t="I", v="a", j="Beans",
        s=["purchased", "produced", "inkind", "produced", "purchased", "produced", "purchased"],
        u=["Kg"]*4 + ["Value", "Kg", "Kg"], Quantity=[2., 1., 1., 1., 1., 0., 4.],
        Expenditure=[20., 900., 7., 10., 30., 3., 0.], Price=[300., 8., 7., np.nan, 30., 3., 10.],
    )).set_index(["i", "t", "v", "j", "u", "s"])
    dry = "dried_grain"
    crops = pd.DataFrame(dict(
        i=[1, 1, 2, 3, 4, 5, 6, 7], t="I", v="a", j="Beans", plot_id=range(8),
        u=["Kg"]*6 + [BASIN]*2, condition=[dry]*4 + ["fresh", dry, dry, dry],
        Unit_sold=["Kg", "Kg", BUNCH, "Kg", "Kg", "Kg", None, None],
        Condition_sold=pd.array([dry, dry, dry, None, "fresh", "fresh", None, None],
                                dtype="string"),
        Quantity=100., Quantity_sold=pd.array([2., 3., 2., 1., 1., 1., None, None],
                                              dtype="Float64"),
        Value_sold=[8., 27., 4., 3., 3., 5., 6., 7.], KgFactor=[1.]*6 + [13., 300.],
    )).set_index(["i", "t", "v", "plot_id", "j", "u", "condition"])
    r = trial._reports(food, crops)
    assert len(r) == 4
    # Two sales get one household log mean. The harvest quantity is 100.
    assert np.exp(r.set_index("role").y).to_dict() == pytest.approx(
        {"B": 10., "S": 6., "F": 8., "K": 13.})
    matched = trial._matches(r, within_household=True)
    assert np.exp(matched["F/S"].item()) == pytest.approx(8 / 6)


def _rows(data):
    d = pd.DataFrame(data, columns=["v", "t", "role", "u", "value"])
    return d.assign(i=np.arange(len(d)), j="Matoke", y=np.log(d.value), Region=d.v)


@pytest.mark.parametrize("model,penalties", [
    ("sales", (None, None)), ("flex_split", (1., (1., 1.))),
])
def test_one_gap_matches_public_hcd_in_an_unbalanced_panel(model, penalties):
    d = _rows([("a", "I", "B", "Kg", 100), ("a", "I", "S", "Kg", 60),
               ("a", "I", "B", BUNCH, 430), ("a", "I", "B", BUNCH, 395),
               ("a", "II", "B", "Kg", 150), ("a", "II", "S", BUNCH, 430),
               ("b", "I", "S", BUNCH, 115), ("b", "I", "B", "Kg", 45),
               ("b", "II", "S", BUNCH, 880), ("b", "II", "B", "Kg", 270),
               ("c", "II", "S", "Kg", 110)])
    food = d[d.role == "B"].assign(s="purchased", Quantity=1., Expenditure=d.value).set_index(
        ["i", "t", "v", "j", "s", "u"])[["Quantity", "Expenditure"]]
    sales = d[d.role == "S"].assign(crop="Matoke", Unit_sold=d.u, Quantity_sold=1.,
                                    Value_sold=d.value).set_index(["i", "t", "v", "crop", "u"])
    targets = pd.DataFrame(dict(good="Matoke", form="as_reported", u=sales.Unit_sold))
    hcd = Metrology.hierarchical_capeau_dercon(
        food, country="Uganda", currency="UGX", penalties=[penalties],
        sales=sales[["Quantity_sold", "Value_sold", "Unit_sold"]], sale_targets=targets,
        sale_gap="constant")
    prices = hcd.prices().set_index(["market", "period", "stage"]).price
    unit = hcd.conversions().query("u == @BUNCH").set_index(["market", "period", "stage"])
    pred, _, _ = trial._design(d, model)(np.ones(len(d), dtype=bool))
    for r in d.itertuples():
        key = (r.v, r.t, "retail" if r.role == "B" else "producer")
        expected = prices[key] if r.u == "Kg" else unit.loc[key, "native_price"]
        assert np.exp(pred[r.Index]) == pytest.approx(expected)


def test_fwl_and_cluster_interval_match_explicit_price_dummies():
    d = _rows([("a", "I", "B", "Kg", 100), ("a", "I", "F", "Kg", 85),
               ("a", "I", "S", "Kg", 53), ("a", "I", "S", BASIN, 560),
               ("a", "I", "B", BASIN, 1090), ("a", "II", "B", "Kg", 210),
               ("a", "II", "S", "Kg", 112), ("a", "II", "F", BASIN, 1650),
               ("b", "I", "S", "Sack (50 kgs)", 4500), ("b", "I", "F", "Kg", 130)])
    d["ea"] = [1, 2, 1, 1, 2, 1, 2, 2, 3, 3]
    prices = pd.get_dummies(d.v + "/" + d.t, dtype=float)
    x = np.column_stack([prices, d.u == BASIN, d.role == "S", d.role == "F"])
    y = d.y.to_numpy() - np.where(d.u == "Sack (50 kgs)", np.log(50.), 0.)
    inv = np.linalg.pinv(x)
    beta = inv @ y
    score = (inv[-1] - inv[-2]) * (y - x @ beta)
    se = np.linalg.norm(pd.Series(score).groupby(d.ea).sum())
    result = trial._ratios(d, clustered=True).loc["Matoke"]
    gap = beta[-1] - beta[-2]
    np.testing.assert_allclose(np.log(result), [beta[-2], beta[-1], gap,
                                               gap - 1.96 * se, gap + 1.96 * se])


@pytest.mark.parametrize("model", ["split", "flex_split"])
def test_identification_is_specific_to_the_requested_contrast(model):
    d = _rows([("a", "I", "S", BUNCH, 60), ("a", "I", "F", BUNCH, 90),
               ("a", "I", "K", BUNCH, 12)])
    ratio = trial._ratios(d, model).iloc[0]
    assert np.isnan(ratio["S/B"]) and np.isnan(ratio["F/B"])
    assert ratio["F/S"] == pytest.approx(1.5)
    pred, _, _ = trial._design(d, model)(np.ones(len(d), dtype=bool))
    np.testing.assert_allclose(np.exp(pred), [60, 90, np.nan])
    # A new wave has no price, even if its unit has a known mass.
    z = _rows([("a", "I", "B", "Kg", 10), ("a", "I", "S", BUNCH, 85),
               ("a", "I", "B", BUNCH, 99), ("a", "II", "B", "Kg", 17)])
    pred, _, _ = trial._design(z, model)(np.array([True, True, False, False]))
    assert np.isnan(pred[2:]).all()


def test_holdout_excludes_every_role_and_wave_including_direct_kg():
    d = _rows([("a", t, role, u, value * i)
               for i in range(1, 11) for t in ("I", "II")
               for role, u, value in (("B", "Kg", 9), ("B", BUNCH, 83),
                                      ("F", BUNCH, 71), ("S", "Kg", 6), ("K", BUNCH, 12))])
    d["i"] = np.repeat(range(10), 10)
    folds = trial._folds(d, 2026)
    assert d.groupby("i").apply(lambda g: len(set(folds[g.index]))).eq(1).all()
    test = folds == folds[0]

    def predictions(rows):
        e = trial._errors(rows, folds).join(trial._direct_errors(rows, folds))
        shrunk, weights = trial._shrink(rows, folds, e)
        combined = e.join(shrunk.add_prefix("regional_"))
        return combined.loc[test].add(rows.y[test], axis=0), weights[weights.fold == folds[0]]

    changed = d.copy()
    changed.loc[changed.i.eq(0), "y"] += 10
    first, weights = predictions(d)
    second, revised = predictions(changed)
    kg = first.loc[d.role[test].eq("K"), ["flex_kg", "fixed_kg", "regional_wave"]]
    assert kg.notna().all().all()
    np.testing.assert_allclose(first, second, atol=1e-11)
    pd.testing.assert_frame_equal(weights, revised)


def test_direct_rate_is_a_separate_equation_and_supplies_no_local_price():
    d = _rows([("a", "I", "B", BUNCH, 100), ("a", "I", "F", BUNCH, 80),
               ("a", "I", "S", BUNCH, 70), ("b", "I", "K", BUNCH, 10),
               ("a", "I", "B", "Kg", 888), ("b", "I", "B", "Kg", 999),
               ("c", "II", "K", BUNCH, 99)])
    train = np.arange(len(d)) < 4
    plain, _, _ = trial._design(d, "split")(train)
    assert np.isnan(plain[3:]).all()
    for method in ("plus_kg", "flex_kg"):
        pred, _, _ = trial._design(d, method)(train)
        np.testing.assert_allclose(np.exp(pred), [100, 80, 70, 10, 10, np.nan, 10])
    # No transfer of a regional median across regions without market evidence.
    pred, _, _ = trial._design(d, "fixed_kg")(train)
    assert np.isnan(pred[4:]).all()


def test_holdout_rejects_an_ea_split_across_the_same_panel_household():
    d = pd.DataFrame({"i": [0, 0, 1, 2, 3, 4, 5], "ea": [0, 1, 2, 3, 4, 5, 6]})
    with pytest.raises(ValueError, match="household"):
        trial._folds(d, 2026, group="ea")


def test_absolute_loss_weight_is_bounded_and_uses_only_pairs():
    regional = pd.Series([-1., -3., 3., -100., np.nan, 7.])
    local = pd.Series([1., 1., 0., np.nan, 100., 7.])
    # The breakpoints 1/2, 3/4 and 1 have weights 2, 4 and 3.
    assert trial._weight(regional, local) == pytest.approx(.75)
    assert trial._weight(regional, regional) == 0.
    assert trial._weight(regional, regional * 2) == 0.
    assert trial._weight(regional, regional / 2) == 1.


def test_matoke_like_panel_without_kg_purchases_has_no_regional_reference():
    d = _rows([("a", "I", "B", BUNCH, 70), ("a", "I", "S", "Kg", 8)])
    assert trial._regional(d, np.arange(len(d))).empty
