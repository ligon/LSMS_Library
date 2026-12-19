"""Synthetic matched bills for equation (8), its support and its uncertainty."""
from math import log, sqrt

import numpy as np
import pandas as pd
import pytest

from lsms_library.metrology import Metrology
from lsms_library.metrology import _capeau_dercon as cd


@pytest.fixture
def bills():
    # Two reports per cell at half and twice the geometric mean. In B the
    # price per kg can only be recovered through a shared tin equivalent.
    return pd.DataFrame(
        dict(country="Example", t="r1", period="spring", market=list("AAAABBBB"),
             good="millet", form="grain", stage="retail", unit="kg", currency="XTS",
             u=["kg", "kg", "tin", "tin", "tin", "tin", "basket", "basket"],
             Quantity=1, Expenditure=[200, 800, 400, 1600, 500, 2000, 1500, 6000],
             eligible=True)
    )


def _fit(records, scopes=None):
    # Exercise the supplier checks, including the anchor and joint variance.
    prices, conversions, _ = cd.estimate(records, scopes=scopes)
    manifest = dict(method="cd", version="1", evidence_id="synthetic",
                    domain={"product": "Fictional market goods"}, options=scopes or {},
                    lot_rule="constant", native_rule="constant",
                    uncertainty="Classical OLS", validation="No checks")
    return Metrology.from_tables(manifest, prices=prices, conversions=conversions)


def test_transferred_price_and_correlated_unit_effect(bills):
    fit = _fit(bills, {"tin": "wave"})
    p = fit.prices().set_index("market")
    k = fit.conversions().set_index(["market", "u"])
    assert p.loc["A", "price"] == pytest.approx(400)
    assert p.loc["B", "price"] == pytest.approx(500)
    assert p.loc["B", "price_n"] == 4
    assert p.loc["B", "price_places"] == ("A", "B")
    assert p.loc["B", "price_periods"] == ("spring",)
    assert k.loc[("B", "tin"), "factor_n"] == 4
    assert k.loc[("B", "tin"), "native_n"] == 2
    basket = k.loc["B", "basket"]
    assert basket.factor_status == "price_equivalent_only"
    assert pd.isna(basket.factor) and pd.isna(basket.factor_se_log)
    assert basket.price_equivalent == pytest.approx(6)
    assert basket.native_price == pytest.approx(3000)
    assert basket.factor_n == basket.native_n == 2
    assert basket.factor_places == basket.native_places == ("A", "B")

    # The four log cell means a,b,c,d each have estimated variance v.
    # The log anchor is a-b+c, the log equivalent d-(a-b+c) and their sum d.
    v = log(2) ** 2
    assert basket.anchor_price_se_log == pytest.approx(sqrt(3 * v))
    assert basket.equivalent_se_log == pytest.approx(sqrt(4 * v))
    assert basket.price_equivalent_cov_log == pytest.approx(-3 * v)
    assert basket.native_price_se_log == pytest.approx(sqrt(v))


def test_grouped_solver_matches_report_level_ols_with_unequal_replication(bills):
    extra = bills.iloc[[0, 4, 7]].assign(market="B", Expenditure=[800, 900, 4600])
    data = pd.concat([bills, extra], ignore_index=True)
    scale = np.arange(1, len(data) + 1)
    data["Quantity"] *= scale
    data["Expenditure"] *= scale
    fit = _fit(data, {"tin": "wave"})
    p = fit.prices().set_index("market")
    k = fit.conversions().set_index(["market", "u"])

    x = np.column_stack([data.market == "A", data.market == "B",
                         data.u == "tin", data.u == "basket"]).astype(float)
    y = np.log(data.Expenditure / data.Quantity).to_numpy()
    beta = np.linalg.lstsq(x, y, rcond=None)[0]
    error = y - x @ beta
    cov = np.linalg.inv(x.T @ x) * (error @ error / (len(data) - 4))
    assert p.loc[["A", "B"], "price"].tolist() == pytest.approx(np.exp(beta[:2]))
    for j, u in enumerate(("tin", "basket"), 2):
        row = k.loc["B", u]
        assert row.price_equivalent == pytest.approx(np.exp(beta[j]))
        assert row.equivalent_se_log == pytest.approx(sqrt(cov[j, j]))
        assert row.price_equivalent_cov_log == pytest.approx(cov[1, j])
        assert row.native_price_se_log ** 2 == pytest.approx(cov[1, 1] + cov[j, j] + 2 * cov[1, j])


def test_local_scope_preserves_identified_native_prices_without_an_anchor(bills):
    fit = _fit(bills)
    p = fit.prices().set_index("market")
    assert p.loc["A", "price"] == pytest.approx(400)
    assert p.loc["B", "price_status"] == "unanchored"
    assert pd.isna(p.loc["B", "price"])
    k = fit.conversions().set_index(["market", "u"])
    assert k.loc[("A", "tin"), "price_equivalent"] == pytest.approx(2)
    for u, price in (("tin", 1000), ("basket", 3000)):
        row = k.loc["B", u]
        assert row.factor_status == "unanchored" and pd.isna(row.price_equivalent)
        assert pd.isna(row.price_equivalent_cov_log)
        assert row.native_price == pytest.approx(price)
        assert row.native_price_se_log == pytest.approx(log(2))
        assert row.native_places == ("B",)


def test_excluded_controls_leave_only_estimable_sums_in_a_shared_component(bills):
    data = bills.assign(eligible=bills.u.ne("kg"))
    fit = _fit(data, {"tin": "wave"})
    p = fit.prices()
    assert p.price_status.eq("unanchored").all() and p.price.isna().all()
    k = fit.conversions().set_index(["market", "u"])
    assert k.price_equivalent.isna().all() and k.price_equivalent_cov_log.isna().all()
    assert k.loc[("A", "tin"), "native_price"] == pytest.approx(800)
    assert k.loc[("B", "basket"), "native_price"] == pytest.approx(3000)
    assert k.loc[("B", "basket"), "native_places"] == ("A", "B")


def test_saturated_fit_has_no_sampling_errors(bills):
    fit = _fit(bills.iloc[::2], {"tin": "wave"})
    assert fit.prices().price_se_log.isna().all()
    k = fit.conversions().set_index(["market", "u"])
    basket = k.loc["B", "basket"]
    assert basket.price_equivalent == pytest.approx(6)
    assert basket.native_price == pytest.approx(1500)
    assert pd.isna(basket.equivalent_se_log) and pd.isna(basket.native_price_se_log)
    assert pd.isna(basket.price_equivalent_cov_log)
    assert k.loc[("B", "kg"), "factor_se_log"] == 0


@pytest.mark.parametrize("n", [1, 2])
def test_indirect_native_price_uses_two_disjoint_anchored_components(bills, n):
    # No tin buyer in B. A's fitted tin effect can be paired with B's
    # separately estimated price, even with no residual df for B.
    other = bills.iloc[:n].assign(market="B", Expenditure=[100, 400][:n])
    fit = _fit(pd.concat([bills.iloc[:4], other], ignore_index=True), {"tin": "wave"})
    tin = fit.conversions().set_index(["market", "u"]).loc["B", "tin"]
    assert tin.native_n == 0 and tin.factor_n == 2
    assert tin.factor_places == ("A",) and tin.native_places == ("A", "B")
    assert tin.native_price == pytest.approx(200 if n == 1 else 400)
    if n == 1:
        assert pd.isna(tin.native_price_se_log) and pd.isna(tin.price_equivalent_cov_log)
    else:
        assert tin.price_equivalent_cov_log == 0
        assert tin.native_price_se_log == pytest.approx(sqrt(3) * log(2))


@pytest.mark.parametrize("scope,estimated", [
    ("local", [True, False, False, False]),
    ("wave", [True, True, False, False]),
    ("market", [True, False, True, False]),
    ("country", [True, True, True, True]),
])
def test_scopes_apply_to_an_individual_unit_within_period(bills, scope, estimated):
    later = bills.iloc[4:6].assign(market="A", period="fall")
    next_round = bills.iloc[4:6].assign(period="winter", t="r2")
    data = pd.concat([bills, later, next_round], ignore_index=True)
    fit = _fit(data, {"tin": scope})
    p = fit.prices().set_index(["period", "market"])
    keys = [("spring", "A"), ("spring", "B"), ("fall", "A"), ("winter", "B")]
    assert p.loc[keys, "price"].notna().tolist() == estimated
    assert fit.conversions().u.eq("basket").sum() == 1
    if scope == "country":
        assert p.loc[("winter", "B"), "price_periods"] == ("fall", "spring", "winter")
        assert p.loc[("winter", "B"), "price"] == pytest.approx(500)


@pytest.mark.parametrize("field,other", [
    ("country", "Elsewhere"), ("currency", "XXX"), ("unit", "L"),
    ("stage", "farmgate"), ("form", "flour"), ("good", "rice"),
])
def test_country_scope_cannot_cross_price_definitions(bills, field, other):
    # Even currencies in one market and period define separate catalogues.
    data = bills.assign(market="A")
    data.loc[4:, field] = other
    fit = _fit(data, {"tin": "country"})
    p = fit.prices().set_index(field)
    assert len(p) == 2 and p.loc[other, "price_status"] == "unanchored"


@pytest.mark.parametrize("unit,small,codes", [("kg", "g", {"g", "kg", "tonne"}),
                                               ("L", "ml", {"ml", "L"})])
def test_definitions_are_offsets_without_factor_samples(bills, unit, small, codes):
    data = bills.iloc[:2].assign(unit=unit, u=[small, unit], Quantity=[250, 1],
                                 Expenditure=[100, 400])
    fit = _fit(data)
    assert fit.prices().price.item() == pytest.approx(400)
    k = fit.conversions().set_index("u")
    assert set(k.index) == codes
    assert k.factor_status.eq("exact").all() and k.factor_n.isna().all()
    assert k.factor_se_log.eq(0).all() and k.factor_places.map(len).eq(0).all()
    assert k.loc[small, "native_price"] == pytest.approx(.4)
    assert k.loc[small, "native_n"] == 1


def test_admission_preserves_source_index_and_excluded_bills_cannot_influence_fit(bills):
    extra = pd.concat([bills.iloc[[0]]] * 10, ignore_index=True).assign(market="B")
    extra = extra.astype({"Quantity": "Int64", "Expenditure": "Float64"})
    extra.loc[0, "eligible"] = False
    extra.loc[1:3, "Quantity"] = [0, -1, None]
    extra.loc[4:6, "Expenditure"] = [0, -1, None]
    extra.loc[7, "market"] = None
    extra.loc[8, "u"] = None
    extra.loc[9, "unit"] = None
    data = pd.concat([bills, extra], ignore_index=True).astype(
        {"eligible": "boolean", "u": "category", "Quantity": "Int64", "Expenditure": "Float64"})
    data.index = pd.MultiIndex.from_arrays(
        [data.country, data.t, data.u, np.arange(len(data))[::-1]],
        names=["country", "t", "u", "id"])
    original = data.copy(deep=True)
    p, k, admitted = cd.estimate(data, scopes={"tin": "wave"})
    assert admitted.index.identical(data.index) and admitted.dtype == bool
    assert admitted.tolist() == [True] * len(bills) + [False] * len(extra)
    pd.testing.assert_frame_equal(data, original)
    data.loc[~admitted & data.Expenditure.gt(0), "Expenditure"] = 999_999
    revised_p, revised_k, _ = cd.estimate(data, scopes={"tin": "wave"})
    pd.testing.assert_frame_equal(p, revised_p)
    pd.testing.assert_frame_equal(k, revised_k)
    assert p.price_n.sum() == len(bills) and k.native_n.sum() == len(bills)
    assert p.set_index("market").loc["B", "price"] == pytest.approx(500)


def test_unsupported_cell_cannot_borrow_a_ratio_without_a_local_price(bills):
    data = bills.copy()
    data.loc[data.market == "B", "eligible"] = False
    fit = _fit(data, {"tin": "wave"})
    price = fit.prices().set_index("market").loc["B"]
    assert price.price_status == "unsupported" and price.price_n == 0
    assert price.price_places == price.price_periods == ()
    tin = fit.conversions().set_index(["market", "u"]).loc["B", "tin"]
    assert tin.factor_status == tin.native_status == "unsupported"
    assert pd.isna(tin.price_equivalent) and pd.isna(tin.native_price)
    assert _fit(data.assign(currency=None)).conversions().empty
    assert _fit(data.iloc[:0]).prices().empty


@pytest.mark.parametrize("field,value", [
    ("eligible", 1), ("eligible", None), ("Quantity", True), ("Expenditure", "1"),
    ("Quantity", np.inf), ("unit", "L"), ("market", " untrimmed"),
])
def test_malformed_evidence_is_rejected(bills, field, value):
    with pytest.raises(ValueError):
        cd.estimate(bills.assign(**{field: value}))


@pytest.mark.parametrize("scopes", [{"kg": "market"}, {"missing": "wave"}, {"tin": "world"}])
def test_invalid_sharing_rules(bills, scopes):
    with pytest.raises(ValueError, match="sharing rule"):
        cd.estimate(bills, scopes=scopes)


def test_ambiguous_keys_and_period_ids_are_rejected(bills):
    with pytest.raises(ValueError, match="unique"):
        cd.estimate(pd.concat([bills, bills]))
    with pytest.raises(ValueError, match="period"):
        cd.estimate(bills.assign(t=["r1"] * 4 + ["r2"] * 4))


def test_extreme_bills_cannot_produce_zero_or_infinite_catalogue_prices(bills):
    with pytest.raises(ArithmeticError):
        cd.estimate(bills.iloc[:1].assign(Quantity=1e200, Expenditure=1e-200))
    with pytest.raises(ArithmeticError):
        cd.estimate(bills.iloc[:1].assign(Expenditure=1e307))  # Price per tonne overflows.


def test_dense_limit_counts_design_rows_instead_of_reports(bills, monkeypatch):
    many = pd.concat([bills] * 500, ignore_index=True)
    monkeypatch.setattr(cd, "_MAX_DESIGN_ELEMENTS", 16)
    prices, _, _ = cd.estimate(many, scopes={"tin": "wave"})
    assert prices.price_n.sum() == len(many)
    monkeypatch.setattr(cd, "_MAX_DESIGN_ELEMENTS", 15)
    with pytest.raises(ValueError, match="pooling"):
        cd.estimate(many, scopes={"tin": "wave"})


# Issue 2136: twelve sachet buyers, and a kg scale tied down by `n_kg` reports.
def _sachets(n_kg, kg_price, *, hold=0):
    data = pd.DataFrame(dict(
        country="Niger", t="2018-19", i=range(24), j="Example food", s="purchased", v="A",
        Quantity=1., u=["kg"] * n_kg + ["tin"] * (12 - n_kg) + ["sachet"] * 12,
        Expenditure=[kg_price] * n_kg + [500.] * (12 - n_kg) + [100.] * 12,
    )).set_index(["country", "t", "i", "j", "u", "s", "v"])
    # The first `hold` buyers (all buying in kg) are held out.
    holdout = pd.Series(np.arange(len(data)) < hold, index=data.index)
    fit = Metrology.capeau_dercon(data, currency="XOF", market="v", unit="kg",
                                  holdout=holdout if hold else None)
    rows = fit.measurements("food_acquired", role="acquisition")
    return fit, rows.xs("sachet", level="u").iloc[0]


@pytest.mark.parametrize("n_kg,kg_price,equivalent", [
    (12, 1000., .1), (1, 1000., .1), (1, 10., 10.),
])
def test_anchor_counts_separate_fits_that_immediate_support_cannot(n_kg, kg_price, equivalent):
    fit, sachet = _sachets(n_kg, kg_price)
    # Identical immediate support, native price and fitted SE in all three fits.
    assert (sachet.price_n, sachet.factor_n, sachet.native_n) == (24, 12, 12)
    assert sachet.native_price == pytest.approx(100)
    assert sachet.equivalent_se_log < 1e-9
    assert sachet.factor_status == "price_equivalent_only" and pd.isna(sachet.factor)
    assert sachet.price_equivalent == pytest.approx(equivalent)
    # Only the metric reports behind the scale differ. One kg purchase is a
    # single grouped row whether it stands alone or with eleven others.
    assert sachet.factor_anchor_n == sachet.price_anchor_n == n_kg
    k = fit.conversions().set_index("u")
    assert pd.isna(k.loc["kg", "factor_anchor_n"])
    assert fit.prices().price_anchor_n.tolist() == [n_kg]


@pytest.mark.parametrize("data", ["absent", "held_out"])
def test_without_a_metric_report_the_native_price_survives_and_the_kg_scale_does_not(data):
    fit, sachet = (_sachets(0, 100.) if data == "absent"
                   else _sachets(1, 1000., hold=1))
    assert sachet.factor_status == "unanchored" and sachet.factor_anchor_n == 0
    assert sachet.price_status == "unanchored" and sachet.price_anchor_n == 0
    assert pd.isna(sachet.price_equivalent) and pd.isna(sachet.equivalent_quantity)
    assert sachet.native_status == "estimated"
    assert sachet.native_price == pytest.approx(100)
    if data == "held_out":
        # Counted after the holdout: the held-out kg bill trains nothing.
        assert sachet.price_n == 23 and fit.prices().price_anchor_n.item() == 0


def test_held_out_metric_reports_leave_the_count_while_the_component_stays_anchored():
    # 5 of 12 kg households held out: the scale rests on the other 7, not 12.
    fit, sachet = _sachets(12, 1000., hold=5)
    assert sachet.factor_status == "price_equivalent_only"
    assert sachet.price_equivalent == pytest.approx(.1)
    assert sachet.factor_anchor_n == sachet.price_anchor_n == 7
    assert fit.prices().price_anchor_n.tolist() == [7]
    assert sachet.price_n == 19


@pytest.mark.parametrize("n", [1, 2])
def test_anchor_counts_follow_the_price_and_package_components_separately(bills, n):
    # B's price rests on its own n kg bills. Its tin equivalent comes from
    # the shared tin effect, identified by A's two kg bills.
    other = bills.iloc[:n].assign(market="B", Expenditure=[100, 400][:n])
    fit = _fit(pd.concat([bills.iloc[:4], other], ignore_index=True), {"tin": "wave"})
    p = fit.prices().set_index("market")
    assert p.price_anchor_n.to_dict() == {"A": 2, "B": n}
    k = fit.conversions().set_index(["market", "u"])
    assert k.loc[("B", "tin"), "factor_anchor_n"] == 2
    assert k.loc[("A", "tin"), "factor_anchor_n"] == 2
    assert k.loc[[("A", "kg"), ("B", "kg")], "factor_anchor_n"].isna().all()


def test_anchor_counts_cover_the_whole_shared_component(bills):
    fit = _fit(bills, {"tin": "wave"})
    assert fit.prices().set_index("market").price_anchor_n.to_dict() == {"A": 2, "B": 2}
    k = fit.conversions().set_index(["market", "u"])
    assert k.loc[("B", "basket"), "factor_anchor_n"] == 2
    local = _fit(bills).conversions().set_index(["market", "u"])
    assert local.loc[("B", "tin"), "factor_status"] == "unanchored"
    assert local.loc[("B", "tin"), "factor_anchor_n"] == 0
