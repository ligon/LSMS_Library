"""Do producer sales help HCD recover purchase prices or package sizes?

Niger EHCVM, using the same area and independent market lots as the
purchase-only comparison. Run with PYTHONPATH=. and authorized survey
access. Tables are aggregate. Keep logs private as library warnings
can identify individual reports. See .coder/ledger/metrology-sales.md.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.model_selection import GroupKFold

import lsms_library as ll
from bench.research.metrology_panel import log_errors
from bench.research.metrology_race import (
    NIGER_WAVES, SEEDS, STRATUM, WHOLE, _niger_fit, _niger_markets, _purchases,
    _paired, _scores, _tiya_errors, _tiya_predictions,
)
from lsms_library._food_iu import explicit_unit
from lsms_library.transformations import _purchase_gap_donors


GOODS = ("Mil", "Niébé/Haricots secs", "Sorgho", "Sésame", "Maïs en grain")
# Keep the unit grid fixed across suppliers. The last specification
# allows a persistent gap by region and area plus a country period effect.
GAPS = {"purchases": None, "separate": "separate", "constant": "constant",
        "varying": (1., (1., None, None))}
YEAR = NIGER_WAVES[-1]


def _area(frame):
    assert frame[["Region", "Rural"]].notna().all().all()
    return frame.set_index((frame.Region + "/" + frame.Rural).rename("area"), append=True)


def _sales(crops, geo):
    """Exact label and form screen, ledger §§3–4. No kilogram totals used."""
    r = crops.reset_index()
    paired = (r.crop.isin(GOODS) & r.Value_sold.gt(0) & r.Quantity_sold.gt(0)).fillna(False)
    grain = r.Condition_sold.eq("shelled") & r.condition.eq("shelled")
    # In 2018 'shelled' pools Grain with Décortiqué. Require actual grain.
    grain &= r.t.eq(YEAR) | (r.condition_sold_native.eq("Grain") & r.condition_native.eq("Grain"))
    agrees = r.Unit_sold.eq(r.u).fillna(False)
    matches = agrees & r.Unit_sold.isin(
        ["Kg", "Tiya", "Sac de 50 kg", "Sac de 100 kg"])
    # A missing unit, condition or response cannot corroborate a label.
    valid = (paired & grain.fillna(False) & matches
             & r[crops.index.names].notna().all(axis=1))
    columns = ["Quantity_sold", "Value_sold", "Unit_sold", "Condition_sold"]
    if "Derivation" in crops:
        columns.append("Derivation")
    s = r.loc[valid].set_index(crops.index.names)[columns]
    assert s.index.is_unique
    print("Positive sales in five goods", int(paired.sum()), "sold and harvest units agree",
          int((paired & agrees).sum()), "retained", len(s))
    return _area(s.join(geo, on=["t", "v"], validate="many_to_one"))


def _targets(sales, *, shared_tiya=True):
    # A crop tiya has no recorded size. Treat it as a whole measure,
    # never as the half or quarter tiya in the food schedule.
    label = WHOLE if shared_tiya else "Tiya (crop)"
    return pd.DataFrame(dict(good=sales.index.get_level_values("crop"), form="as_reported",
                             u=sales.Unit_sold.replace({"Tiya": label})), index=sales.index)


def _sacks(crops, sales):
    """Compare stated sizes with reported totals. Never supply totals as data."""
    keys = sales.index.droplevel("area")
    kg = crops.Quantity_sold_kg.reindex(keys).set_axis(sales.index)
    size = sales.Unit_sold.map({"Sac de 50 kg": 50., "Sac de 100 kg": 100.})
    agrees = kg.eq(sales.Quantity_sold * size).fillna(False)
    counts = agrees[size.notna()].groupby(level="crop", observed=True).agg(["sum", "size"])
    print("Sale sacks consistent with stated total kg")
    print(counts)
    return sales.loc[size.isna() | agrees]


def _inputs():
    n = ll.Country("Niger")
    waves = list(NIGER_WAVES)
    geo = n.cluster_features(waves=waves)[["Region", "Rural"]]
    native = n.food_acquired(waves=waves)
    food = _purchases(native, geo, GOODS)
    # 2018-19 includes bills computed from other households. Keep them
    # out of both estimation and scoring, even in the purchase-only fit.
    donors, _ = _purchase_gap_donors(food, np.ones(len(food), dtype=bool))
    print("Purchase pairs", len(food), "excluded by donor provenance", int((~donors).sum()))
    food = _area(food.loc[donors])
    crops = n.crop_production(waves=waves)
    sales = _sales(crops, geo)
    for source, key in ((food, "j"), (sales, "crop")):
        print(source.groupby([key, "t"], observed=True).size().unstack(fill_value=0))
    print(sales.groupby(["t", "Unit_sold"], observed=True).size().unstack(fill_value=0))
    for u in sales.Unit_sold.unique():
        if u != "Tiya":
            assert explicit_unit(u) is not None, u
    return food, sales, _sacks(crops, sales)


def _reference(food, lots):
    """Compare one target per product/area where buyers use whole tiyas."""
    r = food.reset_index()
    units = r[r.t.eq(YEAR) & r.u.eq(WHOLE)].groupby(STRATUM, observed=True).size()
    medians = lots.groupby(STRATUM, observed=True)[["mass", "price", "prix1"]].median()
    return medians.rename(columns={"prix1": "native"}).join(units.rename("reports"), how="inner")


def _earlier_targets(quotes, geo, weights):
    """2018 community quotes and independently tabulated area weights."""
    use = quotes.reset_index()
    use = use[use.j.isin(GOODS) & use.u.isin(["Kg", WHOLE]) & use.Price.gt(0)]
    assert use.Quantity.eq(1).all()
    # Two price slots in a cluster. Give each cluster one vote in its area.
    by_cluster = use.groupby(["t", "v", "j", "u"], observed=True).Price.median()
    located = by_cluster.to_frame().join(geo, on=["t", "v"], validate="many_to_one")
    assert located[["Region", "Rural"]].notna().all().all()
    cells = located.reset_index().groupby([*STRATUM, "u"], observed=True).Price.median()
    ref = cells.unstack().rename(columns={"Kg": "direct", WHOLE: "native"})

    # Restrict to weights actually collected in 2018. Use exact own
    # product labels. Numeric product codes change between food waves.
    w = weights.loc[weights.annee.eq(2018) & weights.produit.isin(GOODS)
                    & weights.unite.eq("Tiya") & weights.taille.eq("Entier")
                    & weights.mu.gt(0)].copy()
    area = w.strate.astype("string").str.extract(r"^(.+)(Urbain|Rural)$")
    w["Region"] = area[0].replace({"Tillabery": "Tillabéri"})
    w["Rural"] = area[1].replace({"Urbain": "Urban"})
    w["j"] = w.produit.astype("string")
    assert w[STRATUM].notna().all().all()
    mass = w.set_index(STRATUM).mu.astype(float) / 1000.
    ref = ref.join(mass.rename("mass"), how="outer", validate="one_to_one")
    # A ratio of two different surveys of lots. Keep the few direct
    # kilogram prices separate, even when both targets are available.
    ref["price"] = ref.native / ref.mass
    return ref


def _earlier():
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    n = ll.Country("Niger")
    waves = [NIGER_WAVES[0]]
    quotes = n.community_prices(waves=waves)
    geo = n.cluster_features(waves=waves)[["Region", "Rural"]]
    weights = get_dataframe(countries_root() / "Niger" / YEAR / "Data/ehcvm_nsu_ner2021.dta")
    return _earlier_targets(quotes, geo, weights)


def _fit(food, sales, gap, holdout=None, penalties=None, *, shared_tiya=True,
         price_penalties=None, price_targets=None):
    extra = ({} if gap is None else
             dict(sales=sales, sale_targets=_targets(sales, shared_tiya=shared_tiya),
                  sale_gap=gap))
    fit = _niger_fit(food, "hierarchy", holdout=holdout, penalties=penalties,
                     price_penalties=price_penalties, price_targets=price_targets, **extra)
    expected = len(food) + (len(sales) if gap is not None else 0)
    if holdout is None:
        assert fit.manifest["options"]["observations"] == expected
    return fit


def _buyer_prices(fit, year):
    """Hold the fitted package sizes fixed and refit intercepts on buyers."""
    rows = fit.measurements("food_acquired", role="acquisition", waves=[year])
    rows = rows[rows.evaluation.eq("in_fit")]
    kg = rows.quantity_as_coded.fillna(rows.equivalent_quantity)
    unit_price = np.log(rows.native_value / kg)
    return np.exp(unit_price.groupby([rows.good, rows.market], observed=True).mean())


def _retail(fit, year):
    """Keep supported native whole-tiya prices even when kg is unidentified."""
    p = fit.prices(waves=[year])
    u = fit.conversions(waves=[year])
    keys = ["good", "market"]
    retail = p[p.stage.eq("retail")].set_index(keys)
    whole = u[u.stage.eq("retail") & u.u.eq(WHOLE)].set_index(keys)
    return retail.price, whole.price_equivalent, whole.native_price


def _predictions(food, sales, penalties=None, *, shared_tiya=True, year=YEAR, refit=False):
    price, mass, native = {}, {}, {}
    for method, gap in GAPS.items():
        fit = _fit(food, sales, gap, penalties=penalties, shared_tiya=shared_tiya)
        print(method, "choice, scored metric buyers, gap status and log gap")
        for choice in fit.manifest["options"]["selection"]:
            detail = choice.get("gap", {})
            print(choice["good"], choice["selected"], choice["reports"],
                  detail.get("status"), detail.get("log_gap"))
        price[method], mass[method], native[method] = _retail(fit, year)
        if refit and method == "constant":
            price["buyer_refit"] = _buyer_prices(fit, year)
    return dict(price=pd.DataFrame(price, dtype=float), mass=pd.DataFrame(mass, dtype=float),
                native=pd.DataFrame(native, dtype=float))


def _spatial(errors):
    """Relative price or size within a crop. Give each common area one vote."""
    common = errors.dropna()
    by = common.groupby(level="j", observed=True)
    return common - by.transform("mean")


def _results(pred, reference):
    for target in ("price", "mass", "native"):
        e = _tiya_errors(pred, reference, target)
        print(target, len(e), "targets")
        print(_scores(e).round(5))
        print("Within-good spatial comparisons")
        print(_scores(_spatial(e)).round(5))
        paired = e.dropna().abs().groupby(level="j", observed=True)
        print(paired.median().assign(n=paired.size()).round(5))
        extra = e.loc[e.purchases.isna()].drop(columns="purchases")
        if not extra.empty:
            print("Beyond purchase coverage", len(extra))
            print(_scores(extra).round(5))
        print("Full support by estimator")
        print(e.abs().median().round(5))
        for key in ("j", "Region"):
            print("Constant minus alternatives, omit one", key)
            print(_paired(e, key, method="constant").round(5))


def _cd_comparison(food, ref, tuned, stable):
    """Re-estimate CD on exactly the same screened purchase sample."""
    cd = _tiya_predictions(food)
    for target in ("price", "mass"):
        baseline = _tiya_errors(cd, ref, target)
        fixed = _tiya_errors(stable, ref, target)
        hcd = _tiya_errors(tuned, ref, target)
        np.testing.assert_allclose(baseline.country, fixed.purchases, atol=1e-10)
        np.testing.assert_allclose(baseline.hierarchy, hcd.purchases, atol=1e-10)
        print("CD versus stable sizes with constant gap", target)
        for method in baseline:
            print(_scores(pd.concat([baseline[method], fixed.constant], axis=1)).round(5))


def _holdouts(food, sales, seed=2026, *, penalties=None):
    """Score each food bill once, withholding related sales before tuning."""
    homes = food.index.get_level_values("i")
    errors = pd.DataFrame(index=food.index, columns=list(GAPS), dtype=float)
    split = GroupKFold(5, shuffle=True, random_state=seed)
    for fold, (_, test) in enumerate(split.split(food, groups=homes)):
        mask = pd.Series(False, index=food.index)
        mask.iloc[test] = True
        excluded = sales.index.get_level_values("i").isin(homes[test])
        for method, gap in GAPS.items():
            fit = _fit(food, sales, gap, holdout=mask, penalties=penalties)
            size = len(food) - len(test) + (0 if gap is None else int((~excluded).sum()))
            assert fit.manifest["options"]["observations"] == size
            e = log_errors(fit)
            assert np.isnan(e[~mask]).all()
            errors.loc[mask, method] = e[test]
        print("Finished household fold", fold + 1, "held sales", int(excluded.sum()))
    return errors


def _sale_weight(buyers, sellers):
    """Within-region slope on training cluster means, restricted to [0, 1]."""
    def means(frame, bill, quantity):
        unit_value = np.log(frame[bill].astype(float) / frame[quantity].astype(float))
        return unit_value.groupby([frame.Region, frame.index.get_level_values("v")],
                                  observed=True).mean()

    x = means(sellers, "Value_sold", "Quantity_sold")
    y = means(buyers, "Expenditure", "Quantity")
    both = pd.concat({"sale": x, "purchase": y}, axis=1, join="inner")
    residual = both - both.groupby(level="Region", observed=True).transform("mean")
    ss = residual.sale @ residual.sale
    if ss <= 1e-12:
        return 0.
    return float(np.clip((residual.sale @ residual.purchase) / ss, 0., 1.))


def _cluster_check(food, sales, seed=2026):
    """Withhold every whole-tiya buyer in test clusters for the pilot good.

    One unit and no kg reports. The stage contrast and native prices can
    still be identified. Use independent sellers in the target clusters.
    """
    b = food.xs(YEAR, level="t", drop_level=False)
    a = sales.xs(YEAR, level="t", drop_level=False)
    b = b[(b.index.get_level_values("j") == "Niébé/Haricots secs")
          & (b.index.get_level_values("u") == WHOLE)]
    a = a[(a.index.get_level_values("crop") == "Niébé/Haricots secs")
          & a.Unit_sold.eq("Tiya")]
    clusters = b.index.get_level_values("v")
    prices = np.log(b.Expenditure.astype(float) / b.Quantity.astype(float))
    results = []
    split = GroupKFold(5, shuffle=True, random_state=seed)
    for fold, (train, test) in enumerate(split.split(b, groups=clusters)):
        held = pd.Series(False, index=b.index)
        held.iloc[test] = True
        regional = prices.iloc[train].groupby(b.Region.iloc[train], observed=True).mean()
        ref = prices.iloc[test].groupby(level="v").mean()
        region = b.Region.iloc[test].map(regional).astype(float).groupby(level="v").first()
        region.index = region.index.astype(str)
        predicted = {"region": region}
        for method, gap in GAPS.items():
            if gap is None or gap == "separate":
                # No buyers remain to fit a free local purchase intercept.
                continue
            fit = ll.Metrology.hierarchical_capeau_dercon(
                b, country="Niger", currency="XOF", market="v", unit="kg",
                hierarchy=["Region"], penalties=[(None, None)], holdout=held,
                sales=a, sale_targets=_targets(a), sale_gap=gap)
            offers = fit.conversions().query("u == @WHOLE")
            assert offers.price_equivalent.isna().all()
            wide = offers.pivot(index="market", columns="stage", values="native_price")
            predicted[method] = np.log(wide.retail)
            if method == "constant":
                predicted["raw_sales"] = np.log(wide.producer)
                # Estimate the weight without any target cluster or target
                # household. The regional slope absorbs the constant gap.
                held_ids = b.iloc[test].index.get_level_values("i")
                other = ~a.index.get_level_values("i").isin(held_ids)
                weight = _sale_weight(b.iloc[train], a.loc[other])
                print("Fold", fold + 1, "sale weight", round(weight, 4))
                predicted["blend"] = region + weight * (predicted[method] - region)
        ref.index = ref.index.astype(str)
        results.append(pd.DataFrame(predicted).reindex(ref.index).sub(ref, axis=0))
    return pd.concat(results, verify_integrity=True)


def _short_report(values, targets):
    if "direct" in targets:
        values = dict(values, direct=values["price"])
    for target in values:
        errors = _tiya_errors(values, targets.dropna(subset=target), target)
        print(target, len(errors), _scores(errors).round(5).to_string())


def _bill_report(food, sales, penalties):
    errors = _holdouts(food, sales, penalties=penalties)
    units = errors.index.get_level_values("u").to_numpy()
    metric = np.array([explicit_unit(u) is not None for u in units])
    for name, mask in [("metric", metric), ("whole tiya", units == WHOLE), ("native", ~metric)]:
        print("Held-out", name, int(mask.sum()))
        print(_scores(errors[mask]).round(5).to_string())


def main():
    food, sales, checked = _inputs()
    lots = _niger_markets()
    ref = _reference(food, lots)
    print("Whole tiya purchase areas with market lots", len(ref),
          "lots", len(lots.join(ref[["reports"]], on=STRATUM, how="inner")))
    print("Tuned unit penalties")
    tuned = _predictions(food, sales, refit=True)
    _results(tuned, ref)
    print("Affirmative market flags")
    _short_report(tuned, _reference(food, lots[lots.releve1.eq("oui")]))
    stable = [(None, None)]
    print("National unit size fixed across places and rounds")
    fixed = _predictions(food, sales, penalties=stable, refit=True)
    _results(fixed, ref)
    _cd_comparison(food, ref, tuned, fixed)

    loose = sales[~sales.Unit_sold.str.startswith("Sac")]
    for label, penalties in [("Tuned", None), ("Stable", stable)]:
        for name, buyers, sellers, shared in [
            ("No labeled sacks", food, loose, True),
            ("Only corroborated sacks", food, checked, True),
            ("Distinct crop tiya", food, sales, False),
            ("2021–22 alone", food.xs(YEAR, level="t", drop_level=False),
             sales.xs(YEAR, level="t", drop_level=False), True),
        ]:
            print(label, name)
            values = _predictions(buyers, sellers, penalties=penalties, shared_tiya=shared)
            _short_report(values, ref)

    early = _earlier()
    old = NIGER_WAVES[0]
    print("Earlier community quotes and weights")
    _short_report(_predictions(food, sales, penalties=stable, year=old), early)
    print("Earlier references, 2018–19 alone")
    _short_report(_predictions(food.xs(old, level="t", drop_level=False),
                               sales.xs(old, level="t", drop_level=False),
                               penalties=stable, year=old), early)
    print("Withhold cluster buyers. Log price per whole tiya")
    for seed in SEEDS:
        print("Cluster split", seed)
        print(_scores(_cluster_check(food, sales, seed)).round(5).to_string())
    print("Household splits, tuned units")
    _bill_report(food, sales, None)
    print("Household splits, stable units")
    _bill_report(food, sales, stable)


if __name__ == "__main__":
    main()
