"""Compare food price-ratio inference and HCD on common purchase evidence.

Run with authorized survey access and private logs. Only aggregate scores
leave the driver. See metrology_inference.md and ledger metrology-inference.
"""
from __future__ import annotations

import argparse

import numpy as np
import pandas as pd

import lsms_library as ll
from bench.research import metrology_prices as prices
from bench.research import metrology_race as race
from bench.research import metrology_uganda as ug
from lsms_library._food_iu import explicit_unit
from lsms_library.metrology._capeau_dercon import _price_node, _Reports
from lsms_library.metrology._hierarchical import _joint_fit
from lsms_library.transformations import _purchase_gap_donors


def _buyers(food):
    """Use matched purchases only. A second check in _fit guards the tail screen."""
    if "Quantity_kg" in food or not food.index.is_unique:
        raise ValueError("Use unique reports without survey weights")
    if not (food.index.get_level_values("s") == "purchased").all():
        raise ValueError("Only purchases may train the comparison")
    valid = (food.Quantity.gt(0) & food.Expenditure.gt(0)).to_numpy(bool, na_value=False)
    ok, _ = _purchase_gap_donors(food, valid)
    print("Matched reports", len(food), "retained", int(ok.sum()), flush=True)
    return food.loc[ok]


def _fit(food, country, spatial):
    """Use the grids of the earlier comparisons, without any market answers."""
    if country == "Niger":
        options = {"price_penalties": prices.GRID["district4"][:2]} if spatial else {}
        fit = race._niger_fit(food, "hierarchy", **options)
    else:
        erhs = country == "EthiopiaRHS"
        fit = ll.Metrology.hierarchical_capeau_dercon(
            food, country=country, currency="ETB" if erhs else "UGX", market="v",
            unit="kg", hierarchy=race.pilot.LEVELS if erhs else prices.PATH[:-1],
            penalties=race.pilot.GRID, folds=5, loss="medae",
            price_penalties=prices.GRID["local8"] if spatial else None)
    expected = int((food.index.get_level_values("s") == "purchased").sum())
    if fit.manifest["options"]["observations"] != expected:
        raise ValueError("HCD and the ratio would see different purchases")
    return fit


def _read(food, country, inference):
    """Route both estimators through the live ladder with survey kg hidden."""
    survey = ll.Country(country, preload_panel_ids=False)
    method = ll.Metrology.ladder(inference=inference)
    result = method.apply(food, country=country, unit_kg=survey._unit_kg_factors(),
                          no_kg=survey._no_kg_factor_cells())
    if not result.iu.dropna().eq("kg").all():
        raise ValueError("Unexpected volume on the mass grid")
    return (result.Quantity_iu / food.Quantity).astype(float), result.iu_rung


def _estimates(food, country):
    """Read equivalents on exactly the same rows. Keep direct prices separately."""
    market = "area" if country == "Niger" else "v"
    kg, rung = _read(food, country, "median_price_ratio")
    factors = pd.DataFrame({"ratio": kg})
    direct = {}
    for name in ("hcd", "spatial"):
        def estimator(frame):
            if not frame.index.equals(food.index):
                raise ValueError("The live estimator saw a different sample")
            fit = _fit(frame, country, name == "spatial")
            p = fit.prices().rename(columns={"good": "j", "market": market})
            direct[name] = p.set_index(["j", "t", market]).price.astype(float)
            return fit

        factors[name], _ = _read(food, country, estimator)
    return factors, direct, rung


def _prices(food, factors, market, *, common=False):
    """Geometric mean unit value per kg within food, wave and market."""
    uv = food.Expenditure / food.Quantity
    series = np.log(factors.rdiv(uv.astype(float), axis=0))
    if common:
        series = series.dropna()
    return np.exp(series.groupby(level=["j", "t", market], observed=True).mean())


def _smooth(food, kg, market):
    """Hold unit estimates fixed. Apply HCD's price regression to log unit values."""
    levels = ["Region"] if market == "area" else race.pilot.LEVELS
    penalties = prices.GRID["district4"][:2] if market == "area" else prices.GRID["local8"]
    keys = ["j", "t", market]
    # Each adjusted value is a buyer's log unit value minus a fixed log
    # offset. Either model's units enter only here, never as new anchors
    # for another estimation of the units.
    adjusted = np.log(food.Expenditure.astype(float) / food.Quantity / kg)
    d = food[levels].assign(y=adjusted).reset_index()
    cells = d.groupby([*keys, *levels], observed=True).y.agg(["count", "mean"]).reset_index()
    cells = cells.loc[cells["count"] > 0].rename(columns={market: "market"})
    cells = cells.assign(period=cells.t, stage="retail")
    output = {}
    for good, group in cells.groupby("j", observed=True):
        paths, edges = {}, {}
        for row in group.itertuples(index=False):
            paths[row.market] = (*[getattr(row, key) for key in levels], row.market)
            edges[_price_node(row), None] = _Reports(n=row.count, mean=row.mean)
        fits, _ = _joint_fit(edges, paths, None, None, None, price=penalties)
        for node, _ in edges:
            output[good, node[1], node[3]] = fits[node].contrast(node)[0]
    index = pd.MultiIndex.from_tuples(list(output), names=keys)
    return pd.Series(output.values(), index=index, dtype=float)


def _predict(food, country, pool):
    market = "area" if country == "Niger" else "v"
    factors, direct, rung = _estimates(food, country)
    print(country, "convertible purchase counts", factors.count().to_dict(), flush=True)
    # The unit rung can use other products. HCD separates goods.
    wider, wide_rung = _read(pool, country, "median_price_ratio")
    factors["wide"] = wider.reindex(food.index)
    item = ["item_unit", "item_unit_tight"]
    if not wide_rung.reindex(food.index).isin(item).equals(rung.isin(item)):
        raise ValueError("Changing the pool changed the item-specific rung")
    # Reuse the fitted HCD equivalents for the target goods. This also
    # exercises the public interface for a user-supplied Series.
    def reuse_hcd(frame):
        return factors.hcd.reindex(frame.index)

    order = ["item_unit", reuse_hcd, "median_price_ratio"]
    hybrid, _ = _read(pool, country, order)
    factors["hybrid"] = hybrid.reindex(food.index)
    local = _prices(food, factors.drop(columns="spatial"), market)
    # With unrestricted price effects, FWL gives exactly this mean in logs.
    np.testing.assert_allclose(local.hcd, direct["hcd"].reindex(local.index),
                               atol=1e-8, rtol=1e-8, equal_nan=True)
    local["spatial"] = direct["spatial"]
    # Conditioning on all spatial HCD offsets should recover the joint
    # fit by the price normal equations, before matching other suppliers.
    check = _smooth(food, factors.spatial, market)
    np.testing.assert_allclose(check, direct["spatial"].reindex(check.index),
                               atol=1e-8, rtol=1e-8)
    same = factors.dropna()
    matched = _prices(food, same.reindex(food.index), market, common=True)
    for name in factors:
        matched[name + "_pooled"] = _smooth(food, same[name].reindex(food.index), market)
    return factors, local, matched, rung


def _show(title, errors, *, by=None):
    """Report pairs separately, so a third candidate never shrinks a pair."""
    print("\n", title, "targets", len(errors), flush=True)
    if np.isinf(errors.to_numpy(dtype=float)).any():
        raise ValueError("Expected finite errors or unsupported targets")
    for other in errors.columns[1:]:
        both = errors[[errors.columns[0], other]]
        print(race._scores(both).round(5).to_string())
        if by is not None:
            for level in ("j", by):
                print("Omitting one", level, race._paired(
                    both, level, method=other).round(5).to_string())
            for col in both:
                extra = both.loc[both.isna().sum(axis=1) == 1, col].dropna().abs()
                print("Only", col, len(extra), "MedAE", round(extra.median(), 5))


def _panel(title, panel, single):
    for name in panel:
        pair = pd.DataFrame({"wave": single[name], "panel": panel[name]})
        _show(title + " " + name, pair)


def _relative(errors, reference):
    """Center within food and round. A flat price has zero spatial variation."""
    frame = errors[["ratio", "wide", "hcd", "spatial", "hybrid"]].copy()
    frame["flat"] = -np.log(reference)
    print("Within food-wave on joint support")
    print(prices._within(frame).round(5).to_string())


def _diagnose(errors, reference, rung):
    """Exploratory after the first pass. No answer informs a fitted weight."""
    rows = reference.reset_index()
    index = pd.MultiIndex.from_arrays([rows.j, rows.Region + "/" + rows.Rural])
    source = rung.reindex(index).set_axis(errors.index)
    for label in source.dropna().unique():
        subset = errors.loc[source.eq(label), ["ratio", "hcd"]]
        _show("Niger whole Tiya via " + label, subset)
    only = errors.hcd.isna() & errors.ratio.notna()
    print("Only ratio by source", source[only].value_counts().to_dict(),
          "MedAE", round(errors.ratio[only].abs().median(), 5))
    item = source.isin(["item_unit", "item_unit_tight"])
    blend = pd.DataFrame({"ratio": errors.ratio, "hcd_first": errors.hcd.fillna(errors.ratio),
                          "item_first": errors.ratio.where(item).fillna(errors.hcd),
                          "item_hcd_unit": errors.ratio.where(item).fillna(
                              errors.hcd).fillna(errors.ratio)})
    _show("Niger order of back-ups", blend)
    joint = errors.dropna().abs()
    print("By good, equal weight per good")
    print(joint.groupby(level="j").median().mean().round(5))
    print("Median absolute error by good")
    print(joint.groupby(level="j").median().round(5).to_string())


def _tiya(food, pool):
    factors, local, matched, rung = _predict(food, "Niger", pool)
    year = race.NIGER_WAVES[-1]
    whole = factors.xs((year, race.WHOLE), level=["t", "u"])
    by = whole.groupby(level=["j", "area"], observed=True)
    if (by.max() / by.min() > 1 + 1e-12).any().any():
        raise ValueError("Multiple sizes within one area, food and wave")
    result = {"mass": by.first(), "price": local.xs(year, level="t"),
              "same": matched.xs(year, level="t")}
    output = {k: v.rename_axis(["good", "market"]) for k, v in result.items()}
    label = rung.xs((year, race.WHOLE), level=["t", "u"])
    output["rung"] = label.groupby(level=["j", "area"], observed=True).first()
    return output


def _supplied_tiya(native, last, ref):
    """Read the actual schedule only after the counterfactual fits are complete."""
    whole = last.xs(race.WHOLE, level="u", drop_level=False).reset_index()
    matched = whole.merge(ref.index.to_frame(index=False), on=race.STRATUM, validate="m:1")
    keys = matched.set_index(native.index.names).index
    kg, source = _read(native.loc[keys], "Niger", None)
    print("Supplied whole Tiya sources", source.value_counts().to_dict())
    matched["kg"] = kg.where(source.eq("survey_kg")).to_numpy()
    groups = matched.groupby(race.STRATUM, observed=True).kg
    size = groups.median().reindex(ref.index)
    goods = size.groupby(level="j", observed=True)
    print("Varying sizes within area", int((groups.max() / groups.min() > 1 + 1e-6).sum()),
          "across areas", int((goods.max() / goods.min() > 1 + 1e-6).sum()))
    return np.log(size / ref.mass)


def niger():
    survey = ll.Country("Niger")
    waves = list(race.NIGER_WAVES)
    geo = survey.cluster_features(waves=waves)[["Region", "Rural"]]
    lots = race._niger_markets()
    native = survey.food_acquired(waves=waves)
    pool = race._purchases(native, geo, native.index.unique("j"), erhs=False)
    pool = _buyers(pool.set_index((pool.Region + "/" + pool.Rural).rename("area"), append=True))
    food = pool[pool.index.get_level_values("j").isin(lots.j.unique())]
    print("Niger matched products", len(food), "purchases", food.index.unique("j").size, "goods")
    last = food.xs(waves[-1], level="t", drop_level=False)
    reports = last.xs(race.WHOLE, level="u").groupby(race.STRATUM, observed=True).size()

    def references(frame):
        return frame.groupby(race.STRATUM, observed=True)[["mass", "price"]].median().join(
            reports.rename("reports"), how="inner")

    ref = references(lots)
    flagged = references(lots[lots.releve1.eq("oui")])
    print("Niger matched cells", len(ref), "of", len(reports), "reports", ref.reports.sum(),
          "lots", len(lots.join(ref[["reports"]], on=race.STRATUM, how="inner")), flush=True)
    panel = _tiya(food, pool)
    single = _tiya(last, pool.xs(waves[-1], level="t", drop_level=False))
    for target in ("mass", "price"):
        errors = race._tiya_errors(panel, ref, target)
        short = errors[["ratio", "hcd", "spatial"]]
        full = errors[["wide", "hcd", "spatial", "hybrid"]]
        _show("Niger " + target, short, by="Region")
        _show("Niger full food pool " + target, full, by="Region")
        if target == "mass":
            supplied = _supplied_tiya(native, last, ref)
            _show("Niger supplied conversion",
                  pd.concat([supplied.rename("survey"), full], axis=1))
            _diagnose(short, ref, panel["rung"])
            print("Niger full food pool")
            _diagnose(full.rename(columns={"wide": "ratio"}), ref, panel["rung"])
        _show("Affirmative flag " + target, race._tiya_errors(panel, flagged, target))
        _panel("Niger " + target, errors, race._tiya_errors(single, ref, target))
        if target == "price":
            _show("Niger identical buyers", race._tiya_errors({"price": panel["same"]},
                                                              ref, "price"))
            relative = errors.assign(flat=-np.log(ref.price), t=waves[-1]).set_index("t", append=True)
            print("Within food on joint support")
            print(prices._within(relative).round(5).to_string())


def erhs():
    survey = ll.Country("EthiopiaRHS")
    year = "1997"
    waves = [*race.pilot.WAVES, year]
    geo = survey.cluster_features(waves=waves)[race.pilot.LEVELS]
    native = survey.food_acquired(waves=waves)
    pool = _buyers(race._purchases(native, geo, native.index.unique("j"), erhs=True))
    food = pool[pool.index.get_level_values("j").isin(race.ERHS_GOODS)]
    quotes = survey.community_prices(waves=waves)
    quotes = quotes[quotes.index.get_level_values("j").isin(race.ERHS_GOODS)]
    last = food.xs(year, level="t", drop_level=False)
    _, panel, matched, _ = _predict(food, "EthiopiaRHS", pool)
    _, single, _, _ = _predict(last, "EthiopiaRHS", pool.xs(year, level="t", drop_level=False))
    errors = race._district_errors(panel, quotes, geo)
    hold = errors.xs(year, level="t", drop_level=False)
    _show("EthiopiaRHS 1997", hold.drop(columns="wide"), by="District")
    _show("EthiopiaRHS 1997 full pool", hold[["wide", "hcd", "spatial", "hybrid"]],
          by="District")
    _show("EthiopiaRHS early", errors[errors.index.get_level_values("t") != year])
    same = race._district_errors(matched, quotes, geo)
    _show("EthiopiaRHS 1997 identical buyers", same.xs(year, level="t"))
    separate = race._district_errors(single, quotes, geo)
    _panel("EthiopiaRHS 1997", hold, separate.xs(year, level="t", drop_level=False))
    ref = quotes.join(geo, on=["t", "v"]).groupby(race.DISTRICT, observed=True).Price.first()
    _relative(hold, ref.reindex(hold.index))
    for name, group in prices._evidence(food, hold).items():
        if len(group):
            _show("EthiopiaRHS 1997 " + name, group)


def _uganda_inputs():
    """Use crop reports as targets only. Never append sale bills or own valuations."""
    country = ll.Country("Uganda")
    food = country.food_acquired(waves=ug.WAVES, labels="Aggregate")
    crops = country.crop_production(waves=ug.WAVES)
    sample = country.sample(waves=ug.WAVES)[["Region", "District"]]
    rates = ug._reports(food, crops)
    packages = [u for u in ug.PACKAGES if explicit_unit(u) is None]
    rates = rates[rates.role.eq("K") & rates.u.isin(packages)]
    native = race.pilot.purchase_fields(food).reset_index()
    keep = (native.u.isin([*ug.MASS, *packages]) & native.s.eq("purchased")
            & native.Quantity.gt(0) & native.Expenditure.gt(0))
    matched = native.j.isin(ug.FORM)
    buyers = _buyers(native[keep & matched].set_index(food.index.names))
    # Vary only the foods contributing to the cross-food ratio. Aggregate
    # labels collapse some native keys, so retain a positional key here.
    other = native[keep & ~matched].dropna(subset=food.index.names)
    extra = _buyers(other.set_index(food.index.names, append=True)).droplevel(0)
    # Each rate asks for one unit. Neither the harvest count nor its weight is
    # a regressor. Keep the reference outside every estimator input.
    request = rates[["i", *ug.CELL]].assign(s="request", Quantity=1., Expenditure=np.nan)
    joined = pd.concat([buyers.reset_index(), request.assign(target=rates.y)], ignore_index=True)
    boundary = len(joined)
    joined = pd.concat([joined, extra.reset_index()], ignore_index=True)
    joined = joined.join(sample, on=["i", "t"], validate="m:1")
    # Uganda's v can change meaning, even across districts within a round.
    full = prices._paths(joined)
    rows = full[full.index < boundary]
    more = full[full.index >= boundary]
    print("Uganda eligible buyers", rows.s.eq("purchased").sum(), "other purchases",
          len(more), "other goods", more.j.nunique())
    return rows.reset_index(drop=True), full.reset_index(drop=True)


def _fold(rows, test):
    """Every purchase of every scored household stays out, including prior rounds."""
    buyers = rows.s.eq("purchased") & ~rows.i.isin(rows.i[test])
    train = rows[buyers]
    ask = rows[test]
    if ask.s.ne("request").any() or ask.Expenditure.notna().any():
        raise ValueError("Targets must be unpriced requests")
    keys = ["i", "t", "v", "j", "u", "s"]
    return pd.concat([train, ask])[keys + ["Region", "District", "Quantity",
                                           "Expenditure"]].set_index(keys)


def uganda():
    rows, full = _uganda_inputs()
    targets = rows[rows.s.eq("request")]
    print("Uganda target households", targets.i.nunique(),
          "reports by good", targets.j.value_counts().to_dict())
    folds = ug._folds(rows, seed=2026)
    errors = pd.DataFrame(index=rows.index, columns=["ratio", "hcd", "spatial"], dtype=float)
    for k in np.unique(folds):
        test = rows.s.eq("request") & (folds == k)
        food = _fold(rows, test)
        factors, _, rung = _estimates(food, "Uganda")
        request = factors.xs("request", level="s").copy()
        source = rung.xs("request", level="s")
        item = source.isin(["item_unit", "item_unit_tight"])
        wide = _fold(full, test.reindex(full.index, fill_value=False))
        kg, broad = _read(wide, "Uganda", "median_price_ratio")
        broad = broad.xs("request", level="s")
        if not broad.index.equals(request.index):
            raise ValueError("Varying the food pool changed the held-out requests")
        print("Ratio sources", source.value_counts().to_dict(), "wider pool",
              broad.value_counts().to_dict())
        request["wide"] = kg.xs("request", level="s")
        for name in ("hcd", "spatial"):
            request["item_" + name] = request.ratio.where(item).fillna(request[name]).fillna(
                request.ratio)
        for name in request:
            errors.loc[test, name] = np.log(request[name].to_numpy()) - rows.target[test]
        print("Fold", k, "reports", test.sum(), "supported",
              errors.loc[test].count().to_dict(), flush=True)
    errors = errors[rows.s.eq("request")]
    errors.index = pd.MultiIndex.from_frame(rows.loc[errors.index, ["j", "Region", "t", "u"]])
    _show("Uganda reported kg per unit", errors, by="Region")
    for name in ("hcd", "spatial"):
        joint = errors[["ratio", name]].dropna()
        print(name, "MedAE by good", joint.abs().groupby(level="j").median().round(4))


if __name__ == "__main__":
    studies = {"Niger": niger, "EthiopiaRHS": erhs, "Uganda": uganda}
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("countries", nargs="*", default=list(studies))
    for name in parser.parse_args().countries:
        studies[name]()
