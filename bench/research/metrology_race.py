"""Paired checks on prices and unit equivalents, separate from the maize pilot.

Run with survey access from the repository root:
    PYTHONPATH=. python bench/research/metrology_race.py

See .coder/ledger/metrology-race.md for source conventions. All outputs
are aggregate. No evaluation prices or weights are used to select penalties.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.model_selection import GroupKFold

import lsms_library as ll
from bench.research import metrology_panel as pilot
from lsms_library._food_iu import explicit_unit

# The nine staple/seasoning matches plus kale (sparse). No maize from
# the pilot, liquids, guessed product matches or aggregate substitutions.
ERHS_GOODS = ("Barley", "Chick Peas", "Coffee", "Cow Peas", "Horse Beans",
              "Kale (Gomen)", "Salt", "Sorghum", "Sugar", "Wheat")
ERHS_CONFLICTS = ("Big mada", "Small tomato can", "Gebete/Buchu", "Jemb",
                  "Efigne", "Temene", "Gembo")
METHODS = ("local", "market", "country", "hierarchy")
SEEDS = range(2026, 2031)
CELL = ["j", "t", "v"]
DISTRICT = ["j", "t", "Region", "District"]


def _purchases(native, geography, goods, *, erhs=False):
    """Strip survey kg before all estimation. Retain the native report index."""
    rows = pilot.purchase_fields(native).reset_index()
    rows = rows.loc[(rows.s == "purchased") & rows.j.isin(goods)
                    & rows.Quantity.gt(0) & rows.Expenditure.gt(0)].copy()
    bad = rows.u.isin(["Value", "Unknown", "Other", "Autre"]) | rows.u.str.isnumeric()
    if erhs:
        bad |= rows.t.eq("1994a") & rows.u.isin(ERHS_CONFLICTS)
    volume = [u for u in rows.u.dropna().unique()
              if explicit_unit(u) and explicit_unit(u)[0] == "L"]
    good = ~(bad | rows.u.isin(volume) | rows[native.index.names].isna().any(axis=1))
    rows = rows.loc[good].set_index(native.index.names)
    food = rows.join(geography, on=["t", "v"], validate="many_to_one")
    assert food.index.identical(rows.index) and food.index.is_unique
    assert food[geography.columns].notna().all().all()
    return food


def _scores(errors):
    """Log scores on the intersection. Count coverage over all targets."""
    common = errors.dropna()
    absolute = common.abs()
    med = common.median()
    return pd.DataFrame({
        "supported": errors.count(), "paired": len(common),
        "medae": absolute.median(), "mae": absolute.mean(),
        "signed": med, "mad": common.sub(med).abs().median(),
        "p90": absolute.quantile(.9),
    })


def _paired(errors, by, *, method="hierarchy"):
    """Difference in scores, then sensitivity to omitting one evaluation group.

    Predictions are fixed. This is a descriptive sensitivity check, not a
    confidence interval or a refit excluding the training data in that group.
    """
    common = errors.dropna().abs()
    groups = common.index.get_level_values(by)
    result = []
    for other in common.columns.drop(method):
        pair = common[[method, other]]

        def difference(rows):
            return rows[method].median() - rows[other].median()

        gaps = [difference(pair.loc[groups != g]) for g in groups.unique()]
        wins = [difference(pair.loc[groups == g]) for g in groups.unique()]
        result.append(dict(against=other, delta=difference(pair),
                           omit_min=min(gaps, default=np.nan), omit_max=max(gaps, default=np.nan),
                           wins=sum(d < -1e-10 for d in wins),
                           ties=sum(abs(d) <= 1e-10 for d in wins), groups=len(wins)))
    return pd.DataFrame(result).set_index("against")


def _report(title, errors, by):
    if not errors.index.is_unique or np.isinf(errors.to_numpy(dtype=float, na_value=np.nan)).any():
        raise ValueError("Expected one finite error or missing prediction per target")
    print(f"\n{title} ({len(errors)} targets)")
    print(_scores(errors).round(5).to_string())
    for key in [by, "j"]:
        print(f"Hierarchy minus competitor MedAE, omitting or comparing one {key} at a time")
        print(_paired(errors, key).round(5).to_string())
    paired = errors.dropna().abs().groupby(level="j")
    print("Median absolute errors by good on common support")
    print(paired.median().assign(n=paired.size()).round(4).to_string())
    extra = errors.loc[errors.local.isna(), ["country", "hierarchy"]]
    if len(extra):
        print(f"Where local CD is unavailable ({len(extra)} targets)")
        print(_scores(extra).round(5).to_string())


def _erhs_fit(food, method, held=None):
    return pilot.estimate(food, "medae" if method == "hierarchy" else method, held)


def _holdouts(food, seed, metric):
    """One out-of-sample error per household purchase. Fit inside each outer fold."""
    households = food.index.get_level_values("i")
    splitter = GroupKFold(5, shuffle=True, random_state=seed)
    errors = pd.DataFrame(index=food.index, columns=METHODS, dtype=float)
    anchors = np.zeros(len(food), dtype=int)
    for _, test in splitter.split(food, groups=households):
        held = pd.Series(False, index=food.index)
        held.iloc[test] = True
        control = pd.Series(metric & ~held.to_numpy(), index=food.index)
        counts = control.groupby(level=CELL).transform("sum")
        anchors[test] = counts.to_numpy()[test]
        for method in METHODS:
            fit = _erhs_fit(food, method, held)
            e = pilot.log_errors(fit)
            assert np.isnan(e[~held]).all()
            errors.loc[held, method] = e[test]
    return errors, anchors


def _same_locations(estimates, by):
    """Geometric means over locations shared by all supported competitors.

    Within one reference group the suppliers have nested support. Use
    the intersection of those with any estimate. Keep the unsupported
    methods missing. Fail on disjoint support instead of dropping a group.
    """
    logged = np.log(estimates)
    grouped = logged.groupby(level=by)
    available = grouped.transform("count").gt(0)
    use = (~available | estimates.notna()).all(axis=1)
    result = logged[use].groupby(level=by).mean()
    if not result.notna().equals(grouped.count().gt(0)):
        raise ValueError("No common locations for some supported methods")
    return result


def _district_errors(predictions, quotes, geo):
    """Aggregate the same villages within each unique source district quote.

    A method with more village coverage is also evaluated separately on
    extra districts. Never compare different subsets of villages within
    one matched district or multiply one quote by the number of villages.
    """
    quote = quotes.join(geo, on=["t", "v"]).reset_index()
    assert quote.u.eq("Kg").all() and quote.Price.gt(0).all()
    ref = quote.groupby(DISTRICT).Price
    if ref.nunique().ne(1).any():
        raise ValueError("Conflicting quotes in a district")
    prices = predictions.join(geo, on=["t", "v"])
    assert prices[["Region", "District"]].notna().all().all()
    matched = _same_locations(prices.set_index(["Region", "District"], append=True), DISTRICT)
    reference = np.log(ref.first().astype(float))
    return matched.sub(reference, axis=0).reindex(reference.index).astype(float)


def _erhs_prices(food, methods, *, return_options=False):
    """Optionally retain the exact fitted unit specifications for price comparisons."""
    fitted, options = {}, {}
    for method in methods:
        fit = _erhs_fit(food, method)
        prices = fit.prices().rename(columns={"good": "j", "market": "v"})
        fitted[method] = prices.set_index(CELL).price
        options[method] = fit.manifest["options"]
        assert options[method]["observations"] == len(food)
    result = pd.DataFrame(fitted, dtype=float)
    return (result, options) if return_options else result


def erhs():
    survey = ll.Country("EthiopiaRHS")
    geo = survey.cluster_features(waves=pilot.WAVES)[pilot.LEVELS]
    food = _purchases(survey.food_acquired(waves=pilot.WAVES), geo, ERHS_GOODS, erhs=True)
    metric = np.array([explicit_unit(u) is not None for u in food.index.get_level_values("u")])
    quotes = survey.community_prices(waves=pilot.WAVES)
    quotes = quotes[quotes.index.get_level_values("j").isin(ERHS_GOODS)]
    print("ERHS", len(food), "purchases,", metric.sum(), "metric,",
          food.index.unique("i").size, "households,",
          food.index.unique("v").size, "villages")
    predicted = _erhs_prices(food, METHODS)
    print("Anchored village prices", predicted.count().to_dict(), "of", len(predicted))
    print("District-good-rounds with purchases", food.groupby(DISTRICT).ngroups)
    _report("ERHS district prices vs dedicated price file",
            _district_errors(predicted, quotes, geo), "District")
    pooled = ["country", "hierarchy"]
    print("ERHS on all district quotes supported by the two broadest estimators")
    print(_scores(_district_errors(predicted[pooled], quotes, geo)).round(5).to_string())
    # Remove other rounds altogether, including from inner model selection.
    single = pd.concat([_erhs_prices(frame, pooled)
                        for _, frame in food.groupby(level="t")])
    contrast = pd.concat([single.add_suffix("_one_wave"),
                          predicted[pooled].add_suffix("_panel")], axis=1)
    print("ERHS district prices, separate rounds vs panel")
    print(_scores(_district_errors(contrast, quotes, geo)).round(5).to_string())
    for seed in SEEDS:
        errors, anchors = _holdouts(food, seed, metric)
        if seed == SEEDS.start:
            _report("ERHS held-out metric purchases", errors[metric], "v")
            for band, subset in [("one", anchors == 1), ("multiple", anchors >= 2)]:
                print("Local metric training reports per test cell", band)
                print(_scores(errors[metric & subset]).round(5).to_string())
            _report("ERHS held-out native bills", errors[~metric], "v")
        # Each seed reuses the same households. Do not stack as extra observations.
        scores = _scores(errors[metric])
        print("Split", seed, "metric paired", scores.paired.iloc[0],
              "MedAE", scores.medae.round(5).to_dict(), "MAE", scores.mae.round(5).to_dict())


NIGER_WAVES = ("2018-19", "2021-22")
WHOLE = "Tiya (Entier)"
STRATUM = ["j", "Region", "Rural"]


def _lots(raw, names):
    """Market file, first quoted lot as in test_ehcvm_unit_weights.py:534.

    No size chosen to be close to a fitted value. The market's unqualified
    Tiya is interpreted as a whole measure, not a half or quarter Tiya.
    """
    usable = (raw.variete__lab.str.contains(r"\btiya\b", case=False, na=False)
              & raw.unite.eq("g") & raw.quantite1.gt(0) & raw.prix1.gt(0))
    # Do not translate other flours, miscellaneous condiments or dry
    # peppers into the household code for a different product or form.
    usable &= ~raw.produit__id.isin([18, 152])
    usable &= ~(raw.produit__id.eq(95) & raw.variete__lab.str.contains("sec", case=False))
    usable &= ~(raw.produit__id.eq(140) & raw.variete__lab.str.contains("poudre", case=False))
    lots = raw.loc[usable].copy()
    lots["j"] = lots.produit__id.map(names)
    lots["Region"] = lots.region.replace({"Tillaberi": "Tillabéri"})
    lots["Rural"] = lots.milieu.map({"Urbain": "Urban", "Rural": "Rural"})
    assert lots[["Region", "Rural"]].notna().all().all()
    lots["mass"] = lots.quantite1 / 1000
    lots["price"] = lots.prix1 / lots.mass
    return lots.dropna(subset=["j"])


def _niger_markets():
    """Join 2021 market products through that year's own household codebook."""
    from lsms_library.countries.Niger._.niger import _community_prices_maps, _s05_code_maps
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root

    base = countries_root() / "Niger"
    wave = base / NIGER_WAVES[-1]
    raw = get_dataframe(wave / "Data/ehcvm_prix_ner2021.dta")
    labels = get_dataframe(wave / "Data/s07b_me_ner2021.dta", categories_only=True)
    candidates = raw.loc[raw.variete__lab.str.contains("tiya", case=False, na=False)]
    shared = set(candidates.produit__id) & set(labels["s07bq01"])
    maps = _community_prices_maps(dirs=[wave / "_", base / "_"])
    names, _ = _s05_code_maps(shared, [], labels, *maps)
    return _lots(raw, names)


def _niger_fit(food, method, *, penalties=None, **joint):
    options = dict(country="Niger", currency="XOF", market="area", unit="kg")
    if method != "hierarchy":
        if penalties is not None or joint:
            raise ValueError("Extra settings require HCD")
        packages = [u for u in food.index.unique("u") if explicit_unit(u) is None]
        return ll.Metrology.capeau_dercon(food, scopes=dict.fromkeys(packages, method),
                                          **options)
    # Two levels below country. Remove the unused deepest level of the
    # pilot grid and the resulting duplicated candidate.
    grid = [(None, None), ((.5, None), None), (.5, None), (.05, None), (5., None),
            (.5, (1., None, None)), (.5, (1., 2., 4.)), (.05, .05)]
    return ll.Metrology.hierarchical_capeau_dercon(
        food, hierarchy=["Region"], penalties=grid if penalties is None else penalties, folds=5,
        criterion="metric_prices", loss="medae", **options, **joint)


def _tiya_predictions(food):
    """Read price and whole-unit equivalents from the fits on the same reports."""
    keys = ["good", "market"]
    price, mass, units = {}, {}, {}
    for method in METHODS:
        fit = _niger_fit(food, method)
        options = fit.manifest["options"]
        exclusions = options.get("provenance", {}).get("excluded_from_eligible", 0)
        assert options["observations"] == len(food) - exclusions
        if method == "local":
            print("Purchases admitted", options["observations"], "excluded", exclusions)
        p = fit.prices(waves=[NIGER_WAVES[-1]])
        u = fit.conversions(waves=[NIGER_WAVES[-1]])
        price[method] = p.set_index(keys).price
        units[method] = u.set_index([*keys, "u"]).price_equivalent
        whole = u.loc[u.u == WHOLE]
        mass[method] = whole.set_index(keys).price_equivalent
        if method == "hierarchy":
            selection = fit.manifest["options"]["selection"]
            print("Selection", pd.Series([r["reason"] for r in selection]).value_counts().to_dict())
    return {"price": pd.DataFrame(price, dtype=float), "mass": pd.DataFrame(mass, dtype=float),
            "units": pd.DataFrame(units, dtype=float)}


def _tiya_errors(predictions, reference, target):
    idx = reference.reset_index()
    wanted = pd.MultiIndex.from_arrays([idx.j, idx.Region + "/" + idx.Rural],
                                       names=["good", "market"])
    fitted = predictions[target].reindex(wanted).set_axis(reference.index)
    return np.log(fitted.div(reference[target].astype(float), axis=0))


def _weight_schedule(native, last, equivalents):
    """Secondary national check extending beyond the single vessel.

    Compare one geometric mean per product and unit with a single
    survey-table factor. A folded label can have multiple table weights.
    Omit those ambiguous keys and all mechanically defined units.
    """
    keys = last.index.to_frame(index=False)[["j", "area", "u"]]
    kg = native.Quantity_kg.reindex(last.index.droplevel("area"))
    keys["factor"] = kg.to_numpy(dtype=float, na_value=np.nan) / last.Quantity.to_numpy(float)
    keys = keys[keys.factor.gt(0) & keys.u.map(explicit_unit).isna()]
    by = ["j", "u"]
    group = keys.groupby(by).factor
    unique = np.isclose(group.min(), group.max(), atol=0, rtol=1e-6)
    reference = group.median()[unique]
    observed = keys.set_index(["j", "area", "u"]).index.unique()
    estimated = equivalents.rename_axis(observed.names).reindex(observed)
    matched = _same_locations(estimated, by)
    print("Nonmetric survey-table keys", len(unique), "ambiguous", (~unique).sum())
    return matched.reindex(reference.index).sub(np.log(reference), axis=0)


def niger():
    """Field check on the geography actually in the independent market survey."""
    survey = ll.Country("Niger")
    waves = list(NIGER_WAVES)
    geo = survey.cluster_features(waves=waves)[["Region", "Rural"]]
    market = _niger_markets()
    native = survey.food_acquired(waves=waves)
    food = _purchases(native, geo, market.j.unique())
    food = food.set_index((food.Region + "/" + food.Rural).rename("area"), append=True)
    last = food.xs(waves[-1], level="t", drop_level=False)
    # Evaluate only product-area cells where the household instrument
    # also reports this exact package. Never select on the fitted error.
    actual = last.reset_index()
    units = actual[actual.u == WHOLE].groupby(STRATUM).size()
    targets = market.groupby(STRATUM)[["mass", "price"]].median().join(
        units.rename("reports"), how="inner")
    print("\nNiger market check", len(targets), "matched targets of", len(units),
          "household cells, from", int(targets.reports.sum()), "whole Tiya reports")
    print("Source lots", len(market.join(targets[["reports"]], on=STRATUM, how="inner")))
    # Restrict fits by good only. Use all packages and markets of each good.
    food = food[food.index.get_level_values("j").isin(targets.index.unique("j"))]
    last = food.xs(waves[-1], level="t", drop_level=False)
    print(len(food), "purchases across waves,", len(last), "in the target wave")
    panel = _tiya_predictions(food)
    single = _tiya_predictions(last)
    print("Niger national conversion table vs area estimates for all packages")
    print(_scores(_weight_schedule(native, last, panel["units"])).round(5).to_string())
    # A sensitivity check on the source flag, on identical matched cells.
    flagged = market.loc[market.releve1.eq("oui")]
    sub = flagged.groupby(STRATUM)[["mass", "price"]].median()
    sub = sub.reindex(targets.index).dropna()
    for target in ("mass", "price"):
        both = _tiya_errors(panel, targets, target)
        one = _tiya_errors(single, targets, target)
        np.testing.assert_allclose(both.local, one.local, equal_nan=True, atol=1e-11)
        _report(f"Niger {target}, 2021–22 market Tiya vs household panel", both, "Region")
        print("All targets where the two broadest fits are available")
        print(_scores(both[["country", "hierarchy"]]).round(5).to_string())
        print("Limiting market rows to releve1 = oui")
        print(_scores(_tiya_errors(panel, sub, target)).round(5).to_string())
        contrast = pd.concat([one[["country", "hierarchy"]].add_suffix("_one_wave"),
                              both[["country", "hierarchy"]].add_suffix("_panel")], axis=1)
        print("Contribution of the earlier round, on common support")
        print(_scores(contrast).round(5).to_string())


if __name__ == "__main__":
    from argparse import ArgumentParser

    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--survey", choices=("erhs", "niger", "both"), default="both")
    args = parser.parse_args()
    if args.survey in ("erhs", "both"):
        erhs()
    if args.survey in ("niger", "both"):
        niger()
