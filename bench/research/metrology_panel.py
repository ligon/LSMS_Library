"""Compare local price and package estimates in the unbalanced ERHS panel.

Run PYTHONPATH=. python bench/research/metrology_panel.py with survey access.
Print aggregate diagnostics only. No saved fit or household-level output.
The repeated splits reuse observations. They measure split sensitivity and
do not increase the number of independent reports.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from sklearn.model_selection import GroupKFold

import lsms_library as ll
from lsms_library._food_iu import explicit_unit

WAVES = ["1994a", "1994b", "1995"]
LEVELS = ["Region", "District"]  # District is the woreda.
# Persistent penalties at region, woreda, PA. Time starts at country.
# Penalties multiply sums of squared effects on the log scale.
GRID = [
    (None, None), ((.5, None, None), None), ((.5, .5, None), None),
    (.5, None), (.05, None), (5., None), (.5, (1., None, None, None)),
    (.5, (1., 2., 4., 8.)), (.05, .05),
]
SCOPES = ["local", "market", "country"]
LOSSES = ["mae", "medae", "mad", "mse"]
METHODS = SCOPES + LOSSES + ["contrast_mae"] + ["masked_" + loss for loss in LOSSES]


def purchase_fields(native):
    """Keep provenance for the standard purchase screen. Never supply survey weights."""
    return native[[c for c in ("Quantity", "Expenditure", "Derivation") if c in native]]


def purchases():
    """Use native matched pairs and stable panel IDs. See EthiopiaRHS/_/CONTENTS.org."""
    survey = ll.Country("EthiopiaRHS")
    native = survey.food_acquired(waves=WAVES)
    data = native.reset_index()
    data = data[(data.s == "purchased") & (data.j == "Maize")
                & data.Quantity.gt(0) & data.Expenditure.gt(0)]
    missing = data.v.isna() | data.i.isna()
    other = data.u.eq("31")  # Catch-all "Other" with no specification text.
    print("Positive pairs", len(data), "missing location or household", missing.sum(),
          "other code among complete pairs", (other & ~missing).sum())
    data = purchase_fields(data[~missing & ~other].set_index(native.index.names))
    geo = survey.cluster_features(waves=WAVES)[LEVELS]
    result = data.join(geo, on=["t", "v"], validate="many_to_one")
    assert result.index.identical(data.index)
    return result


def estimate(food, method, held=None):
    settings = dict(country="EthiopiaRHS", currency="ETB", market="v", unit="kg", holdout=held)
    if method in SCOPES:
        packages = [u for u in food.index.unique("u") if explicit_unit(u) is None]
        return ll.Metrology.capeau_dercon(food, scopes=dict.fromkeys(packages, method),
                                          **settings)
    prefix, _, loss = method.rpartition("_")
    targets = {"": "metric_prices", "contrast": "unit_contrasts", "masked": "masked_prices"}
    return ll.Metrology.hierarchical_capeau_dercon(
        food, hierarchy=LEVELS, penalties=GRID, folds=5,
        criterion=targets[prefix], loss=loss, **settings)


def summary(errors):
    """Compare exactly the same targets. Count supported targets separately."""
    common = errors.dropna()
    absolute = common.abs()
    center = common.median()
    stats = pd.DataFrame(dict(supported=errors.count(), mae=absolute.mean(),
                              medae=absolute.median(), median_error=center,
                              mad=common.sub(center).abs().median(), p90=absolute.quantile(.90),
                              rmse=np.sqrt(common.pow(2).mean())))
    print(f"Common support {len(common)} of {len(errors)}")
    print(stats.round(4).to_string())


def log_errors(fit):
    checks = fit.measurements("food_acquired", role="acquisition")
    return -np.log(checks.check_ratio.to_numpy(dtype=float))  # prediction / observed


def household_holdouts(food, metric):
    """Select penalties inside each training set. Hold the household out across waves."""
    households = food.index.get_level_values("i")
    repeats = []
    for seed in range(2026, 2031):
        result = pd.DataFrame(index=food.index, columns=METHODS, dtype=float)
        split = GroupKFold(5, shuffle=True, random_state=seed)
        for _, test in split.split(food, groups=households):
            held = pd.Series(False, index=food.index)
            held.iloc[test] = True
            for method in METHODS:
                e = log_errors(estimate(food, method, held))
                assert np.isnan(e[~held]).all()
                result.loc[held, method] = e[test]
        repeats.append(result)
    for name, which in (("Metric purchase prices", metric), ("Native package bills", ~metric)):
        print(name, "over five repeats")
        errors = pd.concat([r[which] for r in repeats], ignore_index=True)
        summary(errors)
        print("Without a local prediction")
        summary(errors.loc[errors.local.isna(), METHODS[len(SCOPES):]])


def hidden_anchors(food, metric):
    """Hide every metric buyer in one cell. Compare geometric mean prices by cell."""
    v, t, i = (food.index.get_level_values(k) for k in ("v", "t", "i"))
    targets = set(zip(v[metric], t[metric]))
    rows = []
    for market, period in sorted(targets):
        cell = np.asarray((v == market) & (t == period))
        test = cell & metric
        if not (cell & ~i.isin(i[test])).any():
            continue
        held = pd.Series(test, index=food.index)
        # Local CD necessarily loses this anchor. A cell receives one
        # error regardless of its number of hidden kg purchases.
        rows.append({m: log_errors(estimate(food, m, held))[test].mean() for m in METHODS[1:]})
    errors = pd.DataFrame(rows)
    print("Hidden local anchors", len(targets), "cells with remaining purchases", len(rows))
    summary(errors)
    print("Country and hierarchical models")
    summary(errors.drop(columns="market"))
    print("Without a time-stable market prediction")
    summary(errors.loc[errors.market.isna()].drop(columns="market"))


def hidden_size(food):
    """Withhold a stated size, keeping the bills. These are not weighings."""
    test = np.asarray(food.index.get_level_values("u") == "100 kg")
    masked = food.rename(index={"100 kg": "sack"}, level="u")
    assert masked.index.is_unique and "sack" not in food.index.unique("u")
    print("Masked 100 kg code", test.sum(), "reports")
    ratios = {}
    for method in METHODS:
        checks = estimate(masked, method).measurements("food_acquired", role="acquisition")
        ratios[method] = checks.price_equivalent.to_numpy(dtype=float)[test] / 100.
    ratios = pd.DataFrame(ratios)
    summary(np.log(ratios))
    print("Median predicted kg equivalent on each method's own support")
    print((ratios.median() * 100).round(2).to_string())


def main():
    food = purchases()
    keys = food.index.to_frame(index=False)
    metric = np.array([explicit_unit(u) is not None for u in keys.u])
    print("Reports", len(food), "metric", metric.sum(), "households", keys.i.nunique(),
          "markets", keys.v.nunique(), "market-rounds", keys[["v", "t"]].drop_duplicates().shape[0])
    for method in METHODS:
        fit = estimate(food, method)
        prices = fit.prices()
        choice = fit.manifest["options"].get("selection", [{}])[0].get("selected")
        print(method, "anchored", prices.price.count(), "selected grid index", choice,
              "maximum price", round(prices.price.max(), 3))
    household_holdouts(food, metric)
    hidden_anchors(food, metric)
    hidden_size(food)


if __name__ == "__main__":
    main()
