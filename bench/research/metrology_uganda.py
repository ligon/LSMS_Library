"""Can a reported farmgate valuation stand in for a producer sale?

Uganda UNPS, research only. Run with PYTHONPATH=. and authorized survey
access. Keep logs private as survey warnings can include report IDs.
See metrology_uganda.md and .coder/ledger/metrology-uganda.md §§2–5.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from scipy import sparse
from sklearn.model_selection import GroupKFold

import lsms_library as ll
from bench.research.metrology_race import SEEDS, _scores
from lsms_library._food_iu import explicit_unit
from lsms_library.metrology._hierarchical import _incidence, _ridge
from lsms_library.transformations import (
    _purchase_gap_donors, _screen_reported_factors, _weighted_median,
)


# Uganda/_/categorical_mapping.org. Bare grain labels exclude flour.
# Limit the comparison to the listed forms, even on the harvest side.
FORM = {
    "Beans": "dried_grain", "Maize": "dried_grain", "Millet": "dried_grain",
    "Sorghum": "dried_grain", "Sim Sim": "dried_grain", "Ground Nuts": "dried_with_shell",
    "Matoke": "fresh", "Cassava": "fresh", "Irish Potatoes": "fresh", "Sweet Potatoes": "fresh",
}
# Stated kg sizes supply offsets. Named vessels retain their capacity
# as part of the label. Their crop-specific mass is unknown.
MASS = ["Kg", "Sack (50 kgs)", "Sack (80 kgs)", "Sack (100 kgs)", "Sack (120 kgs)",
        "Basket (2 kg)", "Basket (5 kg)", "Basket (10 kg)", "Basket (20 kg)"]
PACKAGES = [f"{name} ({size})" for name in ("Bunch", "Cluster", "Heap", "Piece")
            for size in ("Small", "Medium", "Big")] + [
    "Plastic Basin (15 lts)", "Plastic Basin (5 ltrs)", "Tin (Debe) (20 lts)", "Cup/Mug(0.5lt)"]
CELL = ["j", "t", "v", "u"]
# Keep the UNPS panel fixed. GH 2152 added the earlier UNHS farm-level
# crop records to the same table after this comparison was designed.
WAVES = ["2009-10", "2010-11", "2011-12", "2013-14", "2015-16", "2018-19", "2019-20"]


def _reports(food, crops):
    """One mean log observation per household, role, wave, place, food and package."""
    f = food.reset_index()
    a = crops.reset_index()
    f = f[f.j.isin(FORM) & f.t.isin(a.t.unique()) & f.u.isin(MASS + PACKAGES)
          & f.Quantity.gt(0)]
    purchase, *_ = _purchase_gap_donors(f, f.s.eq("purchased") & f.Expenditure.gt(0))
    quote = f.s.eq("produced") & f.Price.gt(0)
    # Ledger §§3–4. Only one of Price and Expenditure/Quantity per source.
    sold = a.j.isin(FORM) & a.Quantity_sold.gt(0).fillna(False) & a.Value_sold.gt(0).fillna(False)
    agree = a.Unit_sold.eq(a.u).fillna(False)
    known = (a.Unit_sold.notna() & a.u.notna() & a.Unit_sold.ne("Unknown")
             & a.u.ne("Unknown"))
    form = a.condition.eq(a.j.map(FORM)).fillna(False)
    same_form = a.Condition_sold.eq(a.condition).fillna(False)
    sale = sold & form & same_form & agree & a.u.isin(MASS + PACKAGES)
    print("Positive sales", int(sold.sum()), "unknown unit(s)", int((sold & ~known).sum()),
          "disagree", int((sold & known & ~agree).sum()), "retained", int(sale.sum()))
    kg, _ = _screen_reported_factors(a, a.KgFactor)
    rate = form & a.Quantity.gt(0) & a.u.isin(PACKAGES) & np.isfinite(kg)
    rate = rate.to_numpy(dtype=bool, na_value=False)

    def block(rows, role, values):
        frame = rows[["i", *CELL]].copy()
        frame["role"] = role
        frame["y"] = np.log(np.asarray(values, dtype=float))
        return frame

    b, q, s = f[purchase], f[quote], a[sale]
    pairs = q[q.Expenditure.gt(0)]
    matches = np.isclose(pairs.Price.to_numpy(dtype=float),
                         (pairs.Expenditure / pairs.Quantity).to_numpy(dtype=float),
                         rtol=1e-6, atol=0.)
    print("Food valuation matches own unit value", int(matches.sum()), "of", len(pairs))
    rows = pd.concat([block(b, "B", b.Expenditure / b.Quantity), block(q, "F", q.Price),
                      block(s, "S", s.Value_sold / s.Quantity_sold),
                      block(a[rate], "K", kg[rate])],
                     ignore_index=True)
    if rows[["i", *CELL]].isna().any().any():
        raise ValueError("Expected complete survey keys")
    rows = rows[np.isfinite(rows.y)]
    return rows.groupby(["i", *CELL, "role"], observed=True, as_index=False).y.mean()


def _matches(rows, within_household=False):
    """Compare identical native units. Neither price levels nor kg enter."""
    keys = [*CELL, "i"] if within_household else CELL
    prices = rows[rows.role != "K"].groupby(keys + ["role"], observed=True).y.mean()
    table = prices.unstack("role").reindex(columns=["B", "S", "F"])
    return pd.DataFrame({"F/S": table.F - table.S, "B/F": table.B - table.F,
                         "B/S": table.B - table.S})


def _load():
    ug = ll.Country("Uganda")
    rows = _reports(ug.food_acquired(waves=WAVES, labels="Aggregate"),
                    ug.crop_production(waves=WAVES))
    sample = ug.sample(waves=WAVES)[["ea", "Region", "District"]]
    return rows.join(sample, on=["i", "t"], validate="m:1")


# Unit deviations use the same penalty of one throughout. No tuning
# on held-out prices or reported factors. K is a separate experiment.
MODELS = {"buyers": "B", "sales": "BS", "quotes": "BF", "pooled": "BSF",
          "split": "BSF", "by_wave": "BSF", "plus_kg": "BSFK",
          "flex_pooled": "BSF", "flex_split": "BSF", "flex_kg": "BSFK", "fixed_kg": "BSF"}


def _median(d, train, keys):
    """Median log kg per package reported by other households."""
    rates = d.loc[train & d.role.eq("K")].groupby(keys, observed=True).y.median()
    return d[keys].join(rates.rename("rate"), on=keys).rate


def _deviations(d, packages=PACKAGES):
    """HCD terms for region, wave and their interaction, excluding the root."""
    columns, rows = {}, []
    for u, t, region in d[["u", "t", "Region"]].itertuples(index=False, name=None):
        terms = []
        if u in packages:
            terms.append((u, (), t))
            if pd.notna(region):
                terms.extend([(u, (region,), None), (u, (region,), t)])
        rows.append([columns.setdefault(term, len(columns)) for term in terms])
    return _incidence(rows, len(columns)), list(columns)


def _fwl(x, y, cell, train, deviations=None):
    """Use HCD's FWL solver, exposing only identified contrasts.

    A -1 cell means a direct log kg observation with no price intercept.
    Keep these rows out of the price means. Give them an all-zero row
    in the averaging operator. Test outcomes never enter the operator.
    """
    cells = cell[train]
    priced = cells >= 0
    counts = np.bincount(cells[priced], minlength=cell.max() + 1)
    means = sparse.csr_matrix((1. / counts[cells[priced]],
                               (cells[priced], np.flatnonzero(priced))),
                              shape=(len(counts) + 1, len(cells)))

    # The unpenalized columns are national unit effects and source gaps.
    # A missing anchor or a gap aliased with a unit leaves a null space.
    # Fit in the row space and test *each* target against that same space.
    xw = x - (means @ x[train])[cell]
    left, s, vt = np.linalg.svd(xw[train], full_matrices=False)
    rank = s > np.finfo(float).eps * max(x.shape) * max(1., s.max(initial=0.))
    basis = vt[rank].T

    def identified(c):
        return np.linalg.norm(c - (c @ basis) @ basis.T, axis=1) < 1e-8

    design = sparse.csr_matrix(x @ basis)
    terms = [(i, (), None) for i in range(basis.shape[1])]
    penalties = [0.] * len(terms)
    if deviations is not None:
        dev, keys = deviations
        # Restrict sums to observed training incidence. Absent increments
        # predict zero, borrowing only the supported ancestors.
        used = np.unique(dev[train].indices)
        design = sparse.hstack([design, dev[:, used]], format="csr")
        terms.extend(keys[i] for i in used)
        penalties.extend([1.] * len(used))
    beta = np.empty(0)
    if terms:
        columns = {term: i for i, term in enumerate(terms)}
        beta = _ridge(design[train], y[train], np.ones(len(cells)), means, cells,
                      penalties, columns, [])
    fitted = design @ beta
    price = means @ (y[train] - fitted[train])
    support = np.r_[counts > 0, True][cell] & identified(xw)
    pred = np.where(support, fitted + price[cell], np.nan)

    def contrast(c, psu=None):
        # Sandwich SE for a single contrast in the unpenalized regression.
        # Cluster the FWL estimating equations by the survey design EA.
        if not identified(c[None, :])[0]:
            return np.nan, np.nan
        loading = c @ basis
        b = loading @ beta[:basis.shape[1]]
        if psu is None:
            return b, np.nan
        if deviations is not None:
            raise ValueError("Only unpenalized gaps have standard errors")
        influence = (left[:, rank] @ (loading / s[rank])) * (y[train] - pred[train])
        score = pd.Series(influence).groupby(psu[train], observed=True).sum()
        return b, np.linalg.norm(score) if len(score) > 1 else np.nan

    return pred, contrast


def _regressors(d, model, *, mass=MASS, packages=PACKAGES):
    """Common non-price part of the local and spatial fits (prices ledger §5)."""
    sizes = {u: np.log(explicit_unit(u)[1]) for u in mass}
    offset = d.u.map(sizes).fillna(0.).to_numpy(dtype=float)
    units = pd.get_dummies(d.u.where(d.u.isin(packages)), dtype=float)
    sale = d.role.eq("S").to_numpy(dtype=float)
    quote = d.role.eq("F").to_numpy(dtype=float)
    gaps = np.column_stack([sale, quote])
    if model in ("pooled", "flex_pooled"):
        gaps = gaps.sum(axis=1, keepdims=True)
    elif model == "by_wave":
        t = pd.get_dummies(d.t, dtype=float).to_numpy()
        gaps = np.column_stack([t * sale[:, None], t * quote[:, None]])
    x = np.column_stack([units, gaps])
    dev = _deviations(d, packages) if model.startswith("flex_") else None
    return offset, x, units.shape[1], dev


def _design(d, model):
    """One product/form. Prices are always local to a single wave."""
    offset, x, n_units, dev = _regressors(d, model)
    cell = d.groupby(["t", "v"], observed=True, sort=False).ngroup().to_numpy(copy=True)
    cell[d.role.eq("K").to_numpy(dtype=bool)] = -1
    y = d.y.to_numpy()
    allowed = d.role.isin(list(MODELS[model])).to_numpy()

    def fit(train):
        design, adjustment = x, offset
        if model == "fixed_kg":
            # Hold the local training median fixed wherever it exists.
            # Stated kg labels have no K rows. Other packages retain
            # their national effect when a median is unavailable.
            rate = _median(d, train, ["j", "u", "Region", "t"])
            design = x.copy()
            design[rate.notna(), :n_units] = 0.
            adjustment = offset + rate.fillna(0.).to_numpy()
        pred, contrast = _fwl(design, y - adjustment, cell, train & allowed, dev)
        return pred + adjustment, contrast, n_units

    return fit


def _ratios(rows, model="split", *, clustered=False):
    """Full-sample multiplicative S/B, F/B and F/S, each checked separately."""
    if model not in ("split", "flex_split") or (clustered and model != "split"):
        raise ValueError("Expected separate constant gaps, stable units for inference")
    data = rows[rows.ea.notna()] if clustered else rows
    ratios = {}
    for name, d in data.groupby("j", observed=True):
        _, contrast, n = _design(d, model)(np.ones(len(d), dtype=bool))
        sale, quote = np.eye(n + 2)[-2:]
        groups = d.ea.to_numpy() if clustered else None
        gap, se = contrast(quote - sale, groups)
        values = [contrast(sale)[0], contrast(quote)[0], gap]
        if clustered:
            values.extend([gap - 1.96 * se, gap + 1.96 * se])
        ratios[name] = np.exp(values)
    cols = ["S/B", "F/B", "F/S"] + (["lo", "hi"] if clustered else [])
    return pd.DataFrame.from_dict(ratios, orient="index", columns=cols)


def _folds(rows, seed, *, group="i"):
    """Keep a walked household together across all waves and roles."""
    if rows[group].isna().any() or rows.groupby("i", observed=True)[group].nunique().gt(1).any():
        raise ValueError("Every household must belong to exactly one holdout group")
    folds = np.empty(len(rows), dtype=int)
    split = GroupKFold(n_splits=5, shuffle=True, random_state=seed)
    for k, (_, test) in enumerate(split.split(rows, groups=rows[group])):
        folds[test] = k
    return folds


def _errors(rows, folds, models=tuple(MODELS)):
    """Out-of-fold log prediction minus reported log value, including K."""
    errors = pd.DataFrame(np.nan, index=rows.index, columns=models)
    for _, idx in rows.groupby("j", observed=True).indices.items():
        d = rows.iloc[idx]
        for model in models:
            fit = _design(d, model)
            for k in np.unique(folds[idx]):
                test = folds[idx] == k
                pred, _, _ = fit(~test)
                errors.loc[d.index[test], model] = pred[test] - d.y.to_numpy()[test]
    return errors


def _direct_errors(rows, folds):
    """Compare with reported kg alone at three geographical/time scales."""
    levels = {"national": ["j", "u"], "regional": ["j", "u", "Region"],
              "regional_wave": ["j", "u", "Region", "t"]}
    rates = rows.role.eq("K")
    errors = pd.DataFrame(np.nan, index=rows.index[rates], columns=list(levels))
    for k in np.unique(folds):
        test = rates & (folds == k)
        for name, keys in levels.items():
            pred = _median(rows, folds != k, keys)
            errors.loc[rows.index[test], name] = (pred - rows.y)[test]
    return errors


def _regional(rows, folds):
    """Out-of-fold regional references from plain kg purchases only."""
    kg = rows.role.eq("B") & rows.u.eq("Kg")
    b = rows[kg]
    groups = folds[kg]
    keys = ["j", "Region", "t"]
    result = pd.DataFrame(np.nan, index=b.index, columns=["median", "mean"])
    for k in np.unique(groups):
        reference = b[groups != k].groupby(keys, observed=True).y.agg(["median", "mean"])
        test = b[groups == k]
        prediction = test[keys].join(reference, on=keys)[["median", "mean"]]
        result.loc[test.index] = prediction.sub(test.y, axis=0)
    return result


def _weight(region, local):
    """Best [0,1] weight under mean absolute log error on inner predictions."""
    diff = local - region
    ratio = -region / diff.where(diff.abs() > 1e-12)
    # |R + w(L - R)| = |L - R| |w - (-R / (L - R))| for log errors.
    value = _weighted_median(ratio, diff.abs(), [pd.Series("all", index=ratio.index)])
    return float(np.clip(value.iloc[0], 0., 1.)) if value.notna().any() else 0.


def _shrink(rows, folds, errors):
    """Learn how much local variation to retain, excluding each outer fold."""
    reg = _regional(rows, folds)
    methods = ["buyers", "quotes", "pooled", "split"]
    local = errors.loc[reg.index, methods].copy()
    local["quotes_first"] = local.quotes.fillna(local.split)
    predictions = reg.reindex(columns=[*reg, *local])
    # Both errors subtract the same held-out log price, so their weighted
    # average equals the error of the weighted log prediction.
    weights = []
    for k in np.unique(folds):
        keep = (folds != k) & rows.role.ne("K").to_numpy()
        training = rows[keep]
        inner = folds[keep]
        ref = _regional(training, inner)["median"]
        fit = _errors(training, inner, methods).loc[ref.index]
        fit["quotes_first"] = fit.quotes.fillna(fit.split)
        test = rows.index[folds == k].intersection(reg.index)
        for supported in (True, False):
            ix = test[local.loc[test].buyers.notna() == supported]
            use = fit.buyers.notna() == supported
            for column in local:
                w = _weight(ref[use], fit.loc[use, column])
                weights.append((k, supported, column, w))
                base = reg.loc[ix, "median"]
                here = local.loc[ix, column]
                blend = (1 - w) * base + w * here
                predictions.loc[ix, column] = blend.fillna(base).fillna(here)
    weights = pd.DataFrame(weights, columns=["fold", "buyer", "method", "weight"])
    return predictions, weights


def _compare(rows, folds):
    """Report coverage separately. All rows of each score table are paired."""
    e = _errors(rows, folds)
    buyers = rows.role.eq("B")
    price = buyers & rows.u.eq("Kg")
    extra = price & e.buyers.isna()
    joint = ["pooled", "split", "by_wave", "flex_pooled", "flex_split",
             "plus_kg", "flex_kg", "fixed_kg"]
    direct = _direct_errors(rows, folds)
    physical = e.loc[direct.index, ["split", "flex_split", "plus_kg", "flex_kg"]]
    # Switch on availability alone. Each error uses the same target value.
    fallback = pd.DataFrame({
        "buyers_first": e.buyers.fillna(e.quotes).fillna(e.split),
        "quotes_first": e.quotes.fillna(e.split),
        "split": e.split, "flex_split": e.flex_split,
    })
    blend, weights = _shrink(rows, folds, e)
    print("Mean local weights by availability of buyer-only prices",
          weights.groupby(["buyer", "method"]).weight.mean().unstack().round(4), sep="\n")
    paired = blend[["median", "mean", "quotes_first"]].rename(columns={"quotes_first": "blend"})
    paired["local"] = fallback.loc[price, "quotes_first"]
    paired["split"] = e.loc[price, "split"]
    paired["half"] = (paired.local + paired["median"]) / 2
    return {
        "regional references and calibrated predictions": _scores(blend),
        "local and regional prices": _scores(paired),
        "local and regional prices beyond buyers": _scores(paired.loc[extra[price]]),
        "kg purchases, all methods": _scores(e.loc[price]),
        "kg purchases, joint fits": _scores(e.loc[price, joint]),
        "kg purchases, fallback": _scores(fallback.loc[price]),
        "kg purchases, excluding beans":
            _scores(e.loc[price & rows.j.ne("Beans"), ["pooled", "split"]]),
        "kg purchases, beyond buyers": _scores(e.loc[extra, joint]),
        "kg purchases, beyond buyers with quote support":
            _scores(e.loc[extra, ["quotes", "pooled", "split"]]),
        "native purchases": _scores(e.loc[buyers & rows.u.isin(PACKAGES), joint]),
        "sales": _scores(e.loc[rows.role.eq("S"), joint]),
        "food valuations": _scores(e.loc[rows.role.eq("F"), joint]),
        "reported kg, joint fits": _scores(e.loc[direct.index, joint]),
        "reported kg, excluding matoke":
            _scores(e.loc[rows.role.eq("K") & rows.j.ne("Matoke"), ["pooled", "split"]]),
        "reported kg, direct medians": _scores(physical.join(direct)),
    }


def _bunches(rows, folds):
    """Do a few nominal weights determine the scale of matoke bunches?"""
    predictions = {}
    for label, keep in [("all", rows.j.eq("Matoke")),
                        ("plain", rows.j.eq("Matoke") & ~rows.u.isin(MASS[1:]))]:
        d = rows[keep]
        print("Matoke anchors", label, d.loc[d.u.isin(MASS), "role"].value_counts().to_dict())
        errors = _errors(d, folds[keep], ["split", "flex_kg"])
        k = d.role.eq("K") & d.u.str.startswith("Bunch")
        predictions[label] = errors[k].add(d.y[k], axis=0)
    joint = pd.concat(predictions, axis=1).dropna()
    joint["report", "kg"] = rows.y
    print("Matoke medians", np.exp(joint.groupby(rows.u, observed=True).median()).round(3))


def _sensitivity(rows, folds):
    """Same assignments in reduced samples, including omissions of anchors."""
    for label, keep in [("omit 2015-16", rows.t.ne("2015-16")),
                        ("omit nominal weights", ~rows.u.isin(MASS[1:])),
                        ("plain kg alone", rows.u.eq("Kg")),
                        ("district", rows.District.notna())]:
        sample = rows[keep]
        if label == "district":
            sample = sample.assign(v=sample.District)
        print(label, _ratios(sample).round(4), sep="\n")
        e = _errors(sample, folds[keep], ["pooled", "split", "flex_kg"])
        price = sample.role.eq("B") & sample.u.eq("Kg")
        print("kg purchases", _scores(e.loc[price, ["pooled", "split"]]).round(4), sep="\n")
        if sample.role.eq("K").any():
            print("reported kg", _scores(e.loc[sample.role.eq("K"),
                                               ["pooled", "split", "flex_kg"]]).round(4), sep="\n")


def main():
    rows = _load()
    print("Households", rows.i.nunique(), "observations", len(rows))
    for key in ("j", "t", "u"):
        print(pd.crosstab(rows[key], rows.role))
    print("Missing design EA by role", rows.ea.isna().groupby(rows.role).sum())
    for by_household in (False, True):
        m = _matches(rows, by_household)
        print("Matched within household", by_household)
        for sample in (m, m.dropna()):
            print("N", sample.count().to_dict(), "median ratios",
                  np.exp(sample.median()).round(4).to_dict())
        gaps = m["F/S"].dropna().groupby(level="j", observed=True)
        print(pd.DataFrame({"N": gaps.size(), "median": np.exp(gaps.median())}).round(4))
    print("Stable units", _ratios(rows).round(4), sep="\n")
    print("Stable units, known design EA", _ratios(rows, clustered=True).round(4), sep="\n")
    print("Region and wave deviations", _ratios(rows, "flex_split").round(4), sep="\n")
    for seed in SEEDS:
        print("Household split", seed)
        for name, table in _compare(rows, _folds(rows, seed)).items():
            print(name, table.round(5).to_string(), sep="\n")
    seed = SEEDS[0]
    sampled = rows[rows.ea.notna()]
    print("Hold out entire design EAs", sampled.ea.nunique())
    for name, table in _compare(sampled, _folds(sampled, seed, group="ea")).items():
        print(name, table.round(5).to_string(), sep="\n")
    folds = _folds(rows, seed)
    _bunches(rows, folds)
    _sensitivity(rows, folds)


if __name__ == "__main__":
    main()
