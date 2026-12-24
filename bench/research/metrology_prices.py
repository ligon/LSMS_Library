"""Can spatial pooling improve retail prices in the joint unit regression?

Research only. See metrology_prices.md and the metrology-prices ledger.
Use private logs with authorized survey access. Print aggregates only.
"""
from __future__ import annotations

import argparse
from itertools import combinations

import numpy as np
import pandas as pd
from scipy import sparse
from scipy.stats import median_abs_deviation

import lsms_library as ll
from bench.research import metrology_race as race, metrology_uganda as ug
from lsms_library._food_iu import explicit_unit
from lsms_library.metrology._hierarchical import _incidence, _penalties, _terms


PATH = ["Region", "District", "v"]
# Price penalties in order down the path. None omits an increment.
GRID = {
    "country": (None, None, None),
    "region": (.5, None, None),
    "district4": (.5, 4., None),
    "district32": (.5, 32., None),
    "local1": (.5, 4., 1.),
    "local8": (.5, 4., 8.),
    "local32": (.5, 32., 32.),
    "local128": (8., 32., 128.),
}


def _paths(rows):
    """Local and spatial comparisons must use exactly the same market keys."""
    # A v can occur in more than one district in the same wave. Ledger §4.
    d = rows.dropna(subset=["t", *PATH]).copy()
    d["v"] = d.groupby(["t", *PATH], observed=True, sort=False).ngroup()
    return d


def _prices(d):
    """One unrestricted country dummy and a distinct tree in each wave."""
    if d[["t", *PATH]].isna().any().any():
        raise ValueError("Expected complete within-wave paths")
    priced = d.role.ne("K").to_numpy(dtype=bool)
    waves = pd.get_dummies(d.t, dtype=float).to_numpy() * priced[:, None]
    columns, rows = {}, []
    # Using t in the family key, never the period slot, gives the
    # solver sibling restrictions without imposing any time sums (§4).
    for use, (t, *path) in zip(priced, d[["t", *PATH]].itertuples(index=False, name=None)):
        terms = []
        if use:
            for depth in range(1, len(path) + 1):
                key = (("price", t), tuple(path[:depth]), None)
                terms.append(columns.setdefault(key, len(columns)))
        rows.append(terms)
    return waves, _incidence(rows, len(columns)), list(columns)


def _unit_tree(d, packages, spec):
    """Reproduce HCD's selected unit deviations on stable ERHS paths (§5)."""
    paths = d[PATH].drop_duplicates()
    if paths.v.duplicated().any():
        raise ValueError("Panel unit pooling requires stable geographic paths")
    paths = {v: (g, b, v) for g, b, v in paths.itertuples(index=False, name=None)}
    # _regressors already includes the unpenalized national unit effects.
    space = [None, *_penalties(spec["space"], len(PATH))]
    time = _penalties(spec["time"], len(PATH) + 1)
    columns, scales, rows = {}, [], []
    for u, t, v in d[["u", "t", "v"]].itertuples(index=False, name=None):
        row = []
        if u in packages:
            for term in _terms(u, ("p", t, t, v, "retail"), paths):
                _, path, period = term
                cost = (space if period is None else time)[len(path)]
                if cost is not None:
                    if term not in columns:
                        columns[term] = len(columns)
                        scales.append(1 / np.sqrt(cost))
                    row.append(columns[term])
        rows.append(row)
    if not columns:
        return None
    return _incidence(rows, len(columns)).multiply(scales).tocsr(), list(columns)


def _spatial(d, model, *, mass=ug.MASS, packages=ug.PACKAGES, unit_spec=None):
    """One product. Return a fit for any training mask and price penalties."""
    if d.j.isna().any() or d.j.nunique() != 1 or not d.u.isin([*mass, *packages]).all():
        raise ValueError("Expected one product and classified units")
    if model == "fixed_kg":
        raise ValueError("Training medians are only implemented in the local fit")
    kg_only = model == "kg_only"
    if kg_only:
        model = "buyers"
    offset, x, _, dev = ug._regressors(d, model, mass=mass, packages=packages)
    if unit_spec is not None:
        dev = _unit_tree(d, packages, unit_spec)
    allowed = d.role.isin(list(ug.MODELS[model])).to_numpy()
    if kg_only:
        allowed = allowed & d.u.eq("Kg").to_numpy()
    y = d.y.to_numpy(dtype=float) - offset
    wave, price, keys = _prices(d)
    depth = np.asarray([len(path) - 1 for _, path, _ in keys], dtype=int)
    # Ledger §5. Absorbing local prices would remove the signal of
    # interest. Include wave dummies in the small unpenalized block
    # instead. No implicit intercepts (-1) means the sparse design stays
    # sparse. The SVD tests estimability including the price intercepts.
    joint = np.column_stack([x, wave])
    cell = np.full(len(d), -1, dtype=int)

    def fit(train, penalties, *, reweight=False):
        learn = train & allowed
        if penalties == "free":
            local = d.groupby(["t", *PATH], observed=True, sort=False).ngroup().to_numpy(copy=True)
            local[d.role.eq("K").to_numpy()] = -1
            return ug._fwl(x, y, local, learn, dev)[0] + offset
        # HCD uses unit ridge here. Rescale a whole sibling set together
        # so sum-to-zero on fitted increments is unchanged.
        scale = np.array([0. if z is None else 1 / np.sqrt(z)
                          for z in _penalties(penalties, len(PATH))])[depth]
        use = np.flatnonzero(scale)
        deviations = dev
        if len(use):
            matrix = price[:, use].multiply(scale[use]).tocsr()
            names = [keys[i] for i in use]
            if dev is not None:
                matrix = sparse.hstack([matrix, dev[0]], format="csr")
                names.extend(dev[1])
            deviations = matrix, names
        pred, _ = ug._fwl(joint, y, cell, learn, deviations)
        if reweight and learn.any():
            # One Huber step, using only residuals in this fit (ledger §5).
            residual = (y - pred)[learn]
            cutoff = 1.345 * median_abs_deviation(residual, scale="normal")
            if cutoff > 1e-10:
                root = np.ones(len(d))
                root[learn] = np.sqrt(cutoff / np.maximum(np.abs(residual), cutoff))
                weighted = None
                if deviations is not None:
                    mat, labels = deviations
                    weighted = mat.multiply(root[:, None]).tocsr(), labels
                pred, _ = ug._fwl(joint * root[:, None], y * root, cell, learn, weighted)
                pred = pred / root
        return pred + offset

    return fit


def _metric(d):
    return (d.role.eq("B") & d.u.eq("Kg")).to_numpy(dtype=bool)


def _choose(errors, loss="mae"):
    """Compare all price penalties on common validation purchases only."""
    if loss not in ("mae", "medae"):
        raise ValueError("Expected mae or medae")
    paired = errors.dropna().abs()
    if paired.empty:
        raise ValueError("No shared validation purchases")
    scores = paired.mean() if loss == "mae" else paired.median()
    tied = np.isclose(scores, scores.min(), rtol=1e-12, atol=1e-14)
    return scores.index[tied][0]


def _crossfit(rows, folds, model, grid=GRID):
    """Nested CV at household or design EA level. One choice across goods.

    With k and h withheld the same fit validates on h for outer fold k,
    and on k for outer fold h. Neither enters that fit (ledger §4).
    """
    folds = np.asarray(folds)
    groups = np.unique(folds)
    if len(groups) < 3 or not rows.index.is_unique or len(rows) != len(folds):
        raise ValueError("Expected at least three folds and a unique report index")
    per_household = rows.assign(fold=folds).groupby("i", observed=True).fold.nunique()
    if rows.i.isna().any() or pd.isna(folds).any() or per_household.ne(1).any():
        raise ValueError("Keep all reports from a household in the same fold")
    metric = _metric(rows)
    outer = pd.DataFrame(np.nan, index=rows.index, columns=list(grid))
    inner = {k: outer.loc[metric & (folds != k)].copy() for k in groups}
    for _, idx in rows.groupby("j", observed=True).indices.items():
        d, f = rows.iloc[idx], folds[idx]
        fit = _spatial(d, model)
        y = d.y.to_numpy(dtype=float)
        for k in groups:
            test = f == k
            if test.any():
                for name, penalty in grid.items():
                    outer.loc[d.index[test], name] = (fit(~test, penalty) - y)[test]
        for k, h in combinations(groups, 2):
            test = (f == k) | (f == h)
            if not (test & metric[idx]).any():
                continue
            for name, penalty in grid.items():
                errors = fit(~test, penalty) - y
                for out, valid in [(k, h), (h, k)]:
                    take = (f == valid) & metric[idx]
                    inner[out].loc[d.index[take], name] = errors[take]
    choices = []
    for loss in ("mae", "medae"):
        for k in groups:
            name = _choose(inner[k], loss)
            choices.append((loss, k, name))
            outer.loc[folds == k, loss] = outer.loc[folds == k, name]
    selected = pd.DataFrame(choices, columns=["loss", "fold", "choice"])
    if model == "buyers":
        for _, idx in rows.groupby("j", observed=True).indices.items():
            d, f = rows.iloc[idx], folds[idx]
            fit = _spatial(d, model)
            selected_mae = selected.loc[selected.loss.eq("mae"), ["fold", "choice"]]
            for k, name in selected_mae.itertuples(index=False, name=None):
                test = f == k
                pred = fit(~test, grid[name], reweight=True)
                outer.loc[d.index[test], "reweighted"] = (pred - d.y.to_numpy())[test]
    return outer, selected


def _erhs_rows(food):
    """Normalize stated weights to kg. Leave all other packages native."""
    # Ledger §§2–4. race._purchases already excludes volumes and conflicts.
    d = food.reset_index().rename(columns={"Woreda": "District"})
    sizes = {}
    for u in d.u.unique():
        info = explicit_unit(u)
        if info is not None:
            if info[0] != "kg":
                raise ValueError("Exclude volume reports before the kg comparison")
            sizes[u] = info[1]
    mass = d.u.map(sizes)
    y = np.log((d.Expenditure / d.Quantity / mass.fillna(1.)).to_numpy(dtype=float))
    return d.assign(role="B", u=d.u.where(mass.isna(), "Kg"), y=y)


def _erhs_spatial(food, geo, *, validate=True, model="buyers", specs=None):
    """Select on households only. Request every village in the survey frame."""
    if specs is not None and validate:
        raise ValueError("Full-sample unit choices cannot enter validation")
    d = _erhs_rows(food)
    folds = ug._folds(d, race.SEEDS.start) if validate else None
    test = d.index[_metric(d)]
    cv = pd.DataFrame(np.nan, index=test, columns=list(GRID))
    target = geo.reset_index().rename(columns={"Woreda": "District"})
    target = target.assign(role="B", u="Kg", y=np.nan)
    pieces = []
    for j, idx in d.groupby("j", observed=True).indices.items():
        reports = d.iloc[idx]
        full = pd.concat([reports, target.assign(j=j)], ignore_index=True)
        measured = np.arange(len(full)) < len(reports)
        packages = set(reports.u) - {"Kg"}
        fit = _spatial(full, model, mass=["Kg"], packages=packages,
                       unit_spec=None if specs is None else specs[j])
        prices = full.loc[~measured, race.CELL].set_index(race.CELL)
        if specs is not None:
            prices["free"] = np.exp(fit(measured, "free")[~measured])
        for name, penalty in GRID.items():
            prices[name] = np.exp(fit(measured, penalty)[~measured])
            if not validate:
                continue
            for k in np.unique(folds[idx]):
                train = measured.copy()
                train[measured] = folds[idx] != k
                held = (folds[idx] == k) & _metric(reports)
                pred = fit(train, penalty)[measured]
                cv.loc[reports.index[held], name] = pred[held] - reports.y.to_numpy()[held]
        pieces.append(prices)
    choices = {loss: _choose(cv, loss) for loss in ("mae", "medae")} if validate else {}
    predicted = pd.concat(pieces)
    # A price can be predicted with no local food purchase in this wave.
    return predicted, choices


def _within(errors):
    """Relative prices on matched districts. 'flat' is constant in a good-wave."""
    e = errors.dropna()
    by = e.groupby(level=["j", "t"])
    use = by["flat"].transform("size").gt(1)
    diff = (e - by.transform("mean"))[use]
    sse = diff.pow(2).sum()
    gain = 1 - sse / sse["flat"] if sse["flat"] > 0 else np.nan
    return race._scores(diff).assign(gain=gain)


def _show(title, errors):
    print(f"\n{title} ({len(errors)} targets)")
    print(race._scores(errors).round(5).to_string())


def _external(title, predictions, quotes, geo):
    """Each quote is used once, on the intersection of supported villages."""
    e = race._district_errors(predictions, quotes, geo)
    _show(title, e)
    print("Within good and wave")
    print(_within(e).round(5).to_string())
    return e


def _selected(prices, choices):
    """Choose columns by penalties fixed before seeing the evaluation round."""
    return pd.DataFrame({name: prices[key] for name, key in choices.items()})


def _sensitivity(errors):
    """Omit evaluation groups, keeping the fitted estimates fixed."""
    z = errors.dropna()
    for key in ("j", "Woreda"):
        print("Historical selection, omitting one", key)
        print(race._paired(z, key, method="historical").round(5).to_string())
        groups = z.index.get_level_values(key)
        gains = pd.DataFrame([_within(z[groups != g]).gain for g in groups.unique()])
        print("Range of within-good gains")
        print(gains.agg(["min", "max"]).round(5).to_string())


def _matched_hcd(food, geo):
    """Hold the public supplier's selected unit design fixed (ledger §5)."""
    public, options = race._erhs_prices(food, race.METHODS, return_options=True)
    hcd = options["hierarchy"]
    specs = {s["good"]: hcd["penalties"][s["selected"]] for s in hcd["selection"]}
    fitted, _ = _erhs_spatial(food, geo, validate=False, specs=specs)
    a, b = np.log(fitted.free).align(np.log(public.hierarchy))
    np.testing.assert_allclose(a, b, rtol=0., atol=1e-8, equal_nan=True)
    print("Reproduced HCD prices", a.count(), "max log difference", (a - b).abs().max())
    return public, fitted, specs


def _public_prices(food, geo, fitted, historical=None):
    """Fit the calibration grid or the frozen and cross-validated comparisons.

    The independent research predictions only check the public results.
    """
    goods = food.index.unique("j").to_frame(index=False)
    frame = geo.reset_index().merge(goods, how="cross")
    request = frame.rename(columns={"j": "good", "v": "market"}).assign(
        country="EthiopiaRHS", period=frame.t, form="as_reported", stage="retail",
        currency="ETB", unit="kg", lot=1.)
    actual = {}
    if historical is None:
        schedules = {name: name for name in GRID}
    else:
        schedules = {"historical": historical, "metric_prices": None, "masked_prices": None}
    for method, fixed in schedules.items():
        fit = ll.Metrology.hierarchical_capeau_dercon(
            food, country="EthiopiaRHS", currency="ETB", market="v", unit="kg",
            hierarchy=race.pilot.LEVELS, penalties=race.pilot.GRID, loss="medae",
            price_targets=request, price_loss="mae",
            price_penalties=GRID[fixed] if fixed else list(GRID.values()),
            price_criterion=None if fixed else method)
        prices = fit.prices().rename(columns={"market": "v", "good": "j"})
        series = prices.set_index(race.CELL).price
        assert len(series) == len(fitted) and series.index.isin(fitted.index).all()
        actual[method] = series.reindex(fitted.index)
        # The comparison holds the unit schedule fixed for each product.
        # Each chosen fit should reproduce its independent dummy regression.
        decisions = fit.manifest["options"]["selection"]
        for choice in decisions:
            j = choice["good"]
            selected = choice["price_selection"]["selected"]
            name = fixed or list(GRID)[selected]
            np.testing.assert_allclose(np.log(actual[method].loc[j]),
                                       np.log(fitted[name].loc[j]), atol=1e-8, rtol=0.,
                                       equal_nan=True)
        reasons = pd.Series([d["price_selection"]["reason"] for d in decisions])
        borrowed = prices.price_n.eq(0) & prices.price.notna()
        print("Public HCD", method, reasons.value_counts().to_dict(), "supported",
              series.count(), "without a local bill", borrowed.sum())
    return pd.DataFrame(actual)


def _evidence(food, errors):
    """Separate local stated weights, local packages alone and absent food cells."""
    d = _erhs_rows(food).rename(columns={"District": "Woreda"})
    has_purchase = d.groupby(race.DISTRICT, observed=True).size().index
    kg = d[_metric(d)].groupby(race.DISTRICT, observed=True).size().index
    e = errors.dropna()
    return {
        "stated weight": e[e.index.isin(kg)],
        "only packages": e[e.index.isin(has_purchase.difference(kg))],
        "no purchase": e[~e.index.isin(has_purchase)],
    }


def erhs():
    """ERHS price instruments. The fourth round is reserved (ledger §5)."""
    survey = ll.Country("EthiopiaRHS")
    early = race.pilot.WAVES
    last = "1997"
    waves = [*early, last]
    geo = survey.cluster_features(waves=waves)[race.pilot.LEVELS]
    food = race._purchases(survey.food_acquired(waves=waves), geo, race.ERHS_GOODS, erhs=True)

    def period(frame, rounds):
        return frame[frame.index.get_level_values("t").isin(rounds)]

    def quotes(rounds):
        q = survey.community_prices(waves=rounds)
        return q[q.index.get_level_values("j").isin(race.ERHS_GOODS)]

    train, villages, ref = period(food, early), period(geo, early), quotes(early)
    print("ERHS purchases and households", len(train), train.index.unique("i").size)
    original, early_hcd, early_specs = _matched_hcd(train, villages)
    predicted, buyer = _erhs_spatial(train, villages)
    choices = dict(flat="country", household=buyer["mae"])
    print("Early purchase selection", buyer)
    spatial = _selected(predicted, choices)
    common = original[["country", "hierarchy"]].join(spatial, how="outer")
    e = _external("Early rounds with public CD and HCD", common, ref, villages)
    _external("Early rounds with local CD", original.join(spatial, how="outer"), ref, villages)
    extra = _external("Early rounds, all districts", spatial, ref, villages)
    _show("Beyond HCD", extra[e.hierarchy.isna()])
    observed = train.groupby(race.DISTRICT, observed=True).size().index
    _show("Districts without purchases of that good and round", extra[~extra.index.isin(observed)])
    # A separate historical calibration. All food labels and candidates
    # are frozen. No held-out quote contributes to selection or fitting.
    previous = race._district_errors(predicted, ref, villages)
    choices["historical"] = _choose(previous)
    # The price-only comparison uses exactly the same earlier quotes
    # with HCD's own unit penalties. Freeze both sets of choices.
    early_public = _public_prices(train, villages, early_hcd)
    calibration = race._district_errors(early_public, ref, villages)
    frozen = dict(choices, historical=_choose(calibration))
    print("Frozen for", last, choices)
    print("Frozen with HCD unit penalties", frozen)
    print(race._scores(calibration).round(5).to_string())
    print("Early district calibration scores")
    print(race._scores(previous).round(5).to_string())

    current, current_geo = period(food, [last]), period(geo, [last])
    print("Current purchases and households", len(current), current.index.unique("i").size)
    print("Goods without purchases", sorted(set(race.ERHS_GOODS) - set(current.index.unique("j"))))
    joint, _ = _erhs_spatial(food, geo, validate=False)
    one, _ = _erhs_spatial(current, current_geo, validate=False)
    panel = _selected(period(joint, [last]), choices)
    alone = _selected(one, choices).add_suffix("_one_wave")
    all_public, hcd, _ = _matched_hcd(food, geo)
    public = period(all_public, [last])
    early_units, _ = _erhs_spatial(food, geo, validate=False, specs=early_specs)
    actual = _public_prices(food, geo, hcd, frozen["historical"])
    ref = quotes([last])
    comparison = period(hcd[["free", "country"]].join(actual), [last]).rename(
        columns={"country": "flat"})
    _external("Public spatial HCD, last round", comparison, ref, current_geo)
    all_districts = _external("Public spatial HCD, all districts",
                              comparison.drop(columns="free"), ref, current_geo)
    _sensitivity(all_districts)
    for label, frame in [("HCD unit choices", hcd), ("earlier unit choices", early_units)]:
        current_fit = period(frame, [last])
        pooled = _selected(current_fit, frozen)
        paired = _external("Last round, " + label, current_fit[["free"]].join(pooled),
                           ref, current_geo)
        _sensitivity(paired)
        full = _external("All districts, " + label, pooled, ref, current_geo)
        _sensitivity(full)
        _show("Additional districts, " + label, full[paired.free.isna()].dropna())
    matched = public[["country", "hierarchy"]].join(panel, how="outer")
    common = _external("Last round with public CD and HCD", matched, ref, current_geo)
    _sensitivity(common)
    _external("Last round with local CD", public.join(panel, how="outer"), ref, current_geo)
    full = _external("Last round, all districts", panel, ref, current_geo)
    _sensitivity(full)
    _show("Extra predictions beyond HCD", full[common.hierarchy.isna()].dropna())
    _external("Last round, unit pooling across waves", panel.join(alone, how="outer"),
              ref, current_geo)
    # Exploratory ablations. Keep the historical price penalty fixed
    # while changing the treatment of packages. Only buyers enter here.
    for model in ("kg_only", "flex_split"):
        changed, _ = _erhs_spatial(food, geo, validate=False, model=model)
        alt = _selected(period(changed, [last]), choices)
        check = _external("Last round, " + model, alt, ref, current_geo)
        _sensitivity(check)
        if model == "kg_only":
            # Hold geography and price penalties fixed for both fits.
            price = period(hcd, [last])[frozen["historical"]]
            metric = period(changed, [last])[frozen["historical"]]
            pair = pd.DataFrame(dict(all_units=price, stated=metric))
            errors = race._district_errors(pair, ref, current_geo)
            for label, subset in _evidence(current, errors).items():
                _show("Local evidence, " + label, subset)
                if label == "only packages":
                    print(race._paired(subset, "j", method="all_units").round(5).to_string())


def _training_counts(rows, folds):
    """Local B, S or F observations for each target, excluding its whole fold."""
    d = rows.assign(price=rows.role.ne("K"), fold=folds)
    keys = ["j", "t", *PATH]
    return (d.groupby(keys, observed=True).price.transform("sum")
            - d.groupby([*keys, "fold"], observed=True).price.transform("sum"))


def _uganda_split(rows, folds, *, detailed=False):
    """Separate paired comparisons for different information sets (ledger §§4–5)."""
    methods = ["buyers", "quotes", "pooled", "split"]
    if detailed:
        methods.extend(["flex_split", "flex_kg"])
    local = ug._errors(rows, folds, methods)
    region, _ = ug._shrink(rows, folds, local)
    prices = region[["mean", "median", "quotes_first"]].rename(columns={"quotes_first": "blend"})
    models = ["buyers", "kg_only", "split"]
    if detailed:
        models.extend(["quotes", "flex_split", "flex_kg", "by_wave"])
    results = {}
    for model in models:
        fit, choices = _crossfit(rows, folds, model)
        print(model, choices.groupby("loss").choice.agg(list).to_dict())
        results[model] = fit.mae
        prices[model] = fit.loc[prices.index, "mae"]
        if model == "buyers":
            prices = prices.join(fit[["country", "region", "district4", "medae", "reweighted"]])
    _show("Kg, broad coverage", prices)
    support = _training_counts(rows, folds).loc[prices.index]
    _show("Kg, no local price observations in training", prices[support.eq(0)])
    if not detailed:
        return

    restricted = prices.join(local[["buyers", "split", "flex_split"]].add_prefix("local_"))
    restricted["quotes_first"] = local.quotes.fillna(local.split)
    restricted["half"] = (restricted["median"] + restricted.quotes_first) / 2
    _show("Kg, matched to three-source local fit", restricted.drop(columns="local_buyers"))
    _show("Kg, matched to buyer-only local fit", restricted)
    _show("Kg, excluding beans", prices[rows.loc[prices.index, "j"].ne("Beans")])
    _show("Kg, tuned buyer fit vs local with identical sources",
          restricted[["local_buyers", "buyers", "reweighted"]])
    print("Kg purchases by food", rows.loc[prices.index, "j"].value_counts().to_dict())

    pooled = pd.DataFrame(results)
    native = rows.role.eq("B") & rows.u.isin(ug.PACKAGES)
    checks = ["split", "flex_split", "flex_kg"]
    paired = local[checks].add_prefix("local_").join(pooled[checks])
    _show("Purchase per native package", paired.loc[native])
    direct = ug._direct_errors(rows, folds)
    _show("Kg per package", direct.join(paired))


def uganda():
    raw = ug._load()
    rows = _paths(raw)
    print("Uganda", len(rows), "of", len(raw), "reports", rows.i.nunique(), "households")
    print("Training and evaluation roles", rows.role.value_counts().to_dict())
    for seed in race.SEEDS:
        print("Household folds", seed)
        _uganda_split(rows, ug._folds(rows, seed), detailed=seed == race.SEEDS.start)
    ea = rows[rows.ea.notna()]
    print("Design EA folds", race.SEEDS.start, len(ea), "reports")
    _uganda_split(ea, ug._folds(ea, race.SEEDS.start, group="ea"))


def _niger_errors(food, sales, reference, year, gap, schedules):
    """Hold unit penalties fixed. Use each source at its own native grain."""
    from bench.research import metrology_sales as trial

    # Use the full native quote frame, including areas that report no
    # purchases of this product. Only the keys enter price_targets.
    cells = reference.dropna(subset=["native"]).reset_index()
    request = cells[["Region"]].assign(
        country="Niger", t=year, period=year, market=cells.Region + "/" + cells.Rural,
        good=cells.j, form="as_reported", stage="retail", currency="XOF", unit="kg", lot=1.)
    predictions = {name: {} for name in ("price", "mass", "native")}
    for label, schedule in schedules.items():
        fit = trial._fit(food, sales, gap, penalties=[(None, None)], price_penalties=schedule,
                         price_targets=request if schedule is not None else None)
        for column, values in zip(predictions.values(), trial._retail(fit, year)):
            column[label] = values
    frames = {k: pd.DataFrame(table, dtype=float) for k, table in predictions.items()}
    return {k: race._tiya_errors(frames, reference, k) for k in frames}


def niger():
    """Validate spatial prices against later, separately weighed market lots."""
    from bench.research import metrology_sales as trial

    # Two levels below country. Truncate the ERHS grid and remove duplicates.
    grid = dict(country=GRID["country"][:2], region=GRID["region"][:2],
                area4=GRID["district4"][:2], area32=GRID["district32"][:2],
                strong=GRID["local128"][:2])
    food, sales, _ = trial._inputs()
    first, last = race.NIGER_WAVES
    buyers = food.xs(first, level="t", drop_level=False)
    sellers = sales.xs(first, level="t", drop_level=False)
    old = trial._earlier().dropna(subset=["native"])
    methods = {"buyers": None, "joint": "constant"}
    choices = {}
    for method, gap in methods.items():
        early = _niger_errors(buyers, sellers, old, first, gap, grid)
        # The earlier round alone cannot identify a kg scale here.
        _show("Earlier community prices per whole tiya, " + method, early["native"])
        observed = buyers.reset_index()[race.STRATUM]
        if gap is not None:
            crops = sellers.reset_index().rename(columns={"crop": "j"})
            observed = pd.concat([observed, crops[race.STRATUM]])
        seen = early["native"].index.isin(pd.MultiIndex.from_frame(observed))
        _show("Earlier quotes in observed product areas, " + method, early["native"][seen])
        choices[method] = grid[_choose(early["native"])]
    print("Price penalties fixed from earlier quotes", choices)

    lots = trial._reference(food, race._niger_markets())
    results = {}
    for method, gap in methods.items():
        schedules = dict(free=None, country=grid["country"],
                         historical=choices[method], tuned=list(grid.values()))
        results[method] = _niger_errors(food, sales, lots, last, gap, schedules)
    for name in ("price", "mass", "native"):
        errors = pd.concat({k: e[name] for k, e in results.items()}, axis=1)
        _show("Niger, later market lots, " + name, errors)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("study", choices=("uganda", "erhs", "both", "niger"),
                        nargs="?", default="both")
    args = parser.parse_args()
    if args.study in ("erhs", "both"):
        erhs()
    if args.study in ("uganda", "both"):
        uganda()
    if args.study == "niger":
        niger()
