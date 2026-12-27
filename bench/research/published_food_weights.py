"""Published food weights across rounds (GH #2484). Aggregate output only.

Run from the repository root with survey access:
    PYTHONPATH=. python -m bench.research.published_food_weights
See published_food_weights.md for the scopes and exclusions.
"""
from __future__ import annotations

import numpy as np
import pandas as pd

import lsms_library as ll
from bench.research.metrology_race import _scores
from lsms_library import ehcvm, transformations as T
from lsms_library._food_iu import _Reports
from lsms_library.derivations import MULTI_SEP, resolve_callable
from lsms_library.local_tools import get_dataframe
from lsms_library.metrology._inference import _eligible
from lsms_library.metrology._published import _ihs3, _ihs3_cells, _malawi_table
from lsms_library.paths import countries_root

PAIR = ["j", "u"]
CELL = PAIR + ["region"]
W2 = ["2012Q3", "2013Q1"]
W3 = ["2015Q3", "2016Q1"]
ITEM = ["item_unit", "item_unit_tight"]


def _applications(country, frame):
    """Identify use of a schedule, including a reuse, from the native contract."""
    wave = frame.index.get_level_values("t")
    if country == "Malawi":
        # IHS3, its two reuses, IHS5, and the documented IHS5 carry.
        return wave.isin(["2010-11", "2013-14", "2016-17", "2019-20", "2024-25"])
    if country == "Nigeria":
        # Exclude the first-wave household card and later line-level fields.
        keys = ["w2-pp-food-conversion", "w2-ph-food-conversion",
                "w2-cl-class-read-as-grams", "w3-food-conversion"]
        names = {"Nigeria::food_acquired::" + k for k in keys}
    elif country in ehcvm.NSU_TABLES:
        names = {ehcvm.nsu_derivation_key(country)}
    else:
        raise ValueError(f"Review the source of Quantity_kg in {country}")
    # Match whole keys in unions (ledger 2484 §3).
    values = frame.Derivation.dropna().unique()
    applied = [v for v in values if names.intersection(v.split(MULTI_SEP))]
    return frame.Derivation.isin(applied).to_numpy()


def _local(survey, food):
    """Screen positive local units like the IU reader, preserving row positions."""
    reports = _Reports(food, survey._unit_kg_factors())
    usable = (_eligible(reports, survey._no_kg_factor_cells())
              & (reports.quantity > 0) & ~np.isfinite(reports.coded))
    x = food.index.to_frame(index=False)[["t", *PAIR]].copy()
    x["kg"] = T._implied_kg_factors(food, reports.total)
    x["applied"] = usable & _applications(survey.name, food) & x.kg.notna()
    x["gap"] = usable & ~np.isfinite(reports.total)
    return x


def _overlap(rows):
    """Each gap gets one vote, even if the label occurs in many other rounds."""
    keys = ["t", *PAIR]
    seen = rows.loc[rows.applied, keys].dropna().drop_duplicates()
    rounds = seen.groupby(PAIR, observed=True).size()
    gaps = rows.loc[rows.gap].dropna(subset=keys).copy()
    same = pd.MultiIndex.from_frame(gaps[keys]).isin(pd.MultiIndex.from_frame(seen))
    counts = rounds.reindex(pd.MultiIndex.from_frame(gaps[PAIR]), fill_value=0).to_numpy()
    return gaps.assign(same=same).loc[counts > same.astype(int)]


def _count(survey, food):
    """Count opportunities in the delivered data before any portability checks."""
    result = dict(reports=len(food), other=0, only_other=0, item=0, unit=0, rest=0)
    if "Quantity_kg" not in food:
        return result
    matched = _overlap(_local(survey, food))
    strict = matched.loc[~matched.same]
    result.update(other=len(matched), only_other=len(strict))
    if len(strict):
        factors = T.food_kg_factors(food, unit_kg=survey._unit_kg_factors(),
                                    no_kg=survey._no_kg_factor_cells())
        source = factors.KgFactorSource.iloc[strict.index]
        result.update(item=int(source.isin(ITEM).sum()), unit=int(source.eq("unit").sum()))
        result["rest"] = len(strict) - result["item"] - result["unit"]
    return result


def census():
    results = {}
    for country in sorted(ll.Feature("food_acquired").countries):
        survey = ll.Country(country)
        try:
            food = survey.food_acquired()
        except RuntimeError as exc:
            if "no configured wave source or country builder" not in str(exc):
                raise
            print(f"{country} unavailable (no configured wave source or country builder)")
            continue
        results[country] = _count(survey, food)
        del food
        print(country, results[country], flush=True)
    table = pd.DataFrame.from_dict(results, orient="index")
    table.loc["All served"] = table.sum()
    table.loc["Outside Malawi"] = table.loc["All served"] - table.loc["Malawi"]
    print(table.to_string())


def _holdout(survey, food, hidden):
    """Keep prices. Remove the target physical evidence and every reuse of it."""
    mask = food.index.get_level_values("t").isin(hidden)
    masked = food.assign(Quantity_kg=food.Quantity_kg.mask(mask))
    reports = _Reports(masked, survey._unit_kg_factors())
    factors = reports.ladder_factors(True, survey._no_kg_factor_cells())
    return pd.DataFrame({"price": factors.kg_per_unit.to_numpy(),
                         "rung": factors.KgFactorSource.to_numpy()})


def _reference(rows):
    """One vote per food, unit and region. Require a single reference mass."""
    if rows[CELL].isna().any().any():
        raise ValueError("Incomplete food, unit or region in the reference")
    groups = rows.groupby(CELL, observed=True)
    limits = groups.kg.agg(["min", "max"])
    if not np.isclose(limits["min"], limits["max"]).all():
        raise ValueError("Conflicting reference factors for the same regional cell")
    if (groups[["price", "rung"]].nunique(dropna=False) > 1).any().any():
        raise ValueError("A cell has multiple price estimates")
    return rows.drop_duplicates(CELL)[CELL + ["kg", "price", "rung"]]


def _compare(name, paired):
    """Report both price strata, including support and dispersion around bias."""
    print(f"\n{name}, {len(paired)} cells")
    print(paired.rung.value_counts(dropna=False).to_dict())
    for label, rungs in [("Food-specific", ITEM), ("Across foods", ["unit"])]:
        x = paired.loc[paired.rung.isin(rungs)]
        errors = np.log(x[["price", "published"]].div(x.kg, axis=0))
        print(label, len(x), "cells,", len(x[PAIR].drop_duplicates()), "food-unit pairs")
        print(_scores(errors).round(4).to_string())
        # Also let each food and unit count once, regardless of how many
        # regions have weights. Score both methods on the same regions.
        grouped = errors.dropna().abs().groupby([x.j, x.u], observed=True).median()
        print("Pairs with smaller median error using the published weight",
              int((grouped.published < grouped.price).sum()), "of", len(grouped))


def _ihs5_cells():
    """Read IHS5 using the same unit exclusions as its wave script."""
    root = countries_root() / "Malawi" / "2019-20"
    path = root / "Data" / "Cross_Sectional" / "ihs_foodconversion_factor_2020.dta"
    raw = get_dataframe(path, convert_categoricals=True)
    other = resolve_callable("lsms_library.countries.Malawi._.malawi:is_other_specify_code")
    raw = raw.assign(region=raw.region.replace({"South": "Southern"}),
                     unit_code=raw.unit_code.mask(other(raw.unit_code)))
    items = pd.read_csv(root / "_" / "kg_factor_items.csv", dtype="string")
    return _malawi_table(raw, items, "2019-20")


def _malawi_pairs(early, late):
    """Require a unique label within region and the same code across releases."""
    def unique(table, name):
        tab = table.dropna(subset=CELL).drop_duplicates(CELL, keep=False)
        return tab[CELL + ["unit", "kg_per_unit"]].rename(columns={"kg_per_unit": name})

    both = unique(early, "reference").merge(
        unique(late, "published"), on=CELL + ["unit"], validate="1:1")
    repeated = np.isclose(both.reference.round(2), both.published.round(2))
    both["reused"] = pd.Series(repeated, index=both.index).groupby(
        [both.j, both.u], observed=True).transform("any")
    return both


def _bunch_prices(food):
    """Check the two within-wave ratios in #2484, including their thin kg base."""
    in_wave = food.index.get_level_values("t") == "2004-05"
    bought = T._purchase_rows(food) & food.Quantity.gt(0) & food.Expenditure.gt(0)
    x = food.loc[in_wave & bought]
    prices = (x.Expenditure / x.Quantity).groupby(level=PAIR, observed=True)
    print(prices.agg(["size", "median"]).loc[
        (["Tanaposi Rape", "Onion"], ["Bunch", "Kg"]), :].to_string())


def malawi():
    survey = ll.Country("Malawi")
    food = survey.food_acquired()
    rows = _local(survey, food)
    _bunch_prices(food)
    # Counterfactual on the reports at issue, using the actual selectable rule.
    baseline = ll.Metrology.ladder().apply(food, unit_kg=survey._unit_kg_factors(),
                                           no_kg=survey._no_kg_factor_cells())
    policy = ll.Metrology.ladder(inference=["published", "median_price_ratio"])
    after = policy.apply(food, country=survey, unit_kg=survey._unit_kg_factors(),
                         no_kg=survey._no_kg_factor_cells())
    chosen = after.iu_source.eq("borrowed").to_numpy(dtype=bool)
    print("Malawi borrowed", chosen.sum(), "by previous source",
          baseline.iu_rung.loc[chosen].value_counts().to_dict())
    changes = rows.loc[chosen, PAIR].copy()
    for key, frame in [("before", baseline), ("after", after)]:
        selected = frame.loc[chosen]
        changes[key + "_kg"] = selected.Quantity_iu.to_numpy()
        changes[key] = T._implied_kg_factors(selected, changes[key + "_kg"].to_numpy())
    print(changes.groupby("u", observed=True).size().to_string())
    example = changes.j.isin(["Tanaposi Rape", "Onion", "Banana"])
    print(changes.loc[example].groupby(PAIR, observed=True).agg(
        rows=("j", "size"), before=("before", "median"), low=("after", "min"),
        high=("after", "max"), kg_before=("before_kg", "sum"),
        kg_after=("after_kg", "sum")).round(4).to_string(), flush=True)
    del frame, baseline, after

    target = rows.t.eq("2010-11") & rows.applied
    prices = _holdout(survey, food, ["2010-11", "2013-14", "2016-17"])
    regions = survey.sample(waves=["2010-11"]).Region.rename("region")
    keys = food.index[target].to_frame(index=False)[["i", "t"]]
    x = rows.loc[target].join(prices)
    x["region"] = keys.join(regions, on=["i", "t"], validate="m:1").region.array
    pairs = _malawi_pairs(_ihs3_cells(), _ihs5_cells())
    y = x.merge(pairs, on=CELL, validate="m:1")
    np.testing.assert_allclose(y.kg, y.reference, atol=1e-6)
    sample = _reference(y).merge(pairs, on=CELL, validate="1:1")
    _compare("Malawi, IHS5 predicting IHS3", sample)
    strict = sample.loc[~sample.reused]
    _compare("Malawi, no repeated factor in any matched region", strict)
    _compare("Malawi, same restriction and IHS2-compatible units",
             strict.loc[strict.u.isin(_ihs3().index.unique("u"))])


def _w2_table():
    """Decode both Nigerian national schedules, including unused cells."""
    root = countries_root() / "Nigeria" / "2012-13" / "Data"
    module = "lsms_library.countries.Nigeria._.nigeria:"
    parts = []
    for t, filename in zip(W2, ["food_conv_w2pp.csv", "food_conv_w2ph.csv"]):
        raw = get_dataframe(root / filename, convert_categoricals=False)
        d = resolve_callable(module + "food_conversion_table")(raw, t)
        d["j"] = d.item_cd.map(resolve_callable(module + "harmonized_food_labels")(t))
        d["u"] = d.unit_cd.map(resolve_callable(module + "food_unit_labels")(t))
        d["volume"] = (d.g_cl.eq(0) & ~d.as_grams) | d.as_centilitres
        parts.append(d.assign(t=t))
    return pd.concat(parts, ignore_index=True).rename(columns={"kg_per_unit": "published"})


def nigeria():
    survey = ll.Country("Nigeria")
    food = survey.food_acquired()
    # Later rounds have line-level factors. Exclude them entirely.
    food = food.loc[food.index.get_level_values("t").isin(["2010Q3", "2011Q1", *W2, *W3])]
    rows = _local(survey, food)
    table = _w2_table()
    applied = rows.loc[rows.t.isin(W2) & rows.applied]
    check = applied.merge(table, on=["t", *PAIR], how="left", validate="m:1")
    np.testing.assert_allclose(check.kg, check.published, atol=1e-6)
    national = table[PAIR + ["published", "volume"]].dropna().drop_duplicates()
    if national.duplicated(PAIR).any():
        raise ValueError("Conflicting W2 schedules")
    early = rows.loc[rows.gap & rows.t.eq("2010Q3")]
    candidates = early.merge(national, on=PAIR, validate="m:1")
    print("Nigeria, W2 table matches in 2010Q3", candidates.u.value_counts().to_dict())
    print("With W2 reports", len(candidates.merge(
        applied[PAIR].drop_duplicates(), on=PAIR, validate="m:1")), flush=True)

    target = rows.t.isin(W3) & rows.applied
    zones = survey.cluster_features(waves=W3).Region.rename("region")
    keys = food.index[target].to_frame(index=False)
    x = rows.loc[target].join(_holdout(survey, food, W3))
    x["region"] = keys.join(zones, on=zones.index.names, validate="m:1").region.array
    reference = _reference(x)
    y = reference.merge(national, on=PAIR, validate="m:1")
    print("W3 regional cells", len(reference), "W2 national cells", len(national),
          "W2 applications verified", len(check))
    print("W2 and W3 common units", y.u.value_counts().to_dict())
    _compare("Nigeria, W2 predicting W3", y)
    mass = y.loc[~y.volume]
    _compare("Nigeria, excluding W2 liquid conversions", mass)
    _compare("Nigeria, also excluding all derica sizes",
             mass.loc[~mass.u.str.contains("derica", case=False)])


if __name__ == "__main__":
    census()
    malawi()
    nigeria()
