"""Opt-in diagnostic for EthiopiaRHS weekly food units (GH #1044).

Call audit_erhs_1989_food_units() for aggregate evidence. The scale checks
compare native unit values. They do not use simulated kg, identify a weekly
codebook or authorize pooling. The separate simulations relabel copies of
served acquisitions. Normal Country reads may populate the data cache.

See EthiopiaRHS/_/CONTENTS.org, GH #1044, for the instrument transcriptions,
the uncertain origin of the scan and the limits of the site links.
"""
from __future__ import annotations

from collections import Counter
import re
import warnings

import numpy as np
import pandas as pd

from . import Country, transformations as T
from .data_access import get_data_file
from .local_tools import code_label_map, format_id, get_dataframe
from .paths import countries_root

__all__ = ["audit_erhs_1989_food_units"]

_COUNTRY = "EthiopiaRHS"
_WAVE = "1989"
# The specific numeric map in 1989/_/data_info.yml. Other source
# codes and missing sources stay distinct in the inventory.
_SOURCES = {1: "purchased", 2: "produced", 3: "inkind"}
_MIN_HOUSEHOLDS = 5


def _backlinks(demo, names):
    """Inspect both directions before restricting later keys to food matches."""
    edges = demo[["q2", "q1c", "hhid"]].dropna().copy()
    edges["q2"] = pd.to_numeric(edges.q2, errors="coerce").abs()
    edges = edges.drop_duplicates()
    valid = edges.q2.between(10000, 99999) & edges.q2.mod(1).eq(0)
    for col in ("q1c", "hhid"):
        valid &= edges[col].mod(1).eq(0)
    edges = edges.loc[valid].copy()
    edges["reverse"] = edges.duplicated(["q1c", "hhid"], keep=False)
    edges["one_to_one"] = ~edges.reverse & ~edges.duplicated("q2", keep=False)
    edges["area"] = edges.q1c.map(names).astype("string").str.strip().replace("", pd.NA)
    return edges


def _site_links(food, roster, edges):
    """Count food households once, even with several persons, links or names."""
    old = food[["hhid", "site"]].drop_duplicates().copy()
    old_ids = pd.to_numeric(old.hhid, errors="coerce")
    if (old_ids.isna().any() or not old_ids.between(10000, 99999).all()
            or old_ids.mod(1).ne(0).any() or not old_ids.is_unique or old.site.isna().any()):
        raise ValueError("Expected one site per integral five-digit food household")
    key = pd.Index(old_ids)
    old.index = key
    members = pd.Index(roster.hhid.dropna().unique())
    in_roster = key.isin(members)
    grouped = edges.groupby("q2")
    counts = grouped.size().reindex(key, fill_value=0)
    linked = counts.gt(0)
    unique = key.isin(edges.loc[edges.one_to_one, "q2"])
    conflicts = grouped.area.nunique().reindex(key, fill_value=0).gt(1)
    known = grouped.area.count().reindex(key, fill_value=0).eq(counts)
    old["area"] = grouped.area.first().reindex(key).where(known & ~conflicts)
    old["linked"] = linked
    old["one_to_one"] = unique
    sites = old.groupby("site").agg(
        households=("hhid", "size"), linked=("linked", "sum"),
        one_to_one=("one_to_one", "sum"), named_households=("area", "count"),
        named_areas=("area", "nunique"),
    )
    sites["unmatched"] = sites.households - sites.linked
    # Show only names supported by at least five distinct food households.
    areas = old.groupby(["site", "area"]).size()
    supported = areas[areas >= _MIN_HOUSEHOLDS].reset_index()
    named = {site: tuple(group.area) for site, group in supported.groupby("site")}
    sites["names"] = [named.get(site, ()) for site in sites.index]
    return {
        "sites": sites, "distinct_links": int(counts.sum()),
        "multiple_later_keys": int(counts.gt(1).sum()),
        "multiple_earlier_keys": int(edges.loc[edges.q2.isin(key) & edges.reverse,
                                               ["q1c", "hhid"]].drop_duplicates().shape[0]),
        "conflicting_names": int(conflicts.sum()),
        "roster_households": len(members), "food_in_roster": int(in_roster.sum()),
        "linked_in_roster": int((linked & in_roster).sum()),
        "one_to_one_in_roster": int((unique & in_roster).sum()),
    }


def _inventory(food, acquired):
    """Reconcile source eligibility with the entire served grain before simulation."""
    required = {"hhid", "site", "unitcode", "source", "j", "quantity", "value", "mrg_bulk"}
    if missing := required - set(food):
        raise ValueError(f"Missing weekly food columns: {sorted(missing)}")
    coded = food.loc[food.unitcode.notna()].copy()
    uncoded = food.loc[food.unitcode.isna()]
    eligible = coded.loc[coded.source.isin(_SOURCES)].copy()
    if eligible.unitcode.mod(1).ne(0).any():
        raise ValueError("An eligible fractional unit cannot be formatted as an integer")
    eligible["i"] = eligible.hhid.map(format_id)
    eligible["u"] = eligible.unitcode.map(format_id).replace("0", T.U_UNKNOWN)
    eligible["s"] = eligible.source.map(_SOURCES)
    served = acquired.xs(_WAVE, level="t").reset_index()
    keys = ["i", "j", "u", "s"]
    # GH #323 removes exact double punches. A change of item, source or site
    # can leave every marginal total intact, so reconcile at the full key.
    expected = eligible.drop_duplicates(keys + ["quantity", "value"]).set_index(keys)
    actual = served.set_index(keys)
    if (not expected.index.is_unique or not actual.index.is_unique
            or len(actual) != len(expected) or not expected.index.isin(actual.index).all()):
        raise ValueError("1989 acquisition keys differ from the raw weekly codes and sources")
    expected = expected.reindex(actual.index)
    measures_match = np.allclose(
        expected[["quantity", "value"]].to_numpy(float),
        actual[["Quantity", "Expenditure"]].to_numpy(float), rtol=1e-9, equal_nan=True,
    )
    if not measures_match or (actual.v.notna() & pd.to_numeric(actual.v).ne(expected.site)).any():
        raise ValueError("1989 acquisition values or observed clusters differ from food89")

    priced = coded.quantity.gt(0) & coded.value.gt(0)
    source = coded.source.map(_SOURCES).fillna("unmapped").mask(coded.source.isna(), "missing")
    counts = pd.DataFrame({
        "raw": coded.unitcode.value_counts(),
        "eligible": eligible.unitcode.value_counts(),
        "served": pd.to_numeric(served.u.replace(T.U_UNKNOWN, "0")).value_counts(),
    }).fillna(0).astype(int).sort_index()
    sites = coded.groupby(["unitcode", "site"]).hhid.nunique()
    items = eligible.groupby(["unitcode", "j"]).hhid.nunique()
    # Only disclose item and site names with adequate household support.
    return {
        "raw_rows": len(food), "by_code": counts,
        "raw_by_site": coded.site.value_counts().sort_index().to_dict(),
        "site_counts": coded.groupby("unitcode").site.nunique().to_dict(),
        "supported_sites": sites[sites >= _MIN_HOUSEHOLDS].to_dict(),
        "supported_items": items[items >= _MIN_HOUSEHOLDS].to_dict(),
        "cereals_at_1": int((eligible.unitcode.eq(1) &
                             eligible.j.isin(["Barley", "Sorghum", "Wheat"])).sum()),
        "by_source": pd.DataFrame({
            "coded": source.value_counts(), "positive": source[priced].value_counts(),
        }).fillna(0).astype(int),
        "bulk_only": int((uncoded.mrg_bulk.eq(2) &
                          uncoded[["quantity", "value", "source"]].isna().all(axis=1)).sum()),
        "served_households": served.i.nunique(), "missing_cluster": int(served.v.isna().sum()),
        "positive_quantity": int(served.Quantity.gt(0).sum()),
        "positive_both": int((served.Quantity.gt(0) & served.Expenditure.gt(0)).sum()),
        "oil_or_milk_at_14": tuple(
            int((x.unitcode.eq(14) & x.j.isin(["Cooking Oil", "Milk"])).sum())
            for x in (coded, eligible)
        ),
    }


# Candidate-specific 1994a purchase benchmarks, using served spellings.
# The alternatives come from E3.1, E3.2/3, D8/9 and the monthly grain list.
# "Other" (short card 4, E3.1 9, monthly 21) predicts no numeric scale.
# A same-name comparison asks what prices would look like *if* sizes
# were comparable. Items are never pooled to manufacture a reference.
# A match alone cannot put an item on a particular questionnaire page.
_REFERENCES = {
    "1": ("100 kg", "Packets"), "2": ("Dawla", "Bags"),
    "3": ("Kunna", "Bundels"), "4": ("Akmada", "Pieces"),
    "5": ("Ensira", "Bars", "Tassa"), "6": ("Chinet", "Gurzigne", "litre"),
    "7": ("Silicha", "kg"), "8": ("Tassa", "Boxes"), "9": ("Sini", "Leaves"),
    "13": ("Packets", "Ensira"), "14": ("litre",), "15": ("kg",), "17": ("Boxes",),
}
# Each tuple is (numerator code, denominator, low, high). A 50–100 kg sack
# is a sensitivity assumption about Akmada, not a documented weight.
_MASS = (("1", "kg", 100, 100), ("1", "kg", 1, 1),
         ("4", "kg", 50, 100), ("4", "kg", 1, 1))
_LATER = _MASS + tuple((code, label.lower(), 1, 1)
                       for code, units in _REFERENCES.items() for label in units)
# The last two pairs test parity across *different* lists (litres and
# kilograms respectively). D8 alone does not predict those equalities.
_WEEKLY = (("1", "4", 1, 2), ("1", "4", 100, 100), ("1", "15", 100, 100),
           ("4", "15", 50, 100), ("4", "15", 1, 1), ("6", "14", 1, 1),
           ("7", "15", 1, 1))


def _cells(rows, keys):
    """One native price distribution per key, with distinct household support."""
    rows = rows.dropna(subset=["i", "Price"]).astype({"Price": float})
    rows = rows.loc[np.isfinite(rows.Price) & rows.Price.gt(0)]
    group = rows.groupby(keys, observed=True)
    stats = group.Price.agg(["size", "median", "min", "max"])
    stats["n"] = group.i.nunique()
    # Adapt #850 to count distinct households. Use the full range below ten.
    stats["spread"] = (group.Price.quantile(.9) / group.Price.quantile(.1)).where(
        stats.n >= 10, stats["max"] / stats["min"])
    return stats.reset_index()


def _compare(left, right, cases, context, source):
    """Screen each conditional prediction independently on matched items.

    Use a broad half-order of magnitude on either side (factor sqrt(10)).
    This separates a 50–100-fold difference from parity without pretending
    to know inflation, quality, local sizes or the market. A five-household
    minimum on each side adapts the #850 strict floor. Count
    matches at three for sensitivity. A wide distribution on either side,
    no qualifying pairs or conflicting directions leaves the scale open.
    """
    # A pooled later reference can serve several 1989 sites. Its count
    # remains that of the original reference sample for each comparison.
    keys = ["site", "j"] if "site" in right else ["j"]
    detail = ["site", "j"] if "site" in left else ["j"]
    for code, reference, low, high in cases:
        a = left.loc[left.u.eq(code)].drop(columns="u")
        b = right.loc[right.u.eq(reference)].drop(columns="u")
        pairs = a.merge(b, on=keys, how="left", suffixes=("", "_ref"), validate="many_to_one")
        n = np.minimum(pairs.n, pairs.n_ref)
        shown = pairs.loc[n >= _MIN_HOUSEHOLDS].copy()
        shown["ratio"] = shown["median"] / shown.median_ref
        wide = shown[["spread", "spread_ref"]].max(axis=1) > T.FOOD_KG_BASELINE_MAX_SPREAD
        shown["direction"] = np.select(
            [wide, shown.ratio < low / np.sqrt(10), shown.ratio > high * np.sqrt(10)],
            ["wide", "below", "above"], default="within",
        )
        ratio = shown.loc[~wide, "ratio"]
        result = "unresolved"
        if not wide.any() and shown.direction.nunique() == 1:
            result = shown.direction.iloc[0]
        key = dict(context=context, source=source, code=code, reference=reference,
                   prediction=str(low) if low == high else f"{low}-{high}")
        columns = detail + ["n", "n_ref", "spread", "spread_ref", "ratio", "direction"]
        yield {
            **key, "cells": len(a), "matched": int(n.notna().sum()),
            "reports": int(a["size"].sum()), "used_reports": int(shown.loc[~wide, "size"].sum()),
            "both_3": int((n >= 3).sum()), "both_5": len(shown),
            **{k: int(shown.direction.eq(k).sum()) for k in ("wide", "below", "within", "above")},
            "result": result,
            "median_ratio": ratio.median(), "min_ratio": ratio.min(), "max_ratio": ratio.max(),
        }, shown[columns].assign(**key)


def _price_checks(weekly, later, bulk):
    """1994a prices pool locations within an item and native unit only.

    An item screen pools the 1989 sites too. A site screen compares each
    1989 site to that same later sample, without assuming a village match.
    Source always describes the 1989 numerator. Compare noncash valuations
    separately to the later purchases. Within weekly food, both site and
    source must match. No scale can confer support on another scale.
    """
    ref = later.loc[later.s.eq("purchased")].copy()
    ref["u"] = ref.u.astype("string").str.lower()
    ref = _cells(ref, ["u", "j"])
    checks = []
    keys = ["site", "j"]
    overlap = {}
    for source in _SOURCES.values():
        rows = weekly.loc[weekly.s.eq(source)]
        items = _cells(rows, ["u", "j"])
        cells = _cells(rows, ["u", *keys])
        checks.extend(_compare(items, ref, _LATER, "1994a_item", source))
        checks.extend(_compare(cells, ref, _LATER, "1994a_site", source))
        checks.extend(_compare(cells, cells, _WEEKLY, "weekly", source))
        if source == "purchased":
            # The kg label is on amount80. The bulk code itself is unlabelled.
            grid = _cells(bulk, ["u", *keys])
            checks.extend(_compare(cells, grid, _MASS, "bulk_kg_if_label", source))
        # Quantify the fragility of treating 4 as a universal denominator
        # without assigning *any* conversion to these co-occurrences.
        pairs = cells.loc[cells.u.ne("4")].merge(cells.loc[cells.u.eq("4")], on=keys)
        n = np.minimum(pairs.n_x, pairs.n_y)
        varies = (pairs.max_x > 1.01 * pairs.min_x) | (pairs.max_y > 1.01 * pairs.min_y)
        overlap[source] = dict(matched=len(pairs), singleton=int((n == 1).sum()),
                               both_3=int((n >= 3).sum()), varies=int(varies.sum()))
    summary, details = zip(*checks)
    return {"support": pd.DataFrame(summary), "comparisons": pd.concat(details, ignore_index=True),
            "overlap_with_4": overlap}


def _linked_areas(weekly, later, edges, roster):
    """Restrict earlier purchases to individual, roster-backed unique links.

    The linked association applies to that household alone. Compare with
    purchases in the same later association. This is a selected subgroup.
    """
    links = edges.loc[edges.one_to_one & edges.q2.isin(roster.hhid)]
    areas = links.set_index("q2").q1c
    left = weekly.loc[weekly.s.eq("purchased")].copy()
    left["site"] = pd.to_numeric(left.i).map(areas)
    left = left.dropna(subset=["site"])
    right = later.loc[later.s.eq("purchased")].copy()
    right["site"] = pd.to_numeric(right.v)
    right["u"] = right.u.astype("string").str.lower()
    keys = ["u", "site", "j"]
    checks = _compare(_cells(left, keys), _cells(right, keys), _LATER, "1994a_area", "purchased")
    return {
        "households": left.i.nunique(), "reports": len(left),
        "support": pd.DataFrame(summary for summary, _ in checks),
    }


def _price_evidence(food, acquired, native, edges, roster):
    wave = native.index.get_level_values("t")
    weekly = native.loc[wave == _WAVE].reset_index()
    later = native.loc[wave == "1994a"].reset_index()
    sites = food.drop_duplicates("hhid").set_index("hhid").site
    weekly["site"] = pd.to_numeric(weekly.i).map(sites)
    if weekly.site.isna().any():
        raise ValueError("A served weekly price has no original food site")
    bulk = food.loc[food.unitbulk.eq(4) & food.amount80.gt(0) & food.exp80.gt(0)].copy()
    bulk = bulk.assign(i=bulk.hhid, u="kg", Price=bulk.exp80 / bulk.amount80)
    result = _price_checks(weekly, later, bulk)
    result["linked_areas"] = _linked_areas(weekly, later, edges, roster)
    # Revisit the two site-wide medians reported in CONTENTS. Only
    # same-item comparisons above enter the scale checks.
    site_one = weekly.loc[weekly.site.eq(1) & weekly.s.eq("purchased") & weekly.u.eq("1")]
    result["site_1"] = {
        name: (len(rows), float(rows.Price.median()))
        for name, rows in (("purchases_1", site_one), ("bulk_4", bulk.loc[bulk.site.eq(1)]))
        if rows.i.nunique() >= _MIN_HOUSEHOLDS
    }
    # D9's Birr reading would imply the value-only identity. Its failure
    # does not tell us which physical unit was used.
    rows = acquired.xs(_WAVE, level="t").reset_index()
    purchases = weekly.loc[weekly.s.eq("purchased"), "u"]
    result["codes_without_purchases"] = sorted(set(rows.u) - set(purchases) - {T.U_UNKNOWN})
    cash = rows.loc[rows.u.eq("17") & rows.s.eq("purchased") &
                    rows.Quantity.gt(0) & rows.Expenditure.gt(0)]
    result["birr_17"] = {"priced": len(cash),
                         "equal": int(np.isclose(cash.Quantity, cash.Expenditure).sum())}
    return result


def _commands(text):
    """Read only the simple, period-terminated command forms in these files."""
    text = re.sub(r"/\*.*?(?:\*/|$)", " ", text, flags=re.S)
    # A literal containing ". " cannot start a new command.
    text = re.sub(r"""(['"]).*?\1""", lambda m: re.sub(r"\.(?=\s)", "_", m[0]),
                  text, flags=re.S)
    for part in re.split(r"\.(?=\s|$)", text)[:-1]:
        cmd = " ".join(part.lower().split())
        if cmd and not cmd.startswith(("*", "comment ")):
            yield cmd


def _credit_recode(text, target=""):
    """Accept one complete q16_5d RECODE. Ignore pairs on other variables."""
    pair = r"\(\s*(\d+)\s*=\s*(\d+)\s*\)"
    pattern = rf"recode q16_5d\s*((?:{pair}\s*)+)" + re.escape(target)
    commands = [m[1] for cmd in _commands(text) if (m := re.fullmatch(pattern, cmd))]
    if len(commands) != 1:
        return {}
    pairs = re.findall(pair, commands[0])
    mapping = {int(src): int(dst) for src, dst in pairs}
    return mapping if len(mapping) == len(pairs) else {}


def _credit_merge(text):
    """Require GET of r1p1s6.sav immediately before MATCH on the active file."""
    match = (r"""match files /file\s*=\s*\* /table\s*=\s*['"][^'"]+['"]"""
             r"(?: /rename\s*\(([\w ]+)=[\w ]+\))?"
             r" /by ([\w ]+?)(?: /drop\s*=[\w ]+)?")
    commands = list(_commands(text))
    for previous, cmd in zip(commands, commands[1:]):
        if not re.fullmatch(r"""get file\s*=\s*['"](?:[^'"]*[\\/])?r1p1s6\.sav['"]""", previous):
            continue
        if parsed := re.fullmatch(match, cmd):
            return {"by": parsed[2].split(), "renames_p1989": "p1989" in (parsed[1] or "").split()}
    return {}


def _documentation(later_units):
    """Check the credit syntax only. A match says nothing about weekly entry."""
    def read(name):
        path = get_data_file(f"{_COUNTRY}/{_WAVE}/Documentation/{name}.SPS")
        if path is None:
            raise FileNotFoundError(f"Missing ERHS documentation: {name}.SPS")
        return path.read_text(encoding="utf-8")

    credit = _credit_recode(read("Codeunit1"))
    unified = _credit_recode(read("Codeunit1unit1234"), "into unit1234")
    return {
        "credit": credit, "unified": unified,
        # Restrict the gloss to codes on the credit card. The two
        # literal RECODE maps above retain omissions and other targets.
        "credit_labels": {k: later_units.get(str(v)) for k, v in credit.items() if 1 <= k <= 8},
        "merges": {name: _credit_merge(read(name))
                   for name in ("Mergeconvfac", "Mergepricekg", "Mergepricenumber")},
    }


def _scenarios(later_units):
    """Counterfactuals only. Raw codes stay separate unless explicitly shared."""
    mass = {"1": "100 kg", "4": "kg"}
    metric = {**mass, "14": "litre"}
    local = {"3": "Kunna", "5": "Tassa", "9": "Sini"}
    # D8, p. 32, restricted to served codes. Akmada is an unsized label
    # here. D9 replaces Boxes with currency, represented by Value (#770).
    d8 = {"1": "100 kg", "3": "Kunna", "4": "Akmada", "5": "Ensira",
          "6": "Chinet", "7": "Silicha", "8": "Tassa", "9": "Sini",
          "13": "Packets", "14": "litre", "15": "kg", "17": "Boxes"}
    return {
        "only_1": {"1": "100 kg"},
        "1_as_kg": {"1": "kg"},  # the issue's conflicting reading
        "only_4": {"4": "kg"},
        "only_14": {"14": "litre"},
        "only_15": {"15": "kg"},
        "1_4": mass,
        "1_4_14": metric,
        **{f"share_{code}": {**metric, code: label} for code, label in local.items()},
        "share_3_5_9": {**metric, **local},
        "D8": d8,
        "D8_without_15": {k: v for k, v in d8.items() if k != "15"},
        "D9": {**d8, "17": "Value"},
        "later_lookup": {code: later_units[code] for code in (*d8, "21")},
    }


def _relabel(acquired, mapping):
    """Change only the 1989 u level. Keep price keys reversible."""
    idx = acquired.index.to_frame(index=False)
    if not {"t", "u"} <= set(idx) or "country" in idx:
        raise ValueError("Expected single-country acquisitions with t and u")
    old = idx.t.eq(_WAVE)
    units = idx.loc[old, "u"]
    if (units.empty or not units.isin([T.U_UNKNOWN, *_REFERENCES, "21"]).all()
            or set(mapping) - set(units) or T.U_UNKNOWN in mapping):
        raise ValueError("Expected raw 1989 codes and a change to observed codes only")
    changed = units.replace(mapping)
    n_changed = int(changed.ne(units).sum())
    if (set(mapping.values()) & set(units) or changed.nunique() != units.nunique()
            or changed.isna().any() or n_changed != units.isin(mapping).sum()):
        raise ValueError("Each changed code must get its own new label")
    result = acquired.copy()
    idx.loc[old, "u"] = changed
    result.index = pd.MultiIndex.from_frame(idx)
    return result, n_changed


def _difference(before, after):
    """Compare unique keys and common values without returning keys."""
    if not before.index.is_unique or not after.index.is_unique:
        raise ValueError("Price and factor comparisons require unique keys")
    common = before.index.intersection(after.index)
    x, y = before.reindex(common), after.reindex(common)
    if pd.api.types.is_numeric_dtype(x):
        equal = np.isclose(x.to_numpy(float, na_value=np.nan), y.to_numpy(float, na_value=np.nan),
                           rtol=1e-9, atol=1e-12, equal_nan=True)
    else:
        equal = x.eq(y).fillna(False) | (x.isna() & y.isna())
    return {"lost": len(before) - len(common), "added": len(after) - len(common),
            "changed": int((~equal).sum())}


def _coverage(native, uv, kgvalue, weights, mapping):
    """Restore original unit keys and compare prices in the same units."""
    reverse = {label: code for code, label in mapping.items()}
    kgvalue = kgvalue.rename(index=reverse, level="u")
    uv = uv.rename(index=reverse, level="u")
    if "v" in weights.index.names:
        weights = weights.droplevel("v")
    weights = weights.reorder_levels(kgvalue.index.names)
    weights = weights.rename(index=reverse, level="u").reindex(kgvalue.index)
    check = _difference(native, kgvalue * weights)
    if check["changed"]:
        raise ValueError("Price times weight differs from the original unit value")
    return {
        "native_change": _difference(native, uv),
        "kgvalue_rows": len(kgvalue), "missing_native_keys": check["lost"],
        "extra_keys": check["added"],
        "all_native_keys": bool(len(native) and not any(check.values())),
        "kgvalue_median": float(kgvalue.median()) if len(kgvalue) else None,
    }


def _simulations(acquired, scenarios, options):
    """Run the Country estimator on all waves, preserving its input attributes."""
    if "raw" in scenarios:
        raise ValueError("The raw baseline cannot be overridden")
    old = acquired.index.get_level_values("t") == _WAVE
    original = acquired.loc[old]
    native = T.food_prices_from_acquired(original, units="unitvalue", **options)
    quantities = T.food_quantities_from_acquired(original, units="units", **options)
    results = {}
    for name, mapping in {"raw": {}, **scenarios}.items():
        frame, changed = _relabel(acquired, mapping)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            factors = T.food_kg_factors(frame, **options)
            q = T.food_quantities_from_acquired(frame, units="kgs", **options)
            p = T.food_prices_from_acquired(frame, units="kgvalue", **options)
            uv = T.food_prices_from_acquired(frame.loc[old], units="unitvalue", **options)

        sources = factors.attrs["kg_factor_sources"]
        if any(x.attrs["kg_factor_sources"] != sources for x in (q, p)):
            raise ValueError("Factor and derived source partitions disagree")
        f89 = factors.loc[old]
        by_source = f89.KgFactorSource.value_counts()
        inferred = ~f89.KgFactorSource.isin(["metric", "survey_kg", "none"])
        inferred_kg = (frame.loc[old, "Quantity"] * f89.kg_per_unit).loc[inferred].sum()
        kg = q.index.get_level_values("u") == "kg"
        early = q.index.get_level_values("t") == _WAVE
        carried = q.loc[early & ~kg].reset_index()
        by_unit = carried.groupby("u")
        # Unknown includes unlike quantities. Never sum it, or thin groups.
        counts = by_unit.i.nunique()
        keep = counts.index[(counts >= _MIN_HOUSEHOLDS) & (counts.index != T.U_UNKNOWN)]
        totals = carried.loc[carried.u.isin(keep)].groupby("u").Quantity.sum()

        early_price = p.index.get_level_values("t") == _WAVE
        later = {
            "factors": factors.loc[~old, "kg_per_unit"],
            "sources": factors.loc[~old, "KgFactorSource"],
            "prices": p.loc[~early_price, "Price"],
            "quantities": q.loc[~early, "Quantity"],
        }
        later_kg = float(q.loc[~early & kg, "Quantity"].sum())
        if name == "raw":
            baseline = later
            baseline_kg = later_kg
        results[name] = {
            "mapping": mapping, "changed_rows": changed,
            "sources_1989": by_source.to_dict(), "kg_factor_sources": sources,
            "kg_1989": float(q.loc[early & kg, "Quantity"].sum()),
            "inferred_kg": float(inferred_kg), "kg_rows": int((early & kg).sum()),
            "carried_rows": by_unit.size().to_dict(), "carried_by_unit": totals.to_dict(),
            **_coverage(native.Price, uv.Price, p.loc[early_price, "Price"],
                        f89.kg_per_unit, mapping),
            "later_kg": later_kg, "later_kg_change": later_kg - baseline_kg,
            "later_price_rows": len(later["prices"]),
            "later_change": {k: _difference(baseline[k], v) for k, v in later.items()},
            "warnings": dict(Counter(w.category.__name__ for w in caught)),
        }
    return {
        "native_prices": len(native),
        "native_by_source": native.groupby(level="s").size().to_dict(),
        "unknown_price_drops": native.attrs["price_rows_dropped"]["unknown"],
        "unknown_quantity_drops": quantities.attrs["quantity_rows_dropped"]["unknown"],
        "scenarios": results,
    }


def audit_erhs_1989_food_units():
    """Return the inventory, partial site links, price screens, syntax and simulations.

    In prices['support'], 'cells' counts positive numerator groups and
    'matched' requires a positive reference. 'both_3' and 'both_5' count
    pairs meeting those distinct household floors. 'used_reports' counts
    numerator reports after both the five-household and spread checks.
    Directions describe the conditional scale, never a proposed label.
    Only prices['comparisons'] attaches items or sites to ratios. The
    linked_areas sensitivity reports summaries across qualifying groups.
    """
    country = Country(_COUNTRY, preload_panel_ids=False)
    root = countries_root() / _COUNTRY
    dirs = [str(root / "_")]
    foods = code_label_map("harmonize_food", dirs, idxvars=_WAVE, value="Preferred Label")
    units = code_label_map("harmonize_unit", dirs, value="Preferred Label", dual_keys=False)
    food = get_dataframe(root / _WAVE / "Data/food89.dta", convert_categoricals=False,
                         columns=["hhid", "site", "foodcode", "source", "unitcode", "quantity",
                                  "value", "mrg_bulk", "unitbulk", "amount80", "exp80"])
    food = food.assign(j=food.foodcode.map(foods))
    roster = get_dataframe(root / _WAVE / "Data/demog89_1.dta", convert_categoricals=False,
                           columns=["hhid"])
    path = root / "1994a/Data/demo123.dta"
    demo = get_dataframe(path, convert_categoricals=False, columns=["q1c", "hhid", "q2"])
    names = get_dataframe(path, categories_only=True)["q1c"]
    edges = _backlinks(demo, names)
    acquired = country.food_acquired()
    options = dict(unit_kg=country._unit_kg_factors(), no_kg=country._no_kg_factor_cells())
    # Country restores v, the 1994a association needed for the restricted comparison.
    native = country.food_prices(units="unitvalue", waves=[_WAVE, "1994a"])
    return {
        "inventory": _inventory(food, acquired),
        "linkage": _site_links(food, roster, edges),
        "prices": _price_evidence(food, acquired, native, edges, roster),
        "documents": _documentation(units),
        "simulation": _simulations(acquired, _scenarios(units), options),
    }
