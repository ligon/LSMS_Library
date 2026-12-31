"""Aggregate checks for Tanzania NPS 2020-21 (#2633 and #2649, steps 1–3).

This is a held-release audit, separate from the served price and the linked
diagnostic. Native inputs without wave tags must come from Y5 alone. Keep
individual answers and comparison rates inside the calculation.
"""

from fractions import Fraction
from statistics import median

import numpy as np
import pandas as pd

from ._community_prices import _LINKED_FOODS
from .countries.Tanzania._ import tanzania_residence as residence
from .countries.Tanzania._.tanzania import harmonized_food_labels
from .diagnostics import suspect_community_prices
from .local_tools import get_categorical_mapping, get_dataframe
from .paths import countries_root


COUNTRY, WAVE = "Tanzania", "2020-21"
FOODS = _LINKED_FOODS[COUNTRY, WAVE]
VILLAGE = ["cm_f061", "cm_f062", "cm_f063"]
DISTRICT = ["cm_f064", "cm_f065", "cm_f066"]
CELL = ["t", "cluster", "j"]


def _y5(frame, *, tagged=False):
    """Check tags before projecting, filtering, or combining forms."""
    data = frame.reset_index(drop=all(name is None for name in frame.index.names))
    if not data.columns.is_unique:
        raise ValueError("Ambiguous Y5 columns")
    if tagged and "t" not in data:
        raise ValueError("Expected wave t on linked input")
    for name, expected in (("country", COUNTRY), ("t", WAVE), ("wave", WAVE)):
        if name in data and not data[name].eq(expected).fillna(False).all():
            raise ValueError(f"Expected Tanzania Y5 {name}")
        tag = frame.attrs.get(name, expected)
        if not isinstance(tag, str) or tag != expected:
            raise ValueError(f"Expected Tanzania Y5 {name}")
    data["t"] = WAVE
    return data


def _unique(frame, keys, what):
    if frame[keys].isna().any().any() or frame.duplicated(keys).any():
        raise ValueError(f"Missing or duplicate {what} key")


def _quote(unit, amount, payment):
    """Mass and rate only for positive, finite, explicit-mass reports.

    Keep decimal quantities and rates as fractions through both comparisons.
    Use numeric coercion only for the validity check, preserving the submitted
    decimals when forming the fractions.
    Assignment by index leaves invalid reports blank in the caller's frame.
    """
    size, paid = pd.to_numeric(amount), pd.to_numeric(payment)
    valid = (unit.isin([1, 2]) & size.gt(0) & np.isfinite(size)
             & paid.gt(0) & np.isfinite(paid))
    quantity = amount[valid].map(lambda x: Fraction(str(x)))
    kg = quantity.where(unit[valid].eq(1), quantity / 1000)
    bill = payment[valid].map(lambda x: Fraction(str(x)))
    return kg, bill / kg


def _markets(raw, walk, hits, item_names):
    if not item_names:
        raise ValueError("Missing Y5 market mapping")
    rows = _y5(raw)
    rows["v"] = residence._ids(rows.interview__key)
    codes = rows.item_id.astype("Int64").astype("string")
    rows["j"] = codes.map(item_names).astype("string").str.strip()
    if rows.v.isna().any() or rows.j.isna().any() or rows.j.isin(["", "---"]).any():
        raise ValueError("Missing interview or unmapped market item")
    rows["kg"], rows["rate"] = _quote(rows.cm_f061, rows.cm_f062, rows.cm_f063)
    rows["district_kg"], rows["district"] = _quote(rows.cm_f064, rows.cm_f065, rows.cm_f066)

    links = _y5(walk, tagged=True)
    links["v"] = residence._ids(links.v)
    links["cluster"] = residence._ids(links.cluster)
    _unique(links, ["t", "v"], "crosswalk")
    # Preserve every interview for #2633. Both cluster comparisons below
    # require a nonblank exact match from this same crosswalk.
    exact = links.loc[links.match.eq("cluster"), ["t", "v", "cluster"]]
    rows = rows.merge(exact, how="left", on=["t", "v"], validate="many_to_one")

    if hits is None:
        raise ValueError("Linked screen required for overlap")
    linked = _y5(hits, tagged=True)
    if "country" not in linked:
        raise ValueError("Missing linked country")
    screen = hits.attrs.get("screen", "linked")
    if (not isinstance(screen, str) or screen != "linked"
            or ("screen" in linked and not linked.screen.eq("linked").fillna(False).all())):
        raise ValueError("Expected linked screen for Tanzania Y5 overlap")
    # Compare contributors, including their village basis, entirely in memory.
    keys = ["t", "v", "cluster", "item_id", *VILLAGE]
    contributors = linked.rename(columns={
        "item_code": "item_id", "unit_code": "cm_f061", "amount": "cm_f062", "payment": "cm_f063",
    })
    _unique(contributors, keys, "linked contributor")
    selected = pd.MultiIndex.from_frame(contributors[keys])
    quotes = pd.MultiIndex.from_frame(rows[keys])
    rows["linked"] = quotes.isin(selected)
    if not selected.isin(quotes).all() or rows.linked.sum() != len(selected):
        raise ValueError("Ambiguous or unmatched linked contributor")
    return rows


def _peer_medians(rates):
    """Exact median after removing each voter's one vote, in input order.

    The shared _other_sellers converts to float, which can lose a 1% tie.
    Sort once per source item. Removing a vote at or below a middle rank
    shifts that rank one place to the right, including when votes tie.
    """
    ordered = sorted(rates)
    others = len(ordered) - 1
    if not others:
        return None
    left, right = (others - 1) // 2, others // 2

    def remaining(rank, removed):
        return ordered[rank + int(removed <= ordered[rank])]

    return [(remaining(left, vote) + remaining(right, vote)) / 2 for vote in rates]


def _kg_comparison(rows, voter):
    """One median per source code and voter. Judge each report individually."""
    kg = rows.loc[rows.cm_f061.eq(1) & rows.rate.notna() & rows[voter].notna()].copy()
    keys = ["t", "item_id", voter]
    votes = kg.groupby(keys, sort=False).rate.agg(median).reset_index()
    groups = votes.groupby(["t", "item_id"], sort=False).rate
    votes["others"] = groups.transform("size") - 1
    votes["peer"] = groups.transform(_peer_medians)
    peers = votes.set_index(keys)[["peer", "others"]]
    eligible = kg.join(peers.loc[peers.others.ge(10)], on=keys, how="inner", validate="many_to_one")
    low = eligible.loc[eligible.cm_f062.ge(100) & (100 * eligible.rate).le(eligible.peer)]
    one = low.loc[low.cm_f063.eq(1)]
    other = low.loc[low.cm_f063.ne(1)]
    interviews = rows.loc[rows.v.isin(one.v), DISTRICT]
    partial_overlap = all(0 < group.linked.sum() < len(group) for group in (one, other))
    return {
        "quotes": len(kg), "voters": kg[voter].nunique(), "eligible": len(eligible),
        "possible_reversals": len(one), "other_low": len(other),
        "fewest_peers_for_reversals": int(one.others.min()) if len(one) else 0,
        "reversed_in_band": int((1 / one.rate / one.peer).between(Fraction(1, 2), 2).sum()),
        "grams_in_band": int((other.rate * 1000 / other.peer).between(Fraction(1, 2), 2).sum()),
        "district_fields_blank": bool(len(one) and interviews.isna().all().all()),
        "partial_linked_overlap": partial_overlap,
    }, low.index


def _purchases(forms, cover):
    """Use #2290 on the full cover, before selecting purchasing households."""
    hh = _y5(cover)
    hh["y5_hhid"] = residence._ids(hh.y5_hhid)
    hh["cluster"] = residence._ids(hh.y5_cluster)
    _unique(hh, ["t", "y5_hhid"], "household cover")
    answers = residence._codes(hh, residence.QUESTIONS[WAVE])
    try:
        status = residence.derive_residence_status(answers, residence._ids(hh.y4_hhid), WAVE)
    except residence.TanzaniaResidenceError:
        raise ValueError("Unreviewed Y5 residence answers") from None
    hh["status"] = status.ResidenceStatus

    purchases = _y5(forms)
    purchases["y5_hhid"] = residence._ids(purchases.y5_hhid)
    purchases = purchases.loc[purchases.j.isin(FOODS)].copy()
    _, purchases["rate"] = _quote(purchases.unit, purchases.quantity, purchases.bill)
    purchases = purchases.dropna(subset=["rate"])
    # Count and weight the same households. A repeat would give the
    # household multiple votes even if a distinct count looked right.
    _unique(purchases, ["t", "y5_hhid", "j"], "household-food purchase")
    purchases = purchases.merge(hh[["t", "y5_hhid", "cluster", "status"]],
                                on=["t", "y5_hhid"], how="left", validate="many_to_one")
    if purchases.cluster.isna().any():
        raise ValueError("Purchase without Y5 sampling cluster")
    return purchases


def _joint(singles, purchases):
    """Apply both cutoffs before checking support from three households."""
    support = purchases.groupby(CELL, as_index=False).agg(
        household=("rate", median), households=("rate", "size"),
    )
    cells = singles.merge(support, on=CELL, how="left", validate="one_to_one")
    both = cells.dropna(subset=["district", "household"])
    high = both.rate.ge(10 * both.district) & both.rate.ge(10 * both.household)
    low = (10 * both.rate).le(both.district) & (10 * both.rate).le(both.household)
    return {
        "with_purchases": int(cells.household.notna().sum()),
        "both": len(both), "both_supported": int(both.households.ge(3).sum()),
    }, both.loc[high | low]


def _dual_reference(rows, geography, purchases):
    geo = _y5(geography, tagged=True)
    geo["cluster"] = residence._ids(geo.v)
    _unique(geo, ["t", "cluster"], "geography")
    valid = geo[["Region", "Rural"]].replace(r"^\s*$", pd.NA, regex=True).notna().all(axis=1)
    market = rows.loc[rows.cluster.notna() & rows.j.isin(FOODS) & rows.rate.notna()]
    market = market.merge(geo.loc[valid, ["t", "cluster"]], on=["t", "cluster"],
                          validate="many_to_one")
    # Count all contributing quotes before looking at either reference.
    singles = market.loc[~market.duplicated(CELL, keep=False)]
    coverage, flags = _joint(singles, purchases)
    result = {
        "mass_purchases": len(purchases),
        "quotes": len(market), "cells": market.groupby(CELL).ngroups,
        "singletons": len(singles), "with_district": int(singles.district.notna().sum()),
        **coverage, "flags": len(flags), "supported_flags": int(flags.households.ge(3).sum()),
        "distinct_markets": flags.v.is_unique and flags.cluster.is_unique,
        "both_directions": bool(flags.rate.gt(flags.district).any() and
                                flags.rate.lt(flags.district).any()),
        "equal_mass_different_bill": bool((flags.kg.eq(flags.district_kg) &
                                           flags.cm_f063.ne(flags.cm_f066)).any()),
        "equal_bill_different_mass": bool((flags.cm_f063.eq(flags.cm_f066) &
                                           flags.kg.ne(flags.district_kg)).any()),
        "disjoint": not (flags.kg_low | flags.linked).any(),
    }
    # Excluding known moves retains unknown and inapplicable cases.
    for name, mask in (("same_location", purchases.status.eq(residence.SAME)),
                       ("exclude_new", purchases.status.ne(residence.NEW))):
        counts, selected = _joint(singles, purchases.loc[mask])
        supported = int(selected.households.ge(3).sum())
        counts["fewer_supported_flags"] = supported < result["supported_flags"]
        result[name] = counts
    return result


def summarize(raw, walk, geography, forms, cover, *, item_names, linked_hits):
    """Compare the Y5 market form, Q3/Q4 purchases and household cover.

    Supply native numeric fields, purchases normalized by `_food_form`,
    Preferred Labels keyed by string market code, and Y5 outputs from
    community_cluster_xwalk, cluster_features and the linked diagnostic.
    """
    rows = _markets(raw, walk, linked_hits, item_names)
    interview, low = _kg_comparison(rows, "v")
    cluster, cluster_low = _kg_comparison(rows, "cluster")
    rows["kg_low"] = rows.index.isin(low)
    matched_low = rows.index[rows.kg_low & rows.cluster.notna()]
    return {
        "interview": interview, "exact_cluster": cluster,
        "same_candidates_among_matches": set(cluster_low) == set(matched_low),
        "linked_contributors": int(rows.linked.sum()),
        "dual": _dual_reference(rows, geography, _purchases(forms, cover)),
    }


def _food_form(data, prefix, labels, names):
    """Use this form's item dictionary, independent of label read order."""
    raw = _y5(data)
    original = raw.itemcode.map(labels).astype("string").str.strip()
    j = original.map(names).astype("string").str.strip()
    if j.isna().any() or j.isin(["", "---"]).any():
        raise ValueError("Unmapped household item")
    return pd.DataFrame({
        "t": WAVE, "y5_hhid": residence._ids(raw.y5_hhid), "j": j,
        "unit": raw[f"{prefix}03_1"], "quantity": raw[f"{prefix}03_2"],
        "bill": raw[f"{prefix}04"],
    })


def held_summary():
    """Run against catalog 5639, TZA_2020_NPS-R5_v02_M, using native Q3 and Q4."""
    from . import Country

    survey = Country(COUNTRY)
    sources = survey[WAVE].sources
    # Distinguish a replacement release from a change in the calculations.
    # The community cover enters through the Country crosswalk.
    checksums = {
        "Data/cm_sec_a.dta": "dd090d135a4bfe838b990022b8aa1f4e",
        "Data/cm_sec_f_id.dta": "66fa75da2cc7bef25257482d425d4656",
        "Data/hh_sec_a.dta": "61548b85a2bc9bf4ee85408a7b7cbfbc",
        "Data/hh_sec_j1.dta": "04fb4c836ad1709fa9a6b3a1d2204d8a",
        "Data/hh_sec_ja1.dta": "6490e16af023c503fd8823d0baef3617",
    }
    inventory = sources.files().set_index("file").checksum
    if inventory.reindex(checksums).to_dict() != checksums:
        raise ValueError("Tanzania Y5 catalog 5639 v02 inputs changed")
    root = countries_root() / COUNTRY

    def read(file, fields):
        return sources.read(file, columns=fields, checksum=checksums[file])

    raw = read("Data/cm_sec_f_id.dta", ["interview__key", "item_id", *VILLAGE, *DISTRICT])
    cover = read("Data/hh_sec_a.dta", ["y5_hhid", "y5_cluster", "y4_hhid",
                                        *residence.QUESTIONS[WAVE]])
    names = harmonized_food_labels(str(root / "_" / "categorical_mapping.org"))

    def form(prefix):
        file = f"Data/hh_sec_{prefix}1.dta"
        stem = f"hh_{prefix}"
        data = read(file, ["y5_hhid", "itemcode", f"{stem}03_1", f"{stem}03_2", f"{stem}04"])
        labels = get_dataframe(root / WAVE / file, categories_only=True)["itemcode"]
        return _food_form(data, stem, labels, names)

    j1, j1a = form("j"), form("ja")
    if j1.y5_hhid.isin(j1a.y5_hhid).any():
        raise ValueError("Household in both Y5 purchase forms")
    market_names = get_categorical_mapping(
        tablename="harmonize_community_price", dirs=[str(root / "_")],
        **{"Preferred Label": "Preferred Label"},
    )
    return summarize(
        raw, survey.community_cluster_xwalk(waves=[WAVE]), survey.cluster_features(waves=[WAVE]),
        pd.concat([j1, j1a], ignore_index=True), cover, item_names=market_names,
        linked_hits=suspect_community_prices(COUNTRY, WAVE, screen="linked"),
    )
