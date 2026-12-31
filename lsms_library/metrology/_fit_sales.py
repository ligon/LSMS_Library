"""Map native crop SALE reports to equation (8) (GH #2210).

The sale role of ``crop_production``: each row's ``Quantity_sold`` in its own
``Unit_sold``, its ``Value_sold``, and its ``Condition_sold``.  The harvest
fields of the same row (``Quantity``, ``condition``, ``KgFactor``,
``Quantity_kg``) never enter a record, the fit or the attached report; the
report keeps the row's native index, so a fitted sale links back to the
harvest row it was recorded on.  One exception, by ruling (Q2210-2,
2026-12-21): a sale that records no ``Unit_sold`` takes the harvest record's
unit ``u`` -- only ``u``, only on those rows, only where ``u`` names a unit
(not a missing-unit sentinel or a currency) -- and says so per row in
``u_source`` (``'harvest-record'``; ``'recorded'`` where the sale names its
own unit; missing where neither does), the vocabulary of ``crop_disposition``
(PR #2237).  Its ``Unit_sold`` stays missing in the report, as recorded.
"""
from __future__ import annotations

from hashlib import sha256

import numpy as np
import pandas as pd

from .._food_iu import IU_COLUMNS, _Reports
from .._sale_evidence import SALE_DIAGNOSTICS, requires_sale_evidence, supported_sale_prices
from ..currency import currency_for
from ..transformations import (PURCHASE_GAP_NON_DONOR_CLASSES, U_UNKNOWN,
                               _is_currency_denominated, _purchase_gap_donors,
                               _unit_sentinel_mask)
from ._capeau_dercon import estimate
from ._contract import UNIT_KEY, _raw_table, definitions, label
from ._fit_food import _aligned, _dimensions, _identifiers, _native_units
from ._frames import _canonical, _numeric

#: The report key of this role.
SALE_ROLE = ("crop_production", "sale")

#: The sale fields a report carries, where the frame has them, include
#: coverage and provenance. No harvest field is among them, and
#: neither is a kilogram conversion of the sale (``Quantity_sold_kg``,
#: ``KgFactor_sold``), which in some waves rests on a harvest-side factor.
SALE_COLUMNS = ("Quantity_sold", "Value_sold", "Unit_sold", "Condition_sold",
                *SALE_DIAGNOSTICS, "Derivation")

#: ``form`` of a sale whose condition at sale is not recorded: the canonical
#: ``crop_production`` sentinel (``data_info.yml``, ``condition``).  Never the
#: harvest row's own ``condition``, which is a separate answer.
UNKNOWN_CONDITION = "unknown_condition"

#: Crop-sale ``Derivation`` keys this fit classifies, beside the shared map
#: (``transformations.PURCHASE_GAP_DONOR_CLASSES``), which only this fit reads
#: them into (GH #2210, Q2210-3, ruling 2026-12-21: "exclude Malawi's 106
#: sales (basis set from other households' prices) from training, under the
#: #2016 donor rule").  On both keys other households' prices OVERRULE the
#: seller's own shelled/unshelled answer, while ``Condition_sold`` -- this
#: fit's ``form`` -- still serves that answer, so the sale would train the
#: price of a form other households' prices say it is not: a suspect lot.
#: Not listed, by the same test: ``contradiction-price-sale`` (the price
#: CONFIRMS the sale's own answer and overrules the harvest row's) and
#: ``sale-basis-from-price`` (the sale's answer is confirmed, or it answered
#: not-applicable and keeps that answer as its form).  Kept out of the shared
#: map so that no food rung or drift test reads a crop key.
SALE_DONOR_CLASSES = {
    "Malawi::crop_production::sale-basis-from-price-overrule": "suspect-lot",
    "Malawi::crop_production::contradiction-price-harvest": "suspect-lot",
}

#: Standard dimension of a crop no admitted sale states a metric size for.
#: ``crop_production`` measures crops by mass; such a crop's component has no
#: metric anchor, so its price per kilogram and its unit factors stay
#: ``unanchored`` while its prices per reported unit are estimated.
CROP_DIMENSION = "kg"


def _take(value, positions):
    """A label stays a label; an aligned array is cut to the sale rows."""
    return value if isinstance(value, str) else value[positions]


def _sale_rows(crop, country, currency):
    """The rows recording a sale, with their sale fields only, keyed from country, t."""
    names = list(crop.index.names) if isinstance(crop, pd.DataFrame) else []
    good = "j" if "j" in names else "crop"
    if (not isinstance(crop, pd.DataFrame) or crop.empty
            or not isinstance(crop.index, pd.MultiIndex)
            or not {"t", "i", good}.issubset(names)
            or not {"Quantity_sold", "Value_sold"}.issubset(crop)
            or not crop.columns.is_unique or set(IU_COLUMNS).intersection(crop)
            or len(set(names)) != len(names) or not all(label(n) for n in names)
            or set(names).intersection(crop.columns)):
        raise ValueError("Supply native crop_production with Quantity_sold, Value_sold "
                         "and t, i and the crop (j or crop)")
    if not crop.index.is_unique:
        raise ValueError("Provide unique native crop_production keys")
    if "country" not in names:
        country = country if country is not None else crop.attrs.get("country")
        if not label(country):
            raise ValueError("Specify country for a single-country crop_production table")
    elif country is not None:
        raise ValueError("The country is already specified in the index")
    q = _numeric(crop.Quantity_sold, "Quantity_sold")
    v = _numeric(crop.Value_sold, "Value_sold")
    # A row that recorded no sale -- nothing, or a recorded 0 sold for 0 -- is
    # a harvest, not a report of this role; a positive quantity or a positive
    # value is a sale.  A sale whose native key is incomplete (a missing index
    # value, as Burkina Faso's lines with no `v`) cannot be attached to its
    # row: it is left out of the report and counted.
    recorded = np.asarray(q.gt(0).fillna(False) | v.gt(0).fillna(False), dtype=bool)
    complete = np.logical_and.reduce([np.asarray(c) >= 0 for c in crop.index.codes])
    incomplete = int((recorded & ~complete).sum())
    pos = np.flatnonzero(recorded & complete)
    if not len(pos):
        raise ValueError("No row of this crop_production frame records a sale "
                         "on a complete native key")
    rows = crop.iloc[pos][[c for c in SALE_COLUMNS if c in crop]].copy()
    if "country" not in names:
        rows = pd.concat({country: rows}, names=["country"])
    order = ["country", "t"] + [n for n in rows.index.names if n not in ("country", "t")]
    rows = rows.reorder_levels(order)
    if not all(label(c) for c in rows.index.get_level_values("country").unique()):
        raise ValueError("Use a country label for each report")
    # Count diagnostics on the whole provider. The only marked record may
    # be an unsold harvest or have an incomplete key. Neither survives pos.
    required = requires_sale_evidence(crop, country=country)[pos]
    supported = supported_sale_prices(rows, required=required)
    # An unrelated provider may inherit empty columns from Feature.
    extra = [c for c in SALE_DIAGNOSTICS if c in rows]
    if extra and not required.any():
        rows = rows.drop(columns=extra)
    if "currency" in order or "currency" in rows:
        raise ValueError("Pass currency as an argument, not in the frame")
    if currency is None:
        cells = rows.index.to_frame(index=False)[["country", "t"]]
        codes, pairs = pd.factorize(pd.MultiIndex.from_frame(cells))
        currency = pd.array([currency_for(c, t) for c, t in pairs], dtype="string").take(codes)
    else:
        currency = _take(_aligned(currency, crop.index, "currency"), pos)
    if not rows.index.is_unique or any((c < 0).any() for c in rows.index.codes):
        raise ValueError("Supply complete, unique sale keys")
    return rows, currency, pos, good, country, incomplete, supported


def _groups(crop, country, groups):
    """One dependency group per row of the WHOLE frame (harvest rows included)."""
    if groups is not None:
        group = pd.Series(_aligned(groups, crop.index, "groups"), index=crop.index)
        if group.isna().any() or not all(label(v) for v in group):
            raise ValueError("Provide a nonmissing string dependency group per report")
        return group.to_numpy(dtype=object)
    keys = crop.index.to_frame(index=False)
    if "country" not in keys:
        keys["country"] = country
    ids = _identifiers(keys, "i")
    return (keys.country.str.len().astype("string") + ":" + keys.country + ids).to_numpy(
        dtype=object)


#: ``u_source`` of a sale naming its own unit, and of one taking the harvest
#: record's (Q2210-2); ``crop_disposition``'s vocabulary (PR #2237).
U_RECORDED = "recorded"
U_HARVEST_RECORD = "harvest-record"


def _harvest_units(crop, rows, pos):
    """The harvest record's ``u`` of each sale row, or ``None`` without one."""
    if "u" in rows.index.names:
        return pd.Series(rows.index.get_level_values("u"), index=rows.index)
    if "u" in crop.columns:
        return pd.Series(crop["u"].iloc[pos].to_numpy(dtype=object), index=rows.index)
    return None


def _sale_units(rows, harvest=None):
    """Each sale's unit, positionally, in the shape the food unit helpers read.

    The sale's own ``Unit_sold``; where it records none, the harvest record's
    ``u`` (Q2210-2), unless that names no unit either: blank, a missing-unit
    sentinel (``transformations._unit_sentinel_mask``) or a currency
    (``_is_currency_denominated``).  Returns the work frame, the mask of sales
    left with no unit, and each sale's ``u_source``.
    """
    if "Unit_sold" in rows:
        units = rows.Unit_sold.astype("string").str.strip()
        units = units.mask(units.eq(""))
    else:
        units = pd.Series(pd.NA, index=rows.index, dtype="string")
    recorded = units.notna().to_numpy()
    borrowed = np.zeros(len(rows), dtype=bool)
    if harvest is not None:
        own = pd.Series(harvest.to_numpy(dtype=object), index=rows.index,
                        dtype="string").str.strip()
        own = own.mask(own.eq(""))
        probe = pd.DataFrame({"u": own.to_numpy(dtype=object, na_value=None)})
        real = (own.notna().to_numpy() & ~_unit_sentinel_mask(probe)
                & ~_is_currency_denominated(own.fillna("")))
        borrowed = ~recorded & real
        units = units.where(~borrowed, own)
    missing = ~recorded & ~borrowed
    source = pd.array(np.where(recorded, U_RECORDED,
                               np.where(borrowed, U_HARVEST_RECORD, None)), dtype="string")
    work = pd.DataFrame(
        {"Quantity": rows.Quantity_sold.to_numpy(dtype=float, na_value=np.nan)},
        index=pd.MultiIndex.from_arrays(
            [np.arange(len(rows)), units.fillna(U_UNKNOWN).to_numpy(dtype=object)],
            names=["_sale", "u"]))
    return work, missing, source


def _unit_source_counts(u_source, without_unit):
    """Use the same origin counts for sales on their own or alongside purchases."""
    return {U_RECORDED: int(pd.Series(u_source).eq(U_RECORDED).sum()),
            U_HARVEST_RECORD: int(pd.Series(u_source).eq(U_HARVEST_RECORD).sum()),
            "none": int(without_unit.sum())}


def _forms(rows, form, crop, pos):
    if form is not None:
        return _take(_aligned(form, crop.index, "form"), pos)
    if "Condition_sold" not in rows:
        return UNKNOWN_CONDITION
    state = rows.Condition_sold.astype("string").str.strip()
    return state.mask(state.eq("")).fillna(UNKNOWN_CONDITION).array


def _provenance(rows, held, candidate, supplied, validate, *, supported):
    """The #2147 donor rule on sale values (GH #2210, as #2016 for purchases).

    A sale whose ``Derivation`` carries a key of a class in
    ``transformations.PURCHASE_GAP_NON_DONOR_CLASSES`` -- an amount estimated
    from other households, a suspect lot, a withheld value -- is not the
    seller's own price evidence: by default it neither trains the fit nor
    receives a validation ratio, and it stays in the attached report.  The
    registry and its matching are ``transformations._purchase_gap_donors``,
    called, not copied.  This fit's own classes (:data:`SALE_DONOR_CLASSES`,
    Q2210-3) are read beside it.  The two sides are governed separately, as
    for purchases (ruling Q-S2-1, 2026-12-22): a supplied ``eligible`` replaces
    the rule for TRAINING only, and ``validate`` (``validate_non_donors``)
    admits these sales as VALIDATION targets.  The purchase rule's Site Q half
    is not applied to sales; that question is open.

    GH #2775 applies before either switch. A marginal sum over unmatched
    sale lines cannot support a price, even on a row with no derivation key.

    Returns the per-row masks removed from training and validation and the
    manifest record (``None`` where no sale carries a ``Derivation`` key).
    The record counts every keyed sale, the non-donor ones, and the keys
    the registry does not list. An unclassified key poses no obstacle to
    training if the sale itself qualifies. ``applied`` identifies the training
    policy. Counts of exclusions and override admissions consider only sales
    that pass the coverage check. The per-key census retains all reports.
    """
    from ..derivations import MULTI_SEP

    candidate = candidate & supported
    held = held & supported
    every = np.ones(len(rows), dtype=bool)
    donor, seen = _purchase_gap_donors(rows, every)
    keyed = ("Derivation" in rows) and rows.Derivation.notna().any()
    if not keyed:
        return ~supported, ~supported, None
    col = rows.Derivation.to_numpy(dtype=object, na_value=None)
    keys = [[] if v is None else [p.strip() for p in str(v).split(MULTI_SEP) if p.strip()]
            for v in col]
    # Q2210-3: this fit's own classes (SALE_DONOR_CLASSES), read beside the
    # shared map; a key the fit classifies is not "unclassified".
    sale_bad = {k for k, c in SALE_DONOR_CLASSES.items()
                if c in PURCHASE_GAP_NON_DONOR_CLASSES}
    suspect = np.array([any(k in sale_bad for k in ks) for ks in keys], dtype=bool)
    excluded = dict(seen["donors_excluded"])
    unclassified = dict(seen["donors_unclassified"])
    for ks, hit, kept in zip(keys, suspect, donor):
        for k in ks:
            # the shared helper names a key unclassified on its donor rows only
            if kept and k in SALE_DONOR_CLASSES and k in unclassified:
                unclassified[k] -= 1
            if hit and k in sale_bad:
                excluded[k] = excluded.get(k, 0) + 1
    unclassified = {k: n for k, n in unclassified.items() if n}
    nondonor = ~donor | suspect

    def by_key(mask):
        out = {}
        for ks in (keys[n] for n in np.flatnonzero(mask)):
            for key in ks:
                out[key] = out.get(key, 0) + 1
        return dict(sorted(out.items()))

    record = dict(rule="GH 2147 purchase-gap donor rule, on sale values (GH 2210)",
                  classes=sorted(PURCHASE_GAP_NON_DONOR_CLASSES),
                  sale_classes=dict(sorted(SALE_DONOR_CLASSES.items())),
                  applied=supplied is None,
                  sales_by_key=by_key(every),
                  nondonor=int(nondonor.sum()),
                  nondonor_by_key=dict(sorted(excluded.items())),
                  unclassified_by_key=dict(sorted(unclassified.items())))
    if supplied is None:
        record.update(excluded_from_eligible=int((candidate & nondonor).sum()))
    else:   # the caller's mask governs training; say how many of these it admits
        record.update(admitted_by_eligible=int((candidate & supplied & nondonor).sum()))
    if validate:
        record.update(validation_targets=int((held & nondonor).sum()))
    else:
        record.update(excluded_from_validation=int((held & nondonor).sum()))
    untrained = ~supported if supplied is not None else ~supported | nondonor
    unchecked = ~supported if validate else ~supported | nondonor
    return untrained, unchecked, record


def fit_sales(crop, *, unit, country, currency, market, period, form, stage,
              scopes, eligible, holdout, groups, validate_non_donors=False):
    """Prepare the sale records, feed the solver, and save the admission decisions."""
    from . import Metrology

    rows, currency, pos, good, country, incomplete, supported = _sale_rows(crop, country, currency)
    keys = rows.index.to_frame()
    if market is None:
        market = "m" if "m" in keys else "v"
    if not isinstance(market, str) or market not in keys:
        raise ValueError("market must name a report index level (e.g. 'v', 'm' or 'country')")
    requested = keys[["country", "t"]].copy()
    requested["period"] = (keys.t if period is None
                           else _take(_aligned(period, crop.index, "period"), pos))
    requested["market"] = _identifiers(keys, market)
    requested["good"] = keys[good].astype("string")
    requested["form"] = _forms(rows, form, crop, pos)
    requested["stage"] = _take(_aligned(stage, crop.index, "stage"), pos)
    requested["currency"] = currency
    work, without_unit, u_source = _sale_units(rows, _harvest_units(crop, rows, pos))
    reported = _Reports(work)
    requested["u"] = _native_units(work).mask(reported.ambiguous).array

    # A household held out anywhere in the frame -- on a harvest row too --
    # withholds every one of its sales.
    group_all = _groups(crop, country, groups)
    held_all = np.zeros(len(crop), dtype=bool)
    if holdout is not None:
        mask = _aligned(holdout, crop.index, "holdout", boolean=True)
        held_all = pd.Series(group_all).isin(set(group_all[mask])).to_numpy()
    group = pd.Series(group_all[pos], index=rows.index, dtype="string")
    held = held_all[pos]
    candidate = ~held & reported.valid & ~reported.blocked & ~reported.conflict
    supplied = (None if eligible is None
                else _take(_aligned(eligible, crop.index, "eligible", boolean=True), pos))
    if not isinstance(validate_non_donors, bool):
        raise TypeError("validate_non_donors must be True or False")
    # Ruling Q-S2-1 (2026-12-22), as #2016 for purchases: eligible= governs
    # training only; validate_non_donors= governs validation.
    untrained, unchecked, provenance = _provenance(
        rows, held, candidate, supplied, validate_non_donors, supported=supported)
    admit = candidate & ~untrained
    if supplied is not None:
        admit &= supplied
    admit = pd.Series(admit, index=rows.index)
    amounts = pd.DataFrame({"Quantity": rows.Quantity_sold, "Expenditure": rows.Value_sold})
    ties = None
    if unit is None:
        # Q2210-6 (ruling 2026-12-21): the majority of the cell's admitted
        # sized sales, none on an exact tie; the food default stays `unique`.
        requested["unit"] = _dimensions(requested, amounts, admit, rule="majority")
        stated = requested.u.map(
            {u: size[0] for u, size in definitions(requested.u).items()}).astype("string")
        positive = (_numeric(amounts.Quantity, "Quantity_sold").gt(0)
                    & _numeric(amounts.Expenditure, "Value_sold").gt(0))
        complete = requested.drop(columns="unit").notna().all(axis=1)
        cells = [requested[k] for k in ("country", "good", "form", "stage")]
        metric = (stated.where(admit & positive & complete)
                  .groupby(cells, observed=True).transform("count"))
        # No admitted sale of the crop states a metric size: name the crop
        # dimension.  Where its sized sales tie between two, the target stays
        # missing and the tie is counted.
        tied = metric.fillna(0).gt(0) & requested.unit.isna()
        ties = dict(cells=int(pd.MultiIndex.from_arrays(
                        [c[tied.to_numpy()] for c in cells]).nunique()) if tied.any() else 0,
                    sales=int(tied.sum()))
        requested.loc[metric.fillna(0).eq(0) & requested.unit.isna(), "unit"] = CROP_DIMENSION
    else:
        requested["unit"] = _take(_aligned(unit, crop.index, "unit"), pos)
    records = requested[UNIT_KEY].assign(Quantity=rows.Quantity_sold,
                                         Expenditure=rows.Value_sold, eligible=admit)
    prices, conversions, admitted = estimate(records, scopes=scopes)
    evaluation = pd.Series("unknown", index=rows.index)
    evaluation.loc[admitted] = "in_fit"
    evaluation.loc[held & ~unchecked] = "held_out"
    targets = requested.drop(columns=["country", "t"]).assign(
        lot=1, group=group, evaluation=evaluation)

    rows = rows.assign(u_source=u_source)
    raw = pd.concat([rows.index.to_frame(index=False), rows.reset_index(drop=True)], axis=1)
    source = sha256(_canonical(_raw_table(raw))).hexdigest()
    evidence = sha256(_canonical(_raw_table(records[admitted]))).hexdigest()
    sellers = group[admitted.to_numpy()]
    options = dict(
        role="crop_production sale", scopes=dict(scopes or {}),
        observations=int(admitted.sum()), sellers=int(sellers.nunique()),
        sales=int(len(rows)), held_out=int(evaluation.eq("held_out").sum()),
        held_out_sellers=int(group[evaluation.eq("held_out").to_numpy()].nunique()),
        without_unit=int(without_unit.sum()), incomplete_keys=incomplete,
        unit_source=_unit_source_counts(u_source, without_unit),
        dimensions=("majority metric sale dimension, none on a tie, else kg"
                    if unit is None else "supplied"),
        solver="Equation (8), least squares, exponentiated log levels",
        support=("Immediate counts, connected places and periods, and the "
                 "metric reports in each connected component"))
    if ties is not None:
        options["dimension_ties"] = ties
    if provenance is not None:
        options["provenance"] = provenance
    manifest = dict(
        method="capeau_dercon", version="1", evidence_id=evidence,
        lot_rule="constant", native_rule="constant",
        domain=dict(good="crop_production crop within country", market=market,
                    period="t" if period is None else "supplied period within t",
                    unit="kg or L", currency="currency per report", lot="standard units",
                    form="condition at sale" if form is None else "supplied sale form",
                    stage="transaction stage"),
        options=options,
        uncertainty="Classical log standard errors conditional on independent report errors",
        validation="Entire dependency groups held out. Only sale receipts used for checks.",
    )
    report = dict(rows=rows, targets=targets, quantity="Quantity_sold",
                  value="Value_sold", source_id=source)
    return Metrology.from_tables(manifest, prices=prices, conversions=conversions,
                                 reports={SALE_ROLE: report})
