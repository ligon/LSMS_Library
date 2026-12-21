"""Map an explicitly selected set of native food reports to equation (8)."""
from __future__ import annotations

from hashlib import sha256

import numpy as np
import pandas as pd

from .._food_iu import IU_COLUMNS, _Reports, explicit_unit
from ..currency import currency_for
from ..transformations import (PURCHASE_GAP_NON_DONOR_CLASSES, _is_currency_denominated,
                               _purchase_gap_donors, _unit_sentinel_mask)
from ._capeau_dercon import estimate
from ._contract import UNIT_KEY, _raw_table, definitions, label
from ._frames import EXACT, _canonical, _numeric


def _aligned(value, index, name, *, boolean=False):
    """A caller-supplied series refers to the original reports, in their exact order."""
    if isinstance(value, pd.Series):
        if not value.index.identical(index):
            raise ValueError(f"{name} must have the exact food index and order")
        if boolean and (not pd.api.types.is_bool_dtype(value) or value.isna().any()):
            raise ValueError(f"{name} must contain nonmissing booleans")
        return value.to_numpy(dtype=bool) if boolean else value.array
    if boolean or not label(value):
        raise TypeError(f"Supply {name} as an aligned Series" + ("" if boolean else " or label"))
    return value


def _report_index(food, country, currency):
    if (not isinstance(food, pd.DataFrame) or food.empty
            or not isinstance(food.index, pd.MultiIndex)
            or not {"t", "i", "j", "u", "s"}.issubset(food.index.names)
            or not {"Quantity", "Expenditure"}.issubset(food)
            or not food.columns.is_unique or set(IU_COLUMNS).intersection(food)
            or len(set(food.index.names)) != food.index.nlevels
            or not all(label(n) for n in food.index.names)
            or set(food.index.names).intersection(food.columns)):
        raise ValueError("Supply native food_acquired with Quantity, Expenditure and t, i, j, u, s")
    if not food.index.is_unique:
        raise ValueError("Provide unique native keys, including visits or observation IDs")
    rows = food.copy()
    if "country" not in rows.index.names:
        country = country if country is not None else food.attrs.get("country")
        if not label(country):
            raise ValueError("Specify country for a single-country food table")
        rows = pd.concat({country: rows}, names=["country"])
    elif country is not None:
        raise ValueError("The country is already specified in the index")
    names = ["country", "t"] + [n for n in rows.index.names if n not in ("country", "t")]
    rows = rows.reorder_levels(names)
    if not all(label(c) for c in rows.index.get_level_values("country").unique()):
        raise ValueError("Use a country label for each report")
    if "Quantity_kg" in rows:
        _numeric(rows.Quantity_kg, "Quantity_kg")
    if "currency" in names or "currency" in rows:
        if currency is not None:
            raise ValueError("The currency is already specified in the reports")
        if "currency" in names:
            rows = rows.reset_index(level="currency")
        currency = rows.pop("currency").array
    elif currency is None:
        cells = rows.index.to_frame(index=False)[["country", "t"]]
        codes, pairs = pd.factorize(pd.MultiIndex.from_frame(cells))
        currency = pd.array([currency_for(c, t) for c, t in pairs], dtype="string").take(codes)
    else:
        currency = _aligned(currency, food.index, "currency")
    if not rows.index.is_unique or any((c < 0).any() for c in rows.index.codes):
        raise ValueError("Supply complete, unique report keys independent of the currency label")
    return rows, currency


def _identifiers(keys, name):
    """Format numeric IDs without merging distinct IDs in the same country."""
    values = keys[name]
    if pd.api.types.is_object_dtype(values.dtype):
        distinct = pd.DataFrame({"country": keys.country, "raw": values}).drop_duplicates()
        distinct["text"] = distinct.raw.astype("string")
        if distinct.duplicated(["country", "text"]).any():
            raise ValueError(f"Distinct {name} IDs would become the same string")
    return values.astype("string")


def _native_units(rows):
    """Keep stated package sizes. Normalize aliases of the same magnitude."""
    units = rows.index.get_level_values("u")
    codes = {value: key for key, value in EXACT.items()}
    mapping = {}
    for u in units.unique():
        if not isinstance(u, str):
            raise ValueError("Use string labels for the native unit u")
        size = explicit_unit(u)
        mapping[u] = codes.get(size, u)
    normalized = pd.Series(units.map(mapping), index=rows.index, dtype="string")
    return normalized.mask(_unit_sentinel_mask(rows) |
                           _is_currency_denominated(units.astype("string").str.strip()))


def _dimensions(requested, rows, admit):
    """Choose a dimension only. This never supplies a price or a factor."""
    dimensions = {u: size[0] for u, size in definitions(requested.u).items()}
    stated = requested.u.map(dimensions).astype("string")
    positive = _numeric(rows.Quantity, "Quantity").gt(0) & _numeric(
        rows.Expenditure, "Expenditure").gt(0)
    keys = [requested[k] for k in ("country", "good", "form", "stage")]
    complete = requested.notna().all(axis=1)
    controls = stated.where(admit & positive & complete).groupby(keys, observed=True)
    unique = controls.transform("first").where(controls.transform("nunique").eq(1))
    return stated.fillna(unique)


def _provenance(rows, purchased, held, candidate, eligible):
    """GH #2016: the #2147 donor rule, applied to the fit's evidence.

    A purchase whose ``Derivation`` carries a key of a class in
    ``transformations.PURCHASE_GAP_NON_DONOR_CLASSES`` (an amount estimated
    from other households, a suspect lot, a withheld value) is not the
    household's own price evidence.  By default it neither trains the fit nor
    receives a validation ratio; it stays in the attached reports.  The
    registry and its matching are ``transformations._purchase_gap_donors``,
    reused, not copied.  A supplied ``eligible`` mask replaces this default for
    training and validation alike; the rows it admits that the rule would
    have excluded are counted.

    Returns the per-row mask the rule removes (all False when ``eligible`` is
    supplied) and the manifest record, or ``None`` when the frame holds no
    such purchase, so a fit without one keeps the manifest, and the fit ID, it
    had before the rule.  The record counts rows, by key: every such purchase;
    those the rule removes from the eligible set handed to the estimator
    (``excluded_from_eligible``; the estimator would still have dropped any
    without a positive amount, quantity and complete key, so compare
    ``observations`` for the effect on the fit); and the held-out ones it
    keeps from validation (``excluded_from_validation``).  Under a supplied
    ``eligible``: ``admitted_by_eligible`` and ``validation_targets``.
    """
    nondonor = purchased & ~_purchase_gap_donors(rows, purchased)[0]
    if not nondonor.any():
        return np.zeros(len(rows), dtype=bool), None

    def by_key(mask):
        return _purchase_gap_donors(rows, mask)[1]["donors_excluded"]

    validation = held & purchased
    record = dict(rule="GH 2147 purchase-gap donor rule",
                  classes=sorted(PURCHASE_GAP_NON_DONOR_CLASSES),
                  applied=eligible is None,
                  purchases=int(nondonor.sum()), purchases_by_key=by_key(purchased))
    if eligible is None:
        record.update(excluded_from_eligible=int((candidate & nondonor).sum()),
                      excluded_from_eligible_by_key=by_key(candidate),
                      excluded_from_validation=int((validation & nondonor).sum()),
                      excluded_from_validation_by_key=by_key(validation))
        return nondonor, record
    # The caller's mask governs; say how many of these purchases it admits.
    admitted = candidate & eligible
    record.update(admitted_by_eligible=int((admitted & nondonor).sum()),
                  admitted_by_eligible_by_key=by_key(admitted),
                  validation_targets=int((validation & nondonor).sum()))
    return np.zeros(len(rows), dtype=bool), record


def fit_food(food, *, unit, country, currency, market, period, form, stage,
             scopes, eligible, holdout, groups):
    """Prepare the records, feed the solver, and save the actual admission decisions."""
    from . import Metrology

    rows, currency = _report_index(food, country, currency)
    keys = rows.index.to_frame()
    if market is None:
        market = "m" if "m" in keys else "v"
    if not isinstance(market, str) or market not in keys:
        raise ValueError("market must name a report index level (e.g. 'v', 'm' or 'country')")
    requested = keys[["country", "t"]].copy()
    requested["period"] = keys.t if period is None else _aligned(period, food.index, "period")
    requested["market"] = _identifiers(keys, market)
    requested["good"] = keys.j
    for name, value in [("form", form), ("stage", stage)]:
        requested[name] = _aligned(value, food.index, name)
    requested["currency"] = currency
    reported = _Reports(rows)
    requested["u"] = _native_units(rows).mask(reported.ambiguous)

    # Only nonmissing purchases can train or check a purchase price. A flag
    # holds out every occurrence of that household, across waves and goods.
    if groups is None:
        ids = _identifiers(keys, "i")
        group = keys.country.str.len().astype("string") + ":" + keys.country + ids
    else:
        group = pd.Series(_aligned(groups, food.index, "groups"), index=rows.index)
        if group.isna().any() or not all(label(v) for v in group):
            raise ValueError("Provide a nonmissing string dependency group per report")
    held = pd.Series(False, index=rows.index)
    if holdout is not None:
        mask = _aligned(holdout, food.index, "holdout", boolean=True)
        held = group.isin(group[mask])
    purchased = keys.s.eq("purchased")
    admit = purchased & ~held & reported.valid & ~reported.blocked & ~reported.conflict
    supplied = None if eligible is None else _aligned(eligible, food.index, "eligible",
                                                      boolean=True)
    # GH #2016: by default an amount estimated from other households (the
    # #2147 donor rule) neither trains the fit nor is checked against it.
    excluded, provenance = _provenance(
        rows, *(x.to_numpy(dtype=bool, na_value=False) for x in (purchased, held, admit)),
        supplied)
    admit &= ~excluded
    if supplied is not None:
        admit &= supplied
    requested["unit"] = (_dimensions(requested, rows, admit) if unit is None
                         else _aligned(unit, food.index, "unit"))
    records = requested[UNIT_KEY].assign(Quantity=rows.Quantity, Expenditure=rows.Expenditure,
                                         eligible=admit)
    prices, conversions, admitted = estimate(records, scopes=scopes)
    evaluation = pd.Series("unknown", index=rows.index)
    evaluation.loc[admitted] = "in_fit"
    evaluation.loc[held & purchased & ~excluded] = "held_out"
    targets = requested.drop(columns=["country", "t"]).assign(
        lot=1, group=group, evaluation=evaluation)

    # Preserve the source content separately from the choice of training rows.
    raw = pd.concat([rows.index.to_frame(index=False), rows.reset_index(drop=True)], axis=1)
    source = sha256(_canonical(_raw_table(raw))).hexdigest()
    evidence = sha256(_canonical(_raw_table(records[admitted]))).hexdigest()
    manifest = dict(
        method="capeau_dercon", version="1", evidence_id=evidence,
        lot_rule="constant", native_rule="constant",
        domain=dict(good="food_acquired j within country", market=market,
                    period="t" if period is None else "supplied period within t",
                    unit="kg or L", currency="currency per report", lot="standard units",
                    form="reported food form", stage="transaction stage"),
        options=dict(scopes=dict(scopes or {}), observations=int(admitted.sum()),
                     dimensions="unique purchase dimension" if unit is None else "supplied",
                     solver="Equation (8), least squares, exponentiated log levels",
                     support=("Immediate counts, connected places and periods, and the "
                              "metric reports in each connected component"),
                     **({} if provenance is None else {"provenance": provenance})),
        uncertainty="Classical log standard errors conditional on independent report errors",
        validation="Entire dependency groups held out. Only purchase bills used for checks.",
    )
    report = dict(rows=rows, targets=targets, quantity="Quantity",
                  value="Expenditure", source_id=source)
    return Metrology.from_tables(manifest, prices=prices, conversions=conversions,
                                 reports={("food_acquired", "acquisition"): report})
