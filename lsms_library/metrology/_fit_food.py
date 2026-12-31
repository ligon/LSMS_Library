"""Map native food reports and optional producer sales to equation (8)."""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256

import numpy as np
import pandas as pd

from .._food_iu import IU_COLUMNS, _Reports, explicit_unit
from ..currency import currency_for
from ..feature import PAIRING_ATTR
from ..transformations import (PURCHASE_GAP_NON_DONOR_CLASSES, _is_currency_denominated,
                               _purchase_gap_donors, _unit_sentinel_mask)
from ._capeau_dercon import estimate
from ._contract import PRICE_KEY, UNIT_KEY, _raw_table, definitions, fields, label, targets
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


def _check_common_grain_pairing(food: pd.DataFrame, rows: pd.DataFrame) -> None:
    """Refuse common-grain Feature sums that collapsed multi-visit reports (GH #2032)."""
    pairing = food.attrs.get(PAIRING_ATTR)
    if not isinstance(pairing, dict) or not pairing:
        return
    present = [str(c) for c in rows.index.get_level_values("country").unique()]
    if "groups_summed" in pairing:
        records = [(present[0], pairing)]
    else:
        from ..catalog import countries
        present_set = set(present)
        has_country_axis = (
            "country" in (food.index.names or []) or "country" in food.columns
        )
        known_countries = set(countries()) | {str(c) for c in pairing}
        if not has_country_axis and not (present_set <= known_countries):
            records = [(str(c), rec) for c, rec in pairing.items()
                       if isinstance(rec, dict)]
        else:
            records = [(str(c), rec) for c, rec in pairing.items()
                       if str(c) in present_set and isinstance(rec, dict)]
    collapsed = [(c, rec) for c, rec in records if (rec.get("groups_summed") or 0) > 0]
    if not collapsed:
        return
    details = ", ".join(
        f"{c} (groups_summed={rec.get('groups_summed', 0)}, "
        f"quantity_with_amount_only={rec.get('quantity_with_amount_only', 0)}, "
        f"pair_with_partial={rec.get('pair_with_partial', 0)})"
        for c, rec in collapsed
    )
    raise ValueError(
        f"Cannot fit unit prices on a common-grain summed food_acquired frame: "
        f"{details}. Pass native Country(name).food_acquired() reports so each "
        f"visit's quantity and payment stay at their reported grain."
    )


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
    _check_common_grain_pairing(food, rows)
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


def _identifiers(keys, name, *, joint=False):
    """Format numeric IDs without merging distinct IDs in the same country."""
    values = keys[name]
    if joint:
        # The two modules can store the same numeric ID as 12 and 12.0.
        # Keep objects throughout so an unrelated fractional ID cannot
        # coerce a large integer to float. Never parse a text label.
        values = pd.Series(
            [int(v) if isinstance(v, (float, np.floating)) and v.is_integer() else v
             for v in values], index=values.index, dtype=object)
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


#: The rules :func:`_dimensions` knows.  ``unique`` is the food entry point's.
DIMENSION_RULES = ("unique", "majority")


def _dimension_keys(joint):
    # Joint HCD shares only explicitly matched packages across the two
    # stages and only within currency (metrology-sales ledger §4).
    return ("country", "good", "form", "currency" if joint else "stage")


def _dimensions(requested, rows, admit, rule="unique", *, joint=False):
    """Choose a dimension only. This never supplies a price or a factor.

    A unit stating a size keeps its own dimension.  A unit stating none takes
    one from the admitted, positive, complete reports in a stated size of its
    (country, good, form, stage) cell -- the votes.  ``rule='unique'`` (the
    default, and the food entry point's): the one dimension the votes state,
    none where they state two.  ``rule='majority'`` (the crop sale fit, GH
    #2210 Q2210-6): the dimension holding strictly more votes, none on an
    exact tie.  A cell with no vote gets none under either rule. Joint
    HCD uses a common cell across stages within each currency.
    """
    if rule not in DIMENSION_RULES:
        raise ValueError(f"rule must be one of {DIMENSION_RULES}")
    dimensions = {u: size[0] for u, size in definitions(requested.u).items()}
    stated = requested.u.map(dimensions).astype("string")
    positive = _numeric(rows.Quantity, "Quantity").gt(0) & _numeric(
        rows.Expenditure, "Expenditure").gt(0)
    keys = [requested[k] for k in _dimension_keys(joint)]
    complete = requested.notna().all(axis=1)
    votes = stated.where(admit & positive & complete)
    if rule == "unique":
        controls = votes.groupby(keys, observed=True)
        chosen = controls.transform("first").where(controls.transform("nunique").eq(1))
        return stated.fillna(chosen)
    cell = pd.Series(votes.groupby(keys, observed=True).ngroup(), index=votes.index)
    cell = pd.to_numeric(cell, errors="coerce").astype("float64")
    cell = cell.where(cell.ge(0))
    voted = votes.notna() & cell.notna()
    if not voted.any():
        return stated
    counts = pd.crosstab(cell[voted], votes[voted].astype(object))
    top = counts.max(axis=1)
    alone = counts.eq(top, axis=0).sum(axis=1).eq(1)
    lead = counts.idxmax(axis=1).where(alone)
    chosen = cell.map(lead).astype("string")
    return stated.fillna(chosen)


def _implausible_quantity(rows):
    """Site Q's verdict on each report's ``Quantity``, by tail, within its country.

    The predicate the #2147 purchase-gap rung calls (ruling R11,
    ``quantity_audit.implausible_quantities``, ``food_acquired``), in both
    tails, on every report passed, whatever its source ``s``, as that rung and
    the read-time audit judge a country's frame.  Its cells (``t``, ``u``,
    ``j``) have no country axis, so a stacked frame is judged one country at a
    time.  Held-out reports enter the reference like any other.
    """
    from ..quantity_audit import implausible_quantities
    from ..transformations import PURCHASE_GAP_WITHHELD
    flags = {tail: np.zeros(len(rows), dtype=bool) for tail in PURCHASE_GAP_WITHHELD}
    country = rows.index.get_level_values("country")
    for c in pd.unique(country):
        pos = np.flatnonzero(country == c)
        frame = rows if len(pos) == len(rows) else rows.iloc[pos]
        for tail, flag in flags.items():
            flag[pos] = implausible_quantities(frame, "Quantity", table="food_acquired",
                                               tail=tail)
    return flags


def _provenance(rows, purchased, held, candidate, eligible, validate):
    """GH #2016: the #2147 purchase-gap donor rule, applied to the fit's evidence.

    A purchase is not the household's own price evidence when either half of
    that rule says so: its ``Derivation`` carries a key of a class in
    ``transformations.PURCHASE_GAP_NON_DONOR_CLASSES`` (an amount estimated
    from other households, a suspect lot, a withheld value), or Site Q flags
    its ``Quantity`` in either tail (ruling R11; ``_implausible_quantity``).
    The registry and its matching are ``transformations._purchase_gap_donors``
    and the verdict is ``quantity_audit.implausible_quantities``, both called,
    not copied.  By default such a purchase neither trains the fit nor
    receives a validation ratio; it stays in the attached reports.  The two
    sides are governed separately (ruling 2026-12-21): a supplied ``eligible``
    mask replaces the rule for TRAINING only, and ``validate`` (the
    ``validate_non_donors`` argument) admits these purchases as VALIDATION
    targets.

    Returns the per-row masks the rule removes from training and from
    validation (all False on the side the caller governs) and the manifest
    record, or ``None`` when the frame holds no such purchase, so a fit
    without one keeps the manifest, and the fit ID, it had before the rule.
    Each count of rows comes with ``<name>_by_key`` (the ``Derivation`` keys,
    a multi-key row once under each) and ``<name>_by_quantity_tail`` (Site
    Q's ``high`` and ``low``); a row flagged by both halves is counted once in
    the total and once in each breakdown.  ``purchases``: every such purchase.
    Training: ``excluded_from_eligible`` (removed from the set handed to the
    estimator, which would still have dropped any without a positive amount,
    quantity and complete key, so compare ``observations`` for the effect on
    the fit), or under a supplied ``eligible`` the ``admitted_by_eligible``.
    Validation: ``excluded_from_validation`` (held out, kept from the
    checks), or under ``validate`` the ``validation_targets``.
    """
    by_class = purchased & ~_purchase_gap_donors(rows, purchased)[0]
    tails = {tail: purchased & flag for tail, flag in _implausible_quantity(rows).items()}
    nondonor = by_class | np.logical_or.reduce(list(tails.values()))
    none = np.zeros(len(rows), dtype=bool)
    if not nondonor.any():
        return none, none, None

    def counts(name, mask):
        return {name: int((mask & nondonor).sum()),
                f"{name}_by_key": _purchase_gap_donors(rows, mask)[1]["donors_excluded"],
                f"{name}_by_quantity_tail": {t: int((mask & f).sum()) for t, f in tails.items()}}

    validation = held & purchased
    record = dict(rule="GH 2147 purchase-gap donor rule",
                  classes=sorted(PURCHASE_GAP_NON_DONOR_CLASSES),
                  quantity_screen=("quantity_audit.implausible_quantities, food_acquired "
                                   "Quantity, tails high and low, within each country"),
                  applied_to_training=eligible is None, applied_to_validation=not validate,
                  **counts("purchases", purchased))
    if eligible is None:
        record.update(counts("excluded_from_eligible", candidate))
    else:   # the caller's mask governs; say how many of these purchases it admits
        record.update(counts("admitted_by_eligible", candidate & eligible))
    if validate:
        record.update(counts("validation_targets", validation))
    else:
        record.update(counts("excluded_from_validation", validation))
    return (nondonor if eligible is None else none,
            none if validate else nondonor, record)


def _locations(keys, market, hierarchy, *, joint=False):
    """Validate the nesting once, before splitting by good or period."""
    if (not isinstance(hierarchy, (tuple, list)) or not all(label(h) for h in hierarchy)
            or len(set(hierarchy)) != len(hierarchy)
            or set(hierarchy).intersection({"country", market, "t", "i", "j", "u", "s"})
            or (market == "country" and hierarchy)):
        raise ValueError("Supply distinct intermediate levels between country and market")
    levels = ["country", *hierarchy]
    if market != "country":
        levels.append(market)
    names = keys[["country"]].copy()
    for level in levels[1:]:
        if level not in keys:
            raise ValueError(f"Missing hierarchy level {level!r} in the reports")
        names[level] = _identifiers(keys, level, joint=joint)
        if not all(label(v) for v in names[level].unique()):
            raise ValueError(f"Supply complete labels for hierarchy level {level!r}")
    distinct = names.drop_duplicates()
    if distinct.duplicated(["country", market]).any():
        raise ValueError("Each market needs one stable geographic path within its country")
    paths = {(row[0], row[-1]): row[1:] for row in distinct.itertuples(index=False, name=None)}
    return levels, paths, names


def _target_paths(frame, hierarchy, paths, *, joint, default_period):
    """Extend the lookup paths without adding training children (ledger §§3–4)."""
    if set(PRICE_KEY).intersection(hierarchy):
        raise ValueError("Use distinct price key and hierarchy names for price_targets")
    fields(frame, [*PRICE_KEY, *hierarchy])
    targets(frame[PRICE_KEY], PRICE_KEY, catalog=True)
    if not _numeric(frame.lot, "lot").eq(1.).all():
        raise ValueError("Use lot=1 for price_targets")
    if joint and not frame.stage.isin(["retail", "producer"]).all():
        raise ValueError("Use retail or producer price_targets with sales")
    # Compare observed labels even when categorical columns have different levels.
    if default_period and not np.array_equal(frame.t.to_numpy(), frame.period.to_numpy()):
        raise ValueError("Use period=t for price_targets with default periods")
    places = frame[["country", *hierarchy, "market"]].drop_duplicates()
    for country, *path in places.itertuples(index=False, name=None):
        if not all(label(v) for v in path):
            raise ValueError("Supply complete hierarchy labels in price_targets")
        if paths.setdefault((country, path[-1]), tuple(path)) != tuple(path):
            raise ValueError("Each market needs one stable geographic path within its country")


def _validation_sizes(totals, food, records):
    """Log of measured standard quantity per native unit, for scoring only."""
    if not isinstance(totals, pd.Series):
        raise TypeError("Supply validation_quantities as an aligned Series")
    values = pd.Series(_aligned(totals, food.index, "validation_quantities"))
    measured = _numeric(values, "validation_quantities")
    if (measured <= 0).any() or np.isinf(measured).any():
        raise ValueError("Use positive finite validation_quantities or missing values")
    native = _numeric(records.Quantity, "Quantity")
    measured = measured.reindex(records.index).mask(records.u.isin(definitions(records.u)))
    return np.log(measured) - np.log(native.where(native > 0))


@dataclass
class _Source:
    """A role's native reports, normalized targets and admission flags."""
    rows: pd.DataFrame
    requested: pd.DataFrame
    controls: pd.DataFrame
    quantity: str
    value: str
    geography: pd.DataFrame | None = None

    def report(self, records, groups, held, admitted, unchecked):
        # Undo positional stacking, including the exact original grain.
        targets = records[UNIT_KEY[2:]].set_axis(self.rows.index)
        evaluation = pd.Series("unknown", index=self.rows.index)
        evaluation.loc[admitted.to_numpy()] = "in_fit"
        validation = held.to_numpy() & self.controls.transaction.to_numpy() & ~unchecked
        evaluation.loc[validation] = "held_out"
        targets = targets.assign(lot=1, group=groups.array, evaluation=evaluation)
        raw = pd.concat([self.rows.index.to_frame(index=False),
                         self.rows.reset_index(drop=True)], axis=1)
        return dict(rows=self.rows, targets=targets, quantity=self.quantity, value=self.value,
                    source_id=sha256(_canonical(_raw_table(raw))).hexdigest())


def _controls(index, rows, transacting, usable, eligible, holdout, groups):
    controls = pd.DataFrame(index=rows.index)
    controls["transaction"] = transacting
    controls["candidate"] = controls.transaction & usable
    if eligible is not None:
        controls["eligible"] = _aligned(eligible, index, "eligible", boolean=True)
    controls["held"] = (False if holdout is None else
                        _aligned(holdout, index, "holdout", boolean=True))
    if groups is not None:
        controls["group"] = _aligned(groups, index, "groups")
        if not all(label(v) for v in controls.group):
            raise ValueError("Provide a nonmissing string dependency group per report")
    return controls


def _acquisitions(food, rows, currency, *, period, form, stage, eligible, holdout, groups):
    keys = rows.index.to_frame()
    requested = keys[["country", "t"]].copy()
    requested["period"] = keys.t if period is None else _aligned(period, food.index, "period")
    requested["good"] = keys.j
    for name, value in [("form", form), ("stage", stage)]:
        requested[name] = _aligned(value, food.index, name)
    requested["currency"] = currency
    reported = _Reports(rows)
    requested["u"] = _native_units(rows).mask(reported.ambiguous)
    usable = reported.valid & ~reported.blocked & ~reported.conflict
    controls = _controls(food.index, rows, keys.s.eq("purchased"), usable,
                         eligible, holdout, groups)
    return _Source(rows, requested, controls, "Quantity", "Expenditure")


def _mapped_units(work, reported, mapped):
    """Crosswalk the unit of sale without giving a package a new physical size."""
    if not all(label(u) for u in mapped.dropna().unique()):
        raise ValueError("Supply sale unit labels or missing values")
    frame = pd.DataFrame({"u": mapped.astype("string").fillna("Unknown").array,
                          "Quantity": 1.}).set_index("u")
    original = _native_units(work).mask(reported.ambiguous).reset_index(drop=True)
    target = _native_units(frame).mask(_Reports(frame).ambiguous).reset_index(drop=True)
    for a, b in pd.DataFrame(dict(raw=original, mapped=target)).dropna().drop_duplicates().values:
        if explicit_unit(a) != explicit_unit(b):
            raise ValueError("A sale mapping cannot change a stated unit or invent a size")
    return target.where(original.notna()).array


def _harvest_holdouts(sales, mapping, country):
    """Keep flagged household keys raw until they can be checked against buyers."""
    from . import _fit_sales as crop

    groups = crop._groups(sales, country, mapping.group) if "group" in mapping else None
    if "holdout" not in mapping:
        return None
    mask = _aligned(mapping.holdout, sales.index, "holdout", boolean=True)
    if groups is not None:
        return pd.DataFrame({"group": groups[mask]})
    # Missing household keys cannot identify a group. Remove them before
    # to_frame can promote large integer identifiers to floating point.
    idx = sales.index
    known = idx.codes[idx.names.index("i")] >= 0
    keys = idx[mask & known].to_frame(index=False)
    if "country" not in keys:
        keys["country"] = country
    return keys[["country", "i"]].dropna().astype(object)


def _sales(sales, mapping, *, country, currency, period, unit, custom_groups):
    """Use the same sale role as CD, with a deliberate match to purchase units."""
    from . import _fit_sales as crop

    if not isinstance(sales, pd.DataFrame):
        raise ValueError("Supply native crop_production sales")
    required = {"good", "form", "u"}
    if isinstance(period, pd.Series):
        required.add("period")
    if isinstance(unit, pd.Series):
        required.add("unit")
    if custom_groups:
        required.add("group")
    allowed = required | {"period", "eligible", "holdout"}
    if (not isinstance(mapping, pd.DataFrame) or not mapping.index.identical(sales.index)
            or not mapping.columns.is_unique or not required <= set(mapping) <= allowed):
        raise ValueError(f"Align sale_targets to the exact sale index with {sorted(required)} "
                         f"and optional fields {sorted(allowed - required)}")
    if isinstance(currency, pd.Series):
        if "currency" not in sales.index.names and "currency" not in sales:
            raise ValueError("Provide the sale currency when food uses a currency Series")
        currency = None
    # The food API also permits a currency column or index level. Remove
    # it before passing an aligned Series to the stand-alone sale adapter.
    data = sales
    if "currency" in sales.index.names or "currency" in sales:
        if currency is not None:
            raise ValueError("The currency is already specified in the reports")
        if "currency" in sales.index.names:
            data = sales.reset_index(level="currency")
        if not data.columns.is_unique:
            raise ValueError("Supply one currency per sale")
        currency = data.currency
        data = data.drop(columns="currency")
    rows, money, pos, _, country, incomplete, supported = crop._sale_rows(data, country, currency)
    # As in crop CD, a flag on a harvest record also holds the household
    # out. Its purchases and sales may be on entirely different rows.
    flagged = _harvest_holdouts(sales, mapping, country)
    if "eligible" in mapping:
        _aligned(mapping.eligible, sales.index, "eligible", boolean=True)
    mapping = mapping.iloc[pos]
    work, without_unit, u_source = crop._sale_units(rows, crop._harvest_units(data, rows, pos))
    reported = _Reports(work)
    requested = rows.index.to_frame()[["country", "t"]].copy()
    requested["period"] = (mapping.period.array if "period" in mapping else
                           requested.t if period is None else period)
    requested["good"] = mapping.good.array
    requested["form"] = mapping.form.array
    requested["stage"] = "producer"
    requested["currency"] = money
    # A package has no target without an item and form match. Keep the
    # original sale unit and its provenance on the report in either case.
    matched = mapping.good.notna() & mapping.form.notna()
    requested["u"] = _mapped_units(work, reported, mapping.u.where(matched))
    if isinstance(unit, pd.Series):
        requested["unit"] = mapping.unit.array
    usable = reported.valid & ~reported.blocked & ~reported.conflict
    controls = _controls(mapping.index, rows, True, usable, mapping.get("eligible"),
                         None, mapping.get("group"))
    controls["supported"] = supported
    info = dict(sales=len(rows), incomplete_keys=incomplete, without_unit=int(without_unit.sum()),
                unit_source=crop._unit_source_counts(u_source, without_unit))
    src = _Source(rows.assign(u_source=u_source), requested, controls,
                  "Quantity_sold", "Value_sold", data.iloc[pos])
    return src, flagged, info


def _stack(sources, market, hierarchy, flagged):
    """Stack only the needed fields. Never align purchases to sales by row ID."""
    ids, amounts = [], []
    for src in sources.values():
        keys = src.rows.index.to_frame(index=False)
        if not isinstance(market, str) or market not in keys:
            raise ValueError("market must name a report index level (e.g. 'v', 'm' or 'country')")
        # Concatenating an integer survey ID with a floating point ID
        # can silently round the former. Keep source identifiers intact.
        cols = ["country", "i", market]
        geography = src.rows if src.geography is None else src.geography
        if isinstance(hierarchy, (list, tuple)):
            for level in hierarchy:
                if label(level) and level not in keys and level in geography:
                    keys[level] = geography[level].array
                if label(level) and level in keys:
                    cols.append(level)
        used = keys[list(dict.fromkeys(cols))]
        ids.append(used.astype(object) if len(sources) > 1 else used)
        amounts.append(pd.DataFrame(dict(Quantity=src.rows[src.quantity].array,
                                         Expenditure=src.rows[src.value].array)))
    keys = pd.concat(ids, ignore_index=True)
    requested = pd.concat([src.requested for src in sources.values()], ignore_index=True)
    requested["market"] = _identifiers(keys, market, joint=len(sources) > 1)
    group, held = _dependency_groups(sources, keys, flagged)
    return keys, requested, pd.concat(amounts, ignore_index=True), group, held


def _dependency_groups(sources, keys, flagged):
    """Identify groups once across all reports and any flagged harvests."""
    if "group" in sources["food_acquired", "acquisition"].controls:
        ids = pd.concat([src.controls[["group"]] for src in sources.values()], ignore_index=True)
    else:
        ids = keys[["country", "i"]]
    # Include unsold harvests in the ID collision check only when flagged.
    if flagged is not None and not flagged.empty:
        ids = pd.concat([ids, flagged], ignore_index=True)
    if "group" in ids:
        group = ids.group
    else:
        homes = _identifiers(ids, "i", joint=len(sources) > 1)
        group = ids.country.str.len().astype("string") + ":" + ids.country + homes
    excluded = set(group.iloc[len(keys):])
    group = group.iloc[:len(keys)]
    flags = pd.concat([src.controls.held for src in sources.values()], ignore_index=True)
    return group, group.isin(excluded.union(group[flags]))


def _admission(src, held, *, sale, validate_non_donors):
    """Apply the role's donor rule only after cross-role group exclusion."""
    c = src.controls
    candidate = c.candidate.to_numpy(dtype=bool, na_value=False) & ~held
    supplied = c.eligible.to_numpy(dtype=bool) if "eligible" in c else None
    if sale:
        from ._fit_sales import _provenance as sale_provenance
        untrained, unchecked, provenance = sale_provenance(
            src.rows, held, candidate, supplied, validate_non_donors,
            supported=c.supported.to_numpy(dtype=bool))
    else:
        purchased = c.transaction.to_numpy(dtype=bool, na_value=False)
        untrained, unchecked, provenance = _provenance(
            src.rows, purchased, held, candidate, supplied, validate_non_donors)
    admit = candidate & ~untrained
    if supplied is not None:
        admit &= supplied
    return admit, unchecked, provenance


@dataclass(frozen=True)
class _ForLadder:
    """The built-in ladder needs conversions only for the attached reports."""
    reports: pd.DataFrame


def fit_food(food, *, unit, country, currency, market, period, form, stage,
             scopes, eligible, holdout, groups, validate_non_donors=False,
             hierarchy=(), pooling=None,
             sales=None, sale_targets=None, sale_gap=None, price_targets=None,
             validation_quantities=None):
    """Prepare the records, feed the solver, and save the actual admission decisions."""
    from . import Metrology

    report_units_only = isinstance(food, _ForLadder)
    if report_units_only:
        food = food.reports
    rows, money = _report_index(food, country, currency)
    if market is None:
        market = "m" if "m" in rows.index.names else "v"
    buyers = _acquisitions(
        food, rows, money, period=period, form=form, stage=stage, eligible=eligible,
        holdout=holdout, groups=groups)
    if isinstance(unit, pd.Series):
        buyers.requested["unit"] = _aligned(unit, food.index, "unit")
    sources = {("food_acquired", "acquisition"): buyers}
    if not isinstance(validate_non_donors, bool):
        raise TypeError("validate_non_donors must be True or False")
    flagged = None
    joint = sales is not None
    if joint:
        if not isinstance(stage, str) or stage != "retail":
            raise ValueError("Use the retail food stage with producer sales")
        seller, flagged, sale_info = _sales(
            sales, sale_targets, country=country, currency=currency, period=period, unit=unit,
            custom_groups=groups is not None)
        sources["crop_production", "sale"] = seller
        if sale_gap is None:
            sale_gap = "separate"
    elif sale_targets is not None or sale_gap is not None:
        raise ValueError("Supply sales with sale_targets and sale_gap")

    keys, requested, amounts, group, held = _stack(sources, market, hierarchy, flagged)
    admit, unchecked, provenance = _admission(
        buyers, held.iloc[:len(rows)].to_numpy(), sale=False,
        validate_non_donors=validate_non_donors)
    if joint:
        sale_admit, sale_unchecked, sale_provenance = _admission(
            seller, held.iloc[len(rows):].to_numpy(), sale=True,
            validate_non_donors=validate_non_donors)
        if sale_provenance is not None:
            sale_info["provenance"] = sale_provenance
        admit = np.concatenate([admit, sale_admit])
        unchecked = np.concatenate([unchecked, sale_unchecked])
    if unit is None:
        requested["unit"] = _dimensions(requested, amounts, admit, joint=joint)
    elif not isinstance(unit, pd.Series):
        requested["unit"] = _aligned(unit, food.index, "unit")
    records = requested[UNIT_KEY].assign(Quantity=amounts.Quantity,
                                         Expenditure=amounts.Expenditure, eligible=admit)
    model = None
    evidence_rows = records
    if pooling is not None:
        from ._hierarchical import Hierarchy
        levels, paths, names = _locations(keys, market, hierarchy, joint=joint)
        if price_targets is not None:
            if pooling.get("price_penalties") is None:
                raise ValueError("Supply price_penalties with price_targets")
            default_period = period is None and (not joint or "period" not in sale_targets)
            _target_paths(price_targets, hierarchy, paths, joint=joint,
                          default_period=default_period)
        sizes = None
        if validation_quantities is not None:
            sizes = _validation_sizes(validation_quantities, food, records).mask(unchecked)
        model = Hierarchy(levels, paths, group.to_numpy(), unchecked=unchecked,
                          dimension_keys=_dimension_keys(joint) if unit is None else None,
                          sale_gap=sale_gap, **pooling,
                          sizes=None if sizes is None else sizes.to_numpy())
        evidence_rows = pd.concat([records, names.add_prefix("geo_"), group.rename("group")],
                                  axis=1)
        if sizes is not None:
            evidence_rows["validation_log_size"] = sizes
    prices, conversions, admitted = estimate(
        records, scopes=scopes, hierarchy=model, price_targets=price_targets,
        report_units_only=report_units_only)
    evidence_mask = admitted
    if model is not None and model.tuning_only:
        evidence_mask = admitted.copy()
        evidence_mask.iloc[list(model.tuning_only)] = True
        model.options["tuning_only"] = len(model.tuning_only)
    evidence = sha256(_canonical(_raw_table(evidence_rows[evidence_mask]))).hexdigest()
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
                              "metric reports in each connected component")),
        uncertainty="Classical log standard errors conditional on independent report errors",
        validation="Entire dependency groups held out. Only purchase bills used for checks.",
    )
    if provenance is not None:
        manifest["options"]["provenance"] = provenance
    if model is not None:
        manifest.update(
            method="hierarchical_capeau_dercon",
            uncertainty="Fitted log standard errors unavailable for penalized estimates",
            validation=("Hold out whole dependency groups before grouped cross-validation "
                        f"on the remaining purchases ({pooling['criterion']})"))
        options = manifest["options"]
        del options["scopes"]
        options.update(model.options, solver="Weighted FWL and constrained ridge",
                       support=("Local price and pair counts, block-wide unit counts, "
                                "component extents and metric anchor counts"))
        if joint:
            if "period" in sale_targets:
                manifest["domain"]["period"] = "supplied period within t"
            options.update(sale_reports=sale_info,
                           dimensions="joint dimension" if unit is None else "supplied",
                           support="Stage-specific counts, shared package counts, component "
                                   "anchors and mixed cells supporting the producer gap")
            manifest["validation"] = (
                "Hold out dependency groups across purchases and sales before tuning on "
                f"the remaining purchases ({pooling['criterion']})")
        if "price_penalties" in options:
            options.update(solver="Constrained ridge with explicit period price intercepts",
                           support="Local stage counts, block unit counts, component metric "
                                   "anchors and training extents. Unseen increments are zero.")
            manifest["validation"] += (
                ". Select units with free prices. For each price fold, select units again "
                f"using only its training groups. Price criterion is {options['price_criterion']}.")
    reports = {}
    start = 0
    for key, src in sources.items():
        stop = start + len(src.rows)
        part = slice(start, stop)
        reports[key] = src.report(records.iloc[part], group.iloc[part],
                                  held.iloc[part], admitted.iloc[part], unchecked[part])
        start = stop
    return Metrology.from_tables(manifest, prices=prices, conversions=conversions,
                                 reports=reports)
