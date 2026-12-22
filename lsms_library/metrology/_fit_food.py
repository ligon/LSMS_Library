"""Map an explicitly selected set of native food reports to equation (8)."""
from __future__ import annotations

from hashlib import sha256

import pandas as pd

from .._food_iu import IU_COLUMNS, _Reports, explicit_unit
from ..currency import currency_for
from ..transformations import _is_currency_denominated, _unit_sentinel_mask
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


def _locations(rows, keys, market, hierarchy):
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
        if level in keys:
            source = keys
        elif level in rows:
            source = pd.concat([keys.country, rows[level]], axis=1)
        else:
            raise ValueError(f"Missing hierarchy level {level!r} in the reports")
        names[level] = _identifiers(source, level)
        if not all(label(v) for v in names[level].unique()):
            raise ValueError(f"Supply complete labels for hierarchy level {level!r}")
    distinct = names.drop_duplicates()
    if distinct.duplicated(["country", market]).any():
        raise ValueError("Each market needs one stable geographic path within its country")
    paths = {(row[0], row[-1]): row[1:] for row in distinct.itertuples(index=False, name=None)}
    return levels, paths, names


def fit_food(food, *, unit, country, currency, market, period, form, stage,
             scopes, eligible, holdout, groups, hierarchy=(), pooling=None):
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
    if eligible is not None:
        admit &= _aligned(eligible, food.index, "eligible", boolean=True)
    requested["unit"] = (_dimensions(requested, rows, admit) if unit is None
                         else _aligned(unit, food.index, "unit"))
    records = requested[UNIT_KEY].assign(Quantity=rows.Quantity, Expenditure=rows.Expenditure,
                                         eligible=admit)
    # Both suppliers use exactly the same reports, offsets, anchor counts
    # and held-out groups (metrology-hierarchy ledger §§2–4).
    model = None
    evidence_rows = records
    if pooling is not None:
        from ._hierarchical import Hierarchy
        levels, paths, names = _locations(rows, keys, market, hierarchy)
        model = Hierarchy(levels, paths, group.to_numpy(), **pooling)
        evidence_rows = pd.concat([records, names.add_prefix("geo_"), group.rename("group")],
                                  axis=1)
    prices, conversions, admitted = estimate(records, scopes=scopes, hierarchy=model)
    evaluation = pd.Series("unknown", index=rows.index)
    evaluation.loc[admitted] = "in_fit"
    evaluation.loc[held & purchased] = "held_out"
    targets = requested.drop(columns=["country", "t"]).assign(
        lot=1, group=group, evaluation=evaluation)

    # Preserve the source content separately from the choice of training rows.
    raw = pd.concat([rows.index.to_frame(index=False), rows.reset_index(drop=True)], axis=1)
    source = sha256(_canonical(_raw_table(raw))).hexdigest()
    evidence = sha256(_canonical(_raw_table(evidence_rows[admitted]))).hexdigest()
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
    report = dict(rows=rows, targets=targets, quantity="Quantity",
                  value="Expenditure", source_id=source)
    return Metrology.from_tables(manifest, prices=prices, conversions=conversions,
                                 reports={("food_acquired", "acquisition"): report})
