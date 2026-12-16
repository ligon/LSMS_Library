"""Optional checks on reported and estimated food values.

Work at acquisition grain. A purchase and its unit cannot be recovered once
food_expenditures() has summed over units. Amounts are unweighted in the
input currency and recall period. Keep the row output private.
"""
from __future__ import annotations

from dataclasses import dataclass
from numbers import Integral, Real

import numpy as np
import pandas as pd

from . import transformations as tr


@dataclass(frozen=True)
class ValuationSupport:
    """Acquisition detail, selected cell totals and national sensitivity."""

    rows: pd.DataFrame
    by_support: pd.DataFrame
    sensitivity: pd.DataFrame


def _axis(frame, name):
    """Positional key vector with exact identifiers and missing blank labels."""
    indexed = name in frame.index.names
    if (frame.index.names.count(name) + frame.columns.tolist().count(name)) > 1:
        raise ValueError(f"Ambiguous {name!r} key. Supply exactly one copy.")
    if indexed and isinstance(frame.index, pd.MultiIndex):
        # get_level_values can introduce a float64 intermediate for an
        # integer index level with missing entries. Preserve its low bits.
        pos = frame.index.names.index(name)
        values = frame.index.levels[pos].to_numpy(dtype=object)
        codes = frame.index.codes[pos]
    else:
        if not indexed and name not in frame.columns:
            return None
        values = (frame.index if indexed else frame[name]).to_numpy(dtype=object)
        codes = None
    blank = np.fromiter((isinstance(x, str) and not x.strip() for x in values),
                        dtype=bool, count=len(values))
    if blank.any():
        values = np.where(blank, None, values)
    return values if codes is None else np.append(values, None)[codes]


def _scope(frame, *, separate_currencies=False):
    """Keep one country per call and avoid pooling its different currencies."""
    country = _axis(frame, "country")
    if country is not None and (pd.isna(country).any() or pd.Series(country).nunique() > 1):
        raise ValueError("Pass one known country at a time to avoid pooling markets.")
    for name in ("t", "j", "u", "s"):
        if name not in frame.index.names and name not in frame.columns:
            raise ValueError(f"food_acquired needs an index level or column {name!r}")
    scope = pd.DataFrame({"t": _axis(frame, "t")})
    if scope.t.isna().any():
        raise ValueError("Provide a known wave for each acquisition.")
    currency = _axis(frame, "currency")
    if currency is not None:
        scope["currency"] = currency
    if not separate_currencies:
        _validate_ladder_keys(frame, scope)
    return scope


def _check_price_labels(exact, observed, name, *, geography=False):
    """Check identities after the ladder's own ndarray and text casts."""
    present = pd.notna(exact)
    if geography and (pd.notna(observed) & ~present).any():
        # A null falls through the price ladder. Empty text can instead form
        # a local market of its own and evade a national support threshold.
        raise ValueError(f"Replace blank {name!r} geography labels with missing values.")
    labels = pd.Series(observed[present]).astype(str)
    if geography and labels.str.fullmatch(r"__nogeo_[0-9]+__").any():
        raise ValueError(f"The {name!r} labels include a reserved missing geography token.")
    # A nullable integer key can pass through float64 in _level_or_column.
    # Compare partitions, not just the original keys' string spellings.
    if not np.array_equal(pd.factorize(exact[present])[0], pd.factorize(labels)[0]):
        raise ValueError(f"Distinct {name!r} keys have the same string representation.")


def _validate_ladder_keys(frame, scope):
    """Reject comparisons the existing wave/item/unit ladder cannot separate."""
    # The ladder stringifies these keys. Distinct tokens (2020, '2020')
    # would be pooled despite having separate rows in a sensitivity table.
    wave = scope.t.astype(str)
    for name in ("currency", "period", "recall_days"):
        raw = _axis(frame, name)
        if raw is None:
            continue
        values = pd.Series(raw)
        if values.isna().any() or values.groupby(wave, sort=False).nunique().gt(1).any():
            raise ValueError(f"Provide one known {name} per country and wave.")
    role = _axis(frame, "s")
    if pd.isna(role).any():
        raise ValueError("Provide a known acquisition source for each row.")
    groups = []
    normalized = tr._normalize_columns(frame)
    for name in ("t", "j", "u", "v"):
        raw = _axis(frame, name)
        if raw is None:
            continue
        values = pd.Series(raw)
        if name == "j" and values.isna().any():
            raise ValueError("Provide a known food item for each acquisition.")
        _check_price_labels(raw, tr._level_or_column(normalized, name), name,
                            geography=name == "v")
        if name != "v":
            groups.append(values)
    for name in ("size", "UnitSize"):
        raw = _axis(frame, name)
        if raw is not None:
            sizes = pd.Series(raw).groupby(groups, dropna=False, sort=False)
            if sizes.nunique(dropna=False).gt(1).any():
                raise ValueError(f"Separate {name} variants before comparing unit prices.")


def _check_geo_map(geo):
    """Check the original map before the ladder keeps one row per (t, v)."""
    if geo is None or not len(geo.columns):
        return
    levels = pd.Index([str(name) for name in geo.columns])
    if levels.isin(["v", "national"]).any():
        raise ValueError("The labels 'v' and 'national' are reserved for the ladder.")
    if not levels.is_unique:
        raise ValueError("Provide distinct geography labels after conversion to strings.")
    names = geo.index.names
    if any(names.count(k) != 1 for k in ("t", "v")):
        raise ValueError("Index the geography map by (t, v).")
    if any(pd.isna(_axis(geo, k)).any() for k in ("t", "v")):
        raise ValueError("Use only known wave and cluster keys in the geography map.")
    if geo.index.nlevels > 2 or not geo.index.is_unique:
        # Compare the original rows by level codes. Extracting nullable
        # integer levels as float64 could join adjacent cluster IDs here.
        keys = [geo.index.codes[names.index(k)] for k in ("t", "v")]
        if geo.groupby(keys, sort=False).nunique(dropna=False).gt(1).any().any():
            raise ValueError("Resolve conflicting geography rows for the same (t, v).")


class _Support:
    """Observe the food ladder on its positional working index (GH #1998)."""

    def __init__(self, frame):
        self.waves = _axis(frame, "t")
        self.ids = {
            "donor_households": _axis(frame, "i"),
            "donor_clusters": _axis(frame, "v"),
        }
        self.level = np.full(len(frame), None, dtype=object)
        self.counts = {k: np.full(len(frame), np.nan)
                       for k in ("donor_prices", *self.ids)}

    def prepare(self, candidate, has_quantity, has_unit):
        self.eligible = candidate & has_quantity & has_unit
        self.status = np.select(
            [candidate & ~has_quantity, candidate & ~has_unit, self.eligible],
            ["missing_quantity", "missing_unit", "no_donor"],
            default="missing_payment",
        )

    def check_geography(self, source, target, joined):
        # The only large ID in a survey can round to a different ID
        # present only in the map. Compare the join itself, including
        # misses, against the original keys on both sides (#2038).
        clusters = self.ids["donor_clusters"]
        mapped = zip(_axis(source, "t"), _axis(source, "v"))
        lookup = {key: pos for pos, key in enumerate(mapped)}
        keys = zip(self.waves, clusters)
        expected = np.fromiter((lookup.get(k, -1) for k in keys),
                               dtype=np.intp, count=len(target))
        positions = source.index.get_indexer(target)
        observed = _axis(joined, "v")
        present = pd.notna(clusters)
        if (not np.array_equal(expected, positions)
                or not np.array_equal(clusters[present], observed[present])):
            raise ValueError("Use exact wave and cluster identifiers for the geography "
                             "lookup. Supply matching text keys on both sides.")

        # An incomplete map can also coerce integer area codes to float64.
        for name in source.columns:
            exact = np.append(_axis(source, name), None)[positions]
            _check_price_labels(exact, joined[name].to_numpy(), name, geography=True)

    def observe(self, level, keys, usable, count, chosen):
        take = self.eligible & chosen.to_numpy(dtype=bool)
        if not take.any():
            return
        self.level[take] = level
        self.counts["donor_prices"][take] = count.to_numpy()[take]
        for name, raw in self.ids.items():
            if raw is not None:
                # Masking an int64 Series with NaN would pass large IDs
                # through float64 and merge distinct households above 2**53.
                distinct = (pd.Series(raw, dtype=object).where(usable)
                            .groupby(keys, sort=False).transform("nunique"))
                self.counts[name][take] = distinct.to_numpy()[take]

    def attach(self, rows):
        imputed = rows.ValuationSource.eq("median_price").to_numpy()
        if not np.array_equal(imputed, pd.notna(self.level)):
            raise RuntimeError("Food valuation and observed donor levels disagree.")
        reported = rows.ValuationSource.eq("reported").to_numpy()
        rows["valuation_status"] = np.select(
            [imputed, reported], ["imputed", "reported"], default=self.status)
        rows["valuation_level"] = self.level
        for name, values in self.counts.items():
            rows[name] = pd.array(values, dtype="Int64")


def _summarize(scope, rows, purchased, minima):
    groups = list(scope.columns)
    money = rows.Expenditure.to_numpy(dtype=float)
    if np.isinf(money).any():
        raise ValueError("Cannot summarize infinite food expenditures.")
    imputed = rows.ValuationSource.eq("median_price").to_numpy()
    paid = rows.ValuationSource.eq("reported").to_numpy()
    levels = rows.valuation_level
    national = levels.eq("national").fillna(False).to_numpy(dtype=bool)
    prices = rows.donor_prices.to_numpy(dtype=float, na_value=np.nan)
    # Never align on the source index. It may be many-to-many even within
    # a single household, item, source and unit.
    cells = scope.assign(valuation_level=levels.to_numpy(), donor_prices=prices,
                         amount=money).loc[imputed]
    common = dict(observed=True, sort=False, dropna=False)
    evidence = (cells.groupby(groups + ["valuation_level", "donor_prices"], **common)
                .amount.agg(acquisitions="size", imputed="sum").reset_index())
    evidence["donor_prices"] = evidence.donor_prices.astype("int64")
    denominator = evidence.groupby(groups, **common).imputed.transform("sum")
    evidence["share"] = evidence.imputed / denominator.where(denominator.ne(0))

    scenarios = []
    for floor in minima:
        withheld = imputed & national & (prices < floor)
        keep = imputed & ~withheld
        ledger = scope.assign(
            purchases=np.where(paid & purchased, money, 0.),
            reported=np.where(paid, money, 0.),
            imputed=np.where(keep, money, 0.),
            priced=keep.astype(int),
            withheld=withheld.astype(int),
            unvalued=(~purchased & ~paid & ~keep).astype(int),
        )
        scenario = ledger.groupby(groups, **common).sum().reset_index()
        scenario["national_min_prices"] = floor
        scenario["total"] = scenario.reported + scenario.imputed
        scenarios.append(scenario)
    sensitivity = (pd.concat(scenarios, ignore_index=True)
                   .sort_values(groups + ["national_min_prices"], ignore_index=True))
    return ValuationSupport(rows, evidence, sensitivity)


def valuation_support(food, *, waves=None, geo=None, threshold=10,
                      national_minima=(1, 5, 10)):
    """Explain the price evidence behind optional median-valued expenditures.

    Pass a Country for the same geographic ladder as food_expenditures,
    or a single country's native food_acquired frame and an optional
    (t, v) geography frame for a custom comparison. With only acquisition
    data, only v (if present) and the national cell can supply a price.
    The ladder pools visits within each wave. Supply one currency and
    recall period per wave and one size per wave/item/unit cell. Keys
    that collide when converted to strings must be resolved first.
    Use consistent wave and cluster identifiers on both sides of the
    geography lookup. Map only known (t, v) keys to one set of areas.
    Use nulls for missing clusters on acquisitions and missing areas
    in the map. Leave unidentified keys out of the map.

    >>> from lsms_library import Country
    >>> a = valuation_support(Country("Nigeria"), waves=["2011Q1"])  # doctest: +SKIP
    >>> a.by_support  # doctest: +SKIP
    >>> a.sensitivity  # doctest: +SKIP

    rows retains the original index, ValuationSource and valuation_price.
    On imputed acquisitions it also shows valuation_level, donor_prices,
    donor_households and donor_clusters. Counts use known distinct IDs.
    An absent axis produces NA. A present but entirely null axis counts
    zero known IDs. valuation_status distinguishes missing measurements
    and units from a compatible acquisition without a usable donor.

    by_support reports the unweighted amount and share of all imputed
    money for each selected level and number of prices within a round.
    sensitivity includes the ordinary fallback (one price) and shows
    what would remain at the requested national minimum counts. Local
    estimates at the given threshold are unaffected. unvalued counts
    nonpurchase acquisitions lacking a value, including those withheld.
    reported includes amounts present on the input across all sources.
    purchases is its purchased subset. Some input amounts already use
    other households' prices (Niger 2018–19, GH #1708). Donor counts
    describe rows, households and clusters at this valuation step. They
    cannot establish how many independent prices underlie those inputs.
    No scenario changes the rows or the serving rule.
    """
    minima = tuple(national_minima)
    if any(isinstance(n, bool) or not isinstance(n, Integral) or n < 1
           for n in (threshold, *minima)):
        raise ValueError("Each price threshold must be a positive integer.")
    minima = sorted({1, *map(int, minima)})
    if isinstance(food, pd.DataFrame):
        if waves is not None:
            raise ValueError("Select waves on the frame before calling valuation_support.")
        frame = food
    else:
        if geo is not None:
            raise ValueError("For custom geography, pass a food_acquired frame.")
        frame = food.food_acquired(waves=waves)
        geo = food._valuation_geo(waves)
    _check_geo_map(geo)
    scope = _scope(frame)
    observer = _Support(frame)
    rows = tr.food_acquired_valued(
        frame, "median_price", geo=geo, threshold=threshold, _support=observer)
    # The estimator promotes a unit column to an extra index level.
    # Match back by position, even for repeated acquisitions at one key.
    if "u" in frame.columns:
        if not rows.index.droplevel(-1).equals(frame.index):
            raise RuntimeError("Food valuation changed the acquisition order.")
        rows.index = frame.index
    observer.attach(rows)
    purchased = pd.Series(_axis(frame, "s")).eq("purchased")
    return _summarize(scope, rows, purchased.fillna(False).to_numpy(dtype=bool), minima)


@dataclass(frozen=True)
class PurchaseInfluence:
    """Original purchase rows with checks, and unweighted spending shares."""

    rows: pd.DataFrame
    by_wave: pd.DataFrame
    by_food: pd.DataFrame


def _influence_totals(keys, bill, assessed, flags):
    """Summarize at one grain. Unassessable payments still contribute money."""
    paid = np.isfinite(bill) & (bill > 0)
    totals = keys.assign(
        payments=paid.astype(int),
        amount=np.where(paid, bill, 0.),
        assessed=assessed.astype(int),
        unassessed=(paid & ~assessed).astype(int),
        assessed_amount=np.where(assessed, bill, 0.),
        flagged=flags.astype(int),
        flagged_amount=np.where(flags, bill, 0.),
    ).groupby(list(keys.columns), observed=True, dropna=False, sort=False).sum()
    denominator = totals.amount.where(totals.amount.gt(0))
    totals["assessed_share"] = totals.assessed_amount / denominator
    totals["flagged_share"] = totals.flagged_amount / denominator
    return totals.reset_index()


def purchase_influence(food, *, waves=None, min_pairs=20, multiple=100.):
    """Screen positive food purchases against their comparable acquisitions.

    Pass a Country or one country's native food_acquired frame. Only the
    purchased role contributes here. Every original purchase, including
    its Price and Derivation when present, remains available on rows.
    A producer price may itself be derived from the purchase. This check
    assumes neither independence nor that large reports are mistakes.

    Compare within wave, item and native unit. When present, currency,
    period, recall_days, visit, size and UnitSize split the comparison. Package
    sizes embedded in u remain distinct. Supply separate rows for different
    bills. A payment already summed across visits cannot be separated here.

    A pair needs a finite positive quantity and payment in an identified
    unit. peer_pairs counts eligible pairs including the tested purchase.
    With at least min_pairs, flag an amount, quantity or implied unit value
    at least multiple times its own median. A missing flag means no valid
    comparison. assessment gives the reason. Independent prices play no
    role in this calculation. No row is corrected or trimmed. A purchase
    value can include an earlier estimate. Inspect Derivation, where
    available, before interpreting a flag as a household report.

    by_wave and by_food sum positive finite payments, including bills
    without measurements. flagged counts each bill once. flagged_share
    uses the corresponding wave or food total. flagged_share_of_wave
    on by_food uses all spending in the same wave, currency and period.
    The separate unit comparisons keep the reported visit grain.
    """
    from .quantity_audit import _group_stats, _numeric, _usable_units

    if isinstance(min_pairs, bool) or not isinstance(min_pairs, Integral) or min_pairs < 1:
        raise ValueError("min_pairs must be a positive integer.")
    if not isinstance(multiple, Real) or not np.isfinite(multiple) or multiple <= 1:
        raise ValueError("multiple must be finite and greater than one.")
    if isinstance(food, pd.DataFrame):
        if waves is not None:
            raise ValueError("Select waves on the frame before calling purchase_influence.")
        frame = food
    else:
        frame = food.food_acquired(waves=waves)
    scope = _scope(frame, separate_currencies=True)
    purchase = pd.Series(_axis(frame, "s")).isin(["purchased"]).to_numpy()
    rows = frame.iloc[purchase].copy()
    # Coverage on the parent is not evidence about the selected purchases.
    from ._food_expenditure_coverage import ATTRS_KEY, PURCHASE_ATTRS_KEY
    rows.attrs.pop(ATTRS_KEY, None)
    rows.attrs.pop(PURCHASE_ATTRS_KEY, None)
    scope = scope.loc[purchase].reset_index(drop=True)

    for key in ("period", "recall_days"):
        if (values := _axis(rows, key)) is not None:
            scope[key] = values
    food_keys = scope.assign(j=_axis(rows, "j"))
    groups = food_keys.assign(u=_axis(rows, "u"))
    for key in ("visit", "size", "UnitSize"):
        if (values := _axis(rows, key)) is not None:
            groups[key] = values
    codes = groups.groupby(list(groups), observed=True, sort=False, dropna=False).ngroup()
    codes = codes.to_numpy(dtype=np.int64)
    bill, q = _numeric(rows["Expenditure"]), _numeric(rows["Quantity"])
    paid = np.isfinite(bill) & (bill > 0)
    quantity = np.isfinite(q) & (q > 0)
    unit = groups.u.astype("string").str.strip()
    # Match the food valuation rule, including the dash placeholder.
    usable = _usable_units(unit) & ~unit.isin(["---"]).to_numpy()
    known = groups.notna().all(axis=1).to_numpy()
    pair = paid & quantity & usable & known
    with np.errstate(divide="ignore", invalid="ignore", over="ignore"):
        price = np.divide(bill, q, out=np.full(len(q), np.nan), where=pair)
    pair &= np.isfinite(price) & (price > 0)
    fields = {"unit_value": np.where(pair, price, np.nan)}
    flagged = np.zeros(len(rows), dtype=bool)
    for label, values in [("amount", bill), ("quantity", q), ("unit_value", price)]:
        median, count = _group_stats(np.where(pair, values, np.nan), codes, .5)
        assessed = pair & (count >= min_pairs)
        ratio = np.divide(values, median, out=np.full(len(q), np.nan), where=assessed)
        hit = ratio >= multiple
        fields["median_" + label] = median
        fields[label + "_multiple"] = ratio
        fields["high_" + label] = pd.arrays.BooleanArray(hit, ~assessed)
        flagged |= hit
    fields["peer_pairs"] = count
    fields["flagged"] = pd.arrays.BooleanArray(flagged, ~assessed)
    fields["assessment"] = np.select(
        [~paid, ~quantity, ~usable, ~known, ~pair, ~assessed],
        ["payment", "quantity", "unit", "key", "unit_value", "support"],
        default="compared")
    kwargs = dict(observed=True, dropna=False, sort=False)
    spending = scope.assign(x=np.where(paid, bill, 0.)).groupby(list(scope), **kwargs)
    wave_total = spending.x.transform("sum").to_numpy()
    fields["wave_share"] = np.divide(
        bill, wave_total, out=np.full(len(q), np.nan), where=paid)

    by_wave = _influence_totals(scope, bill, assessed, flagged)
    by_food = _influence_totals(food_keys, bill, assessed, flagged)
    total = by_food.groupby(list(scope), **kwargs).amount.transform("sum")
    by_food["flagged_share_of_wave"] = by_food.flagged_amount / total.where(total.gt(0))
    for key, values in fields.items():
        # Reject name collisions instead of overwriting source evidence.
        if key in rows.index.names:
            raise ValueError(f"Cannot add {key!r} because it is already an index level.")
        rows.insert(len(rows.columns), key, values)
    return PurchaseInfluence(rows, by_wave, by_food)
