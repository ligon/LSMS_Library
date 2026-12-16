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


def _scope(frame, *, separate_currencies=False):
    """Keep one country per call and avoid pooling its different currencies."""
    def axis(name):
        return tr._level_or_column(frame, name)

    country = axis("country")
    if country is not None and pd.Series(country).nunique(dropna=False) > 1:
        raise ValueError("Pass one country at a time to avoid pooling markets.")
    for name in ("t", "j", "u", "s"):
        if axis(name) is None:
            raise ValueError(f"food_acquired needs an index level or column {name!r}")
    wave = pd.Series(axis("t"))
    if wave.isna().any():
        raise ValueError("Provide a known wave for each acquisition.")
    scope = pd.DataFrame({"t": wave})
    currency = axis("currency")
    if currency is not None:
        scope["currency"] = currency
        if (not separate_currencies and
                scope.groupby("t", observed=True).currency.nunique(dropna=False).gt(1).any()):
            raise ValueError("Provide one currency per country and wave.")
    return scope


class _Support:
    """Observe the food ladder on its positional working index (GH #1998)."""

    def __init__(self, frame):
        self.ids = {
            "donor_households": tr._level_or_column(frame, "i"),
            "donor_clusters": tr._level_or_column(frame, "v"),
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

    >>> from lsms_library import Country
    >>> a = valuation_support(Country("Nigeria"), waves=["2011Q1"])  # doctest: +SKIP
    >>> a.by_support  # doctest: +SKIP
    >>> a.sensitivity  # doctest: +SKIP

    rows retains the original index, ValuationSource and valuation_price.
    On imputed acquisitions it also shows valuation_level, donor_prices,
    donor_households and donor_clusters. Counts use known distinct IDs.
    An absent axis produces NA. A present but entirely blank axis counts
    zero known IDs. valuation_status distinguishes missing measurements
    and units from a compatible acquisition without a usable donor.

    by_support reports the unweighted amount and share of all imputed
    money for each selected level and number of prices within a round.
    sensitivity includes the ordinary fallback (one price) and shows
    what would remain at the requested national minimum counts. Local
    estimates at the given threshold are unaffected. unvalued counts
    nonpurchase acquisitions lacking a value, including those withheld.
    reported includes all recorded sources. purchases is its purchased
    subset. No scenario changes the rows or the serving rule.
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
    if geo is not None and any(str(name) == "national" for name in geo.columns):
        raise ValueError("The label 'national' is reserved for the fallback.")
    scope = _scope(frame)
    observer = _Support(frame)
    rows = tr.food_acquired_valued(
        frame, "median_price", geo=geo, threshold=threshold, _support=observer)
    observer.attach(rows)
    purchased = pd.Series(tr._level_or_column(frame, "s")).eq("purchased")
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
    role in this calculation. No row is corrected or trimmed.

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
    purchase = pd.Series(tr._level_or_column(frame, "s")).isin(["purchased"]).to_numpy()
    rows = frame.iloc[purchase].copy()
    scope = scope.loc[purchase].reset_index(drop=True)

    def axis(name):
        return tr._level_or_column(rows, name)

    for key in ("period", "recall_days"):
        if axis(key) is not None:
            scope[key] = axis(key)
    food_keys = scope.assign(j=axis("j"))
    groups = food_keys.assign(u=axis("u"))
    for key in ("visit", "size", "UnitSize"):
        if axis(key) is not None:
            groups[key] = axis(key)
    codes = groups.groupby(list(groups), observed=True, sort=False, dropna=False).ngroup()
    codes = codes.to_numpy(dtype=np.int64)
    bill, q = _numeric(rows["Expenditure"]), _numeric(rows["Quantity"])
    paid = np.isfinite(bill) & (bill > 0)
    quantity = np.isfinite(q) & (q > 0)
    unit = groups.u.astype("string").str.strip()
    # Match the food valuation rule, including the dash placeholder.
    usable = _usable_units(unit) & ~unit.isin(["---"]).to_numpy()
    known = groups.notna().all(axis=1).to_numpy()
    known = known & groups.j.astype("string").str.strip().ne("").fillna(False).to_numpy(bool)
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
        rows.insert(len(rows.columns), key, values)
    return PurchaseInfluence(rows, by_wave, by_food)
