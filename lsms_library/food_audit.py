"""Optional checks on reported and estimated food values.

Work at acquisition grain. A purchase and its unit cannot be recovered once
food_expenditures() has summed over units. Amounts are unweighted in the
input currency and recall period. Keep the row output private.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from decimal import Decimal
from numbers import Integral, Real
import re

import numpy as np
import pandas as pd

from . import transformations as tr


@dataclass(frozen=True)
class ValuationSupport:
    """Acquisition detail, selected cell totals and national sensitivity.

    by_current_area is None unless valuation_support was given current=.
    """

    rows: pd.DataFrame
    by_support: pd.DataFrame
    sensitivity: pd.DataFrame
    by_current_area: pd.DataFrame | None = None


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
    # Compare partitions, not just the original keys' string spellings: two
    # values with one spelling (1 and '1') pool in the ladder.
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
        _check_price_labels(raw, tr._key_values(normalized, name), name,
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

    def __init__(self, frame, areas=None):
        self.waves = _axis(frame, "t")
        self.ids = {
            "donor_households": _axis(frame, "i"),
            "donor_clusters": _axis(frame, "v"),
        }
        self.level = np.full(len(frame), None, dtype=object)
        self.counts = {k: np.full(len(frame), np.nan)
                       for k in ("donor_prices", *self.ids)}
        # GH #2085: {area: int codes per acquisition, -1 where unknown}.
        self.areas = areas or {}
        self.area_counts = {(area, kind): np.full(len(frame), np.nan)
                            for area in self.areas for kind in ("same", "unknown")}

    def prepare(self, candidate, has_quantity, has_unit, catch_all):
        self.eligible = candidate & has_quantity & has_unit & ~catch_all
        self.status = np.select(
            [candidate & ~has_quantity, candidate & ~has_unit, candidate & catch_all,
             self.eligible],
            ["missing_quantity", "missing_unit", "unit_catch_all", "no_donor"],
            default="missing_payment",
        )
        # GH #2084: the last count column; observe_prior fills it, and it
        # stays NA where no rung chose a cell or provenance is unknown.
        self.counts["donor_prior_assignments"] = np.full(len(self.level), np.nan)

    def withhold(self, held):
        # Ruling Q-2084r: a candidate whose own quantity Site Q flags, in
        # either tail, is not priced.  It is neither imputed nor short of a
        # donor, so it gets the rule's own status and leaves the eligible set.
        for reason, mask in held.items():
            self.status = np.where(mask, reason, self.status)
            self.eligible = self.eligible & ~mask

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
        households = pd.Series(self.ids["donor_households"], dtype=object)
        for area, code in self.areas.items():
            # GH #2085. Of the households whose prices form the selected
            # cell, those whose current label equals the recipient's own,
            # and those with no usable current label.
            known = pd.Series(code >= 0)
            same = (households.where(usable & known)
                    .groupby(keys + [pd.Series(code)], sort=False).transform("nunique"))
            unknown = (households.where(usable & ~known)
                       .groupby(keys, sort=False).transform("nunique"))
            self.area_counts[area, "same"][take] = np.where(
                code >= 0, same.to_numpy(dtype=float), np.nan)[take]
            self.area_counts[area, "unknown"][take] = unknown.to_numpy(dtype=float)[take]

    def observe_prior(self, held):
        # GH #2084: purchases withheld from the chosen cell by the donor
        # rule (rulings Q-2084: a non-donor Derivation class, or a quantity
        # Site Q flags).
        self.counts["donor_prior_assignments"] = np.where(
            self.eligible & pd.notna(self.level), held, np.nan)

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
        for area, code in self.areas.items():
            same = self.area_counts[area, "same"]
            unknown = self.area_counts[area, "unknown"]
            status = np.select(
                [~imputed, code < 0, same > 0, unknown > 0],
                [None, "unknown", "same", "unknown"], default="elsewhere")
            names = _area_columns(area)
            if any(name in rows.columns for name in names):
                raise ValueError(f"The acquisitions already carry a column named "
                                 f"like the {area!r} support columns {names}.")
            rows[names[0]] = pd.array(same, dtype="Int64")
            rows[names[1]] = pd.array(unknown, dtype="Int64")
            rows[names[2]] = pd.array(status, dtype="string")


def _area_columns(area):
    """Row columns for one current-area label (GH #2085)."""
    return (f"donor_households_same_{area}", f"donor_households_unknown_{area}",
            f"current_{area}_support")


def _exact_key(x):
    """A lookup key that keeps 1, 1.0 and '1' apart (GH #2085)."""
    if isinstance(x, (bool, np.bool_)):
        return ("bool", bool(x))
    if isinstance(x, Integral):
        return ("int", int(x))
    if isinstance(x, Real):
        return ("real", float(x))
    if isinstance(x, str):
        return ("str", str(x))
    return (type(x).__name__, x)


_NUMERIC_AREA_TEXT = re.compile(r"[+-]?(?:\d+(?:\.\d*)?|\.\d+)")


def _normalized_area_spelling(x):
    """Canonical (strip, casefold, exact Decimal) spelling for collision detection (GH #2250)."""
    if isinstance(x, (bool, np.bool_)):
        return ("text", str(bool(x)).casefold())
    if isinstance(x, Integral):
        d = Decimal(int(x))
        return ("num", Decimal(0) if d == 0 else d)
    if isinstance(x, Decimal):
        if not x.is_finite():
            return ("text", str(x).casefold())
        return ("num", Decimal(0) if x == 0 else x)
    if isinstance(x, Real):
        val = float(x)
        if not np.isfinite(val):
            return ("text", str(val).casefold())
        d = Decimal(str(val))
        return ("num", Decimal(0) if d == 0 else d)
    s = str(x).strip()
    if _NUMERIC_AREA_TEXT.fullmatch(s):
        d = Decimal(s)
        return ("num", Decimal(0) if d == 0 else d)
    return ("text", s.casefold())


def _food_country(food, frame):
    """Single country label from the food input, or None when unspecified (GH #2250)."""
    ax = _axis(frame, "country")
    from_axis = ax[0] if ax is not None and len(ax) else None
    from_obj = None if isinstance(food, pd.DataFrame) else getattr(food, "name", None)
    from_attr = frame.attrs.get("country")
    if isinstance(from_obj, str) and not from_obj.strip():
        from_obj = None
    if isinstance(from_attr, str) and not from_attr.strip():
        from_attr = None
    candidates = [c for c in (from_axis, from_obj, from_attr)
                  if c is not None and not pd.isna(c)]
    if not candidates:
        return None
    if len({_exact_key(c) for c in candidates}) > 1:
        raise ValueError("Conflicting country labels on the food input.")
    return candidates[0]


def _current_areas(frame, current, *, food_country=None):
    """Per-acquisition current-area codes from a (t, i) table (GH #2085, #2250).

    Returns {area name: int64 codes aligned to the acquisitions}, -1 where
    the household's current label is missing, blank, in conflict across its
    copies, or the household is absent from *current*.  A District is
    compared within its Region where both are supplied
    (tr.PURCHASE_GAP_QUALIFIED_GEO), so a bare code reused across Regions
    does not match.
    """
    if not isinstance(current, pd.DataFrame):
        raise ValueError("current= must be a DataFrame indexed by (t, i).")
    households = _axis(frame, "i")
    if households is None:
        raise ValueError("current= needs household identifiers 'i' on the acquisitions.")
    cur_country = _axis(current, "country")
    if cur_country is not None:
        if pd.isna(cur_country).any():
            raise ValueError("Provide a known country for each current= row.")
        if food_country is not None:
            target = _exact_key(food_country)
            keep = np.fromiter((_exact_key(c) == target for c in cur_country),
                               dtype=bool, count=len(cur_country))
            if not keep.any():
                raise ValueError(f"current= has no rows for country {food_country!r}.")
            current = current.iloc[keep]
        else:
            raise ValueError("current= declares a country; "
                             "specify the country on the food input.")
        if "country" in current.columns:
            current = current.drop(columns=["country"])
        if "country" in current.index.names:
            if isinstance(current.index, pd.MultiIndex):
                current = current.droplevel("country")
            else:
                current = current.reset_index(drop=True)
    names = current.index.names
    if any(names.count(k) + current.columns.tolist().count(k) != 1 for k in ("t", "i")):
        raise ValueError("Index current= by (t, i), each exactly once.")
    areas = [c for c in current.columns if c not in ("t", "i")]
    if not areas:
        raise ValueError("current= has no area column.")
    if len({str(c) for c in areas}) != len(areas):
        raise ValueError("Provide distinct current= area labels after conversion to strings.")
    def known(x):
        if isinstance(x, str):
            return bool(x.strip())
        return x is not None and not pd.isna(x)

    for area in areas:
        by_norm: dict[tuple, dict[tuple, object]] = {}
        for x in current[area].to_numpy(dtype=object):
            if known(x):
                by_norm.setdefault(_normalized_area_spelling(x), {}).setdefault(_exact_key(x), x)
        for variants in by_norm.values():
            if len(variants) > 1:
                raise ValueError(
                    f"Distinct current= {str(area)!r} labels share a normalized "
                    f"spelling: {list(variants.values())!r}."
                )

    labels = {area: [_exact_key(x) if known(x) else None
                     for x in current[area].to_numpy(dtype=object)]
              for area in areas}
    for area in areas:
        qualifier = tr.PURCHASE_GAP_QUALIFIED_GEO.get(str(area))
        if qualifier in labels:
            labels[area] = [None if a is None or q is None else (q, a)
                            for a, q in zip(labels[area], labels[qualifier])]
    keys = [None if pd.isna(t) or pd.isna(i) else (_exact_key(t), _exact_key(i))
            for t, i in zip(_axis(current, "t"), _axis(current, "i"))]
    acquisitions = [None if pd.isna(t) or pd.isna(i) else (_exact_key(t), _exact_key(i))
                    for t, i in zip(_axis(frame, "t"), households)]
    out = {}
    for area, values in labels.items():
        seen = {}
        for key, value in zip(keys, values):
            if key is not None:
                seen.setdefault(key, set()).add(value)
        # Copies of one household that disagree, or a missing copy beside a
        # known one, leave the household's location unknown.
        located = {k: next(iter(v)) for k, v in seen.items() if len(v) == 1}
        codes, index = np.full(len(frame), -1, dtype=np.int64), {}
        for pos, key in enumerate(acquisitions):
            value = located.get(key)
            if value is not None:
                codes[pos] = index.setdefault(value, len(index))
        out[str(area)] = codes
    if not any(k in seen for k in acquisitions if k is not None):
        raise ValueError("No acquisition's (t, i) appears in current=. Use the same "
                         "wave and household identifiers on both sides.")
    return out


def _by_current_area(scope, rows, areas):
    """Imputed money by selected level and current-area support (GH #2085)."""
    groups = list(scope.columns)
    imputed = rows.ValuationSource.eq("median_price").to_numpy()
    households = _axis(rows, "i")
    tables = []
    for area in areas:
        status = rows[_area_columns(area)[2]].to_numpy(dtype=object)
        cells = scope.assign(valuation_level=rows.valuation_level.to_numpy(),
                             area=area, support=status,
                             household=pd.Series(households, dtype=object).to_numpy(),
                             amount=rows.Expenditure.to_numpy(dtype=float, na_value=np.nan)).loc[imputed]
        table = (cells.groupby(groups + ["valuation_level", "area", "support"],
                               observed=True, sort=False, dropna=False)
                 .agg(acquisitions=("amount", "size"),
                      households=("household", "nunique"),
                      imputed=("amount", "sum"))
                 .reset_index())
        tables.append(table)
    columns = groups + ["valuation_level", "area", "support",
                        "acquisitions", "households", "imputed"]
    return (pd.concat(tables, ignore_index=True) if tables else pd.DataFrame(columns=columns)
            ).sort_values(groups + ["area", "valuation_level", "support"], ignore_index=True)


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
                      national_minima=(1, 5, 10), current=None):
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
    donor_prior_assignments counts the purchases withheld from the cell by
    the purchase-gap rung's donor rule (rulings Q-2084): an amount that is
    itself an estimate (a non-donor Derivation class, e.g. Niger's GH #1708
    local median), or a quantity Site Q flags in either tail; they do not
    donate.  Without a Derivation column only the Site Q half can withhold
    (the attrs record's provenance is 'unknown'), GH #2084.
    ValuationSource 'reported' means the input already carried an amount,
    which may itself be such an estimate.
    An absent axis produces NA. A present but entirely null axis counts
    zero known IDs. valuation_status distinguishes missing measurements
    and units from a compatible acquisition without a usable donor, and
    marks quantity_implausibly_high or quantity_implausibly_low where the
    acquisition's own quantity is one Site Q flags (ruling Q-2084r): such
    an acquisition is left unvalued, as the purchase-gap rung leaves a gap.
    unit_catch_all identifies an acquisition in a unit recorded only as
    "other", which the median skips (GH #2457).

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

    current= (GH #2085, #2250) is an optional table indexed by (t, i) -- or
    (country, t, i), sliced to the food input's country -- whose columns give
    each household's reported location, for example
    Country("Malawi").sample(waves=w)[["District", "Region"]] (the cover
    labels). Every non-key column of current= is treated as an area, so select
    only the area columns. Those are a wave's reported labels, which need not
    be where a household lived that wave: Malawi's 2016-17 panel cover records
    the baseline location (docs/guide/country.md). current= never enters the ladder. A sampling cluster v can hold
    households that have since moved (Malawi's retained IHPS panel), so a
    price matched on v need not come from the recipient's current area.
    For each area column and each imputed acquisition, rows then show
    donor_households_same_<area> (households in the selected cell whose
    current label equals the recipient's), donor_households_unknown_<area>
    (those with no usable label) and current_<area>_support: "same", "elsewhere"
    (every donor household located, none in the recipient's area) or
    "unknown" (the recipient is not located, or no located donor matches
    and some are not located). A label that is missing, blank or differs
    between a household's copies counts as unknown. A District is compared
    within its Region when both are supplied. by_current_area totals the
    imputed acquisitions, households and money by selected level, area and
    support. These counts describe reported locations, not where a purchase
    took place.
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
    areas = (None if current is None
             else _current_areas(frame, current, food_country=_food_country(food, frame)))
    observer = _Support(frame, areas)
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
    result = _summarize(scope, rows, purchased.fillna(False).to_numpy(dtype=bool), minima)
    if areas is None:
        return result
    return replace(result, by_current_area=_by_current_area(scope, rows, list(areas)))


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


# ---------------------------------------------------------------------------
# EHCVM section 7B: the last purchase and the unit-weight table, at source grain
# ---------------------------------------------------------------------------
#
# The EHCVM 7-day purchase value (GH #876, lsms_library.ehcvm) multiplies the
# 7-day purchased quantity by the household's last bill over its last count,
# s07bq08 / s07bq07a, and only where the last purchase is in the consumption's
# own unit and size.  The checks below look at those raw answers before any
# label is folded or any product is summed.  Each one flags a pattern that the
# files alone cannot settle; none changes a value, a unit or a row.  Read
# from user code only: no build path imports this module, so it reaches no
# cache fingerprint.

#: The section 7B answers a last-purchase screen reads, by original name.
SECTION_7B_COLUMNS = ("s07bq01", "s07bq03a", "s07bq03b", "s07bq03c", "s07bq04",
                      "s07bq05", "s07bq06", "s07bq07a", "s07bq07b", "s07bq07c",
                      "s07bq08")
#: The unit and size answers whose LABELS the #876 rule compares
#: (:func:`lsms_library.ehcvm.unit_match`), and the ``myvars`` the build binds them to.
UNIT_LABEL_COLUMNS = {"s07bq03b": "ConsumptionUnitCode", "s07bq03c": "ConsumptionUnitSize",
                      "s07bq07b": "LastPurchaseUnitCode", "s07bq07c": "LastPurchaseUnitSize"}
#: ``s07bq06`` codes for a last purchase yesterday, within 7 days or within 30.
RECENT_PURCHASE_CODES = (1, 2, 3)
#: Shared EHCVM unit codes (``categorical_mapping/ehcvm_units.org``): meat with the
#: bone (103 by the kg, 104 by the heap) and without it (140, 141).  Issue 2132.
BONE_IN_UNIT_CODES = (103, 104)
BONELESS_UNIT_CODES = (140, 141)
MEAT_HEAP_UNIT_CODES = (104, 141)
#: ``s07bq03b`` / ``s07bq07b`` codes of the kilogram and the litre, and the size-free
#: size code.
KG_UNIT_CODE = 100
LITRE_UNIT_CODE = 101
SIZE_FREE_CODE = 0


@dataclass(frozen=True)
class LastPurchaseScreen:
    """Section 7B rows with the checks, and counts of each flag."""

    rows: pd.DataFrame
    summary: pd.DataFrame


def _codes(frame, name):
    """``frame[name]`` as float codes; a value that is not a number is refused."""
    values = pd.Series(frame[name]).astype(object)
    codes = pd.to_numeric(values, errors="coerce").to_numpy(dtype=float)
    if (values.notna().to_numpy() & np.isnan(codes)).any():
        raise ValueError(
            f"{name} holds labels, not codes: read the file with convert_categoricals=False "
            "and pass its labels separately")
    return codes


def _stated_measure(label):
    """(number printed, kg or litres per printed unit, 'mass' or 'volume') in a
    unit label, else (nan, nan, None)."""
    from .ehcvm import _STATED_QUANTITY, _STATED_SCALE

    if not isinstance(label, str):
        return np.nan, np.nan, None
    m = _STATED_QUANTITY.search(label)
    if m is None:
        return np.nan, np.nan, None
    unit = m.group(2).lower()
    scale = next(v for k, v in _STATED_SCALE if unit.startswith(k))
    dimension = "mass" if unit[0] in "kg" else "volume"
    return float(m.group(1).replace(",", ".")), scale, dimension


def _group_ids(frame, keys, extra=None):
    """One integer per row naming its group of ``keys`` (and ``extra``), NA as a value."""
    cols = {k: frame[k].to_numpy() for k in keys}
    if extra is not None:
        cols["_extra"] = extra
    if not cols:
        return np.zeros(len(frame), dtype=int)
    return pd.DataFrame(cols).groupby(list(cols), dropna=False, sort=False).ngroup().to_numpy()


def _counts(values, present):
    """Nullable integer counts, NA where ``present`` is false."""
    return pd.arrays.IntegerArray(np.asarray(values, dtype="int64"), ~np.asarray(present))


def _unit_text(frame, labels):
    """The four unit answers as text, checked against ``frame``."""
    if labels is None:
        raise ValueError("screen_last_purchases needs the unit labels the build compares")
    missing = [c for c in UNIT_LABEL_COLUMNS if c not in labels.columns]
    if missing:
        raise KeyError(f"labels needs the unit answers {missing}")
    if not labels.index.equals(frame.index):
        raise ValueError("labels must be the same file as frame, row for row (same index)")
    text = labels[list(UNIT_LABEL_COLUMNS)].astype(object)
    for col in UNIT_LABEL_COLUMNS:
        values = text[col].dropna()
        if len(values) and not values.map(lambda v: isinstance(v, str)).any():
            raise ValueError(f"labels[{col!r}] holds no text: pass the file read with its "
                             "value labels (and the wave's formatters)")
    return text


def screen_last_purchases(frame, labels, *, household=("grappe", "menage"),
                          peers=("vague", "grappe"), max_unit_value=1.0,
                          multiple=10.0, min_reports=10, kg_unit=KG_UNIT_CODE,
                          litre_unit=LITRE_UNIT_CODE):
    """Flag section 7B last purchases whose own answers look inconsistent.

    ``frame`` is one ``s07b_me_*.dta`` file read in its CODES
    (``convert_categoricals=False``): one row per household and product, with
    the columns of :data:`SECTION_7B_COLUMNS` and, where present, the
    ``household`` and ``peers`` keys.  ``labels`` is the same file read with
    its value labels, row for row, holding at least the four unit and size
    answers of :data:`UNIT_LABEL_COLUMNS` as the build sees them, that is
    after the wave's formatters (:func:`last_purchase_screen` does both reads).
    A frame of labels, or labels without text, is refused.  Pass one file (one
    component of a round) at a time.

    Every row carries the #876 inputs it rests on: ``purchased_remainder``
    (s07bq03a - s07bq04 - s07bq05, missing as 0, clipped at 0), ``recent``
    (s07bq06 in 1-3), ``paid`` (positive count and bill), ``same_code`` (unit
    and size codes agree), ``same_unit`` (:func:`lsms_library.ehcvm.unit_match`
    on the labels, the rule the build applies), ``unit_value`` (bill over
    count) and ``valued_876``: a positive remainder, a paid last purchase and
    ``same_unit``, the lines #876's rule values.  Later rules of a country that
    withhold or revalue a line (Burkina Faso's #2054, Niger's #1708, Senegal's
    #1519, ...) are not replayed.  No input value is changed and no row is
    dropped.

    Four flags, each NA where its comparison cannot be made:

    ``count_equals_marking`` (issue 2130)
        The last count ``s07bq07a`` equals the number printed on the last unit
        (25 for ``Sac (25 Kg)``); a printed 1 is not screened, since one 1 kg
        packet is the ordinary report.  The count may be a count of packages,
        or the package's measure.  ``package_dimension`` says what the label
        states, ``'mass'`` or ``'volume'``, and the measures are in kilograms
        or litres accordingly: ``package_measure``, ``measure_price_as_recorded``
        (the bill over count x package measure), ``measure_price_if_count_is_measure``
        (the bill read as paying for ``s07bq07a`` kilograms or litres) and
        ``peer_measure_price``, the median bill per kilogram (litre) of OTHER
        households' recent purchases of the same product by the kilogram
        (litre), size-free, within the same ``peers`` cell, with
        ``peer_households``; the kilogram and litre are the unit codes
        ``kg_unit`` and ``litre_unit`` (codes 100 and 101; 101 carries no
        value label in Burkina Faso 2018-19 or Togo 2018).
    ``low_unit_value`` (issue 2135)
        A positive bill at most ``max_unit_value`` per reported unit, the bill
        at most the count.  An exploratory screen, not a threshold of error.
    ``high_unit_value`` (issue 2131)
        A unit value at least ``multiple`` times ``cell_unit_value``, where that
        reference rests on at least ``min_reports`` reports.  A large package
        or a bundle reported as one unit looks like this; so does a costly one.
    ``cut_switch`` (issue 2132)
        A paid last purchase and the consumption are on opposite sides of the
        bone-in (103, 104) and boneless (140, 141) meat units, in either
        direction.  ``both_heaps`` marks the pairs 104 and 141, which Burkina
        Faso's and Mali's ``u`` tables both serve as ``Tas``.  #876 values
        none of these; a cross-unit valuation would price one cut at the
        other's price.

    ``cell_unit_value`` is the median unit value of the file's recent paid
    reports (the row's own included) in the same product, last unit code and
    last size code, leaving out those at most ``max_unit_value``;
    ``cell_reports`` counts them.  Both are given for every paid row.

    ``summary`` gives, for each flag, ``judged`` (rows where the flag is not
    NA), ``rows`` (rows flagged), the subset with a positive remainder, the
    subset #876's rule values, and distinct households where ``household`` is
    present.  ``rows`` is 0 both where nothing was found and where nothing
    could be judged; ``judged`` tells the two apart.
    """
    from .ehcvm import unit_match

    missing = [c for c in SECTION_7B_COLUMNS if c not in frame.columns]
    if missing:
        raise KeyError(f"screen_last_purchases needs section 7B columns {missing}")
    if not isinstance(max_unit_value, Real) or not np.isfinite(max_unit_value) or max_unit_value <= 0:
        raise ValueError("max_unit_value must be finite and positive.")
    if not isinstance(multiple, Real) or not np.isfinite(multiple) or multiple <= 1:
        raise ValueError("multiple must be finite and greater than one.")
    if not isinstance(min_reports, Integral) or isinstance(min_reports, bool) or min_reports < 1:
        raise ValueError("min_reports must be a positive integer.")
    q = {c: _codes(frame, c) for c in SECTION_7B_COLUMNS}
    text = _unit_text(frame, labels)
    rows = frame.copy()
    zero = lambda x: np.nan_to_num(x, nan=0.0)  # noqa: E731
    remainder = np.clip(zero(q["s07bq03a"]) - zero(q["s07bq04"]) - zero(q["s07bq05"]), 0, None)
    same = np.asarray(unit_match(text["s07bq03b"], text["s07bq03c"],
                                 text["s07bq07b"], text["s07bq07c"]), dtype=bool)
    with np.errstate(invalid="ignore"):
        paid = (q["s07bq07a"] > 0) & (q["s07bq08"] > 0)
        same_code = (np.isfinite(q["s07bq03b"]) & np.isfinite(q["s07bq03c"])
                     & (q["s07bq03b"] == q["s07bq07b"]) & (q["s07bq03c"] == q["s07bq07c"]))
        recent = np.isin(q["s07bq06"], RECENT_PURCHASE_CODES)
        unit_value = np.where(paid, q["s07bq08"] / np.where(paid, q["s07bq07a"], 1.0), np.nan)
    rows["purchased_remainder"] = remainder
    rows["recent"] = recent
    rows["paid"] = paid
    rows["same_code"] = same_code
    rows["same_unit"] = same
    rows["unit_value"] = unit_value
    rows["valued_876"] = (remainder > 0) & paid & same

    # Issue 2130: the count equals the package's printed number.
    stated = [_stated_measure(v) for v in text["s07bq07b"]]
    marking = np.array([s[0] for s in stated], dtype=float)
    scale = np.array([s[1] for s in stated], dtype=float)
    dimension = np.array([s[2] for s in stated], dtype=object)
    marked = paid & np.isfinite(marking) & (marking > 1)
    with np.errstate(invalid="ignore", divide="ignore"):
        equal = marked & np.isclose(q["s07bq07a"], marking)
        rows["package_dimension"] = pd.array(np.where(np.isfinite(marking), dimension, None),
                                             dtype="string")
        rows["package_measure"] = marking * scale
        rows["measure_price_as_recorded"] = np.where(
            marked, q["s07bq08"] / (q["s07bq07a"] * marking * scale), np.nan)
        rows["measure_price_if_count_is_measure"] = np.where(
            marked, q["s07bq08"] / (q["s07bq07a"] * scale), np.nan)
    rows["count_equals_marking"] = pd.arrays.BooleanArray(equal, ~marked)

    by_measure = {"mass": kg_unit, "volume": litre_unit}
    peer = np.full(len(rows), np.nan)
    peer_n = np.zeros(len(rows), dtype=int)
    keys = [k for k in peers if k in frame.columns]
    hh = [k for k in household if k in frame.columns]
    if equal.any():
        cell = _group_ids(frame, keys, extra=q["s07bq01"])
        ids = _group_ids(frame, hh) if hh else np.arange(len(frame))
        eligible = paid & recent & (q["s07bq07c"] == SIZE_FREE_CODE)
        for pos in np.flatnonzero(equal):
            donors = (eligible & (q["s07bq07b"] == by_measure[dimension[pos]])
                      & (cell == cell[pos]) & (ids != ids[pos]))
            if donors.any():
                peer[pos] = np.median(unit_value[donors])
                peer_n[pos] = len(np.unique(ids[donors]))
    rows["peer_measure_price"] = peer
    rows["peer_households"] = _counts(peer_n, equal)

    # Issues 2135 and 2131: a unit value against its own product and package.
    # The reference is the median unit value of the file's recent paid reports
    # in the same product, last unit and last size above `max_unit_value`.
    low = paid & (unit_value <= max_unit_value)
    rows["low_unit_value"] = pd.arrays.BooleanArray(low, ~paid)
    reference = paid & recent & (unit_value > max_unit_value)
    cell_key = pd.DataFrame({"p": q["s07bq01"], "u": q["s07bq07b"], "s": q["s07bq07c"]})
    stats = (pd.DataFrame({"v": np.where(reference, unit_value, np.nan)})
             .groupby([cell_key.p, cell_key.u, cell_key.s], dropna=False, sort=False)["v"])
    cell_median = stats.transform("median").to_numpy(dtype=float)
    cell_count = stats.transform("count").to_numpy()
    rows["cell_unit_value"] = np.where(paid, cell_median, np.nan)
    rows["cell_reports"] = _counts(cell_count, paid)
    supported = paid & (cell_count >= min_reports)
    with np.errstate(invalid="ignore"):
        high = supported & (unit_value >= multiple * cell_median)
    rows["high_unit_value"] = pd.arrays.BooleanArray(high, ~supported)

    # Issue 2132: bone-in against boneless meat units.
    a, b = q["s07bq03b"], q["s07bq07b"]
    known = np.isfinite(a) & np.isfinite(b)
    switch = ((np.isin(a, BONE_IN_UNIT_CODES) & np.isin(b, BONELESS_UNIT_CODES))
              | (np.isin(a, BONELESS_UNIT_CODES) & np.isin(b, BONE_IN_UNIT_CODES)))
    rows["cut_switch"] = pd.arrays.BooleanArray(switch & paid, ~(known & paid))
    heaps = switch & paid & np.isin(a, MEAT_HEAP_UNIT_CODES) & np.isin(b, MEAT_HEAP_UNIT_CODES)
    rows["both_heaps"] = pd.arrays.BooleanArray(heaps, ~(known & paid))

    summary = []
    for flag in ("count_equals_marking", "low_unit_value", "high_unit_value", "cut_switch",
                 "both_heaps"):
        judged = rows[flag].notna().to_numpy(dtype=bool)
        hit = rows[flag].fillna(False).to_numpy(dtype=bool)
        entry = {"flag": flag, "judged": int(judged.sum()), "rows": int(hit.sum()),
                 "with_remainder": int((hit & (remainder > 0)).sum()),
                 "valued_876": int((hit & rows["valued_876"].to_numpy()).sum())}
        if hh:
            entry["households"] = int(frame.loc[hit, hh].drop_duplicates().shape[0])
        summary.append(entry)
    return LastPurchaseScreen(rows, pd.DataFrame(summary))


def _section_7b_files(country, wave):
    """``[(component, path)]``: the wave's ``food_acquired`` section 7B source files,
    none for a wave whose food module is not EHCVM's section 7B."""
    from .country import Country

    wave_obj = Country(country)[wave]
    spec = (wave_obj.resources or {}).get("food_acquired") or {}
    files = spec.get("file")
    files = [files] if isinstance(files, (str, dict)) else list(files or [])
    out = []
    for entry in files:
        name = next(iter(entry)) if isinstance(entry, dict) else entry
        if not str(name).rsplit("/", 1)[-1].startswith("s07b_"):
            continue    # not an EHCVM section 7B file (Burkina 2014, Mali 2014-15)
        parent = str(name).rsplit("/", 1)[0] if "/" in str(name) else ""
        component = parent.strip("./") if parent and not parent.startswith("..") else ""
        out.append((component, wave_obj.file_path / "Data" / name))
    return out


def section_7b_unit_labels(country, wave, path):
    """The four unit answers of one section 7B file as the build compares them.

    The file read with its value labels through ``get_dataframe``, and each
    answer passed through the wave's formatter for its ``myvars`` name where
    the wave's ``mapping.py`` defines one (Burkina Faso, Togo, Guinea-Bissau and
    Benin 2021-22 do), as ``Wave.column_mapping`` applies it.
    """
    from .country import Country
    from .local_tools import get_dataframe

    formatters = Country(country)[wave].formatting_functions
    # As stored (GH #1983): the screen describes the file as recorded.
    labels = get_dataframe(path, missing_codes=False)
    out = labels[list(UNIT_LABEL_COLUMNS)].copy()
    for col, myvar in UNIT_LABEL_COLUMNS.items():
        fn = formatters.get(myvar)
        if callable(fn):
            out[col] = labels[col].apply(fn)
    return out


def last_purchase_screen(country, waves=None, **kwargs):
    """:func:`screen_last_purchases` over an EHCVM country's section 7B files.

    One screen per source file (a round's panel and cross-section are kept
    apart), stacked with ``t`` and ``component`` columns in front.  Reads each
    raw file twice through ``get_dataframe``, in codes and with its labels
    (:func:`section_7b_unit_labels`), both as stored: no missing-code decode
    (GH #1983).  Keyword arguments go to
    :func:`screen_last_purchases`.  Row output names households; keep it private.

    >>> from lsms_library.food_audit import last_purchase_screen
    >>> s = last_purchase_screen("Burkina_Faso", waves=["2021-22"])  # doctest: +SKIP
    >>> s.summary  # doctest: +SKIP
    """
    from .country import Country
    from .ehcvm import EHCVM_COUNTRIES
    from .local_tools import get_dataframe

    if country not in EHCVM_COUNTRIES:
        raise ValueError(f"{country!r} is not an EHCVM country: {EHCVM_COUNTRIES}")
    co = Country(country)
    waves = list(co.waves) if waves is None else list(waves)
    rows, summary = [], []
    for wave in waves:
        if "food_acquired" not in ((co[wave].resources or {})):
            continue
        for component, path in _section_7b_files(country, wave):
            # As stored (GH #1983): no missing-code decode, like the later
            # country rules this screen does not replay (#2054's 9,999 bills).
            raw = get_dataframe(path, convert_categoricals=False, missing_codes=False)
            labels = section_7b_unit_labels(country, wave, path)
            got = screen_last_purchases(raw, labels, **kwargs)
            front = {"t": wave, "component": component}
            rows.append(got.rows.assign(**front))
            summary.append(got.summary.assign(**front))
    if not rows:
        raise ValueError(f"{country}: no section 7B food_acquired source in {waves}")
    lead = ["t", "component"]
    rows = pd.concat(rows, ignore_index=True)
    summary = pd.concat(summary, ignore_index=True)
    return LastPurchaseScreen(rows[lead + [c for c in rows if c not in lead]],
                              summary[lead + [c for c in summary if c not in lead]])


#: ``tailleID`` codes of the three graded sizes in the EHCVM unit-weight tables.
GRADED_SIZE_CODES = (1, 2, 3)


def unit_weight_spread(table, *, product, unit, size, weight, stratum=None, year=None,
                       min_ratio=10.0):
    """Cells of an EHCVM unit-weight table whose rows disagree in scale (issue 2131).

    ``table`` is an ``ehcvm_nsu_*.dta`` read in its codes; the column names are
    those of :data:`lsms_library.ehcvm.NSU_TABLES`.  One row per (product, unit,
    size) cell: ``rows`` (positive weighings), ``min_g``, ``q25_g``,
    ``median_g``, ``q75_g``, ``max_g``, ``over_1kg`` and ``scale_ratio`` (largest
    over smallest).  ``served_kg`` is the national weight the #1452 hook serves
    (:func:`lsms_library.ehcvm.nsu_unit_weights`), the median of the same rows.
    With ``year``, only a key's latest year is read, as the hook reads it.

    ``several_scales`` is true where ``scale_ratio`` is at least ``min_ratio``:
    the cell's rows describe packages of very different size, so its median
    can land on either kind.  ``size_order`` compares the national medians of
    the graded sizes Petit (1), Moyen (2) and Grand (3) of one product and unit
    ('inverted' where a smaller size weighs more).  With ``stratum``,
    ``strata_medium_over_large`` counts the strata in which the medium cell
    weighs more than the large one.  Nothing is changed; the table is a
    measurement, and which kind of package a row weighed is not recorded.
    """
    from .ehcvm import nsu_unit_weights

    if not isinstance(min_ratio, Real) or not np.isfinite(min_ratio) or min_ratio <= 1:
        raise ValueError("min_ratio must be finite and greater than one.")
    keys = [product, unit, size]
    cols = keys + [weight] + ([year] if year else []) + ([stratum] if stratum else [])
    tab = table[cols].copy()
    w = pd.to_numeric(tab[weight], errors="coerce")
    keep = (w > 0) & tab[keys].notna().all(axis=1)
    tab = tab[keep].assign(**{weight: w[keep].astype(float)})
    for col in keys:
        tab[col] = tab[col].astype(float).astype("int64")
    if year:
        tab = tab[tab[year] == tab.groupby(keys)[year].transform("max")]
    g = tab.groupby(keys)[weight]
    out = pd.DataFrame({
        "rows": g.size(), "min_g": g.min(), "q25_g": g.quantile(.25),
        "median_g": g.median(), "q75_g": g.quantile(.75), "max_g": g.max(),
        "over_1kg": g.apply(lambda x: int((x > 1000).sum())),
    })
    out.index.names = ["product", "unit", "size"]
    out["scale_ratio"] = out.max_g / out.min_g
    out["several_scales"] = out.scale_ratio >= min_ratio
    served = nsu_unit_weights(table, product=product, unit=unit, size=size,
                              weight=weight, year=year)
    out["served_kg"] = served.reindex(out.index)

    graded = out.median_g.unstack("size").reindex(columns=list(GRADED_SIZE_CODES))
    inverted = ((graded[1] > graded[2]) | (graded[2] > graded[3])
                | (graded[1] > graded[3])).fillna(False)
    order = pd.Series(np.where(inverted, "inverted", "ordered"), index=graded.index)
    order[graded.notna().sum(axis=1) < 2] = pd.NA
    out["size_order"] = order.reindex(out.index.droplevel("size")).to_numpy()
    if stratum:
        cells = tab.groupby([product, unit, stratum, size])[weight].median().unstack(size)
        cells = cells.reindex(columns=list(GRADED_SIZE_CODES))
        over = (cells[2] > cells[3]).groupby(level=[0, 1]).sum()
        over.index.names = ["product", "unit"]
        out["strata_medium_over_large"] = over.reindex(
            out.index.droplevel("size")).fillna(0).astype(int).to_numpy()
    return out


def ehcvm_unit_weight_spread(country, **kwargs):
    """:func:`unit_weight_spread` for an EHCVM country's own unit-weight table.

    Reads the table that :data:`lsms_library.ehcvm.NSU_TABLES` names, through
    ``get_dataframe`` in its codes, and passes its column names.  Burkina Faso's
    table carries a ``strate`` column and is screened by stratum too.

    >>> from lsms_library.food_audit import ehcvm_unit_weight_spread
    >>> s = ehcvm_unit_weight_spread("Burkina_Faso")  # doctest: +SKIP
    >>> s.loc[s.several_scales]  # doctest: +SKIP
    """
    from .ehcvm import NSU_TABLE_WAVE, NSU_TABLES
    from .local_tools import get_dataframe
    from .paths import countries_root

    if country not in NSU_TABLES:
        raise ValueError(f"{country!r} uses no EHCVM unit-weight table. Supported countries are {sorted(NSU_TABLES)}")
    spec = NSU_TABLES[country]
    path = countries_root() / country / NSU_TABLE_WAVE / "Data" / spec["table"]
    table = get_dataframe(path, convert_categoricals=False, missing_codes=False)
    if spec["per_kg"] != 1000.0:   # the screen reads grams; Benin's table is in kilograms
        table = table.assign(**{spec["weight"]: pd.to_numeric(
            table[spec["weight"]], errors="coerce") * (1000.0 / spec["per_kg"])})
    if "strate" in table.columns:
        kwargs.setdefault("stratum", "strate")
    return unit_weight_spread(table, product=spec["product"], unit=spec["unit"],
                              size=spec["size"], weight=spec["weight"],
                              year=spec["year"], **kwargs)
