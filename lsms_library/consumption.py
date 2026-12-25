"""Survey producers' household consumption aggregates (GH #2212, GH #2166).

The table ``consumption`` serves the household consumption aggregate a survey
producer ships beside its microdata (EHCVM ``ehcvm_welfare``, the ERHS
``consumptionaggregates`` files, and in later stages the ESS, IHS, GHS-Panel,
NPS and UNPS aggregate files), natively and long, indexed

    (t, v, i, Component, Basis, Variable)

with one row per household and producer series (maintainer rulings S1-S6,
2026-12-21; ledger ``.coder/ledger/sweep-agw-consumption-20261221.md``).
``Variable`` is the producer's own variable name, so two series of the same
component and basis (a nominal and a deflated total) are both served.  The
producer's conventions are columns, and a convention the producer does not
state is NA:

=================  ===========================================================
``Consumption``    the producer's amount, as shipped
``HouseholdSize``  the producer's household size, from the same file
``Period``         ``day`` / ``week`` / ``month`` / ``year``
``Prices``         ``nominal``, ``spatially adjusted``, ``temporally
                   adjusted``, ``spatially and temporally adjusted``, or
                   ``real`` (a stated constant-price base, named in
                   ``PriceBase``)
``PriceBase``      the base period the producer names, as written
``Currency``       ISO 4217, added at read time from ``data_info.yml``
=================  ===========================================================

A convention may rest on a statement (a variable label, the documentation) or
on an exact identity in the producer's own file (ruling S5: basis
``derived-from-data``); each country records which, per variable, beside its
spec. The Nigeria visit estimates use an annualisation check (S4).
The 2019-20 Uganda food adjustment is an inference from regional ratios.
The tests distinguish both checks from exact identities.

Two halves, kept apart on purpose:

* **Build time.**  :func:`melt_aggregates` reshapes one wave's wide aggregate
  file into the long table and applies GH #2166's reader rules 1 and 2: an
  exact repeated source row is dropped and counted (:class:`ConsumptionRepeatWarning`,
  at build time only), and two different rows on one household key are refused
  (:class:`ConsumptionKeyError`).  It is called from a ``consumption`` hook
  (the ``df_edit`` dispatch), so its closure is folded into the hash of every
  table of each module that imports it: a wired EHCVM wave's ``mapping.py``
  (and so every country-level table of that country, which folds every wave),
  or EthiopiaRHS's country module (every hash of that country).  Measured
  with a no-op statement in this function: 211 tables and 508 wave-tables
  move, the unwired waves none (PR #2262, round 2).  Nothing read-time may be
  reachable from it.
* **Read time.**  :func:`serve`, called by the generated table method, adds
  ``Currency``, refuses a many-to-many join to ``sample()`` (rule 4,
  :class:`ConsumptionJoinError`), and under ``consumption(harmonised=True)``
  returns :func:`harmonise`'s annual household total in local currency.

Every error here subclasses :class:`Exception` directly, so no fallback that
catches the generic builtins reads a refusal as a failed build (GH #1546).
"""
from __future__ import annotations

import warnings
from typing import Any, Iterable, Mapping

import numpy as np
import pandas as pd

__all__ = [
    "COMPONENTS", "BASES", "PERIODS", "PRICES", "ADDED_LEVELS", "CONVENTION_COLUMNS",
    "EHCVM_WELFARE", "EHCVM_HOUSEHOLD_SIZE", "melt_aggregates", "ehcvm_welfare",
    "serve", "harmonise", "HARMONISED_KEY", "ANNUALISED_KEY", "PER_CAPITA_KEY",
    "ATTRS_KEY", "ConsumptionSpecError", "ConsumptionKeyError",
    "ConsumptionJoinError", "ConsumptionHarmoniseError", "ConsumptionRepeatWarning",
]

# ---------------------------------------------------------------------------
# Vocabularies (rulings S3 and S6, 2026-12-21)
# ---------------------------------------------------------------------------

#: ``Component`` values.  Extended per producer as a series needs one (ruling
#: S3).  ``total``, ``food`` and ``nonfood`` are stage 1's.  Stage 2 adds the
#: parts the Ethiopia ESS and the Tanzania NPS ship as series of their own:
#: ``rent`` is what a dwelling costs or would cost, paid or imputed, and
#: ``durables`` the yearly use value of durable goods, not their purchase.  The
#: EHCVM producers name the same two in ``ehcvm_conso`` ("Loyer imputee",
#: "Valeur usage BD").  What each producer's ``total`` contains differs: see
#: docs/guide/consumption.md.
COMPONENTS = ("total", "food", "nonfood",
              "food away from home", "education", "utilities", "rent", "durables")
BASES = ("household", "per capita", "per adult equivalent")
#: The keys of ``recall.PERIOD_DAYS`` (a test keeps the two equal; the build
#: does not import ``recall``, so a change there moves no build hash).
PERIODS = ("day", "week", "month", "year")
PRICES = ("nominal", "spatially adjusted", "temporally adjusted",
          "spatially and temporally adjusted", "real")
#: Index levels the melt adds to the wave's own keys.
ADDED_LEVELS = ("Component", "Basis", "Variable")
#: The convention columns.  Each is NA where the producer states nothing, and
#: ``Feature`` keeps them even when a country's are all NA (ruling S1 b).
CONVENTION_COLUMNS = ("Period", "Prices", "PriceBase")


class ConsumptionSpecError(Exception):
    """A series spec, or the frame handed to the melt, does not match."""


class ConsumptionKeyError(Exception):
    """Two different source rows on one household key (GH #2166 rule 2)."""


class ConsumptionJoinError(Exception):
    """The join to ``sample()`` is many-to-many (GH #2166 rule 4)."""


class ConsumptionHarmoniseError(Exception):
    """Two series are equally eligible for one household's harmonised total."""


class ConsumptionRepeatWarning(UserWarning):
    """Exact repeated source rows were dropped (GH #2166 rule 1)."""


# ---------------------------------------------------------------------------
# Build time
# ---------------------------------------------------------------------------

def _check_series(series):
    """Refuse a spec outside the vocabularies.

    *series* maps a source variable to ``(Component, Basis, Period, Prices,
    PriceBase)``; ``None`` is a convention the producer does not state.
    """
    if not series:
        raise ConsumptionSpecError("no series named")
    for var, conv in series.items():
        if not isinstance(conv, tuple) or len(conv) != 5:
            raise ConsumptionSpecError(
                f"{var}: a spec is (Component, Basis, Period, Prices, PriceBase), got {conv!r}")
        component, basis, period, prices, base = conv
        if component not in COMPONENTS:
            raise ConsumptionSpecError(f"{var}: Component {component!r} not in {COMPONENTS}")
        if basis not in BASES:
            raise ConsumptionSpecError(f"{var}: Basis {basis!r} not in {BASES}")
        if period is not None and period not in PERIODS:
            raise ConsumptionSpecError(f"{var}: Period {period!r} not in {PERIODS}")
        if prices is not None and prices not in PRICES:
            raise ConsumptionSpecError(f"{var}: Prices {prices!r} not in {PRICES}")
        if base is not None and not (isinstance(base, str) and base.strip()):
            raise ConsumptionSpecError(f"{var}: PriceBase must be a non-empty string or None")
        if prices == "real" and base is None:
            raise ConsumptionSpecError(
                f"{var}: 'real' means a stated constant-price base; name it in PriceBase")


def melt_aggregates(df, series, *, household_size=None, carry=None):
    """One wave's wide aggregate frame, long by Component x Basis x Variable.

    *df* is the grabbed wave frame, indexed by the wave's own keys (``t``,
    ``i``), one column per source variable.  *series* maps each served
    variable to its conventions (:func:`_check_series`); *household_size*
    names the producer's household-size column; *carry* maps a served column
    name to a source column repeated on each of the household's rows.  Every
    column of *df* must be named by exactly one of the three, so a spec that
    drifts from its ``data_info.yml`` block fails loudly.

    GH #2166: an exact repeated row (index and every column equal) is dropped
    and counted; two DIFFERENT rows on one key raise
    :class:`ConsumptionKeyError`.  A series value that is missing serves no
    row (an absent answer is not a zero).
    """
    _check_series(series)
    carry = dict(carry or {})
    named = list(series) + ([household_size] if household_size else []) + list(carry.values())
    if len(set(named)) != len(named):
        raise ConsumptionSpecError(f"a source column is named twice: {named}")
    missing = [c for c in named if c not in df.columns]
    extra = [c for c in df.columns if c not in named]
    if missing or extra:
        raise ConsumptionSpecError(
            f"spec and frame disagree: missing from the frame {missing}, "
            f"not in the spec {extra}")
    clash = [c for c in carry if c in ("Consumption", "HouseholdSize", "Period",
                                       "Prices", "PriceBase", "Currency") + ADDED_LEVELS]
    if clash:
        raise ConsumptionSpecError(f"a carried column takes a reserved name: {clash}")

    repeats = df.reset_index().duplicated(keep="first").to_numpy()
    if repeats.any():
        warnings.warn(ConsumptionRepeatWarning(
            f"consumption: {int(repeats.sum())} exact repeated source row(s) dropped "
            "(GH #2166 rule 1)"), stacklevel=2)
        df = df[~repeats]
    if df.index.has_duplicates:
        dup = df.index[df.index.duplicated(keep=False)]
        keys = list(dict.fromkeys(dup))[:5]
        raise ConsumptionKeyError(
            f"consumption: {len(dup)} rows on {dup.nunique()} household key(s) differ "
            f"(GH #2166 rule 2 refuses them; first keys {keys})")

    size = (pd.to_numeric(df[household_size], errors="raise").astype("float64")
            if household_size else pd.Series(np.nan, index=df.index, dtype="float64"))
    parts = []
    for var, (component, basis, period, prices, base) in series.items():
        part = pd.DataFrame(
            {"Consumption": pd.to_numeric(df[var], errors="raise").astype("float64")},
            index=df.index)
        part["Period"] = pd.Series(period, index=df.index, dtype="string")
        part["Prices"] = pd.Series(prices, index=df.index, dtype="string")
        part["PriceBase"] = pd.Series(base, index=df.index, dtype="string")
        part["HouseholdSize"] = size
        for out_col, src in carry.items():
            part[out_col] = df[src]
        part = part[part["Consumption"].notna()]
        part = part.assign(Component=component, Basis=basis, Variable=var)
        parts.append(part.set_index(list(ADDED_LEVELS), append=True))
    out = pd.concat(parts)
    out.attrs = dict(df.attrs)
    return out.sort_index()


#: The UEMOA welfare file's household aggregates, identical in all sixteen
#: EHCVM waves held (ledger, stage 1).  Component, Basis and Period are stated
#: by each file's own labels ("Conso annuelle totale / alim. / non alim.
#: menage"); no document held states a price basis, so Prices and PriceBase
#: are NA (ruling S1 (b)).  ``pcexp`` is not served (ruling S2 (a)).
EHCVM_WELFARE = {
    "dtot": ("total", "household", "year", None, None),
    "dali": ("food", "household", "year", None, None),
    "dnal": ("nonfood", "household", "year", None, None),
}
EHCVM_HOUSEHOLD_SIZE = "hhsize"

#: The kinds of evidence a stated convention may rest on (ruling S5,
#: 2026-12-21).  ``derived-from-data`` is an EXACT identity in the producer's
#: own file, tested on the data.  ``inequality`` is a bound the file satisfies:
#: necessary, not sufficient, and not what S5 admits; it may stand only for a
#: ``Basis``, which takes a value, never for a convention column, which is NA
#: where nothing better is known.  ``not-stated`` records a search that found
#: nothing. The two cross-file checks below are limited to the specific
#: series and fields named in tests/test_consumption.py.
EVIDENCE_KINDS = ("variable-label", "documentation", "derived-from-data", "inequality",
                  "annualisation-check", "regional-price-fit", "not-stated")

#: Where each EHCVM convention comes from.  Documentation only: nothing at
#: build time reads it (so it is in no hash); the tests check each statement
#: against the files.
EHCVM_WELFARE_EVIDENCE = {
    "dtot": {"Component, Basis, Period": ("variable-label", "Conso annuelle totale menage"),
             "Prices": ("not-stated",
                        "no held document states it.  The coordinator read the Burkina "
                        "Faso rapport general (171 pp.) and the Basic Information "
                        "Document on 2026-12-22: the BID says only that the file includes "
                        "'a spatial deflator, and a temporal deflator'; the Senegal, Mali "
                        "and Niger catalog pages list no methodology note (ruling S1 (d), "
                        "open)")},
    "dali": {"Component, Basis, Period": ("variable-label", "Conso annuelle alim. menage")},
    "dnal": {"Component, Basis, Period": ("variable-label", "Conso annuelle non alim. menage")},
    "hhsize": {"HouseholdSize": ("variable-label", "Taille menage")},
    "identity": ("derived-from-data", "dtot = dali + dnal, relative error <= 6e-8 in all 16 files"),
}


def ehcvm_welfare(df):
    """The ``consumption`` hook of every EHCVM country (``ehcvm_welfare`` files)."""
    return melt_aggregates(df, EHCVM_WELFARE, household_size=EHCVM_HOUSEHOLD_SIZE)


# ---------------------------------------------------------------------------
# Read time
# ---------------------------------------------------------------------------

#: Framework derivation keys (``lsms_library/derivations.yml``), stamped only by
#: ``consumption(harmonised=True)``.
HARMONISED_KEY = "::consumption::harmonised-total"
ANNUALISED_KEY = "::consumption::annualised"
PER_CAPITA_KEY = "::consumption::per-capita-to-household"
HARMONISE_KEYS = (HARMONISED_KEY, ANNUALISED_KEY, PER_CAPITA_KEY)
#: ``attrs`` key of the harmonised call's per-wave report, ``{country: {t: {...}}}``.
ATTRS_KEY = "consumption_harmonised"


def _is(series, value):
    """``series == value`` as plain bool, NA counting as not equal."""
    return series.eq(value).fillna(False).astype(bool).to_numpy()


def attach_currency(df, country):
    """Add the ``Currency`` column: ``currency.currency_for(country, t)`` per row."""
    from .currency import currency_for
    out = df.copy()
    if "t" in (out.index.names or []):
        t = out.index.get_level_values("t")
    elif "t" in out.columns:
        t = pd.Index(out["t"])
    else:
        t = pd.Index([None] * len(out))
    codes = {w: currency_for(country, None if w is None or pd.isna(w) else str(w))
             for w in pd.unique(t)}
    out["Currency"] = pd.array([codes[w] for w in t], dtype="string")
    return out


def check_join(df, country):
    """GH #2166 rule 4: refuse a many-to-many join to ``sample()``.

    ``sample()`` reaches the v-join already unique on ``(i, t)``, so through
    the framework this holds by construction; the check guards the invariant
    for this table, where a silently doubled household doubles a total.
    """
    if df.index.has_duplicates:
        n = int(df.index.duplicated(keep=False).sum())
        raise ConsumptionJoinError(
            f"{country} consumption: {n} rows share an index after the join to "
            "sample(); the join is many-to-many (GH #2166 rule 4)")
    names = list(df.index.names or [])
    if {"t", "i", "v"} <= set(names):
        keys = df.index.to_frame(index=False)[["t", "i", "v"]].drop_duplicates()
        per = keys.groupby(["t", "i"], dropna=False).size()
        bad = per[per > 1]
        if len(bad):
            raise ConsumptionJoinError(
                f"{country} consumption: {len(bad)} household(s) carry more than one "
                f"v (first {list(bad.index[:5])}); the join to sample() is "
                "many-to-many (GH #2166 rule 4)")


def serve(df, country, *, harmonised=False):
    """The generated ``consumption`` method's read-time step, before ``market=``.

    GH #2166 rule 3 is half reported.  An aggregate whose household ``sample()``
    does not hold is served with ``v`` NA, which ``_finalize_result``'s Site I
    reports (``NullIndexKeyWarning``).  The opposite, a ``sample()`` household
    with no aggregate, is reported by no call: it is counted only in the
    ledger and the CONTENTS entries (0 in every wave of stage 1, some in stage 2).
    """
    if not isinstance(df, pd.DataFrame):
        return df
    check_join(df, country)
    out = attach_currency(df, country)
    # Uganda 2013-14 repeats the count on each native series row so it
    # survives both cache tiers. Read it once, after the wave restriction
    # and before harmonisation can remove every row of the wave (GH #2166).
    drops = None
    if country == "Uganda" and "WaveRepeatsDropped" in out:
        counts = out.pop("WaveRepeatsDropped").dropna().unique()
        if len(counts) > 1:
            raise ConsumptionKeyError("conflicting 2013-14 repeat counts in Uganda consumption")
        drops = int(counts[0]) if len(counts) else 0
    if harmonised:
        out = harmonise(out, country)
    if country == "Uganda":
        key = "Uganda::consumption::exact-repeat-dropped"
        entry = out.attrs.get("derivations", {}).get(country, {}).get(key)
        if entry is not None:
            if drops is not None:
                entry["dropped_rows"] = drops
            elif "t" in df.index.names and "2013-14" not in df.index.get_level_values("t"):
                entry["dropped_rows"] = 0
    return out


def _select(df, country):
    """The rows :func:`harmonise` serves, before any amount is scaled.

    Returns ``(names, household, flat, top, masks)``: ``flat`` is
    ``df.reset_index()``; ``top`` is the chosen rows of ``flat``, indexed by
    their position in *df*, with the rung (``_rung``) and the derivation keys
    each will carry (``_keys``); ``masks`` holds the per-row tests the report
    counts.  The registry's ``inputs`` callables read the same choice, so the
    rows they return are the rows a key was stamped from.
    """
    from .derivations import MULTI_SEP
    from .recall import PERIOD_DAYS

    names = list(df.index.names or [])
    lacking = [n for n in ADDED_LEVELS if n not in names]
    if lacking:
        raise ConsumptionSpecError(f"{country} consumption: no index level(s) {lacking}")
    household = [n for n in names if n not in ADDED_LEVELS]
    if not household:
        raise ConsumptionSpecError(f"{country} consumption: no household index levels")
    flat = df.reset_index()
    n = len(flat)

    period = flat["Period"].astype("string") if "Period" in flat else pd.Series(pd.NA, index=flat.index, dtype="string")
    prices = flat["Prices"].astype("string") if "Prices" in flat else pd.Series(pd.NA, index=flat.index, dtype="string")
    size = (pd.to_numeric(flat["HouseholdSize"], errors="coerce").astype("float64").to_numpy()
            if "HouseholdSize" in flat else np.full(n, np.nan))
    value = pd.to_numeric(flat["Consumption"], errors="coerce").astype("float64").to_numpy()

    known = period.isin(list(PERIOD_DAYS)).fillna(False).astype(bool).to_numpy()
    year = _is(period, "year")
    nominal = _is(prices, "nominal")
    price_ok = prices.isna().to_numpy() | nominal
    total = _is(flat["Component"], "total")
    hh = _is(flat["Basis"], "household")
    pc = _is(flat["Basis"], "per capita")
    size_ok = np.isfinite(size) & (size > 0)
    base = total & price_ok & np.isfinite(value)

    rung = np.full(n, -1)
    rung[base & hh & year] = 0
    rung[base & hh & known & ~year] = 1
    rung[base & pc & known & size_ok] = 2

    cand = flat.loc[rung >= 0].copy()
    cand["_rung"] = rung[rung >= 0]
    # One rank: the first rung with a row wins, and within it a stated
    # ``nominal`` row is preferred to one whose Prices is not stated.  (Ranked
    # apart, the two minima could fall on different rows and serve the
    # household nothing: PR #2262 review, finding 2.)
    cand["_rank"] = 2 * cand["_rung"] + (~nominal[rung >= 0]).astype(int)
    best = cand.groupby(household, dropna=False, sort=False)["_rank"].transform("min")
    top = cand[cand["_rank"] == best].drop(columns="_rank")
    tied = top.duplicated(subset=household, keep=False)
    if tied.any():
        raise ConsumptionHarmoniseError(
            f"{country} consumption: series {sorted(top.loc[tied, 'Variable'].unique())} "
            "are equally eligible for one household's harmonised total")

    keys = []
    for r, p in zip(top["_rung"].to_numpy(), top["Period"].astype(str).to_numpy()):
        k = [HARMONISED_KEY]
        if p != "year":
            k.append(ANNUALISED_KEY)
        if r == 2:
            k.append(PER_CAPITA_KEY)
        keys.append(MULTI_SEP.join(k))
    top["_keys"] = pd.Series(keys, index=top.index, dtype=object)
    masks = {"base": base, "hh": hh, "pc": pc, "known": known, "size_ok": size_ok}
    return names, household, flat, top, masks


def harmonise(df, country):
    """One annual household total in local currency per household.

    Per household (every index level but Component, Basis and Variable), the
    first rung that has an eligible row wins:

    0. a ``(total, household)`` row with ``Period`` ``year``: served as is;
    1. a ``(total, household)`` row with another stated ``Period``: times
       ``PERIOD_DAYS['year'] / PERIOD_DAYS[Period]`` (``::consumption::annualised``);
    2. a ``(total, per capita)`` row with a stated ``Period`` and a positive
       ``HouseholdSize``: times ``HouseholdSize``, and annualised as in 1
       (``::consumption::per-capita-to-household``).

    Only a row whose ``Prices`` is ``nominal`` or not stated is eligible
    (ruling S1 (b)): no deflator is applied or removed, and a row whose
    ``Prices`` is not stated is served with ``Prices`` NA.  Within the winning
    rung a ``nominal`` row is preferred to an unstated one; a ``nominal`` row
    in a later rung never displaces an eligible row in an earlier one.  Two
    rows still equal raise :class:`ConsumptionHarmoniseError`.  Every served
    row carries ``::consumption::harmonised-total``.  A household with no
    eligible row serves none, and is counted in
    ``attrs['consumption_harmonised']``.
    """
    from .derivations import COLUMN, MULTI_SEP, attach as attach_derivations
    from .recall import PERIOD_DAYS

    names, household, flat, top, masks = _select(df, country)
    base, hh, pc = masks["base"], masks["hh"], masks["pc"]
    known, size_ok = masks["known"], masks["size_ok"]

    days = top["Period"].astype(str).map(PERIOD_DAYS).astype("float64").to_numpy()
    factor = PERIOD_DAYS["year"] / days
    scaled = top["Consumption"].astype("float64").to_numpy() * factor
    per_capita = top["_rung"].to_numpy() == 2
    scaled = np.where(per_capita, scaled * top["HouseholdSize"].astype("float64").to_numpy()
                      if "HouseholdSize" in top else np.nan, scaled)

    keys = list(top["_keys"])
    if COLUMN in top and top[COLUMN].notna().any():
        prior = top[COLUMN].astype("string").fillna("").to_numpy()
        keys = [MULTI_SEP.join(x for x in (a, b) if x) for a, b in zip(prior, keys)]

    out = top.drop(columns=["_rung", "_keys"])
    # The native frame's dtypes, so a harmonised row compares to a native one.
    out["Consumption"] = pd.Series(scaled, index=out.index, dtype="float64").astype(
        flat["Consumption"].dtype)
    out["Basis"] = pd.Series(["household"] * len(out), index=out.index,
                             dtype=object).astype(flat["Basis"].dtype)
    out["Period"] = pd.Series(["year"] * len(out), index=out.index, dtype="string").astype(
        flat["Period"].dtype if "Period" in flat else "string")
    out[COLUMN] = pd.array(keys, dtype="string")
    out = out.set_index(names).sort_index()
    out.attrs = {k: v for k, v in df.attrs.items() if k != ATTRS_KEY}

    # The report: per wave, households served by rung and not served by reason.
    # A household is a group of the non-added index levels (v NA included).
    gid = flat.groupby(household, dropna=False, sort=False).ngroup().to_numpy()
    per = pd.DataFrame({
        "gid": gid,
        "t": flat["t"].astype(str).to_numpy() if "t" in flat else "",
        "period_unstated": base & (hh | pc) & ~known,
        "size_invalid": base & pc & known & ~size_ok,
    }).groupby("gid").agg(t=("t", "first"), period_unstated=("period_unstated", "any"),
                          size_invalid=("size_invalid", "any"))
    per["served"] = per.index.isin(gid[top.index.to_numpy()])
    top_t = top["t"].astype(str).to_numpy() if "t" in top else np.full(len(top), "")
    top_rung = top["_rung"].to_numpy()
    top_unstated = (top["Prices"].isna().to_numpy() if "Prices" in top
                    else np.ones(len(top), dtype=bool))
    report: dict[str, dict[str, Any]] = {}
    for w, grp in per.groupby("t", sort=True):
        miss = grp[~grp["served"]]
        period_ns = miss["period_unstated"]
        size_bad = miss["size_invalid"] & ~period_ns
        sel = top_t == w
        report[str(w)] = {
            "households": int(len(grp)),
            "served": int(sel.sum()),
            "as_served": int((top_rung[sel] == 0).sum()),
            "annualised": int((top_rung[sel] == 1).sum()),
            "per_capita_to_household": int((top_rung[sel] == 2).sum()),
            "prices_not_stated": int(top_unstated[sel].sum()),
            "not_served": {
                "period_not_stated": int(period_ns.sum()),
                "household_size_invalid": int(size_bad.sum()),
                "no_eligible_total": int(len(miss) - period_ns.sum() - size_bad.sum()),
            },
        }
    out.attrs[ATTRS_KEY] = {str(country): report}
    attach_derivations(out, str(country), "consumption")
    return out


def unlist_harmonise_entries(df, country, prior):
    """Undo the derivations attach's ``rows: 0`` listing of the harmonise entries.

    Called by ``Country._finalize_result`` right after the attach, on every
    ``consumption`` frame.  Only ``consumption(harmonised=True)`` stamps the
    three keys, and :func:`harmonise` re-attaches the summary itself, so a
    default call must not list them (the GH #2147 purchase-gap pattern).
    """
    from .derivations import ATTRS_KEY as DERIVATIONS_KEY
    record = df.attrs.get(DERIVATIONS_KEY)
    summary = record.get(country) if isinstance(record, dict) else None
    if not isinstance(summary, dict):
        return df
    idle = [k for k in HARMONISE_KEYS
            if k in summary and not (summary[k] or {}).get("rows")]
    if not idle:
        return df
    rest = {k: v for k, v in summary.items() if k not in idle}
    if rest:
        merged = dict(record)
        merged[country] = rest
        df.attrs[DERIVATIONS_KEY] = merged
    elif prior is None:
        df.attrs.pop(DERIVATIONS_KEY, None)
    else:
        df.attrs[DERIVATIONS_KEY] = prior
    return df


def merge_attrs(frames: Iterable[Any]) -> dict[str, dict[str, Any]]:
    """Union the ``consumption_harmonised`` reports for ``Feature()`` assembly."""
    out: dict[str, dict[str, Any]] = {}
    for f in frames:
        got = (getattr(f, "attrs", f) or {}).get(ATTRS_KEY)
        if isinstance(got, Mapping):
            for c, rep in got.items():
                out.setdefault(c, {}).update(rep)
    return out


# ---------------------------------------------------------------------------
# Registry ``inputs`` callables (lsms_library/derivations.yml)
# ---------------------------------------------------------------------------

def _native(country, wave):
    """The served native table, decoded, even inside ``missing_codes.native()``.

    ``derivations.call_inputs`` runs every ``inputs`` callable with missing-value
    decoding off, which is right for a callable that reads raw source files.
    These callables read the served table instead, through the Country API, and
    on a cold or stale root that call BUILDS and caches ``consumption`` and the
    ``sample`` its v-join reads.  Built with decoding off, those parquets were
    written without their missing-code report (``lsms_missing_code_audit``) and
    under the ordinary hash, so nothing rebuilt them: Mali's ``sample()`` lost 6
    reports and Niger's 5 (PR #2262 review, finding 1).  So the flag is reset to
    its default for this call.  The inputs of a harmonised total are the served
    rows, so they are read as the table serves them.
    """
    from . import missing_codes
    from .country import Country
    token = missing_codes._NATIVE.set(False)
    try:
        return Country(country).consumption(waves=[wave] if wave is not None else None)
    finally:
        missing_codes._NATIVE.reset(token)


def harmonised_inputs(country, wave=None):
    """The served native ``total`` rows a harmonised total is chosen from.

    Every candidate, eligible or not: the rule is a choice among them.
    """
    df = _native(country, wave)
    return df[df.index.get_level_values("Component") == "total"]


def _chosen(country, wave, key):
    """The native rows :func:`harmonise` chose and stamped with *key*."""
    from .derivations import MULTI_SEP
    df = harmonised_inputs(country, wave)
    if df.empty:
        return df
    top = _select(df, country)[3]
    stamped = [key in k.split(MULTI_SEP) for k in top["_keys"]]
    keep = np.zeros(len(df), dtype=bool)
    keep[top.index.to_numpy()[np.asarray(stamped, dtype=bool)]] = True
    return df[keep]


def annualised_inputs(country, wave=None):
    """The native rows each annualised harmonised total was scaled from.

    Only the rows :func:`harmonise` chose and annualised: a candidate it did not
    choose, or one it served as stated, was not an input to the scaling (PR
    #2262 review, finding 5: EthiopiaRHS gave 2,736 rows here, ``cons6`` plus
    the ineligible, deflated ``rconspc6``, for 1,368 annualised totals).
    """
    return _chosen(country, wave, ANNUALISED_KEY)


def per_capita_inputs(country, wave=None):
    """The native ``(total, per capita)`` rows each household total was scaled from."""
    return _chosen(country, wave, PER_CAPITA_KEY)
