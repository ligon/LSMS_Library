"""Convert nominal local-currency monetary values to a comparable basis.

Phase 2 of currency handling.  Phase 1 (:mod:`lsms_library.currency`) tags
every monetary value with its ISO 4217 code and declares *which* columns are
monetary.  The conversion itself is keyed on =(Country, Date)= -- the country
and the row's query date, never the currency label -- and divides those
columns by the looked-up factor, relabelling the =currency= level to the
target basis.

The factor table is the pure org-table
=lsms_library/conversion/conversion_factors.org= (read via
:func:`df_from_orgfile`).  Every factor column is "LCU per target unit", so

    converted = nominal_LCU / factor.

The base year is encoded in the column name (e.g. ``PPP-2017`` already bakes in
the local-CPI deflation), so :func:`convert` is a single division with no
``base=``/``deflator=`` knobs -- a new base year is a new column.

**Time matching is dynamic / as-of.**  The factor table's ``Date`` column is an
ISO-8601 partial date at any resolution (``2019``, ``2019-08``, ``2019-08-15``),
resolved to the start of the period (``2019`` -> ``2019-01-01``).  Each row is
matched to the *most recent factor at or before its query date*
(``merge_asof(direction='backward')``), resolved by a four-step precedence:

1. ``interview_date`` -- the household's served interview date;
2. ``row_date`` -- per-table collection-date columns declared under
   ``Conversion Dates:`` in ``lsms_library/data_info.yml`` (e.g. ``Year`` and
   ``Month`` on ``market_prices``, GH #2334);
3. ``fieldwork_midpoint`` -- with automatic lookup (``interview_dates=None``),
   the median of the wave's eligible interviews or the midpoint of its
   documented window in ``lsms_library/conversion/fieldwork_windows.yml``.
   A request without household identifiers in that wave skips the
   interview lookup and can use the documented midpoint directly (#2197).
4. ``wave_nominal`` -- 1 January of the wave's first year (passing
   ``interview_dates={}`` skips automatic household lookup and fieldwork
   midpoints, falling back directly to ``wave_nominal`` after ``row_date``).

``attrs['conversion']['date_sources']`` counts rows entering conversion
before subsequent aggregation or wave selection.
Automatic Ethiopia 2021–22 interview dates in 2014 select the annual 2022 factor (#2221).

Design: =slurm_logs/DESIGN_currency_conversion_2026-06-17.org=.
"""
from __future__ import annotations

import copy
import re
import warnings
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from importlib.resources import files
from typing import Any, Mapping

import numpy as np
import pandas as pd
import yaml

from .currency import (
    CURRENCY_LEVEL,
    _all_monetary_columns,
    _load_data_info,
)
from .errors import NumeraireUnavailableWarning
from .local_tools import df_from_orgfile

#: ``df.attrs`` key carrying currency-conversion provenance.
ATTRS_KEY = "conversion"

#: Ordered partition of row query-date sources in ``attrs['conversion']['date_sources']``.
DATE_SOURCES: tuple[str, ...] = (
    "interview_date",
    "row_date",
    "fieldwork_midpoint",
    "wave_nominal",
)

#: Columns of conversion_factors.org that are not conversion targets.
_NON_TARGET_COLUMNS = frozenset({"Country", "Currency", "Date", "_date", "CPI"})

_FACTORS_TABLE = "conversion_factors"

_ACTIVE_TABLE: ContextVar[str | None] = ContextVar("lsms_conversion_table", default=None)


@contextmanager
def _conversion_table(table: str | None):
    """Bind the active table name across ``Country`` ``numeraire=`` conversion."""
    token = _ACTIVE_TABLE.set(table)
    try:
        yield
    finally:
        _ACTIVE_TABLE.reset(token)


def _factors_path():
    return files("lsms_library") / "conversion" / "conversion_factors.org"


def _fieldwork_windows_path():
    return files("lsms_library") / "conversion" / "fieldwork_windows.yml"


def _parse_date(v) -> pd.Timestamp:
    """ISO-8601 partial date -> start-of-period Timestamp.

    ``2019`` -> 2019-01-01, ``2019-08`` -> 2019-08-01, ``2019-08-15`` -> that
    day.  Accepts ints (a pure-year column read by df_from_orgfile becomes
    int64) and strings; returns ``NaT`` for blanks.
    """
    s = str(v).strip()
    if s in ("", "nan", "None", "<NA>", "---", "NaT"):
        return pd.NaT
    if re.fullmatch(r"\d+(\.0+)?", s):                 # '2019' or '2019.0'
        return pd.Timestamp(int(s.split(".")[0]), 1, 1)
    parts = s.split("-")
    if len(parts) == 2:                                # YYYY-MM
        return pd.Timestamp(int(parts[0]), int(parts[1]), 1)
    return pd.Timestamp(s)                             # YYYY-MM-DD


@lru_cache(maxsize=1)
def _load_factors() -> pd.DataFrame:
    """The conversion-factor table with a parsed ``_date`` (period start)."""
    df = df_from_orgfile(str(_factors_path()), name=_FACTORS_TABLE)
    df["_date"] = df["Date"].map(_parse_date)
    return df.dropna(subset=["_date"]).sort_values("_date").reset_index(drop=True)


@lru_cache(maxsize=1)
def _load_fieldwork_windows() -> dict[tuple[str, str], dict[str, Any]]:
    """Curated ``{(country, wave): {'start': Timestamp, 'end': Timestamp, 'midpoint': Timestamp, 'evidence': str}}``."""
    path = _fieldwork_windows_path()
    with path.open("r", encoding="utf-8") as f:
        raw = yaml.safe_load(f) or {}
    block = raw.get("Fieldwork Windows", {}) if isinstance(raw, dict) else {}
    out: dict[tuple[str, str], dict[str, Any]] = {}
    if not isinstance(block, dict):
        return out
    for ctry, waves in block.items():
        if not isinstance(waves, dict):
            continue
        for wave, entry in waves.items():
            if not isinstance(entry, dict):
                continue
            start = _parse_date(entry.get("start"))
            end = _parse_date(entry.get("end"))
            evidence = str(entry.get("evidence") or "").strip()
            if pd.isna(start) or pd.isna(end) or start > end or not evidence:
                raise ValueError(
                    f"Invalid fieldwork_windows.yml entry for ({ctry!r}, {wave!r})"
                )
            midpoint = start + (end - start) / 2
            out[(str(ctry), str(wave))] = {
                "start": start,
                "end": end,
                "midpoint": midpoint,
                "evidence": evidence,
            }
    return out


def conversion_targets() -> list[str]:
    """Conversion-target column names available in the factor table."""
    return [c for c in _load_factors().columns if c not in _NON_TARGET_COLUMNS]


def _wave_to_year(wave) -> int | None:
    """First 4-digit calendar year in a wave label ('2005-06' -> 2005)."""
    m = re.search(r"\d{4}", str(wave))
    return int(m.group()) if m else None


def _wave_year_bounds(wave) -> tuple[int, int] | None:
    """Inclusive ``(first_year, last_year)`` implied by a wave label."""
    s = str(wave)
    m = re.search(r"(\d{4})(?:[-/](\d{4}|\d{2})(?!\d))?", s)
    if not m:
        return None
    first = int(m.group(1))
    tail = m.group(2)
    if not tail:
        return (first, first)
    if len(tail) == 4:
        last = int(tail)
    else:
        last = (first // 100) * 100 + int(tail)
        if last < first:
            last += 100
    return (first, max(first, last))


def _conversion_date_spec(table: str | None) -> dict[str, str] | None:
    """Per-table row-date column mapping declared under ``Conversion Dates:``."""
    if not table or not isinstance(table, str):
        return None
    spec = _load_data_info().get("Conversion Dates", {}).get(table)
    return dict(spec) if isinstance(spec, dict) else None


def _extract_row_dates(
    df: pd.DataFrame, table: str | None, waves: list[str] | None = None
) -> list[pd.Timestamp | None] | None:
    """Per-row collection ``Timestamp`` from declared table columns, or ``None``."""
    spec = _conversion_date_spec(table)
    if spec is None:
        return None
    year_col = spec.get("year")
    if not year_col or year_col not in df.columns:
        return None
    years = pd.to_numeric(df[year_col], errors="coerce").to_numpy(
        dtype="float64", na_value=np.nan
    )
    month_col = spec.get("month")
    months = (
        pd.to_numeric(df[month_col], errors="coerce").to_numpy(
            dtype="float64", na_value=np.nan
        )
        if (month_col and month_col in df.columns)
        else None
    )
    day_col = spec.get("day")
    days = (
        pd.to_numeric(df[day_col], errors="coerce").to_numpy(
            dtype="float64", na_value=np.nan
        )
        if (day_col and day_col in df.columns)
        else None
    )

    bounds_cache: dict[str, tuple[int, int] | None] = {}
    ts_cache: dict[tuple[int, int, int], pd.Timestamp] = {}
    out: list[pd.Timestamp | None] = []
    n = len(df)
    for idx in range(n):
        yv = years[idx]
        if not np.isfinite(yv):
            out.append(None)
            continue
        yr = int(yv)
        if yr != yv or yr < 1900 or yr > 2100:
            out.append(None)
            continue
        if waves is not None:
            w = waves[idx]
            if w not in bounds_cache:
                bounds_cache[w] = _wave_year_bounds(w)
            wb = bounds_cache[w]
            if wb is not None and not (wb[0] - 5 <= yr <= wb[1] + 5):
                out.append(None)
                continue
        mo = 1
        if months is not None:
            mv = months[idx]
            if np.isfinite(mv):
                mi = int(mv)
                if mi == mv and 1 <= mi <= 12:
                    mo = mi
        dy = 1
        if days is not None:
            dv = days[idx]
            if np.isfinite(dv):
                di = int(dv)
                if di == dv and 1 <= di <= 31:
                    dy = di
        key = (yr, mo, dy)
        ts = ts_cache.get(key)
        if ts is None:
            try:
                ts = pd.Timestamp(yr, mo, dy)
            except ValueError:
                ts = pd.Timestamp(yr, mo, 1)
            ts_cache[key] = ts
        out.append(ts)
    return out


def _wave_midpoints(
    countries: list[str],
    waves: list[str],
    idmap: Mapping[str, Mapping[tuple[str, str], pd.Timestamp]],
) -> dict[tuple[str, str], pd.Timestamp]:
    """Return median eligible dates or the documented midpoints by country and wave.

    Allow 62 days on either side of a documented window. For other waves
    allow the adjacent calendar years. These limits only filter the dates
    entering a median. A household's recorded timestamp still has priority.
    """
    curated = _load_fieldwork_windows()
    by_wave: dict[tuple[str, str], list[pd.Timestamp]] = {}
    for ctry, cmap in idmap.items():
        if not cmap:
            continue
        for (_hh, wave), ts in cmap.items():
            if ts is None or pd.isna(ts):
                continue
            ts = pd.Timestamp(ts)
            entry = curated.get((ctry, wave))
            if entry is not None:
                lo = entry["start"] - pd.Timedelta(days=62)
                hi = entry["end"] + pd.Timedelta(days=62, hours=23, minutes=59, seconds=59)
                if not (lo <= ts <= hi):
                    continue
            else:
                bounds = _wave_year_bounds(wave)
                if bounds is not None:
                    lo = pd.Timestamp(max(1, bounds[0] - 1), 1, 1)
                    hi = pd.Timestamp(min(9999, bounds[1] + 1), 12, 31, 23, 59, 59, 999999)
                    if not (lo <= ts <= hi):
                        continue
            by_wave.setdefault((ctry, wave), []).append(ts)

    midpoints: dict[tuple[str, str], pd.Timestamp] = {}
    for key, stamps in by_wave.items():
        stamps.sort()
        n = len(stamps)
        if n % 2 == 1:
            midpoints[key] = stamps[n // 2]
        else:
            lo, hi = stamps[n // 2 - 1], stamps[n // 2]
            midpoints[key] = lo + (hi - lo) / 2

    for key in set(zip(countries, waves)):
        if key not in midpoints and key in curated:
            midpoints[key] = curated[key]["midpoint"]
    return midpoints


@lru_cache(maxsize=None)
def _interview_dates(country: str, waves: tuple[str, ...] | None = None,
                     _strict: bool = False) -> dict:
    """``{(i, t): Timestamp}`` of household interview dates for *country*.

    Loaded from the requested logical waves of ``Country.interview_date()``.
    The selection and strict mode partition this memo. Returns ``{}`` when the country
    has no ``interview_date`` table or it cannot be built (callers then fall
    back to the wave's fieldwork-midpoint or nominal date).  A household with
    several visits gets its lowest-numbered visit that has a date, chosen by
    sorting on ``visit``, not by the order the table happens to serve.
    """
    try:
        from . import Country
        c = Country(country, preload_panel_ids=False)
        if "interview_date" not in c.data_scheme:
            return {}
        if waves is None:
            idf = c.interview_date()
        else:
            from .country import _conversion_date_lookup
            requested = set(waves)
            selected = [w for w in c.waves if str(w) in requested]
            if not selected:
                return {}
            with _conversion_date_lookup(c):
                idf = c.interview_date(waves=selected)
        if not isinstance(idf, pd.DataFrame) or idf.empty:
            return {}
        flat = idf.reset_index()
        datecol = next((col for col in ("Int_t", "int_t")
                        if col in flat.columns), None)
        if datecol is None:
            datecol = next((col for col in flat.columns
                            if pd.api.types.is_datetime64_any_dtype(flat[col])), None)
        if datecol is None or "i" not in flat.columns or "t" not in flat.columns:
            return {}
        flat = flat.dropna(subset=[datecol])
        if "visit" in flat.columns:
            # The first visit by rule.  drop_duplicates keeps the first row, and
            # without the sort that was visit 1 only because melt_visit_intervals
            # concatenates the visits in order.
            flat = flat.sort_values("visit", kind="stable")
        flat = flat.drop_duplicates(subset=["i", "t"])
        # Read the column, not a namedtuple field: itertuples() renames a column
        # that is not an identifier, so 'Interview start' raised AttributeError
        # here and seven countries converted on nominal dates (GH #1585).
        return {(str(i), str(t)): pd.Timestamp(d)
                for i, t, d in zip(flat["i"], flat["t"], flat[datecol])}
    except Exception as exc:  # noqa: BLE001 -- best-effort; fall back to wave dates
        from .datetime_parse import DatetimeParseError
        from .errors import LostWaveError
        if isinstance(exc, (DatetimeParseError, LostWaveError)):
            # A strict date error or an entire lost wave must reach the
            # caller. Nominal dates would change the conversion (#1045, #1748).
            raise
        curated = _load_fieldwork_windows()
        covered = {w for c_name, w in curated if c_name == country}
        requested = None if waves is None else set(map(str, waves))
        if not covered or (requested is not None and requested.isdisjoint(covered)):
            fallback_kind = "wave-nominal"
        elif requested is not None and requested <= covered:
            fallback_kind = "fieldwork-midpoint"
        else:
            fallback_kind = "fieldwork-midpoint where documented, otherwise wave-nominal"
        logger_msg = (
            f"interview_date unavailable for {country!r} ({exc}); "
            f"falling back to {fallback_kind} dates"
        )
        warnings.warn(logger_msg)
        return {}


def _query_dates(
    countries,
    households,
    waves,
    interview_dates,
    *,
    row_dates=None,
    midpoints=None,
    return_sources: bool = False,
):
    """Per-row as-of query date across the four-step date precedence ladder."""
    out = []
    counts = {k: 0 for k in DATE_SOURCES}
    rdates = row_dates if row_dates is not None else [None] * len(countries)
    mids = midpoints or {}
    for ctry, hh, wave, rdate in zip(countries, households, waves, rdates):
        idates = interview_dates.get(ctry, {})
        has_hh = hh is not None and not (pd.api.types.is_scalar(hh) and pd.isna(hh))
        d = idates.get((str(hh), str(wave))) if has_hh else None
        if d is not None and not pd.isna(d):
            out.append(d)
            counts["interview_date"] += 1
            continue
        if rdate is not None and not pd.isna(rdate):
            out.append(rdate)
            counts["row_date"] += 1
            continue
        mid = mids.get((ctry, wave))
        if mid is not None and not pd.isna(mid):
            out.append(mid)
            counts["fieldwork_midpoint"] += 1
            continue
        yr = _wave_to_year(wave)
        out.append(pd.Timestamp(yr, 1, 1) if yr is not None else pd.NaT)
        counts["wave_nominal"] += 1
    if return_sources:
        return out, counts
    return out


def _ethiopia_postharvest_factor(factors, target):
    """Return the annual fieldwork rate, even if January rates are added (#2221)."""
    annual = factors["Date"].astype("string").str.strip().str.fullmatch(r"2022(?:\.0+)?")
    values = factors.loc[factors["Country"].eq("Ethiopia") & annual, target]
    if len(values) > 1:
        raise ValueError("Multiple annual Ethiopia conversion factors for 2022")
    return values.iloc[0] if len(values) else pd.NA


def merge_attrs(sources) -> dict[str, Any]:
    """Merge per-country ``attrs['conversion']`` records across ``Feature`` concat."""
    records = [
        (s.attrs.get(ATTRS_KEY) if isinstance(s, pd.DataFrame) else s.get(ATTRS_KEY))
        for s in sources
    ]
    records = [r for r in records if isinstance(r, Mapping) and r]
    if not records:
        return {}
    targets = {r["to"] for r in records if "to" in r}
    if len(targets) > 1:
        raise ValueError(
            f"Cannot merge conversion records with distinct target numeraires: {sorted(targets)}"
        )
    first = records[0]
    merged: dict[str, Any] = {}
    if "to" in first:
        merged["to"] = first["to"]
    if "source" in first:
        merged["source"] = first["source"]
    totals = {k: 0 for k in DATE_SOURCES}
    saw_dates = False
    for r in records:
        ds = r.get("date_sources")
        if isinstance(ds, Mapping):
            saw_dates = True
            for k in DATE_SOURCES:
                totals[k] += int(ds.get(k, 0))
    if saw_dates:
        merged["date_sources"] = totals
    proxy: dict[str, Any] = {}
    for r in records:
        ap = r.get("annual_proxy")
        if isinstance(ap, Mapping):
            for c_name, c_rec in ap.items():
                proxy[c_name] = copy.deepcopy(c_rec)
    if proxy:
        merged["annual_proxy"] = proxy
    return merged


def convert(df: pd.DataFrame, to: str, *, country: str | None = None,
            columns=None, interview_dates=None,
            table: str | None = None) -> pd.DataFrame:
    """Convert the monetary columns of *df* to the *to* basis (as-of by date).

    Parameters
    ----------
    df : pandas.DataFrame
        A finalized (phase-1-labelled) frame with a ``t`` (wave) index level.
    to : str
        A conversion target -- a column of ``conversion_factors.org``
        (e.g. ``'FX'``, ``'PPP-2017'``, ``'USD-real-2017'``).
    country : str, optional
        The country, when *df* has no ``country`` index level (single-country
        frames).  Falls back to ``df.attrs['country']``.
    columns : iterable of str, optional
        Monetary columns to scale.  Defaults to the columns of *df* that are
        known monetary names (see :func:`currency._all_monetary_columns`).
    interview_dates : mapping, optional
        ``{country: {(i, t): Timestamp}}`` (or a flat ``{(i, t): Timestamp}``)
        of household interview dates. Defaults to auto-loading the logical
        waves represented by household rows in each country's ``interview_date``
        table and enabling fieldwork-midpoint fallbacks (GH #2197). Pass ``{}``
        to skip automatic household lookup and fieldwork midpoints, falling
        back after any declared ``row_date`` directly to ``wave_nominal``
        (handy in tests).
        For Ethiopia 2021–22, an automatic 2014 date selects the annual
        factor for 2022 (#2221). Explicit date maps retain the supplied dates.
    table : str, optional
        Harmonized table name (e.g. ``'market_prices'``), enabling declared
        per-table row collection-date columns from ``Conversion Dates:`` in
        ``lsms_library/data_info.yml`` (GH #2334). Automatically bound on
        ``Country(...).<table>(numeraire=...)`` and ``Feature(...)(numeraire=...)``.

    Returns
    -------
    pandas.DataFrame
        A copy with the monetary columns divided by the per-row as-of factor,
        the ``currency`` label set to *to*, and provenance (including
        ``date_sources`` counts) in ``attrs['conversion']``.  A row with no
        factor at or before its query date (or a NaN factor cell, e.g.
        Tajikistan 1999 PPP) becomes ``pd.NA`` with a warning -- never a
        silently wrong number.
    """
    if not isinstance(df, pd.DataFrame) or df.empty:
        return df

    targets = conversion_targets()
    if to not in targets:
        raise ValueError(f"Unknown conversion target {to!r}; available: {targets}")

    names = list(df.index.names)
    if "t" not in names:
        raise ValueError("convert() needs a 't' (wave) index level")

    if columns is None:
        columns = _all_monetary_columns()
    money = [c for c in df.columns if c in set(columns)]
    if not money:
        # A pooled frame's country index takes precedence over either hint.
        origin = country if country is not None else df.attrs.get("country")
        where = f" for {origin}" if "country" not in names and origin is not None else ""
        warnings.warn(
            f"convert(to={to!r}): no monetary columns found in frame{where}. "
            "Amounts and currency labels are unchanged.",
            NumeraireUnavailableWarning, stacklevel=2,
        )
        return df

    # Per-row country.
    if "country" in names:
        countries = [str(c) for c in df.index.get_level_values("country")]
    else:
        ctry = country if country is not None else df.attrs.get("country")
        if ctry is None:
            raise ValueError(
                "convert() cannot determine the country: pass country=, or use "
                "a frame with a 'country' index level / df.attrs['country']."
            )
        countries = [str(ctry)] * len(df)

    waves = [str(w) for w in df.index.get_level_values("t")]
    households = (list(df.index.get_level_values("i")) if "i" in names
                  else [None] * len(df))

    effective_table = table if table is not None else _ACTIVE_TABLE.get()
    row_dates = _extract_row_dates(df, effective_table, waves=waves)

    # Normalise interview_dates to {country: {(i, t): Timestamp}}.
    auto_dates = interview_dates is None
    if auto_dates:
        from .datetime_parse import _date_strict
        selections = {}
        for c, h, w in zip(countries, households, waves):
            if pd.api.types.is_scalar(h) and pd.isna(h):
                continue
            selections.setdefault(c, set()).add(w)
        strict = _date_strict()
        idmap = {c: _interview_dates(c, tuple(sorted(selected)), strict)
                 for c, selected in selections.items()}
    elif interview_dates and not isinstance(next(iter(interview_dates)), str):
        idmap = {c: dict(interview_dates) for c in set(countries)}  # flat (i,t) map
    else:
        idmap = dict(interview_dates)

    midpoints = _wave_midpoints(countries, waves, idmap) if auto_dates else None
    qdates, date_sources = _query_dates(
        countries,
        households,
        waves,
        idmap,
        row_dates=row_dates,
        midpoints=midpoints,
        return_sources=True,
    )

    # As-of (backward) join: most recent factor at or before each query date.
    factors = _load_factors()
    left = pd.DataFrame({"_c": countries, "_q": pd.to_datetime(qdates),
                         "_pos": range(len(df))})
    right = factors[["Country", "_date", to]].rename(columns={"Country": "_c"})
    right = right.dropna(subset=["_date"]).sort_values("_date")
    valid = left.dropna(subset=["_q"]).sort_values("_q")
    if not valid.empty and not right.empty:
        # merge_asof requires identical time units. Liberia supplies seconds
        # on a cold read and milliseconds from Parquet. Factor period starts
        # are exact at either resolution. Leave query instants untouched.
        if right["_date"].dt.unit != valid["_q"].dt.unit:
            right["_date"] = right["_date"].dt.as_unit(
                valid["_q"].dt.unit, round_ok=False)
        merged = pd.merge_asof(valid, right, left_on="_q", right_on="_date",
                               by="_c", direction="backward")
        fac_by_pos = dict(zip(merged["_pos"], merged[to]))
    else:
        fac_by_pos = {}

    # GH #2221. Only the post-harvest fieldwork year is known. Keep the
    # interview-date memo, strict checks and all caller-supplied dates intact.
    proxy_rows = set()
    if interview_dates is None and "Ethiopia" in idmap:
        proxy_rows = set(left.index[left["_c"].eq("Ethiopia")
                                    & (pd.Index(waves) == "2021-22")
                                    & left["_q"].dt.year.eq(2014)])
        if proxy_rows:
            annual = _ethiopia_postharvest_factor(factors, to)
            fac_by_pos.update(dict.fromkeys(proxy_rows, annual))

    factor_vals = [fac_by_pos.get(p, pd.NA) for p in range(len(df))]
    factor = pd.Series(pd.array([v if pd.notna(v) else pd.NA for v in factor_vals],
                                dtype="Float64"), index=df.index)

    n_missing = int(factor.isna().sum())
    if n_missing:
        missing = set()
        for p, (c, q, f) in enumerate(zip(countries, qdates, factor_vals)):
            if pd.isna(f):
                year = q.year if pd.notna(q) else None
                missing.add((c, 2022 if p in proxy_rows else year))
        examples = sorted(missing, key=lambda pair: (pair[0], pair[1] or 0))[:5]
        warnings.warn(
            f"convert(to={to!r}): no factor for {n_missing} row(s) at/before "
            f"their query date -> NA; e.g. {examples}"
        )

    saved_attrs = dict(df.attrs)
    out = df.copy()
    for col in money:
        out[col] = out[col] / factor

    # Relabel the basis: prefer the existing currency representation.
    if CURRENCY_LEVEL in names:
        out = out.rename(index={c: to for c in
                               out.index.get_level_values(CURRENCY_LEVEL).unique()},
                         level=CURRENCY_LEVEL)
    else:
        out[CURRENCY_LEVEL] = to

    out.attrs = saved_attrs
    out.attrs[ATTRS_KEY] = {
        "to": to,
        "source": "lsms_library/conversion/conversion_factors.org",
        "date_sources": date_sources,
    }
    if proxy_rows:
        out.attrs["conversion"]["annual_proxy"] = {
            "country": "Ethiopia", "wave": "2021-22", "recorded_year": 2014,
            "factor_year": 2022, "rows": len(proxy_rows),
        }
    return out
