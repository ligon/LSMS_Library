"""Convert nominal local-currency monetary values to a comparable basis.

Phase 2 of currency handling.  Phase 1 (:mod:`lsms_library.currency`) tags
every monetary value with its ISO 4217 code and declares *which* columns are
monetary.  The conversion itself is keyed on =(Country, Date)= -- the country
and the row's interview date, never the currency label -- and divides those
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
matched to the *most recent factor at or before its interview date*
(``merge_asof(direction='backward')``), so a household interviewed in 2019
within a ``2018-19`` wave gets the 2019 factor while one interviewed in 2018
gets 2018 -- per-household, exact, and progressively refinable (drop in monthly
or daily rows and the as-of join prefers them automatically).  Households with
no ``interview_date`` (and the countries lacking that table entirely) fall
back to the wave's nominal date (wave year -> Jan 1), reproducing the
historical behaviour. For Ethiopia 2021–22, an automatically loaded 2014
post-harvest timestamp selects the annual 2022 rate (GH #2221). This choice
of annual factor leaves the recorded date and its warning intact.

Design: =slurm_logs/DESIGN_currency_conversion_2026-06-17.org=.
"""
from __future__ import annotations

import re
import warnings
from functools import lru_cache
from importlib.resources import files

import pandas as pd

from .currency import (
    CURRENCY_LEVEL,
    _all_monetary_columns,
)
from .errors import NumeraireUnavailableWarning
from .local_tools import df_from_orgfile

#: Columns of conversion_factors.org that are not conversion targets.
_NON_TARGET_COLUMNS = frozenset({"Country", "Currency", "Date", "_date", "CPI"})

_FACTORS_TABLE = "conversion_factors"


def _factors_path():
    return files("lsms_library") / "conversion" / "conversion_factors.org"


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


def conversion_targets() -> list[str]:
    """Conversion-target column names available in the factor table."""
    return [c for c in _load_factors().columns if c not in _NON_TARGET_COLUMNS]


def _wave_to_year(wave) -> int | None:
    """First 4-digit calendar year in a wave label ('2005-06' -> 2005)."""
    m = re.search(r"\d{4}", str(wave))
    return int(m.group()) if m else None


@lru_cache(maxsize=None)
def _interview_dates(country: str, waves: tuple[str, ...] | None = None,
                     _strict: bool = False) -> dict:
    """``{(i, t): Timestamp}`` of household interview dates for *country*.

    Loaded from the requested logical waves of ``Country.interview_date()``.
    The selection and strict mode partition this memo. Returns ``{}`` when the country
    has no ``interview_date`` table or it cannot be built (callers then fall
    back to the wave's nominal date).  A household with several visits gets its
    lowest-numbered visit that has a date, chosen by sorting on ``visit``, not
    by the order the table happens to serve.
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
        logger_msg = f"interview_date unavailable for {country!r} ({exc}); " \
                     "falling back to wave-nominal dates"
        warnings.warn(logger_msg)
        return {}


def _query_dates(countries, households, waves, interview_dates) -> list:
    """Per-row as-of query date: interview date if known, else wave -> Jan 1."""
    out = []
    for ctry, hh, wave in zip(countries, households, waves):
        idates = interview_dates.get(ctry, {})
        d = idates.get((str(hh), str(wave))) if hh is not None else None
        if d is None or pd.isna(d):
            yr = _wave_to_year(wave)
            d = pd.Timestamp(yr, 1, 1) if yr is not None else pd.NaT
        out.append(d)
    return out


def _ethiopia_postharvest_factor(factors, target):
    """Return the annual fieldwork rate, even if January rates are added (#2221)."""
    annual = factors["Date"].astype("string").str.strip().str.fullmatch(r"2022(?:\.0+)?")
    values = factors.loc[factors["Country"].eq("Ethiopia") & annual, target]
    if len(values) > 1:
        raise ValueError("Multiple annual Ethiopia conversion factors for 2022")
    return values.iloc[0] if len(values) else pd.NA


def _merge_conversion_proxy(sources):
    """Preserve the Ethiopia rate exception through Feature's country concat."""
    # One conversion target per Feature request, at most one Ethiopia frame.
    for source in sources:
        record = source.get("conversion", {})
        if "annual_proxy" in record:
            return record
    return {}


def convert(df: pd.DataFrame, to: str, *, country: str | None = None,
            columns=None, interview_dates=None) -> pd.DataFrame:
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
        table. Automatic lookup uses the annual 2022 factor for Ethiopia
        2021–22 dates recorded in 2014 (GH #2221). Explicit date maps always
        use the dates supplied by the caller. Pass ``{}`` to force the wave-nominal-date
        fallback (and skip the load -- handy in tests).

    Returns
    -------
    pandas.DataFrame
        A copy with the monetary columns divided by the per-row as-of factor,
        the ``currency`` label set to *to*, and provenance in
        ``attrs['conversion']``.  A row with no factor at or before its query
        date (or a NaN factor cell, e.g. Tajikistan 1999 PPP) becomes ``pd.NA``
        with a warning -- never a silently wrong number.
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

    # Normalise interview_dates to {country: {(i, t): Timestamp}}.
    if interview_dates is None:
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

    qdates = _query_dates(countries, households, waves, idmap)

    # As-of (backward) join: most recent factor at or before each query date.
    factors = _load_factors()
    left = pd.DataFrame({"_c": countries, "_q": pd.to_datetime(qdates),
                         "_pos": range(len(df))})
    right = factors[["Country", "_date", to]].rename(columns={"Country": "_c"})
    right = right.dropna(subset=["_date"]).sort_values("_date")
    valid = left.dropna(subset=["_q"]).sort_values("_q")
    if not valid.empty and not right.empty:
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
    out.attrs["conversion"] = {
        "to": to,
        "source": "lsms_library/conversion/conversion_factors.org",
    }
    if proxy_rows:
        out.attrs["conversion"]["annual_proxy"] = {
            "country": "Ethiopia", "wave": "2021-22", "recorded_year": 2014,
            "factor_year": 2022, "rows": len(proxy_rows),
        }
    return out
