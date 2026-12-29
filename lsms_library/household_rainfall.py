"""Survey producers' household rainfall summaries (GH #2242).

Some releases carry, beside a household's displaced point, rainfall the
producer computed for the household: an annual total, the total of the wettest
quarter and the ten-day period (dekad) that quarter starts in, for one or more
stated years and for a long-run average.  The table ``household_rainfall``
serves them long, indexed ``(t, i, Period, Window)``.  ``t`` is the survey wave;
``Period`` is the weather year, or ``average``.

Three absences stay apart (design: ``SkunkWorks/household_geovariables.org``):

* a blank in the file is a row with ``Rainfall`` missing;
* a season that does not exist for the household is no row;
* a household that is not in the file is no row.

A field's period and clock are declared by the country, from the file's own
variable label and never from the field's name: in Malawi's files the year in a
name is sometimes the start of the weather year and sometimes its end.

``StartDekad`` is a number, not a whole number: some producers average the
start over years, or over grid cells, and release a fraction.

This module is build code.  A country module that imports it folds it into that
country's cache hashes, so an edit here rebuilds each such country.
"""
from __future__ import annotations

import re
from typing import NamedTuple

import pandas as pd

__all__ = ["AVERAGE", "WINDOWS", "SEARCH_WINDOWS", "CLOCK_STARTS", "LOCATION_BASES",
           "RainfallSeries", "HouseholdRainfallError", "melt_rainfall"]

AVERAGE = "average"
WINDOWS = ("year", "wettest quarter", "second-season wettest quarter")
SEARCH_WINDOWS = ("Jan-Dec", "Jul-Jun", "Jan-Jun", "Jul-Dec")
CLOCK_STARTS = ("January", "July")
#: What the producer's guide says the rainfall was read at, never an inference.
LOCATION_BASES = ("unmodified household location", "anonymised location", "not stated")

_PERIOD = re.compile(r"(\d{4})-(\d{2})/(\d{4})-(\d{2})")


class HouseholdRainfallError(Exception):
    """A declaration, or the frame it is applied to, does not hold.

    Subclasses :class:`Exception` directly, so no fallback that catches the
    generic builtins reads it as a failed build (GH #1546).
    """


class RainfallSeries(NamedTuple):
    """One producer amount and how to read it.

    ``search`` is the window searched: a string where it is the same for every
    household, else a mapping from the household's rainfall regime.  With a
    mapping, a household whose regime is blank gets a blank ``SearchWindow``.
    ``regimes`` names the only regimes the series exists in (``None``: all).
    """
    rainfall: str
    start: str | None
    period: str
    window: str
    search: object
    regimes: tuple | None = None


def _check_series(series, regime):
    if not series:
        raise HouseholdRainfallError("household_rainfall: no series named")
    seen = set()
    for s in series:
        match = _PERIOD.fullmatch(s.period)
        if s.period != AVERAGE:
            months = (int(match[3]) * 12 + int(match[4]) - int(match[1]) * 12 - int(match[2])
                      if match else None)
            if months != 11:
                raise HouseholdRainfallError(
                    f"{s.rainfall}: Period {s.period!r} is neither {AVERAGE!r} nor "
                    "twelve months written YYYY-MM/YYYY-MM")
        if s.window not in WINDOWS:
            raise HouseholdRainfallError(f"{s.rainfall}: Window {s.window!r} not in {WINDOWS}")
        searches = list(s.search.values()) if isinstance(s.search, dict) else [s.search]
        if not set(searches) <= set(SEARCH_WINDOWS):
            raise HouseholdRainfallError(
                f"{s.rainfall}: SearchWindow {searches} not in {SEARCH_WINDOWS}")
        if (s.start is None) != (s.window == "year"):
            raise HouseholdRainfallError(
                f"{s.rainfall}: a quarter names its starting dekad and a year names none")
        if regime is None and (isinstance(s.search, dict) or s.regimes):
            raise HouseholdRainfallError(f"{s.rainfall}: depends on a regime, and none is named")
        if (s.period, s.window) in seen:
            raise HouseholdRainfallError(f"two series are {(s.period, s.window)}")
        seen.add((s.period, s.window))


def _number(df, name):
    try:
        return pd.to_numeric(df[name], errors="raise").astype("Float64")
    except (ValueError, TypeError) as exc:
        raise HouseholdRainfallError(f"{name}: not numeric") from exc


def melt_rainfall(df, series, *, member, location_basis, clock_start,
                  product=None, normal_period=None, regime=None):
    """One release's wide rainfall fields, long by ``Period`` and ``Window``.

    *df* is the grabbed wave frame indexed by ``(t, i)``; its columns must be
    exactly the ones *series* and *regime* name, so a declaration that drifts
    from its ``data_info.yml`` block fails.  *member* is ``catalogue
    number/file``.  *normal_period* is the years the guide gives for the
    average, and is served on the average rows only.
    """
    _check_series(series, regime)
    if location_basis not in LOCATION_BASES:
        raise HouseholdRainfallError(f"LocationBasis {location_basis!r} not in {LOCATION_BASES}")
    if clock_start not in CLOCK_STARTS:
        raise HouseholdRainfallError(f"ClockStart {clock_start!r} not in {CLOCK_STARTS}")
    named = [c for s in series for c in (s.rainfall, s.start) if c] + ([regime] if regime else [])
    if sorted(named) != sorted(df.columns):
        raise HouseholdRainfallError(
            f"{member}: declared and read fields differ: {sorted(set(named) ^ set(df.columns))}")
    if df.index.has_duplicates or any(df.index.get_level_values(n).isna().any()
                                      for n in df.index.names):
        raise HouseholdRainfallError(f"{member}: a household key is blank or repeated")

    kind = pd.Series(pd.NA, index=df.index, dtype="string")
    if regime:
        kind = df[regime].astype("string").str.strip().replace("", pd.NA)

    parts = []
    for s in series:
        rain = _number(df, s.rainfall)
        start = (_number(df, s.start) if s.start
                 else pd.Series(pd.NA, index=df.index, dtype="Float64"))
        if (rain < 0).any():
            raise HouseholdRainfallError(f"{member}/{s.rainfall}: a negative amount")
        dekad = start.dropna()
        if not dekad.between(1, 36).all():
            raise HouseholdRainfallError(f"{member}/{s.start}: a start outside dekads 1-36")
        part = pd.DataFrame({"Rainfall": rain, "StartDekad": start})
        part["ClockStart"] = clock_start
        if isinstance(s.search, dict):
            unknown = sorted(set(kind.dropna()) - set(s.search))
            if unknown:
                raise HouseholdRainfallError(f"{member}/{regime}: undeclared regime {unknown}")
            part["SearchWindow"] = kind.map(s.search)
        else:
            part["SearchWindow"] = s.search
        part["RainfallRegime"] = kind
        part["LocationBasis"] = location_basis
        part["Product"] = product
        part["NormalPeriod"] = normal_period if s.period == AVERAGE else None
        part["SourceMember"] = member
        part["SourceField"] = s.rainfall
        part["Period"], part["Window"] = s.period, s.window
        if s.regimes is not None:
            exists = kind.isin(s.regimes)
            stray = int((~exists & (rain.notna() | start.notna())).sum())
            if stray:
                raise HouseholdRainfallError(
                    f"{member}/{s.rainfall}: {stray} household(s) outside {s.regimes} "
                    "report a season declared not to exist for them")
            part = part[exists]
        parts.append(part)
    out = pd.concat(parts)
    text = [c for c in out.columns if c not in ("Rainfall", "StartDekad")]
    out[text] = out[text].astype("string")
    if regime is None:
        out = out.drop(columns="RainfallRegime")
    out = out.set_index(["Period", "Window"], append=True).sort_index()
    out.attrs = dict(df.attrs)
    return out
