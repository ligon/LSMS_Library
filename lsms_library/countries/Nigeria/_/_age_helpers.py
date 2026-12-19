"""Shared Age post-processor for Nigeria pp/ph wave scripts (#179).

Nigeria GHS-Panel waves use the script path (one ``_/household_roster.py``
per wave that emits a parquet via ``materialize: make``).  This helper
adopts ``age_handler`` so each wave script can:

  * extract a (possibly partial) date-of-birth triplet alongside Age,
  * concatenate the post-planting and post-harvest rounds,
  * call ``apply_age_handler(df, ...)`` to reduce the [age, d, m, y]
    columns to a single ``Age`` series via
    :func:`lsms_library.local_tools.age_handler`.

These scripts supply a nominal interview year, not an interview date.
A usable reported age therefore takes precedence. Birth year is used only
for the existing nominal-year fallback. Day and month are not operands in
that calculation, even when the roster source records them.

Filename starts with an underscore so the country-level
formatting-function loader (which checks ``nigeria.py`` and
``mapping.py``) ignores it.

GH #179.
"""
from __future__ import annotations

import pandas as pd
import lsms_library.local_tools as tools


def _coerce_int(x, lo, hi):
    if pd.isna(x):
        return None
    try:
        v = int(float(x))
    except (TypeError, ValueError, OverflowError):
        return None
    return v if lo <= v <= hi else None


def _clean_age(x):
    return _coerce_int(x, 0, 130)


def _clean_year(x):
    """Year-of-birth: drop sentinel 9999 / DK and out-of-range."""
    return _coerce_int(x, 1900, 2030)


def apply_age_handler(df, *, age_col='Age', day_col=None, month_col=None,
                     year_col=None, interview_year):
    """Compute ``df['Age']`` via ``age_handler`` and drop the DOB columns.

    Parameters
    ----------
    df : pd.DataFrame
        Output of the concatenated planting and harvest rosters.
    age_col : str
        Column name holding the reported age in completed years.
    day_col, month_col, year_col : str | None
        Birth component columns to drop after deriving Age. Only the
        year column, if given, is read by this year-only calculation.
    interview_year : int
        Calendar year that anchors the wave (e.g. ``2010`` for 2010-11);
        used by ``age_handler`` for the year-math fallback when the DOB
        is missing.

    Returns
    -------
    pd.DataFrame
        Same as ``df`` with ``age_col`` overwritten and the DOB columns
        dropped.
    """
    def _row(row):
        a = _clean_age(row[age_col]) if age_col in df.columns else None
        y = _clean_year(row[year_col]) if year_col else None
        return tools.age_handler(age=a, y=y, interview_year=interview_year)

    df = df.copy()
    df[age_col] = df.apply(_row, axis=1)
    to_drop = [c for c in [day_col, month_col, year_col]
               if c and c in df.columns and c != age_col]
    if to_drop:
        df = df.drop(columns=to_drop)
    return df
