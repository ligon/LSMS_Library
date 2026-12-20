"""Shared rules behind ``plot_labor`` person-days, and their registry keys.

Two maintainer rulings of 2026-12-19 make two constructions that several
countries' ``plot_labor`` builders already perform into registered
derivations (``lsms_library/derivations.yml``), stamped country by country:

``::plot_labor::member-day-sum`` (GH #2142, ruling U3)
    ``PersonDays`` is the sum of the day cells of ONE labour question, split
    by member (a family roster) or by category (woman / man / child), with a
    blank cell read as no days and an all-blank row left blank
    (:func:`member_day_sum`, Stata ``egen rowtotal(), missing``).  A question
    with a single day cell is not a sum and is not stamped.

``::plot_labor::hire-gate-zero`` and ``::plot_labor::hire-gate-overruled``
    (GH #2115, ruling A1 / U17 (c))
    The "did you hire labour on this plot?" question gates the hired day
    cells.  Reported days win: a "No" fills 0 only where every hired day cell
    is blank, and that 0 carries ``hire-gate-zero``.  A "No" followed by a
    positive day count is served at the reported count and carries
    ``hire-gate-overruled`` (beside ``member-day-sum``), so the contradiction
    is counted on every read, from the served column itself, in
    ``attrs['derivations']``.  Before the ruling the gate won: the row was
    served 0 and the reported days were discarded.  :func:`hire_gate_days`.

The functions here are pure frame operations; reading the survey's cells,
clamping them, and keying the rows to the served index stay in each country's
module.  :func:`plot_labor_inputs` is the entries' ``inputs`` callable: it
dispatches to the country's own ``plot_labor_inputs(wave=None)``.

Cache cost: this module is imported by the country modules that stamp, so it
enters only their ``framework_imports_fingerprint``.
"""
from __future__ import annotations

import pandas as pd

__all__ = [
    "MEMBER_DAY_SUM", "HIRE_GATE_ZERO", "HIRE_GATE_OVERRULED",
    "member_day_sum", "hire_gate_days", "derivation_keys", "plot_labor_inputs",
]

MEMBER_DAY_SUM = "::plot_labor::member-day-sum"
HIRE_GATE_ZERO = "::plot_labor::hire-gate-zero"
HIRE_GATE_OVERRULED = "::plot_labor::hire-gate-overruled"


def member_day_sum(cells: pd.DataFrame) -> pd.Series:
    """Row sum of one question's day cells, NA where every cell is blank.

    A blank cell contributes nothing (a member or category with no recorded
    days); a row with no recorded cell stays NA rather than becoming 0.
    """
    block = cells.apply(lambda s: pd.to_numeric(s, errors="coerce"))
    return block.sum(axis=1, min_count=1).astype("float64")


def hire_gate_days(cells: pd.DataFrame, said_no, *, raw: pd.DataFrame | None = None):
    """Hired ``PersonDays`` under ruling A1 (c), with the two gate masks.

    Parameters
    ----------
    cells
        The hired day cells as the country serves them (Tanzania clamps each
        to 0..730 first).
    said_no
        Boolean, aligned to *cells*: the hire question POSITIVELY answered
        "No".  A missing answer is not "No" (GH #1250).
    raw
        The same cells before any clamp, coerced to numbers.  Blankness and
        positivity are judged on these, so a cell the clamp drops is not
        blank and a "No" beside it is not filled.  Defaults to *cells*.

    Returns
    -------
    (days, gate_zero, overruled)
        ``days``: :func:`member_day_sum` of *cells*, set to 0 where
        ``gate_zero``.  ``gate_zero``: "No" and every raw cell blank.
        ``overruled``: "No" and some raw cell positive; ``days`` keeps the
        reported sum there.  A "No" with recorded zeros (or zeros and blanks)
        is neither: its sum, 0, is the reported value.
    """
    raw = cells if raw is None else raw.apply(lambda s: pd.to_numeric(s, errors="coerce"))
    no = pd.Series(said_no, index=cells.index).astype("boolean").fillna(False).astype(bool)
    days = member_day_sum(cells)
    gate_zero = no & raw.isna().all(axis=1)
    overruled = no & raw.gt(0).any(axis=1)
    return days.mask(gate_zero, 0.0), gate_zero, overruled


def derivation_keys(summed, gate_zero=None, overruled=None) -> pd.Series:
    """The ``Derivation`` value per row, ``string`` dtype, NA where none applies.

    summed
        Boolean: the row's ``PersonDays`` is a non-NA :func:`member_day_sum`
        of a question with more than one day cell.
    gate_zero, overruled
        From :func:`hire_gate_days` (hired rows only).  A gate zero is not a
        sum (every cell was blank) and carries ``hire-gate-zero`` alone; an
        overruled row carries ``hire-gate-overruled+member-day-sum``.
    """
    summed = pd.Series(summed).astype("boolean").fillna(False).astype(bool)
    idx = summed.index
    gz = (pd.Series(False, index=idx) if gate_zero is None
          else pd.Series(gate_zero, index=idx).astype("boolean").fillna(False).astype(bool))
    ov = (pd.Series(False, index=idx) if overruled is None
          else pd.Series(overruled, index=idx).astype("boolean").fillna(False).astype(bool))
    out = pd.Series(pd.NA, index=idx, dtype="string")
    out[summed & ~gz] = MEMBER_DAY_SUM
    out[summed & ov & ~gz] = f"{HIRE_GATE_OVERRULED}+{MEMBER_DAY_SUM}"
    out[gz] = HIRE_GATE_ZERO
    return out


def plot_labor_inputs(country: str, wave: str | None = None) -> pd.DataFrame:
    """``inputs`` callable of the three ``plot_labor`` framework entries.

    Dispatches to ``plot_labor_inputs(wave=None)`` in *country*'s own module
    (``countries/<C>/_/<c>.py``), which returns the raw rows the served
    ``PersonDays`` were computed from -- the gate and every day cell, by their
    original names, indexed to join the served rows.  A country is added to
    the entries' ``countries`` list in the change that defines that reader and
    stamps its rows; ``derivations.call_inputs`` refuses any other.
    """
    from .derivations import resolve_callable
    module = str(country).replace(" ", "_").lower()
    spec = f"lsms_library.countries.{country}._.{module}:plot_labor_inputs"
    return resolve_callable(spec)(wave)
