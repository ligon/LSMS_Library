"""Shared rules behind ``plot_labor`` person-days, and their registry keys.

Maintainer rulings of 2026-12-19 and 2026-12-20 make two constructions that
several countries' ``plot_labor`` builders already perform into registered
derivations (``lsms_library/derivations.yml``), stamped country by country:

``::plot_labor::member-day-sum`` (GH #2142, ruling U3)
    ``PersonDays`` is the sum of the day cells of ONE labour question, split
    by member (a family roster) or by category (woman / man / child), with a
    blank cell read as no days and an all-blank row left blank
    (:func:`member_day_sum`, Stata ``egen rowtotal(), missing``).  A question
    with a single day cell is not a sum and is not stamped.

``::plot_labor::gate-zero`` and ``::plot_labor::gate-overruled``
    (GH #2115, ruling A1 / U17 (c) of 2026-12-19; Q1 (b), Q2 (b), Q5, Q6
    and the key names, 2026-12-20)
    A "did this source work on the plot?" question gates its day cells: the
    hire question; in Uganda 2009-10 and 2010-11, the family worker count,
    whose 0 is No; in the Uganda 2019-20 family rosters, each member's own
    answer, over that member's cell (a plot summed from such zeros alone
    carries the key too: Q2, Q6); and in Tanzania, the three family task
    gates, whose No is all three answered No (Q5).  Reported days win: a "No" fills 0 only where every day
    cell it gates is blank, and that 0 carries ``gate-zero``.  A "No"
    followed by a positive day count is served at the reported count and
    carries ``gate-overruled`` (beside ``member-day-sum`` where the count is
    a sum), so the contradiction is counted on every read, from the served
    column itself, in ``attrs['derivations']``.  A "No" followed by recorded
    zeros is served 0 with no gate key: the 0 is reported.  Before the
    rulings the gate won: the row was served 0 and the reported days were
    discarded.  The keys name no source: the ``source`` index level says
    hired or family.  :func:`gate_days`.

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
    "MEMBER_DAY_SUM", "GATE_ZERO", "GATE_OVERRULED",
    "member_day_sum", "gate_days", "derivation_keys", "plot_labor_inputs",
]

MEMBER_DAY_SUM = "::plot_labor::member-day-sum"
GATE_ZERO = "::plot_labor::gate-zero"
GATE_OVERRULED = "::plot_labor::gate-overruled"


def member_day_sum(cells: pd.DataFrame) -> pd.Series:
    """Row sum of one question's day cells, NA where every cell is blank.

    A blank cell contributes nothing (a member or category with no recorded
    days); a row with no recorded cell stays NA rather than becoming 0.  The
    dtype follows the cells (Tanzania's are ``Float64``), so a builder that
    summed this way before keeps its served values bit for bit.
    """
    block = cells.apply(lambda s: pd.to_numeric(s, errors="coerce"))
    return block.sum(axis=1, min_count=1)


def gate_days(cells: pd.DataFrame, said_no, *, raw: pd.DataFrame | None = None):
    """``PersonDays`` under rule (c) (rulings A1 / U17 and Q1), with the two gate masks.

    Parameters
    ----------
    cells
        The day cells one gate question governs, as the country serves them
        (Tanzania clamps each to 0..730 first).
    said_no
        Boolean, aligned to *cells*: the gate question POSITIVELY answered
        "No" (whatever code the survey uses for it).  A missing answer is not
        "No" (GH #1250).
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


def _mask(value, index) -> pd.Series:
    """A boolean mask aligned to *index*: a scalar broadcasts, NA is False."""
    if value is None:
        value = False
    if pd.api.types.is_scalar(value):
        return pd.Series(bool(value), index=index)
    return pd.Series(value, index=index).astype("boolean").fillna(False).astype(bool)


def derivation_keys(served, *, summed=False, gate_zero=None, overruled=None) -> pd.Series:
    """The ``Derivation`` value per row, ``string`` dtype, NA where none applies.

    served
        Boolean Series: the row's ``PersonDays`` is not NA.  No NA row is ever
        keyed: a key would rescue it from ``_finalize_result``'s
        ``dropna(how='all')`` and serve an empty row.
    summed
        Boolean (scalar or mask): ``PersonDays`` is a :func:`member_day_sum`
        of a question with more than one day cell.
    gate_zero, overruled
        From :func:`gate_days`, for a gate on the whole row.  A gate zero
        carries ``gate-zero`` alone (every cell was blank, so nothing was
        summed); an overruled row carries ``gate-overruled``, joined with
        ``member-day-sum`` where *summed*, in :func:`derivations.union_keys`
        order.  A gate on each member of a roster is keyed by the roster's
        builder instead: a plot of gate zeros is also a sum, and carries
        ``gate-zero+member-day-sum`` (Uganda, rulings Q2 and Q6).
    """
    served = pd.Series(served).astype("boolean").fillna(False).astype(bool)
    idx = served.index
    summed, gz, ov = _mask(summed, idx), _mask(gate_zero, idx), _mask(overruled, idx)
    sum_part = served & summed & ~gz
    ov_part = served & ov & ~gz
    out = pd.Series(pd.NA, index=idx, dtype="string")
    out[sum_part] = MEMBER_DAY_SUM
    out[ov_part & ~sum_part] = GATE_OVERRULED
    out[ov_part & sum_part] = f"{GATE_OVERRULED}+{MEMBER_DAY_SUM}"
    out[served & gz] = GATE_ZERO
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
