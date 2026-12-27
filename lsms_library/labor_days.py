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
    whose 0 is No; in Nigeria and Ethiopia, the hired and exchange worker
    counts, likewise (:func:`nobody_worked`; keys only, GH #2142); in the Uganda 2019-20 family rosters, each member's own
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

Builders that sum several LINES onto one served row (passages, phases, a
repeated parcel) key each line with :func:`line_keys` and the summed row with
:func:`union_line_keys` (Mali, Burkina Faso, Niger; GH #2142, 2026-12-21).

Cache cost: this module is imported by the country modules that stamp, so it
enters only their ``framework_imports_fingerprint``, and only through the
closure of the names each one imports: a function added here moves no country
that does not import it.
"""
from __future__ import annotations

import pandas as pd

__all__ = [
    "MEMBER_DAY_SUM", "GATE_ZERO", "GATE_OVERRULED",
    "member_day_sum", "gate_days", "derivation_keys", "plot_labor_inputs",
    "line_keys", "union_line_keys",
    "WORKERS_TIMES_DAYS", "workers_times_days", "said_no_beside",
    "WEEKS_TIMES_DAYS", "weeks_times_days", "ehcvm_labor_inputs", "nobody_worked",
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


#: Registry key of the a x b construction (ruling G9 Q1, 2026-12-20): Mali,
#: Burkina Faso and Niger.  A new name: the three existing keys, which
#: Tanzania's and Uganda's builders import, are untouched.
WORKERS_TIMES_DAYS = "::plot_labor::workers-times-days"


def workers_times_days(workers, days) -> pd.Series:
    """Person-days of a grid of worker categories: the sum of a x b.

    *workers* (a, the head count) and *days* (b, read as days per worker)
    are frames of the same shape, one column per category (and phase or
    passage), aligned by POSITION; the result is indexed like *workers*.  A
    category whose a or b is blank contributes nothing, and a row with no
    such pair is NA (``min_count=1``), as the builders serve it.  The function of
    ``::plot_labor::workers-times-days``; the builders compute the same sum
    in their own code, which this reproduces.
    """
    nan = float("nan")
    a = pd.DataFrame(workers).apply(pd.to_numeric, errors="coerce").to_numpy(
        dtype=float, na_value=nan)
    b = pd.DataFrame(days).apply(pd.to_numeric, errors="coerce").to_numpy(
        dtype=float, na_value=nan)
    if a.shape != b.shape:
        raise ValueError(f"workers {a.shape} and days {b.shape} differ in shape")
    return pd.DataFrame(a * b, index=pd.DataFrame(workers).index).sum(axis=1, min_count=1)


#: Registry key of the weeks x days-per-week construction (GH #2142,
#: 2026-12-24): the family rows of Ethiopia, Malawi and Nigeria (2010-11 to
#: 2015-16), whose forms list each member's weeks and days per week.
WEEKS_TIMES_DAYS = "::plot_labor::weeks-times-days"


def weeks_times_days(weeks, days_per_week) -> pd.Series:
    """Person-days of a roster of member slots: the sum of weeks x days a week.

    One column per member slot (and activity), aligned by POSITION.  The
    arithmetic is :func:`workers_times_days`'s -- a slot with either cell blank
    adds nothing, a row with no such pair is NA -- but no head count enters:
    each slot is one person.  The function of ``::plot_labor::weeks-times-days``.
    """
    return workers_times_days(weeks, days_per_week)


def nobody_worked(workers, days):
    """The gate of a worker-count question: a positional numpy bool array, True
    where every recorded count is 0 (at least one is recorded) and every day
    cell is blank.  A count of 0 is the answer No, as Uganda's family worker
    count is (ruling Q1 (b), 2026-12-20); a positive count with no days beside
    it is a missing answer, not No.  *workers* and *days* hold one column per
    category.  For :data:`GATE_ZERO` in Nigeria and Ethiopia (GH #2142).
    """
    a, b = (pd.DataFrame(x).apply(pd.to_numeric, errors="coerce").to_numpy(
        dtype=float, na_value=float("nan")) for x in (workers, days))
    if len(a) != len(b):
        raise ValueError(f"workers has {len(a)} rows, days {len(b)}")
    zero = a == 0
    return zero.any(axis=1) & (zero | pd.isna(a)).all(axis=1) & pd.isna(b).all(axis=1)


def said_no_beside(gate, amounts):
    """Rule (c)'s gate-overruled test for one gated block (GH #2115 A1 / U17;
    extended by ruling G8): a positional numpy bool array, True where *gate*
    is answered No -- the numeric code 2; a missing answer is not No -- and
    some amount it gates is positive.  *amounts* holds the block's day cells,
    or its workers x days products, one column each.  For builders that read
    the gate as its code; a new name, so no existing builder's closure moves.
    """
    import numpy as np
    no = pd.to_numeric(pd.Series(gate), errors="coerce").to_numpy(
        dtype=float, na_value=float("nan")) == 2
    block = pd.DataFrame(amounts).apply(pd.to_numeric, errors="coerce").to_numpy(
        dtype=float, na_value=float("nan"))
    if block.shape[0] != len(no):
        raise ValueError(f"gate has {len(no)} rows, amounts {block.shape[0]}")
    positive = (block > 0).any(axis=1) if block.shape[1] else np.zeros(len(no), dtype=bool)
    return no & positive


def _bools(value, n: int):
    """A length-*n* numpy boolean array, positional: a scalar broadcasts, NA is False."""
    import numpy as np
    if value is None:
        return np.zeros(n, dtype=bool)
    if pd.api.types.is_scalar(value):
        return np.full(n, bool(value))
    out = pd.Series(value).astype("boolean").fillna(False).to_numpy(dtype=bool)
    if len(out) != n:
        raise ValueError(f"mask of length {len(out)} for {n} lines")
    return out


def line_keys(served, marks=None, *, gate_zero=None) -> pd.Series:
    """The ``Derivation`` value of each LINE a builder sums onto a served row.

    A line is one passage, phase or block of one source on one plot, before
    the builder sums the lines of a ``(plot, source)``; :func:`union_line_keys`
    then keys the summed row.  ``string`` dtype, positional (the masks are
    aligned by position, so a frame with repeated index labels is safe).

    served
        Boolean: the line's ``PersonDays`` is not NA.  An NA line is never
        keyed, as in :func:`derivation_keys`.
    marks
        ``{key: mask}``: each key whose mask is true on a served line is
        attached, joined with ``derivations.MULTI_SEP`` in
        :func:`derivations.union_keys` order (sorted), so ``_key_counts``
        counts each part.
    gate_zero
        Boolean: a gate's No filled the line's 0 over blank cells.  Such a
        served line carries :data:`GATE_ZERO` alone: nothing was summed.
    """
    from .derivations import MULTI_SEP
    served = pd.Series(served)
    n = len(served)
    on = _bools(served, n)
    gz = on & _bools(gate_zero, n)
    acc = pd.Series([""] * n, index=served.index, dtype=object)
    for key in sorted(marks or {}):
        hit = on & _bools(marks[key], n) & ~gz
        prev = acc[hit]
        acc[hit] = ((prev + MULTI_SEP).where(prev.ne(""), "") + key).to_numpy()
    out = acc.where(acc.ne(""), pd.NA).astype("string")
    out[gz] = GATE_ZERO
    return out


def union_line_keys(lines: pd.DataFrame, by) -> pd.Series:
    """``Derivation`` of each row a builder sums from *lines*, one per group.

    lines
        One row per line: the grouping columns *by*, the line's ``PersonDays``
        as summed (NA where the line adds nothing) and its ``Derivation``
        (:func:`line_keys`).
    by
        The grouping columns, grouped as the builders group them
        (``dropna=False``, ``sort=True``): the result's index is that
        groupby's group index, in its order, so a builder grouping the same
        way can assign it by position.

    A summed row all of whose contributing lines (``PersonDays`` not NA) are
    gate zeros carries :data:`GATE_ZERO` alone: its 0 is the gate's.
    Otherwise it carries the union of its contributing lines' other keys, and
    a gate zero among them adds nothing: the No covered one passage, phase or
    block, and the row's days were recorded in another -- the rule Tanzania's
    three family task gates (ruling Q5) and Uganda's member rosters (ruling
    Q6) follow.  A line whose ``PersonDays`` is NA adds no key, and a row with
    no keyed line is NA.
    """
    import numpy as np
    from .derivations import union_keys
    by = list(by)
    contrib = pd.to_numeric(lines["PersonDays"], errors="coerce").notna().to_numpy()
    keys = lines["Derivation"].astype("string")
    gz = contrib & keys.eq(GATE_ZERO).fillna(False).to_numpy(dtype=bool)
    frame = lines[by].copy()
    frame["_gz"] = gz
    frame["_other"] = contrib & ~gz
    grouped = frame.groupby(by, dropna=False, sort=True)
    all_gz = (grouped["_gz"].any() & ~grouped["_other"].any()).to_numpy(dtype=bool)
    codes = grouped.ngroup().to_numpy()
    bucket = [[] for _ in range(grouped.ngroups)]
    values = keys.to_numpy(dtype=object)
    for pos in np.flatnonzero(frame["_other"].to_numpy() & keys.notna().to_numpy()):
        bucket[codes[pos]].append(values[pos])
    out = pd.Series([union_keys(b) for b in bucket], index=grouped.size().index,
                    dtype="string")
    out[all_gz] = GATE_ZERO
    return out


def ehcvm_labor_inputs(path, wave: str, household) -> pd.DataFrame:
    """The EHCVM 16A labour answers behind ``plot_labor``, one row per parcel row.

    *path* is the wave's s16a file relative to ``countries_root()``;
    *household* turns a ``(grappe, menage)`` Series into the raw household id
    the wave script builds.  Indexed ``(t, i, plot_id)``; columns by their
    original names, as read: the six phase gates (16A.32 / 34 / 36 family,
    16A.38 / 40 / 42 non-family), the member and day cells of 16A.33 / 35 / 37
    and the worker (``a``), day (``b``) and pay (``c``) cells of 16A.39 / 41 / 43.
    """
    from .local_tools import format_id, get_dataframe
    from .paths import countries_root
    src = get_dataframe(str(countries_root() / path), convert_categoricals=False)
    hh = src[["grappe", "menage"]].apply(household, axis=1)
    plot = (src["s16aq02"].apply(format_id).astype("string") + "_"
            + src["s16aq03"].apply(format_id).astype("string"))
    keep = (hh.notna() & plot.notna()).to_numpy()
    gates = {f"s16aq{q}" for q in (32, 34, 36, 38, 40, 42)}
    cells = tuple(f"s16aq{q}{x}_" for q in (33, 35, 37) for x in "ab") + tuple(
        f"s16aq{q}{x}_" for q in (39, 41, 43) for x in "abc")
    out = src.loc[keep, [c for c in src.columns if c in gates or c.startswith(cells)]].copy()
    out.index = pd.MultiIndex.from_arrays(
        [[wave] * len(out), hh[keep].to_numpy(), plot[keep].to_numpy()],
        names=["t", "i", "plot_id"])
    return out


def plot_labor_inputs(country: str, wave: str | None = None) -> pd.DataFrame:
    """``inputs`` callable of the five ``plot_labor`` framework entries.

    Dispatches to ``plot_labor_inputs(wave=None)`` in *country*'s own module
    (``countries/<C>/_/<c>.py``), which returns the raw rows the served
    ``PersonDays`` were computed from -- the gate and every day cell, by their
    original names, indexed to join the served rows.  A country is added to
    the entries' ``countries`` list in the change that defines that reader and
    stamps its rows; ``derivations.call_inputs`` refuses any other.
    """
    from .derivations import resolve_callable
    module = str(country).replace(" ", "_").lower()
    if country == "Tanzania":
        # Both sections in all six waves. The original country helper
        # covers only the long rains in SDD and Y5.
        module = "tanzania_nps_labor"
    spec = f"lsms_library.countries.{country}._.{module}:plot_labor_inputs"
    return resolve_callable(spec)(wave)
