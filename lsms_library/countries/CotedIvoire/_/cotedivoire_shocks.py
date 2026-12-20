"""Cote d'Ivoire shocks: one row per experienced shock (GH #1917, extended by GH #1958).

Ruling @ligon 2026-12-10 (GH #1917, A2 (a) and A3): a row is served when the
occurrence answer is Yes, or when ANY follow-up asked only of experienced
shocks is recorded (timing, duration, effects, coping, rank), whatever the
occurrence answer says, and whether or not the table serves it (ruling
2026-12-11, item 4).  ``Experienced`` is the answer as recorded (NA where
unanswered); ``Rank`` is the severity rank where the wave asks one; ``Year``
and ``Month`` are the reported calendar year and month of the shock where the
instrument records them.  No day, no imputation, no date built from a recall
window.  No Cote d'Ivoire wave asks a duration.  The rule body below is
Niger's, Burkina Faso's, Mali's, Togo's, Benin's, Guinea-Bissau's and
Senegal's, byte for byte (``tests/test_gh1958_civ_shocks_occurrence.py`` pins
it); only the vocabulary above it is Cote d'Ivoire's.

What each wave asks (``countries/CotedIvoire/_/CONTENTS.org``, GH #1958 entry):

- 2018-19 (``Data/Menage/s14_me_CIV2018.dta``, ``s14q02`` Oui/Non /
  ``s14q03``), EHCVM: the three most severe shocks are ranked, and effects and
  coping are asked of those three.  The release holds 15,762 reported shocks,
  13,778 of them ranked and followed up; the rule serves all 15,762.  Its
  (household, shock) keys are complete and unique.
- 2021-22 (``s14b_me_civ2021.dta``, ``s14bq02`` an UNLABELLED 1/0, decoded
  to Oui/Non by the wave block / ``s14bq03`` one YYYY-MM-DD string, read as
  ``ShockDate``): occurrence, then the date of every reported shock;
  effects and coping were recorded for 7,588 of the 15,473 reported shocks,
  as in the EHCVM-2 instrument of Niger and Mali, which asks them only of a
  shock of the last twelve months.  THIS
  FILE'S KEYS ARE DAMAGED, and the rule refuses the unfollowed rows it would
  add (31 of them have no complete (i, Shock) key, 66 share one with another
  reported shock).  So the wave hook still serves the followed-up rows only,
  and runs the rule on them: they gain ``Experienced``, ``Year`` and
  ``Month``, and no row is added until the key question is ruled
  (``CONTENTS.org``, "=shocks=: this file's keys are damaged").

The rule writes ``Experienced`` only on the rows it serves and leaves the
others' new columns NA.  A row it does not serve therefore carries nothing,
and ``_finalize_result``'s all-null drop removes it exactly as it removed it
before; so every row served before is served again with the same values, and
the rows added are the experienced shocks that carried nothing else.

What counts as a follow-up is the literal reading of A3 (ruling 2026-12-11,
item 4): ANY answer the instrument asks only of experienced shocks, recorded
in the release, whether the table serves it or not.  The ones it does not
serve are read by the wave blocks as ``_fu_*`` columns (``s14q04d`` /
``s14bq04d``, the cheptel in both vagues of both waves, and 2021-22
``s14bq05_autre``, the "Autre stratégie" write-in), or marked by
:func:`mark_coping_grid` (a coping grid answered with no option chosen, whose
coping set is NA), used here as evidence and dropped; a blank string is not
an answer.  A recorded rank or date answer that decodes to no rank or date
counts too.  A row with no occurrence answer whose only follow-up is one of
these would be served with every column NA and deleted by the all-null drop,
so it raises instead.  In the held releases no row answered No or left
unanswered carries any follow-up, so they move no row.

An unknown label or malformed date raises :class:`ShockMembershipError`.
An impossible numeric year or month is counted and served NA on its own
(GH #1957). Earlier dates are counted against the occurrence window and kept.
"""
import re

import numpy as np
import pandas as pd

from lsms_library.shock_events import (
    ShockMembershipError, any_recorded, recorded as _recorded, shock_component,
)


COUNTRY = 'CotedIvoire'
#: Occurrence screen labels (``s14q02``: Oui, Non), compared case-insensitively.
#: 2021-22 ``s14bq02`` carries NO value labels and holds 1 or 0; its wave block
#: decodes them to these labels (1 is Oui: every followed-up row holds 1).
OCCURRENCE = {'oui': True, 'non': False}
#: Severity rank labels of 2018-19 ``s14q03``.  The release records no "not
#: ranked" answer.
RANK = {'le plus sévère': 1, 'deuxième': 2, 'le moins sévère des trois': 3}
#: Month labels of a separate month question.  Cote d'Ivoire asks none: its
#: 2021-22 date is one string (``ShockDate``), as Niger's.
MONTH = {}
#: The code of a year or month the respondent could not give ("Ne sait pas").
#: Observed in Burkina Faso 2021-22 only; kept so a release that uses it is
#: served NA, never a year or month 9999.
DONT_KNOW = frozenset({9999})
_DATE = re.compile(r'^(\d{4})-(\d{2})-(\d{2})$')
#: The columns this rule writes.  ``ShockDate`` is a source string it reads.
NEW_COLUMNS = ('Experienced', 'Rank', 'Year', 'Month')
SOURCE_COLUMNS = ('ShockDate',)
#: Prefix of the membership-only columns (ruling 2026-12-11, item 4): answers
#: to follow-ups asked only of experienced shocks that the table does not
#: serve, read by the wave blocks (or marked by :func:`mark_coping_grid`) as
#: evidence that the shock was experienced, and dropped before serving.
FOLLOW_UP_PREFIX = '_fu_'
#: The coping grid's cells as the wave blocks read them (``Cope1`` .. ``Cope26``).
_GRID_CELL = re.compile(r'^Cope\d+$')
#: The column :func:`mark_coping_grid` writes.
GRID_EVIDENCE = FOLLOW_UP_PREFIX + 'coping_grid'


def mark_coping_grid(df):
    """``df`` with ``_fu_coping_grid``: True where any coping-grid cell is recorded.

    The coping question (14.05, 14B.05) is asked only of an experienced shock,
    and its grid is NA on every row that did not reach it.  A cell holding 0
    (2018-19) or "Non" (2021-22) is a recorded answer, the option offered and
    not chosen; but the coping set and positions the wave hooks build from the
    grid are NA on a row that chose nothing, so a hook calls this before it
    turns the grid into them.  The mark is True or NA, never False, which would
    read as recorded.
    """
    cells = [c for c in df.columns if _GRID_CELL.match(str(c))]
    if not cells:
        raise ShockMembershipError(f'{COUNTRY} shocks: no Cope<n> coping grid columns '
                                   'to mark (GH #1917)')
    answered = any_recorded(df[cells])
    out = df.copy()
    out[GRID_EVIDENCE] = pd.array([True if a else pd.NA for a in answered], dtype='boolean')
    return out


def _label(value, table, what):
    if pd.isna(value):
        return pd.NA
    key = str(value).strip().lower()
    if not key:
        return pd.NA
    if key in table:
        return pd.NA if table[key] is None else table[key]
    raise ShockMembershipError(f'{COUNTRY} shocks: unrecognised {what} value {value!r} '
                               f'(GH #1917); add its label rather than serve it as missing')


def _date_parts(value):
    if pd.isna(value) or not str(value).strip():
        return pd.NA, pd.NA
    match = _DATE.match(str(value).strip())
    if not match:
        raise ShockMembershipError(f'{COUNTRY} shocks: shock date {value!r} is not YYYY-MM-DD')
    return match.group(1), match.group(2)


def _date_component(df, column):
    if column not in df:
        return pd.array([pd.NA] * len(df), dtype='Int64')
    # 14B.02 asks about the last three years. A 2021 interview can reach
    # into 2018. The twelve-month gate applies only to effects and coping.
    return shock_component(
        df[column], country=COUNTRY, wave=df.index.get_level_values('t'),
        column=column, month_labels=MONTH, unknown_labels=(),
        sentinels=DONT_KNOW, earliest={'2021-22': 2018}, error=ShockMembershipError,
    )


def experienced_shocks(df):
    """The GH #1917 rule; see the module docstring."""
    if 'Experienced' not in df.columns:
        raise ShockMembershipError(f'{COUNTRY} shocks: the wave does not read the occurrence '
                                   'answer into Experienced (GH #1917)')
    out = df.copy()
    occurred = pd.array([_label(v, OCCURRENCE, 'occurrence')
                         for v in out['Experienced'].astype(object)], dtype='boolean')
    if len(out) and occurred.isna().all():
        raise ShockMembershipError(f'{COUNTRY} shocks: the occurrence answer is empty on every '
                                   'row (GH #1917); a missing source column would drop '
                                   'every unfollowed shock')
    # Every recorded answer to a follow-up the table does not serve: the _fu_*
    # columns, and the rank or date question's answers whether or not they
    # decode to a rank or a date ("pas parmi les trois", "Ne sait pas"), since
    # each is asked only of an experienced shock (ruling 2026-12-11, item 4).
    evidence_columns = [c for c in out.columns if str(c).startswith(FOLLOW_UP_PREFIX)]
    evidence = np.zeros(len(out), dtype=bool)
    for c in (*evidence_columns, 'Rank', 'Year', 'Month', 'ShockDate'):
        if c in out.columns:
            evidence |= _recorded(out[c])
    rank = pd.array([pd.NA] * len(out), dtype='Int64')
    if 'Rank' in out.columns:
        rank = pd.array([_label(v, RANK, 'rank') for v in out['Rank'].astype(object)],
                        dtype='Int64')
    if 'ShockDate' in out.columns:
        parts = [_date_parts(v) for v in out['ShockDate']]
        out['Year'] = [p[0] for p in parts]
        out['Month'] = [p[1] for p in parts]
    year = _date_component(out, 'Year')
    month = _date_component(out, 'Month')
    out = out.drop(columns=[c for c in (*NEW_COLUMNS, *SOURCE_COLUMNS, *evidence_columns)
                            if c in out.columns])

    # Rows served before: anything recorded in the follow-up columns the wave
    # already served (effects, coping, the coping set, its Derivation key).
    # A decoded rank or date is a recorded one, so ``evidence`` covers them.
    before = any_recorded(out)
    served = occurred.fillna(False).to_numpy(dtype=bool) | before | evidence
    new = served & ~before
    # A row with no occurrence answer whose only follow-up is one the table
    # does not serve would be served with every column NA, and the all-null
    # drop in _finalize_result would delete it: refused, not lost.
    empty = (new & pd.isna(occurred) & pd.isna(rank) & pd.isna(year)
             & pd.isna(month))
    if empty.any():
        raise ShockMembershipError(f'{COUNTRY} shocks: {int(empty.sum())} shock(s) with no '
                                   f'occurrence answer carry only follow-ups the table does '
                                   f'not serve (GH #1917); served, every column would be NA '
                                   f'and the all-null drop would delete them')
    if new.any():
        keys = out.index.to_frame(index=False)
        blank = pd.Series(False, index=keys.index)
        for level in ('i', 'Shock'):
            if level in keys:
                values = keys[level].astype(object)
                blank |= values.isna() | values.astype(str).str.strip().eq('')
        if (blank.to_numpy() & new).any():
            raise ShockMembershipError(f'{COUNTRY} shocks: {int((blank.to_numpy() & new).sum())} '
                                       f'experienced shock(s) with no follow-up have no '
                                       f'complete (i, Shock) key (GH #1917)')
        repeated = out.index[served].duplicated(keep=False)
        if (repeated & new[served]).any():
            raise ShockMembershipError(f'{COUNTRY} shocks: {int((repeated & new[served]).sum())} '
                                       f'experienced shock(s) with no follow-up share a key '
                                       f'with another served row (GH #1917)')
    # A blank coping string alone would survive the all-null drop.
    if not served.all():
        out.loc[~served, :] = pd.NA
    out['Experienced'] = occurred.copy()
    out.loc[~served, 'Experienced'] = pd.NA
    out['Rank'] = rank
    out['Year'] = year
    out['Month'] = month
    return out
