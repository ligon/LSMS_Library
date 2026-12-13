"""Mali shocks: one row per experienced shock (GH #1917).

Ruling @ligon 2026-12-10 (GH #1917, A2 (a) and A3): a row is served when the
occurrence answer is Yes, or when ANY follow-up asked only of experienced
shocks is recorded (timing, duration, effects, coping, rank), whatever the
occurrence answer says, and whether or not the table serves it (ruling
2026-12-11, item 4).  ``Experienced`` is the answer as recorded (NA where
unanswered); ``Rank`` is the severity rank where the wave asks one; ``Year``
and ``Month`` are the reported calendar year and month of the shock where the
instrument records them.  No day, no imputation, no date built from a recall
window.  No Mali wave asks a duration.

What each wave asks (``countries/Mali/_/CONTENTS.org``, GH #1917 entry):

- 2014-15 (EACI passage 2, ``s11q02`` / ``s11q03``): occurrence, then the
  three most severe; effects and coping of those.  The rank's "Non classé"
  and "Pas parmi les trois" are not ranks: ``Rank`` NA; each is a recorded
  answer to a question asked only of experienced shocks, so it counts as a
  follow-up.
- 2017-18 (EAC-I, ``s5q02`` / ``s5q03``): occurrence over three years, the
  three most severe ("Non concerné" for the others), effects and coping of
  those.  Its household is the farm, ``(grappe, exploitation)``.
- 2018-19 (``s14q02`` / ``s14q03``), EHCVM: occurrence over three years, the
  three most severe, effects and coping of those three.
- 2021-22 (``s14bq02`` / ``s14bq03a`` month / ``s14bq03b`` year): occurrence
  over three years, then the month and year of the shock; effects and coping
  only within twelve months.

The rule writes ``Experienced`` only on the rows it serves and leaves the
others' new columns NA.  A row it does not serve therefore carries nothing,
and ``_finalize_result``'s all-null drop removes it exactly as it removed it
before; so every row served before is served again with the same values, and
the rows added are the experienced shocks that carried nothing else.

What counts as a follow-up is the literal reading of A3 (ruling 2026-12-11,
item 4): ANY answer the instrument asks only of experienced shocks, recorded
in the release, whether the table serves it or not.  The ones it does not
serve are read by the wave blocks as ``_fu_*`` columns (2021-22 ``s14bq04d``,
the cheptel, and ``s14bq05_autre``, the "Autre stratégie" write-in), or marked
by :func:`mark_coping_grid` (a coping grid answered with no option chosen,
whose coping set is NA), used here as evidence and dropped; a blank string is
not an answer.  A recorded rank or date answer that decodes to no rank or date
counts too.  2018-19's vague-2 ``s14q04d``, the cheptel, is not served either,
but it is never a row's only follow-up: the wave hook refuses a vague-2 row
that carries it without ``s14q04f``, which is served.  A row with no
occurrence answer whose only follow-up is one of these would be served with
every column NA and deleted by the all-null drop, so it raises instead.  In
the held releases no row answered No or left unanswered carries any of them,
so they move no row.

An unknown label or an impossible year raises :class:`ShockMembershipError`
rather than being read as No, unranked or undated.
"""

import re

import numpy as np
import pandas as pd


class ShockMembershipError(Exception):
    """A shocks answer this reading does not cover, or a new row with no key.

    Subclasses ``Exception``, not ``ValueError`` / ``KeyError`` /
    ``RuntimeError``: a refused release must fail the build loudly, not read as
    a failed build a fallback may retry.
    """


COUNTRY = 'Mali'
#: Occurrence screen labels, compared case-insensitively.
OCCURRENCE = {'oui': True, 'non': False}
#: Severity rank labels; None marks a recorded "not ranked" answer, which is
#: not a rank but is a follow-up (ruling 2026-12-11, item 4).  2014-15 "le sévère" is the second (its
#: variable label reads "Le plus Sévère (1), Sévère (2), ...").
RANK = {'le plus sévère': 1, 'le sévère': 2, 'deuxième': 2, 'le deuxième': 2,
        'le moins sévère des trois': 3, 'non classé': None,
        'pas parmi les trois': None, 'non concerné': None}
#: Month labels of 2021-22 ``s14bq03a`` (its codes are the month numbers).
MONTH = {'janvier': 1, 'février': 2, 'mars': 3, 'avril': 4, 'mai': 5, 'juin': 6,
         'juillet': 7, 'août': 8, 'septembre': 9, 'octobre': 10, 'novembre': 11,
         'décembre': 12}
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


def _recorded(values):
    """True where an answer is recorded: not NA, and not a blank string."""
    return np.array([bool(v.strip()) if isinstance(v, str) else not pd.isna(v)
                     for v in values.astype(object)], dtype=bool)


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
    answered = np.zeros(len(df), dtype=bool)
    for c in cells:
        answered |= _recorded(df[c])
    out = df.copy()
    out[GRID_EVIDENCE] = pd.array([True if a else pd.NA for a in answered], dtype='boolean')
    return out


def _label(value, table, what):
    if pd.isna(value):
        return pd.NA
    key = str(value).strip().lower()
    if key in table:
        return pd.NA if table[key] is None else table[key]
    raise ShockMembershipError(f'{COUNTRY} shocks: unrecognised {what} value {value!r} '
                               f'(GH #1917); add its label rather than serve it as missing')


def _number(value, what):
    try:
        return float(value)
    except (TypeError, ValueError):
        raise ShockMembershipError(f'{COUNTRY} shocks: {what} {value!r} is not a number') from None


def _year(value):
    if pd.isna(value):
        return pd.NA
    number = _number(value, 'year')
    if number in DONT_KNOW:
        return pd.NA
    if not number.is_integer() or not 1900 <= number <= 2100:
        raise ShockMembershipError(f'{COUNTRY} shocks: year {value!r} is not a calendar year')
    return int(number)


def _month(value):
    if pd.isna(value):
        return pd.NA
    if not isinstance(value, str):
        number = _number(value, 'month')
        if number in DONT_KNOW:
            return pd.NA
        if number.is_integer() and 1 <= number <= 12:
            return int(number)
    return _label(value, MONTH, 'month')


def _date_parts(value):
    if pd.isna(value) or not str(value).strip():
        return pd.NA, pd.NA
    match = _DATE.match(str(value).strip())
    if not match:
        raise ShockMembershipError(f'{COUNTRY} shocks: shock date {value!r} is not YYYY-MM-DD')
    year, month = _year(match.group(1)), int(match.group(2))
    if not 1 <= month <= 12:
        raise ShockMembershipError(f'{COUNTRY} shocks: shock date {value!r} has month {month}')
    return year, month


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
    year = pd.array([pd.NA] * len(out), dtype='Int64')
    month = pd.array([pd.NA] * len(out), dtype='Int64')
    if 'Year' in out.columns:
        year = pd.array([_year(v) for v in out['Year'].astype(object)], dtype='Int64')
    if 'Month' in out.columns:
        month = pd.array([_month(v) for v in out['Month'].astype(object)], dtype='Int64')
    if 'ShockDate' in out.columns:
        parts = [_date_parts(v) for v in out['ShockDate'].astype(object)]
        year = pd.array([p[0] for p in parts], dtype='Int64')
        month = pd.array([p[1] for p in parts], dtype='Int64')
    out = out.drop(columns=[c for c in (*NEW_COLUMNS, *SOURCE_COLUMNS, *evidence_columns)
                            if c in out.columns])

    # Rows served before: anything recorded in the follow-up columns the wave
    # already served (effects, coping, the coping set, its Derivation key).
    # A decoded rank or date is a recorded one, so ``evidence`` covers them.
    before = out.notna().any(axis=1).to_numpy(dtype=bool)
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
    out['Experienced'] = occurred.copy()
    out.loc[~served, 'Experienced'] = pd.NA
    out['Rank'] = rank
    out['Year'] = year
    out['Month'] = month
    return out
