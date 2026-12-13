"""Nigeria shocks: one row per experienced shock (GH #1917).

The GHS-Panel post-harvest shocks module (W1-W4 Section 15A, W5 Section 12)
asks an occurrence screen of every listed shock (W1-W3 "in the past 5 yrs",
W4 "since 2017", W5 "since January 2022") and the follow-ups of each Yes:
how many times, in which years (W1-W4) or when the most recent one was (W5),
a severity rank (W1-W4), the income/asset effects (W5), the coping actions and
who was most affected (W1-W3).  Before GH #1917 the wave blocks read only the
coping slots, so an experienced shock with no coping answer reached the
finalizer as an all-null row and was deleted (226 in W1, 110 in W2).

One rule for every wave (ruling 2026-12-10, A2 (a) and A3, GH #1917): a row is
served when the screen is Yes, or when ANY follow-up asked only of experienced
shocks is recorded, whatever the screen says.  ``Experienced`` is the screen as
recorded: True, False on a row answered No yet followed up, NA where the screen
is unanswered.  A No or unanswered row with no follow-up is not a row.

The follow-ups the table does not serve (the occurrence count, who was most
affected, the "other, specify" text, W5's reason for doing nothing) are read by
the wave blocks as ``_fu_*`` columns, used here as membership evidence and
dropped.  A blank string is not a recorded answer: W3's year flags are
``'X'``/``''`` and every ``*_os`` column is non-null on every row.

The W1-W4 calendar-year grid (``s15aq3a..``, one column per year, read as
``_fu_year_<YYYY>``) is served as ``Years`` (ruling 2026-12-11, item 2,
GH #1917): the flagged years, ascending, comma-joined with no space, NA where
none is flagged -- Albania 2012's ``Years`` exactly.  W1's cells are counts per
year (0-8), so a year is flagged when its count is above 0; the counts are not
served (coordinator call).  The grid columns stay membership evidence: a
recorded 0 is a recorded follow-up even though it flags no year.

Each wave's ``mapping.py`` exposes this rule as its ``shocks`` df_edit hook
(W4's builds its coping set first).  It lives here, not in ``nigeria.py``,
which several tests import as a whole.

W1's severity rank (ruling 2026-12-11, item 3, option (b), GH #1917): the one
printed ranking question ships as three export columns (``s15aq4a/b/c``, read
as ``_fu_rank_1..3``); ``Rank`` is served where they hold exactly one distinct
labelled value, NA elsewhere (see ``w1_rank``).  A row whose columns hold a
recorded answer but whose ``Rank`` is NA -- they disagree, or one holds a code
the value labels do not define -- carries ``W1_RANK_WITHHELD`` in
``Derivation`` (coordinator call 2026-12-11, registered in
``_/derivations.yml``), so a withheld answer can be told from a shock the
household did not rank.
"""
from __future__ import annotations

import re

import pandas as pd

#: Prefix of the membership-only helper columns the wave blocks read.
FOLLOW_UP_PREFIX = '_fu_'

#: The occurrence screen (s15aq1, s12q1), compared after the code prefix is
#: removed and case is folded: 'yes' (W1), 'YES' (W2), '1. YES' (W3-W5).
SCREEN = {'yes': True, 'no': False}

#: Prefix of the calendar-year flag columns (W1-W4 ``s15aq3a..``):
#: ``_fu_year_<YYYY>``, one per year the wave's grid lists.
YEAR_FLAG_PREFIX = FOLLOW_UP_PREFIX + 'year_'

#: The W2-W4 severity rank (s15aq4; value label S15Q4 / s15aq4 / S15AQ4:
#: 1 MOST SEVERE, 2 MORE SEVERE, 3 SEVERE).  W1 words its labels
#: differently and is read through ``W1_RANK``.
RANK = {'most severe': 1, 'more severe': 2, 'severe': 3}

#: W1's severity rank (s15aq4a/b/c; value labels s15aq4a..c: 1 most severe,
#: 2 second most severe, 3 third most severe).
W1_RANK = {'most severe': 1, 'second most severe': 2, 'third most severe': 3}

#: Prefix of W1's three rank columns, ``_fu_rank_1..3`` (s15aq4a/b/c).
W1_RANK_PREFIX = FOLLOW_UP_PREFIX + 'rank_'

#: The registry key of a W1 row whose recorded rank is withheld (``Rank`` NA):
#: its columns disagree, or one holds an unlabelled code.  ``_/derivations.yml``.
W1_RANK_WITHHELD = 'Nigeria::shocks::w1-rank-withheld'

_CODE_PREFIX = re.compile(r'^\s*-?\d+\.\s*')


class NigeriaShocksError(Exception):
    """A shocks answer the rule cannot read (not a builtin: a build fallback
    must not read the refusal as absence; CLAUDE.md, "A Failure Must Not Read
    as Absence")."""


def _key(value):
    return _CODE_PREFIX.sub('', str(value)).strip().lower()


def decode(value, table, what, wave):
    """Decode one labelled answer through ``table``; NA stays NA.

    An unknown label raises instead of being read as missing.
    """
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return pd.NA
    key = _key(value)
    if key in table:
        return table[key]
    raise NigeriaShocksError(
        f'Nigeria {wave} shocks: unrecognised {what} value {value!r} (GH #1917); '
        f'add its label rather than serve it as missing')


def recorded(series):
    """True where an answer is recorded: not NA and not a blank string."""
    values = series.astype(object)
    return pd.Series([not (v is None or (isinstance(v, str) and not v.strip())
                           or (not isinstance(v, str) and pd.isna(v)))
                      for v in values], index=series.index, dtype=bool)


def _year_flag(value, column, wave):
    """One cell of the calendar-year grid: True flagged, False recorded unflagged,
    NA not recorded.

    W1 records a count per year (a count above 0 flags the year), W2 and W4
    1 / 0, W3 ``'X'`` / ``''``.  Anything else -- another string, a negative or
    fractional number -- raises rather than being read as unflagged.
    """
    if value is None:
        return pd.NA
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return pd.NA
        if text.upper() == 'X':
            return True
        raise NigeriaShocksError(
            f'Nigeria {wave} shocks: unrecognised calendar-year flag {value!r} in {column} '
            f'(GH #1917); add its reading rather than serve it as unflagged')
    if pd.isna(value):
        return pd.NA
    number = float(value)
    if number < 0 or number != int(number):
        raise NigeriaShocksError(
            f'Nigeria {wave} shocks: calendar-year flag {value!r} in {column} is not a '
            f'count of 0 or more (GH #1917)')
    return number > 0


def flagged_years(df, wave):
    """The ``Years`` string of each row (ruling 2026-12-11, item 2, GH #1917).

    The years whose ``_fu_year_<YYYY>`` cell flags them, ascending, joined with
    ``','`` and no space; NA where no year is flagged.  The spelling and the
    ``string`` dtype are Albania 2012's (``Albania/2012/_/shocks.py``).
    """
    columns = sorted((c for c in df.columns if str(c).startswith(YEAR_FLAG_PREFIX)),
                     key=lambda c: int(str(c)[len(YEAR_FLAG_PREFIX):]))
    flags = {int(str(c)[len(YEAR_FLAG_PREFIX):]):
             [_year_flag(v, c, wave) for v in df[c].astype(object)] for c in columns}
    values = []
    for row in range(len(df)):
        years = [str(y) for y, cells in flags.items() if cells[row] is True]
        values.append(','.join(years) if years else pd.NA)
    return pd.Series(pd.array(values, dtype='string'), index=df.index)


def _w1_rank_cells(df, wave):
    """Per row of ``df``: (the served rank or NA, whether any rank cell is recorded)."""
    columns = sorted(c for c in df.columns if str(c).startswith(W1_RANK_PREFIX))
    if not columns:
        raise NigeriaShocksError(
            f'Nigeria {wave} shocks: the wave reads no rank columns ({W1_RANK_PREFIX}*, '
            f'GH #1917); without them every rank would be served NA')
    labelled = set(W1_RANK.values())
    ranks, recorded_any = [], []
    for row in df[columns].astype(object).itertuples(index=False):
        values, unlabelled = set(), False
        for value in row:
            if value is None or (isinstance(value, str) and not value.strip()):
                continue
            if isinstance(value, str):
                values.add(decode(value, W1_RANK, 'rank', wave))
                continue
            if pd.isna(value):
                continue
            number = float(value)
            if number != int(number) or int(number) in labelled:
                raise NigeriaShocksError(
                    f'Nigeria {wave} shocks: rank code {value!r} arrived without its label '
                    f'(GH #1917); the value labels define 1-3')
            unlabelled = True
        recorded_any.append(bool(values) or unlabelled)
        ranks.append(values.pop() if len(values) == 1 and not unlabelled else pd.NA)
    return ranks, recorded_any


def w1_rank(df, wave):
    """W1 ``Rank`` (ruling 2026-12-11, item 3, option (b), GH #1917).

    The form asks one question ("Rank the 3 most significant shocks"); the
    export ships it as three columns, s15aq4a/b/c ("Shock1/2/3"), read as
    ``_fu_rank_1..3``.  The column is not the rank: s15aq4a alone holds all
    three labels.  Served where the recorded cells of a row hold exactly one
    distinct labelled value (in one, two or three columns): that value, the
    answer as recorded.  NA where they hold different values, where any holds
    a code the value labels do not define (4, 6, 7, 9 arrive as bare numbers),
    and where none is recorded.  An unknown label raises; so does a bare 1, 2
    or 3, which would mean the value labels were not applied.

    The registered function of ``W1_RANK_WITHHELD``: the first two NA cases
    withhold a recorded answer, and ``w1_rank_withheld`` keys them.
    """
    ranks, _ = _w1_rank_cells(df, wave)
    return pd.array(ranks, dtype='Int64')


def w1_rank_withheld(df, wave):
    """``W1_RANK_WITHHELD`` on every row whose rank cells hold a recorded answer
    and whose ``Rank`` is NA (they disagree, or one is unlabelled); NA on a
    served rank and on a row with no rank recorded, which construct nothing."""
    ranks, recorded_any = _w1_rank_cells(df, wave)
    return pd.array([W1_RANK_WITHHELD if (got and pd.isna(r)) else pd.NA
                     for r, got in zip(ranks, recorded_any)], dtype='string')


def _is_follow_up(column):
    name = str(column)
    return (name.startswith(FOLLOW_UP_PREFIX) or name.startswith(('HowCoped', 'Affected'))
            or name in ('Rank', 'Year'))


def experienced_shocks(df, wave, rank=None, derivation=None):
    """Keep every experienced shock, followed up or not (GH #1917).

    ``df`` carries ``Experienced`` (the raw screen), optionally ``Rank`` (the
    raw W2-W4 rank label), the served follow-ups (``HowCoped*``,
    ``HowCopedSet``, ``Affected*``, ``Year``, already decoded by the wave hook
    where they need it) and the ``_fu_*`` membership-only columns.  ``rank``
    is an already-decoded Int64 rank for every row of ``df`` (W1's, from
    ``w1_rank``), used in place of a raw ``Rank`` column.  ``derivation`` is a
    registry key or NA for every row of ``df`` (W1's, from ``w1_rank_withheld``),
    served as ``Derivation`` on the kept rows, stamped after the row selection
    (the table has no collapse).  Returns the
    kept rows with ``Experienced`` as nullable boolean, ``Rank`` as nullable
    Int64 (NA where the wave reads no rank), ``Years`` (string) where the wave
    reads a calendar-year grid, and no ``_fu_*`` column.
    """
    if 'Experienced' not in df.columns:
        raise NigeriaShocksError(
            f'Nigeria {wave} shocks: the wave does not read the occurrence screen '
            f'(Experienced, GH #1917); without it every unfollowed Yes is dropped')
    screen = pd.array([decode(v, SCREEN, 'occurrence', wave)
                       for v in df['Experienced'].astype(object)], dtype='boolean')
    if len(df) and pd.isna(screen).all():
        raise NigeriaShocksError(
            f'Nigeria {wave} shocks: the occurrence screen is empty on every row '
            f'(GH #1917); a missing source column would drop every shock')
    if rank is not None:
        if 'Rank' in df.columns:
            raise NigeriaShocksError(
                f'Nigeria {wave} shocks: a decoded rank and a raw Rank column (GH #1917)')
        rank = pd.array(rank, dtype='Int64')
        if len(rank) != len(df):
            raise NigeriaShocksError(f'Nigeria {wave} shocks: rank does not match the rows')
    elif 'Rank' in df.columns:
        rank = pd.array([decode(v, RANK, 'rank', wave) for v in df['Rank'].astype(object)],
                        dtype='Int64')
    else:
        rank = pd.array([pd.NA] * len(df), dtype='Int64')
    if derivation is not None:
        if 'Derivation' in df.columns:
            raise NigeriaShocksError(
                f'Nigeria {wave} shocks: a derivation and a Derivation column (GH #1917)')
        derivation = pd.array(derivation, dtype='string')
        if len(derivation) != len(df):
            raise NigeriaShocksError(f'Nigeria {wave} shocks: derivation does not match the rows')
    out = df.copy()
    out['Rank'] = rank
    if any(str(c).startswith(YEAR_FLAG_PREFIX) for c in out.columns):
        out['Years'] = flagged_years(out, wave)
    follow = [c for c in out.columns if _is_follow_up(c)]
    followed = pd.Series(False, index=out.index)
    for col in follow:
        followed |= recorded(out[col])
    keep = (pd.Series(screen, index=out.index).fillna(False).astype(bool) | followed).to_numpy()
    out = out.loc[keep].drop(columns=[c for c in out.columns
                                      if str(c).startswith(FOLLOW_UP_PREFIX)])
    out['Experienced'] = screen[keep]
    if derivation is not None:
        out['Derivation'] = derivation[keep]
    return out
