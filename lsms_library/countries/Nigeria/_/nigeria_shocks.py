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

The follow-ups the table does not serve (the occurrence count, the calendar-
year flag grid, who was most affected, the "other, specify" text, W5's reason
for doing nothing) are read by the wave blocks as ``_fu_*`` columns, used here
as membership evidence and dropped.  A blank string is not a recorded answer:
W3's year flags are ``'X'``/``''`` and every ``*_os`` column is non-null on
every row.

Each wave's ``mapping.py`` exposes this rule as its ``shocks`` df_edit hook
(W4's builds its coping set first).  It lives here, not in ``nigeria.py``,
which several tests import as a whole.
"""
from __future__ import annotations

import re

import pandas as pd

#: Prefix of the membership-only helper columns the wave blocks read.
FOLLOW_UP_PREFIX = '_fu_'

#: The occurrence screen (s15aq1, s12q1), compared after the code prefix is
#: removed and case is folded: 'yes' (W1), 'YES' (W2), '1. YES' (W3-W5).
SCREEN = {'yes': True, 'no': False}

#: The W2-W4 severity rank (s15aq4; value label S15Q4 / s15aq4 / S15AQ4:
#: 1 MOST SEVERE, 2 MORE SEVERE, 3 SEVERE).  W1's rank is three export
#: columns that disagree on 227 rows; it is withheld (served NA) pending a
#: ruling, and read only as membership evidence.
RANK = {'most severe': 1, 'more severe': 2, 'severe': 3}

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


def _is_follow_up(column):
    name = str(column)
    return (name.startswith(FOLLOW_UP_PREFIX) or name.startswith(('HowCoped', 'Affected'))
            or name in ('Rank', 'Year'))


def experienced_shocks(df, wave):
    """Keep every experienced shock, followed up or not (GH #1917).

    ``df`` carries ``Experienced`` (the raw screen), optionally ``Rank`` (the
    raw W2-W4 rank label), the served follow-ups (``HowCoped*``,
    ``HowCopedSet``, ``Affected*``, ``Year``, already decoded by the wave hook
    where they need it) and the ``_fu_*`` membership-only columns.  Returns the
    kept rows with ``Experienced`` as nullable boolean, ``Rank`` as nullable
    Int64 (NA where the wave reads no rank), and no ``_fu_*`` column.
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
    if 'Rank' in df.columns:
        rank = pd.array([decode(v, RANK, 'rank', wave) for v in df['Rank'].astype(object)],
                        dtype='Int64')
    else:
        rank = pd.array([pd.NA] * len(df), dtype='Int64')
    out = df.copy()
    out['Rank'] = rank
    follow = [c for c in out.columns if _is_follow_up(c)]
    followed = pd.Series(False, index=out.index)
    for col in follow:
        followed |= recorded(out[col])
    keep = (pd.Series(screen, index=out.index).fillna(False).astype(bool) | followed).to_numpy()
    out = out.loc[keep].drop(columns=[c for c in out.columns
                                      if str(c).startswith(FOLLOW_UP_PREFIX)])
    out['Experienced'] = screen[keep]
    return out
