"""Malawi shocks: one row per experienced shock (GH #1834).

Module U asks U01 of every listed shock, U02 ranks up to three of those
experienced, and only ranked shocks get the U03 effects and U04 coping
questions (IHS2 Module AB: ab01, ab03, ab04/ab07).

One rule for every wave: the country ``mapping.py`` exposes it as the
``shocks`` df_edit hook, and the 2024-25 hook calls it after its IHS6/IHPS
grid checks.  It lives here, not in ``malawi.py``, whose definitions are
pinned against a baseline by ``tests/test_gh1190_selected_farm_carrier.py``.
"""
import pandas as pd

from lsms_library.shock_events import (
    ShockDateWarning,  # re-export for callers of the formatting leaf
    any_recorded,
    serve_shock_dates,
)

# Occurrence screen (U01, ab01) and rank (U02, ab03) labels, compared
# case-insensitively.  Releases spell them differently ("Third" / "Third most
# severe" / "THIRD MOST SEVERE"); the 2024-25 Panel export ships the rank
# unlabelled, 1-3.  ab03 code 9 is "Not ranked".
_SHOCK_SCREEN = {'yes': True, 'no': False}
_SHOCK_RANK = {'most severe': 1, 'second most severe': 2,
               'third most severe': 3, 'third': 3, 'not ranked': None}

# GH #1917 (ruling 2026-12-11, item 4): an answer the instrument asks only of
# experienced shocks is evidence of one whether or not the table serves it.  A
# wave reads each such answer raw, without a mapping, as ``_followup_<var>``;
# the rule counts it and drops it before the frame leaves the hook.
_FOLLOWUP = '_followup_'

# U01 in the IHS5 household questionnaire (p. 74) asks about three years.
# The joint IHS6/IHPS form (p. 85) asks about five, despite the three-year
# export labels. U02's ranking window does not apply to the last occurrence.
_EARLIEST = {'2019-20': 2016, '2024-25': 2019}


def _shock_label(value, table, what):
    if pd.isna(value):
        return pd.NA
    if isinstance(value, str):
        key = value.strip().lower()
        if key in table:
            return pd.NA if table[key] is None else table[key]
    elif what == 'rank' and not isinstance(value, bool) and value in (1, 2, 3):
        return int(value)
    raise ValueError(f'Malawi shocks: unrecognised {what} value {value!r} '
                     f'(GH #1834); add its label rather than serve it as missing')


def experienced_shocks(df):
    """Keep every shock the household reported, ranked or not (GH #1834).

    The wave reads the occurrence screen into ``Experienced`` and the rank
    into ``Rank``.  An unranked experienced shock has no follow-up, and before
    this rule it reached the finalizer as an all-null row and was deleted.

    The rule: a row is served when U01 is Yes, or when the release records
    any answer asked only of experienced shocks, served or not -- a rank, an
    effect (``Affected*``), a coping answer (``HowCoped*``), or a raw
    ``_followup_*`` read (the effect codes before their mapping, the coping
    "other, specify" text, the U01 occurrence count and last date; IHS2's
    ab05-ab07) -- whatever U01 says (GH #1917, ruling 2026-12-11).  A blank
    string is not an answer.  ``Experienced`` is the U01 answer as recorded:
    True, False for the rows answered No yet followed up (2010-11: 7, 2013-14:
    4; ruling 2026-12-01, "Keep with Experienced=False", so no previously
    served row disappears), NA where U01 is unanswered.  A No or unanswered
    row with no rank and no follow-up is not a row.  ``Rank`` is 1-3, NA where
    unranked.  An unknown label raises instead of being read as No or as
    unranked.

    IHS2's ab03 code 9, "Not ranked", is evidence before decoding to NA
    (GH #1957). The existing finalizer still drops a wholly empty payload.

    Where the wave reads them (IHS5 and IHS6 ``hh_u01_2a`` / ``hh_u01_2b``),
    ``Month`` and ``Year`` are the last time the shock happened, as recorded
    (GH #1917). The raw reads still decide membership.
    """
    missing = {'Experienced', 'Rank'} - set(df.columns)
    if missing:
        raise ValueError(f'Malawi shocks: the wave does not read {sorted(missing)} '
                         f'(the occurrence screen and rank, GH #1834)')
    screen = pd.array(
        [_shock_label(v, _SHOCK_SCREEN, 'occurrence')
         for v in df['Experienced'].astype(object)], dtype='boolean')
    if len(df) and screen.isna().all():
        raise ValueError('Malawi shocks: the occurrence screen is empty on every row '
                         '(GH #1834); a missing source column would drop every shock')
    ranks = df['Rank'].astype(object)
    if '_followup_ab04' in df:  # IHS2 alone has this numeric rank filler.
        ranks = ranks.mask(ranks.eq(9), 'Not ranked')
    rank = pd.array([_shock_label(v, _SHOCK_RANK, 'rank') for v in ranks], dtype='Int64')
    raw = [c for c in df.columns if c.startswith(_FOLLOWUP)]
    follow = [c for c in df.columns if c.startswith(('Affected', 'HowCoped'))] + raw
    followed_up = any_recorded(df[['Rank', *follow]])
    keep = screen.fillna(False).to_numpy(dtype=bool) | followed_up
    out = df.loc[keep].drop(columns=raw)
    out['Experienced'] = screen[keep]
    out['Rank'] = rank[keep]
    return serve_shock_dates(out, 'Malawi', earliest=_EARLIEST)
