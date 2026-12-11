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


def _recorded(frame):
    """Rows with a recorded answer in any column: not NA, not a blank string."""
    seen = pd.Series(False, index=frame.index)
    for col in frame.columns:
        values = frame[col]
        if isinstance(values.dtype, pd.CategoricalDtype):
            values = values.astype(object)
        mark = values.notna()
        if values.dtype == object or pd.api.types.is_string_dtype(values.dtype):
            text = values.astype('string').str.strip()
            mark &= text.ne('').fillna(False).astype(bool)
        seen |= mark.to_numpy(dtype=bool)
    return seen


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

    IHS2's ab03 code 9, "Not ranked", is not counted: it is the rank answer of
    every unranked shock, and the 46 2004-05 rows with no ab01 answer carry it
    and nothing else.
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
    rank = pd.array([_shock_label(v, _SHOCK_RANK, 'rank') for v in df['Rank'].astype(object)],
                    dtype='Int64')
    raw = [c for c in df.columns if c.startswith(_FOLLOWUP)]
    follow = [c for c in df.columns if c.startswith(('Affected', 'HowCoped'))] + raw
    followed_up = _recorded(df[follow]).to_numpy() | ~pd.isna(rank)
    keep = screen.fillna(False).to_numpy(dtype=bool) | followed_up
    out = df.loc[keep].drop(columns=raw)
    out['Experienced'] = screen[keep]
    out['Rank'] = rank[keep]
    return out
