"""Malawi shocks: one row per experienced shock (GH #1834).

Module U asks U01 of every listed shock, U02 ranks up to three of those
experienced, and only ranked shocks get the U03 effects and U04 coping
questions (IHS2 Module AB: ab01, ab03, ab04/ab07).

One rule for every wave: the country ``mapping.py`` exposes it as the
``shocks`` df_edit hook, and the 2024-25 hook calls it after its IHS6/IHPS
grid checks.  It lives here, not in ``malawi.py``, whose definitions are
pinned against a baseline by ``tests/test_gh1190_selected_farm_carrier.py``.
"""
import warnings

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

# GH #1917 (ruling A2, "serve shock date where recorded"): the reported
# calendar month and year of the shock, read as ``Month`` and ``Year``, served
# as recorded.  A month is 1-12 or its English name; a year is a four-digit
# year no later than the last calendar year of the row's wave ("2019-20" ->
# 2020): a date after the interview is impossible, an old one only
# implausible, so it is kept.  "Don't know" (the label, or year 9999) is NA.
# Any other value is served NA and counted in a ShockDateWarning; nothing is
# rolled, imputed, or built from the recall window or the interview date.  An
# unrecognised label raises.
_MONTHS = {name: number for number, name in enumerate(
    ('january', 'february', 'march', 'april', 'may', 'june', 'july', 'august',
     'september', 'october', 'november', 'december'), start=1)}
_DONT_KNOW = frozenset({"don't know", 'dont know', 'do not know'})
_DONT_KNOW_YEAR = 9999


class ShockDateWarning(UserWarning):
    """A recorded shock year or month that cannot be one, served as NA."""


def _last_year(label):
    text = str(label)
    if len(text) == 7 and text[4] == '-' and text[:4].isdigit() and text[5:].isdigit():
        return int(text[:4]) + 1
    if len(text) == 4 and text.isdigit():
        return int(text)
    raise ValueError(f'Malawi shocks: wave label {label!r} names no calendar year (GH #1917)')


def _calendar(values, waves, kind):
    """``values`` as Int64 years or months; the don't-know count; the impossible values."""
    last = {wave: _last_year(wave) for wave in set(waves)}
    served, dont_know, bad = [], 0, []
    for value, wave in zip(values.astype(object), waves):
        if pd.isna(value):
            served.append(pd.NA)
            continue
        if isinstance(value, str):
            key = value.strip().lower()
            if not key:
                served.append(pd.NA)
                continue
            if key in _DONT_KNOW:
                dont_know += 1
                served.append(pd.NA)
                continue
            if kind == 'month' and key in _MONTHS:
                served.append(_MONTHS[key])
                continue
            try:
                number = float(key)
            except ValueError:
                raise ValueError(f'Malawi shocks: unrecognised {kind} value {value!r} '
                                 f'(GH #1917); add its label rather than serve it as '
                                 f'missing') from None
        elif pd.api.types.is_bool(value):
            raise ValueError(f'Malawi shocks: unrecognised {kind} value {value!r} (GH #1917)')
        else:
            number = float(value)
        if kind == 'year' and number == _DONT_KNOW_YEAR:
            dont_know += 1
            served.append(pd.NA)
        elif number.is_integer() and (1 <= number <= 12 if kind == 'month'
                                      else 1000 <= number <= last[wave]):
            served.append(int(number))
        else:
            bad.append((wave, value))
            served.append(pd.NA)
    return pd.array(served, dtype='Int64'), dont_know, bad


def _serve_dates(out):
    """Parse ``Year`` / ``Month`` in place where the wave reads them (GH #1917)."""
    columns = [c for c in ('Year', 'Month') if c in out.columns]
    if not columns:
        return out
    if 't' in out.index.names:
        waves = list(out.index.get_level_values('t'))
    elif 't' in out.columns:
        waves = list(out['t'])
    else:
        raise ValueError('Malawi shocks: a shock date needs its wave, and the frame has no t '
                         '(GH #1917)')
    for column in columns:
        out[column], dont_know, bad = _calendar(out[column], waves, column.lower())
        if bad:
            warnings.warn(f'Malawi shocks: {len(bad)} recorded {column.lower()}(s) cannot be '
                          f'one and are served NA (GH #1917), e.g. {bad[:5]}; '
                          f"{dont_know} don't-know answer(s) are NA too",
                          ShockDateWarning, stacklevel=3)
    return out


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

    Where the wave reads them (IHS5 and IHS6 ``hh_u01_2a`` / ``hh_u01_2b``),
    ``Month`` and ``Year`` are the last time the shock happened, as recorded
    (GH #1917; see ``_serve_dates``).  The raw reads still decide membership.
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
    return _serve_dates(out)
