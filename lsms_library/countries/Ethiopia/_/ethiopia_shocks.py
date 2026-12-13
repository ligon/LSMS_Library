"""Ethiopia shocks: one row per experienced shock (GH #1917, the GH #1834 rule).

Every ESS wave asks a 12-month Yes/No screen of each listed shock (W1-W3
``hh_s8q01``, W4-W5 ``s9q01``), ranks up to three of those reported (W1-W3
``hh_s8q02``, W4-W5 ``s9q02``), and asks the effects (Q3), coping (Q4) and, in
W1-W3, the episode counts (Q5, Q6) only of the ranked ones.  The YAML blocks
read the follow-ups and never read the screen, so an unranked Yes reached the
finalizer as an all-null row and was deleted: 1,310 Yes rows over the five
held releases (W1 78, W2 28, W3 135, W4 299, W5 770).

One rule for every wave (ruling 2026-12-10, A2 (a) / A3): the country
``mapping.py`` exposes it as the ``shocks`` df_edit hook of all five YAML
blocks.  It lives here, not in ``ethiopia.py``, so the hook module binds one
callable and nothing else (``Country.formatting_functions`` collects every
callable in the country modules by name).

What counts as a follow-up is the literal reading of A3 (ruling 2026-12-11,
item 4): ANY answer the instrument asks only of experienced shocks, recorded in
the release, whether the table serves it or not.  The ones it does not serve
are read by the wave blocks as ``_fu_*`` columns (the Nigeria convention), used
here as membership evidence and dropped; a blank string there is not a recorded
answer.  A write-in that NAMES the shock (W4-W5 ``shock_type_os``) is not a
follow-up and is not read (coordinator call, 2026-12-11).
"""
import numpy as np
import pandas as pd

# The screen and rank labels as the held releases spell them, compared after
# collapsing whitespace and case.  W1-W3: "Yes" / "No" and "Most Severe",
# "Second Most Severe", "Third Most Severe".  W4-W5 (the archived W5 v03
# codebook, pp. 364-365, and the held W4 export): "1. YES" / "2. NO" and
# "1. 1st Severe", "2. 2nd Severe", "3. 3rd Severe".
SCREEN = {'yes': True, 'no': False, '1. yes': True, '2. no': False}
RANK = {'most severe': 1, 'second most severe': 2, 'third most severe': 3,
        '1. 1st severe': 1, '2. 2nd severe': 2, '3. 3rd severe': 3}

# Columns that are the screen and the rank themselves.  Every OTHER column the
# wave reads (Affected*, HowCoped*, and the W1-W3 12-month count Occurrence)
# is a follow-up asked only of an experienced shock, so a row carrying any of
# them is a row whatever the screen says -- which is also exactly the set of
# rows the finalizer's all-null drop served before this rule.
#
# Read only as evidence (``_fu_hh_s8q06``, ruling 2026-12-11 item 4): the W1-W3
# episode count hh_s8q06 (the last 5 years in the W1 and W2 releases' variable
# labels, the last 2 years in W3's), which the table does not serve (the
# recall-scoped count is not ruled).  Three held rows answered No carry it and
# nothing else (W1 2, W2 1; Q6 = 2, 2, 1); they are rows, Experienced False.
SCREEN_AND_RANK = ('Experienced', 'Rank')

# Prefix of the membership-only columns: follow-ups the table does not serve,
# read as evidence that the shock was experienced and dropped before serving.
FOLLOW_UP_PREFIX = '_fu_'


class EthiopiaShocksError(Exception):
    """A shock to be served has a blank or repeated ``(i, Shock)`` key (GH #1917).

    Each held release is a full household-by-shock grid with unique keys, so
    such a key means the identifier is broken.  Not a ValueError, KeyError or
    RuntimeError: a fallback that retries a failed build must not catch it,
    and a smaller table must not stand in for it (CLAUDE.md, "A Failure Must
    Not Read as Absence").
    """


def _key(value):
    return ' '.join(value.split()).lower()


def decode(values, table, what):
    """Decode a screen or rank column; an unknown value raises (GH #1917)."""
    out, unknown = [], set()
    for v in values:
        if v is None or (not isinstance(v, str) and pd.isna(v)):
            out.append(pd.NA)
        elif isinstance(v, str) and _key(v) in table:
            out.append(table[_key(v)])
        elif (what == 'rank' and isinstance(v, (int, float, np.integer, np.floating))
              and not isinstance(v, (bool, np.bool_)) and v in (1, 2, 3)):
            out.append(int(v))
        else:
            unknown.add(v)
    if unknown:
        raise ValueError(f'Ethiopia shocks: unrecognised {what} values {sorted(map(repr, unknown))} '
                         f'(GH #1917); add the label rather than serve it as missing')
    return pd.array(out, dtype='boolean' if what == 'occurrence' else 'Int64')


def _complete(level):
    vals = pd.Series(level, dtype=object)
    return (vals.notna() & vals.map(lambda x: not (isinstance(x, str) and not x.strip()))).to_numpy()


def _evidence(df):
    """Rows on which any ``_fu_*`` membership-only column holds an answer.

    A blank string is not an answer: the W4-W5 ``*_os`` write-ins are ``''``
    on every row that has none.
    """
    cols = [c for c in df.columns if str(c).startswith(FOLLOW_UP_PREFIX)]
    found = np.zeros(len(df), dtype=bool)
    for c in cols:
        found |= _complete(df[c])
    return cols, found


def _check_keys(df, keep):
    """Refuse a row to serve whose ``(i, Shock)`` key is blank or repeated.

    Repeated means held by more than one row of the release, served or not:
    a bare No sharing the key of a reported shock is as broken a grid as two
    reported shocks sharing one.
    """
    names = list(df.index.names)
    missing = {'i', 'Shock'} - set(names)
    if missing:
        raise EthiopiaShocksError(f'Ethiopia shocks: the index has no {sorted(missing)} level '
                                  f'(GH #1917)')
    frame = df.index.to_frame(index=False)[[n for n in ('t', 'i', 'Shock') if n in names]]
    complete = _complete(frame['i']) & _complete(frame['Shock'])
    repeated = np.asarray(pd.MultiIndex.from_frame(frame).duplicated(keep=False), dtype=bool)
    bad = keep & ~(complete & ~repeated)
    if bad.any():
        offending = [tuple(k) for k in frame.loc[bad].itertuples(index=False)]
        shown = ', '.join(map(repr, offending[:10])) + (', ...' if len(offending) > 10 else '')
        raise EthiopiaShocksError(
            f'Ethiopia shocks: {len(offending)} shock(s) to serve have a broken (i, Shock) '
            f'key, {int((keep & ~complete).sum())} incomplete and '
            f'{int((keep & complete & repeated).sum())} repeated in the release: {shown} '
            f'(GH #1917).  Each release is a full household-by-shock grid with unique keys; '
            f'fix the identifier rather than serve fewer rows')


def experienced_shocks(df):
    """Keep every shock the household reported, ranked or not (GH #1917).

    The wave reads the screen into ``Experienced`` and the rank into ``Rank``.
    A row is served when the screen is Yes, or when the release carries a
    rank or any other answer the wave reads, served or read only as ``_fu_*``
    evidence (all of them are asked only of experienced shocks), whatever the
    screen says.  The ``_fu_*`` columns are dropped.  ``Experienced`` is the
    screen as recorded: True, False on a row answered No yet followed up
    (W1 3, W2 5), NA where unanswered (W2's 90 unanswered screens carry no
    follow-up, so none is a row).  ``Rank`` is 1-3, NA where unranked.

    Every row the all-null drop served before is kept unchanged.  Every row to
    be served, whether served before or added by this rule, must carry a
    complete ``(i, Shock)`` key that no other row of the release holds, bare
    No rows included; otherwise ``EthiopiaShocksError`` names the keys and
    counts them, and nothing is served (no held release has such a key).
    """
    missing = set(SCREEN_AND_RANK) - set(df.columns)
    if missing:
        raise ValueError(f'Ethiopia shocks: the wave does not read {sorted(missing)} '
                         f'(the occurrence screen and rank, GH #1917)')
    screen = decode(df['Experienced'].astype(object), SCREEN, 'occurrence')
    if len(df) and screen.isna().all():
        raise ValueError('Ethiopia shocks: the occurrence screen is empty on every row '
                         '(GH #1917); a missing source column would drop every shock')
    rank = decode(df['Rank'].astype(object), RANK, 'rank')
    evidence, found = _evidence(df)
    follow = [c for c in df.columns if c not in SCREEN_AND_RANK and c not in evidence]
    recorded = df[follow].notna().any(axis=1).to_numpy() | found
    ranked = ~np.asarray(pd.isna(rank), dtype=bool)
    keep = recorded | screen.fillna(False).to_numpy(dtype=bool) | ranked
    _check_keys(df, keep)
    out = df.loc[keep].drop(columns=evidence).copy()
    out['Experienced'] = screen[keep]
    out['Rank'] = rank[keep]
    return out
