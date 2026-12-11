"""Tanzania shocks: one row per experienced shock (GH #1834).

Section R Q1 asks whether each listed event severely affected the household
(UPD ``hr_01``, 2019-20 / 2020-21 ``hh_r01``); Q2 ranks up to three of those
(``hr_02`` / ``hh_r02``); only the ranked ones get Q3 effects and Q4 coping.

One rule for every route: the country ``mapping.py`` exposes it as the
``shocks`` df_edit hook of the 2019-20 and 2020-21 YAML blocks (the served
route there), and every wave ``shocks.py`` calls it.  It lives here, not in
``tanzania.py``, whose bytes are pinned by the GH #905 digest tests.
"""
import pandas as pd

SHOCK_RANK = {'MOST SEVERE': 1, 'SECOND MOST SEVERE': 2, 'THIRD MOST SEVERE': 3}

# GH #1917 (ruling 2026-12-11, item 4): an answer the instrument asks only of
# experienced shocks is evidence of one whether or not the table serves it.  A
# route reads each such answer raw, without a mapping, as ``_followup_<var>``;
# the rule counts it and drops it before the frame leaves.
_FOLLOWUP = '_followup_'


def _shock_label(value):
    return pd.NA if pd.isna(value) else str(value).strip().upper()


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


def experienced_shocks(df):
    """Keep every shock the household reported at Q1, ranked or not (GH #1834).

    ``df`` carries the Q1 answer in ``Experienced`` and the Q2 label in
    ``Rank``.  An unranked shock has no follow-up, so before this rule the
    finalizer's all-null drop deleted it; the answer now keeps it.

    The rule: a row is served when Q1 is YES, or when the release records any
    answer asked only of experienced shocks, served or not -- a Q2 rank, a Q3
    effect (``Affected*``), a Q4 coping answer (``HowCoped*``), or a raw
    ``_followup_*`` read (the Q3 code before its mapping; UPD's ``hr_04`` and
    the ``hr_05`` year and month) -- whatever Q1 says (GH #1917, ruling
    2026-12-11).  A blank string is not an answer.
    ``Experienced`` is the Q1 answer as recorded: True, False for a row
    answered NO yet followed up (R4 household 4085-001; ruling 2026-12-01,
    "Keep with Experienced=False"), NA where Q1 is unanswered.  A NO or
    unanswered row with no rank and no follow-up is not a row.  ``Rank`` is
    1-3, NA where unranked.  An unknown label raises instead of being read as
    NO or as unranked.
    """
    occurred = df['Experienced'].astype(object).map(_shock_label)
    ranks = df['Rank'].astype(object).map(_shock_label)
    unknown = (set(occurred.dropna()) - {'YES', 'NO'}) | (set(ranks.dropna()) - set(SHOCK_RANK))
    if unknown:
        raise ValueError(f'Tanzania shocks: unrecognised Q1/Q2 labels {sorted(unknown)} '
                         f'(GH #1834); add them rather than serve them as NO or unranked')
    if len(df) and occurred.isna().all():
        raise ValueError('Tanzania shocks: Q1 is empty on every row (GH #1834); '
                         'a missing source column would drop every shock')
    answer = pd.array([{'YES': True, 'NO': False}.get(v, pd.NA) if isinstance(v, str) else pd.NA
                       for v in occurred], dtype='boolean')
    rank = pd.array([SHOCK_RANK[r] if isinstance(r, str) else pd.NA for r in ranks],
                    dtype='Int64')
    raw = [c for c in df.columns if c.startswith(_FOLLOWUP)]
    follow = [c for c in df.columns if c.startswith(('Affected', 'HowCoped'))] + raw
    followed_up = _recorded(df[follow]).to_numpy() | ~pd.isna(rank)
    keep = answer.fillna(False).to_numpy(dtype=bool) | followed_up
    out = df.loc[keep].drop(columns=raw)
    out['Experienced'] = answer[keep]
    out['Rank'] = rank[keep]
    return out
