"""Burkina Faso shocks: one row per experienced shock (GH #1917).

Ruling @ligon 2026-12-10 (GH #1917, A2 (a) and A3): a row is served when the
occurrence answer is Yes, or when ANY follow-up asked only of experienced
shocks is recorded (timing, duration, effects, coping, rank), whatever the
occurrence answer says.  ``Experienced`` is the answer as recorded (NA where
unanswered); ``Rank`` is the severity rank where the wave asks one; ``Year``
and ``Month`` are the reported calendar year and month of the shock where the
instrument records them.  No day, no imputation, no date built from a recall
window.  No Burkina Faso wave asks a duration.

What each wave asks (``countries/Burkina_Faso/_/CONTENTS.org``, GH #1917 entry):

- 2014 (EMC passage 3, ``CS1`` / ``CS2``): occurrence over 12 months, then the
  three most important; effects (``CS3``) and coping (``CS4``) of those.
- 2018-19 (``s14q02`` / ``s14q03``), EHCVM: occurrence over three years, the
  three most severe, effects and coping of those three.
- 2021-22 Panel (``s14bq02`` / ``s14bq03a`` month / ``s14bq03b`` year):
  occurrence over three years, then the month and year of the shock; effects
  and coping only within twelve months.  "Ne sait pas" (month code 9999) and
  the unlabelled year 9999 are served NA.  The cross-section (catalog 6277)
  is not held, so its shocks are not served.

The rule writes ``Experienced`` only on the rows it serves and leaves the
others' new columns NA.  A row it does not serve therefore carries nothing,
and ``_finalize_result``'s all-null drop removes it exactly as it removed it
before; so every row served before is served again with the same values, and
the rows added are the experienced shocks that carried nothing else.

An unknown label or an impossible year raises :class:`ShockMembershipError`
rather than being read as No, unranked or undated.
"""

import re

import pandas as pd


class ShockMembershipError(Exception):
    """A shocks answer this reading does not cover, or a new row with no key.

    Subclasses ``Exception``, not ``ValueError`` / ``KeyError`` /
    ``RuntimeError``: a refused release must fail the build loudly, not read as
    a failed build a fallback may retry.
    """


COUNTRY = 'Burkina_Faso'
#: Occurrence screen labels, compared case-insensitively.
OCCURRENCE = {'oui': True, 'non': False}
#: Severity rank labels (2014 CS2 / 2018-19 s14q03).
RANK = {'le plus sévère': 1, 'deuxième': 2, 'troisième': 3,
        'le moins sévère des trois': 3}
#: Month labels of 2021-22 ``s14bq03a`` (its codes are the month numbers);
#: None marks "Ne sait pas", served NA.
MONTH = {'janvier': 1, 'février': 2, 'mars': 3, 'avril': 4, 'mai': 5, 'juin': 6,
         'juillet': 7, 'août': 8, 'septembre': 9, 'octobre': 10, 'novembre': 11,
         'décembre': 12, 'ne sait pas': None}
#: The code of a year or month the respondent could not give ("Ne sait pas").
#: Observed in Burkina Faso 2021-22 only; kept so a release that uses it is
#: served NA, never a year or month 9999.
DONT_KNOW = frozenset({9999})
_DATE = re.compile(r'^(\d{4})-(\d{2})-(\d{2})$')
#: The columns this rule writes.  ``ShockDate`` is a source string it reads.
NEW_COLUMNS = ('Experienced', 'Rank', 'Year', 'Month')
SOURCE_COLUMNS = ('ShockDate',)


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
    out = out.drop(columns=[c for c in (*NEW_COLUMNS, *SOURCE_COLUMNS) if c in out.columns])

    # Rows served before: anything recorded in the follow-up columns the wave
    # already served (effects, coping, the coping set, its Derivation key).
    before = out.notna().any(axis=1).to_numpy(dtype=bool)
    followed_up = (before | ~pd.isna(rank) | ~pd.isna(year) | ~pd.isna(month))
    served = occurred.fillna(False).to_numpy(dtype=bool) | followed_up
    new = served & ~before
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
