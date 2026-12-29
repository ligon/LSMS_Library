"""Ethiopia ``food_away``: meals and drinks away from home, last 7 days (GH #2323).

W2-W5 ask, for eight fixed groups, "In the past 7 days, did members of this
household consume any of the following meals or drinks away from home?" (Q6) and
"How much did you or other household members pay, in total in the last 7 days for
[MEAL/DRINK]?  If free, please estimate what it would have cost if you had to
pay." (Q7).  Household forms: W2 p. 21, W3 p. 30, W4 p. 38, W5 sheet
``Sect6B-Food_shared_away``.  W1 does not ask.

The country ``mapping.py`` binds :func:`food_away` as the df_edit hook of the four
waves' blocks.  Every released line is a row: Yes, No (``Value`` NA, never 0) and
unanswered (``Consumed`` NA).  Contract: ``docs/guide/food-away.md``.
"""
import pandas as pd

# The item ids: the letter printed on the form (W2/W3 hh_s5cq0b) and the number
# W4/W5 store (meal_id), which the read turns into "<number>. <text>".
ITEMS = {
    'A': 'Breakfast',
    'B': 'Lunch',
    'C': 'Dinner',
    'D': 'Snacks',
    'E': 'Dairy-based beverages',
    'F': 'Vegetables and roasted or boiled items',
    'G': 'Non-alcoholic drinks',
    'H': 'Alcoholic drinks',
}
ITEMS.update({str(n): ITEMS[letter] for n, letter in enumerate('ABCDEFGH', start=1)})

SCREEN = {'yes': True, 'no': False, '1. yes': True, '2. no': False}

# The released variable of the amount, by wave (the block's file and Value).
QUESTION = {
    '2013-14': 'sect5d_hh_w2.hh_s5cq07',
    '2015-16': 'sect5d_hh_w3.hh_s5cq07',
    '2018-19': 'sect6b4_hh_w4.s6bq07',
    '2021-22': 'sect6b4_hh_w5.s6bq07',
}
RECALL_WINDOW = '7 days'
# One amount covers what was paid and the respondent's estimate for free meals.
VALUATION = 'paid-or-estimated'


class EthiopiaFoodAwayError(Exception):
    """The release does not have the shape this table reads (GH #2323).

    Not a ValueError, KeyError or RuntimeError, so no fallback reads it as a
    failed build (CLAUDE.md, "A Failure Must Not Read as Absence").
    """


def _blank(value):
    return (not value.strip()) if isinstance(value, str) else pd.isna(value)


def _screen(value):
    if _blank(value):
        return pd.NA
    try:
        return SCREEN[' '.join(str(value).split()).lower()]
    except KeyError:
        raise EthiopiaFoodAwayError(
            f'Ethiopia food_away: unrecognised answer {value!r}; add the label '
            f'rather than serve it as missing') from None


def _code(value):
    code = '' if _blank(value) else str(value).split('.')[0].strip()
    if code not in ITEMS:
        raise EthiopiaFoodAwayError(f'Ethiopia food_away: unknown item id {value!r}')
    return code


def food_away(df):
    """One row per household and item group, as released.

    Raises on an unknown item id or answer, and on a blank or repeated
    ``(t, i, j)`` key: each release is a household-by-group grid, so either means
    the identifier is broken.
    """
    names = list(df.index.names)
    flat = df.reset_index()
    code = flat['j'].astype(object).map(_code)
    out = pd.DataFrame({
        't': flat['t'],
        'i': flat['i'],
        'j': code.map(ITEMS).astype('string'),
        'Consumed': pd.array([_screen(v) for v in flat['Consumed'].astype(object)],
                             dtype='boolean'),
        'Value': pd.to_numeric(flat['Value']).astype('Float64'),
        'RecallWindow': RECALL_WINDOW,
        'Question': flat['t'].map(QUESTION),
        'Code': code.astype('string'),
    })
    out['Valuation'] = pd.Series(VALUATION, index=out.index, dtype='string').where(
        out['Value'].notna())
    for column in ('RecallWindow', 'Question'):
        out[column] = out[column].astype('string')
    if out['Question'].isna().any():
        raise EthiopiaFoodAwayError('Ethiopia food_away: a wave with no QUESTION entry')
    bad = out['i'].map(_blank) | out.duplicated(['t', 'i', 'j'], keep=False)
    if bad.any():
        raise EthiopiaFoodAwayError(
            f'Ethiopia food_away: {int(bad.sum())} lines have a blank or repeated '
            f'(household, item) key')
    return out.set_index(names)
