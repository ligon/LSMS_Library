"""Ethiopia ``nonfood_expenditures``: the two non-food item lists (GH #2327).

Every wave's household form asks two lists of items, each with a Yes/No screen
("did your household purchase or pay for any [ITEM]?") and, after a Yes, "How
much did your household pay in total?" in Birr.  One list covers the last month,
the other the last 12 months.  Section 6 in 2011-12 to 2015-16 (forms p. 25, 22
and 31), section 7 after that (2018-19 form p. 40, 2021-22 sheet
``Sect7-Nonfood``).

The country ``mapping.py`` binds :func:`nonfood_expenditures` as the df_edit hook
of the five waves' blocks.  Each block reads both files; the item comes in as
``MonthItem`` or ``YearItem``, which is how the hook knows the list a line is
from.  Both lists number their items from 1, so the number alone names nothing.

What is a row (``_/CONTENTS.org`` has the counts):

- a Yes: the amount as recorded, a recorded 0 included, NA where it is blank;
- a blank or undocumented screen: the amount as recorded, NA where it is blank.
  The household gave no Yes or No, and that must not read as a No;
- a No is NOT a row, unless the release records an amount above zero with it.

``Answer`` says which of these a row is: yes, no, blank or undocumented.  An NA
amount is not evidence of a purchase.  Amounts are the Birr recorded for
the item's own window, never rescaled.
"""
import pandas as pd

# Served label, by wave and list, from the text the read gives the item.  The
# label is the form's wording with numbers, examples in brackets and age limits
# left out and spelling mended.  Two waves share a label when the forms name the
# same item, and do not when the form changed what it covers.
_MONTH = {
    'Matches': 'Matches',
    'Batteries': 'Batteries',
    "Candles (tua'af), incense": "Candles (tua'af), incense",
    'Laundry Soap': 'Laundry soap/OMO/endod/besana leaves',
    'Other Person Care Goods': 'Other personal care goods',
    'Charcoal': 'Charcoal',
    'Firewood': 'Firewood',
    'Kerosene': 'Kerosene',
    'Cigarettes, Tobacco, Suret, Gaya': 'Cigarettes, tobacco, suret, gaya',
    'Transport': 'Transport',
}
# The release labels code 5 "Hand Soap" in all three waves; the forms print
# "Hand soap" in 2011-12 and "Hand/body soap" from 2013-14.
_MONTH_W1 = {**_MONTH, 'Hand Soap': 'Hand soap'}
_MONTH_W2_W3 = {**_MONTH, 'Hand Soap': 'Hand/body soap', 'House rent': 'House rent'}
_MONTH_W4_W5 = {
    '1. Matches': 'Matches',
    '2. Batteries': 'Batteries',
    "3. Candles (tua'af), incense": "Candles (tua'af), incense",
    '4. Laundry soap/OMO/endod/besana leaves (local and imported)':
        'Laundry soap/OMO/endod/besana leaves',
    '5. Hand/body soap': 'Hand/body soap',
    '6. Other personal care goods (incl.sendel,matent, insecticides, salon, barber..)':
        'Other personal care goods',
    '7. Charcoal': 'Charcoal',
    '8. Firewood': 'Firewood',
    '9. Kerosene': 'Kerosene',
    '10. Cigarettes, tobacco, suret, gaya': 'Cigarettes, tobacco, suret, gaya',
    '11. Transport': 'Transport',
    '12. Salary for survantes, guards, baby-sitters':
        'Salary for servants, guards, baby-sitters',
}
_YEAR = {
    'Clothes/shoes/fabric for Boys': 'Clothes/shoes/fabric for boys',
    'Clothes/shoes/fabric for Girls': 'Clothes/shoes/fabric for girls',
    'Kitchen equipment': 'Kitchen equipment',
    'Linens': 'Linens',
    'Furniture': 'Furniture',
    'Lamp/torch': 'Lamp/torch',
    'Ceremonial Expenses': 'Ceremonial expenses',
    'Contributions to IDDIR': 'Contributions to IDDIR',
    'Taxes and levies': 'Taxes and levies',
}
# "Donations to the church" in all three releases; the 2013-14 and 2015-16 forms
# print "Donations to the churches and mosques".
_CHURCH = 'Donations to the church'
_YEAR_W1 = {
    **_YEAR,
    'Clothes/shoes/fabric for Men': 'Clothes/shoes/fabric for men',
    'Clothes/shoes/fabric for Woman': 'Clothes/shoes/fabric for women',
    _CHURCH: 'Donations to the church',
}
_YEAR_W2 = {**_YEAR_W1, _CHURCH: 'Donations to the churches and mosques'}
_YEAR_W3 = {
    **_YEAR,
    'Clothes/shoes/fabric for Adult Men': 'Clothes/shoes/fabric for men',
    'Clothes/shoes/fabric for Adult Woman': 'Clothes/shoes/fabric for women',
    _CHURCH: 'Donations to the churches and mosques',
}
_YEAR_W4 = {
    '1. Clothes/shoes/fabric for MEN (18 years and older)': 'Clothes/shoes/fabric for men',
    '2. Clothes/shoes/fabric for WOMEN (18 years and older)': 'Clothes/shoes/fabric for women',
    '3. Clothes/shoes/fabric for BOYS (less than 18 years)': 'Clothes/shoes/fabric for boys',
    '4. Clothes/shoes/fabric for GIRLS (less than 18 years)': 'Clothes/shoes/fabric for girls',
    '5. Kitchen equipment (cooking pots, etc.)': 'Kitchen equipment',
    '6. Linens (sheets, towels,blankets)': 'Linens',
    '7. Furniture': 'Furniture',
    '8. Lamp/torch/solare power': 'Lamp/torch/solar power',
    '9. Ceremonial expenses': 'Ceremonial expenses',
    '10. Contributions to informal social security institutions (inc. IDDIR, mahiber..)':
        'Contributions to informal social security institutions',
    '11. Donations to religious institutions (Incl. churches and mosques..)':
        'Donations to religious institutions',
}
_YEAR_W5 = {
    **_YEAR_W4,
    '12. Contribution to community Development activities '
    '(road, school, health, water etc developments)':
        'Contribution to community development activities',
    '13. Contribution to Social and political activities '
    '(Red cross, sport, poletical partieis...)':
        'Contribution to social and political activities',
}

# Only items the release has lines for.  On the form but not released: 2018-19
# annual items 12 and 13, 2021-22 monthly item 13 (House rent).
ITEMS = {
    '2011-12': {'MonthItem': _MONTH_W1, 'YearItem': _YEAR_W1},
    '2013-14': {'MonthItem': _MONTH_W2_W3, 'YearItem': _YEAR_W2},
    '2015-16': {'MonthItem': _MONTH_W2_W3, 'YearItem': _YEAR_W3},
    '2018-19': {'MonthItem': {**_MONTH_W4_W5, '13. House rent': 'House rent'},
                'YearItem': _YEAR_W4},
    '2021-22': {'MonthItem': _MONTH_W4_W5, 'YearItem': _YEAR_W5},
}

# One value for the monthly list in every wave.  The forms ask "Over the past one
# month" to 2018-19 and "Over the past 30 days" in 2021-22; the 2018-19 file's labels
# and the 2021-22 manual treat the two as the same window (_/CONTENTS.org).
WINDOW = {wave: {'MonthItem': '30 days', 'YearItem': '12 months'} for wave in ITEMS}

SCREEN = {'yes': 'yes', 'no': 'no', '1. yes': 'yes', '2. no': 'no'}
# The 2013-14 monthly file holds 16 screens coded 0, 3, 4 or 5.  Neither the form
# nor the file gives them a meaning, so they are not read as a No.
UNDOCUMENTED = {('2013-14', 'MonthItem'): {0, 3, 4, 5}}


class EthiopiaNonfoodError(Exception):
    """The release does not have the shape this table reads (GH #2327).

    Not a ValueError, KeyError or RuntimeError, so no fallback reads it as a
    failed build (CLAUDE.md, "A Failure Must Not Read as Absence").
    """


def _blank(value):
    return (not value.strip()) if isinstance(value, str) else pd.isna(value)


def _screen(value, wave, item_list):
    if _blank(value):
        return 'blank'
    if isinstance(value, str):
        answer = SCREEN.get(' '.join(value.split()).lower())
        if answer:
            return answer
    elif value in UNDOCUMENTED.get((wave, item_list), ()):
        return 'undocumented'
    raise EthiopiaNonfoodError(
        f'Ethiopia nonfood_expenditures: {wave} {item_list} has an unknown answer {value!r}')


def _one_list(lines, wave, item_list):
    """The served lines of one wave's list."""
    where = f'Ethiopia nonfood_expenditures: {wave} {item_list}'
    labels = ITEMS[wave][item_list]
    item = lines[item_list].map(lambda text: ' '.join(str(text).split()))
    if set(item) != set(labels):
        raise EthiopiaNonfoodError(
            f'{where}: the items are not the ones expected: '
            f'{sorted(set(item) ^ set(labels))}')
    screen = lines['Screen'].map(lambda value: _screen(value, wave, item_list))
    amount = pd.to_numeric(lines['Expenditure']).astype('float64')
    # A block reading two files serves a misnamed variable as all blank.
    if not (screen == 'yes').any() or not amount.notna().any():
        raise EthiopiaNonfoodError(f'{where}: no Yes, or no amount; check the variable names')
    if (amount < 0).any():
        raise EthiopiaNonfoodError(f'{where}: a negative amount')
    out = pd.DataFrame({
        't': wave,
        'i': lines['i'],
        'j': item.map(labels),
        'Expenditure': amount,
        'RecallWindow': WINDOW[wave][item_list],
        'Answer': screen,
    })
    bad = out['i'].map(_blank) | out.duplicated(['i', 'j'], keep=False)
    if bad.any():
        raise EthiopiaNonfoodError(
            f'{where}: {int(bad.sum())} lines have a blank or repeated (household, item) key')
    return out[(screen != 'no') | (amount > 0)]


def nonfood_expenditures(df):
    """One row per household and item, less the items answered No (GH #2327)."""
    names = list(df.index.names)
    flat = df.reset_index()
    in_list = flat[['MonthItem', 'YearItem']].notna()
    if not (in_list.sum(axis=1) == 1).all():
        raise EthiopiaNonfoodError(
            'Ethiopia nonfood_expenditures: a line with no item, or an item in both lists')
    out = pd.concat([_one_list(flat[in_list[item_list] & (flat['t'] == wave)], wave, item_list)
                     for wave in flat['t'].unique() for item_list in in_list],
                    ignore_index=True)
    if out.groupby(['t', 'j'])['RecallWindow'].nunique().gt(1).any():
        raise EthiopiaNonfoodError(
            'Ethiopia nonfood_expenditures: one label is in both lists of a wave')
    for column in ('j', 'RecallWindow', 'Answer'):
        out[column] = out[column].astype('string')
    return out.set_index(names)
