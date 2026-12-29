"""Which lines of Nigeria's non-food lists are rows (GH #2326, #2346).

Every list asks, item by item, whether the household bought it, and after a Yes
for the amount.  The rule is the one Ethiopia's table follows
(``Ethiopia/_/ethiopia_nonfood.py``, GH #2327), so that a row means the same in
both.  Maintainer ruling, 2026-12-23:

- a Yes: the amount as recorded, a recorded 0 included, NA where it is blank;
- a blank or undocumented Yes/No question: the amount as recorded, NA where it is
  blank.  It must not read as a No;
- a No is NOT a row, unless an amount above zero is recorded beside it.

``Answer`` says which of these a row is.  An NA amount is not evidence of a purchase.
Counts by round: ``_/CONTENTS.org``.
"""
import numpy as np
import pandas as pd

# W1-W4 release the codes, W5 the value labels.
SCREEN = {1: 'yes', 2: 'no', '1. YES': 'yes', '2. NO': 'no'}
# One line of 2016Q1's 30-day list has the code 0, which no document explains.
UNDOCUMENTED = {('2016Q1', 's11bq3'): {0}}


class NigeriaNonfoodError(Exception):
    """The release does not have the shape this table reads."""


def _one_list(lines, t, windows, labels):
    """The served rows of one released file, which is one list of one round."""
    # One list per file, so exactly one amount question; the Yes/No is the one before.
    amount, = [c for c in lines.columns if c in windows]
    stem, number = amount.rsplit('q', 1)
    screen = f'{stem}q{int(number) - 1}'
    where = f'Nigeria nonfood_expenditures: {t} {amount}'

    code = lines['item_cd']
    if not pd.api.types.is_numeric_dtype(code):
        code = code.astype(str).str.extract(r'^(\d+)\. ')[0].astype(float)  # '201. Kerosene'
    item = code.map({int(k): label for k, label in labels.items() if label})
    if item.isna().any():
        raise NigeriaNonfoodError(
            f'{where}: {int(item.isna().sum())} lines have an item code that '
            f'nonfood_items.json does not name')

    asked = lines[screen].astype(object)
    known = {**SCREEN, **dict.fromkeys(UNDOCUMENTED.get((t, screen), ()), 'undocumented')}
    answer = asked.map(known).where(asked.notna(), 'blank')
    if answer.isna().any():
        raise NigeriaNonfoodError(
            f'{where}: unknown answers {sorted(set(asked[answer.isna()]), key=str)}')

    paid = pd.to_numeric(lines[amount]).astype('float64')
    if (paid < 0).any() or np.isinf(paid).any():
        raise NigeriaNonfoodError(f'{where}: a negative or infinite amount')

    out = pd.DataFrame({'t': t,
                        'i': lines['hhid'].astype(int).astype(str),
                        'j': item,
                        'Expenditure': paid,
                        'RecallWindow': windows[amount],
                        'Answer': answer})
    for column in ('RecallWindow', 'Answer'):
        out[column] = out[column].astype('string')
    return out[(answer != 'no') | (paid > 0)]


def nonfood_rows(lists, windows, labels):
    """(t, i, j) rows from *lists*, pairs of a round and one released file.

    ``windows``: round -> amount question -> recall window.  ``labels``: round ->
    item code -> label (``nonfood_items.json``).  Nothing is annualised or summed.
    """
    x = pd.concat([_one_list(lines, t, windows[t], labels[t]) for t, lines in lists])
    x = x.set_index(['t', 'i', 'j'])
    if not x.index.is_unique:
        raise NigeriaNonfoodError(
            f'{int(x.index.duplicated().sum())} duplicate (t, i, j) rows. '
            f'Fix the key; do NOT reduce here (GH #323).')
    # A (t, j) has one window because each label is in one list of its round.
    if x.groupby(['t', 'j'])['RecallWindow'].nunique(dropna=False).gt(1).any():
        raise NigeriaNonfoodError('one label is in two lists of a round')
    if set(x.index.unique('t')) != set(windows):
        raise NigeriaNonfoodError('a round has no rows')
    return x
