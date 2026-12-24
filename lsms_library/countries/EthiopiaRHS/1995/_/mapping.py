"""1995 hooks: five households of food3.dta are served under their right number (GH #1883).

The round's raw food module (_dataverse_archive/r3p3s6a3.tab) has the rows of
these five under other household numbers.  The evidence is in
EthiopiaRHS/_/CONTENTS.org, 2026-12-24.
"""
from pathlib import Path

import pandas as pd

import lsms_library._formatting_leaf as _leaf

_base_food_acquired, _base_sample = _leaf.load_bindings(
    Path(__file__).absolute().parents[2] / '_' / 'ethiopiarhs.py',
    callables=('food_acquired', 'sample'))

RENUMBERED_KEY = 'EthiopiaRHS::food_acquired::household-number-of-raw-module'

#: Reviewed one by one, 2026-12-24.  Number in food3.dta: (number in the raw module,
#: item codes q36_1b that food3.dta has under the first, and under the second).
RENUMBERED = {
    '8_62': ('8_61', (5, 45, 54, 81, 83), ()),
    '10_23': ('10_24', (4, 7, 9, 14, 16, 67, 71, 75, 81, 82, 85), (31,)),
    '10_38': ('10_40', (4, 5, 16, 81), ()),
    '10_86': ('10_64', (1, 4, 6, 9, 14, 16, 31, 33, 41, 57, 61, 62, 67, 68, 71,
                        73, 75, 81, 82, 83), ()),
    '10_527': ('10_528', (4, 16, 81, 85), ()),
}


class HouseholdNumberError(Exception):
    """food3.dta no longer matches the reviewed list of wrong numbers.

    Not a ``ValueError`` / ``RuntimeError``: no reader may take it for a failed build.
    """


def derive_household_number(i, item):
    """The household number to serve for each food row, and where it differs.

    ``i`` is the recorded household and ``item`` the item code, one value per row of
    food3.dta.  Refuses unless each of the five, and the household it belongs to, has
    exactly the items of the reviewed list.
    """
    for old, (new, items, own) in RENUMBERED.items():
        for number, expected in ((old, items), (new, own)):
            found = tuple(sorted(item[(i == number).fillna(False)].dropna().astype(int)))
            if found != expected:
                raise HouseholdNumberError(
                    f'EthiopiaRHS 1995: food3.dta has items {found} for household '
                    f'{number}, and the reviewed list has {expected}.  Check '
                    'RENUMBERED in 1995/_/mapping.py against the file.')
    wrong = i.isin(list(RENUMBERED))
    return i.where(~wrong, i.map({k: v[0] for k, v in RENUMBERED.items()})), wrong


def food_acquired(df):
    levels = list(df.index.names)
    flat = df.reset_index()
    flat['i'], wrong = derive_household_number(flat['i'], flat['food_item'])
    flat['Derivation'] = pd.Series(pd.NA, index=flat.index, dtype='string').mask(
        wrong, RENUMBERED_KEY)
    return _base_food_acquired(flat.set_index(levels))


def sample(df):
    levels = list(df.index.names)
    flat = df.reset_index()
    food = flat['food_row'].notna()
    roster = set(flat.loc[~food, 'i'].dropna())
    for old, (new, _, _) in RENUMBERED.items():
        if old in roster or new not in roster:
            raise HouseholdNumberError(
                f'EthiopiaRHS 1995: demo123.dta should have household {new} and '
                f'no {old}.  Check RENUMBERED in 1995/_/mapping.py.')
    served, _ = derive_household_number(flat.loc[food, 'i'], flat.loc[food, 'food_item'])
    flat.loc[food, 'i'] = served
    return _base_sample(flat.set_index(levels))


def inputs_household_number(wave='1995'):
    """food3.dta's rows of the five, as released: q1c and q2 are the recorded number.

    Indexed by the served ``(t, i, j)``, so they join to ``food_acquired``, which has
    one row per item and source.
    """
    if wave != '1995':
        raise ValueError(f'The wrong numbers are in the 1995 food file, not {wave!r}')
    from lsms_library.country import Country
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root

    raw = get_dataframe(str(countries_root() / 'EthiopiaRHS/1995/Data/food3.dta'),
                        convert_categoricals=False)
    recorded = raw['q1c'].map(format_id) + '_' + raw['q2'].map(format_id)
    served, wrong = derive_household_number(recorded, raw['q36_1b'])
    foods = Country('EthiopiaRHS').categorical_mapping['harmonize_food']
    label = dict(zip(foods['1995'].map(format_id), foods['Preferred Label']))
    out = raw[wrong].copy()
    out['t'] = wave
    out['i'] = served[wrong]
    code = raw.loc[wrong, 'q36_1b'].map(format_id)
    out['j'] = code.map(label).fillna(code)     # an unlisted code is served as it is
    return out.set_index(['t', 'i', 'j'])
