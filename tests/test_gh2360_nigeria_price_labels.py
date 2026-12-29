"""Nigeria community prices, 2011Q1 and 2013Q1: an item keeps its own label (GH #2360).

The item list is the one printed in Section C8 of the two post-harvest community
questionnaires.  The value labels of ``item_cd`` in the two released Stata files
(``Post Harvest Wave N/Community/sectc8_harvestwN.dta``) name the same goods; the CSV
files read here carry none.
"""
import importlib.util
import warnings

import pandas as pd
import pytest

from lsms_library.local_tools import df_from_orgfile, get_dataframe
from lsms_library.paths import countries_root

NIGERIA = countries_root() / 'Nigeria'
FILES = {'2011Q1': ('2010-11/Data/sectc8_harvestw1.csv', 'sc8q2'),
         '2013Q1': ('2012-13/Data/sectc8_harvestw2.csv', 'c8q2')}

# Codes printed as they are.  106 and 61 are on the 2011Q1 list only.
PLAIN = [1, 2, 3, 4, 5, 7, 8, 9, 10, 11, 20, 21, 22, 23, 24, *range(30, 39), *range(50, 56),
         *range(60, 66), *range(70, 77), 78, *range(80, 89), 90, 91, *range(101, 110), 111,
         *range(120, 124), 125, 126, *range(130, 135), 136, *range(140, 148), 150, 152, 154,
         *range(170, 176), *range(181, 185), 201, 202, 204, 903, 904, 905, 906]
# Codes whose last digit is a size or container of the item before it.
SIZED = {151: 3, 153: 3, 155: 3, 160: 2, 161: 3, 162: 2, 180: 2, 190: 2, 200: 3, 203: 3,
         900: 4, 901: 4}
# Codes on the 2013Q1 list only, each with its own entry.
OTHER_GOOD = {611: 'Groundnuts (shelled)', 612: 'Groundnuts (unshelled)',
              1061: 'Fresh Pepper', 1062: 'Dry Pepper',
              1911: 'Salt', 1912: 'Salt', 1921: 'Ground Ogbono', 1922: 'Unground Ogbono',
              1931: 'Melon (shelled)', 1932: 'Melon (unshelled)'}
# Different printed items under one label on purpose.
SHARED = {'Maize': {3, 4},                          # white, yellow
          'Salt': {1911, 1912},                     # wrap, container
          'Butter/Margarine': {73, 78},
          'Wild game meat': {123, 134},             # game birds, wild game meat
          'Beer (local and imported)': {900, 901}}  # beer, stout


@pytest.fixture(scope='module')
def nigeria():
    spec = importlib.util.spec_from_file_location('nigeria_2360', NIGERIA / '_/nigeria.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize('code, label', [
    (140, 'Fish--fresh'), (144, 'Fish--fried'), (150, 'Fresh milk'), (154, 'Soya milk'),
    *OTHER_GOOD.items()])
def test_the_relabelled_items_and_their_neighbours(nigeria, code, label):
    assert nigeria._resolve_w1w2_price_item(code)[0] == label


def test_only_a_size_digit_falls_back_to_the_item_before_it(nigeria):
    own = nigeria._W1W2_PRICE_ITEM
    for base, sizes in SIZED.items():
        for digit in range(1, sizes + 1):
            assert base * 10 + digit not in own
            assert nigeria._resolve_w1w2_price_item(base * 10 + digit)[0] == own[base]
    assert set(PLAIN) | set(OTHER_GOOD) <= set(own)


def test_two_items_share_a_label_only_where_listed(nigeria):
    items = {}
    for code in [*PLAIN, *SIZED, *OTHER_GOOD]:
        items.setdefault(nigeria._W1W2_PRICE_ITEM[code], set()).add(code)
    assert {label: codes for label, codes in items.items() if len(codes) > 1} == SHARED


def test_every_label_is_registered_with_an_aggregate(nigeria):
    table = df_from_orgfile(NIGERIA / '_/categorical_mapping.org', name='harmonize_food')
    named = table.set_index(table['Preferred Label'].astype('string').str.strip())['Aggregate Label']
    groups = named.astype('string').str.strip().groupby(level=0).unique().map(sorted).to_dict()
    assert sorted(set(nigeria._W1W2_PRICE_ITEM.values()) - set(groups)) == []
    assert groups['Fish--fried'] == ['Fish--fried']
    assert groups['Fish--fresh'] == ['Fish--fresh']
    assert groups['Soya milk'] == ['Soya milk']
    assert groups['Cowpeas (brown or white)'] == ['Cowpea']
    assert groups['Palm nuts'] == ['Palm nuts']


# Served rows by round: the relabelled items, the items they were confused with, all rows.
SERVED = {
    '2011Q1': {'Fish--fried': 210, 'Fish--fresh': 217, 'Soya milk': 64, 'Fresh milk': 123,
               'Pepper': 441, 'Fresh Pepper': 0, 'Groundnuts': 416,
               'Cowpeas (brown or white)': 188, 'Brown beans': 0, 'Palm nuts': 103, 'Palm kernel': 0, 'all': 30628},
    '2013Q1': {'Fish--fried': 134, 'Fish--fresh': 223, 'Soya milk': 87, 'Fresh milk': 123,
               'Fresh Pepper': 378, 'Dry Pepper': 234, 'Groundnuts (shelled)': 407,
               'Groundnuts (unshelled)': 245, 'Cowpeas (brown or white)': 232, 'Palm nuts': 126, 'Salt': 612, 'Ground Ogbono': 141,
               'Unground Ogbono': 206, 'Melon (shelled)': 217, 'Melon (unshelled)': 128, 'all': 32543},
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', sorted(FILES))
def test_served_counts(nigeria, t):
    path, price = FILES[t]
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        raw = get_dataframe(str(NIGERIA / path), convert_categoricals=False)
        served = nigeria.community_prices_for_wave(
            t, [dict(df=raw, dec=raw, ea='ea', item='item_cd', price=price, unit=None)], mode='names')
    rows = served.reset_index()['j'].value_counts()
    want = {**SERVED[t], 'Other vegetables (fresh or canned)': 0}
    got = {label: len(served) if label == 'all' else int(rows.get(label, 0)) for label in want}
    assert got == want
    known = {*PLAIN, *OTHER_GOOD, *(b * 10 + d for b, n in SIZED.items() for d in range(1, n + 1)),
             6, 2004}  # one row each, on neither printed list
    listed = pd.to_numeric(served.reset_index()['variety']).isin(known)
    assert bool(listed.all())
