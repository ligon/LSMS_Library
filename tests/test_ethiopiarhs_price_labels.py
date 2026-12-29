"""EthiopiaRHS: a priced food has the name the household food has (GH #2340)."""
from pathlib import Path

import pytest

from lsms_library.local_tools import df_from_orgfile

ORG = (Path(__file__).parents[1] / 'lsms_library' / 'countries' / 'EthiopiaRHS'
       / '_' / 'categorical_mapping.org')
ROUNDS = ('1994b', '1995', '1997')   # the rounds that share the price codes


def _table(name):
    df = df_from_orgfile(str(ORG), name=name, to_numeric=False).astype(str)
    df.columns = [c.strip() for c in df.columns]
    return df.apply(lambda c: c.str.strip())


@pytest.fixture(scope='module')
def food():
    return _table('harmonize_food')


@pytest.fixture(scope='module')
def price():
    return _table('harmonize_community_food').set_index('Code')['Preferred Label']


def test_every_price_label_is_a_food_label(food, price):
    assert set(price) <= set(food['Preferred Label'])


def test_one_code_has_two_names_only_where_contents_org_says_why(food, price):
    differ = {}
    for wave in ROUNDS:
        names = food[food[wave] != '---'].set_index(wave)['Preferred Label']
        for code in price.index.intersection(names.index):
            if names[code] != price[code]:
                differ.setdefault(code, {})[wave] = (names[code], price[code])
    teff, tella = ('Teff', 'Teff (white)'), ('Tella', 'Tej')
    tobacco = ('Tobacco', 'Lettuce')
    assert differ == {
        '1': {'1994b': teff, '1995': teff},
        '28': {'1994b': tobacco, '1997': tobacco},
        '71': {'1994b': tella, '1995': tella, '1997': tella},
    }


def test_code_62_is_mutton_or_goat_in_every_round(food, price):
    row = food.set_index('Preferred Label').loc['Mutton/Goat']
    assert {row[w] for w in ROUNDS} == {'62'}
    assert price['62'] == 'Mutton/Goat'


def test_prices_left_out_on_purpose(price):
    """CONTENTS.org, "Prices that are not served": 83 is a filler of 1.00 birr,
    77 has no name in the food table, and no list names the codes above 100."""
    assert not {'77', '83'} & set(price.index)
    assert max(int(c) for c in price.index) < 100
