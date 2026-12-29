"""GhanaLSS 1998-99 Section 9B food codes (GH #2376).

``SEC9B.DTA`` does not use the numbers printed on the questionnaire: from 070
on it is one higher, and 109-125 are the meat and vegetable items the form
leaves out.  The labels were one item off, and 108-125 were dropped.

The table below is the expected decode, written out.  Its source for every
code is Table A9.14 of the GLSS4 Report, which prints six weighted spending
figures per named item; see CONTENTS.org, "GLSS4 Section 9B".
"""
import ast
import re

import pandas as pd
import pytest

from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root

WAVE = countries_root() / 'GhanaLSS' / '1998-99' / '_'

#: Everything SEC9B records, in old cedis.
SEC9B_TOTAL = 1_035_160_260

#: SEC9B ``fdexpcd`` -> the GhanaLSS food name ``food_acquired`` serves.
CODE_TO_FOOD = {
    1: 'Guinea Corn/Sorghum',
    2: 'Maize',
    3: 'Millet',
    4: 'Rice',
    5: 'Maize (flour/dough)',  # Maize flour and products (not Koko)
    6: 'Bread',  # Bread, buns
    7: 'Biscuit',  # Biscuits
    8: 'Other Flours',  # Flour and other cereal products
    9: 'Cassava',
    10: 'Cocoyam',
    11: 'Plantain',
    12: 'Yam',
    13: 'Other Tubers',  # Other starchy roots and tubers
    14: 'Konkonte',
    15: 'Gari',
    16: 'Cassava (dough)',  # Cassava dough
    17: 'Other Starchy Products',
    18: 'Small Bean',  # Small beans
    19: 'Bambara Bean',  # Banbara Beans
    20: 'Broad Bean',  # Broad beans
    21: 'Groundnut',  # Groundnuts
    22: 'Other Pulses',
    23: 'Dawadawa',
    24: 'Kola Nut',
    25: 'Palm Nut',
    26: 'Other Oil Seeds',  # Other oil seeds and nuts
    27: 'Animals Fat',  # Animals Fats
    28: 'Oil (coconut)',  # Coconut oil
    29: 'Oil (groundnut)',  # Groundnut oil
    30: 'Oil (palm kernel)',  # Palm kernel oil
    31: 'Oil (palm)',  # Red palm oil
    32: 'Shea Butter',
    33: 'Margarine',
    34: 'Other Oils',  # Other Vegetable oil & fats
    35: 'Avocado',  # Avocado pear
    36: 'Banana',
    37: 'Mango',
    38: 'Orange',
    39: 'Pineapple',
    40: 'Other Fruits',  # Other fruits (not canned)
    41: 'Canned Fruits',  # Fruit canned
    42: 'Juice',  # Fruit juices
    60: 'Chicken',
    61: 'Duck',
    62: 'Guinea Fowl',
    63: 'Other Poultry',
    64: 'Egg',  # Chicken eggs
    65: 'Other Eggs',  # Other eggs (not chicken)
    66: 'Milk (fresh)',  # Fresh milk
    67: 'Milk (powder)',  # Milk powder
    68: 'Baby Milk',
    69: 'Milk (evaporated)',  # Milk tinned (unsweetened)
    70: 'Milk (tinned, condensed/unsweetened)',  # Milk tinned (Sweetened)
    71: 'Other Milk Products',  # Other milk products (Including butter & cheese)
    72: 'Fish (smoked)',  # Smoked fish
    73: 'Crustacean',  # Crustaceans (Lobster, crab Prawns etc)
    74: 'Fish (fresh and frozen)',
    75: 'Fish (dried)',
    76: 'Fish (fried)',
    77: 'Fish (canned)',  # Canned fish
    78: 'Other Fish',
    79: 'Sugar',
    80: 'Pepper (dried)',  # Pepper (dry)
    81: 'Salt',
    82: 'Other Condiments & Spices',
    83: 'Coffee',
    84: 'Chocolate',  # Chocolate Drinks
    85: 'Tea',
    86: 'Other Drinks',  # Other (not beverage)
    87: 'Cooked Rice and Stew',
    88: 'Soup',  # Fufu and Soup
    89: 'Soup',  # Tuo and Soup
    90: 'Banku',  # Banku and Stew
    91: 'Kenkey/Banku',  # Kenkey
    92: 'Koko',
    93: 'Other Prepared Meals',
    94: 'Jam',
    95: 'Honey',
    96: 'Confectionary (not frozen)',  # Confectionary not Frozen
    97: 'Ice Cream',  # Ice Cream, Ice Lollics
    98: 'Other Miscellaneous Food Items',
    99: 'Soft Drinks',  # Soft Drinks and Minerals
    100: 'Beer',  # Local and Imported Beer and Guinness
    101: 'Wine',  # Palm Wine
    102: 'Pito',
    103: 'Akpeteshie',  # Akpeteshie and Other Local Spirits
    104: 'Gin',
    105: 'Other Alcoholic Beverages',
    106: 'Cigarette',
    107: 'Tobacco',
    108: 'Other Tobacco',  # Other Tobacco Products
    109: 'Beef',  # Fresh Beef (Cattle)
    110: 'Goat',  # Goat (fresh)
    111: 'Mutton',  # Fresh Mutton
    112: 'Pork',
    113: 'Other Meat',  # Bushmeat
    114: 'Snail',
    115: 'Beef (corned)',  # Corned Beef
    116: 'Other Meat',  # Other Meat (except Poultry)
    117: 'Cocoyam Leaves',  # Cocoyam leaves (kontomire)
    118: 'Eggplant',  # Garden eggs
    119: 'Okra',  # Okro
    120: 'Onion',  # Onions and Shallot
    121: 'Pepper',  # Pepper (Green)
    122: 'Tomato (fresh)',  # Tomato
    123: 'Other Vegetables',  # Other Vegetable (not can)
    124: 'Tomato (paste)',  # Tomato Puree
    125: 'Other Canned Vegetables',
}

#: Section 8H (own production) has its own code list, which is not shifted.
CODE_8H = {21: 'Oil (palm)', 40: 'Tomato (fresh)', 41: 'Onion', 63: 'Beef', 66: 'Goat', 70: 'Egg'}

#: Table A9.14 of the GLSS4 Report (pp. 160-162): the item's printed name and the
#: average annual household cash spending on it (urban, rural, all Ghana), old cedis.
REPORT_TABLE_A9_14 = {
    70: ('Tinned milk (sweetened)', 5820, 719, 2589),
    71: ('Other products (e.g. butter, cheese)', 3491, 3686, 3614),
    72: ('Smoked fish', 217437, 209346, 212312),
    73: ('Crustaceans (prawns, etc.)', 6665, 2292, 3895),
    74: ('Fish (fresh & frozen)', 59160, 50807, 53869),
    75: ('Fish (dried)', 29235, 40842, 36586),
    76: ('Fish (fried)', 56464, 34141, 42325),
    77: ('Canned fish', 17388, 4523, 9239),
    78: ('Other fish', 11161, 7810, 9038),
    79: ('Sugar', 34637, 29301, 31258),
    80: ('Pepper (dry)', 18179, 13610, 15285),
    81: ('Salt', 9416, 15325, 13159),
    82: ('Other condiments & spices', 14604, 6675, 9582),
    83: ('Coffee', 1022, 381, 616),
    84: ('Chocolate drinks (eg. milo)', 29279, 12604, 18717),
    85: ('Tea', 8635, 1608, 4185),
    86: ('Other non-alcoholic beverages', 2096, 730, 1231),
    87: ('Cooked rice & stew', 106597, 41899, 65619),
    88: ('Fufu & soup', 40537, 14122, 23806),
    89: ('Tuo & soup', 13686, 4530, 7887),
    90: ('Banku & stew', 60396, 25951, 38579),
    91: ('Kenkey', 72670, 38374, 50948),
    92: ('Koko', 28319, 16671, 20942),
    93: ('Other prepared meals', 78869, 16810, 39562),
    94: ('Jam', 214, 78, 128),
    95: ('Honey', 1425, 509, 845),
    96: ('Confectionery (not frozen)', 1727, 556, 986),
    97: ('Ice cream, ice lollies, etc.', 12775, 2803, 6459),
    98: ('Other miscellaneous food items', 5034, 947, 2445),
    99: ('Soft drinks & minerals', 67292, 14603, 33920),
    100: ('Local & imported beer & Guinness', 32012, 8988, 17429),
    101: ('Palm wine', 1235, 2748, 2193),
    102: ('Pito', 6257, 13459, 10818),
    103: ('Akpeteshie & other local spirits', 19595, 37990, 31246),
    104: ('Gin', 4579, 5793, 5348),
    105: ('Other alcoholic beverages', 1930, 968, 1321),
    106: ('Cigarettes', 7194, 10476, 9273),
    107: ('Tobacco (processed)', 344, 1376, 998),
    108: ('Other tobacco products', 389, 1927, 1363),
    109: ('Fresh beef (cattle)', 113429, 34570, 63482),
    110: ('Goat (fresh)', 15202, 5781, 9235),
    111: ('Fresh mutton', 9414, 3592, 5726),
    112: ('Pork', 10745, 7604, 8756),
    113: ('Bushmeat', 9429, 13942, 12287),
    114: ('Snail', 6082, 2032, 3517),
    115: ('Corned beef', 3542, 602, 1680),
    116: ('Other meat (except poultry)', 5169, 3350, 4017),
    117: ('Cocoyam leaves (kontomire)', 12052, 2686, 6119),
    118: ('Garden eggs', 33030, 19210, 24277),
    119: ('Okro', 22676, 16590, 18821),
    120: ('Onions & shallots', 39264, 29561, 33119),
    121: ('Pepper (green)', 10831, 3945, 6470),
    122: ('Tomato', 93105, 44052, 62036),
    123: ('Other vegetables (not canned)', 8969, 1967, 4534),
    124: ('Tomato puree (canned)', 23232, 8724, 14043),
    125: ('Other canned vegetables', 446, 87, 219),
}


def _codes(column):
    """``{code: country food name}`` for one code column of the wave table."""
    wave = df_from_orgfile(WAVE / 'categorical_mapping.org',
                           name='harmonize_food', encoding='ISO-8859-1')
    country = df_from_orgfile(countries_root() / 'GhanaLSS' / '_' / 'categorical_mapping.org',
                              name='harmonize_food', encoding='ISO-8859-1')
    country = country[country['1998-99'].fillna('').astype(str).str.strip() != '']
    name = dict(zip(country['1998-99'].str.strip(), country['Preferred Label'].str.strip()))
    wave = wave[pd.to_numeric(wave[column], errors='coerce').notna()]
    codes = pd.to_numeric(wave[column]).astype(int)
    assert codes.is_unique, f'{column}: a code has two rows'
    return dict(zip(codes, wave['Preferred Label'].str.strip().map(name)))


def _decode():
    """``ghanalss.decode_food_codes``, without importing the country module
    (its imports read files relative to a wave directory)."""
    src = (countries_root() / 'GhanaLSS' / '_' / 'ghanalss.py').read_text()
    node = next(n for n in ast.parse(src).body
                if isinstance(n, ast.FunctionDef) and n.name == 'decode_food_codes')
    ns = {'pd': pd}
    exec(compile(ast.Module([node], []), 'ghanalss.py', 'exec'), ns)
    return ns['decode_food_codes']


def test_unsweetened_tinned_milk_has_one_name():
    """The food question and the price survey name the same tin in both years, and
    a call for a year's own names does not call other years' milk something else."""
    G = countries_root() / 'GhanaLSS'

    def table(where, name):
        t = df_from_orgfile(G / where / '_' / 'categorical_mapping.org', name=name,
                            encoding='ISO-8859-1')
        return t.apply(lambda c: c.astype(str).str.strip())

    country = table('.', 'harmonize_food').set_index('Preferred Label')
    evaporated, condensed = country.loc['Milk (evaporated)'], country.loc['Milk (tinned, condensed/unsweetened)']
    for wave, item in (('1991-92', 45), ('1998-99', 48)):
        food, price = table(wave, 'harmonize_food'), table(wave, 'harmonize_price_item')
        assert set(food.loc[pd.to_numeric(food['Code_9b'], errors='coerce') == 69, 'Preferred Label']) == {'Milk (evaporated)'}
        assert set(price.loc[pd.to_numeric(price['Code']) == item, 'Preferred Label']) == {'Milk (evaporated)'}
        assert evaporated[wave] == 'Milk (evaporated)'
    assert condensed['1998-99'] == 'Milk (tinned, sweetened)'
    assert condensed['1991-92'] in ('', 'nan', 'None')


def test_every_purchase_code_has_its_food():
    assert _codes('Code_9b') == CODE_TO_FOOD


def test_the_own_production_codes_are_not_shifted():
    got = _codes('Code_8h')
    assert {k: got[k] for k in CODE_8H} == CODE_8H


def test_the_documentation_list_uses_the_same_codes():
    t = df_from_orgfile(WAVE / 'categorical_mapping.org', name='fdexpcd',
                        encoding='ISO-8859-1')
    doc = dict(zip(t.iloc[:, 0].astype(int), t.iloc[:, 1].str.strip()))
    assert set(CODE_TO_FOOD) <= set(doc)
    assert (doc[70], doc[72], doc[73], doc[79]) == (
        'Milk tinned (Sweetened)', 'Smoked fish',
        'Crustaceans (Lobster, crab Prawns etc)', 'Sugar')


def test_a_code_without_a_label_stops_the_build():
    decode = _decode()
    labels = {72: 'Fish (smoked)', 73: 'Crustaceans'}
    assert list(decode(pd.Series([72.0, 73.0, 72.0]), labels, 'x')) == [
        'Fish (smoked)', 'Crustaceans', 'Fish (smoked)']
    with pytest.raises(ValueError, match=r'2 rows carry 1 food code.*126'):
        decode(pd.Series([72, 126, 126]), labels, '1998-99 Code_9b')
    with pytest.raises(ValueError, match='1 rows carry 1 food code'):
        decode(pd.Series([72, None]), labels, '1998-99 Code_9b')


def test_the_wave_script_decodes_both_sections_that_way():
    src = (WAVE / 'food_acquired.py').read_text()
    assert len(re.findall(r'= decode_food_codes\(', src)) == 2
    assert '.isin(set(food_' not in src


@pytest.mark.requires_s3
def test_the_report_names_the_same_items():
    """The evidence for every code from 070 on: GSS's own annual spending files,
    weighted, give the figures the Report prints beside each item's name.
    Tobacco (106-108) is in the non-food file."""
    from lsms_library.local_tools import get_dataframe
    data = countries_root() / 'GhanaLSS' / '1998-99' / 'Data'

    def read(name, code, amount):
        d = get_dataframe(str(data / name), convert_categoricals=False)
        return d.rename(columns={code: 'code', amount: 'spent'})[['clust', 'nh', 'code', 'spent']]

    hh = get_dataframe(str(data / 'POV_GH.DTA'), convert_categoricals=False)
    other = read('EXP9.DTA', 'nfdex2cd', 'dayexp')
    spent = pd.concat([read('EXP10.DTA', 'fdexpcd', 'foodexp'),
                       other[other['code'].isin([106, 107, 108])]])
    x = spent.merge(hh[['clust', 'nh', 'weight', 'loc2']], on=['clust', 'nh'])
    x['spent'] = x['spent'] * x['weight']
    areas = {'urban': [1], 'rural': [2], 'Ghana': [1, 2]}
    mean = pd.DataFrame({
        area: x[x['loc2'].isin(loc)].groupby('code')['spent'].sum()
        / hh.loc[hh['loc2'].isin(loc), 'weight'].sum()
        for area, loc in areas.items()})
    assert set(REPORT_TABLE_A9_14) == {c for c in CODE_TO_FOOD if c >= 70}
    for code, (item, *printed) in REPORT_TABLE_A9_14.items():
        assert list(mean.loc[code]) == pytest.approx(printed, rel=5e-4, abs=1), (code, item)


@pytest.mark.requires_s3
class TestServed:
    @pytest.fixture(scope='class')
    def bought(self):
        import lsms_library as ll
        fa = ll.Country('GhanaLSS').food_acquired(waves=['1998-99']).reset_index()
        return fa[fa['s'] == 'purchased']

    def test_every_food_is_served(self, bought):
        assert set(bought['j']) == set(CODE_TO_FOOD.values())

    def test_smoked_fish_is_bought_by_more_households_than_crustaceans(self, bought):
        n = bought.groupby('j')['i'].nunique()
        assert n['Fish (smoked)'] > 5 * n['Crustacean']

    def test_the_section_total_is_kept(self, bought):
        # Sum of s9bq1..s9bq6 over all 167,803 rows of SEC9B.DTA, old cedis.
        assert bought['Expenditure'].sum() == pytest.approx(SEC9B_TOTAL)

    def test_1991_unsweetened_milk_is_evaporated_milk(self):
        import lsms_library as ll
        c = ll.Country('GhanaLSS')
        n = c.food_acquired(waves=['1991-92']).index.get_level_values('j').value_counts()
        assert n['Milk (evaporated)'] == 4252
        assert 'Milk (tinned, condensed/unsweetened)' not in n
        p = c.community_prices(waves=['1991-92']).index.get_level_values('j')
        assert list(p).count('Milk (evaporated)') == 742
