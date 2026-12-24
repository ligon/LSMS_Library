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
    69: 'Milk (tinned, condensed/unsweetened)',  # Milk tinned (unsweetened)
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
CODE_8H = {40: 'Tomato (fresh)', 41: 'Onion', 63: 'Beef', 66: 'Goat', 70: 'Egg'}

#: Table A9.14 of the GLSS4 Report (pp. 160-162): average annual household cash
#: spending on the item, all Ghana, old cedis, by the item's printed name.
REPORT_TABLE_A9_14 = {
    'Tinned milk (unsweetened)': (69, 28155),
    'Tinned milk (sweetened)': (70, 2589),
    'Other products (e.g. butter, cheese)': (71, 3614),
    'Smoked fish': (72, 212312),
    'Crustaceans (prawns, etc.)': (73, 3895),
    'Canned fish': (77, 9239),
    'Sugar': (79, 31258),
    'Pepper (dry)': (80, 15285),
    'Salt': (81, 13159),
    'Kenkey': (91, 50948),
    'Local & imported beer & Guinness': (100, 17429),
    'Other alcoholic beverages': (105, 1321),
    'Fresh beef (cattle)': (109, 63482),
    'Goat (fresh)': (110, 9235),
    'Fresh mutton': (111, 5726),
    'Pork': (112, 8756),
    'Bushmeat': (113, 12287),
    'Snail': (114, 3517),
    'Corned beef': (115, 1680),
    'Other meat (except poultry)': (116, 4017),
    'Cocoyam leaves (kontomire)': (117, 6119),
    'Garden eggs': (118, 24277),
    'Okro': (119, 18821),
    'Onions & shallots': (120, 33119),
    'Pepper (green)': (121, 6470),
    'Tomato': (122, 62036),
    'Other vegetables (not canned)': (123, 4534),
    'Tomato puree (canned)': (124, 14043),
    'Other canned vegetables': (125, 219),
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
    """The evidence for the codes: GSS's own annual spending file, weighted,
    gives the figure the Report prints beside each item's name."""
    from lsms_library.local_tools import get_dataframe
    data = countries_root() / 'GhanaLSS' / '1998-99' / 'Data'
    hh = get_dataframe(str(data / 'POV_GH.DTA'), convert_categoricals=False)
    spent = get_dataframe(str(data / 'EXP10.DTA'), convert_categoricals=False)
    x = spent.merge(hh[['clust', 'nh', 'weight']], on=['clust', 'nh'])
    mean = ((x['foodexp'] * x['weight']).groupby(x['fdexpcd'].astype(int)).sum()
            / hh['weight'].sum())
    for item, (code, printed) in REPORT_TABLE_A9_14.items():
        assert mean[code] == pytest.approx(printed, rel=5e-4, abs=1), item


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
