"""GhanaLSS 1991-92 food codes, and the market price names of mutton, pito and
palm oil (GH #2393).

The two tables are the expected decode, written out.  The comment on each line is
the item as the household questionnaire prints it beside that code
(``G3QPartB.pdf``, pp. 20-28 for purchases and pp. 9-12 for own production).
"""
import pandas as pd
import pytest

from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root

ROOT = countries_root() / 'GhanaLSS'

#: Section 9B ``fdexpcd`` -> the food name ``food_acquired`` serves.
BOUGHT = {
    1: 'Guinea Corn/Sorghum',  # Guinea corn/Sorghum
    2: 'Maize',  # Maize
    3: 'Millet',  # Millet
    4: 'Rice',  # Rice
    5: 'Maize (flour/dough)',  # Maize Flour and Products (not Koko)
    6: 'Bread',  # Bread, buns
    7: 'Biscuit',  # Biscuits
    8: 'Other Flours',  # Flour and other cereal products
    9: 'Cassava',  # Cassava
    10: 'Cocoyam',  # Cocoyam
    11: 'Plantain',  # Plantain
    12: 'Yam',  # Yam
    13: 'Other Tubers',  # Other starchy roots and tubers
    14: 'Konkonte',  # Kokonte
    15: 'Gari',  # Gari
    16: 'Cassava (dough)',  # Cassava Dough
    17: 'Other Starchy Products',  # Other starchy products
    18: 'Small Bean',  # Small Beans
    19: 'Bambara Bean',  # Babara Beans
    20: 'Broad Bean',  # Broad Beans
    21: 'Groundnut',  # Groundnuts
    22: 'Other Pulses',  # Other Pulses
    23: 'Dawadawa',  # Dawadawa
    24: 'Kola Nut',  # Kolanut
    25: 'Palm Nut',  # Palmnut
    26: 'Other Oil Seeds',  # Other Oil Seeds and Nuts
    27: 'Animals Fat',  # Animal Fats
    28: 'Oil (coconut)',  # Coconut Oil
    29: 'Oil (groundnut)',  # Groundnut Oil
    30: 'Oil (palm kernel)',  # Palm Kernel Oil
    31: 'Oil (palm)',  # Red Palm Oil
    32: 'Shea Butter',  # Shea Butter
    33: 'Margarine',  # Margarine
    34: 'Other Oils',  # Other Vegetable Oil & Fats
    35: 'Avocado',  # Avocado Pear
    36: 'Banana',  # Banana
    37: 'Mango',  # Mango
    38: 'Orange',  # Orange
    39: 'Pineapple',  # Pinneapple
    40: 'Other Fruits',  # Other Fruits (not canned)
    41: 'Canned Fruits',  # Fruit Canned
    42: 'Juice',  # Fruit Juices
    43: 'Cocoyam Leaves',  # Cocoyam leaves (kontomire)
    44: 'Eggplant',  # Garden eggs
    45: 'Okra',  # Okro
    46: 'Onion',  # Onions and Shallot
    47: 'Pepper',  # Pepper (Green)
    48: 'Tomato (fresh)',  # Tomato
    49: 'Other Vegetables',  # Other Vegetable (not can)
    50: 'Tomato (paste)',  # Tomato Puree
    51: 'Other Canned Vegetables',  # Other Canned Vegetables
    52: 'Beef (corned)',  # Corned Beef
    53: 'Beef',  # Fresh Beef (Cattle)
    54: 'Other Meat',  # Bushmeat
    55: 'Goat',  # Goat (fresh)
    56: 'Mutton',  # Fresh Mutton
    57: 'Pork',  # Pork
    58: 'Snail',  # Snail
    59: 'Other Meat',  # Other Meat(except Poultry)
    60: 'Chicken',  # Chicken
    61: 'Duck',  # Duck
    62: 'Guinea Fowl',  # Guinea Fowl
    63: 'Other Poultry',  # Other Poultry
    64: 'Egg',  # Chicken Eggs
    65: 'Other Eggs',  # Other Eggs (not Chicken)
    66: 'Milk (fresh)',  # Fresh Milk
    67: 'Milk (powder)',  # Milk Powder
    68: 'Baby Milk',  # Baby Milk
    69: 'Milk (evaporated)',  # Milk Tinned (unsweetened)
    70: 'Other Milk Products',  # Other Milk Products (including butter & cheese)
    71: 'Fish (smoked)',  # Smoked Fish
    72: 'Crustacean',  # Crustaceans (Lobster, Crab, Prawns etc.)
    73: 'Fish (fresh and frozen)',  # Fish (Fresh and Frozen)
    74: 'Fish (dried)',  # Fish (Dried)
    75: 'Fish (fried)',  # Fish (Fried)
    76: 'Fish (canned)',  # Canned Fish
    77: 'Other Fish',  # Other Fish
    78: 'Sugar',  # Sugar
    79: 'Pepper (dried)',  # Pepper (dry)
    80: 'Salt',  # Salt
    81: 'Other Condiments & Spices',  # Other Condiments & Spicies
    82: 'Coffee',  # Coffee
    83: 'Chocolate',  # Chocolate Drinks (including Milo)
    84: 'Tea',  # Tea
    85: 'Other Drinks',  # Other (not beverage)
    86: 'Cooked Rice and Stew',  # Cooked Rice and Stew
    87: 'Soup',  # Fufu and Soup
    88: 'Soup',  # Tuo and Soup
    89: 'Banku',  # Banku and Stew
    90: 'Kenkey/Banku',  # Kenkey
    91: 'Koko',  # Koko
    92: 'Other Prepared Meals',  # Other Prepared Meals
    93: 'Jam',  # Jams
    94: 'Honey',  # Honey
    95: 'Confectionary (not frozen)',  # Confectionary not Frozen
    96: 'Ice Cream',  # Ice Cream, Ice Lollics etc
    97: 'Other Miscellaneous Food Items',  # Other Miscellaneous Food items
    98: 'Soft Drinks',  # Soft Drinks and Minerals
    99: 'Beer',  # Local and Imported Beer [and Guinness]
    100: 'Wine',  # Palm Wine
    101: 'Pito',  # Pito
    102: 'Akpeteshie',  # Akpeteshie and other local
    103: 'Gin',  # Gin
    104: 'Other Alcoholic Beverages',  # Other Alcoholic Beverages
    105: 'Cigarette',  # Cigarette
    106: 'Tobacco',  # Tobacco (Processed)
    107: 'Other Tobacco',  # Other Tobacco Products (excluding Cigarette)
}

#: Section 8H ``homagrcd`` -> the food name ``food_acquired`` serves.
OWN_PRODUCTION = {
    1: 'Rice',  # Rice (paddy, grain)
    2: 'Maize (cob)',  # Maize - cob (fresh)
    3: 'Maize (flour/dough)',  # Maize - flour/dough
    4: 'Guinea Corn/Sorghum',  # Sorghum
    5: 'Millet',  # Millet grain
    6: 'Millet (flour)',  # Millet flour
    7: 'Guinea Corn/Sorghum',  # Guinea corn
    8: 'Other Grains',  # Other grains
    9: 'Other Flours',  # Other flours
    10: 'Cassava',  # Cassava - roots
    11: 'Gari',  # Cassava - gari
    12: 'Cassava (dough)',  # Cassava - (other forms)
    13: 'Yam',  # Yams
    14: 'Cocoyam',  # Cocoyams
    15: 'Plantain',  # Plantain
    16: 'Sweet Potato',  # Sweet potatoes
    17: 'Other Tubers',  # Other roots & tubers
    20: 'Bambara Bean',  # Banbara beans
    21: 'Oil (palm)',  # Palm oil
    22: 'Cowpea',  # Cowpeas
    23: 'Groundnut',  # Groundnuts (roasted or raw)
    24: 'Other Pulses',  # Other Pulses or legumes
    25: 'Palm Nut',  # Palm nuts
    26: 'Coconut (fresh)',  # Coconuts
    27: 'Oil (coconut)',  # Coconut oil
    28: 'Other Oil Seeds',  # Other nuts, & seeds
    30: 'Banana',  # Bananas
    31: 'Watermelon',  # Water Melon
    32: 'Orange',  # Oranges, tangerines
    33: 'Mango',  # Mangoes
    34: 'Pawpaw',  # Pawpaw
    35: 'Avocado',  # Avocado pears
    36: 'Pineapple',  # Pineapples
    37: 'Other Fruits',  # Other fruits
    40: 'Tomato (fresh)',  # Tomatoes
    41: 'Onion',  # Onions
    42: 'Carrot',  # Carrots
    43: 'Okra',  # Okra
    44: 'Eggplant',  # Garden eggs, Cucumbers
    45: 'Pepper',  # Pepper
    46: 'Cabbage',  # Cabbage or lettuce
    47: 'Spinach',  # Spinach/other leafy vegs.
    48: 'Other Vegetables',  # Other vegetables
    60: 'Chicken',  # Chicken
    61: 'Other Poultry',  # Other domestic poultry
    62: 'Other Meat',  # Game birds
    63: 'Beef',  # Beef
    64: 'Mutton',  # Mutton
    65: 'Pork',  # Pork
    66: 'Goat',  # Goat
    67: 'Other Meat',  # Other domestic meats
    68: 'Other Meat',  # Wild game
    69: 'Fish (fresh and frozen)',  # Fish & shellfish
    70: 'Egg',  # Eggs
    71: 'Milk (fresh)',  # Milk
    90: 'Other Alcoholic Beverages',  # Alcoholic beverages
    91: 'Other Beverages',  # Non-alcoholic beverages
}

#: Price survey item -> its food.  The 1991-92 item numbers are inferred from the
#: 1998-99 form (CONTENTS.org, "Community price survey").
PRICE_ITEMS = {
    '1991-92': {21: 'Oil (palm kernel)', 22: 'Oil (palm)', 38: 'Goat', 39: 'Mutton', 61: 'Pito'},
    '1998-99': {22: 'Oil (palm kernel)', 23: 'Oil (palm)', 40: 'Goat', 41: 'Mutton', 67: 'Pito'},
    '2012-13': {13: 'Goat', 14: 'Mutton', 34: 'Oil (palm)', 92: 'Pito'},
    '2016-17': {58: 'Mutton', 59: 'Mutton', 60: 'Mutton', 61: 'Goat', 62: 'Goat',
                145: 'Oil (palm)', 154: 'Oil (palm kernel)', 294: 'Pito'},
}


def _table(where, name):
    t = df_from_orgfile(ROOT / where / '_' / 'categorical_mapping.org', name=name,
                        encoding='ISO-8859-1')
    t.columns = [str(c).strip() for c in t.columns]
    return t


def _names(wave):
    """``{the wave's food name: the country's food name}``."""
    t = _table('.', 'harmonize_food')
    t = t[t[wave].fillna('').astype(str).str.strip() != '']
    return dict(zip(t[wave].str.strip(), t['Preferred Label'].str.strip()))


def _codes(wave, column):
    t = _table(wave, 'harmonize_food')
    t = t[pd.to_numeric(t[column], errors='coerce').notna()]
    codes = pd.to_numeric(t[column]).astype(int)
    assert codes.is_unique, f'{column}: a code has two rows'
    return dict(zip(codes, t['Preferred Label'].str.strip().map(_names(wave))))


def test_every_1991_purchase_code_has_its_food():
    assert _codes('1991-92', 'Code_9b') == BOUGHT


def test_every_1991_own_production_code_has_its_food():
    assert _codes('1991-92', 'Code_8h') == OWN_PRODUCTION


@pytest.mark.parametrize('wave', ['1991-92', '1998-99'])
def test_home_produced_palm_oil_is_not_palm_kernel_oil(wave):
    """Section 8H prints "Palm Oil", 021, and has no line for palm kernel oil."""
    own = _codes(wave, 'Code_8h')
    assert own[21] == 'Oil (palm)'
    assert 'Oil (palm kernel)' not in own.values()


@pytest.mark.parametrize('wave', sorted(PRICE_ITEMS))
def test_a_market_price_has_the_name_of_its_food(wave):
    t = _table(wave, 'harmonize_price_item')
    got = dict(zip(pd.to_numeric(t['Code']).astype(int), t['Preferred Label'].str.strip()))
    want = PRICE_ITEMS[wave]
    assert {code: got[code] for code in want} == want
    names = _names(wave)
    assert {names[food] for food in want.values()} == set(want.values())
