"""EthiopiaRHS food codes are decoded round by round (GH #2340).

1989 and 1994a have code lists of their own, and the later files label only some
codes, so each round has its own column in the country's ``harmonize_food`` table.  A cell may be filled only from that round's
own questionnaire, value labels or round-1 crosswalk (``q36_1bw1``, "code as in
round 1"), or from the survey's list for all rounds (``item1234`` in
``price1234_rev.tab``).  The evidence for every code is in ``EthiopiaRHS/_/CONTENTS.org``.
"""
import pytest
import yaml

from lsms_library.local_tools import df_from_orgfile
from lsms_library.paths import countries_root

ERHS = countries_root() / 'EthiopiaRHS'
WAVES = ('1989', '1994a', '1994b', '1995', '1997')

# Printed with these codes on the lists beside question 6 of BOTH the 1994b
# (PDF pp. 77, 79) and the 1995 (pp. 62, 64) forms.
ON_BOTH_FORMS = {
    '7': 'Millet', '8': 'Oats', '19': 'Banana', '21': 'Gesho (hops)',
    '23': 'Shiferaw (moringa)', '24': 'Dagusa (finger millet)',
    '25': 'Sunflower', '27': 'Sugarcane', '37': 'Mango', '38': 'Hamicho',
    '39': 'Kocho', '42': 'Orange', '43': 'Godere (taro)', '44': 'Adenguare',
    '45': 'Sweet Potato', '46': 'Tomato', '47': 'Vetch', '50': 'Rice',
    '51': 'Sinnar', '52': 'Haricot Beans', '63': 'Shiro',
    '84': 'Karia (chilli)',
}
RESOLVED = {
    '1989': {'7': 'Millet', '31': 'Cow Peas'},
    '1994a': {'126': 'Sunflower', '151': 'Other', '222': 'Noug',
              '245': 'Flour', '251': 'Fish'},
    '1994b': {**ON_BOTH_FORMS, '12': 'Sesame', '22': 'Eucalyptus',
              '28': 'Tobacco', '29': 'Pineapple', '30': 'Avocado',
              '60': 'Pumpkin', '95': 'Other'},
    '1995': {**ON_BOTH_FORMS, '11': 'Groundnut', '20': 'Grass',
             '48': 'Noug', '70': 'Tella', '88': 'Karibo/Keredo',
             '83': 'Spices', '85': 'Berbere',
             '89': 'Turmeric', '90': 'Coffee leaf/Tea',
             '91': 'Cactus fruit (Beles)', '92': 'Flour', '93': 'Injera',
             '94': 'Juice', '96': 'Wine', '98': 'Kiba-Nueg'},
    '1997': {'7': 'Millet', '36': 'Fruit', '47': 'Vetch', '48': 'Noug',
             '70': 'Tella', '71': 'Tella', '49': 'Kale (Gomen)', '91': 'Cactus fruit (Beles)'},
}
# Served as numbers: {(wave, code): served rows}.
UNRESOLVED = {('1994a', '223'): 6}

# Served rows and recorded purchases (birr), measured cold at 179d73893, when
# the codes above were still bare numbers or had another food's name.
SERVED = {'1989': (2068, 10094.3), '1994a': (13049, 50382.8),
          '1994b': (13370, 58820.7), '1995': (12035, 44533.1),
          '1997': (14383, 72023.3)}


@pytest.fixture(scope='module')
def table():
    return df_from_orgfile(str(ERHS / '_' / 'categorical_mapping.org'),
                           name='harmonize_food', to_numeric=False)


def _codes(table, wave):
    cells = table[['Preferred Label', wave]].astype(str)
    cells = cells.apply(lambda c: c.str.strip())
    return cells[cells[wave].str.fullmatch(r'\d+')]


@pytest.mark.parametrize('wave', WAVES)
def test_wave_specific_codes(table, wave):
    cells = _codes(table, wave)
    assert not cells[wave].duplicated().any(), 'one code, two foods'
    served = dict(zip(cells[wave], cells['Preferred Label']))
    assert {c: served.get(c) for c in RESOLVED[wave]} == RESOLVED[wave]


def test_a_code_without_evidence_stays_numeric(table):
    """CONTENTS.org says what was checked for each."""
    for wave, code in UNRESOLVED:
        assert code not in set(_codes(table, wave)[wave]), (wave, code)


def test_a_label_has_one_aggregate(table):
    """A second row for a label must not make labels='Aggregate' ambiguous."""
    n = table.groupby('Preferred Label')['Aggregate'].nunique()
    assert n[n > 1].empty


def test_one_word_for_millet_and_vetch(table):
    """The forms print "Millet (Zengada) 7" and "GUAYA (Vetch) 47".  The food
    table and the community price table must use one word for each."""
    labels = set(table['Preferred Label'].astype(str).str.strip())
    assert not labels & {'Zengada', 'Guava'}
    assert {'Millet', 'Vetch', 'Dagusa (finger millet)'} <= labels
    prices = df_from_orgfile(str(ERHS / '_' / 'categorical_mapping.org'),
                             name='harmonize_community_food',
                             to_numeric=False).astype(str)
    prices = prices.apply(lambda c: c.str.strip())
    word = dict(zip(prices.iloc[:, 0], prices['Preferred Label']))
    assert (word['7'], word['47']) == ('Millet', 'Vetch')


def test_bellemare_file_matches_the_table(table):
    """``bellemare_etal13.yml`` restates one column of the table."""
    text = (ERHS / '_' / 'bellemare_etal13.yml').read_text()
    cells = table[['Preferred Label', 'Bellemare-etal13 Label']].astype(str)
    cells = cells.apply(lambda c: c.str.strip())
    assert yaml.safe_load(text) == dict(cells.itertuples(index=False))


@pytest.fixture(scope='module')
def food():
    import lsms_library as ll
    return ll.Country('EthiopiaRHS').food_acquired()


def test_1995_spices_and_berbere_are_two_foods(table):
    """The 1995 file labels 83 "Berbere"; its form prints 83 SPICES and 85
    BERBERE.  Served under one name, 24 household entries would share a key."""
    codes = _codes(table, '1995').set_index('1995')['Preferred Label']
    assert (codes['83'], codes['85']) == ('Spices', 'Berbere')


@pytest.mark.requires_s3
def test_only_the_unresolved_codes_are_served_as_numbers(food):
    df = food.reset_index()
    num = df[df['j'].astype(str).str.fullmatch(r'\d+(\.\d+)?')]
    assert num.groupby(['t', 'j']).size().to_dict() == UNRESOLVED


@pytest.mark.requires_s3
def test_relabelling_neither_merges_nor_drops_a_row(food):
    """Row counts and recorded purchases as they were with bare codes.  Two
    codes of one round that shared a label would be summed by core, or dropped
    as a double punch when equal, and move these."""
    df = food.reset_index()
    got = df.groupby('t').agg(rows=('j', 'size'), birr=('Expenditure', 'sum'))
    assert {t: (int(r.rows), round(float(r.birr), 1))
            for t, r in got.iterrows()} == SERVED


@pytest.mark.requires_s3
def test_village_prices_served_per_round():
    """One price per village and food; 2009 includes the six rows whose name is
    typed without a code (CONTENTS.org, "Prices that are not served")."""
    import lsms_library as ll
    df = ll.Country('EthiopiaRHS').community_prices().reset_index()
    assert not df.duplicated(['t', 'v', 'j', 'u']).any()
    assert df.groupby('t').size().to_dict() == {
        '1994a': 324, '1994b': 324, '1995': 324, '1997': 709,
        '2004': 610, '2009': 623}
    typed = df[(df['t'] == '2009') & df['j'].isin(['Lettuce', 'Oats'])]
    # two of the seven lettuce prices carry code 28 in the file
    assert typed.groupby('j').size().to_dict() == {'Lettuce': 7, 'Oats': 1}
