"""Mali community prices: a food has the name food_acquired serves."""
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root


@pytest.fixture(scope='module')
def foods():
    return local_tools.df_from_orgfile(
        countries_root() / 'Mali' / '_' / 'categorical_mapping.org',
        name='harmonize_food', to_numeric=False)


@pytest.mark.parametrize('wave,price_label,household_label', [
    ('2014-15', 'Thé en paquet ou sachet', 'Thé en paquet ou en sachet'),
    ('2018-19', 'Oeufs', 'Œufs'),
    ('2018-19', 'Farine de Maïs', 'Farine de maïs'),
])
def test_price_label_and_household_label_share_a_name(foods, wave, price_label, household_label):
    code = foods['Code'].astype(str).str.strip()
    names = {}
    for label in (price_label, household_label):
        row = foods[code == label]
        assert len(row) == 1, label
        assert row[wave].iloc[0].strip() == 'x', label
        names[label] = row['Preferred Label'].iloc[0].strip()
    assert names[price_label] == names[household_label]
    # labels='Code' serves a name's last row: the household label (tea: the later rounds')
    named = code[foods['Preferred Label'].str.strip() == names[household_label]]
    assert named.iloc[-1] == ('Thé' if household_label.startswith('Thé') else household_label)


def test_tea_has_one_name_in_every_wave_and_shares_it_with_nothing_else(foods):
    code = foods['Code'].astype(str).str.strip()
    named = code[foods['Preferred Label'].str.strip() == 'Thé']
    assert set(named) == {'Thé', 'Thé en paquet ou en sachet', 'Thé en paquet ou sachet'}
