"""EthiopiaRHS 1994b and 1995: food households that demo123.dta lacks (GH #1883).

``sample`` gives each one row, with the village recorded on its food rows and
blank weights, so the food tables and ``crop_production`` have a Woreda.
"""
import importlib.util

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.paths import countries_root

COUNTRY = 'EthiopiaRHS'
IN_BOTH = {'10_103', '14_132', '14_134'}
#: Wrong numbers in food3.dta: the raw module has their rows under others.
FOOD_FILE_ONLY = {'8_62', '10_23', '10_38', '10_86', '10_527'}
ADDED = {
    '1994b': IN_BOTH,
    '1995': IN_BOTH | FOOD_FILE_ONLY | {
        '6_50', '6_52', '6_53', '6_326', '6_327', '10_104',
        '14_135', '14_136', '14_137'},
}
#: Rows with a weight: what `sample` served before GH #1883.
WEIGHTED = {'1989': 338, '1994a': 1480, '1994b': 1480, '1995': 1480,
            '1997': 1475, '1999': 1475, '2004': 1368, '2009': 1357}
#: (rows, households) that had no village before GH #1883.
FILLED = {
    'food_acquired': {'1994b': (28, 3), '1995': (150, 17)},
    'food_expenditures': {'1994b': (19, 3), '1995': (111, 17)},
    'food_quantities': {'1994b': (28, 3), '1995': (149, 17)},
    'food_prices': {'1994b': (19, 3), '1995': (110, 17)},
    'crop_production': {'1994b': (4, 2), '1995': (15, 8)},
}


@pytest.fixture(scope='module')
def erhs():
    spec = importlib.util.spec_from_file_location(
        'erhs_1883', countries_root() / COUNTRY / '_' / 'ethiopiarhs.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _extract(food):
    """What the framework hands the hook: demo123 rows, then food rows."""
    demo = pd.DataFrame({'i': ['1_1', '1_1', '2_5', pd.NA],
                         'v': [1.0, 1.0, 2.0, 2.0]})
    food = pd.DataFrame(food, columns=['i', 'v']).assign(food_row=True)
    out = pd.concat([demo, food], ignore_index=True)
    return out.assign(t='1995').set_index(['t', 'i'])


def test_a_food_only_household_gets_its_recorded_village_and_no_weight(erhs):
    with pytest.warns(UserWarning, match='1 of 4 food row'):
        out = erhs.sample(_extract([('1_1', 1.0), ('2_7', 2.0), ('2_7', 2.0),
                                    (pd.NA, 2.0)]))
    assert list(out.index) == ['1_1', '2_5', '2_7']
    assert list(out['v']) == ['1', '2', '2'] == list(out['strata'])
    assert (out['Rural'] == 'Rural').all()
    for c in ('weight', 'panel_weight'):
        assert out[c].iloc[:2].tolist() == [1.0, 1.0]
        assert np.isnan(out[c].iloc[2])


@pytest.mark.parametrize('food, message', [
    ([('1_1', 1.0), ('2_7', np.nan)], 'have no q1c'),
    ([(pd.NA, np.nan)], 'have no q1c'),
    ([('2_7', 2.0), ('2_7', 3.0)], 'more than one q1c'),
    ([('2_7', 3.0)], 'disagrees with the household key'),
    # A household that demo123 does hold is checked too.
    ([('1_1', 2.0)], 'disagrees with the household key'),
])
def test_an_unreadable_village_raises(erhs, food, message):
    with pytest.raises(erhs.FoodVillageError, match=message):
        erhs.sample(_extract(food))


def test_a_food_file_that_gives_no_rows_raises(erhs):
    # A renamed q1c arrives as blanks: the framework allows a missing column
    # when `sample` lists two files, so `food_row` is blank as well.
    df = _extract([('2_7', 2.0)])
    df['food_row'] = np.nan
    with pytest.raises(erhs.FoodVillageError, match='no rows'):
        erhs.sample(df)


def test_the_error_is_not_read_as_a_failed_build(erhs):
    assert erhs.FoodVillageError.__bases__ == (Exception,)


@pytest.fixture(scope='module')
def country():
    return ll.Country(COUNTRY)


@pytest.fixture(scope='module')
def sample(country):
    return country.sample().reset_index()


@pytest.mark.requires_s3
def test_sample_adds_the_food_only_households_without_a_weight(sample):
    assert sample.groupby('t').size().to_dict() == {
        t: n + len(ADDED.get(t, ())) for t, n in WEIGHTED.items()}
    assert not sample.duplicated(['i', 't']).any()
    blank = sample[sample['weight'].isna()]
    assert blank.groupby('t')['i'].agg(set).to_dict() == ADDED
    assert blank['panel_weight'].isna().all()
    assert (blank['v'] == blank['strata']).all() and blank['v'].notna().all()


@pytest.mark.requires_s3
def test_every_other_row_keeps_its_weight(sample):
    old = sample[sample['weight'].notna()]
    assert old.groupby('t').size().to_dict() == WEIGHTED
    assert (old['weight'] == 1).all() and (old['panel_weight'] == 1).all()


@pytest.mark.requires_s3
def test_the_village_is_the_one_on_the_food_rows(sample):
    from lsms_library.local_tools import format_id, get_dataframe
    for t, name in (('1994b', 'food2.dta'), ('1995', 'food3.dta')):
        raw = get_dataframe(f'{COUNTRY}/{t}/Data/{name}', convert_categoricals=False)
        raw = raw[raw['q2'].notna()]
        key = raw['q1c'].map(format_id) + '_' + raw['q2'].map(format_id)
        village = raw['q1c'].map(format_id).groupby(key).agg(set)
        served = sample[(sample['t'] == t) & sample['weight'].isna()]
        assert {i: {v} for i, v in zip(served['i'], served['v'])} == {
            i: village[i] for i in ADDED[t]}


@pytest.mark.requires_s3
@pytest.mark.parametrize('table', sorted(FILLED))
def test_no_blank_woreda_in_1994b_and_1995(country, table):
    df = getattr(country, table)(market='Woreda').reset_index()
    waves = df[df['t'].isin(['1994a', '1994b', '1995', '1997'])]
    assert waves['m'].notna().all()
    for t, expected in FILLED[table].items():
        g = df[(df['t'] == t) & df['i'].isin(ADDED[t])]
        assert (len(g), g['i'].nunique()) == expected


@pytest.mark.requires_s3
def test_no_roster_member_is_made(country):
    roster = country.household_roster().reset_index()
    for t, added in ADDED.items():
        assert not set(roster.loc[roster['t'] == t, 'i']) & added
