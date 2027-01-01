"""EthiopiaRHS 1994b and 1995: food households that demo123.dta lacks (GH #1883).

``sample`` gives each one row, with the village recorded on its food rows and
blank weights, so the food tables and ``crop_production`` have a District.  Five
households that food3.dta has under a wrong number are served under the right one.
"""
import importlib.util

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.paths import countries_root

COUNTRY = 'EthiopiaRHS'
IN_BOTH = {'10_103', '14_132', '14_134'}
#: Number in food3.dta: number of the same rows in the round's raw food module.
RENUMBERED = {'8_62': '8_61', '10_23': '10_24', '10_38': '10_40',
              '10_86': '10_64', '10_527': '10_528'}
KEY = 'EthiopiaRHS::food_acquired::household-number-of-raw-module'
ADDED = {
    '1994b': IN_BOTH,
    '1995': IN_BOTH | {
        '6_50', '6_52', '6_53', '6_326', '6_327', '10_104',
        '14_135', '14_136', '14_137'},
}
#: Rows with a weight: what `sample` served before GH #1883.
WEIGHTED = {'1989': 338, '1994a': 1480, '1994b': 1480, '1995': 1480,
            '1997': 1475, '1999': 1475, '2004': 1368, '2009': 1357}
#: (rows, households) that had no village before GH #1883.
FILLED = {
    'food_acquired': {'1994b': (28, 3), '1995': (106, 12)},
    'food_expenditures': {'1994b': (19, 3), '1995': (81, 12)},
    'food_quantities': {'1994b': (28, 3), '1995': (105, 12)},
    'food_prices': {'1994b': (19, 3), '1995': (80, 12)},
    'crop_production': {'1994b': (4, 2), '1995': (15, 8)},
}


@pytest.fixture(scope='module')
def erhs():
    spec = importlib.util.spec_from_file_location(
        'erhs_1883', countries_root() / COUNTRY / '_' / 'ethiopiarhs.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope='module')
def y95():
    spec = importlib.util.spec_from_file_location(
        'erhs_1883_1995', countries_root() / COUNTRY / '1995' / '_' / 'mapping.py')
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _food3(y95):
    """(i, item) of the ten households as food3.dta has them, and one other."""
    rows = [(n, c) for old, (new, items, own) in y95.RENUMBERED.items()
            for n, codes in ((old, items), (new, own)) for c in codes]
    df = pd.DataFrame(rows + [('6_50', 4), ('6_50', np.nan)], columns=['i', 'food_item'])
    return df.assign(t='1995', food_item=df['food_item'].astype(float))


def _demo(ids):
    return pd.DataFrame({'i': ids, 't': '1995',
                         'v': [float(i.split('_')[0]) for i in ids]})


def test_the_reviewed_list(y95):
    assert {k: v[0] for k, v in y95.RENUMBERED.items()} == RENUMBERED
    assert y95.HouseholdNumberError.__bases__ == (Exception,)


def test_food_rows_get_the_right_number_and_say_so(y95):
    df = _food3(y95).assign(j=lambda x: x['food_item'].map('item {}'.format),
                            q_purch=2.0, u_purch='kg', e_purch=3.0, q_prod=np.nan,
                            u_prod=np.nan, q_inkind=np.nan, u_inkind=np.nan)
    out = y95.food_acquired(df.set_index(['t', 'i', 'j'])).reset_index()
    assert len(out) == len(df)
    assert not set(out['i']) & set(RENUMBERED)
    moved = out[out['Derivation'].notna()]
    assert (moved['Derivation'] == KEY).all() and len(moved) == 44
    assert set(moved['i']) == set(RENUMBERED.values())
    # 10_24 keeps the one row that the file has under its own number.
    own = out[(out['i'] == '10_24') & out['Derivation'].isna()]
    assert own['j'].tolist() == ['item 31.0'] and (out['i'] == '10_24').sum() == 12


def test_sample_adds_none_of_the_five(y95):
    demo = _demo([*RENUMBERED.values(), '6_49'])
    food = _food3(y95).assign(food_row=True, v=lambda x: x['i'].str.split('_').str[0]
                              .astype(float))
    out = y95.sample(pd.concat([demo, food]).set_index(['t', 'i']))
    assert sorted(out.index) == sorted([*RENUMBERED.values(), '6_49', '6_50'])
    assert out['weight'].isna().sum() == 1 and np.isnan(out.loc['6_50', 'weight'])


@pytest.mark.parametrize('change', [
    lambda f: f[f['i'] != '8_62'],                            # number corrected or gone
    lambda f: f[~((f['i'] == '10_86') & (f['food_item'] == 9))],
    lambda f: pd.concat([f, f[f['i'] == '10_38'].iloc[:1]]),  # a row more
    lambda f: pd.concat([f, f[f['i'] == '8_62'].assign(i='8_61')]),
    lambda f: f[~((f['i'] == '10_24') & (f['food_item'] == 31))],
])
def test_a_file_that_no_longer_matches_the_list_stops(y95, change):
    food = change(_food3(y95))
    with pytest.raises(y95.HouseholdNumberError, match='reviewed list'):
        y95.derive_household_number(food['i'], food['food_item'])


@pytest.mark.parametrize('ids', [
    [*RENUMBERED.values(), '8_62'],
    [n for n in RENUMBERED.values() if n != '10_40'],
])
def test_a_roster_that_contradicts_the_list_stops(y95, ids):
    food = _food3(y95).assign(food_row=True, v=1.0)
    with pytest.raises(y95.HouseholdNumberError, match='demo123'):
        y95.sample(pd.concat([_demo(ids), food]).set_index(['t', 'i']))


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
    df = getattr(country, table)(market='District').reset_index()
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


@pytest.fixture(scope='module')
def food(country):
    return country.food_acquired().reset_index()


@pytest.mark.requires_s3
def test_the_five_are_served_once_under_the_right_number(country, food, sample):
    w = food[food['t'] == '1995']
    keyed = food[food['Derivation'].notna()]
    assert (keyed['Derivation'] == KEY).all() and set(keyed['t']) == {'1995'}
    assert keyed.groupby('i').size().to_dict() == {
        '8_61': 5, '10_24': 11, '10_40': 4, '10_64': 20, '10_528': 4}
    assert (w['i'] == '10_24').sum() == 12
    for frame in (w, sample[sample['t'] == '1995'],
                  country.crop_production().reset_index().query("t == '1995'")):
        assert not set(frame['i']) & set(RENUMBERED)
    five = sample[(sample['t'] == '1995') & sample['i'].isin(RENUMBERED.values())]
    assert len(five) == 5 and (five['weight'] == 1).all()


@pytest.mark.requires_s3
def test_inputs_return_the_recorded_number_and_join(country, food):
    raw = country.derivation_inputs(KEY)
    recorded = raw['q1c'].astype(int).astype(str) + '_' + raw['q2'].astype(int).astype(str)
    assert dict(zip(recorded, raw.index.get_level_values('i'))) == RENUMBERED
    assert len(raw) == 44
    keyed = food[food['Derivation'].notna()].set_index(['t', 'i', 'j'])
    assert set(keyed.index) == set(raw.index)


@pytest.mark.requires_s3
def test_the_raw_module_has_the_five_under_the_right_number():
    from lsms_library.local_tools import get_dataframe
    cols = ['q36_1b', 'q36_2a', 'q36_2c', 'q36_3a', 'q36_3b', 'q36_4a', 'q36_4b']
    held = get_dataframe(f'{COUNTRY}/1995/Data/food3.dta', convert_categoricals=False)
    raw = get_dataframe(f'{COUNTRY}/_dataverse_archive/r3p3s6a3.tab',
                        convert_categoricals=False)

    def rows(df, number):
        v, h = map(int, number.split('_'))
        df = df[(df['q1c'] == v) & (df['q2'] == h)][cols].astype(float).round(2)
        return df.sort_values('q36_1b').set_index('q36_1b')

    for old, new in RENUMBERED.items():
        a, b = rows(held, old), rows(raw, new)
        assert len(a) and rows(raw, old).empty
        pd.testing.assert_frame_equal(a, b.loc[a.index])
        assert set(b.index) - set(a.index) == ({31} if new == '10_24' else set())
