"""Count distinct identifiers in incomplete panels without using a cache."""

import pandas as pd
import pytest

import lsms_library as ll


@pytest.mark.parametrize('indexed', [True, False])
def test_partial_table_in_caller_order(indexed):
    rows = pd.DataFrame({
        't': ['R2', 'R2', 'R2', 'R10', 'R10', None, 'R5'],
        'i': pd.array([1, 1, 2, 1, 3, 2, None], dtype='Int64'),
    })
    if indexed:
        rows = rows.set_index(['t', 'i'])
    original = rows.copy()
    requested = ['R2', 'R3', 'R10', 'R5']
    matrix, matches = ll.tools.panel_attrition(
        rows, iter(requested + ['R2']), return_ids=True,
    )
    expected = pd.DataFrame(
        [[2, 0, 1, 0], [None, 0, 0, 0], [None, None, 2, 0],
         [None, None, None, 0]],
        index=requested, columns=requested, dtype='Int64',
    )
    pd.testing.assert_frame_equal(matrix, expected)
    assert matches == {
        ('R2', 'R2'): {1, 2}, ('R2', 'R3'): set(), ('R2', 'R10'): {1},
        ('R2', 'R5'): set(), ('R3', 'R3'): set(), ('R3', 'R10'): set(),
        ('R3', 'R5'): set(), ('R10', 'R10'): {1, 3},
        ('R10', 'R5'): set(), ('R5', 'R5'): set(),
    }
    observed = ['R2', 'R10', 'R5']
    pd.testing.assert_frame_equal(
        ll.tools.panel_attrition(rows), expected.loc[observed, observed],
    )
    pd.testing.assert_frame_equal(rows, original)


def test_empty_table_and_selection():
    rows = pd.DataFrame(columns=['t', 'i'])
    assert ll.tools.panel_attrition(rows).shape == (0, 0)
    matrix, ids = ll.tools.panel_attrition(rows, ['R2'], return_ids=True)
    assert matrix.at['R2', 'R2'] == 0
    assert ids == {('R2', 'R2'): set()}
    assert ll.tools.panel_attrition(
        pd.DataFrame({'t': ['R2'], 'i': [1]}), []
    ).shape == (0, 0)


@pytest.mark.parametrize('split', [False, True])
def test_numeric_keys_and_explicit_subset(split):
    rows = pd.DataFrame({
        't': pd.Categorical([2, 2, 3, 4, 4], categories=[3, 4, 2, 1]),
        'v': pd.array([123, None, 99, 123, 124], dtype='Int64'),
    }).set_index('t')
    kw = dict(index='v', split_households_new_sample=split)
    assert list(ll.tools.panel_attrition(rows, **kw)) == [2, 3, 4]
    matrix, matches = ll.tools.panel_attrition(rows, [4, 2], return_ids=True, **kw)
    assert list(matrix) == [4, 2]
    assert matches == {(4, 4): {123, 124}, (4, 2): {123}, (2, 2): {123}}


def test_lineage_keeps_each_later_id_once_and_only_when_requested():
    rows = pd.DataFrame({
        't': ['b'] * 3 + ['a'] * 7,
        'i': ['H', 'H_1', 42, 'H', 'H_1', 'H_1_1', 'H_2_3', 'HH_1', 'X', 42],
    })
    assert ll.tools.panel_attrition(rows).at['b', 'a'] == 3
    matrix, matches = ll.tools.panel_attrition(rows, None, 'i', True, False)
    assert matches['b', 'a'] == {'H', 'H_1', 'H_1_1', 'H_2_3', 42}
    assert matrix.at['b', 'a'] == 5
    assert matrix.at['a', 'a'] == 7


def test_no_cross_country_matches_and_no_ambiguous_keys():
    rows = pd.DataFrame({'country': ['A', 'B'], 't': ['r1', 'r2'], 'i': [8, 8]})
    with pytest.raises(ValueError, match='countries'):
        ll.tools.panel_attrition(rows)
    ambiguous = rows.drop(columns='country').set_index('i', drop=False)
    with pytest.raises(ValueError, match='both'):
        ll.tools.panel_attrition(ambiguous)
    with pytest.raises(KeyError, match='i'):
        ll.tools.panel_attrition(pd.DataFrame({'t': ['r1']}))
    both = rows.set_index(pd.Index(['A', 'A'], name='country'))
    with pytest.raises(ValueError, match='country'):
        ll.tools.panel_attrition(both)
    with pytest.raises(ValueError, match='Ambiguous'):
        ll.tools.panel_attrition(rows[['t', 'i', 'i']])


def test_exact_integer_ids_and_rounds_in_an_index_with_missing_entries():
    a = 2**53
    axis = pd.MultiIndex(levels=[[a, a + 1], [a, a + 1]],
                         codes=[[0, 0, 1, -1, 1], [0, 1, 1, 0, -1]], names=['t', 'i'])
    matrix, ids = ll.tools.panel_attrition(pd.DataFrame(index=axis), return_ids=True)
    assert list(matrix) == [a, a + 1]
    assert matrix.at[a, a] == 2
    assert matrix.at[a, a + 1] == matrix.at[a + 1, a + 1] == 1
    assert ids[a, a + 1] == {a + 1}


def test_one_round_string_is_a_single_label():
    rows = pd.DataFrame({'t': ['R10', 'R2'], 'i': [5, 8]})
    result = ll.tools.panel_attrition(rows, 'R10')
    assert list(result) == ['R10']
    assert result.at['R10', 'R10'] == 1


@pytest.fixture
def survey():
    return ll.Country('Uganda', preload_panel_ids=False, verbose=False)


def test_country_uses_registered_reader_and_one_wave_selection(survey, monkeypatch):
    first, missing, last = survey.waves[:3]
    calls = []

    def reader(*, waves):
        calls.append(list(waves))
        return pd.DataFrame({'t': [first, last, last], 'i': ['A', 'A', 'A_1']})

    # This reader can be derived from the roster.
    monkeypatch.setitem(survey.__dict__, 'household_characteristics', reader)
    method = survey.panel_attrition
    result, matches = method(iter([last, missing, first, last]), 'i', True,
                             feature='household_characteristics')
    assert list(result) == [last, missing, first]
    assert matches[last, first] == {'A'}
    assert result.at[missing, missing] == 0 and not matches[missing, first]
    assert pd.isna(result.at[first, missing])
    single = method(last, feature='household_characteristics')
    assert list(single) == [last] and single.at[last, last] == 2
    assert method([], feature='household_characteristics').shape == (0, 0)
    assert calls == [[last, missing, first], [last]]


@pytest.mark.parametrize('name, table, missing, present', [
    ('Mali', 'plot_features', '2017-18', '2018-19'),
    ('Burkina_Faso', 'plot_features', '2014', '2018-19'),
    ('Malawi', 'plot_features', '2004-05', '2010-11'),
    ('Mali', 'food_expenditures', '2017-18', '2018-19'),
])
def test_country_checks_unbuildable_or_unkeyed_slices(
        name, table, missing, present, monkeypatch):
    country = ll.Country(name, preload_panel_ids=False, verbose=False)
    calls = []

    def reader(*, waves):
        calls.append(list(waves))
        if waves == [missing]:
            assert table == 'food_expenditures'
            return pd.DataFrame()
        return pd.DataFrame({'t': [present], 'i': ['X']})

    monkeypatch.setitem(country.__dict__, table, reader)
    counts, matches = country.panel_attrition(missing, feature=table, return_ids=True)
    assert list(counts) == [missing] and counts.at[missing, missing] == 0
    assert matches == {(missing, missing): set()}
    expected = [[missing]] if table == 'food_expenditures' else []
    assert calls == [*expected, country.waves]
    assert country.panel_attrition(present, feature=table).at[present, present] == 1
    assert calls[-1] == [present]


def test_country_verifies_absence_and_propagates_failures(monkeypatch):
    country = ll.Country('Mali', preload_panel_ids=False, verbose=False)
    first = '2017-18'

    def reader(*, waves):
        if waves == [first]:
            return pd.DataFrame()
        return pd.DataFrame({'t': [first], 'i': ['unexpected']})

    monkeypatch.setitem(country.__dict__, 'food_expenditures', reader)
    assert country.panel_attrition(first, feature='food_expenditures').at[first, first] == 1

    def broken(*, waves):
        raise RuntimeError("source unavailable")

    monkeypatch.setitem(country.__dict__, 'food_expenditures', broken)
    with pytest.raises(RuntimeError, match="source unavailable"):
        country.panel_attrition(first, feature='food_expenditures')


def test_country_keeps_roster_default_and_old_positional_arguments(survey, monkeypatch):
    first, second = survey.waves[:2]
    rows = pd.DataFrame({'t': [first, first, second], 'i': ['A', 'A', 'A_1']})
    monkeypatch.setitem(survey.__dict__, 'household_roster', lambda *, waves: rows)
    default = survey.panel_attrition()
    assert list(default) == survey.waves
    assert default.at[first, second] == 0 and default.at[first, first] == 1
    matrix, ids = survey.panel_attrition([first, second], 'i', True, False)
    assert matrix.at[first, second] == 1 and ids[first, second] == {'A_1'}


@pytest.mark.parametrize('indexed', [False, True])
def test_country_accepts_a_filtered_frame_without_reading_a_table(survey, monkeypatch, indexed):
    def forbidden(**kwargs):
        pytest.fail('a supplied frame must not reload the roster')

    monkeypatch.setitem(survey.__dict__, 'household_roster', forbidden)
    wave = survey.waves[-1]
    data = pd.DataFrame({'country': ['Uganda'] * 4, 't': [wave] * 4,
                         'v': pd.array([7, 7, None, 9], dtype='Int64')})
    if indexed:
        data = data.set_index(['country', 't', 'v'])
    saved = data.copy()
    result, ids = survey.panel_attrition(feature=data, index='v', return_ids=True)
    assert list(result) == survey.waves and ids[wave, wave] == {7, 9}
    assert result.at[wave, wave] == 2
    assert result.at[survey.waves[0], wave] == 0
    pd.testing.assert_frame_equal(data, saved)


def test_country_rejects_unregistered_calls_and_invalid_wave_before_read(survey, monkeypatch):
    def forbidden(**kwargs):
        pytest.fail('bad request dispatched')

    for method in ['clear_cache', 'household_roster', 'panel_ids']:
        monkeypatch.setitem(survey.__dict__, method, forbidden)
    for name in ['unknown_table', 'clear_cache', 'panel_attrition', 'panel_ids']:
        with pytest.raises(ValueError, match='registered table'):
            survey.panel_attrition(feature=name)
    with pytest.raises(TypeError, match='DataFrame'):
        survey.panel_attrition(feature=forbidden)
    with pytest.raises(KeyError, match='not a valid wave'):
        survey.panel_attrition(['invalid'])


@pytest.mark.parametrize('labels', [['Malawi'], ['Uganda', 'Malawi'], [None]])
def test_country_rejects_mislabelled_or_pooled_frames(survey, labels):
    rows = pd.DataFrame({'country': labels, 'i': 4, 't': survey.waves[0]})
    with pytest.raises(ValueError, match='countr'):
        survey.panel_attrition(feature=rows)


def test_country_requires_one_unambiguous_country_key_if_present(survey):
    rows = pd.DataFrame({'country': ['Uganda'], 'i': [4], 't': [survey.waves[0]]})
    for frame in (rows[['country', 'i', 't', 'country']],
                  rows.set_index('country', drop=False),
                  rows.set_index(['country', 'country'])):
        with pytest.raises(ValueError, match="Ambiguous 'country'"):
            survey.panel_attrition(feature=frame)
