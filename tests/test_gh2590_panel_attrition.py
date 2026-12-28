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
