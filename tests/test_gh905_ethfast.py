"""GH #905 — only singleton section 5 seed quantities may skip Series.sum."""
import importlib.util
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root


@pytest.fixture
def eth(monkeypatch):
    path = countries_root() / 'Ethiopia' / '_' / 'ethiopia.py'
    spec = importlib.util.spec_from_file_location('_eth905', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, '_eth_crop_label_map_for_wave', lambda t: {1: 'A', 2: 'B', 3: 'A'})
    return module


def _capture(call):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        result = call()
    return result, [(w.category, str(w.message)) for w in seen]


def _exact(expected, actual):
    pd.testing.assert_frame_equal(expected, actual, check_exact=True, check_index_type=True,
                                  check_column_type=True)
    assert expected.attrs == actual.attrs
    if isinstance(expected.index, pd.MultiIndex):
        for old, new in zip(expected.index.levels, actual.index.levels):
            pd.testing.assert_index_equal(old, new, exact=True)
        for old, new in zip(expected.index.codes, actual.index.codes):
            np.testing.assert_array_equal(old, new, strict=True)
    for col in expected:
        a, b = expected[col], actual[col]
        np.testing.assert_array_equal(a.isna(), b.isna())
        if pd.api.types.is_float_dtype(a):
            # Nullable-float equality alone can miss small changes (#1206).
            # Compare even subnormals and the sign of zero bit for bit.
            left = a[a.notna()].to_numpy(dtype='float64')
            right = b[b.notna()].to_numpy(dtype='float64')
            np.testing.assert_array_equal(left.view('uint64'), right.view('uint64'))


TINY = np.finfo(float).smallest_subnormal
MAX = np.finfo(float).max


@pytest.mark.parametrize('values', [
    [], [None], [None, None], [0.0], [-0.0], [None, -0.0, None],
    [TINY], [-TINY], [1, None, TINY, -1], [1e16, 1, 1, -1e16],
    [1e16, 1, 1, -1e16, TINY], [1., 2.**-53, 2.**-53, -1.],
    [MAX], [MAX, MAX, -MAX], [-MAX, -MAX], [np.inf], [-np.inf],
    [np.inf, -np.inf], [None, np.inf, None], [1., None, 2., None, 3.],
    [1e16, *([1.] * 127), None, -1e16],
])
def test_scalar_oracle_with_interleaved_keys_and_index_gaps(eth, values):
    # A repeated key need not be contiguous, or first in aggregation order.
    rows = [('z', 1, None), ('a', 2, -0.), ('a', 1, 0.25)]
    for value in values:
        rows.extend([('b', 1, value), ('a', 1, None)])
    lines = pd.DataFrame(rows, columns=['holder', 'code', 'kg'])
    lines['kg'] = lines['kg'].astype('Float64')
    lines.index = 2 * lines.index + 1
    saved = lines.copy(deep=True)
    grouped = lines.groupby(['holder', 'code'], as_index=False)
    expected, old_warnings = _capture(lambda: grouped.agg(kg=('kg', lambda x: x.sum(min_count=1))))
    actual = grouped.size().drop(columns='size')
    actual['kg'], new_warnings = _capture(
        lambda: eth._seed_purchase_quantities(lines.kg, grouped.ngroup()))
    _exact(expected, actual)
    _exact(saved, lines)
    assert old_warnings == new_warnings


def test_masked_missing_and_signalling_nan_are_different_operands(eth):
    data = np.array([0x7ff0000000000001, 0, 0x7ff8000000000000], dtype='uint64').view(float)
    qty = pd.Series(pd.arrays.FloatingArray(data, np.array([False, True, False])))
    group = pd.Series([1, 0, 2])
    expected, old = _capture(lambda: qty.groupby(group).agg(lambda x: x.sum(min_count=1)))
    actual, new = _capture(lambda: eth._seed_purchase_quantities(qty, group))
    _exact(expected.to_frame(), actual.reindex(expected.index).to_frame())
    assert new == old
    assert any(category is RuntimeWarning and 'invalid' in msg for category, msg in old)


@pytest.mark.parametrize('groups', [[], [0], [1, 0, 2], [1, 0, 0, 1]])
def test_empty_and_uniform_partitions(eth, groups):
    group = pd.Series(groups, dtype='int64')
    qty = pd.Series([None, -0., 0., None][:len(group)], dtype='Float64')
    expected = qty.groupby(group).agg(lambda x: x.sum(min_count=1))
    got = eth._seed_purchase_quantities(qty, group)
    _exact(expected.to_frame(), got.reindex(expected.index).to_frame())
    assert len(got) == len(expected)


def test_repeated_groups_keep_every_operand_and_only_they_call_series_sum(eth, monkeypatch):
    calls = []
    original = pd.Series.sum

    def record(self, *args, **kwargs):
        calls.append(self.index.tolist())
        return original(self, *args, **kwargs)

    qty = pd.Series([1e16, -0., 1, None, 1, None, None, -1e16], dtype='Float64')
    group = pd.Series([2, 1, 2, 0, 2, 3, 0, 2])
    with monkeypatch.context() as patch:
        patch.setattr(pd.Series, 'sum', record)
        result = eth._seed_purchase_quantities(qty, group)
    assert calls == [[3, 6], [0, 2, 4, 7]]
    assert result[2] == 0.0
    assert result.loc[[0, 3]].isna().all()


def test_quantity_still_warns_before_the_payment(eth):
    planting = pd.DataFrame({'hh': ['H'], 'holder': 'a', 'parcel': 1, 'field': 1, 'crop': 1})
    seeds = pd.DataFrame({'hh': 'H', 'holder': 'a', 'crop': 1, 'gate': 1,
                          'kg': [MAX, MAX], 'paid': [np.inf, -np.inf]})
    cm = dict(hhid='hh', holder_id='holder', parcel_id='parcel', field_id='field',
              seed_src='planting', seed_crop_code='crop', p_holder_id='holder',
              p_crop_code='crop', p_purch_flag='gate', p_purch_qty='kg', p_purch_value='paid')
    _, expected = _capture(lambda: [seeds[k].astype('Float64').sum(min_count=1)
                                    for k in ['kg', 'paid']])
    got, seen = _capture(lambda: eth.plot_inputs_for_wave('2018-19', None, planting, seeds, cm))
    assert seen == expected and len(seen) == 2
    assert got.Quantity_purchased.tolist() == [np.inf]
    assert got.Value_purchased.isna().all()


@pytest.mark.parametrize('kg_grams', [False, True])
def test_native_attachment_keeps_the_quantity_beside_its_payment(eth, kg_grams):
    # Holder c has two plots. Codes 1 and 3 share a label on a's one plot.
    # Only the retained crop gets its purchase there. d has no plot.
    planting = pd.DataFrame({'hh': 'H', 'holder': ['c', 'a', 'b', 'c', 'a', 'a'],
                             'parcel': 1, 'field': [1, 1, 1, 2, 1, 1],
                             'crop': [1, 1, 2, 1, 3, 2], 'used': 4.})
    seeds = pd.DataFrame({'hh': 'H', 'holder': ['b', 'a', 'c', 'a', 'd', 'a', 'a', 'a', 'a', 'a'],
                          'crop': [2, 1, 1, 2, 1, 1, 3, 1, 1, None],
                          'gate': [1, 1, 1, 2, 1, 1, 1, 1, 1, None],
                          'kg': [None, 1e16, 3., 8., 5., 1., 9., 1., -1e16, None],
                          'paid': [9., 1., 2., 3., 4., None, 5., 6., 7., None]})
    seeds['grams'] = pd.array([None] * len(seeds), dtype='Float64')
    if kg_grams:
        seeds.loc[3, 'grams'] = 250.
    quantities = dict(p_purch_a='kg', p_purch_b='grams') if kg_grams else dict(p_purch_qty='kg')
    cm = dict(hhid='hh', holder_id='holder', parcel_id='parcel', field_id='field',
              seed_src='planting', seed_crop_code='crop', seed_qty='used',
              p_holder_id='holder', p_crop_code='crop', p_purch_flag='gate',
              p_purch_value='paid', **quantities)
    before = seeds.copy(deep=True)
    wave = '2013-14' if kg_grams else '2018-19'
    got = eth.plot_inputs_for_wave(wave, None, planting, seeds, cm)
    _exact(before, seeds)
    assert got.index.names == ['t', 'i', 'plot_id', 'input', 'j']
    assert list(got) == ['Quantity', 'u', 'Purchased', 'Quantity_purchased',
                         'Value_purchased', 'Improved', 'Applied', 'Derivation',
                         'Carrier_role']
    assert got.index.is_unique and got.index.is_monotonic_increasing
    out = got.droplevel(['t', 'i', 'input'])
    assert len(out) == 6
    assert out.loc[('Farm-level', 'A'), 'Carrier_role'] == 'reported_s5_purchase'
    assert out.drop(index=('Farm-level', 'A'))['Carrier_role'].isna().all()
    cols = ['Purchased', 'Quantity_purchased', 'Value_purchased']
    assert out.loc[('a_1_1', 'A'), cols].tolist() == [True, 0., 14.]
    assert out.loc[('a_1_1', 'B'), cols].tolist() == [False, 8.25 if kg_grams else 8., 3.]
    assert out.loc[('Farm-level', 'A'), cols].tolist() == [True, 17., 11.]
    assert out.loc[['c_1_1', 'c_1_2'], cols].isna().all(axis=None)
    assert pd.isna(out.loc[('b_1_1', 'B'), 'Quantity_purchased'])
    assert out.loc[('b_1_1', 'B'), 'Purchased']
    assert out.loc[('b_1_1', 'B'), 'Value_purchased'] == 9.
