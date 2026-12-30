"""GhanaSPS #905. Compare the actual wave scripts and harvest reducer to their scalar sums."""
import importlib.util
import runpy
import sys
import warnings
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root


ROOT = countries_root() / 'GhanaSPS'
FOOD = ['t', 'i', 'j', 'u', 's']
CROP = ['t', 'i', 'plot_id', 'j', 'u', 'season']
MEASURES = ['Quantity', 'Quantity_sold', 'Value_sold']


@pytest.fixture(scope='module')
def gs():
    path = ROOT / '_' / 'ghanasps.py'
    spec = importlib.util.spec_from_file_location('gs905', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _same(old, new):
    pd.testing.assert_frame_equal(old, new, check_exact=True, check_index_type=True,
                                  check_column_type=True, check_like=False)
    assert old.attrs == new.attrs
    assert old.index.identical(new.index) and old.columns.identical(new.columns)
    if isinstance(old.index, pd.MultiIndex):
        for a, b in zip(old.index.levels, new.index.levels):
            assert a.identical(b)
        for a, b in zip(old.index.codes, new.index.codes):
            np.testing.assert_array_equal(a, b)
    pd.testing.assert_frame_equal(old.isna(), new.isna())
    for c in old.select_dtypes(include='floating'):
        # Exact finite bits (including the sign of zero) are stronger than 4 ULP.
        keep = old[c].notna()
        a, b = old.loc[keep, c].to_numpy(), new.loc[keep, c].to_numpy()
        assert a.tobytes() == b.tobytes()


def _run(func, *args):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        result = func(*args)
    return result, [(w.category, str(w.message)) for w in seen]


def _old_food(flat):
    return (flat.groupby(FOOD, dropna=False)
            .agg(Quantity=('Quantity', lambda s: s.sum(min_count=1)),
                 Expenditure=('Expenditure', lambda s: s.sum(min_count=1)))
            .sort_index())


def _old_harvest(gs, flat, levels=CROP):
    dup = flat.duplicated(levels, keep=False)
    count = len(flat.loc[dup, levels].drop_duplicates())
    if not count:
        return flat, 0
    agg = {c: (c, lambda s: s.sum(min_count=1)) for c in MEASURES if c in flat}
    if 'harvest_month' in flat:
        agg['harvest_month'] = ('harvest_month', lambda s: gs.month_string(s.tolist()))
    return flat.groupby(levels, dropna=False, sort=False).agg(**agg).reset_index(), count


def _adverse(dtype):
    big = np.finfo(dtype).max
    tiny = np.finfo(dtype).smallest_subnormal
    # Interleave equal keys. "cancel" and "near" both defeat the grouped kernel.
    names = ['cancel', 'solo', 'near', 'cancel', 'empty', 'near', 'cancel',
             'empty', 'near', 'cancel', 'near', 'near', 'overflow', 'infinite',
             'overflow', 'infinite', 'signed', 'missing', 'tiny', 'ordinary']
    x = np.array([1e16, -3, 1e16, 1, np.nan, 1, 1, np.nan, 1, -1e16, -1e16, tiny,
                  big, np.inf, big, -np.inf, -0., np.nan, -tiny, 3], dtype=dtype)
    return names, x


@pytest.mark.parametrize('wave', ['2009-10', '2013-14', '2017-18'])
@pytest.mark.parametrize('dtype', ['float32', 'float64'])
def test_acquisition_scripts(monkeypatch, wave, dtype):
    names, x = _adverse(dtype)
    unit = [None if k in ('cancel', 'empty') else 'test unit' for k in names]
    if wave == '2009-10':
        raw = pd.DataFrame({'hhno': names, 'itname': ' test item ',
                            's11a_f': [np.nan if u is None else 14 for u in unit]})
        for suffix in ('c', 'b', 'd'):
            raw['s11a_' + suffix + 'i'] = x
            raw['s11a_' + suffix + 'ii'] = 1.
            raw['s11a_' + suffix + 'iii'] = np.nan
    else:
        item, u = ('foodlongname', 'unit') if wave == '2013-14' else ('foodname', 'unitname')
        raw = pd.DataFrame({'FPrimary': names, item: ' test item ', u: unit})
        for source in ('purchased', 'produced', 'receivedgift'):
            raw[source + 'quant'] = x
            raw[source + 'cedis'] = np.where(np.isnan(x), 1., np.nan).astype(dtype)

    writes = []
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **kw: raw.copy())
    monkeypatch.setattr(local_tools, 'to_parquet', lambda frame, name: writes.append((frame, name)))
    monkeypatch.setattr(sys, 'path', sys.path.copy())
    for stale in ('../../_', '../../_/', '../../../_/', '.'):
        monkeypatch.delitem(sys.path_importer_cache, stale, raising=False)
    monkeypatch.chdir(ROOT / wave / '_')
    with patch.dict(sys.modules):
        sys.modules.pop('ghanasps', None)
        ns, observed = _run(runpy.run_path, 'food_acquired.py')
        assert Path(sys.modules['ghanasps'].__file__).resolve() == ROOT / '_' / 'ghanasps.py'
    (out, filename), = writes
    assert filename == 'food_acquired.parquet'
    flat = pd.concat(ns['parts'], ignore_index=True)
    kept = flat[['Quantity', 'Expenditure']].fillna(0).ne(0).any(axis=1)
    expected, baseline = _run(_old_food, flat.loc[kept])
    _same(expected, out)
    assert observed == baseline
    assert set(out.index.get_level_values('s')) == {'purchased', 'produced', 'inkind'}
    assert out.xs('cancel', level='i').Quantity.eq(0).all()
    assert out.xs('near', level='i').Quantity.eq(np.finfo(dtype).smallest_subnormal).all()
    assert out.xs('empty', level='i').Quantity.isna().all()
    assert out.xs('cancel', level='i').index.get_level_values('u').isna().all()


@pytest.mark.parametrize('dtype', ['float32', 'float64'])
@pytest.mark.parametrize('with_month', [True, False])
def test_harvest_order_missingness_and_warnings(gs, dtype, with_month):
    names, values = _adverse(dtype)
    flat = pd.DataFrame({
        't': 'wave', 'i': pd.Categorical(names, categories=sorted(set(names)) + ['unused']),
        'plot_id': 'plot', 'season': 'annual', 'j': 'crop',
        'u': [None if k in ('cancel', 'empty') else 'unit' for k in names],
        'Value_sold': values[::-1].astype('float64'), 'Quantity_sold': np.nan,
        'Quantity': values, 'ignored': 1,
    }, index=np.arange(len(values)) % 4)
    if with_month:
        flat['harvest_month'] = ['03 Jan', 'Feb 2', None, '3 10'] * 5
    flat.attrs = {'source': ['synthetic']}
    flat.columns.name = 'measures'
    original = flat.copy(deep=True)
    (expected, count), baseline = _run(_old_harvest, gs, flat)
    (out, actual_count), observed = _run(gs.sum_duplicate_harvest_records, flat)
    assert actual_count == count == 5
    _same(expected, out)
    _same(original, flat)
    assert any('overflow' in msg for _, msg in baseline)
    assert any('invalid' in msg for _, msg in baseline)
    assert observed == baseline
    assert list(out.i) == list(dict.fromkeys(names))
    assert out.loc[0, 'Quantity'] == 0 and out.loc[2, 'Quantity'] == np.finfo(dtype).smallest_subnormal
    if with_month:
        assert out.loc[0, 'harvest_month'] == '01 02 03 10'
        assert out.loc[1, 'harvest_month'] == '02'  # singleton also canonicalized


@pytest.mark.parametrize('dtype', ['float16', 'Float32', 'Float64', 'object',
                                    'int8', 'int16', 'int32', 'int64', 'Int8', 'uint64'])
def test_scalar_dtype_inference_and_overflow_are_column_local(gs, dtype):
    if 'int' in dtype.lower():
        high = np.iinfo(dtype.lower()).max
    else:
        high = np.finfo('float16').max if dtype == 'float16' else 1.
    # Only one of two same-dtype columns overflows.
    flat = pd.DataFrame({'g': [None, 'z', None, 'a'],
                         'Quantity': pd.Series([high, 1, high, 0], dtype=dtype),
                         'Quantity_sold': pd.Series([1, 3, 2, 4], dtype=dtype)})
    (old, count), before = _run(_old_harvest, gs, flat, ['g'])
    (new, n), after = _run(gs.sum_duplicate_harvest_records, flat, ['g'])
    assert n == count == 1 and before == after
    _same(old, new)


@pytest.mark.parametrize('size', [0, 3])
def test_harvest_identity_when_no_key_repeats(gs, size):
    frame = pd.DataFrame({'g': range(size), 'harvest_month': 'March', 'extra': 5})
    frame.attrs['keep'] = True
    got, n = gs.sum_duplicate_harvest_records(frame, ['g'])
    assert n == 0 and got is frame


def test_optional_columns_and_original_refusal(gs):
    flat = pd.DataFrame({'g': [None, 'a', None], 'harvest_month': ['02', 'Jan', '01']})
    for frame in (flat, flat.assign(Quantity=[np.nan, 0., np.nan])):
        old, count = _old_harvest(gs, frame, ['g'])
        got, n = gs.sum_duplicate_harvest_records(frame, ['g'])
        assert n == count == 1
        _same(old, got)
    with pytest.raises(TypeError) as error:
        _old_harvest(gs, flat[['g']], ['g'])
    with pytest.raises(TypeError) as actual:
        gs.sum_duplicate_harvest_records(flat[['g']], ['g'])
    assert actual.value.args == error.value.args


@pytest.mark.parametrize('size', [0, 1, 2, 8, 127, 128, 129, 1025])
def test_food_group_lengths_and_null_keys(gs, size):
    rng = np.random.default_rng(905)
    # Interleave two long groups with one singleton. Do not omit NaNs when
    # reproducing the scalar reduction, even inside a cancellation sequence.
    q = rng.choice([1e16, 1., -1e16, np.nan, -1., 0.], 2 * size + 1)
    e = rng.choice([1e8, 1., -1e8, np.nan, -1., 0.], len(q)).astype('float32')
    flat = pd.DataFrame({'t': 'wave', 'i': ['z', None] * size + ['a'], 'j': 'food',
                         'u': None, 's': 'inkind', 'Expenditure': e, 'Quantity': q})
    flat.attrs['tag'] = ['input']
    for frame in (flat, flat.iloc[:-1]):
        out = gs._sum_measures(frame, FOOD, ['Quantity', 'Expenditure'], sort=True)
        _same(_old_food(frame), out.sort_index())


def test_overflow_still_raises_with_strict_warnings(gs):
    big = np.finfo('float64').max
    flat = pd.DataFrame({'g': ['a', 'b', 'a'], 'Quantity': [big, 0., big]})
    with warnings.catch_warnings():
        warnings.simplefilter('error', RuntimeWarning)
        with pytest.raises(RuntimeWarning, match='overflow') as before:
            _old_harvest(gs, flat, ['g'])
        with pytest.raises(RuntimeWarning) as after:
            gs.sum_duplicate_harvest_records(flat, ['g'])
    assert before.value.args == after.value.args


@pytest.mark.parametrize('sort', [True, False])
def test_scalar_callbacks_receive_only_complete_repeated_groups(gs, monkeypatch, sort):
    frame = pd.DataFrame({'g': ['z', None, 'a', 'z', 'b', None, 'z', 'z'],
                          'Quantity': [1e16, np.nan, 7., 1., 1., np.nan, 1., -1e16]})
    calls = []
    original = pd.Series.sum

    def record(s, *args, **kwargs):
        if kwargs.get('min_count') == 1:
            calls.append(s.to_numpy().copy())
        return original(s, *args, **kwargs)

    monkeypatch.setattr(pd.Series, 'sum', record)
    gs._sum_measures(frame, ['g'], ['Quantity'], sort=sort)
    assert len(calls) == 2
    np.testing.assert_array_equal(calls[0], [1e16, 1., 1., -1e16])
    np.testing.assert_array_equal(calls[1], [np.nan, np.nan])
    calls.clear()
    for unique in (frame.drop_duplicates('g'), frame.iloc[:0]):
        out = gs._sum_measures(unique, ['g'], ['Quantity'], sort=sort)
        assert len(out) == len(unique)
    assert not calls
