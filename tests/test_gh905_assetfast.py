"""GH #905. Exercise both assets producers at their original IO boundaries."""

from collections import Counter
import runpy
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root


WAVES = {'Iraq': '2012', 'Albania': '2002'}


@pytest.fixture(params=WAVES)
def country(request):
    return request.param


def _source(country, values, groups):
    """Different households share an item. The row index need not be unique."""
    n = len(groups)
    if country == 'Iraq':
        raw = pd.DataFrame({
            'questid': groups, 'durable_code': 'item',
            'durable_serial': np.arange(n),
            'q1801': values, 'q1805': values, 'q1803': values,
        })
    else:
        raw = pd.DataFrame({
            'psu': groups, 'hh': 1, 'm3c_q02': 'item',
            'm3c_q03': np.arange(n, 0, -1), 'm3c_q05': values,
        })
    raw.index = pd.Index(np.arange(n) % 3, name='source')
    raw.columns.name = 'fields'
    raw.attrs = {'metadata': {'tags': ['synthetic']}}
    return raw


def _old(country, raw):
    """Original instance rules at 60ea6d443, independent of the new helpers."""
    if country == 'Iraq':
        df = raw.rename(columns={
            'questid': 'i', 'durable_code': 'j', 'q1801': 'Quantity',
            'q1805': 'Value', 'q1803': 'Purchase Price',
        })
        df['i'] = df['i'].astype(str)
        df['j'] = df['j'].astype(str)
        return (df[['i', 'j', 'Quantity', 'Value', 'Purchase Price']]
                .groupby(['i', 'j']).agg({
                    'Quantity': lambda s: s.sum(min_count=1),
                    'Value': lambda s: s.sum(min_count=1),
                    'Purchase Price': lambda s: s.sum(min_count=1),
                }))
    fmt = local_tools.format_id
    df = pd.DataFrame({
        't': '2002',
        'i': raw[['psu', 'hh']].apply(
            lambda r: fmt(r.iloc[0]) + '-' + fmt(r.iloc[1]), axis=1),
        'j': raw['m3c_q02'].astype('string').fillna('Other/Unspecified'),
        'Age': raw['m3c_q03'], 'Value': raw['m3c_q05'],
    })
    return df.groupby(['t', 'i', 'j']).agg(
        Quantity=('j', 'size'),
        Value=('Value', lambda s: s.sum(min_count=1)),
        Age=('Age', 'min'),
    )


def _produce(country, raw, monkeypatch):
    path = countries_root() / country / WAVES[country] / '_' / 'assets.py'
    result = []
    monkeypatch.setattr(local_tools, 'get_dataframe', lambda fn: raw)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, fn: result.append((df, fn)))
    runpy.run_path(str(path))
    (frame, name), = result
    assert name == 'assets.parquet'
    return frame


def _checked(country, raw, monkeypatch):
    original = raw.copy()
    with warnings.catch_warnings(record=True) as old_warnings:
        warnings.simplefilter('always')
        expected = _old(country, raw)

    calls = []
    series_sum = pd.Series.sum

    def traced(s, *args, **kwargs):
        if kwargs.get('min_count') == 1:
            calls.append(len(s))
        return series_sum(s, *args, **kwargs)

    monkeypatch.setattr(pd.Series, 'sum', traced)
    with warnings.catch_warnings(record=True) as new_warnings:
        warnings.simplefilter('always')
        actual = _produce(country, raw, monkeypatch)

    messages = [(w.category, str(w.message)) for w in old_warnings]
    assert [(w.category, str(w.message)) for w in new_warnings] == messages
    pd.testing.assert_frame_equal(raw, original, check_exact=True)
    assert raw.attrs == original.attrs
    pd.testing.assert_frame_equal(actual, expected, check_exact=True,
                                  check_index_type=True, check_column_type=True)
    assert actual.attrs == expected.attrs
    for left, right in zip(actual.index.levels, expected.index.levels, strict=True):
        pd.testing.assert_index_equal(left, right, exact=True, check_exact=True)
    for left, right in zip(actual.index.codes, expected.index.codes, strict=True):
        np.testing.assert_array_equal(left, right)
    pd.testing.assert_frame_equal(actual.isna(), expected.isna())
    for pos, dtype in enumerate(expected.dtypes):
        if dtype in ('float32', 'float64'):
            # Compare in native precision, including signed zero and infinity.
            mask = expected.iloc[:, pos].notna().to_numpy()
            old, new = (frame.iloc[mask, pos].to_numpy() for frame in (expected, actual))
            np.testing.assert_array_equal(np.signbit(old), np.signbit(new))
            np.testing.assert_array_max_ulp(old, new, maxulp=4)
    return actual, Counter(calls), messages


@pytest.mark.parametrize('dtype', ['float32', 'float64'])
def test_repeated_floats_keep_scalar_order_and_warnings(country, dtype, monkeypatch):
    info = np.finfo(dtype)
    big = float(2 ** (info.nmant + 1))
    tiny = info.smallest_subnormal
    groups = [
        [big, 1, 1, -big], [np.nan], [np.nan, np.nan], [0.0], [-0.0],
        [np.nan, -1, 1, tiny], [-tiny], [np.inf], [-np.inf], [np.inf, -np.inf],
        [info.max, info.max, -info.max], [info.tiny, tiny, -info.tiny],
        [big, 1, -big] * 48 + [tiny], [np.nan, 3.0], [big, 1, 1, -big, tiny],
    ]
    # Interleave keys in reverse order without sorting their operands.
    pairs = [(k, groups[k][i]) for i in range(max(map(len, groups)))
             for k in reversed(range(len(groups))) if i < len(groups[k])]
    keys, values = zip(*pairs)
    raw = _source(country, np.array(values, dtype=dtype), keys)
    out, calls, messages = _checked(country, raw, monkeypatch)
    multiplicity = 3 if country == 'Iraq' else 1
    assert calls == Counter(len(g) for g in groups for _ in range(multiplicity)
                            if len(g) > 1)
    assert any('overflow' in text for _, text in messages)
    assert any('invalid' in text for _, text in messages)
    assert out['Value'].iloc[0] == 0
    assert pd.isna(out['Value'].iloc[1])
    # A blanket grouped sum fails this cancellation case in both precisions.
    witness = pd.Series(groups[0], dtype=dtype)
    assert witness.groupby([0] * 4).sum(min_count=1).iloc[0] == 2


@pytest.mark.parametrize('dtype', ['int8', 'int16', 'int32', 'int64'])
@pytest.mark.parametrize('sign', [-1, 1])
def test_integer_overflow_is_column_local(country, dtype, sign, monkeypatch):
    limit = np.iinfo(dtype).max if sign > 0 else np.iinfo(dtype).min
    raw = _source(country, np.array([limit, 2, sign], dtype=dtype), [3, 1, 3])
    if country == 'Iraq':
        raw['q1801'] = np.array([1, 2, 3], dtype=dtype)
        raw['q1803'] = np.array([3, 0, 4], dtype=dtype)
    out, calls, _ = _checked(country, raw, monkeypatch)
    assert not calls
    assert out['Value'].dtype == 'int64'
    if country == 'Iraq':
        assert out['Quantity'].dtype == out['Purchase Price'].dtype == dtype


@pytest.mark.parametrize('dtype', ['Float32', 'Float64', 'Int16', 'object', 'boolean'])
def test_alternate_dtype_inference(country, dtype, monkeypatch):
    raw = _source(country, pd.array([1, None, 0, None], dtype=dtype), [2, 1, 2, 1])
    _checked(country, raw, monkeypatch)


def test_all_singletons_use_no_callbacks(country, monkeypatch):
    raw = _source(country, [np.nan, 0., -1., 1.], [3, 2, 4, 1])
    _, calls, _ = _checked(country, raw, monkeypatch)
    assert not calls


def test_iraq_serials_null_keys_and_mixed_measures(monkeypatch):
    raw = _source('Iraq', [2., 3., np.nan, 5., 7., 1.], [1, 1, 2, 1, 1, 1])
    raw['durable_code'] = ['b', 'a', 'a', 'b', None, None]
    raw['q1801'] = np.array([1, 2, 3, 4, 5, 6], dtype='int8')
    raw['q1803'] = np.array([np.nan, 3, -1, np.nan, 4, 5], dtype='float32')
    out, calls, _ = _checked('Iraq', raw, monkeypatch)
    assert len(out) == 3 and calls == {2: 2}
    assert out['Quantity'].tolist() == [2, 5, 3]
    assert out['Value'].iloc[1] == 7 and pd.isna(out['Purchase Price'].iloc[1])


def test_iraq_rename_keeps_both_measures(monkeypatch):
    raw = _source('Iraq', [1., 2., 4.], [1, 2, 1])
    raw['Value'] = [3., 5., 8.]
    out, _, _ = _checked('Iraq', raw, monkeypatch)
    assert list(out) == ['Quantity', 'Value', 'Value', 'Purchase Price']
    assert out['Value'].iloc[0].tolist() == [5., 11.]


def test_iraq_no_eligible_repeated_keys(monkeypatch):
    raw = _source('Iraq', [np.nan, 1., 2., 3.], [1, 1, 2, 2])
    raw['durable_code'] = None
    out, calls, _ = _checked('Iraq', raw, monkeypatch)
    assert out.empty and not calls


def test_albania_composite_key_missing_label_size_and_min(monkeypatch):
    raw = _source('Albania', [np.nan, 1., 2., 4., np.nan], [1, 2, 1, 1, 1])
    raw['m3c_q02'] = [None, 'item', 'item', 'item', None]
    raw['m3c_q03'] = [np.nan, 6., 9., 3., np.nan]
    out, _, _ = _checked('Albania', raw, monkeypatch)
    assert len(out) == 3 and out.index.get_level_values('i').nunique() == 2
    assert out['Quantity'].sum() == len(raw)
    blank = out.xs('Other/Unspecified', level='j').iloc[0]
    assert blank['Quantity'] == 2 and pd.isna(blank['Value']) and pd.isna(blank['Age'])
    item = out.xs('item', level='j')
    assert item['Age'].tolist() == [3, 6] and item['Value'].tolist() == [6, 1]


@pytest.mark.parametrize('case', ['empty', 'missing_measure', 'categorical'])
def test_empty_and_refusal_parity(country, case, monkeypatch):
    raw = _source(country, [1., 2.], [1, 1])
    field = 'q1805' if country == 'Iraq' else 'm3c_q05'
    if case == 'empty':
        raw = raw.iloc[:0]
        if country == 'Iraq':
            assert _checked(country, raw, monkeypatch)[0].empty
            return
    elif case == 'missing_measure':
        raw = raw.drop(columns=field)
    else:
        raw[field] = raw[field].astype('category')
    with pytest.raises((TypeError, ValueError, KeyError)) as old:
        _old(country, raw)
    with pytest.raises(type(old.value)) as new:
        _produce(country, raw, monkeypatch)
    assert new.value.args == old.value.args
