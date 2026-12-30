"""GH #905. Compare each wave reducer to its own named aggregation.

Use invented pre-collapse rows, including values outside the observed range.
The producers are executable scripts, so load only the function under test.
"""
import ast
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root


SITES = {'Cambodia': '2019-20', 'Serbia': '2007', 'Guatemala': '2000'}
KEYS = ['t', 'i', 'j', 'u', 's']


@pytest.fixture(params=SITES)
def site(request):
    country = request.param
    path = countries_root() / country / SITES[country] / '_' / 'food_acquired.py'
    tree = ast.parse(path.read_text())
    fn, = [node for node in tree.body
           if isinstance(node, ast.FunctionDef) and node.name == '_food_totals']
    scope = {'np': np, 'pd': pd}
    exec(compile(ast.Module([fn], type_ignores=[]), str(path), 'exec'), scope)
    return country, scope[fn.name]


def _before(country, rows):
    # Original named aggregations at 60ea6d443. The missing-key policy and
    # the price calculation differ between these scripts.
    if country == 'Cambodia':
        return rows.groupby(KEYS, dropna=False).agg(
            Quantity=('Quantity', lambda s: s.sum(min_count=1)),
            Expenditure=('Expenditure', lambda s: s.sum(min_count=1)),
        ).sort_index()
    if country == 'Serbia':
        return rows.groupby(KEYS, dropna=False).agg(
            Quantity=('kol', lambda x: x.sum(min_count=1)),
            Expenditure=('din', lambda x: x.sum(min_count=1)),
            Price=('daily_price', 'median'),
        ).sort_index()
    return rows.groupby(KEYS).agg(
        Quantity=('Quantity', lambda x: x.sum(min_count=1)),
        Expenditure=('Expenditure', lambda x: x.sum(min_count=1)),
        Price=('Price', 'median'),
    )


def _rows(country, items, quantities, expenses, prices=None):
    rows = pd.DataFrame({
        't': SITES[country], 'i': 'synthetic', 'j': items,
        'u': 'unit', 's': 'purchased',
        'Quantity': quantities, 'Expenditure': expenses,
    })
    if country != 'Cambodia':
        rows['Price'] = np.nan if prices is None else prices
    if country == 'Serbia':
        rows = rows.rename(columns={'Quantity': 'kol', 'Expenditure': 'din',
                                    'Price': 'daily_price'})
    rows.attrs = {'marker': {'staged': True}}
    return rows


def _observed(fn, rows):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        result = fn(rows)
    return result, [(w.category, str(w.message)) for w in seen]


def _compare(site, rows):
    country, reduce = site
    original = rows.copy(deep=True)
    old, before = _observed(lambda frame: _before(country, frame), rows)
    new, after = _observed(reduce, rows)
    assert before == after
    pd.testing.assert_frame_equal(original, rows, check_exact=True)
    assert original.attrs == rows.attrs
    pd.testing.assert_frame_equal(old, new, check_exact=True,
                                  check_index_type=True, check_column_type=True)
    assert old.attrs == new.attrs
    assert old.columns.tolist() == new.columns.tolist()
    for left, right in zip(old.index.levels, new.index.levels):
        pd.testing.assert_index_equal(left, right, exact=True, check_exact=True)
    for left, right in zip(old.index.codes, new.index.codes):
        np.testing.assert_array_equal(left, right)
    for col in old:
        np.testing.assert_array_equal(old[col].isna(), new[col].isna())
        if old[col].dtype.kind == 'f':
            # Exact comparison above also covers integers. Check signed zero
            # and infinities explicitly and include all finite values at zero.
            valid = old[col].notna()
            a, b = [df.loc[valid, col].to_numpy(dtype='float64') for df in (old, new)]
            np.testing.assert_array_equal(np.signbit(a), np.signbit(b))
            finite = np.isfinite(a)
            np.testing.assert_array_equal(finite, np.isfinite(b))
            if finite.any():
                np.testing.assert_array_max_ulp(a[finite], b[finite], maxulp=4)
    return new, before


@pytest.mark.parametrize('dtype', ['float32', 'float64'])
def test_cancellation_subnormals_and_medians(site, dtype):
    tiny = np.finfo(dtype).smallest_subnormal
    large = 1e16 if dtype == 'float64' else 2**24
    values = np.array([large, -0., 1, large, 1, 1, -large, 1, -large, tiny,
                       tiny, -tiny, np.nan, np.nan, np.nan], dtype=dtype)
    rows = _rows(site[0], list('azabababbbcdeef'), values, values[::-1],
                 [1, 3, 2, 0, 5, 10, 101, 2, 3, 9, 3, 4, 6, np.nan, np.nan])
    out, _ = _compare(site, rows)
    by_item = out.droplevel(['t', 'i', 'u', 's'])
    assert by_item.at['a', 'Quantity'] == 0
    assert by_item.at['b', 'Quantity'] == tiny
    assert by_item.at['c', 'Quantity'] == tiny
    assert by_item.at['d', 'Quantity'] == -tiny
    assert pd.isna(by_item.at['e', 'Quantity'])
    assert pd.isna(by_item.at['f', 'Quantity'])
    if 'Price' in out:
        assert by_item.at['a', 'Price'] == 3.5


@pytest.mark.parametrize('dtype', ['float32', 'float64'])
def test_overflow_and_opposite_infinities_retain_warnings(site, dtype):
    high = np.finfo(dtype).max
    q = np.array([high, 3, -np.inf, high, np.inf, high, -high, np.nan], dtype=dtype)
    rows = _rows(site[0], list('azbabaab'), q, -q)
    out, seen = _compare(site, rows)
    assert any(issubclass(cls, RuntimeWarning) and 'overflow' in msg for cls, msg in seen)
    assert any(issubclass(cls, RuntimeWarning) and 'invalid' in msg for cls, msg in seen)
    assert np.isposinf(out.xs('a', level='j')['Quantity'].iloc[0])
    assert np.isneginf(out.xs('a', level='j')['Expenditure'].iloc[0])


def test_strict_overflow_policy_is_preserved(site):
    country, reduce = site
    high = np.finfo('float64').max
    rows = _rows(country, list('abaa'), [high, 1., high, -high], [0.] * 4)
    with np.errstate(over='raise'):
        for fn in (lambda rows: _before(country, rows), reduce):
            with pytest.raises(FloatingPointError, match='overflow'):
                fn(rows)


def test_long_cancelling_groups_keep_native_order(site):
    # Different lengths exercise NumPy's pairwise summation boundaries.
    rng = np.random.default_rng(905)
    items = np.repeat(np.arange(7), [1, 7, 8, 127, 128, 129, 1025])
    rng.shuffle(items)
    values = rng.choice([1e16, -1e16, 1., 1e-300, -1e-300, np.nan], len(items))
    rows = _rows(site[0], items, values, values[::-1], rng.normal(size=len(items)))
    rows.columns.name = 'measure'
    _compare(site, rows)


def test_null_keys_and_disjoint_missing_measures(site):
    rows = _rows(site[0], ['B', 'B', None, None, 'A', 'B', 'A', 'B'],
                 [np.nan, np.nan, 4., 3., 2., 0., 1., 7.],
                 [1., 8., np.nan, 2., np.nan, 5., np.nan, np.nan])
    rows['j'] = pd.Categorical(rows.j, categories=['B', 'absent', 'A'])
    rows.loc[[0, 1], 'u'] = 'Value'
    rows.loc[[4, 6], 's'] = 'inkind'
    rows.loc[[5, 7], 'i'] = pd.NA
    rows.index = [4, 2, 4, 9, 6, 8, 7, 7]
    out, _ = _compare(site, rows)
    assert len(out) == (2 if site[0] == 'Guatemala' else 4)
    assert out.xs('Value', level='u')['Quantity'].isna().all()
    assert out.xs('inkind', level='s')['Expenditure'].isna().all()


def test_no_complete_keys(site):
    rows = _rows(site[0], [None] * 3, [0., 3., np.nan], [np.nan] * 3)
    out, _ = _compare(site, rows)
    assert len(out) == (0 if site[0] == 'Guatemala' else 1)


@pytest.mark.parametrize('dtype', ['int8', 'int32', 'int64', 'uint64'])
def test_integer_width_and_overflow(site, dtype):
    m = np.iinfo(dtype).max
    q = np.array([m, m, 1, 1, m], dtype=dtype)
    _compare(site, _rows(site[0], list('abbca'), q, q[::-1]))


@pytest.mark.parametrize('dtype', ['float32', 'float64', 'Float32', 'Float64',
                                   'Int32', 'Int64', 'boolean', 'object', 'float16'])
@pytest.mark.parametrize('empty', [False, True])
def test_dtype_and_empty_domain(site, dtype, empty):
    q = pd.Series([None, None, 1, None, 0], dtype=dtype)
    rows = _rows(site[0], list('ccaba'), q, q.iloc[::-1].reset_index(drop=True))
    _compare(site, rows.iloc[:0] if empty else rows)


def test_only_repeated_floats_need_python_sums(site, monkeypatch):
    rows = _rows(site[0], list('caedabc'), [1e16, 0., 2., 3., np.nan, 5., -1e16],
                 np.arange(7, dtype='int32'))
    country, reduce = site
    expected = _before(country, rows)
    operands = []
    original = pd.Series.sum

    def watch(series, *args, **kwargs):
        if kwargs.get('min_count') == 1:
            operands.append(series.to_numpy())
        return original(series, *args, **kwargs)

    monkeypatch.setattr(pd.Series, 'sum', watch)
    actual = reduce(rows)
    pd.testing.assert_frame_equal(expected, actual, check_exact=True)
    assert len(operands) == 2
    np.testing.assert_array_equal(operands[0], [0., np.nan])
    np.testing.assert_array_equal(operands[1], [1e16, -1e16])
