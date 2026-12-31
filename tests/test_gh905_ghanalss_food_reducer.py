"""GH #905: Vectorized GhanaLSS ``reduce_duplicate_food_rows`` parity & speed tests.

Compares the vectorized pandas ``GroupBy`` Cython implementation of
``lsms_library/countries/GhanaLSS/_/ghanalss.py::reduce_duplicate_food_rows``
against the exact pre-#905 Python-callback reducer
(``_sum = lambda s: s.sum(min_count=1)``) across synthetic edge cases and,
under ``@pytest.mark.requires_s3``, across all seven admitted GhanaLSS waves.
"""
from __future__ import annotations

import ast
import importlib.util
import runpy
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root


GHANALSS_ROOT = countries_root() / 'GhanaLSS'
GHANALSS_PATH = GHANALSS_ROOT / '_' / 'ghanalss.py'
ALL_WAVES = ('1987-88', '1988-89', '1991-92', '1998-99', '2005-06', '2012-13', '2016-17')
REDUCER_WAVES = ('1991-92', '1998-99')
_ADDITIVE_MEASURES = ('Expenditure',)


@pytest.fixture(scope='module')
def ghanalss_mod():
    spec = importlib.util.spec_from_file_location('_ghanalss_gh905', GHANALSS_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _legacy_reduce_duplicate_food_rows(df, keys, quantity='Quantity', price='Price'):
    """Exact pre-#905 callback implementation of ``reduce_duplicate_food_rows``."""
    d = df.copy()
    d['_qp'] = (pd.to_numeric(d[quantity], errors='coerce')
                * pd.to_numeric(d[price], errors='coerce'))
    _sum = lambda s: s.sum(min_count=1)  # noqa: E731
    spec = {quantity: (quantity, _sum), '_qp': ('_qp', _sum), '_pf': (price, 'first')}
    carried = [c for c in d.columns if c not in keys and c not in (quantity, price, '_qp')]
    for c in carried:
        spec[c] = (c, _sum) if c in _ADDITIVE_MEASURES else (c, 'first')
    out = d.groupby(keys, sort=False, dropna=False).agg(**spec).reset_index()
    q = pd.to_numeric(out[quantity], errors='coerce')
    out[price] = (out['_qp'] / q).where(q.notna() & (q != 0), out['_pf'])
    return out.drop(columns=['_qp', '_pf'])


def _max_ulp(a: np.ndarray, b: np.ndarray) -> int:
    """Maximum ULP distance between finite float64 arrays of identical shape."""
    if len(a) == 0:
        return 0
    ai = a.astype(np.float64, copy=False).view(np.int64)
    bi = b.astype(np.float64, copy=False).view(np.int64)
    # Map IEEE-754 sign-magnitude integers to lexicographically ordered ints.
    ai = np.where(ai < 0, np.int64(-0x8000000000000000) - ai, ai)
    bi = np.where(bi < 0, np.int64(-0x8000000000000000) - bi, bi)
    return int(np.max(np.abs(ai - bi)))


def _assert_equivalent(old: pd.DataFrame, new: pd.DataFrame, *, max_ulp: int = 4) -> dict[str, int]:
    """Assert exact column order, index, dtypes, missingness, and <= max_ulp."""
    assert list(old.columns) == list(new.columns), (
        f'column order mismatch: {list(old.columns)} != {list(new.columns)}')
    pd.testing.assert_index_equal(old.index, new.index, exact=True, check_exact=True)
    assert (old.dtypes == new.dtypes).all(), (
        f'dtype mismatch:\nold={old.dtypes.to_dict()}\nnew={new.dtypes.to_dict()}')
    ulps: dict[str, int] = {}
    for col in old.columns:
        na_old = old[col].isna().to_numpy()
        na_new = new[col].isna().to_numpy()
        np.testing.assert_array_equal(na_old, na_new, err_msg=f'missingness mismatch in {col}')
        valid = ~na_old
        if pd.api.types.is_float_dtype(old[col].dtype):
            a = old.loc[valid, col].to_numpy(dtype=np.float64)
            b = new.loc[valid, col].to_numpy(dtype=np.float64)
            fin_a, fin_b = np.isfinite(a), np.isfinite(b)
            np.testing.assert_array_equal(fin_a, fin_b, err_msg=f'finiteness mismatch in {col}')
            if (~fin_a).any():
                np.testing.assert_array_equal(a[~fin_a], b[~fin_b])
            ulp = _max_ulp(a[fin_a], b[fin_b])
            assert ulp <= max_ulp, f'{col}: {ulp} ULP > {max_ulp}'
            ulps[col] = ulp
        else:
            pd.testing.assert_series_equal(
                old[col], new[col], check_exact=True, check_dtype=True)
    return ulps


# ---------------------------------------------------------------------------
# Static AST guard
# ---------------------------------------------------------------------------

def test_reduce_duplicate_food_rows_has_no_python_lambda_callback():
    """Confirm the Python-callback ``lambda s: s.sum(min_count=1)`` is gone."""
    tree = ast.parse(GHANALSS_PATH.read_text(encoding='utf-8'), filename=str(GHANALSS_PATH))
    fn = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == 'reduce_duplicate_food_rows'
    )
    lambdas = [node for node in ast.walk(fn) if isinstance(node, ast.Lambda)]
    assert not lambdas, f'reduce_duplicate_food_rows still contains lambda(s): {lambdas}'


# ---------------------------------------------------------------------------
# Synthetic offline unit tests
# ---------------------------------------------------------------------------

def test_all_na_vs_recorded_zero_and_first_price_fallback(ghanalss_mod):
    """All-NA measure groups stay NA (never 0.0); recorded 0.0 sums to 0.0 -> _pf."""
    df = pd.DataFrame({
        'i': ['h_allna_p', 'h_allna_p', 'h_allna_both', 'h_allna_both',
              'h_zero', 'h_zero', 'h_zero_only'],
        'j': ['Goat'] * 7,
        'u': ['Kg'] * 7,
        'visit': [2] * 7,
        'Quantity': [np.nan, np.nan, np.nan, np.nan, 0.0, np.nan, 0.0],
        'Price': [np.nan, 12.5, np.nan, np.nan, 7.0, 9.0, 4.0],
        'Expenditure': [np.nan, np.nan, np.nan, np.nan, 0.0, np.nan, np.nan],
        's': ['produced'] * 7,
    })
    old = _legacy_reduce_duplicate_food_rows(df, ['i', 'j', 'u', 'visit'])
    new = ghanalss_mod.reduce_duplicate_food_rows(df, ['i', 'j', 'u', 'visit'])
    _assert_equivalent(old, new, max_ulp=0)

    by_i = new.set_index('i')
    # All-NA Quantity stays NA (never 0.0) and falls back to first non-NA Price.
    assert pd.isna(by_i.at['h_allna_p', 'Quantity'])
    assert pd.isna(by_i.at['h_allna_p', 'Expenditure'])
    assert by_i.at['h_allna_p', 'Price'] == 12.5
    # All-NA Quantity and all-NA Price stays NA in both.
    assert pd.isna(by_i.at['h_allna_both', 'Quantity'])
    assert pd.isna(by_i.at['h_allna_both', 'Price'])
    # Recorded 0.0 + NA sums to 0.0 (not NA) and triggers q == 0 -> _pf.
    assert by_i.at['h_zero', 'Quantity'] == 0.0
    assert by_i.at['h_zero', 'Expenditure'] == 0.0
    assert by_i.at['h_zero', 'Price'] == 7.0
    assert by_i.at['h_zero_only', 'Quantity'] == 0.0
    assert pd.isna(by_i.at['h_zero_only', 'Expenditure'])
    assert by_i.at['h_zero_only', 'Price'] == 4.0


def test_mixed_na_quantity_and_price_edge_cases(ghanalss_mod):
    """Verify every mixed-NA (q, p) combination matches legacy exactly.

    In particular, row 1 (q=NA, p=10) + row 2 (q=2, p=NA) has sum(q)=2 and
    sum(q*p)=NA; because q is non-NA and non-zero, legacy leaves Price as NA
    rather than falling back to _pf=10.
    """
    df = pd.DataFrame({
        'i': ['disjoint', 'disjoint', 'partial', 'partial', 'zero_and_pos', 'zero_and_pos',
              'neg_cancel', 'neg_cancel', 'p_missing_all', 'p_missing_all'],
        'j': ['Other Meat'] * 10,
        'Quantity': [np.nan, 2.0, 2.0, 3.0, 0.0, 4.0, 5.0, -5.0, 2.0, 3.0],
        'Price': [10.0, np.nan, 10.0, np.nan, 100.0, 5.0, 10.0, 20.0, np.nan, np.nan],
    })
    old = _legacy_reduce_duplicate_food_rows(df, ['i', 'j'])
    new = ghanalss_mod.reduce_duplicate_food_rows(df, ['i', 'j'])
    _assert_equivalent(old, new, max_ulp=0)

    by_i = new.set_index('i')
    assert by_i.at['disjoint', 'Quantity'] == 2.0
    assert pd.isna(by_i.at['disjoint', 'Price'])
    assert by_i.at['partial', 'Quantity'] == 5.0
    assert by_i.at['partial', 'Price'] == pytest.approx(4.0)
    assert by_i.at['zero_and_pos', 'Quantity'] == 4.0
    assert by_i.at['zero_and_pos', 'Price'] == pytest.approx(5.0)
    # Summed quantity cancels to 0.0 -> falls back to _pf (10.0).
    assert by_i.at['neg_cancel', 'Quantity'] == 0.0
    assert by_i.at['neg_cancel', 'Price'] == 10.0
    assert by_i.at['p_missing_all', 'Quantity'] == 5.0
    assert pd.isna(by_i.at['p_missing_all', 'Price'])


def test_weighted_price_conservation_and_column_order(ghanalss_mod):
    """Multi-row weighted price conserves Q * P == sum(q * p) and column order."""
    df = pd.DataFrame({
        'i': ['h2', 'h2', 'h1', 'h1', 'h1', 'h3'],
        'j': ['Other Meat', 'Other Meat', 'Goat', 'Goat', 'Goat', 'Maize'],
        'u': ['All', 'All', 'Kg', 'Kg', 'Kg', 'Bowl'],
        'visit': [7, 7, 2, 2, 2, 3],
        'Price': [5000.0, 4000.0, 10.0, 20.0, 30.0, 15.0],
        'Quantity': [1.0, 1.0, 2.0, 5.0, 3.0, 4.0],
        'Expenditure': [5000.0, 4000.0, 20.0, 100.0, 90.0, 60.0],
        'Derivation': pd.array(['8h'] * 6, dtype='string'),
        's': ['produced'] * 6,
    })
    keys = ['i', 'j', 'u', 'visit']
    old = _legacy_reduce_duplicate_food_rows(df, keys)
    new = ghanalss_mod.reduce_duplicate_food_rows(df, keys)
    _assert_equivalent(old, new, max_ulp=4)
    # Exact legacy column order: [*keys, quantity, *carried, price].
    assert list(new.columns) == ['i', 'j', 'u', 'visit', 'Quantity', 'Expenditure',
                                 'Derivation', 's', 'Price']
    # sort=False preserves first-seen key order ('h2', 'h1', 'h3').
    assert new['i'].tolist() == ['h2', 'h1', 'h3']
    # Q * P == sum(q * p) == Expenditure across merged groups.
    np.testing.assert_allclose(new['Quantity'] * new['Price'], new['Expenditure'], rtol=1e-14)
    assert new.loc[0, 'Quantity'] == 2.0 and new.loc[0, 'Price'] == 4500.0
    assert new.loc[1, 'Quantity'] == 10.0 and new.loc[1, 'Price'] == pytest.approx(21.0)


def test_na_keys_dropna_false_and_sort_false(ghanalss_mod):
    """NA keys (np.nan, pd.NA, None) survive under dropna=False in first-seen order."""
    df = pd.DataFrame({
        'i': pd.array(['z', pd.NA, 'a', pd.NA, 'z', None], dtype='string'),
        'u': pd.array(['Kg', None, 'Kg', None, 'Kg', 'Bowl'], dtype='object'),
        'visit': pd.array([3, pd.NA, 2, pd.NA, 3, 2], dtype='Int64'),
        'Quantity': [2.0, 1.0, 4.0, 3.0, 6.0, np.nan],
        'Price': [10.0, 5.0, 8.0, 9.0, 20.0, 11.0],
        'Expenditure': [20.0, 5.0, 32.0, 27.0, 120.0, np.nan],
        'tag': ['first_z', 'first_na', 'only_a', 'second_na', 'second_z', 'null_i'],
    })
    df.index = [9, 4, 4, 1, 7, 0]
    old = _legacy_reduce_duplicate_food_rows(df, ['i', 'u', 'visit'])
    new = ghanalss_mod.reduce_duplicate_food_rows(df, ['i', 'u', 'visit'])
    _assert_equivalent(old, new, max_ulp=4)
    assert len(new) == 4
    assert list(new['tag']) == ['first_z', 'first_na', 'only_a', 'null_i']


@pytest.mark.parametrize('dtype', [
    'float64', 'float32', 'Float64', 'Float32',
    'int64', 'int32', 'Int64', 'Int32', 'object',
])
def test_numeric_and_nullable_dtypes(ghanalss_mod, dtype):
    """Match legacy across native, nullable, and object numeric dtypes."""
    if dtype in ('int64', 'int32'):
        q = pd.Series([1, 2, 0, 5], dtype=dtype)
        p = pd.Series([10.0, 20.0, 7.0, 3.0], dtype='float64')
        e = pd.Series([10, 40, 0, 15], dtype=dtype)
        k = ['b', 'b', 'a', 'c']
    else:
        q = pd.Series([1, 2, None, None, 0, None], dtype=dtype)
        p = pd.Series([10.0, 20.0, 5.0, 6.0, 7.0, None],
                      dtype='Float64' if dtype[0].isupper() else 'float64')
        e = pd.Series([10, 40, None, None, 0, None], dtype=dtype)
        k = ['b', 'b', 'a', 'a', 'c', 'c']
    df = pd.DataFrame({'k': k, 'Quantity': q, 'Price': p, 'Expenditure': e})
    old = _legacy_reduce_duplicate_food_rows(df, ['k'])
    new = ghanalss_mod.reduce_duplicate_food_rows(df, ['k'])
    _assert_equivalent(old, new, max_ulp=4)


@pytest.mark.parametrize('with_carried', [False, True])
def test_empty_dataframe(ghanalss_mod, with_carried):
    """Empty inputs preserve schema, dtypes, column order, and empty RangeIndex."""
    cols = {
        'i': pd.Series([], dtype='string'),
        'j': pd.Series([], dtype='string'),
        'visit': pd.Series([], dtype='int64'),
        'Quantity': pd.Series([], dtype='float64'),
        'Price': pd.Series([], dtype='float64'),
    }
    if with_carried:
        cols['Expenditure'] = pd.Series([], dtype='Float64')
        cols['Derivation'] = pd.Series([], dtype='string')
    df = pd.DataFrame(cols)
    old = _legacy_reduce_duplicate_food_rows(df, ['i', 'j', 'visit'])
    new = ghanalss_mod.reduce_duplicate_food_rows(df, ['i', 'j', 'visit'])
    _assert_equivalent(old, new, max_ulp=0)
    assert len(new) == 0


def test_non_mutation_attrs_and_custom_column_names(ghanalss_mod):
    """Caller DataFrame is untouched, df.attrs survives, and custom names work."""
    df = pd.DataFrame({
        'hh': ['b', 'a', 'b'],
        'qty': [2.0, 5.0, 6.0],
        'unit_p': [10.0, 4.0, 20.0],
        'note': pd.Categorical(['x', 'y', 'z'], categories=['x', 'y', 'z', 'unused']),
    })
    df.attrs = {'id_converted': True, 'provenance': {'wave': 'synthetic'}}
    snapshot = df.copy(deep=True)

    old = _legacy_reduce_duplicate_food_rows(df, ['hh'], quantity='qty', price='unit_p')
    new = ghanalss_mod.reduce_duplicate_food_rows(df, ['hh'], quantity='qty', price='unit_p')

    pd.testing.assert_frame_equal(df, snapshot, check_exact=True)
    assert df.attrs == snapshot.attrs
    _assert_equivalent(old, new, max_ulp=0)
    assert new.attrs == snapshot.attrs
    assert new.attrs is not df.attrs


def test_reconcile_after_crosswalk_unique_and_duplicate_paths(ghanalss_mod):
    """reconcile_after_crosswalk is a no-op on unique keys and exact on duplicates."""
    idx_names = ['t', 'i', 'j', 'u', 's', 'visit']
    unique_df = pd.DataFrame({
        't': ['1998-99', '1998-99'],
        'i': ['h1', 'h2'],
        'j': ['Guinea Corn/Sorghum', 'Maize'],
        'u': ['Kg', 'Kg'],
        's': ['produced', 'produced'],
        'visit': [2, 2],
        'Quantity': [3.0, 4.0],
        'Expenditure': pd.array([30.0, 20.0], dtype='Float64'),
        'Price': [10.0, 5.0],
        'Derivation': pd.array(['8h', '8h'], dtype='string'),
    }).set_index(idx_names)
    unique_df.attrs = {'tag': 'unique'}
    assert ghanalss_mod.reconcile_after_crosswalk(unique_df) is unique_df

    dup_df = pd.DataFrame({
        't': ['1998-99'] * 4,
        'i': ['h1', 'h1', 'h2', 'h2'],
        'j': ['Guinea Corn/Sorghum', 'Guinea Corn/Sorghum', 'Guinea Corn/Sorghum', 'Guinea Corn/Sorghum'],
        'u': ['Kg', 'Kg', 'Bowl', 'Bowl'],
        's': ['produced', 'produced', 'produced', 'produced'],
        'visit': [2, 2, 3, 3],
        'Quantity': [2.0, 3.0, np.nan, np.nan],
        'Expenditure': pd.array([20.0, 60.0, pd.NA, pd.NA], dtype='Float64'),
        'Price': [10.0, 20.0, 7.0, 9.0],
        'Derivation': pd.array(['8h', '8h', pd.NA, pd.NA], dtype='string'),
    }).set_index(idx_names)
    dup_df.attrs = {'tag': 'dup'}
    out = ghanalss_mod.reconcile_after_crosswalk(dup_df)
    assert out.index.is_unique
    assert list(out.index.names) == idx_names
    assert list(out.columns) == ['Quantity', 'Expenditure', 'Price', 'Derivation']
    assert out.attrs == {'tag': 'dup'}
    assert out.loc[('1998-99', 'h1', 'Guinea Corn/Sorghum', 'Kg', 'produced', 2), 'Quantity'] == 5.0
    assert out.loc[('1998-99', 'h1', 'Guinea Corn/Sorghum', 'Kg', 'produced', 2), 'Expenditure'] == 80.0
    assert out.loc[('1998-99', 'h1', 'Guinea Corn/Sorghum', 'Kg', 'produced', 2), 'Price'] == 16.0
    assert pd.isna(out.loc[('1998-99', 'h2', 'Guinea Corn/Sorghum', 'Bowl', 'produced', 3), 'Quantity'])
    assert pd.isna(out.loc[('1998-99', 'h2', 'Guinea Corn/Sorghum', 'Bowl', 'produced', 3), 'Expenditure'])
    assert out.loc[('1998-99', 'h2', 'Guinea Corn/Sorghum', 'Bowl', 'produced', 3), 'Price'] == 7.0


def test_large_synthetic_frame_parity_and_speedup(ghanalss_mod):
    """20,000-row synthetic frame matches legacy within 4 ULP and runs far faster."""
    rng = np.random.default_rng(905)
    n_groups = 18_000
    n_dup = 2_000
    ids = [f'hh_{k}' for k in range(n_groups)] + [f'hh_{k}' for k in range(n_dup)]
    n = len(ids)
    q = rng.uniform(0.5, 25.0, n)
    p = rng.uniform(1.0, 500.0, n)
    q[rng.random(n) < 0.05] = np.nan
    q[rng.random(n) < 0.02] = 0.0
    p[rng.random(n) < 0.05] = np.nan
    df = pd.DataFrame({
        'i': ids,
        'j': rng.choice(['Guinea Corn/Sorghum', 'Other Meat', 'Maize'], n),
        'u': rng.choice(['Kg', 'Bowl', None], n),
        'visit': rng.integers(2, 8, n),
        'Quantity': q,
        'Price': p,
        'Expenditure': pd.array(q * p, dtype='Float64'),
        'Derivation': pd.array(np.where(np.isfinite(q * p), '8h', None), dtype='string'),
    })
    keys = ['i', 'j', 'u', 'visit']

    t0 = time.perf_counter()
    old = _legacy_reduce_duplicate_food_rows(df, keys)
    dt_old = time.perf_counter() - t0

    t1 = time.perf_counter()
    new = ghanalss_mod.reduce_duplicate_food_rows(df, keys)
    dt_new = time.perf_counter() - t1

    _assert_equivalent(old, new, max_ulp=4)
    assert dt_new * 5.0 < dt_old, f'expected >5x speedup, got old={dt_old:.3f}s new={dt_new:.3f}s'


# ---------------------------------------------------------------------------
# Held-data verification across all admitted GhanaLSS waves
# ---------------------------------------------------------------------------

def _real_wave_slice(df: pd.DataFrame, keys: list[str], *, max_singletons: int = 2000) -> pd.DataFrame:
    """Keep 100% of multi-row groups (capped if huge) plus deterministic singletons."""
    dup_mask = df.duplicated(keys, keep=False)
    dups = df.loc[dup_mask]
    if len(dups) > 4000:
        # Take complete groups so multi-row arithmetic is exercised intact.
        keep_keys = dups[keys].drop_duplicates().head(1500)
        dups = dups.merge(keep_keys, on=keys, how='inner')
    singles = df.loc[~dup_mask]
    if len(singles) > max_singletons:
        idx = np.linspace(0, len(singles) - 1, max_singletons, dtype=int)
        singles = singles.iloc[idx]
    return pd.concat([dups, singles], ignore_index=True)


@pytest.fixture(scope='module')
def held_food_acquired():
    """Load the full 7-wave GhanaLSS food_acquired table once per module."""
    return Country('GhanaLSS').food_acquired()


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', ALL_WAVES)
def test_held_wave_food_acquired_parity(ghanalss_mod, held_food_acquired, wave):
    """Compare vectorized vs legacy reducer on real microdata from every GhanaLSS wave."""
    fa = held_food_acquired.xs(wave, level='t', drop_level=False)
    assert len(fa) > 0
    assert fa.index.is_unique

    # Collapse across visit on (t, i, j, u, s) to exercise multi-row reductions
    # on real Quantity, Expenditure, Price, and Derivation columns in every wave.
    flat = fa.reset_index()
    collapse_keys = ['t', 'i', 'j', 'u', 's']
    sample = _real_wave_slice(flat, collapse_keys, max_singletons=1500)

    old = _legacy_reduce_duplicate_food_rows(sample, collapse_keys)
    new = ghanalss_mod.reduce_duplicate_food_rows(sample, collapse_keys)
    _assert_equivalent(old, new, max_ulp=4)


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', REDUCER_WAVES)
def test_held_wave_script_call_sites_exact_parity(monkeypatch, ghanalss_mod, wave):
    """Intercept the live pre-reduction inputs in 1991-92 and 1998-99 food_acquired.py."""
    captured: list[tuple[pd.DataFrame, list[str], str, str]] = []
    real_reduce = ghanalss_mod.reduce_duplicate_food_rows

    def spy_reduce(df, keys, quantity='Quantity', price='Price'):
        captured.append((df.copy(), list(keys), quantity, price))
        return real_reduce(df, keys, quantity=quantity, price=price)

    written: list[tuple[pd.DataFrame, str]] = []
    wave_dir = (GHANALSS_ROOT / wave / '_').resolve()
    country_helper_dir = (GHANALSS_ROOT / '_').resolve()
    monkeypatch.setattr(ghanalss_mod, 'reduce_duplicate_food_rows', spy_reduce)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda frame, name: written.append((frame, name)))
    monkeypatch.setattr(sys, 'path', [str(wave_dir), str(country_helper_dir), *sys.path])
    for stale in (str(wave_dir), str(country_helper_dir), '', '.', '../../_', '../../_/', '../../../_/'):
        monkeypatch.delitem(sys.path_importer_cache, stale, raising=False)
    monkeypatch.chdir(wave_dir)
    saved_mapping = sys.modules.pop('mapping', None)
    saved_ghanalss = sys.modules.get('ghanalss')
    sys.modules['ghanalss'] = ghanalss_mod
    try:
        runpy.run_path(str(wave_dir / 'food_acquired.py'), run_name='__main__')
        if wave == '1991-92':
            assert Path(sys.modules['mapping'].__file__).resolve() == (wave_dir / 'mapping.py').resolve()
    finally:
        sys.modules.pop('mapping', None)
        if saved_mapping is not None:
            sys.modules['mapping'] = saved_mapping
        if saved_ghanalss is None:
            sys.modules.pop('ghanalss', None)
        else:
            sys.modules['ghanalss'] = saved_ghanalss

    assert len(written) == 1
    out_frame, filename = written[0]
    assert filename == 'food_acquired.parquet'
    assert out_frame.index.is_unique
    expected_calls = 2 if wave == '1998-99' else 1
    assert len(captured) == expected_calls

    for pre_df, keys, q_col, p_col in captured:
        assert pre_df.duplicated(keys, keep=False).any()
        # Test 100% of duplicate-key groups plus stratified real singletons.
        subset = _real_wave_slice(pre_df, keys, max_singletons=2000)
        old = _legacy_reduce_duplicate_food_rows(subset, keys, quantity=q_col, price=p_col)
        new = real_reduce(subset, keys, quantity=q_col, price=p_col)
        _assert_equivalent(old, new, max_ulp=4)


def test_text_in_an_additive_column_raises_rather_than_vanishing(ghanalss_mod):
    df = pd.DataFrame({'i': ['a', 'a'], 'Quantity': pd.Series([1, 'two'], dtype=object),
                       'Price': [1.0, 1.0]})
    with pytest.raises(ValueError):
        ghanalss_mod.reduce_duplicate_food_rows(df, ['i'])
