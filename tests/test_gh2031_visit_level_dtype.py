"""GH #2031 (iii): the declared-int ``visit`` level is served as int64, cold and warm.

``data_info.yml`` declares ``visit: type: int`` on ``interview_date`` and
``food_acquired``.  A cold ``interview_date`` read used to serve the level as
nullable ``Int64`` (``local_tools.melt_visit_intervals`` builds it so) and the
warm read, through the parquet round trip, as ``int64``.
``country._cast_declared_int_levels`` now serves the warm form on every read,
losslessly: a level with a missing value keeps ``Int64``, and no string,
object or float level is reinterpreted (the ``visit`` note in
``data_info.yml``: a silent coercion of a declared index level is a deferred
deletion).
"""
from __future__ import annotations

import ast
import inspect
import textwrap

import numpy as np
import pandas as pd
import pytest

from lsms_library import country as country_mod
from lsms_library.country import _cast_declared_int_levels


def _frame(visit, *, names=('t', 'v', 'i', 'visit')):
    n = len(visit)
    idx = pd.MultiIndex.from_arrays(
        [['2018-19'] * n, ['1'] * n, [str(k) for k in range(n)], visit], names=names)
    df = pd.DataFrame({'Int_t': pd.to_datetime(['2018-10-01'] * n)}, index=idx)
    df.attrs['id_converted'] = True
    return df


def _level(df, name='visit'):
    return df.index.get_level_values(name)


def test_nullable_int_level_is_served_int64_with_values_and_attrs_unchanged():
    df = _frame(pd.array([1, 2, 1, 2], dtype='Int64'))
    out = _cast_declared_int_levels(df, 'interview_date')
    assert _level(out).dtype == np.dtype('int64')
    assert _level(out).tolist() == [1, 2, 1, 2]
    assert out.attrs == {'id_converted': True}
    pd.testing.assert_frame_equal(out, df, check_index_type=False)
    # The input frame is not modified.
    assert _level(df).dtype == pd.Int64Dtype()


def test_food_acquired_visit_is_declared_too():
    df = _frame(pd.array([2, 3], dtype='Int64'))
    assert _level(_cast_declared_int_levels(df, 'food_acquired')).dtype == np.dtype('int64')


def test_a_missing_visit_keeps_the_nullable_type():
    df = _frame(pd.array([1, pd.NA, 2], dtype='Int64'))
    out = _cast_declared_int_levels(df, 'interview_date')
    assert _level(out).dtype == pd.Int64Dtype()
    assert out is df


@pytest.mark.parametrize('values', [
    pd.array(['1', '2'], dtype='string'),
    pd.Index(['since last visit', 2], dtype=object),
    pd.Index([1.0, 2.0]),
    pd.Index([1, 2], dtype='int64'),
], ids=['string', 'mixed-object', 'float', 'already-int64'])
def test_no_other_level_is_reinterpreted(values):
    df = _frame(values)
    out = _cast_declared_int_levels(df, 'interview_date')
    assert out is df
    assert _level(out).dtype == _level(df).dtype


def test_an_undeclared_table_or_level_is_untouched():
    df = _frame(pd.array([1, 2], dtype='Int64'))
    assert _cast_declared_int_levels(df, 'household_roster') is df
    other = _frame(pd.array([1, 2], dtype='Int64'), names=('t', 'v', 'i', 'round'))
    assert _cast_declared_int_levels(other, 'interview_date') is other


def test_a_single_level_index_is_cast():
    df = pd.DataFrame({'x': [1.0, 2.0]},
                      index=pd.Index(pd.array([1, 2], dtype='Int64'), name='visit'))
    assert _cast_declared_int_levels(df, 'interview_date').index.dtype == np.dtype('int64')


def test_finalize_result_applies_it_after_the_canonical_dtypes():
    """The read path calls it, once, right after `_enforce_canonical_dtypes`."""
    src = textwrap.dedent(inspect.getsource(country_mod.Country._finalize_result))
    calls = [n.func.id if isinstance(n.func, ast.Name) else getattr(n.func, 'attr', None)
             for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Call)]
    assert calls.count('_cast_declared_int_levels') == 1
    assert src.index('_enforce_canonical_dtypes(df, method_name') < src.index(
        '_cast_declared_int_levels(df, method_name)')


def test_it_is_read_path_only():
    """In no build fingerprint: `_finalize_result` is excluded from the closure
    walk, and nothing else in the package calls the helper."""
    from pathlib import Path
    from lsms_library import _build_registry
    assert 'lsms_library.country.Country._finalize_result' in _build_registry._EXCLUDED_CALLABLES
    root = Path(country_mod.__file__).parent
    callers = [p for p in root.rglob('*.py')
               if '_cast_declared_int_levels(' in p.read_text(encoding='utf-8')]
    assert callers == [Path(country_mod.__file__)]
    assert Path(country_mod.__file__).read_text(encoding='utf-8').count(
        '_cast_declared_int_levels(') == 2   # the definition and the one call
