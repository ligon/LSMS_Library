"""GH #2149 -- Uganda's code helpers no longer call is_categorical_dtype.

``pd.api.types.is_categorical_dtype`` is deprecated (``Pandas4Warning`` under
pandas 3).  ``_map_codes`` and ``_to_int_code`` now test
``isinstance(series.dtype, pd.CategoricalDtype)``; ``_map_codes`` keeps its
separate object branch.  Run with every warning an error, so a deprecated call
fails here rather than scrolling past in a build log.
"""
from __future__ import annotations

import ast
import warnings
from pathlib import Path

import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug


def _strict(fn, *args):
    with warnings.catch_warnings():
        warnings.simplefilter('error')
        return fn(*args)


def test_no_helper_calls_the_deprecated_predicate():
    tree = ast.parse(Path(ug.__file__).read_text())
    calls = [n.lineno for n in ast.walk(tree)
             if isinstance(n, ast.Attribute) and n.attr == 'is_categorical_dtype']
    assert calls == []


@pytest.mark.parametrize('series, expected', [
    (pd.Series([1, None, 2], dtype='category'), [1, pd.NA, 2]),       # coded categorical
    (pd.Series([1.0, None, 2.0]), [1, pd.NA, 2]),                      # numeric with missing
    (pd.Series(['1', 'x', None], dtype='category'), [1, pd.NA, pd.NA]),  # labelled categorical
])
def test_to_int_code_preserves_codes_without_warnings(series, expected):
    got = _strict(ug._to_int_code, series)
    assert str(got.dtype) == 'Int64'
    assert [None if pd.isna(v) else int(v) for v in got] \
        == [None if pd.isna(v) else v for v in expected]


def test_map_codes_numeric_and_missing_without_warnings():
    got = _strict(ug._map_codes, pd.Series([1, 2, None]), {1: 'one', 2: 'two'})
    assert got.tolist()[:2] == ['one', 'two'] and pd.isna(got.iloc[2])


@pytest.mark.parametrize('series', [
    pd.Series(['Owned', 'Rented'], dtype='category'),
    pd.Series(['Owned', 'Rented'], dtype=object),
])
def test_map_codes_still_refuses_labels_without_warnings(series):
    with pytest.raises(TypeError, match='numeric Series'):
        _strict(ug._map_codes, series, {1: 'one'})
