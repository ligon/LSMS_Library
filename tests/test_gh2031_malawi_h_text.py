"""GH #2031 (ii): Malawi's nine native Module H answers are text in every wave.

2010-11 and 2013-14 record them as text (codes such as 'N03', blank text);
2016-17 and 2019-20 as numbers.  Concatenated, one column held strings and
floats: a fresh build served it as an object column and a cached read as text,
because ``local_tools.to_parquet`` writes a mixed object column as text.  The
producer (``malawi._seed_acquisition_block``) now serves the cached form in
every wave, so a fresh build and a cached read agree (ruling 2026-12-21, "type
at the source").
"""
from __future__ import annotations

import importlib.util
import os

import numpy as np
import pandas as pd
import pytest

from lsms_library.local_tools import to_parquet
from lsms_library.paths import countries_root

NINE = {'ag_h06a', 'ag_h06b', 'ag_h14a', 'ag_h14b', 'ag_h15',
        'ag_h23', 'ag_h25', 'ag_h39a', 'ag_h39b'}


@pytest.fixture(scope='module')
def mw():
    spec = importlib.util.spec_from_file_location(
        'malawi_2031_h_text', countries_root() / 'Malawi' / '_' / 'malawi.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_the_declared_columns_are_the_nine_the_cache_changed(mw):
    assert set(mw._H_TEXT_ACROSS_WAVES) == NINE


def test_recorded_text_keeps_text_blanks_and_missing(mw):
    text = pd.Series(['N03', '', 'N01', np.nan], dtype='str')
    numbers = pd.Series([3.0, np.nan, 12.0, 0.5])
    got_text, got_numbers = mw._as_recorded_text(text), mw._as_recorded_text(numbers)
    assert got_text.dtype == pd.StringDtype('pyarrow')
    assert got_numbers.dtype == pd.StringDtype('pyarrow')
    assert got_text.tolist()[:3] == ['N03', '', 'N01'] and pd.isna(got_text.iloc[3])
    assert got_numbers.tolist()[0] == '3.0' and got_numbers.tolist()[2:] == ['12.0', '0.5']
    assert pd.isna(got_numbers.iloc[1])


def _wave(t, values):
    idx = pd.MultiIndex.from_arrays([[t] * len(values), [f'{t}-{k}' for k in range(len(values))]],
                                    names=['t', 'i'])
    return pd.DataFrame({'ag_h06a': values, 'ag_h07a': np.arange(len(values), dtype=float)},
                        index=idx)


def test_the_served_form_is_what_the_cache_wrote(mw, tmp_path):
    """Per-wave text, concatenated, equals the cached read of the old mixed column."""
    old = [_wave('2010-11', pd.Series(['N03', '', 'N01'], dtype='str')),
           _wave('2016-17', pd.Series([3.0, np.nan, 1e16]))]
    mixed = pd.concat(old)
    assert mixed['ag_h06a'].dtype == object          # the fresh build, before
    cached = to_parquet(mixed, os.fspath(tmp_path / 'x.parquet'), absolute_path=True)
    cached = pd.read_parquet(tmp_path / 'x.parquet')
    new = pd.concat([w.assign(ag_h06a=mw._as_recorded_text(w['ag_h06a'])) for w in old])
    pd.testing.assert_series_equal(new['ag_h06a'], cached['ag_h06a'], check_exact=True)
    # A column of one type in every wave is not part of the cast.
    pd.testing.assert_series_equal(new['ag_h07a'], mixed['ag_h07a'])
    # And the new form survives its own round trip unchanged.
    to_parquet(new, os.fspath(tmp_path / 'y.parquet'), absolute_path=True)
    pd.testing.assert_series_equal(pd.read_parquet(tmp_path / 'y.parquet')['ag_h06a'],
                                   new['ag_h06a'], check_exact=True)


def _hframe():
    d = pd.DataFrame({'hhid': ['h1', 'h2'], 'ag_h0b': [1, 1], 'ag_h0c': [1, 1],
                      'crop_code': [1, 1], 'ag_h05': [1, 1],
                      'ag_h16a': [2.0, 3.0], 'ag_h16b': [2, 2], 'ag_h19': [10.0, 20.0],
                      'ag_h26a': [np.nan, np.nan], 'ag_h26b': [np.nan, np.nan],
                      'ag_h29': [np.nan, np.nan],
                      'ag_h38a': [1.0, np.nan], 'ag_h38b': [2, np.nan], 'ag_h37': [1, np.nan],
                      'ag_h36a': [np.nan, np.nan], 'ag_h36b': [np.nan, np.nan],
                      'ag_h34': [np.nan, np.nan], 'ag_h35': ['', ''],
                      'ag_h39a': [4.0, np.nan], 'ag_h15': ['N03', ''], 'ag_h24': [5.0, 6.0]})
    return d


def test_the_producer_serves_text_for_the_nine_only(mw):
    s = next(s for s in mw._SEED_LINE_SOURCES['2013-14'] if s['half'] == 'single')
    ref = mw._seed_source_reference(countries_root() / 'Malawi' / '2013-14' / s['h'])
    got = mw._seed_acquisition_block(_hframe(), t='2013-14', source_half='single',
                                     source_ref=ref, row_positions=[0, 1])
    assert len(got)
    for col in NINE & set(got.columns):
        assert got[col].dtype == pd.StringDtype('pyarrow'), col
    first = got.xs('h1', level='i').iloc[0]
    assert first['ag_h39a'] == '4.0' and first['ag_h15'] == 'N03'
    assert got['ag_h24'].dtype == np.dtype('float64')      # one type in every wave


@pytest.mark.requires_s3
def test_country_plot_inputs_serves_text_for_the_nine():
    import lsms_library as ll
    df = ll.Country('Malawi').plot_inputs()
    for col in NINE:
        assert df[col].dtype == pd.StringDtype('pyarrow'), (col, df[col].dtype)
