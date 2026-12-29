"""GH #2031 (i): household_roster.MonthsSpent is a canonical float.

It was undeclared, so each country served its own dtype and Mali served an
object column (text from 2014-15, floats from 2017-18, ints from 2018-19) that
a cached read turned into text.  Declared ``type: float`` (``optional``) in
``data_info.yml`` by ruling (2026-12-21, "type at the source"); a census of
the 14 countries serving it found no value ``pd.to_numeric`` would blank.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

from lsms_library.country import _enforce_canonical_dtypes, _load_canonical_dtypes


def test_declared_float_and_optional():
    import yaml
    from importlib.resources import files
    info = yaml.safe_load((files('lsms_library') / 'data_info.yml').read_text(encoding='utf-8'))
    entry = info['Columns']['household_roster']['MonthsSpent']
    assert entry['type'] == 'float' and entry.get('optional') is True
    assert not entry.get('required')
    assert _load_canonical_dtypes()['household_roster']['MonthsSpent'] == 'float'


@pytest.mark.parametrize('values', [
    pd.Series(['12', 3.0, 0, None, '6'], dtype=object),          # Mali's mixed build
    pd.Series(['12', '3.0', '0', pd.NA, '6'], dtype='string'),    # its cached read
    pd.Series([12, 3, 0, 9, 6], dtype='int8'),                   # India, Serbia
    pd.Series([12.0, 3.0, 0.0, np.nan, 6.0], dtype='float32'),   # Serbia and Montenegro
    pd.Series([12, 3, 0, pd.NA, 6], dtype='Int64'),              # Guinea-Bissau
], ids=['object', 'string', 'int8', 'float32', 'Int64'])
def test_every_served_form_becomes_the_same_float64_values(values):
    df = pd.DataFrame({'MonthsSpent': values, 'Sex': 'M'})
    _enforce_canonical_dtypes(df, 'household_roster')
    assert df['MonthsSpent'].dtype == pd.Float64Dtype()
    got = df['MonthsSpent'].tolist()
    assert got[:3] == [12.0, 3.0, 0.0] and got[4] == 6.0
    assert pd.isna(got[3]) == pd.isna(values.iloc[3])


@pytest.mark.requires_s3
def test_mali_roster_serves_float64_months():
    import lsms_library as ll
    s = ll.Country('Mali').household_roster()['MonthsSpent']
    assert s.dtype == pd.Float64Dtype()
    assert s.notna().sum() > 0 and s.dropna().between(0, 12).all()
