"""GH #2184: people_last7days work flags are Boolean in every country.

Nigeria built farm_work / SOB_work / wage_work / working_age as float 0/1
(its data_scheme.yml says float) while twelve countries serve them Boolean,
so a Feature() stack held Python bools beside floats in an object column and
a parquet write failed (``ArrowInvalid: Could not convert 0.0 with type
float: tried to convert to boolean``).  The four flags are now canonical
``bool`` in data_info.yml (the #2031 ruling: type at the source), and the
canonical cast in ``_finalize_result`` wins over Nigeria's float.
``_enforce_canonical_dtypes`` swallows a failed cast, so the served dtype is
asserted here rather than assumed.
"""
from __future__ import annotations

import io

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from lsms_library.country import _enforce_canonical_dtypes, _load_canonical_dtypes

FLAGS = ['farm_work', 'SOB_work', 'wage_work', 'working_age']


def test_the_four_flags_are_declared_bool_and_optional():
    declared = _load_canonical_dtypes()['people_last7days']
    assert {f: declared.get(f) for f in FLAGS} == dict.fromkeys(FLAGS, 'bool')


def _country(name, values, dtype):
    idx = pd.MultiIndex.from_arrays(
        [[name] * len(values), ['w'] * len(values), [str(k) for k in range(len(values))]],
        names=['country', 't', 'i'])
    return pd.DataFrame({f: pd.Series(values, dtype=dtype).to_numpy() for f in FLAGS},
                        index=idx).astype({f: dtype for f in FLAGS})


def test_a_float_country_cast_at_the_source_stacks_and_serializes():
    nigeria = _country('Nigeria', [0.0, 1.0, np.nan, 1.0], 'Float64')
    mali = _country('Mali', [True, False, pd.NA, True], 'boolean')
    # Before: the stack is object, with bools beside floats, and Arrow refuses it.
    mixed = pd.concat([mali, nigeria])
    assert mixed['farm_work'].dtype == object
    with pytest.raises(pa.ArrowInvalid):
        pa.Table.from_pandas(mixed, preserve_index=False)
    # After: the canonical cast runs per country, before the stack.
    for frame in (nigeria, mali):
        _enforce_canonical_dtypes(frame, 'people_last7days')
        for f in FLAGS:
            assert frame[f].dtype == pd.BooleanDtype(), (f, frame[f].dtype)
    stacked = pd.concat([mali, nigeria])
    assert all(stacked[f].dtype == pd.BooleanDtype() for f in FLAGS)
    buf = io.BytesIO()
    pq.write_table(pa.Table.from_pandas(stacked, preserve_index=True), buf)
    back = pq.read_table(io.BytesIO(buf.getvalue())).to_pandas()
    pd.testing.assert_frame_equal(back, stacked)
    # Values: 0 -> False, 1 -> True, and an unknown stays unknown.
    assert nigeria['farm_work'].tolist()[:2] == [False, True]
    assert pd.isna(nigeria['farm_work'].iloc[2])


def test_a_value_other_than_zero_or_one_is_not_silently_a_flag():
    """`_coerce_to_boolean` refuses 2.0; the swallowed failure leaves the column
    unconverted, which the per-country dtype assertion below would catch."""
    frame = _country('X', [0.0, 2.0], 'float64')
    _enforce_canonical_dtypes(frame, 'people_last7days')
    assert frame['farm_work'].dtype != pd.BooleanDtype()


#: Every ISA country whose people_last7days serves the flags (Uganda since
#: GH #2183).  Each must come back boolean, or the Feature stack is object
#: again; a failed cast is swallowed by _enforce_canonical_dtypes, so it is
#: asserted.
ISA_FLAG_COUNTRIES = ['Burkina_Faso', 'Ethiopia', 'Malawi', 'Mali', 'Niger',
                      'Nigeria', 'Tanzania', 'Uganda']


@pytest.mark.requires_s3
@pytest.mark.parametrize('country', ISA_FLAG_COUNTRIES)
def test_served_flags_are_boolean(country):
    import lsms_library as ll
    df = ll.Country(country).people_last7days()
    served = [f for f in FLAGS if f in df.columns]
    assert served, country
    for f in served:
        assert df[f].dtype == pd.BooleanDtype(), (country, f, df[f].dtype)
