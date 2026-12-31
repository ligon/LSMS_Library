"""Warn on the uncertain Niger group, including pooled yields (#2592)."""
import warnings

import pandas as pd
import pytest

from lsms_library.transformations import yield_kg


def _frames(groups, *, countries=None, waves=None, plots=None):
    n = len(groups)
    keys = {'t': waves or ['2021-22'] * n, 'i': ['hh'] * n,
            'plot_id': plots or [f'1_{i}' for i in range(n)]}
    if countries is not None:
        keys = {'country': countries, **keys}
    pf = pd.DataFrame(dict(keys, Area=2.)).set_index(list(keys))
    keys.update(j=['Millet'] * n, u=['Kg'] * n)
    cp = pd.DataFrame(dict(keys, Quantity=10.)).set_index(list(keys))
    cp['FieldworkGroup'] = pd.array(groups, dtype='Int64')
    cp.attrs['country'] = pf.attrs['country'] = 'Niger'
    return cp, pf


@pytest.mark.parametrize('on', ['parcel', 'plot'])
@pytest.mark.parametrize('pooled', [False, True])
def test_warning_once_preserves_yields_and_input(on, pooled):
    countries = ['Togo', 'Niger', 'Niger'] if pooled else None
    cp, pf = _frames([None, 1, 1], countries=countries)
    before = cp.copy(deep=True)
    with warnings.catch_warnings():
        warnings.simplefilter('error', RuntimeWarning)
        reference = yield_kg(cp.drop(columns='FieldworkGroup'), pf, on=on)
    with pytest.warns(RuntimeWarning, match=r'Niger.*2021.22.*group 1.*16A.*16C') as record:
        result = yield_kg(cp, pf, on=on)
    assert len(record) == 1
    assert record[0].filename == __file__
    pd.testing.assert_frame_equal(cp, before)
    pd.testing.assert_frame_equal(result, reference)
    assert result.attrs == reference.attrs
    assert result['Yield_kg'].tolist() == [5., 5., 5.]


@pytest.mark.parametrize('kwargs,groups', [
    ({}, [None, 2]),
    ({'waves': ['2018-19', '2021-22']}, [1, 2]),
    ({'countries': ['Niger', 'Togo']}, [2, 1]),
    ({'countries': ['Nigeria', 'Nigeria']}, [1, 1]),
    ({'plots': ['Farm-level', '1_2']}, [1, 2]),
    ({'plots': ['unknown_plot', '1_2']}, [1, 2]),
])
def test_no_warning_for_unrelated_rows_even_with_stale_attr(kwargs, groups):
    cp, pf = _frames(groups, **kwargs)
    with warnings.catch_warnings():
        warnings.simplefilter('error', RuntimeWarning)
        yield_kg(cp, pf)


def test_row_country_column_wins_over_unrelated_attr():
    cp, pf = _frames([1, 2], countries=['Niger', 'Togo'])
    cp, pf = (frame.reset_index('country') for frame in (cp, pf))
    cp.attrs['country'] = pf.attrs['country'] = 'Togo'
    with pytest.warns(RuntimeWarning, match='16A.*16C'):
        yield_kg(cp, pf)
