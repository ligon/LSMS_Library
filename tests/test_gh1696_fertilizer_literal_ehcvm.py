"""`fertilizer_rate(on='parcel')` joins the EHCVM field_parcel key whole (GH #1696).

Ruling @ligon 2026-12-11 (R17 a, "defaults"): add Mali, Niger and Burkina_Faso
to `fertilizer_rate`'s literal land-key list, following #1460's yield precedent
(`_YIELD_LITERAL_LAND_COUNTRIES`).  Their s16a parcel inputs carry
`plot_features`' own `{s16aq02}_{s16aq03}` key; the default used to cut the
area side at its first `_`, so it joined nothing and only `on='plot'` served a
rate.  Invented frames only, modelled on `test_gh1110_fertilizer_land_keys.py`.
"""
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library.transformations import (
    PlotGrainMismatchWarning,
    _FERTILIZER_LITERAL_LAND_COUNTRIES,
    _YIELD_LITERAL_LAND_COUNTRIES,
    fertilizer_rate,
)

ADDED = ['Burkina_Faso', 'Mali', 'Niger']
#: EHCVM countries on the yield list but NOT ruled for fertilizer (or held).
NOT_ROUTED = ['Benin', 'CotedIvoire', 'Guinea-Bissau', 'Senegal', 'Togo']


def _frames(country, *, labelled=False, attrs=True):
    """Two parcels of field 1 and one of field 2, plus a household s16b row."""
    keys = ['1_1', '1_2', '2_1']
    rows = [('2018-19', 'h', k, 'Urea', '(not crop-specific)', 'Kilogramme', q)
            for k, q in zip(keys, [10., 20., 30.])]
    rows.append(('2018-19', 'h', 'Farm-level', 'Urea', '(not crop-specific)', 'Kilogramme', 99.))
    pi = pd.DataFrame(rows, columns=['t', 'i', 'plot_id', 'input', 'j', 'u', 'Quantity']
                      ).set_index(['t', 'i', 'plot_id', 'input', 'j', 'u'])
    pf = pd.DataFrame({'t': ['2018-19'] * 3, 'i': ['h'] * 3, 'plot_id': keys,
                       'Area': [2., 4., 10.]}).set_index(['t', 'i', 'plot_id'])
    if labelled:
        pi = pd.concat({country: pi}, names=['country'])
        pf = pd.concat({country: pf}, names=['country'])
    elif attrs:
        pi.attrs['country'] = pf.attrs['country'] = country
    return pi, pf


def test_the_list_is_the_ruled_one():
    assert _FERTILIZER_LITERAL_LAND_COUNTRIES == frozenset(
        {'Ethiopia', 'Malawi', 'Burkina_Faso', 'Mali', 'Niger'})
    # The yield list is wider; the fertilizer list never borrows from it.
    assert _FERTILIZER_LITERAL_LAND_COUNTRIES < _YIELD_LITERAL_LAND_COUNTRIES
    assert not set(NOT_ROUTED) & _FERTILIZER_LITERAL_LAND_COUNTRIES


@pytest.mark.parametrize('country', ADDED)
@pytest.mark.parametrize('labelled', [False, True])
@pytest.mark.parametrize('nutrient,share', [('product', 1.), ('N', .46)])
def test_default_is_the_plot_grain_under_the_parcel_name(country, labelled, nutrient, share):
    pi, pf = _frames(country, labelled=labelled)
    before_pi, before_pf = pi.copy(deep=True), pf.copy(deep=True)
    with warnings.catch_warnings():
        warnings.simplefilter('error', PlotGrainMismatchWarning)
        got = fertilizer_rate(pi, pf, nutrient=nutrient)
    literal = fertilizer_rate(pi, pf, nutrient=nutrient, on='plot').rename_axis(
        index={'plot_id': 'parcel'})
    pd.testing.assert_frame_equal(got, literal, check_exact=True)
    np.testing.assert_allclose(got.iloc[:, 0].to_numpy(),
                               [10. * share / 2., 20. * share / 4., 30. * share / 10.])
    # No area is pooled to the field: '1_1' and '1_2' keep their own areas.
    assert list(got.index.get_level_values('parcel')) == ['1_1', '1_2', '2_1']
    # The household s16b row has no land key and gets no rate.
    assert 'Farm-level' not in got.index.get_level_values('parcel')
    pd.testing.assert_frame_equal(pi, before_pi)
    pd.testing.assert_frame_equal(pf, before_pf)


@pytest.mark.parametrize('country', NOT_ROUTED)
def test_countries_the_ruling_did_not_cover_keep_the_legacy_route(country):
    pi, pf = _frames(country)
    with pytest.warns(PlotGrainMismatchWarning, match='NO value in common'):
        assert fertilizer_rate(pi, pf).empty


@pytest.mark.parametrize('metadata', ['absent', 'one_sided', 'mismatch'])
def test_without_paired_provenance_the_legacy_route_stays(metadata):
    """No recovery is inferred from the key's shape (GH #1485, R19 a)."""
    pi, pf = _frames('Mali')
    if metadata == 'absent':
        pi.attrs.clear(); pf.attrs.clear()
    elif metadata == 'one_sided':
        pf.attrs.clear()
    else:
        pf.attrs['country'] = 'Niger'
    with pytest.warns(PlotGrainMismatchWarning, match="on='plot'"):
        assert fertilizer_rate(pi, pf).empty
    # The explicit literal join is the documented remedy.
    assert len(fertilizer_rate(pi, pf, on='plot')) == 3


def test_a_label_outranks_a_stale_scalar_attr():
    pi, pf = _frames('Mali', labelled=True)
    pi.attrs['country'] = pf.attrs['country'] = 'Uganda'
    assert len(fertilizer_rate(pi, pf)) == 3
    pi, pf = _frames('Mali', labelled=True)
    pi = pi.rename(index={'Mali': 'Senegal'}, level='country')
    pf = pf.rename(index={'Mali': 'Senegal'}, level='country')
    pi.attrs['country'] = pf.attrs['country'] = 'Mali'
    with pytest.warns(PlotGrainMismatchWarning):
        assert fertilizer_rate(pi, pf).empty


def test_one_pool_keeps_each_countrys_route():
    """Mali and Niger literal, Senegal legacy, Uganda's bridge intact."""
    frames = {c: _frames(c, labelled=True) for c in ['Mali', 'Niger', 'Senegal']}
    ug_pi, ug_pf = _frames('Uganda', labelled=True)
    ug_pi = ug_pi.iloc[:1].rename(index={'1_1': 'h-1-2'}, level='plot_id')
    ug_pf = ug_pf.iloc[:1].rename(index={'1_1': '1_A'}, level='plot_id')
    pi = pd.concat([f[0] for f in frames.values()] + [ug_pi])
    pf = pd.concat([f[1] for f in frames.values()] + [ug_pf]).iloc[::-1]
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter('always')
        got = fertilizer_rate(pi, pf, nutrient='product')
    assert sorted(set(got.index.get_level_values('country'))) == ['Mali', 'Niger', 'Uganda']
    assert got.loc[('Uganda', '2018-19', 'h', '1')].iloc[0] == 5.
    for country in ['Mali', 'Niger']:
        expected = fertilizer_rate(*_frames(country), nutrient='product', on='plot')
        pd.testing.assert_frame_equal(
            got.xs(country, level='country'),
            expected.rename_axis(index={'plot_id': 'parcel'}), check_exact=True)
    # Senegal's whole cell is named, not silently dropped.
    assert any('Senegal' in str(w.message) for w in caught
               if issubclass(w.category, PlotGrainMismatchWarning))
