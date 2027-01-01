"""Warn on the uncertain Niger group, including pooled yields (#2592)."""
import importlib.util
import runpy
import sys
import warnings

import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root
from lsms_library.transformations import (
    PlotGrainMismatchWarning, harvest_kg_factors, sold_kg_factors, yield_kg,
)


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
    countries = ['Mali', 'Niger', 'Niger'] if pooled else None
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
    ({'countries': ['Niger', 'Mali']}, [2, 1]),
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
    cp, pf = _frames([1, 2], countries=['Niger', 'Mali'])
    cp, pf = (frame.reset_index('country') for frame in (cp, pf))
    cp.attrs['country'] = pf.attrs['country'] = 'Togo'
    with pytest.warns(RuntimeWarning, match='16A.*16C'):
        yield_kg(cp, pf)


def _check_warning(crop, area, on, expected):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        result = yield_kg(crop, area, on=on)
    flagged = [w for w in seen if w.category is RuntimeWarning and '16A' in str(w.message)
               and '16C' in str(w.message)]
    assert len(flagged) == int(expected)
    return result


@pytest.mark.parametrize('on', ['plot', 'parcel'])
@pytest.mark.parametrize('carrier', ['attrs', 'country', 'column'])
@pytest.mark.parametrize('first', ['1_1', 'unknown_plot', 'Farm-level', None])
def test_plot_alias_and_conflicting_column(on, carrier, first):
    countries = None if carrier == 'attrs' else ['Niger', 'Niger']
    crop, area = _frames([1, 2], countries=countries, plots=[first, '1_2'])
    if carrier == 'column':
        crop, area = (df.reset_index('country') for df in (crop, area))
    expected = first == '1_1'
    reference = _check_warning(crop, area, on, expected)
    crop = crop.rename_axis(index={'plot_id': 'plot'})
    # The unrelated column gives exactly the opposite answer.
    crop['plot_id'] = 'Farm-level' if expected else '1_1'
    result = _check_warning(crop, area, on, expected)
    pd.testing.assert_frame_equal(result, reference, check_exact=True)
    assert result.attrs == reference.attrs


def _token(file='s16c_me_ner2021.dta', digest='a' * 64, position='0'):
    return f'row:dvc:{file}:{digest}:{position}'


@pytest.mark.parametrize('on', ['plot', 'parcel'])
@pytest.mark.parametrize('groups,copy,expected', [
    ([1, 2], ['1', 2], True),
    ([2, 2], [2, 2], False),
    ([1, 2], [2, 1], False),
    ([1, 1], [None, 1], True),
    ([1, 2], [True, 2], False),
    ([1, 2], [b'1', 2], False),
])
def test_appended_flag_block_keeps_calculable_yields(on, groups, copy, expected):
    crop, area = _frames(groups)
    reference = _check_warning(crop, area, on, 1 in groups)
    flags = pd.DataFrame({'FieldworkGroup': copy, 'SharesOver100': False},
                         index=crop.index)
    both = pd.concat([crop, flags], axis=1)
    both.attrs.update(crop.attrs)
    after = _check_warning(both, area, on, expected)
    pd.testing.assert_frame_equal(after, reference, check_exact=True)
    assert after.attrs == reference.attrs


@pytest.mark.parametrize('on', ['plot', 'parcel'])
@pytest.mark.parametrize('group,duplicate,expected', [
    (1, _token(), True), (1, _token(position='1'), False),
    (1, None, False), (2, _token(), False),
])
def test_repeated_anonymous_origin_only_warns_on_agreement(on, group, duplicate, expected):
    crop, area = _frames([group])
    crop.attrs.clear()
    crop = crop.set_index(pd.Index([_token()], name='production_obs'), append=True)
    reference = _check_warning(crop, area, on, group == 1)
    both = crop.set_index(pd.Index([duplicate], name='production_obs'), append=True)
    after = _check_warning(both, area, on, expected)
    pd.testing.assert_frame_equal(after, reference, check_exact=True)
    assert after.attrs == reference.attrs


@pytest.mark.parametrize('absent', [pd.NA, float('nan'), pd.NaT])
def test_absent_scalar_country_permits_warning_only_source_lookup(absent):
    crop, area = _frames([1])
    crop.attrs['country'] = absent
    crop = crop.assign(production_obs=_token()).set_index('production_obs', append=True)
    _check_warning(crop, area, 'plot', True)


@pytest.mark.parametrize('on', ['plot', 'parcel'])
@pytest.mark.parametrize('country,has_group,expected', [
    ('Niger', True, True), ('Niger', False, False), ('Mali', True, False),
])
@pytest.mark.parametrize('dtype', [object, 'string'])
def test_a_missing_unrelated_column_name_has_no_effect(
        on, country, has_group, expected, dtype):
    crop, area = _frames([1])
    crop.attrs['country'] = area.attrs['country'] = country
    if not has_group:
        crop = crop.drop(columns='FieldworkGroup')
    reference = _check_warning(crop, area, on, expected)
    crop['extra'] = 0
    crop.columns = pd.Index([*crop.columns[:-1], pd.NA], dtype=dtype)
    assert crop.columns[-1] is pd.NA
    after = _check_warning(crop, area, on, expected)
    pd.testing.assert_frame_equal(after, reference, check_exact=True)
    assert after.attrs == reference.attrs


@pytest.mark.parametrize('group', [True, b'1', pd.Timestamp(1), pd.Timedelta(1)])
def test_malformed_group_evidence_does_not_imply_exposure(group):
    crop, area = _frames([1])
    crop['FieldworkGroup'] = group
    _check_warning(crop, area, 'plot', False)


def test_blank_plot_code_is_not_an_identified_plot():
    crop, area = _frames([1, 2], plots=['   ', '1_2'])
    _check_warning(crop, area, 'plot', False)


@pytest.mark.parametrize('invalid', [
    None, 1, _token('s16c_me_mli2021.dta'), _token('s16d_me_ner2021.dta'),
    _token(digest='not-a-digest'), _token(position='-1'), _token(position='0:any'),
    _token(position='00'), _token().replace(':dvc:', ':raw:'), _token().encode(),
])
def test_anonymous_origin_requires_a_complete_coordinate_on_the_exposed_row(invalid):
    crop, area = _frames([1, 2])
    crop.attrs.clear()
    crop = crop.assign(production_obs=[invalid, _token()]).set_index('production_obs', append=True)
    _check_warning(crop, area, 'plot', False)


@pytest.mark.parametrize('on', ['plot', 'parcel'])
def test_anonymous_coordinates_require_the_original_index_and_wave(on):
    crop, area = _frames([1, 2])
    crop.attrs.clear()
    crop = crop.rename_axis(index={'plot_id': 'plot'})
    area = area.rename_axis(index={'plot_id': 'plot'})
    crop['production_obs'] = [_token(), None]
    _check_warning(crop, area, on, False)
    crop = crop.set_index('production_obs', append=True)
    _check_warning(crop, area, on, True)
    earlier = crop.rename(index={'2021-22': '2018-19'}, level='t')
    _check_warning(earlier, area, on, False)


@pytest.mark.parametrize('carrier', ['attrs', 'country', 'column'])
def test_country_identity_outranks_a_source_coordinate(carrier):
    countries = None if carrier == 'attrs' else ['Mali', 'Niger']
    crop, area = _frames([1, 2], countries=countries)
    if carrier == 'column':
        crop, area = (df.reset_index('country') for df in (crop, area))
    if carrier == 'attrs':
        crop.attrs['country'] = area.attrs['country'] = 'Mali'
    crop = crop.assign(production_obs=_token()).set_index('production_obs', append=True)
    _check_warning(crop, area, 'plot', False)


@pytest.fixture
def wave_crop(monkeypatch):
    """Run the 16C producer on invented examples, with no survey readers."""
    path = countries_root() / 'Niger'
    spec = importlib.util.spec_from_file_location('niger', path / '_' / 'niger.py')
    module = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, 'niger', module)
    monkeypatch.setattr(sys, 'path', list(sys.path))
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, 'i', lambda row: row['grappe'])
    monkeypatch.setattr(module, '_crop_maps', lambda: ({}, {}))
    monkeypatch.setattr(module, '_harmonized_codes', lambda table: {1: 'dry'})
    monkeypatch.setattr(local_tools, 'source_fingerprint', lambda path: f'dvc:{path.name}:' + 'a' * 64)

    def read(path, *, convert_categoricals):
        common = dict(grappe=['invented-a', 'invented-b', 'invented-c', 'invented-d'],
                      menage=1)
        if path == '../Data/s16c_me_ner2021.dta':
            return pd.DataFrame(dict(
                **common, s16cq02=1, s16cq03=1, s16cq04='Millet', s16cq07='Pure',
                s16cq11='Oui' if convert_categoricals else 1, vague=[2, 2, 2, 1],
                s16cq16a=[10., 20., 30., 40.], s16cq16b='Kg', s16cq16c=None, s16cq16d=1))
        assert path == '../Data/s16d_me_ner2021.dta'
        return pd.DataFrame(dict(**common, s16dq01='Millet', s16dq05a=1., s16dq05b='Kg',
                                 s16dq05c=None, s16dq05d=1, s16dq06=25.))

    saved = []
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, file: saved.append(df))
    runpy.run_path(str(path / '2021-22' / '_' / 'crop_production.py'))
    wave, = saved
    return wave


def test_wave_evidence_does_not_select_land_or_change_a_panel_walk(wave_crop):
    raw = wave_crop.loc[wave_crop.FieldworkGroup.eq(2)].copy()
    area = raw[['Quantity']].droplevel(['crop', 'u', 'condition', 'production_obs'])
    area = area.rename(columns={'Quantity': 'Area'}) / 5
    area.attrs.clear()
    # The raw key b is also a mapped key, for a different household.
    mapping = {'2021-22': {'invented-a': 'invented-b', 'invented-b': 'invented-z'}}
    panel_area = local_tools.id_walk(area.copy(), mapping, state='raw')
    panel_area.attrs['country'] = 'Niger'
    for other in (area, panel_area):
        with pytest.warns(PlotGrainMismatchWarning):
            assert yield_kg(raw, other).empty
    assert 'country' not in raw.attrs
    assert yield_kg(raw, area, on='plot').Yield_kg.tolist() == [5.] * 3
    walked = local_tools.id_walk(raw.copy(), mapping, state='raw')
    older = walked.rename(index={'2021-22': '2018-19'}, level='t')
    older.attrs = {'id_converted': True}
    ambiguous = pd.concat([older, walked.iloc[:1]])
    assert ambiguous.attrs['id_converted'] is True
    # Without the flag the surviving intermediate key is undecidable.
    ambiguous.attrs.clear()
    with pytest.raises(local_tools.IdWalkError, match='cannot be told'):
        local_tools.id_walk(ambiguous, mapping)
    walked.attrs['country'] = 'Niger'
    assert yield_kg(walked, panel_area).Yield_kg.tolist() == [5.] * 3


def test_direct_wave_warns_without_opting_into_unit_tables(wave_crop):
    area = wave_crop[['Quantity']].droplevel(['crop', 'u', 'condition', 'production_obs'])
    area = area.rename(columns={'Quantity': 'Area'}) / 5
    area.attrs.clear()
    for on in ('plot', 'parcel'):
        result = _check_warning(wave_crop, area, on, True)
        assert len(result) == (4 if on == 'plot' else 0)
    raw = wave_crop.loc[wave_crop.FieldworkGroup.eq(2)].rename(index={'Kg': 'TestTub'}, level='u')
    raw['Unit_sold'] = 'TestTub'
    tables = {'Niger': {'TestTub': 7.}, 'Mali': {'TestTub': 3.}}
    with pytest.warns(UserWarning, match='declared unit_kg'):
        harvest = harvest_kg_factors(raw, unit_kg=tables)
    with pytest.warns(UserWarning, match='declared unit_kg'):
        sold = sold_kg_factors(raw, unit_kg=tables)
    assert harvest.KgFactorSource.eq('none').all()
    assert sold.kg_per_sold_unit.isna().all()
    raw.attrs['country'] = 'Niger'
    assert sold_kg_factors(raw, unit_kg=tables).kg_per_sold_unit.eq(7.).all()
