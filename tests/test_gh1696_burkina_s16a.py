"""GH #1696 Burkina held EHCVM parcel inputs, with invented wide rows only."""
import importlib.util

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import transformations as T
from lsms_library.paths import countries_root


KEY = ['t', 'i', 'plot_id', 'input', 'crop', 'u']
CROP = '(not crop-specific)'
MANURE = 'Manure?'
INORGANIC = 'Inorganic Fertilizer?'
PHYTO = 'Phytosanitary products?'
LITERAL_DAP = 'DAP et autres engrais inorganiques'
UNIT_UNKNOWN = 'Unknown [Burkina_Faso 2021-22 s16aq24b=11]'
ACQUISITION_UNKNOWN = 'Unknown [Burkina_Faso 2021-22 s16aq23=6]'


def wide_s16a(*rows):
    """Own numeric Stata-shaped fixture, with absent answers rather than zeros."""
    base = dict(grappe=12, menage=126, s16aq02=2, s16aq03=np.nan)
    fields = ('s16aq22', 's16aq23', 's16aq24a', 's16aq24b', 's16aq27', 's16aq30')
    base.update(dict.fromkeys(fields, np.nan))
    base.update({f'{group}{slot}{suffix}': np.nan
                 for group in ('s16aq29', 's16aq31') for slot in 'abcd' for suffix in '12'})
    return pd.DataFrame.from_records([{**base, **row} for row in rows],
                                     columns=list(base)).astype(float)


@pytest.fixture
def adapter():
    directory = countries_root() / 'Burkina_Faso' / '_'
    spec = importlib.util.spec_from_file_location('_burkina_1696', directory / 'burkina_faso.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize('wave,expected_i', [('2018-19', '120126'), ('2021-22', '12126')])
def test_actual_plot_features_and_input_keys_agree(adapter, monkeypatch, wave, expected_i):
    monkeypatch.chdir(countries_root() / 'Burkina_Faso' / wave / '_')
    wide = wide_s16a(dict(s16aq03=3, s16aq22=1), dict(s16aq03=9, s16aq27=2), {})
    # Add unrelated attributes required by the actual unchanged plot_features
    # adapter. None of these supplies an input key or value.
    wide = wide.assign(s16aq47=0.75, s16aq45=1, s16aq09a=0.25, s16aq09b=1)
    id_fn = (adapter.ehcvm_i if wave == '2018-19'
             else lambda grappe, menage: adapter.i(pd.Series([grappe, menage])))
    pf = adapter.plot_features_for_wave(wave, wide, dict(
        grappe='grappe', menage='menage', field_no='s16aq02', parcel_no='s16aq03',
        area_gps='s16aq47', gps_measured='s16aq45', area_est='s16aq09a',
        area_est_unit='s16aq09b'), id_fn=id_fn)
    inputs = adapter.ehcvm_s16a_plot_inputs(wide, wave)
    assert inputs.index.names == KEY and inputs.index.is_unique
    assert list(inputs.index.droplevel(['input', 'crop', 'u'])) == list(pf.index)
    assert set(inputs.index.get_level_values('i')) == {expected_i}


def test_panel_preserves_independent_answers_and_own_cards(adapter, monkeypatch):
    wave = '2021-22'
    monkeypatch.chdir(countries_root() / 'Burkina_Faso' / wave / '_')
    source = wide_s16a(
        dict(s16aq03=1, s16aq22=1, s16aq23=6, s16aq24a=9999, s16aq24b=11,
             s16aq27=1, s16aq29a1=2, s16aq29a2=4, s16aq29b1=0,
             s16aq29d1=1, s16aq29d2=3, s16aq30=2),
        dict(s16aq03=2, s16aq22=1, s16aq23=3, s16aq24a=4, s16aq24b=11,
             s16aq30=1, s16aq31a1=0, s16aq31b1=2, s16aq31b2=3,
             s16aq31d2=4),
        dict(s16aq03=3, s16aq27=2),
        dict(s16aq03=4, s16aq22=1, s16aq23=4, s16aq24a=3, s16aq24b=2),
        dict(s16aq03=5, s16aq22=1, s16aq24a=1, s16aq24b=9),
        dict(s16aq24b=11, s16aq31a2=2),
    )
    source.index = [1, 1, 2, 3, 4, 4]  # Source DataFrame labels are not keys.
    before = source.copy(deep=True)
    frame = adapter.ehcvm_s16a_plot_inputs(source, wave)
    pd.testing.assert_frame_equal(source, before, check_exact=True)
    assert frame.index.names == KEY and frame.index.is_unique
    got = frame.reset_index()[['plot_id', 'input', 'u', 'Quantity', 'Applied', 's16aq23']]
    got = got.astype(object).where(got.notna(), None)
    assert list(got.itertuples(index=False, name=None)) == [
        ('2_1', MANURE, 'Unknown', None, True, ACQUISITION_UNKNOWN),
        ('2_2', MANURE, 'Unknown', None, True, 'Achat'),
        ('2_4', MANURE, 'Unknown', None, True,
         "animaux propres (d\u00e9chets d'animaux produits \u00e0 la maison)"),
        ('2_5', MANURE, 'Unknown', None, True, None),
        ('2_1', INORGANIC, 'Unknown', None, True, None),
        ('2_3', INORGANIC, 'Unknown', None, False, None),
        ('2_1', PHYTO, 'Unknown', None, False, None),
        ('2_2', PHYTO, 'Unknown', None, True, None),
        ('2_2', 'Organic manure', UNIT_UNKNOWN, 4.0, None, None),
        ('2_4', 'Organic manure', 'Gros sac', 3.0, None, None),
        ('2_5', 'Organic manure', 'Camion benne', 1.0, None, None),
        ('2_1', 'Urea', 'Sac (25 kg)', 2.0, None, None),
        ('2_1', 'Phosphate', 'Unknown', 0.0, None, None),
        ('2_1', LITERAL_DAP, 'Sac', 1.0, None, None),
        ('2_2', 'Pesticide', 'Unknown', 0.0, None, None),
        ('2_2', 'Fungicide', 'Litres', 2.0, None, None),
    ]
    assert str(frame['Applied'].dtype) == 'boolean'
    assert str(frame['Quantity'].dtype) == 'Float64'


def test_2018_measures_9999_and_uses_own_card_without_panel_pollution(adapter, monkeypatch):
    wave = '2018-19'
    monkeypatch.chdir(countries_root() / 'Burkina_Faso' / wave / '_')
    source = wide_s16a(dict(s16aq03=1, s16aq22=1, s16aq24a=9999, s16aq24b=9,
                            s16aq27=1, s16aq29d1=2, s16aq29d2=4, s16aq30=2))
    # Q23 has no projection at all in this wave.
    frame = adapter.ehcvm_s16a_plot_inputs(source.drop(columns='s16aq23'), wave)
    got = frame.reset_index()
    assert got['input'].tolist() == [MANURE, INORGANIC, PHYTO, 'Organic manure', 'DAP']
    assert got['u'].tolist() == ['Unknown', 'Unknown', 'Unknown', 'Autre (\u00e0 pr\u00e9ciser)', 'Autre']
    assert got['Quantity'].dropna().tolist() == [9999, 2]
    assert got['s16aq23'].isna().all()


@pytest.mark.parametrize('rows,error', [
    ([dict(s16aq22=1)], 'positive integer parcel keys'),
    ([dict(s16aq03=2.5, s16aq24a=0)], 'positive integer parcel keys'),
    ([dict(s16aq03=1, s16aq22=1), dict(s16aq03=1, s16aq27=2)], 'repeats a parcel'),
    ([dict(s16aq03=1, s16aq22=2, s16aq23=6)], 'Q23 without an explicit Q22 Yes'),
    ([dict(s16aq03=1, s16aq23=6)], 'Q23 without an explicit Q22 Yes'),
    ([dict(s16aq03=1, s16aq22=9)], 's16aq22.*unlisted source'),
    ([dict(s16aq03=1, s16aq24a=1, s16aq24b=12)], 's16aq24b.*unlisted source'),
    ([dict(s16aq03=1, s16aq24a=np.inf)], 'quantities must be finite'),
])
def test_malformed_source_is_not_silently_dropped(adapter, monkeypatch, rows, error):
    wave = '2021-22'
    monkeypatch.chdir(countries_root() / 'Burkina_Faso' / wave / '_')
    with pytest.raises(ValueError, match=error):
        adapter.ehcvm_s16a_plot_inputs(wide_s16a(*rows), wave)


def test_combination_conserves_household_values_and_mass_routes(adapter, monkeypatch):
    wave = '2021-22'
    monkeypatch.chdir(countries_root() / 'Burkina_Faso' / wave / '_')
    old_keys = [c for c in KEY if c != 'plot_id']
    household = pd.DataFrame({
        't': [wave], 'i': ['12126'], 'input': ['Urea'], 'crop': [CROP],
        'u': ['Sac (50 kg)'], 'Quantity': pd.array([2], dtype='Float64'),
        'Purchased': pd.array([True], dtype='boolean'),
        'Quantity_purchased': pd.array([3], dtype='Float64'),
        'Unit_purchased': pd.array(['Litre'], dtype='string'),
        'Received_as_gift': pd.array([False], dtype='boolean'),
        's16bq09b': np.array([4], dtype='int8'),
    }).set_index(old_keys)
    household.attrs['invented'] = {'native': True}
    before = household.copy(deep=True)
    parcels = adapter.ehcvm_s16a_plot_inputs(wide_s16a(
        dict(s16aq03=1, s16aq27=1, s16aq29a1=4, s16aq29a2=4,
             s16aq29b1=1, s16aq29b2=5, s16aq29c1=1, s16aq29c2=6),
        dict(s16aq03=2, s16aq27=1, s16aq29a1=10, s16aq29a2=3),
        dict(s16aq03=3, s16aq22=1, s16aq24a=2, s16aq24b=2),
    ), wave)
    out = adapter.ehcvm_plot_inputs_with_parcels(household, parcels)
    pd.testing.assert_frame_equal(household, before, check_exact=True)
    farm = out.xs('Farm-level', level='plot_id')
    pd.testing.assert_frame_equal(farm[household.columns].astype(household.dtypes),
                                  household, check_exact=True)
    assert out.attrs == before.attrs and out.index.is_unique
    assert str(out['s16bq09b'].dtype) == 'Int8'
    assert farm['Applied'].isna().all() and farm['s16aq23'].isna().all()
    parcel_out = out.drop(index='Farm-level', level='plot_id')
    assert parcel_out[['Purchased', 'Quantity_purchased', 'Unit_purchased',
                       'Received_as_gift', 's16bq09b']].isna().all(axis=None)
    factors = T._kg_factor_series(out)
    by_unit = dict(zip(out.index.get_level_values('u'), factors))
    assert [by_unit[f'Sac ({factor} kg)'] for factor in (25, 50, 100)] == [25, 50, 100]
    assert np.isnan(by_unit['Sac']) and np.isnan(by_unit['Gros sac'])
    before_n = T.nitrogen_kg(household)
    with pytest.warns(T.NutrientCoverageWarning, match='refused a share'):
        after_n = T.nitrogen_kg(out)
    assert before_n['Nitrogen_kg'].iloc[0] == 46
    assert after_n.xs('Farm-level', level='plot_id')['Nitrogen_kg'].iloc[0] == 46
    assert '2_2' not in after_n.index.get_level_values('plot_id')


def test_scheme_keeps_provenance_and_applied_optional():
    path = countries_root() / 'Burkina_Faso' / '_' / 'data_scheme.yml'
    scheme = yaml.safe_load(path.read_text())['Data Scheme']['plot_inputs']
    assert scheme['Applied'] == {'type': 'bool', 'optional': True}
    assert scheme['s16aq23'] == {'type': 'str', 'optional': True}
