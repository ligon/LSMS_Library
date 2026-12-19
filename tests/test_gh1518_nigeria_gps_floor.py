"""Nigeria #1518: a GPS tolerance before the existing estimate fallback."""
import ast
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, Feature, local_tools
from lsms_library.countries.Nigeria._ import nigeria as ng
from lsms_library.countries.Nigeria._ import nigeria_ph_plot_features as ph
from lsms_library.derivations import derivation_records
from lsms_library.paths import countries_root

NIGERIA = countries_root() / 'Nigeria'
ESTIMATE = 'Nigeria::plot_features::gps-floor-estimate'
WITHHELD = 'Nigeria::plot_features::gps-floor-withheld'
INDEX = ['t', 'i', 'plot_id']


def test_only_direct_gps_is_screened_and_the_upper_cap_still_runs_last():
    # In particular, a 3 m² farmer estimate is still usable. Missing GPS,
    # unlike a recorded zero, does not by itself give a row a key.
    raw = pd.DataFrame({
        'gps': [0., 9.999, 1., 9., 10., 11., np.nan, np.nan, 1e7, 1e7 + 1, 0., 2.],
        'est': [2., 1., 3., 70., 5., 3., 6., 9., 10., 4., 1001., np.nan],
        'unit': [5, 6, 7, 1, 2, 6, 7, 3, 6, 6, 6, 5],
    }, index=[39, 2, 8, 61, 35, 17, 4, 3, 21, 6, 24, 9])
    before = raw.copy()
    got = ng.derive_plot_area(raw.gps, raw.est, raw.unit)
    pd.testing.assert_frame_equal(raw, before)
    assert got.index.equals(raw.index)
    expected = pd.Series([2 * .404686, 1., 3 * .0001, None, .001, .0011,
                          6 * .0001, None, 1000., None, None, None],
                         index=raw.index, dtype='Float64', name='Area')
    pd.testing.assert_series_equal(got.Area, expected, check_exact=True)
    assert got.Derivation.dropna().to_dict() == {
        39: ESTIMATE, 2: ESTIMATE, 8: ESTIMATE, 61: WITHHELD,
        24: WITHHELD, 9: WITHHELD}


@pytest.mark.parametrize('folder', ng.PP_QUARTER)
def test_trace_reads_each_planting_scripts_own_file_and_columns(folder):
    tree = ast.parse((NIGERIA / folder / '_/plot_features.py').read_text())
    assignments = {node.targets[0].id: node.value for node in tree.body
                   if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)}
    cols = {k.arg: ast.literal_eval(k.value) for k in assignments['colmap'].keywords}
    file, gps, est, unit = ng._PP_PLOT_AREA[folder]
    assert ast.literal_eval(assignments['area'].args[0]) == '../Data/' + file
    assert [cols[k] for k in ('hhid', 'plot_id', 'area_gps', 'area_est', 'area_unit')] == [
        'hhid', 'plotid', gps, est, unit]


def test_planting_and_harvest_share_the_screen_but_keep_their_unit_cards(monkeypatch):
    folder = '2010-11'
    spec = ph.ph_plot_source(folder)
    raw = pd.DataFrame({c: [np.nan] * 4 for c in spec['raw_columns']},
                       index=[51, 2, 13, 4])
    raw['hhid'] = 101
    raw['plotid'] = [1, 2, 3, 4]
    raw[spec['gps']] = [6., 0., 10., np.nan]
    raw[spec['estimate']] = [6., 9., 2., 2.]
    raw[spec['unit']] = [5, 8, 1, 5]
    raw[spec['other_unit']] = [''] * 4
    cols = dict(hhid='hhid', plot_id='plotid', area_gps=spec['gps'],
                area_est=spec['estimate'], area_unit=spec['unit'])
    monkeypatch.setattr(ng, '_harmonize_acquire_table', lambda: {})
    monkeypatch.setattr(ng, '_harmonized_codes', lambda name: {})
    pp = ng.plot_features_for_wave('2010Q3', raw, None, cols)
    harvest = ph.ph_plot_features_for_wave(folder, raw)
    assert pp.AreaUnit.iloc[1] == 'square foot (100x100)'
    assert harvest.AreaUnit.iloc[1] == 'other specify'
    for block in (pp, harvest):
        assert block.Area.iloc[0] == 6 * .404686
        assert pd.isna(block.Area.iloc[1])
        assert block.Area.iloc[2] == .001
        assert block.Area.iloc[3] == 2 * .404686
        assert block.Derivation.iloc[:2].tolist() == [ESTIMATE, WITHHELD]
        assert block.Derivation.iloc[2:].isna().all()


def test_w4_trace_uses_the_pp_estimate_and_only_a_fresh_ph_operand(monkeypatch):
    folder = '2018-19'
    pp = pd.DataFrame({
        'hhid': [21, 22, 23], 'plotid': [1, 2, 3],
        's11aq4c': [2., 0., 10.], 's11aq4aa': [4., 40., 5.],
        's11aq4b': [5, 1, 6], 's11aq4a': [1, 1, 1],  # flag, never the estimate
    }, index=[7, 12, 2])
    spec = ph.ph_plot_source(folder)
    raw = pd.DataFrame({c: [np.nan] * 5 for c in spec['raw_columns']})
    raw['hhid'] = [21, 22, 23, 24, 25]
    raw['plotid'] = [1, 2, 3, 4, 5]
    raw['sa1q9'] = [1, 1, 1, 2, 1]
    raw['sa1q11'] = [4.62, 10., 0., 3., np.nan]
    raw['prefilled_gps_area'] = [10000., 2., 2., 2., 2.]
    ph_rows = ph.ph_plot_features_for_wave(folder, raw)
    assert ph_rows.index.tolist() == [('2019Q1', '21', '1'), ('2019Q1', '22', '2')]
    assert ph_rows.NativePH_W4_sa1q11.tolist() == [4.62, 10.]
    assert pd.isna(ph_rows.Area.iloc[0]) and ph_rows.Area.iloc[1] == .001
    assert ph_rows.Derivation.dropna().tolist() == [WITHHELD]

    files = {'sect11a1_plantingw4.dta': pp, 'secta1_harvestw4.dta': raw}

    def reader(path, *, convert_categoricals):
        assert not convert_categoricals
        return files[Path(path).name].copy()

    monkeypatch.setattr(local_tools, 'get_dataframe', reader)
    monkeypatch.setattr(Country, 'updated_ids', property(
        lambda self: {'2018Q3': {'21': 'panel-21'}, '2019Q1': {'21': 'panel-21'}}))
    c = Country('Nigeria', preload_panel_ids=False)
    estimates = c.derivation_inputs(ESTIMATE, wave=folder)
    assert estimates.index.tolist() == [('2018Q3', 'panel-21', '1')]
    assert estimates.s11aq4aa.item() == estimates.estimate.item() == 4.
    withheld = c.derivation_inputs(WITHHELD, wave=folder)
    assert withheld.index.tolist() == [('2018Q3', '22', '2'), ('2019Q1', 'panel-21', '1')]
    fresh = c.derivation_inputs(WITHHELD, wave='2019Q1')
    assert fresh.sa1q11.item() == fresh.gps_m2.item() == 4.62
    assert fresh.sa1q9.item() == 1 and fresh.estimate.isna().all()
    assert 'prefilled_gps_area' not in fresh
    with pytest.raises(ValueError, match='no direct PH'):
        c.derivation_inputs(WITHHELD, wave='2024Q1')


def test_registry_records_the_tolerance_and_basin_comparison():
    records = derivation_records('Nigeria')
    for key in (ESTIMATE, WITHHELD):
        r = records[key]
        assert r.columns == ['Area']
        assert r.waves == list(ng.PP_QUARTER)
        choices = ' '.join(a['text'] for a in r.assumptions if a['basis'] == 'modelling-choice')
        assert '10 m²' in choices and '#1957 Q2(i)' in choices
    assumptions = records[ng.W1_CROP_CONVERSION_KEY].assumptions
    text = ' '.join(a['text'] for a in assumptions)
    assert 'small basin 3.2' in text and 'large basin 2.05' in text


@pytest.mark.requires_s3
def test_held_rounds_keep_their_plots_and_both_keys_replay_on_country_and_feature():
    c = Country('Nigeria')
    country = c.plot_features()
    feature = Feature('plot_features')(['Nigeria'])
    assert len(country) == len(feature) == 57469
    counts = {
        ESTIMATE: {'2010Q3': 9},
        WITHHELD: {'2010Q3': 14, '2011Q1': 1, '2013Q1': 1, '2015Q3': 3,
                   '2016Q1': 1, '2018Q3': 1, '2019Q1': 1, '2023Q3': 2},
    }
    for key, expected in counts.items():
        rec = c.derivations()[key]
        raw = c.derivation_inputs(key)
        assert set(rec.raw_variables) <= set(raw)
        assert raw.index.names == INDEX and raw.index.is_unique
        assert raw.groupby(level='t').size().to_dict() == expected
        assert all(pd.api.types.is_numeric_dtype(raw[col])
                   for col in ['gps_m2', 'estimate', 'unit_code'])
        assert raw.gps_m2.notna().all() and raw.gps_m2.lt(10).all()
        replay = rec.resolve()(raw.gps_m2, raw.estimate, raw.unit_code).sort_index()
        assert replay.Derivation.eq(key).all()
        for frame in (country, feature):
            assert frame.attrs['derivations']['Nigeria'][key]['rows'] == sum(expected.values())
            selected = frame.loc[frame.Derivation.eq(key)].reset_index().set_index(INDEX)
            served = selected[['Area', 'Derivation']].sort_index()
            pd.testing.assert_frame_equal(served, replay, check_dtype=False,
                                          check_index_type=False, check_exact=True)
