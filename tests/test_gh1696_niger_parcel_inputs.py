"""GH #1696 Niger parcel inputs beside, never allocated from, household rows."""
import importlib.util
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, Feature, local_tools, paths
import lsms_library.country as country_module
from lsms_library.country import Wave
from lsms_library.transformations import _kg_factor_series, fertilizer_rate, nitrogen_kg


EHCVM = ('2018-19', '2021-22')
INDEX = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']
ACQUISITION = ['Purchased', 'Quantity_purchased', 'Unit_purchased', 'Value_purchased',
               'Received_as_gift', 'Quantity_received_as_gift', 'Unit_received_as_gift']


@pytest.fixture
def niger(monkeypatch):
    root = paths.countries_root() / 'Niger'
    spec = importlib.util.spec_from_file_location('niger', root / '_/niger.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(sys.modules, 'niger', module)
    return root, module


def _parcel_source(wave):
    df = pd.DataFrame({
        'grappe': [17, 17, np.nan], 'menage': [4, 4, np.nan],
        's16aq02': [2, 2, np.nan], 's16aq03': [3, 4, np.nan],
        's16aq22': [1, 1, np.nan], 's16aq27': [1, 2, np.nan],
        's16aq30': [1, 1, np.nan],
        's16aq24a': [98, 2, np.nan],
        's16aq24b': [2 if wave == EHCVM[0] else np.nan, 4, 1],
        's16aq09a': [2.0, 1.0, np.nan], 's16aq09b': [1, 1, np.nan],
        's16aq45': [2, 2, np.nan], 's16aq47': [np.nan] * 3,
    })
    for question in ('29', '31'):
        for part in 'abcd':
            for field in ('1', '2'):
                df[f's16aq{question}{part}{field}'] = np.nan
    df['s16aq29a1'] = [2, np.nan, np.nan]
    df['s16aq29a2'] = [3 if wave == EHCVM[0] else 5, np.nan, np.nan]
    df['s16aq29b1'] = pd.Series([0, 7, np.nan], dtype=object)
    df['s16aq29b2'] = [np.nan, 3, np.nan]
    df['s16aq29c1'] = [0, np.nan, np.nan]
    df['s16aq29d1'] = [3, np.nan, np.nan]
    df['s16aq29d2'] = [1, np.nan, np.nan]
    df['s16aq31b1'] = pd.Series([0, 5, np.nan], dtype=object)
    df['s16aq31b2'] = [np.nan, 1, np.nan]
    # A file index does not identify the parcel and can repeat.
    return df.set_axis([99, 99, 3], axis='index')


def _household_sources(wave):
    early = wave == EHCVM[0]
    q50, q100 = (7, 8) if early else (8, 9)
    label50, label100 = ('Sac (50kg)', 'Sac (100kg)') if early else ('Sac(50kg)', 'Sac(100kg)')
    raw = pd.DataFrame({
        'grappe': [17, 17, 17], 'menage': [4, 4, 4], 's16bq02': [1, 1, 2],
        's16bq01': [6, 11, 3], 's16bq03a': [2, 0, 500], 's16bq03b': [q50, 2, 2],
        's16bq08': [2, 1, 2], 's16bq09a': [np.nan, 3, np.nan],
        's16bq09b': [np.nan, q50, np.nan], 's16bq09c': [np.nan, 1500, np.nan],
        's16bq05': [1, 2, 2], 's16bq07a': [4, np.nan, np.nan],
        's16bq07b': [q100, np.nan, np.nan],
    })
    labelled = raw.assign(
        s16bq01=['DAP et autres engrais inorganiques', 'Semences de petit mil',
                 'Engrais inorganiques - Urée'],
        s16bq03b=[label50, 'Kilogramme', 'Kilogramme'],
        s16bq09b=[None, label50, None], s16bq07b=[label100, None, None],
        s16bq08=['Non', 'Oui', 'Non'], s16bq05=['Oui', 'Non', 'Non'])
    return raw, labelled


def _produce(monkeypatch, root, wave, name, raw):
    numeric, labelled = _household_sources(wave)
    year = wave[:4]
    calls, written = [], []

    def get(filename, *, convert_categoricals):
        calls.append((filename, convert_categoricals))
        if filename == f'../Data/s16a_me_ner{year}.dta':
            assert convert_categoricals is False
            return raw.copy(deep=True)
        assert filename == f'../Data/s16b_me_ner{year}.dta' and name == 'plot_inputs'
        return (labelled if convert_categoricals else numeric).copy(deep=True)

    def write(result, filename):
        assert filename == name + '.parquet'
        written.append(result.copy(deep=True))

    with monkeypatch.context() as scoped:
        scoped.chdir(root / wave / '_')
        scoped.setattr(sys, 'path', sys.path.copy())
        scoped.setattr(local_tools, 'get_dataframe', get)
        scoped.setattr(local_tools, 'to_parquet', write)
        runpy.run_path(str(root / wave / '_' / (name + '.py')))
    expected = [(f'../Data/s16a_me_ner{year}.dta', False)]
    if name == 'plot_inputs':
        expected[:0] = [(f'../Data/s16b_me_ner{year}.dta', flag) for flag in (True, False)]
    assert calls == expected and len(written) == 1
    assert written[0].index.is_unique
    return written[0]


@pytest.mark.parametrize('wave', EHCVM)
def test_wave_producers_keep_reported_grains_and_exact_plot_keys(niger, monkeypatch, wave):
    root, _ = niger
    data = _parcel_source(wave)
    out = _produce(monkeypatch, root, wave, 'plot_inputs', data)
    features = _produce(monkeypatch, root, wave, 'plot_features', data)
    assert list(out.index.names) == INDEX
    assert out.index.get_level_values('plot_id')[:2].tolist() == ['Farm-level'] * 2
    h = out.xs('Farm-level', level='plot_id').reset_index()
    assert h.i.tolist() == ['E_17004'] * 2
    assert h.input.tolist() == ['DAP', 'Seed']
    assert h.crop.iloc[1] == 'Mil'
    assert h.input_obs.tolist() == ['unresolved_observation'] * 2
    assert h.Quantity.tolist() == [2, 0]
    assert h.u.iloc[0] == h.Unit_purchased.iloc[1] == 'Sac de 50 kg'
    assert h.Unit_received_as_gift.iloc[0] == 'Sac de 100 kg'
    assert h.Purchased.tolist() == [False, True] and h.Received_as_gift.tolist() == [True, False]
    assert h.Quantity_purchased.iloc[1] == 3 and h.Quantity_received_as_gift.iloc[0] == 4
    assert h.Value_purchased.isna().iloc[0] and h.Value_purchased.iloc[1] == 1500
    assert h.Applied.isna().all()
    assert _kg_factor_series(out.iloc[:2]).iloc[0] == 50

    p = out.iloc[2:].reset_index()
    assert set(p[['t', 'i', 'plot_id']].itertuples(index=False, name=None)) == set(features.index)
    assert p[ACQUISITION].isna().all().all()
    assert p.crop.unique().tolist() == ['(not crop-specific)']
    uses = p.input.str.endswith('?')
    assert len(p.loc[uses]) == 6 and p.loc[uses, 'Quantity'].isna().all()
    assert p.loc[uses, 'u'].eq('Unknown').all() and p.loc[~uses, 'Applied'].isna().all()
    assert p.loc[p.input.eq('Inorganic Fertilizer?'), 'Applied'].tolist() == [True, False]
    assert p.loc[p.input.eq('Phosphate'), 'Quantity'].tolist() == [0, 7]
    assert p.loc[p.input.eq('Fungicide'), 'Quantity'].tolist() == [0, 5]
    assert p.loc[p.input.eq('Fungicide'), 'u'].tolist() == ['Unknown', 'Gramme']
    manure = p.loc[p.input.eq('Organic manure')]
    urea = p.loc[p.input.eq('Urea')]
    if wave == EHCVM[0]:
        assert manure.Quantity.tolist() == [98, 2]
        assert manure.u.tolist() == ['Sac de 100 kg', 'Sac (25 Kg)']
        assert urea.u.tolist() == ['Sac']
    else:
        assert manure.Quantity.tolist() == [2] and manure.u.tolist() == ['Petit sac']
        assert urea.u.tolist() == ['Sac de 50 kg']
    factors = _kg_factor_series(out.iloc[2:])
    manure_factor = factors.loc[factors.index.get_level_values('input') == 'Organic manure']
    if wave == EHCVM[0]:
        assert manure_factor.tolist() == [100, 25]
    else:
        assert manure_factor.isna().all()


@pytest.mark.parametrize('wave,field,value,message', [
    ('2018-19', 's16aq29b1', 'unexpected-secret', 'numeric source values'),
    ('2021-22', 's16aq31b1', '1,2', 'numeric source values'),
    ('2021-22', 's16aq29b1', np.inf, 'finite source values'),
    ('2018-19', 's16aq29a2', 5, 'outside its own unit card'),
    ('2021-22', 's16aq29a2', 8, 'outside its own unit card'),
    ('2021-22', 's16aq24b', 11, 'outside its own unit card'),
    ('2021-22', 's16aq03', np.nan, 'positive integer parcel key'),
    ('2021-22', 's16aq22', 99, 'own use codes 1/2'),
])
def test_invalid_retained_data_refuses_without_raw_cells(niger, wave, field, value, message):
    _, module = niger
    data = _parcel_source(wave).reset_index(drop=True)
    data.loc[1 if field == 's16aq24b' else 0, field] = value
    with pytest.raises(ValueError, match=rf'Niger plot_inputs {wave} s16a {field}.*{message}') as exc:
        module.ehcvm_parcel_plot_inputs(data, wave)
    assert 'unexpected-secret' not in str(exc.value) and 'E_17004' not in str(exc.value)


def test_repeated_reported_parcel_and_other_amount_sentinels(niger):
    _, module = niger
    data = _parcel_source('2021-22').reset_index(drop=True)
    data.loc[0, ['s16aq29a1', 's16aq31b1']] = [98, 9999]
    report = module.ehcvm_parcel_plot_inputs(data, '2021-22').reset_index()
    assert report.loc[report.input.eq('Urea'), 'Quantity'].tolist() == [98]
    assert report.loc[report.input.eq('Fungicide'), 'Quantity'].tolist() == [9999, 5]
    data.loc[1, 's16aq03'] = 3
    with pytest.raises(ValueError, match='Niger plot_inputs 2021-22 s16a repeats a parcel key'):
        module.ehcvm_parcel_plot_inputs(data, '2021-22')


def test_public_country_and_feature_keep_old_waves_and_use_literal_parcel_join(
        niger, monkeypatch, tmp_path):
    root, module = niger
    wave_keys = ('2011-12', '2014-15', *EHCVM)
    hhs = ('1704', '170042', 'E_17004', 'E_17004')
    before = [module._finish_plot_inputs(pd.DataFrame({
        'i': [hh], 'input': ['Seed'], 'crop': ['Mil'], 'u': ['Kg'],
        'Quantity': [0.0], 'Purchased': [False], 'Quantity_purchased': [pd.NA],
        'input_obs': [f'slot:invented:{wave}=11'],
    }), wave) for wave, hh in zip(wave_keys[:2], hhs)]
    waves = [_produce(monkeypatch, root, w, 'plot_inputs', _parcel_source(w)) for w in EHCVM]
    plots = [_produce(monkeypatch, root, w, 'plot_features', _parcel_source(w)) for w in EHCVM]
    samples = pd.DataFrame({
        'v': ['17'] * 4, 'weight': [1.0] * 4, 'panel_weight': [1.0] * 4,
        'strata': ['invented'] * 4, 'Rural': ['Rural'] * 4,
    }, index=pd.MultiIndex.from_arrays([wave_keys, hhs], names=['t', 'i']))
    tables = {'plot_inputs': pd.concat(before + waves), 'plot_features': pd.concat(plots),
              'sample': samples}
    for frame in tables.values():
        frame.attrs['id_converted'] = True
    data = tmp_path / 'data'
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    paths.data_root.cache_clear()

    def supply(self, method, path, request):
        assert self.name == 'Niger' and path.is_relative_to(data)
        return self._restrict_to_waves(tables[method].copy(deep=True), request), None, None

    def no_provider(*args, **kwargs):
        pytest.fail('public synthetic read cannot build a native wave')

    monkeypatch.setattr(Country, '_read_l2_country_cache', supply)
    monkeypatch.setattr(Wave, 'grab_data', no_provider)
    try:
        country = Country('Niger')
        full = country.plot_inputs()
        pooled = Feature('plot_inputs')(['Niger']).xs('Niger', level='country')
        assert full.index.is_unique and pooled.index.is_unique
        assert len(full) == len(pooled) == len(tables['plot_inputs'])
        keys = ['t', 'i', 'plot_id', 'input', 'crop', 'u', 'input_obs']
        assert full.reset_index()[keys].values.tolist() == (
            pooled.reset_index().rename(columns={'j': 'crop'})[keys].values.tolist())
        assert pooled.index.get_level_values('v').unique().tolist() == ['17']
        for wave in wave_keys:
            subset = country.plot_inputs(waves=[wave])
            scoped = Feature('plot_inputs')(['Niger'], waves=[wave]).xs('Niger', level='country')
            assert set(subset.index.get_level_values('t')) == {wave}
            assert set(scoped.index.get_level_values('t')) == {wave}
            assert len(scoped) == len(subset)
            pd.testing.assert_frame_equal(
                subset, full[full.index.get_level_values('t') == wave], check_exact=True)
            assert subset.Applied.dtype == pd.BooleanDtype()
            if wave not in EHCVM:
                assert subset.index.get_level_values('plot_id').tolist() == ['Farm-level']
                assert subset.index.get_level_values('input_obs').tolist() == [
                    f'slot:invented:{wave}=11']
                assert subset.Quantity.tolist() == [0] and subset.Applied.isna().all()

        full = country.plot_inputs(waves=list(EHCVM))
        features = country.plot_features(waves=list(EHCVM))
        nitrogen = nitrogen_kg(full)
        assert nitrogen.xs('Farm-level', level='plot_id').Nitrogen_kg.tolist() == pytest.approx([18, 18])
        measured = fertilizer_rate(full, features, on='plot')
        # GH #1696 R17 a (ruling 2026-12-11): the default now joins Niger's
        # literal field_parcel key, so it is the plot grain under `parcel`.
        pd.testing.assert_frame_equal(
            fertilizer_rate(full, features),
            measured.rename_axis(index={'plot_id': 'parcel'}), check_exact=True)
        assert 'Farm-level' not in measured.index.get_level_values('plot_id')
        assert measured.xs('2_3', level='plot_id').Nitrogen_kg_per_ha.tolist() == pytest.approx(
            [3 * .18 / 2, (3 * .18 + 2 * 50 * .46) / 2])
    finally:
        paths.data_root.cache_clear()


def test_authored_grains_round_trip_the_real_country_cache(niger, monkeypatch, tmp_path):
    root, module = niger
    wave_keys = ['2011-12', '2014-15', *EHCVM]
    supplied = {
        w: module._finish_plot_inputs(pd.DataFrame({
            'i': ['1'], 'input': ['Seed'], 'crop': ['Mil'], 'u': ['Kg'], 'Quantity': [0],
            'input_obs': [f'slot:invented:{w}=11'],
        }), w) for w in wave_keys[:2]
    }
    supplied.update({
        w: _produce(monkeypatch, root, w, 'plot_inputs', _parcel_source(w)) for w in EHCVM
    })
    calls = []
    data = tmp_path / 'data'
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    paths.data_root.cache_clear()
    monkeypatch.setattr(country_module, 'Repo', lambda *a, **k: SimpleNamespace(close=lambda: None))
    monkeypatch.setattr(Country, '_resolve_materialize_stages', lambda *a: [])
    # Sample's own tested join is not a cold-build operand in this check.
    monkeypatch.setattr(Country, '_join_v_from_sample', lambda self, df: df)

    def supplied_wave(wave, name):
        assert wave.country.name == 'Niger' and name == 'plot_inputs'
        calls.append(wave.year)
        result = supplied[wave.year].copy()
        result.attrs['id_converted'] = True
        return result

    monkeypatch.setattr(Wave, 'grab_data', supplied_wave)
    try:
        country = Country('Niger')
        cold = country.plot_inputs()
        assert calls == wave_keys
        cache = data / 'Niger/var/plot_inputs.parquet'
        assert set(local_tools.read_parquet_cache_waves(cache)) == set(wave_keys)
        assert pd.read_parquet(cache).index.is_unique
        initial = (cache.read_bytes(), cache.stat().st_mtime_ns)

        def must_stay_warm(*args, **kwargs):
            pytest.fail('a covered private cache must not invoke a wave producer')

        monkeypatch.setattr(Wave, 'grab_data', must_stay_warm)
        new_country = Country('Niger')
        pd.testing.assert_frame_equal(new_country.plot_inputs(), cold, check_exact=True)
        old = new_country.plot_inputs(waves=wave_keys[:2])
        assert old.index.get_level_values('plot_id').unique().tolist() == ['Farm-level']
        assert len(old) == 2 and old.Applied.isna().all()
        assert (cache.read_bytes(), cache.stat().st_mtime_ns) == initial
    finally:
        paths.data_root.cache_clear()
