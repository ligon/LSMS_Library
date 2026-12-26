"""GH #1696 Mali 2018-19 follow-on, using invented inputs only."""
from copy import deepcopy
import runpy
import sys
import warnings

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import country as core, local_tools, transformations as T
from lsms_library.paths import data_root
from tests.test_gh1696_mali_s16a_parcel_inputs import MALI, _load, mali, s16a
from tests.test_mali_1483_header_adapter_20261110 import public_native


WAVE = '2018-19'
KEY = ['t', 'i', 'plot_id', 'input', 'crop']
CROP = '(not crop-specific)'
MANURE = 'Manure?'
SPRAY = 'Phytosanitary products?'


def parcels(*rows):
    base = {key: None for key in ('s16aq22', 's16aq23', 's16aq24a', 's16aq24b', 's16aq30')}
    for slot in 'abcd':
        base.update({f's16aq31{slot}1': None, f's16aq31{slot}2': None})
    return s16a(*[dict(base, grappe=12, menage=3, s16aq02=2, **row) for row in rows])


@pytest.fixture
def source():
    return parcels(
        dict(s16aq27='Oui', s16aq29d1=10, s16aq29d2='Kilogramme',
             s16aq22='Oui', s16aq24b='Kg', s16aq23=3, s16aq30='Non',
             s16aq31a1=5, s16aq31a2='Gramme', s16aq31d2='Sachet'),
        dict(s16aq03=2, s16aq27='Oui', s16aq29a1=2, s16aq29a2='Kilogramme',
             s16aq29d1=1, s16aq29d2='Sac', s16aq22='Non', s16aq24a=0,
             s16aq23=6, s16aq30='Oui', s16aq31a1=0, s16aq31b1=2, s16aq31b2='Kg',
             s16aq31c1=3, s16aq31c2='Litres', s16aq31d1=4, s16aq31d2='Sachet'),
        dict(s16aq03=3, s16aq22=' ', s16aq24a=9999, s16aq24b='Petit sac (sac de 25 kg)',
             s16aq31d1=0, s16aq31d2=' '),
        dict(s16aq03=None, s16aq24b='Gros sac (sac de 100 kg)', s16aq31b2='Kg'),
    )


def test_answer_and_amount_slots_have_exact_independent_keys_payload_and_order(mali, source):
    before = source.copy(deep=True)
    # Repeated DataFrame labels are not repeated survey keys.
    source.index = [3, 3, 2, 2]
    before.index = source.index
    inorganic = mali.ehcvm_parcel_inorganic_inputs(source)
    result = mali.ehcvm_2018_parcel_inputs(source)
    pd.testing.assert_frame_equal(result.iloc[:len(inorganic)], inorganic, check_exact=True)
    pd.testing.assert_frame_equal(source, before, check_exact=True)
    assert result.index.is_unique and list(result.index.names) == KEY
    got = result.iloc[len(inorganic):].reset_index()
    assert set(got['t']) == {WAVE}
    assert set(got['i']) == {'12003'}
    assert set(got['crop']) == {CROP}
    got = got[['plot_id', 'input', 'Quantity', 'u', 'Applied']].astype('object')
    got = got.where(got.notna(), None)
    assert list(got.itertuples(index=False, name=None)) == [
        ('2_1', MANURE, None, 'Unknown', True),
        ('2_2', MANURE, None, 'Unknown', False),
        ('2_1', SPRAY, None, 'Unknown', False),
        ('2_2', SPRAY, None, 'Unknown', True),
        ('2_2', 'Manure', 0.0, 'Unknown', None),
        ('2_3', 'Manure', 9999.0, 'Sac (25 Kg)', None),
        ('2_1', 'Pesticide', 5.0, 'Gramme', None),
        ('2_2', 'Pesticide', 0.0, 'Unknown', None),
        ('2_2', 'Fungicide', 2.0, 'Kg', None),
        ('2_2', 'Herbicide', 3.0, 'Litre', None),
        ('2_2', 'Other phytosanitary', 4.0, 'Sachet', None),
        ('2_3', 'Other phytosanitary', 0.0, 'Unknown', None),
    ]
    assert got['Applied'].notna().sum() == 4
    assert result[['Purchased', 'Quantity_purchased', 'Improved']].isna().all().all()
    assert result['Applied'].dtype == pd.BooleanDtype()


@pytest.mark.parametrize('raw,label,kg', [
    ('Kg', 'Kg', 1),
    ('Gros sac (sac de 100 kg)', 'Sac (100 Kg)', 100),
    ('Sac moyen (sac 50 kg)', 'Sac (50 Kg)', 50),
    ('Petit sac (sac de 25 kg)', 'Sac (25 Kg)', 25),
    ('Charrette asine', 'Cart (donkey)', None),
    ('Charrette bovine', 'Cart (ox)', None),
    ('Seau', 'Seau', None),
    ('Panier', 'Panier', None),
    ('Autre (\u00e0 pr\u00e9ciser)', 'Autre', None),
    ('Tonne', 'Tonne', 1000),
    ('Camion benne', 'Camion benne', None),
])
def test_only_own_q24b_card_supplies_explicit_sack_factors(mali, raw, label, kg):
    frame = mali.ehcvm_2018_parcel_inputs(parcels(
        dict(s16aq24a=2.5, s16aq24b=raw, s16aq29d1=2, s16aq29d2='Sac')))
    manure = frame.xs('Manure', level='input', drop_level=False)
    assert manure[['Quantity', 'u']].iloc[0].tolist() == [2.5, label]
    # Reuse the actual transform's kg path without assigning manure a share.
    factors = T._kg_factor_series_with_declared(frame, volume_as_mass=False)
    assert pd.isna(factors.iloc[0])  # the Q29 sack remains unsized
    if kg is None:
        assert pd.isna(factors.iloc[1])
    else:
        assert factors.iloc[1] == kg


@pytest.mark.parametrize('row, match', [
    (dict(s16aq22=1), '2018-19 s16a s16aq22.*not Oui/Non'),
    (dict(s16aq30='Maybe'), '2018-19 s16a s16aq30.*not Oui/Non'),
    (dict(s16aq24a=1, s16aq24b='Sac'), 's16aq24b unlisted unit'),
    (dict(s16aq24a=1, s16aq24b='Botte'), 's16aq24b unlisted unit'),
    (dict(s16aq24a=1, s16aq24b='Kilogramme'), 's16aq24b unlisted unit'),
    (dict(s16aq31a1=1, s16aq31a2='Tonne'), 's16aq31a2 unlisted unit'),
    (dict(s16aq31b1=1, s16aq31b2='Gros sac (sac de 100 kg)'), 's16aq31b2 unlisted unit'),
    (dict(s16aq31c1=1, s16aq31c2='Seau'), 's16aq31c2 unlisted unit'),
    (dict(s16aq31d1=1, s16aq31d2=4), 's16aq31d2 unlisted unit'),
    (dict(s16aq03=None, s16aq22='Oui'), 'no field/parcel number'),
    (dict(s16aq03=None, s16aq31a1=0), 'no field/parcel number'),
    (dict(s16aq03=0, s16aq30='Non'), 's16aq03 requires a positive integer key'),
    (dict(s16aq03=1.5, s16aq30='Non'), 's16aq03 requires a positive integer key'),
])
def test_malformed_content_refuses_instead_of_guessing(mali, row, match):
    with pytest.raises(ValueError, match=match):
        mali.ehcvm_2018_parcel_inputs(parcels(row))


def test_missing_household_field_duplicate_keys_and_empty_placeholders(mali, source):
    with pytest.raises(ValueError, match='menage requires a positive integer key'):
        mali.ehcvm_2018_parcel_inputs(parcels(dict(s16aq22='Non')).assign(menage=np.nan))
    with pytest.raises(ValueError, match='s16a lacks .*s16aq31d2'):
        mali.ehcvm_2018_parcel_inputs(source.drop(columns=['s16aq31d2']))
    with pytest.raises(ValueError, match='repeats a parcel key'):
        # Disjoint fields on duplicate survey keys must not be reconciled.
        mali.ehcvm_2018_parcel_inputs(parcels(dict(s16aq22='Oui'), dict(s16aq31b1=0)))

    with pytest.raises(ValueError, match='repeats a parcel key'):
        mali.ehcvm_2018_parcel_inputs(parcels(dict(s16aq27='Non'), dict(s16aq30='Non')))

    assert mali.ehcvm_2018_parcel_inputs(source.iloc[0:0]).empty
    assert mali.ehcvm_2018_parcel_inputs(parcels(dict(
        s16aq03=None, s16aq24b='Seau', s16aq31a2='Gramme'))).empty
    # Q23 is not a mandatory projection input, including on a Yes parcel.
    got = mali.ehcvm_2018_parcel_inputs(source.drop(columns='s16aq23'))
    pd.testing.assert_frame_equal(got, mali.ehcvm_2018_parcel_inputs(source), check_exact=True)


@pytest.fixture
def wave_io(mali, source, monkeypatch):
    """Exact source routing with fabricated frames. No provider is called."""
    from tests.s16b_oracle import invented_s16b
    invented_s16b(monkeypatch, "Mali", WAVE)
    household = public_native(WAVE)
    household.attrs = {'fabricated': {'answers': [True, None]}}
    # This fixture's 12003 household overlaps the invented parcels.
    household.loc[household.index == 2, ['s16bq02', 's16bq03a', 's16bq03b',
                                         's16bq05', 's16bq08']] = [1, 20, 2, 2, 2]
    driver = MALI / WAVE / '_/plot_inputs.py'
    adapter = _load('mali_gh1696_manure_s16b', MALI / '_/s16b_header_adapter.py')
    monkeypatch.setitem(sys.modules, 'mali', mali)
    monkeypatch.setitem(sys.modules, 's16b_header_adapter', adapter)
    monkeypatch.setattr(sys, 'path', sys.path.copy())
    buffer = []
    def fake_read(path, *, convert_categoricals):
        buffer.append((path, convert_categoricals))
        if path == '../Data/s16b_me_mli2018.dta':
            assert convert_categoricals is False
            return deepcopy(household)
        assert path == '../Data/s16a_me_mli2018.dta' and convert_categoricals is True
        return deepcopy(source)
    monkeypatch.setattr(local_tools, 'get_dataframe', fake_read)
    old_household = adapter.s16b_plot_inputs_for_wave(household, WAVE, household_id=mali.i)
    # GH #2299: the s16b purchase and gift units are then read through Mali's u table.
    old_household = mali.ehcvm_acquisition_units(old_household, WAVE)
    old_parcels = mali.ehcvm_parcel_inorganic_inputs(source)
    old = mali.ehcvm_plot_inputs_with_parcels(old_household, old_parcels)
    return driver, buffer, old


def test_wave_write_is_append_only_and_nitrogen_and_plot_rates_match(mali, wave_io, monkeypatch):
    driver, reads, old = wave_io
    writes = []
    monkeypatch.setattr(local_tools, 'to_parquet', lambda frame, path: writes.append((frame, path)))
    runpy.run_path(str(driver), run_name='__main__')
    assert reads == [('../Data/s16b_me_mli2018.dta', False),
                     ('../Data/s16a_me_mli2018.dta', True)]
    [(got, path)] = writes
    assert path == 'plot_inputs.parquet'
    pd.testing.assert_frame_equal(got.iloc[:len(old)], old, check_exact=True)
    assert got.attrs == old.attrs and got.attrs is not old.attrs
    added = got.iloc[len(old):]
    assert len(added) == 12
    assert added[old.columns.difference(['Quantity', 'u', 'Applied'])].isna().all().all()
    assert 'Farm-level' not in added.index.get_level_values('plot_id')
    areas = pd.DataFrame(
        {'Area': [1.0, 2.0]}, index=pd.MultiIndex.from_tuples(
            [(WAVE, '12003', '2_1'), (WAVE, '12003', '2_2')], names=KEY[:3]))
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', T.NutrientCoverageWarning)
        before = T.nitrogen_kg(old)
        after = T.nitrogen_kg(got)
        old_rate = T.fertilizer_rate(old, areas, on='plot')
        rate = T.fertilizer_rate(got, areas, on='plot')
    pd.testing.assert_frame_equal(after, before, check_exact=True)
    pd.testing.assert_frame_equal(rate, old_rate, check_exact=True)
    assert after.attrs['nitrogen_assumed_share'] == before.attrs['nitrogen_assumed_share']
    assert after.loc[(WAVE, '12003', '2_1'), 'Nitrogen_kg'] == pytest.approx(1.8)
    old_tally = before.attrs['nitrogen_input_match']
    new_tally = after.attrs['nitrogen_input_match']
    assert new_tally['use_answer_rows'] == old_tally['use_answer_rows'] + 4
    assert new_tally['matched_rows'] == old_tally['matched_rows']
    assert new_tally['unmatched_rows'] == old_tally['unmatched_rows'] + 8
    assert new_tally['refused_organic_labels'] == {'Manure': 2}


def test_country_feature_preserve_rows_through_real_config_and_parquet(
        wave_io, monkeypatch, tmp_path):
    driver, reads, old = wave_io
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    data_root.cache_clear()
    calls = []
    def build(cwd, target, *, force):
        assert cwd == MALI / '_'
        assert target.as_posix() == '2018-19/_/plot_inputs.parquet'
        assert not force
        calls.append(target)
        with monkeypatch.context() as patch:
            patch.chdir(driver.parent)
            runpy.run_path(str(driver), run_name='__main__')

    def no_real_panel_ids(self):
        assert self.name == 'Mali'
        self._panel_ids_attempted = True
        self._panel_ids_cache = self._updated_ids_cache = None

    def fake_sample(self):
        assert self.name == 'Mali'
        keys = old.index.to_frame(index=False)[['t', 'i']].drop_duplicates()
        return keys.assign(v='12').set_index(['t', 'i'])

    monkeypatch.setattr(core.Country, 'sample', fake_sample, raising=False)
    monkeypatch.setattr(core, '_build_wave_script_target', build)
    monkeypatch.setattr(core.Country, '_compute_panel_ids', no_real_panel_ids)
    try:
        country = ll.Country('Mali').plot_inputs(waves=[WAVE])
        feature = ll.Feature('plot_inputs')(['Mali'], waves=[WAVE])
    finally:
        data_root.cache_clear()
    assert len(calls) == 1 and len(reads) == 2
    assert list(country.index.names) == ['i', 't', 'v', 'plot_id', 'input', 'crop']
    assert set(country.index.get_level_values('v')) == {'12'}
    assert list(feature.index.names) == ['country', 't', 'v', 'i', 'plot_id', 'input',
                                        'j', 'u', 'season', 'input_obs', 'currency']
    assert set(feature.index.get_level_values('currency')) == {'XOF'}
    assert len(feature) == len(country) == len(old) + 12
    assert feature.index.is_unique and country.index.is_unique
    left = country.reset_index().rename(columns={'crop': 'j'})
    right = feature.xs('Mali', level='country').reset_index()
    cols = ['t', 'i', 'plot_id', 'input', 'j', 'u', 'Quantity', 'Applied']
    pd.testing.assert_frame_equal(
        left[cols].sort_values(cols[:5], ignore_index=True),
        right[cols].sort_values(cols[:5], ignore_index=True),
        check_dtype=False, check_exact=True)
