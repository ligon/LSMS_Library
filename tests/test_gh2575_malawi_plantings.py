"""The Malawi G/M rosters keep each crop line and its own stand and share answers."""
import pandas as pd
import pytest

from lsms_library import Country, Feature
from lsms_library._formatting_leaf import load_callable
from lsms_library.derivations import _resolve_module
from lsms_library.diagnostics import is_this_feature_sane
from lsms_library.local_tools import scan_script_data_refs
from lsms_library.paths import countries_root


COUNTRY = countries_root() / 'Malawi'
OMITTED = 'Malawi::plantings::empty-lines-left-out'
COWPEA = 'Malawi::plantings::cowpea-from-crop-text'
WAVES = ('2010-11', '2013-14', '2016-17', '2019-20', '2024-25')


@pytest.fixture
def producer():
    return _resolve_module('lsms_library.countries.Malawi._.malawi_plantings')


def _sources(wave):
    return load_callable(COUNTRY / wave / '_' / 'plantings.py', 'sources')()


@pytest.mark.parametrize('wave, size', zip(WAVES, (2, 2, 6, 6, 6)))
def test_sources_are_bound_to_the_wave(wave, size):
    driver = COUNTRY / wave / '_' / 'plantings.py'
    refs = set(scan_script_data_refs(driver))
    paths = {value for files in _sources(wave) for value in files.values()
             if value.endswith('.dta')}
    # scan_script_data_refs also sees the literal output argument to to_parquet.
    assert refs == paths | {'plantings.parquet'} and len(paths) == size
    assert all((driver.parent / (path + '.dvc')).is_file() for path in paths)


def test_2010_uses_physical_row_numbers_and_keeps_empty_line_evidence(producer, monkeypatch):
    a = ('R', 1, None, 1, 2, 1, 5)
    g = pd.DataFrame([
        a, a,  # only the exact repeat goes
        ('P', None, None, 1, None, None, None),
        ('R', 1, None, 2, 1, 2, 1),
        (None, None, None, 1, None, 2, None),
        ('R', 2, None, None, None, None, None),
        ('R', 48, 'COW PEAS', 1, 1, None, None),
    ], columns=['ag_g0b', 'ag_g0d', 'ag_g0d_os', 'ag_g0a', 'ag_g01', 'ag_g02', 'ag_g03'],
        index=range(40, 47)).assign(case_id='h', ag_g13a=0)
    m = pd.DataFrame([
        ('R', 48, 'COW PEAS', 1, 2, 2, 3, None),
        (None, None, None, 2, None, None, None, 9),
    ], columns=['ag_m0b', 'ag_m0d', 'ag_m0d_os', 'ag_m0a', 'ag_m01', 'ag_m02',
                'ag_m03', 'ag_m10a']).assign(case_id='h')
    monkeypatch.setattr(producer, '_read', lambda p: g if p.name == 'ag_mod_g.dta' else m)
    got = producer.plantings_for_wave(WAVES[0], _sources(WAVES[0]))
    assert got.index.is_unique and len(got) == 6
    assert got[['PlotAreaPlanted', 'AreaUnit']].isna().all().all()
    assert 'percent_planted' not in got
    lines = got.reset_index()
    obs = lines.planting_obs
    assert obs.iloc[:2].str.startswith('reported:crop_code:1/row:dvc:ag_mod_g.dta:').all()
    assert obs.iloc[:2].str.rsplit(':', n=1).str[-1].tolist() == ['0', '3']
    assert lines.j.iloc[[0, 1, 3]].tolist() == ['Maize'] * 3
    assert lines.at[3, 'planting_obs'] == 'reported:crop_code:2'
    assert pd.isna(lines.at[3, 'PlantingScreen']) and pd.isna(lines.at[3, 'intercropped'])
    assert lines.at[2, 'plot_id'] == 'unknown_plot' and lines.at[2, 'j'] == 'unknown_crop'
    assert obs[2].startswith('missing-id:row:dvc:ag_mod_g.dta:') and obs[2].endswith(':4')
    assert lines.EntirePlot.iloc[:3].tolist() == [True, False, False]
    assert lines.intercropped.iloc[:2].tolist() == [True, False]
    assert lines.ScreenConflict.tolist() == [False, True, False, False, False, False]
    assert lines.OffRoute.tolist() == [True, True, False, False, False, False]
    assert lines.at[4, 'j'] == 'Cowpea (Khobwe)' and lines.at[4, 'Derivation'] == COWPEA
    assert lines.at[5, 'season'] == 'dimba' and lines.at[5, 'j'] != 'Cowpea (Khobwe)'
    assert pd.isna(lines.at[5, 'Derivation']) and lines.at[5, 'ShareCategory'] == '1/2'

    omitted = producer.inputs_plantings_empty(WAVES[0]).reset_index()
    assert omitted.source_row.tolist() == [2, 1]
    assert omitted.at[0, 'ag_g0a'] == 1 and omitted.at[0, 'ag_g0b'] == 'P'
    assert omitted.at[1, 'ag_m0a'] == 2 and omitted.at[1, 'ag_m10a'] == 9


def test_2010_repeated_code_keeps_both_positions_when_one_line_has_a_name(
        producer, monkeypatch):
    g = pd.DataFrame(dict(case_id=['h', 'h'], ag_g0b=['R', 'R'], ag_g0d=[48, 48],
                          ag_g0d_os=['COW PEAS', None], ag_g0a=[1, 1], ag_g01=[1, 2],
                          ag_g02=[None, 2], ag_g03=[None, 1]))
    m = pd.DataFrame(dict(case_id=['h'], ag_m0b=['R'], ag_m0d=[48], ag_m0a=[1],
                          ag_m01=[1], ag_m02=[None], ag_m03=[None]))
    monkeypatch.setattr(producer, '_read', lambda p: g if p.name == 'ag_mod_g.dta' else m)
    frame = producer.plantings_for_wave(WAVES[0], _sources(WAVES[0])).reset_index()
    assert frame.j.iloc[0] == 'Cowpea (Khobwe)' and frame.j.iloc[1] != frame.j.iloc[0]
    rainy = frame.loc[frame.season.eq('rainy'), 'planting_obs']
    assert rainy.str.startswith('reported:crop_code:48/row:dvc:ag_mod_g.dta:').all()
    assert rainy.str.rsplit(':', n=1).str[-1].tolist() == ['0', '1']
    assert frame.loc[frame.season.eq('dimba'), 'planting_obs'].tolist() == [
        'reported:crop_code:48']


def test_2013_dimba_has_its_own_code_field_and_entire_plot_can_be_unlabelled(
        producer, monkeypatch):
    g = pd.DataFrame(dict(y2_hhid=['i'], ag_g00=['R'], ag_g0b=[2], ag_g0a=[1],
                          ag_g01=[2], ag_g02=[3], ag_g03=[4]))
    m = pd.DataFrame(dict(y2_hhid=['i'], ag_m00=['R'], ag_m0b=['Maize'], ag_m0c=[2],
                          ag_m0a=[1], ag_m01=[1], ag_m02=[None], ag_m03=[None]))
    monkeypatch.setattr(producer, '_read', lambda p: g if p.name == 'AG_MOD_G_13.dta' else m)
    frame = producer.plantings_for_wave(WAVES[1], _sources(WAVES[1])).reset_index()
    assert frame.j.tolist() == ['Maize', 'Maize']
    assert frame.season.tolist() == ['rainy', 'dimba']
    assert frame.at[0, 'EntirePlotCode'] == 3 and frame.EntirePlot.isna().all()
    assert frame.at[0, 'ShareCategory'] == '3/4'
    g['ag_g01'] = 3
    with pytest.raises(ValueError, match='ag_g01'):
        producer.plantings_for_wave(WAVES[1], _sources(WAVES[1]))


def test_2016_panel_mixed_code_and_d20_are_specific_to_rainy_g(producer, monkeypatch):
    common = dict(y3_hhid=['p'], gardenid=['garden'], plotid=['one'])
    raw = {
        'ag_mod_g_16.dta': pd.DataFrame(dict(
            **common, crop_code=[48], ag_g0a=[1], ag_g01=[2], ag_g02=[1], ag_g03=[3])),
        'ag_mod_m_16.dta': pd.DataFrame(dict(
            **common, crop_code=[48], ag_m0a=[1], ag_m01=[2], ag_m02=[2], ag_m03=[3])),
        'ag_mod_d_16.dta': pd.DataFrame(dict(
            **common, ag_d20a=[48], ag_d20b=[None], ag_d20c=[None], ag_d20d=[None],
            ag_d20e=[None], ag_d20_oth=['COW PEAS'])),
    }
    monkeypatch.setattr(producer, '_read', lambda p: raw[p.name].copy())

    def read_d20(path, columns):
        assert path.name == 'ag_mod_d_16.dta'
        return raw[path.name].filter(items=columns)

    monkeypatch.setattr(producer.mw, 'read_module_d_columns', read_d20)
    frame = producer.plantings_for_wave(WAVES[2], _sources(WAVES[2])[1:]).reset_index()
    assert frame.Stand.tolist() == ['Mixed stand', 'Strip Intercrop']
    assert frame.intercropped.all() and frame.StandCode.eq(2).all()
    assert frame.plot_id.tolist() == ['garden_one', 'garden_one']
    assert frame.Derivation.notna().tolist() == [True, False]
    assert frame.at[0, 'j'] == 'Cowpea (Khobwe)' and frame.at[1, 'j'] != frame.at[0, 'j']


def test_2024_ownership_precedes_repeat_suffixes(producer, monkeypatch):
    raw = {
        'hh_mod_a_filt.dta': pd.DataFrame(dict(case_id=['x'])),
        'hh_mod_a_filt_24.dta': pd.DataFrame(dict(
            y5_hhid=['copy', 'p'], y4_hhid=[None, 'old'], case_id=['x', None])),
    }
    for mod in ['g', 'm']:
        q = 'ag_' + mod
        fields = {q + '0a': 1, q + '01': 1, q + '02': None, q + '03': None}
        raw['ag_mod_' + mod + '.dta'] = pd.DataFrame(dict(
            case_id=['x'], gardenid=['a'], plotid=['b'], crop_code=[49], **fields))
        raw['ag_mod_' + mod + '_24.dta'] = pd.DataFrame(dict(
            y5_hhid=['copy', 'p', 'p'], gardenid=['a', None, None], plotid=['b'] * 3,
            crop_code=[49, 50, 50], **fields))
    monkeypatch.setattr(producer.mw, 'ihps24_refreshed', lambda: {'copy': 'x'})
    monkeypatch.setattr(producer, '_read', lambda p: raw[p.name])
    frame = producer.plantings_for_wave(WAVES[-1], _sources(WAVES[-1])).reset_index()
    assert frame.i.tolist() == ['cs-24-x'] * 2 + ['p'] * 4
    assert frame.j.tolist() == ['Other (Specify) 2'] * 2 + ['Cowpea (Khobwe)'] * 4
    assert frame.Derivation.isna().all()
    assert frame.plot_id.tolist() == ['a_b'] * 2 + ['unknown_plot'] * 4
    assert frame.planting_obs.iloc[2:].str.rsplit(':', n=1).str[-1].tolist() == [
        '1', '2', '1', '2']
    raw['ag_mod_m_24.dta'].loc[1, 'y5_hhid'] = 'uncovered'
    with pytest.raises(ValueError, match='outside its own cover'):
        producer.plantings_for_wave(WAVES[-1], _sources(WAVES[-1]))


def _served_counts():
    """Keep all assertions on private data at aggregate grain."""
    country = Country('Malawi')
    frame = country.plantings()
    report = is_this_feature_sane(frame, 'Malawi', 'plantings', stage='finalized')
    rows = frame.reset_index()
    dimba = rows.season.eq('dimba')
    old = rows.t.eq('2010-11') & dimba & rows.ShareCode.isin([2, 3, 4])
    disputed = rows.loc[old, 'ShareCode'].map({2: '1/4', 3: '1/2', 4: '3/4'})
    panel = (rows.t.eq('2016-17') & ~dimba & rows.StandCode.eq(2)
             & ~rows.i.str.startswith('cs-17-'))
    omitted = country.derivation_inputs(OMITTED).reset_index()
    screens = omitted.ag_g0a.fillna(omitted.ag_m0a)
    named = country.derivation_inputs(COWPEA).reset_index()
    keys = ['t', 'i', 'plot_id', 'j', 'season']
    from_source = named.groupby(keys, dropna=False).size().sort_index()
    applied = rows.loc[rows.Derivation.eq(COWPEA)]
    relabels = applied.groupby(keys, dropna=False).size().sort_index()
    return {
        'shape': (report.ok, frame.index.is_unique, len(frame)),
        'coordinates': (frame.index.droplevel('j').is_unique,
                        int(rows.planting_obs.str.contains('/row:', regex=False).sum())),
        'sizes': rows.groupby(['t', 'season']).size().tolist(),
        'plot_area_fields': int(frame[['PlotAreaPlanted', 'AreaUnit']].count().sum()),
        'stand': (int(rows.intercropped.sum()), int(rows.intercropped.isna().sum())),
        'share': (int(rows.ShareCategory.count()), 'percent_planted' in rows),
        'unlabelled': int((rows.EntirePlotCode.eq(3) & rows.EntirePlot.isna()).sum()),
        'blank': int(rows[['StandCode', 'EntirePlotCode', 'ShareCode']].isna().all(axis=1).sum()),
        'routing': (int(rows.ScreenConflict.sum()), int(rows.OffRoute.sum())),
        'unknown': (int(rows.j.eq('unknown_crop').sum()), int(rows.plot_id.eq('unknown_plot').sum())),
        'old': (int(old.sum()), int(rows.loc[old, 'ShareCategory'].eq(disputed).sum())),
        'panel': (int(panel.sum()), int(rows.loc[panel, 'Stand'].eq('Mixed stand').sum())),
        'omitted': (len(omitted), int(screens.eq(1).sum()), int(screens.eq(2).sum())),
        'named': (len(named), relabels.equals(from_source), applied.groupby('t').size().tolist()),
    }


@pytest.mark.requires_s3
def test_source_totals_and_public_reads():
    assert _served_counts() == {
        'shape': (True, True, 161956),
        'coordinates': (True, 143),
        'sizes': [1910, 27863, 1224, 9985, 1957, 32264, 3722, 42629, 3997, 36405],
        'plot_area_fields': 0, 'stand': (108446, 600), 'routing': (2296, 67211),
        'share': (88234, False), 'unlabelled': 2, 'blank': 595,
        'unknown': (60, 87), 'old': (174, 174), 'panel': (1594, 1594),
        'omitted': (12861, 5, 664), 'named': (1242, True, [242, 303, 697]),
    }


@pytest.mark.requires_s3
def test_feature_retains_the_country_frame_including_blank_area_columns():
    country = Country('Malawi').plantings()
    feature = Feature('plantings')(['Malawi']).xs('Malawi', level='country')
    assert feature.columns.tolist() == country.columns.tolist()
    same = feature.reorder_levels(country.index.names).sort_index().equals(country.sort_index())
    assert same
