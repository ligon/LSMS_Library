"""Original Malawi 2016 crop-month provenance on the Wave and ordinary API."""
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml

from lsms_library import Country, country as ct, datetime_parse as dt, local_tools as lt


TABLE = 'crop_production'
WAVE = '2016-17'
LEGACY = ['2010-11', '2013-14', '2019-20', '2024-25']
ALL = sorted([WAVE, *LEGACY])


def roles(**fault):
    cols = dt._date_receipt_columns('Malawi', TABLE, WAVE)
    assert len(cols) == 6
    counts = dict.fromkeys((*dt._PARTITION, *dt._SUBSETS), 0)
    reports = [{**counts, 'country': 'Malawi', 'table': TABLE,
                'wave': WAVE, 'wave_folder': WAVE, 'calendar': 'gregorian',
                'kind': 'month', 'site': 'parse_datetime', 'column': col,
                'n': 1, 'parsed': 1} for col in cols]
    reports[0].update(fault)
    return reports


def stage_file(path, wave, receipt=None, **metadata):
    path.parent.mkdir(parents=True, exist_ok=True)
    index = pd.MultiIndex.from_tuples([(wave, 'toy', '1', 'beans', 'kg', 'shelled',
                                      'reported:beans')], names=[
                                          't', 'i', 'plot_id', 'j', 'u', 'condition', 'production_obs'])
    table = pa.Table.from_pandas(pd.DataFrame({'Quantity': [41.]}, index=index))
    stamps = {**(table.schema.metadata or {}), **{k.encode(): v for k, v in metadata.items()}}
    if receipt is not None:
        stamps[b'lsms_datetime_audit'] = json.dumps(receipt).encode()
    # GH #2079: a Wave output carries the stamp its launch handed over (what
    # to_parquet writes inside the scope); a var/ file gets none.
    with ct._launch_wave_stamp(Country('Malawi', preload_panel_ids=False)[wave], TABLE):
        launched = lt._wave_stamp_for(path)
    if launched:
        stamps[lt._WAVE_STAMP_KEY] = launched
    pq.write_table(table.replace_schema_metadata(stamps), path)


@pytest.fixture
def synthetic(tmp_path, monkeypatch):
    countries = tmp_path / 'countries'
    country = countries / 'Malawi'
    common = country / '_'
    common.mkdir(parents=True)
    (common / 'Makefile').write_text('%.parquet: %.py\n\t(cd $(@D) && python ./$(<F))\n')
    (common / f'{TABLE}.py').write_text('raise AssertionError("unreviewed Country compiler")\n')
    (common / 'data_scheme.yml').write_text(yaml.safe_dump({
        'Country': 'Malawi', 'Waves': ALL,
        'Data Scheme': {TABLE: {'index': '(t, i, plot_id, j, u, condition, production_obs)',
                                'Quantity': 'float', 'materialize': 'make'}},
    }))
    for w in ALL:
        folder = country / w / '_'
        folder.mkdir(parents=True)
        (folder / 'data_info.yml').write_text('{}\n')
        (folder / f'{TABLE}.py').write_text('pass\n')
    (countries / '.dvc').mkdir()
    (countries / '.dvc/config').write_text('[core]\n    no_scm = true\n')
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(countries))
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_DATE_STRICT', '1')
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
    monkeypatch.setattr(dt, '_DATETIME_LEDGER', {})
    monkeypatch.setattr(ct, '_DATETIME_LEDGER', dt._DATETIME_LEDGER)
    monkeypatch.setattr(ct, '_REBUILD_HISTORY', {})
    actor = Country('Malawi', preload_panel_ids=False)
    assert actor.file_path == country
    actor.sample = lambda: pd.DataFrame({'v': ['toy-cluster']},
                                        index=pd.MultiIndex.from_tuples(
                                            [(WAVE, 'toy')], names=['t', 'i']))
    return actor, tmp_path / 'data'


def test_old_direct_footer_is_not_strict_evidence(synthetic, monkeypatch):
    actor, _ = synthetic
    wave = actor[WAVE]
    path, = wave._script_parquet_candidates(TABLE)
    stage_file(path, WAVE)
    before = path.read_bytes()
    monkeypatch.setattr(ct, '_build_wave_script_target',
                        lambda *args, **kwargs: pytest.fail('strict read reran a recipe'))
    with pytest.raises(dt.DatetimeParseError, match='no unique usable month-parse report'):
        wave.crop_production()
    assert path.read_bytes() == before


@pytest.mark.parametrize('fault', [{'country': 'Mali'}, {'from_cache': True}, {'wave_folder': '2019-20'},
                                  {'duplicate': True}])
def test_only_original_complete_2016_footer_is_usable(synthetic, fault):
    actor, _ = synthetic
    wave = actor[WAVE]
    path, = wave._script_parquet_candidates(TABLE)
    if 'duplicate' in fault:
        receipt = roles()
        receipt[1] = receipt[0]
    else:
        receipt = roles(**fault)
    stage_file(path, WAVE, receipt)
    with pytest.raises(dt.DatetimeParseError, match='no unique usable month-parse report'):
        wave.crop_production()


def test_opened_zero_operand_and_legacy_years(synthetic):
    actor, _ = synthetic
    for w in ALL:
        wave = actor[w]
        path, = wave._script_parquet_candidates(TABLE)
        stage_file(path, w, roles(n=0, parsed=0) if w == WAVE else None)
        assert wave.crop_production()['Quantity'].tolist() == [41.]
    assert any(r['n'] == 0 for r in dt.datetime_reports('Malawi', TABLE))


@pytest.mark.parametrize('selection', [[WAVE], [LEGACY[0], WAVE]])
def test_selected_no_2016_artifact_never_stamps(synthetic, monkeypatch, selection):
    actor, data = synthetic
    monkeypatch.setattr(ct, '_build_wave_script_target', lambda *args, **kwargs: None)
    stage_file(actor[LEGACY[0]]._script_parquet_candidates(TABLE)[0], LEGACY[0],
               lsms_cache_hash=actor[LEGACY[0]]._input_hash(TABLE).encode())
    with pytest.raises(dt.DatetimeParseError, match='no completed physical Wave'):
        actor.crop_production(waves=selection)
    assert not (data / 'Malawi/var/crop_production.parquet').exists()


@pytest.mark.parametrize('condition', ['bad', 'missing', 'no-artifact'])
def test_legacy_subset_union_scopes_2016_proof(synthetic, monkeypatch, condition):
    actor, data = synthetic
    legacy = LEGACY[0]
    target = data / 'Malawi/var/crop_production.parquet'
    stage_file(target, WAVE, lsms_cache_hash=b'old', lsms_cache_waves=json.dumps([WAVE]).encode())
    stage_file(actor[legacy]._script_parquet_candidates(TABLE)[0], legacy,
               lsms_cache_hash=actor[legacy]._input_hash(TABLE).encode())
    wave_path, = actor[WAVE]._script_parquet_candidates(TABLE)
    bad = roles(parsed=0, out_of_range=1)
    if condition != 'no-artifact':
        stage_file(wave_path, WAVE, bad if condition == 'bad' else bad[:-1],
                   lsms_cache_hash=actor[WAVE]._input_hash(TABLE).encode())
    monkeypatch.setattr(ct, '_build_wave_script_target', lambda *args, **kwargs: None)
    observed = actor.crop_production(waves=[legacy])
    assert observed.index.get_level_values('t').unique().tolist() == [legacy]
    cover = lt.read_parquet_cache_waves(target)
    receipt = lt.read_parquet_datetime_audit(target)
    before = target.read_bytes()
    if condition == 'bad':
        assert set(cover) == {legacy, WAVE}
        assert len(receipt)==6 and receipt[0]['out_of_range']==1
        with pytest.raises(dt.DatetimeParseError, match='out_of_range=1'):
            actor.crop_production(waves=[WAVE])
    else:
        assert cover == [legacy] and not receipt
        with pytest.raises(dt.DatetimeParseError, match='no (unique usable|completed physical)'):
            actor.crop_production(waves=[WAVE])
    assert target.read_bytes() == before


@pytest.mark.parametrize('assume', [False, True])
def test_make_country_footer_is_not_ordinary_proof(synthetic, assume, monkeypatch):
    actor, data = synthetic
    target = data / 'Malawi/var/crop_production.parquet'
    stage_file(target, WAVE, roles(), lsms_cache_hash=actor._table_cache_hash(TABLE, [WAVE]).encode(),
               lsms_cache_waves=json.dumps([WAVE]).encode(), lsms_make_inputs=b'{}')
    actor.assume_cache_fresh = assume
    before = target.read_bytes()
    monkeypatch.setattr(ct, '_build_wave_script_target', lambda *args, **kwargs: None)
    with pytest.raises(dt.DatetimeParseError, match='no completed physical Wave'):
        actor.crop_production(waves=[WAVE])
    assert target.read_bytes() == before


def test_configured_stage_is_not_receipt_authority(synthetic, monkeypatch):
    actor, _ = synthetic
    original = actor._resolve_materialize_stages
    monkeypatch.setattr(actor, '_resolve_materialize_stages',
                        lambda table, waves: [object()] if waves == [WAVE] else original(table, waves))
    with pytest.raises(dt.DatetimeParseError, match='physical Wave, not a stage'):
        actor.crop_production(waves=[WAVE])
    with pytest.raises(dt.DatetimeParseError, match='no completed physical Wave'):
        actor[WAVE].crop_production()
