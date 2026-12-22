"""A covered Country hit may replace only selected modern rows in memory."""
import hashlib
import json
from pathlib import Path
import subprocess

import pandas as pd
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, country, local_tools
from lsms_library._wave_column_schema import ABSENT_KEY, KEY, WAVE_KEY
from lsms_library.paths import data_root
from tests.test_gh1742_tanzania_legacy_shock_recovery import own_file_state, rested_legacy
from tests.test_gh1834_tanzania_coping_slots import MODERN, R3, stock_shocks


def forbid(*_, **__):
    raise AssertionError('unexpected fallback/build/write for the opaque warm answer')


def no_remote(monkeypatch):
    monkeypatch.setattr(local_tools, '_ensure_dvc_pulled', forbid)
    monkeypatch.setattr(local_tools, '_try_get_data_file', forbid)
    monkeypatch.setattr(local_tools.DVCFS, 'open', forbid)


def warm_tripwires(monkeypatch, allowed):
    paths, extract = [], country.df_data_grabber

    def observe(path, *args, **kwargs):
        parts = Path(path).parts
        assert len(parts) >= 3 and parts[-2] == 'Data' and parts[-3] in allowed, path
        paths.append(str(path))
        return extract(path, *args, **kwargs)

    monkeypatch.setattr(country, 'df_data_grabber', observe)
    monkeypatch.setattr(country, 'Repo', forbid)
    monkeypatch.setattr(country.Country, '_evict_hashless_wave_caches', forbid)
    monkeypatch.setattr(country.Country, '_has_country_builder', forbid)
    monkeypatch.setattr(country.Wave, '_read_l2_wave_cache', forbid)
    monkeypatch.setattr(country, 'to_parquet', forbid)
    return paths


def request(waves):
    return Country('Tanzania', preload_panel_ids=False).shocks(waves=waves)


def seed(c, visits, files, monkeypatch):
    no_remote(monkeypatch)
    inputs = [(path, path.read_bytes()) for path in files]
    for path, _ in inputs:
        path.unlink()
    wide = c.shocks(waves=[R3, *visits])
    cache = data_root('Tanzania') / 'var' / 'shocks.parquet'
    footer = pq.read_schema(cache).metadata
    assert footer[b'lsms_cache_hash'] == c._table_cache_hash('shocks', [R3, *visits]).encode()
    assert KEY not in footer
    return wide, cache, inputs


def assert_legacy(frame, expected_ids):
    assert set(frame.index.get_level_values('i')) == set(expected_ids)
    assert frame['HowCoped2'].isna().all()


def test_restored_local_source_replaces_current_opaque_country(rested_legacy, monkeypatch):
    c, cold, modern, wave, blob = rested_legacy
    wide, cache, inputs = seed(c, [modern], [blob], monkeypatch)
    before, wave_before = own_file_state(cache), own_file_state(wave)
    reads = warm_tripwires(monkeypatch, [modern])
    decline = request([modern])
    assert_legacy(decline, ['legacy-only'])
    assert reads == []
    for path, raw in inputs:
        path.write_bytes(raw)
    repaired = request([modern])
    pd.testing.assert_frame_equal(repaired, cold)
    assert len(reads) == 1
    assert own_file_state(cache) == before and own_file_state(wave) == wave_before
    # Transience is deliberate: after the approved local operand disappears,
    # no hidden row proof or replacement has escaped onto disk or into memory.
    blob.unlink()
    pd.testing.assert_frame_equal(request([modern]), decline)
    pd.testing.assert_frame_equal(request([R3, modern]), wide, check_dtype=False)
    assert len(reads) == 1
    assert own_file_state(cache) == before and own_file_state(wave) == wave_before


def seed_second(c, first_blob):
    second = MODERN[1]
    source = c[second].file_path / 'Data' / 'hh_sec_r.dta'
    original = source.read_bytes()
    with pd.read_stata(source, iterator=True, convert_categoricals=False) as reader:
        data, labels = reader.read(), reader.value_labels()
    data.assign(y5_hhid='legacy-2020').to_stata(
        source, version=118, write_index=False, value_labels=labels)
    env = country._script_subprocess_env(c.file_path.parent)
    subprocess.run(['make', '-s', f'../{second}/_/shocks.parquet'],
                   check=True, cwd=c.file_path / '_', env=env)
    wave = data_root('Tanzania') / second / '_' / 'shocks.parquet'
    assert b'lsms_cache_hash' not in pq.read_schema(wave).metadata
    checksum = hashlib.md5(original, usedforsecurity=False).hexdigest()
    source.with_name(source.name + '.dvc').write_text(f'outs:\n- md5: {checksum}\n  path: {source.name}\n')
    source.unlink()
    blob = first_blob.parents[1] / checksum[:2] / checksum[2:]
    blob.parent.mkdir(exist_ok=True)
    blob.write_bytes(original)
    got, origin = c[second].grab_data('shocks', _with_origin=True)
    assert type(origin) is str and set(got.index.get_level_values('i')) == {'legacy-2020'}
    assert WAVE_KEY not in pq.read_schema(wave).metadata
    return second, wave, blob


def test_two_requested_modern_waves_recover_all_or_neither(fresh_process_fingerprints, rested_legacy, monkeypatch):
    c, _, first, wave1, blob1 = rested_legacy
    second, wave2, blob2 = seed_second(c, blob1)
    chosen = [second, first]
    with monkeypatch.context() as m:
        original_root = data_root()
        m.setenv('LSMS_DATA_DIR', str(original_root.with_name('cold-two')))
        data_root.cache_clear()
        cold = request(chosen)
    data_root.cache_clear()
    assert cold.index.get_level_values('t').unique().tolist() == chosen
    assert 'HowCoped2' not in cold
    wide, cache, inputs = seed(c, chosen, [blob2, blob1], monkeypatch)
    before = [own_file_state(p) for p in (cache, wave1, wave2)]
    reads = warm_tripwires(monkeypatch, chosen)
    inputs[0][0].write_bytes(inputs[0][1])
    assert_legacy(request(chosen), ['legacy-only', 'legacy-2020'])
    assert reads == []  # the missing second role is known before any extraction
    inputs[1][0].write_bytes(inputs[1][1])
    pd.testing.assert_frame_equal(request(chosen), cold)
    assert len(reads) == 2
    pd.testing.assert_frame_equal(request([R3, *chosen]), wide, check_dtype=False)
    assert len(reads) == 2
    assert [own_file_state(p) for p in (cache, wave1, wave2)] == before


@pytest.mark.parametrize('stage_scope', ['selected', 'covered-other'])
def test_fresh_stage_registration_vetoes_warm_replay(rested_legacy, monkeypatch, stage_scope):
    c, _, modern, wave, blob = rested_legacy
    _, cache, inputs = seed(c, [modern], [blob], monkeypatch)
    path, raw = inputs[0]
    path.write_bytes(raw)
    before = [own_file_state(p) for p in (cache, wave)]
    key = c._table_cache_hash('shocks', [modern])
    assert not c._resolve_materialize_stages('shocks', [modern])
    scope = modern if stage_scope == 'selected' else R3
    (c.file_path.parent / 'dvc.yaml').write_text(f'''stages:
  materialize:
    foreach:
      chosen: {{country: Tanzania, wave: '{scope}', table: shocks}}
    do:
      outs: ['${{item.country}}/${{item.wave}}/_/shocks.parquet']
''')
    assert c._table_cache_hash('shocks', [modern]) == key
    reads = warm_tripwires(monkeypatch, [])
    assert_legacy(request([modern]), ['legacy-only'])
    assert reads == []
    assert [own_file_state(p) for p in (cache, wave)] == before


@pytest.mark.parametrize('rested_legacy', ['custom_mapping'], indirect=True)
def test_override_leaves_warm_opaque_wider_file_alone(rested_legacy, monkeypatch):
    c, _, modern, wave, blob = rested_legacy
    _, cache, [(path, raw)] = seed(c, [modern], [blob], monkeypatch)
    path.write_bytes(raw)
    before = [own_file_state(p) for p in (cache, wave)]
    reads = warm_tripwires(monkeypatch, [])
    assert_legacy(request([modern]), ['legacy-only'])
    assert reads == []
    assert [own_file_state(p) for p in (cache, wave)] == before


def test_proved_wider_hit_never_reopens_its_local_source(rested_legacy, monkeypatch):
    c, cold, modern, wave, _ = rested_legacy
    no_remote(monkeypatch)
    c.shocks(waves=[R3, modern])  # current L1 recovers the modern proof at ordinary creation
    cache = data_root('Tanzania') / 'var' / 'shocks.parquet'
    assert KEY in pq.read_schema(cache).metadata
    before = [own_file_state(p) for p in (cache, wave)]
    reads = warm_tripwires(monkeypatch, [])
    pd.testing.assert_frame_equal(request([modern]), cold, check_dtype=False)
    assert reads == []
    assert [own_file_state(p) for p in (cache, wave)] == before


@pytest.mark.parametrize('rested_legacy', ['bad_stata'], indirect=True)
def test_warm_recovery_preserves_real_local_decode_error(rested_legacy, monkeypatch):
    c, _, modern, wave, blob = rested_legacy
    _, cache, [(path, raw)] = seed(c, [modern], [blob], monkeypatch)
    path.write_bytes(raw)
    before = [own_file_state(p) for p in (cache, wave)]
    reads = warm_tripwires(monkeypatch, [modern])
    with pytest.raises(ValueError, match='no Stata header'):
        request([modern])
    assert len(reads) == 1
    assert [own_file_state(p) for p in (cache, wave)] == before


@pytest.mark.parametrize('malformation', ['overlap', 'unrecorded-column',
                                          'absent-with-rows', 'duplicate-coverage'])
def test_contradictory_sibling_footer_withholds_local_replay(rested_legacy, monkeypatch, malformation):
    c, _, modern, wave, blob = rested_legacy
    _, cache, [(path, raw)] = seed(c, [modern], [blob], monkeypatch)
    table = pq.ParquetFile(cache).read()
    metadata = dict(table.schema.metadata)
    if malformation == 'overlap':
        metadata[KEY] = json.dumps({R3: ['HowCoped2']}).encode()
        metadata[ABSENT_KEY] = json.dumps([R3]).encode()
    elif malformation == 'unrecorded-column':
        metadata[KEY] = json.dumps({R3: ['NoSuchRecordedColumn']}).encode()
    elif malformation == 'absent-with-rows':
        metadata[ABSENT_KEY] = json.dumps([R3]).encode()
    else:
        metadata[b'lsms_cache_waves'] = json.dumps([R3, modern, R3]).encode()
    pq.write_table(table.replace_schema_metadata(metadata), cache)
    path.write_bytes(raw)
    before = [own_file_state(p) for p in (cache, wave)]
    reads = warm_tripwires(monkeypatch, [modern])
    assert_legacy(request([modern]), ['legacy-only'])
    assert reads == []
    assert [own_file_state(p) for p in (cache, wave)] == before


def test_consistent_sibling_proof_allows_local_replay(rested_legacy, monkeypatch):
    c, cold, modern, wave, blob = rested_legacy
    _, cache, [(path, raw)] = seed(c, [modern], [blob], monkeypatch)
    table = pq.ParquetFile(cache).read()
    metadata = dict(table.schema.metadata)
    metadata[KEY] = json.dumps({R3: ['HowCoped2']}).encode()
    pq.write_table(table.replace_schema_metadata(metadata), cache)
    before = [own_file_state(p) for p in (cache, wave)]
    path.write_bytes(raw)
    reads = warm_tripwires(monkeypatch, [modern])
    pd.testing.assert_frame_equal(request([modern]), cold)
    assert len(reads) == 1
    assert [own_file_state(p) for p in (cache, wave)] == before
