"""Source-free tests of admission at the ordinary YAML Wave write boundary."""
import os
from pathlib import Path
import inspect
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

from lsms_library import Country, country, local_tools

WAVE = '2010-11'
TABLE = 'sample'
YAML_A = """sample:
    file: GSEC1.csv
    idxvars:
        i: HHID
    myvars:
        v: comm
        weight: wgt_a
"""
YAML_B = YAML_A.replace('wgt_a', 'wgt_b')


@pytest.fixture
def fixture(tmp_path, monkeypatch):
    root = tmp_path / 'countries'
    data = tmp_path / 'data'
    cfg = root / 'Uganda' / '_'
    directory = root / 'Uganda' / WAVE
    sources = directory / 'Data'
    for path in (cfg, directory / '_', sources):
        path.mkdir(parents=True)
    (cfg / 'data_scheme.yml').write_text(
        "Country: Uganda\nWaves: ['2010-11']\nData Scheme:\n"
        "  sample:\n    index: (t,i)\n    v: str\n    weight: float\n")
    config = directory / '_' / 'data_info.yml'
    config.write_text(YAML_A)
    csv = sources / 'GSEC1.csv'
    csv.write_text('HHID,comm,wgt_a,wgt_b\ninvented,105,7,9\ninvented-ref,206,9,9\n')
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    wave = Country('Uganda', preload_panel_ids=False)[WAVE]
    return SimpleNamespace(wave=wave, config=config, csv=csv, data=data,
                           output=data / 'Uganda' / WAVE / '_' / 'sample.parquet')


def _replace_yaml(path, content=YAML_B):
    initial = path.stat()
    temporary = path.with_suffix('.staged')
    temporary.write_text(content)
    os.utime(temporary, ns=(initial.st_atime_ns, initial.st_mtime_ns))
    temporary.replace(path)
    if content == YAML_B:
        current = path.stat()
        assert (current.st_size, current.st_mtime_ns) == (initial.st_size, initial.st_mtime_ns)


def _expect_refusal(caught):
    assert caught.type is country.WaveInputGenerationError


def test_cold_build_rereads_yaml_after_the_route_was_selected(fixture, monkeypatch):
    initial = fixture.wave._input_hash(TABLE)

    def switch_after_old_block(request, path):
        assert request == TABLE and path == fixture.output
        _replace_yaml(fixture.config)
        return None

    monkeypatch.setattr(fixture.wave, '_read_l2_wave_cache', switch_after_old_block)
    result = fixture.wave.grab_data(TABLE)
    assert result['weight'].tolist() == [9, 9]
    assert result['v'].tolist() == [105, 206]
    current = fixture.wave._input_hash(TABLE)
    assert current != initial
    assert local_tools.read_parquet_cache_hash(fixture.output) == current


def test_yaml_removed_after_initial_read_is_not_a_fallback(fixture, monkeypatch):
    def switch_after_old_block(request, path):
        _replace_yaml(fixture.config, '{}\n')
        return None

    def forbidden(*args, **kwargs):
        pytest.fail('the stale YAML request must not run any producer')

    monkeypatch.setattr(fixture.wave, '_read_l2_wave_cache', switch_after_old_block)
    monkeypatch.setattr(country, 'df_data_grabber', forbidden)
    monkeypatch.setattr(country, '_build_wave_script_target', forbidden)
    with pytest.raises(Exception, match='could not bind YAML inputs') as caught:
        fixture.wave.grab_data(TABLE)
    _expect_refusal(caught)
    assert not fixture.output.exists()


@pytest.mark.parametrize('empty', [False, True])
def test_persistent_drift_refuses_even_empty_yaml_wave_completion(fixture, monkeypatch, empty):
    if empty:
        fixture.csv.write_text('HHID,comm,wgt_a,wgt_b\n')
    extract = country.df_data_grabber

    def switch_after_extract(*args, **kwargs):
        frame = extract(*args, **kwargs)
        assert frame.empty == empty
        _replace_yaml(fixture.config)
        return frame

    monkeypatch.setattr(country, 'df_data_grabber', switch_after_extract)
    with pytest.raises(Exception, match='inputs changed during Wave build') as caught:
        fixture.wave.grab_data(TABLE)
    _expect_refusal(caught)
    assert not fixture.output.exists()


def test_late_swap_cannot_replace_the_checked_stamp(fixture, monkeypatch):
    fingerprint = fixture.wave._input_hash
    initial = fingerprint(TABLE)
    calls = []

    def switch_after_check(request):
        value = fingerprint(request)
        calls.append(value)
        if len(calls) == 2:
            _replace_yaml(fixture.config)
        return value

    monkeypatch.setattr(fixture.wave, '_input_hash', switch_after_check)
    result, origin = fixture.wave.grab_data(TABLE, _with_origin=True)
    assert origin == 'materialized'
    assert calls == [initial, initial]
    assert result['weight'].tolist() == [7, 9]
    assert local_tools.read_parquet_cache_hash(fixture.output) == initial

    # The late change leaves a stale A receipt under B. A fresh Country
    # must rebuild, not accept the A Wave as holding the B generation.
    country_b = Country('Uganda', preload_panel_ids=False)
    updated = country_b.sample(waves=[WAVE])
    assert updated['weight'].tolist() == [1., 1.]  # Country normalizes its weights
    assert updated['v'].astype(str).tolist() == ['105', '206']
    assert local_tools.read_parquet_cache_hash(fixture.output) != initial


def test_missing_generation_cannot_create_hashless_yaml_wave(fixture, monkeypatch):
    monkeypatch.setattr(fixture.wave, '_input_hash', lambda request: None)
    with pytest.raises(Exception, match='could not bind YAML inputs') as caught:
        fixture.wave.grab_data(TABLE)
    _expect_refusal(caught)
    assert not fixture.output.exists()


def test_warm_hit_only_hashes_for_the_existing_reader(fixture, monkeypatch):
    cold = fixture.wave.grab_data(TABLE)
    fingerprint = fixture.wave._input_hash
    calls = []

    def record(request):
        calls.append(request)
        return fingerprint(request)

    def forbidden(*args, **kwargs):
        pytest.fail('a warm hit must not call the YAML extractor')

    monkeypatch.setattr(fixture.wave, '_input_hash', record)
    monkeypatch.setattr(country, 'df_data_grabber', forbidden)
    warm, origin = fixture.wave.grab_data(TABLE, _with_origin=True)
    pd.testing.assert_frame_equal(warm, cold)
    assert origin == 'parquet' and calls == [TABLE]


def test_no_cache_never_takes_the_yaml_publication_snapshot(fixture, monkeypatch):
    monkeypatch.setenv('LSMS_NO_CACHE', 'true')
    extract = country.df_data_grabber

    def forbidden(*args, **kwargs):
        pytest.fail('no-cache Wave must not fingerprint for publication')

    def switch_after_extract(*args, **kwargs):
        frame = extract(*args, **kwargs)
        _replace_yaml(fixture.config)
        return frame

    monkeypatch.setattr(fixture.wave, '_input_hash', forbidden)
    monkeypatch.setattr(country, 'df_data_grabber', switch_after_extract)
    result, origin = fixture.wave.grab_data(TABLE, _with_origin=True)
    assert origin == 'memory' and result['weight'].tolist() == [7, 9]
    assert not fixture.output.exists()


def test_direct_script_route_does_not_take_the_yaml_publication_snapshot(fixture, monkeypatch):
    fixture.config.write_text('{}\n')
    (fixture.config.parent / 'sample.py').touch()
    index = pd.MultiIndex.from_tuples([(WAVE, 'invented')], names=('t', 'i'))
    inherited = pd.DataFrame({'v': ['105'], 'weight': [7]}, index=index)

    def forbidden(*args, **kwargs):
        pytest.fail('script dispatch must not take the YAML publication snapshot')

    monkeypatch.setattr(fixture.wave, '_input_hash', forbidden)
    monkeypatch.setattr(fixture.wave, '_fresh_script_parquet',
                        lambda request, candidates: (fixture.output, inherited, False))
    monkeypatch.setattr(country, '_replay_wave_stamp', lambda *args: None)
    result, origin = fixture.wave.grab_data(TABLE, _with_origin=True)
    assert origin == 'parquet' and result['weight'].tolist() == [7]
    assert not fixture.output.exists()



@pytest.mark.parametrize('public_country', [False, True])
def test_yaml_disappearing_after_reread_exists_is_not_unavailable_source(
        fixture, monkeypatch, caplog, public_country):
    original_exists = Path.exists
    original_hash = country.Wave._input_hash
    armed = False
    removed = []

    def fingerprint(wave, request):
        nonlocal armed
        value = original_hash(wave, request)
        # Country computes hashes before reaching Wave. Arm only after
        # the cold generation snapshot made by the Wave caller itself.
        if sys._getframe(1).f_code is inspect.unwrap(country.Wave.grab_data).__code__:
            armed = True
        return value

    def exists(path):
        present = original_exists(path)
        if armed and path == fixture.config and present and not removed:
            path.replace(path.with_suffix('.moved'))
            removed.append(path)
        return present

    def forbidden(*args, **kwargs):
        pytest.fail('a disappearing YAML must be refused before any producer')

    monkeypatch.setattr(country.Wave, '_input_hash', fingerprint)
    monkeypatch.setattr(Path, 'exists', exists)
    monkeypatch.setattr(country, 'df_data_grabber', forbidden)
    monkeypatch.setattr(country, '_build_wave_script_target', forbidden)
    repo_paths = []
    if public_country:
        root = fixture.config.parents[3]
        config = root / '.dvc' / 'config'
        config.parent.mkdir()
        config.write_text('[core]\n    no_scm = true\n')
        original_repo = country.Repo

        def repo(path):
            result = original_repo(path)
            repo_paths.append(Path(path))
            return result

        monkeypatch.setattr(country, 'Repo', repo)
        call = lambda: fixture.wave.country.sample(waves=[WAVE])
    else:
        call = lambda: fixture.wave.grab_data(TABLE)

    with pytest.raises(Exception, match='before Wave build') as caught:
        call()
    _expect_refusal(caught)
    assert isinstance(caught.value.__cause__, FileNotFoundError)
    assert Path(caught.value.__cause__.filename) == fixture.config
    assert removed == [fixture.config]
    if public_country:
        assert repo_paths == [root]
        assert 'Falling back to manual aggregation' not in caplog.text
    assert not fixture.output.exists()
    assert not (fixture.output.parents[2] / 'var' / 'sample.parquet').exists()


def test_genuine_wave_operand_missing_remains_a_source_exception(fixture, monkeypatch):
    missing = FileNotFoundError('invented Wave operand unavailable')

    def reader(*args, **kwargs):
        raise missing

    monkeypatch.setattr(country, 'df_data_grabber', reader)
    with pytest.raises(FileNotFoundError) as caught:
        fixture.wave.grab_data(TABLE)
    assert caught.value is missing and not fixture.output.exists()
