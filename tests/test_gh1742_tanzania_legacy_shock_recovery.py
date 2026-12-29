"""A real Make legacy Wave cannot attest today's ordinary Tanzanian YAML."""
import hashlib
import json
import subprocess

import pandas as pd
import pyarrow.parquet as pq
import pytest

from lsms_library import Country, country, local_tools
from lsms_library._wave_column_schema import KEY, WAVE_KEY, decode
from lsms_library.paths import data_root
from tests.test_gh1834_tanzania_coping_slots import MODERN, R3, stock_shocks


@pytest.fixture
def rested_legacy(fresh_process_fingerprints, stock_shocks, monkeypatch, request):
    modern = MODERN[0]
    c = Country('Tanzania', preload_panel_ids=False)
    with monkeypatch.context() as m:
        m.setenv('LSMS_DATA_DIR', str(stock_shocks.with_name('independent')))
        data_root.cache_clear()
        cold = Country('Tanzania', preload_panel_ids=False).shocks(waves=[modern])
    data_root.cache_clear()
    assert 'HowCoped2' not in cold and set(cold.index.get_level_values('i')) == {'invented'}

    # Actually run the stock compiler on an older invented version, then
    # bind the newer generated source as the current ordinary DVC operand.
    source = c[modern].file_path / 'Data' / 'HH_SEC_R.dta'
    original = source.read_bytes()
    with pd.read_stata(source, iterator=True, convert_categoricals=False) as reader:
        data = reader.read()
        labels = reader.value_labels()
    data.assign(sdd_hhid='legacy-only').to_stata(
        source, version=118, write_index=False, value_labels=labels)
    env = country._script_subprocess_env(c.file_path.parent)
    subprocess.run(['make', '-s', f'../{modern}/_/shocks.parquet'],
                   check=True, cwd=c.file_path / '_', env=env)
    wave = stock_shocks / 'Tanzania' / modern / '_' / 'shocks.parquet'
    unhashed = pq.read_schema(wave).metadata
    assert b'lsms_cache_hash' not in unhashed and WAVE_KEY not in unhashed

    mode = getattr(request, 'param', 'stock')
    if mode == 'custom_mapping':
        custom = c[modern].file_path / '_' / 'mapping.py'
        custom.write_text(custom.read_text() + '''

def shocks(frame):
    raise AssertionError('custom YAML must not run for speculative repair')
''')
    elif mode == 'bad_stata':
        original = b'an invented non-Stata source with a correctly declared byte identity'
    raw_cache = stock_shocks / 'dvc-cache'
    monkeypatch.setattr(local_tools, '_DVC_CACHE_DIR', raw_cache)
    original_id = hashlib.md5(original, usedforsecurity=False).hexdigest()
    sidecar = source.with_name(source.name + '.dvc')
    sidecar.write_text(f'outs:\n- md5: {original_id}\n  path: {source.name}\n')
    # Stock refuses a workspace copy of a tracked source. Drop only this
    # invented fixture's old copy, not the current cache Wave.
    source.unlink()
    blob = raw_cache / original_id[:2] / original_id[2:]
    blob.parent.mkdir(parents=True)
    blob.write_bytes(original)
    w = c[modern]
    legacy, origin = w.grab_data('shocks', _with_origin=True)
    assert origin == 'parquet' and type(origin) is str
    assert set(legacy.index.get_level_values('i')) == {'legacy-only'}
    current = pq.read_schema(wave).metadata
    assert current[b'lsms_cache_hash'] == w._input_hash('shocks').encode()
    assert WAVE_KEY not in current
    held = own_file_state(wave)
    again, later_origin = w.grab_data('shocks', _with_origin=True)
    assert later_origin == 'parquet' and type(later_origin) is str
    pd.testing.assert_frame_equal(again, legacy)
    assert own_file_state(wave) == held
    return c, cold, modern, wave, blob


def own_file_state(path):
    st = path.stat()
    return st.st_ino, st.st_mtime_ns, path.read_bytes()


@pytest.mark.parametrize('available', [True, False])
def test_legacy_shock_wave_uses_current_local_yaml_or_keeps_opaque_rows(rested_legacy, monkeypatch,
                                                                       available):
    c, cold, modern, wave, blob = rested_legacy

    def forbid(*_, **__):
        raise AssertionError('not allowed to fetch or reach a warm producer')

    monkeypatch.setattr(local_tools, '_ensure_dvc_pulled', forbid)
    monkeypatch.setattr(local_tools, '_try_get_data_file', forbid)
    monkeypatch.setattr(local_tools.DVCFS, 'open', forbid)
    if not available:
        blob.unlink()
    original_wave = own_file_state(wave)
    wide = c.shocks(waves=[R3, modern])
    assert len(wide) == 4
    assert wide.xs(R3, level='t')['HowCoped2'].dropna().tolist() == ['CHANGED EATING PATTERNS']
    selected = wide.xs(modern, level='t')
    assert set(selected.index.get_level_values('i')) == ({'invented'} if available else {'legacy-only'})
    target = data_root('Tanzania') / 'var' / 'shocks.parquet'
    footer = pq.read_schema(target).metadata
    assert footer[b'lsms_cache_hash'] == c._table_cache_hash('shocks', [R3, modern]).encode()
    assert json.loads(footer[b'lsms_cache_waves']) == [R3, modern]
    receipt = decode(footer.get(KEY)) or {}
    assert (modern in receipt) == available
    assert not available or 'HowCoped2' not in receipt[modern]
    assert own_file_state(wave) == original_wave
    before = own_file_state(target)
    if available:
        blob.unlink()  # the admitted current key is still based on its sidecar
    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    monkeypatch.setattr(country, 'Repo', forbid)
    monkeypatch.setattr(country.Country, '_evict_hashless_wave_caches', forbid)
    monkeypatch.setattr(country.Wave, '_read_l2_wave_cache', forbid)
    warm = Country('Tanzania', preload_panel_ids=False).shocks(waves=[modern])
    if available:
        pd.testing.assert_frame_equal(warm, cold, check_dtype=False)
    else:
        assert set(warm.index.get_level_values('i')) == {'legacy-only'}
        assert warm['HowCoped2'].isna().all()
    assert own_file_state(target) == before
    assert own_file_state(wave) == original_wave


@pytest.mark.parametrize('rested_legacy', ['custom_mapping'], indirect=True)
def test_current_opaque_shocks_never_speculatively_runs_custom_mapping(rested_legacy):
    c, _, modern, wave, _ = rested_legacy
    old = own_file_state(wave)
    selected = c.shocks(waves=[R3, modern]).xs(modern, level='t')
    assert set(selected.index.get_level_values('i')) == {'legacy-only'}
    target = data_root('Tanzania') / 'var' / 'shocks.parquet'
    assert KEY not in pq.read_schema(target).metadata
    assert own_file_state(wave) == old


@pytest.mark.parametrize('rested_legacy', ['bad_stata'], indirect=True)
def test_current_opaque_shocks_does_not_hide_real_local_decode_error(rested_legacy):
    c, _, modern, wave, _ = rested_legacy
    old = own_file_state(wave)
    with pytest.raises(ValueError, match='no Stata header'):
        c.shocks(waves=[R3, modern])
    assert own_file_state(wave) == old
    assert not (data_root('Tanzania') / 'var' / 'shocks.parquet').exists()
