"""Ordinary Mali 2018-19 plot_features must build from the country source it hashes."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import py_compile
import shutil
import struct
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import __file__ as package_file

WAVE = '2018-19'
TABLE = 'plot_features'
PACKAGE = Path(package_file).resolve().parent
STOCK = PACKAGE / 'countries' / 'Mali'
STATA = 's16a_me_mli2018.dta'


def fixture(tmp_path):
    config = tmp_path / 'countries' / 'Mali'
    for folder in ('', WAVE):
        src, dst = STOCK / folder / '_', config / folder / '_'
        dst.mkdir(parents=True, exist_ok=True)
        for p in src.iterdir():
            if p.is_file() and (p.suffix in {'.py', '.yml', '.org'} or p.name == 'Makefile'):
                shutil.copyfile(p, dst / p.name)
    source = config / WAVE / 'Documentation' / 'SOURCE.org'
    source.parent.mkdir()
    shutil.copyfile(STOCK / WAVE / 'Documentation' / source.name, source)
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    # This projection registers one actual Wave, not a replacement Sample.
    stock_data = config / WAVE / 'Data'
    stock_data.mkdir()
    inputs = {
        STATA: dict(grappe=[12, 12], menage=[3, 3], s16aq02=[2, 2], s16aq03=[10, 11],
                    s16aq47=[2., float('nan')], s16aq45=[1, 2], s16aq09a=[1.25, 30000.],
                    s16aq09b=[1, 2], s16aq10=[1, 2], s16aq13=[1, 2], s16aq18=[1, 2],
                    s16aq17=[1, 4], s16aq19=[1, 2], s16aq20=[1, 2]),
        's00_me_mli2018.dta': dict(grappe=[12], menage=[3], s00q01=['Kayes'], s00q04=['Rural']),
        'ehcvm_ponderations_mli2018.dta': dict(grappe=[12], hhweight=[2.]),
    }
    blobs = {}
    for name, values in inputs.items():
        generated = tmp_path / name
        pd.DataFrame(values).to_stata(generated, version=118, write_index=False)
        payload = generated.read_bytes()
        address = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        (stock_data / f'{name}.dvc').write_text(
            f'outs:\n- md5: {address}\n  size: {len(payload)}\n  path: {name}\n')
        blobs[name] = address, payload
        assert not (stock_data / name).exists()
    return config, blobs


def blob(root, address):
    return root / 'dvc-cache' / address[:2] / address[2:]


def area(frame):
    return frame.xs('2_10', level='plot_id').Area.item()


def child(mode):
    from lsms_library import Country, country, local_tools
    from lsms_library.paths import countries_root, data_root

    assert PACKAGE == Path(os.environ['PLOT_FEATURE_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert data_root() == Path(os.environ['LSMS_DATA_DIR'])
    model = Country('Mali', preload_panel_ids=False)
    assert model.waves == [WAVE]
    assert TABLE not in model[WAVE].resources and TABLE in model[WAVE].data_scheme
    assert model._owned_wave_contract(TABLE) is None  # this is the ordinary relative Make path
    key = model._table_cache_hash(TABLE, [WAVE])
    wave_key = model[WAVE]._input_hash(TABLE)
    assert key and wave_key
    if mode == 'warm':
        def forbid(*_, **__):
            raise AssertionError('warm Country/Sample must not run a producer')
        country._build_wave_script_target = forbid
        country.df_data_grabber = forbid

    served = model.plot_features(waves=[WAVE])
    assert served.index.names == ['i', 't', 'v', 'plot_id'] and served.index.is_unique
    assert list(served.index) == [('12003', WAVE, '12', '2_10'), ('12003', WAVE, '12', '2_11')]
    assert served.SelfReportedArea.tolist() == [1.25, 3.]
    assert served.xs('2_11', level='plot_id').Area.item() == 3.
    assert served.AreaUnit.tolist() == ['hectares', 'hectares']

    target = data_root('Mali') / 'var' / f'{TABLE}.parquet'
    wave = data_root('Mali') / WAVE / '_' / f'{TABLE}.parquet'
    sample = data_root('Mali') / 'var' / 'sample.parquet'
    assert local_tools.read_parquet_cache_hash(target) == key
    assert local_tools.read_parquet_cache_waves(target) == [WAVE]
    assert local_tools.read_parquet_cache_hash(sample) == model._table_cache_hash('sample', [WAVE])
    assert local_tools.read_parquet_cache_hash(wave) is None
    leaf = pd.read_parquet(wave)
    assert list(leaf.index) == [(WAVE, '12003', '2_10'), (WAVE, '12003', '2_11')]
    expected_sha = os.environ['PLOT_FEATURE_S16A_SHA']
    assert leaf.attrs['_mali2018_s16a_operand'] == {'version': 1, 'role': TABLE, 'sha256': expected_sha}
    assert served.attrs['_parcel_operand_sources']['Mali'][WAVE]['sha256'] == expected_sha
    assert area(leaf) == area(served)
    served.to_pickle(data_root() / f'{mode}.pickle')
    (data_root() / f'{mode}.json').write_text(json.dumps([key, wave_key]))


def launch(config, root, sources, mode):
    if mode == 'cold':
        for address, payload in sources.values():
            target = blob(root, address)
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(payload)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_BUILD_WORKERS': '1', 'LSMS_MAKE_JOBS': '1',
           'PLOT_FEATURE_PACKAGE': str(PACKAGE), 'PYTHONDONTWRITEBYTECODE': '1',
           'PLOT_FEATURE_S16A_SHA': hashlib.sha256(sources[STATA][1]).hexdigest()}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS', 'PYTHONPYCACHEPREFIX'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__, mode], cwd=PACKAGE.parent, env=env,
                   check=True, timeout=75)
    assert not list(config.rglob('*.parquet'))
    return pd.read_pickle(root / f'{mode}.pickle'), json.loads((root / f'{mode}.json').read_text())


def products(root):
    return [(p.relative_to(root), p.stat().st_ino, p.stat().st_mtime_ns, hashlib.sha256(p.read_bytes()).digest())
            for p in sorted((root / 'Mali').rglob('*.parquet'))]


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the actual GNU Make stock wave script')
def test_stock_plot_features_uses_current_hash_named_country_module(tmp_path):
    config, sources = fixture(tmp_path)
    source = config / '_/mali.py'
    old, stat_a = source.read_bytes(), source.stat()
    pyc = Path(py_compile.compile(str(source), cfile=importlib.util.cache_from_source(str(source)),
                                 doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    old_pyc = pyc.read_bytes()
    _, flags, mtime, size = struct.unpack('<IIII', old_pyc[:16])
    assert (flags, mtime, size) == (0, int(stat_a.st_mtime), len(old))
    a, keys_a = launch(config, tmp_path / 'a', sources, 'cold')
    assert area(a) == 2.

    token = b'use_gps = (gps_flag == 1) & area_gps.notna()'
    assert old.count(token) == 1
    updated = old.replace(token, token.replace(b'== 1', b'== 2'))
    source.write_bytes(updated)
    os.utime(source, ns=(stat_a.st_atime_ns, stat_a.st_mtime_ns))
    assert (source.stat().st_size, source.stat().st_mtime_ns) == (stat_a.st_size, stat_a.st_mtime_ns)
    assert pyc.read_bytes() == old_pyc

    managed_b = tmp_path / 'stale-b'
    b, keys_b = launch(config, managed_b, sources, 'cold')
    assert all(a != b for a, b in zip(keys_a, keys_b))
    before = products(managed_b)
    sidecar = config / WAVE / 'Data' / (STATA + '.dvc')
    declaration = sidecar.read_bytes()
    l1, parked = blob(managed_b, sources[STATA][0]), tmp_path / 'parked-s16a'
    l1.rename(parked)
    try:
        warm, keys_warm = launch(config, managed_b, sources, 'warm')
        assert keys_warm == keys_b and products(managed_b) == before
        assert not l1.exists() and sidecar.read_bytes() == declaration
    finally:
        parked.rename(l1)

    held = pyc.with_suffix('.held')
    pyc.rename(held)
    try:
        clean, keys_clean = launch(config, tmp_path / 'clean-b', sources, 'cold')
    finally:
        held.rename(pyc)
    assert keys_clean == keys_b and pyc.read_bytes() == old_pyc
    expected = a.copy()
    expected.loc[expected.index.get_level_values('plot_id') == '2_10', 'Area'] = 1.25
    pd.testing.assert_frame_equal(clean, expected, check_exact=True)
    assert [area(frame) for frame in (b, warm)] == [1.25, 1.25]
    for frame in (a, b, warm, clean):
        assert frame.attrs == clean.attrs
    pd.testing.assert_frame_equal(b, clean, check_exact=True)
    pd.testing.assert_frame_equal(warm, clean, check_exact=True)


if __name__ == '__main__':
    child(*sys.argv[1:])
