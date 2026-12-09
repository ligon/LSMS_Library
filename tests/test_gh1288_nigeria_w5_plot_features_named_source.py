"""Nigeria W5 stock plot_features must execute the country helper it hashes."""
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import py_compile
import shutil
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import __file__ as package_file

PACKAGE = Path(package_file).resolve().parent
STOCK = PACKAGE / 'countries' / 'Nigeria'
TABLE = 'plot_features'
FOLDER = '2023-24'
PP, PH = '2023Q3', '2024Q1'


def prepare(tmp_path):
    config = tmp_path / 'countries' / 'Nigeria'
    for scope in ('', FOLDER):
        dest = config / scope / '_'
        dest.mkdir(parents=True)
        for file in (STOCK / scope / '_').iterdir():
            if file.is_file() and (file.suffix in ('.py', '.yml', '.org') or file.name == 'Makefile'):
                shutil.copyfile(file, dest / file.name)
    dest = config / FOLDER / 'Documentation'
    dest.mkdir(parents=True)
    shutil.copyfile(STOCK / FOLDER / 'Documentation/SOURCE.org', dest / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    directory = 'Post Planting Wave 5/Agriculture/'
    keys = dict(hhid=[9012] * 3, plotid=[1, 2, 3])
    frames = {
        directory + 'sect11a1_plantingw5.dta': dict(
            keys, s11aq3_number=[1.25, 3., 7.], s11aq3_unit=[6, 6, 1],
            s11mq3=[20000., float('nan'), float('nan')]),
        directory + 'sect11b1_plantingw5.dta': dict(
            keys, s11b1q4=[1, 2, 3], s11b1q4b=[1, 2, 3], s11b1q61=[1, 2, 3],
            s11b1q56=[1, 2, 2], s11b1q8=[1, 2, 1], s11b1q66=[2, 1, 2],
            s11b1q44=[1, 2, 2]),
    }
    inputs = {}
    for name, columns in frames.items():
        source = tmp_path / 'invented' / name
        source.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(columns).to_stata(source, version=118, write_index=False)
        payload = source.read_bytes()
        address = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        sidecar = config / FOLDER / 'Data' / (name + '.dvc')
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        sidecar.write_text(f'outs:\n- md5: {address}\n  size: {len(payload)}\n  path: {source.name}\n')
        inputs[address] = payload
    return config, inputs


def child():
    from lsms_library import Country, local_tools
    from lsms_library.paths import countries_root, data_root
    assert PACKAGE == Path(os.environ['PLOT_FEATURE_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert local_tools._DVC_CACHE_DIR == data_root() / 'dvc-cache'
    model = Country('Nigeria', preload_panel_ids=False)
    wave = model[PP]
    assert TABLE in wave.data_scheme and TABLE not in wave.resources
    expected = [model._table_cache_hash(TABLE, [PP]), wave._input_hash(TABLE),
                model[PH]._input_hash(TABLE)]
    assert all(expected)
    frame = wave.plot_features()
    assert frame.index.names == ['t', 'i', 'plot_id']
    assert list(frame.index) == [(PP, '9012', p) for p in ('1', '2', '3')]
    assert frame.AreaUnit.tolist() == ['hectares', 'hectares', 'heaps']
    assert frame.xs('2', level='plot_id').Area.item() == 3.
    assert frame.xs('3', level='plot_id').Area.isna().all()
    assert frame.PlotSlope.isna().all()
    assert frame.TenureSystem.notna().any()
    leaf = data_root('Nigeria') / FOLDER / '_' / f'{TABLE}.parquet'
    assert leaf.is_file() and local_tools.read_parquet_cache_hash(leaf) is None
    assert not (data_root('Nigeria') / 'var' / f'{TABLE}.parquet').exists()
    frame.to_pickle(data_root() / 'answer.pickle')
    (data_root() / 'keys.json').write_text(json.dumps(expected))


def run(config, root, inputs):
    for address, payload in inputs.items():
        target = root / 'dvc-cache' / address[:2] / address[2:]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(payload)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1',
           'LSMS_BUILD_WORKERS': '1', 'LSMS_MAKE_JOBS': '1',
           'PLOT_FEATURE_PACKAGE': str(PACKAGE), 'PYTHONDONTWRITEBYTECODE': '1'}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS', 'PYTHONPYCACHEPREFIX'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__], cwd=PACKAGE.parent,
                   env=env, check=True, timeout=75)
    assert not list(config.rglob('*.parquet'))
    return pd.read_pickle(root / 'answer.pickle'), json.loads((root / 'keys.json').read_text())


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='uses the relative stock GNU Make producer')
def test_plot_wave_executes_current_country_source(tmp_path):
    config, inputs = prepare(tmp_path)
    helper = config / '_/nigeria.py'
    previous, stat = helper.read_bytes(), helper.stat()
    pyc = Path(py_compile.compile(str(helper), cfile=importlib.util.cache_from_source(str(helper)),
                                 doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    old_bytecode = pyc.read_bytes()
    original, old_keys = run(config, tmp_path / 'original', inputs)
    assert original.xs('1', level='plot_id').Area.item() == 2.
    token = b'SQM_PER_HECTARE = 10000.0'
    assert previous.count(token) == 1
    helper.write_bytes(previous.replace(token, token.replace(b'10000', b'20000')))
    os.utime(helper, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert (helper.stat().st_size, helper.stat().st_mtime_ns) == (stat.st_size, stat.st_mtime_ns)
    actual, current_keys = run(config, tmp_path / 'stale-bytecode', inputs)
    assert all(a != b for a, b in zip(old_keys, current_keys))
    assert pyc.read_bytes() == old_bytecode
    held = pyc.with_suffix('.held')
    pyc.rename(held)
    try:
        expected, exact_keys = run(config, tmp_path / 'clean-reference', inputs)
    finally:
        held.rename(pyc)
    assert current_keys == exact_keys
    assert expected.xs('1', level='plot_id').Area.item() == 1.
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    assert actual.attrs == expected.attrs


if __name__ == '__main__':
    child()
