"""Both stock Burkina Faso EHCVM plot leaves must use the configured country bytes."""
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
STOCK = PACKAGE / 'countries' / 'Burkina_Faso'
VISITS = {'2018-19': '2018', '2021-22': '2021'}
TABLE = 'plot_features'


def prepare(tmp_path, visit):
    config = tmp_path / 'countries' / 'Burkina_Faso'
    for folder in ('', '2014', *VISITS):
        dest = config / folder / '_'
        dest.mkdir(parents=True)
        for file in (STOCK / folder / '_').iterdir():
            if file.is_file() and (file.suffix in ('.py', '.yml', '.org') or file.name == 'Makefile'):
                shutil.copyfile(file, dest / file.name)
        if folder:
            documentation = config / folder / 'Documentation'
            documentation.mkdir()
            shutil.copyfile(STOCK / folder / 'Documentation/SOURCE.org',
                            documentation / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')
    member = f's16a_me_bfa{VISITS[visit]}.dta'
    file = tmp_path / member
    rows = dict(grappe=[12, 12, 12], menage=[120, 120, 2],
                s16aq02=[2., 2., float('nan')], s16aq03=[10., 11., float('nan')],
                s16aq47=[2., float('nan'), 9.], s16aq45=[1, 2, 1],
                s16aq09a=[1.25, 30000., 9.], s16aq09b=[1, 2, 1],
                s16aq10=[1, 2, 1], s16aq13=[1, 2, 1], s16aq18=[1, 2, 1],
                s16aq17=[1, 4, 1])
    if visit == '2021-22':
        rows.update(s16aq46__latitude=[12.25, float('nan'), 99.],
                    s16aq46__longitude=[float('nan'), -1.25, 99.])
    pd.DataFrame(rows).to_stata(file, version=118, write_index=False)
    payload = file.read_bytes()
    address = hashlib.md5(payload, usedforsecurity=False).hexdigest()
    data = config / visit / 'Data'
    if visit == '2021-22':
        data /= 'Panel'
    data.mkdir(parents=True)
    assert not (config / visit / 'Data' / 'Cross_Section').exists()
    (data / (member + '.dvc')).write_text(
        f'outs:\n- md5: {address}\n  size: {len(payload)}\n  path: {member}\n')
    return config, payload, address


def child(visit):
    from lsms_library import Country, local_tools
    from lsms_library.paths import countries_root, data_root
    assert PACKAGE == Path(os.environ['PLOT_FEATURE_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    model = Country('Burkina_Faso', preload_panel_ids=False)
    assert model.waves == ['2014', *VISITS]
    wave = model[visit]
    assert TABLE in wave.data_scheme and TABLE not in wave.resources
    expected = [model._table_cache_hash(TABLE, [visit]), wave._input_hash(TABLE)]
    assert all(expected)
    frame = wave.plot_features()
    assert frame.index.names == ['t', 'i', 'plot_id']
    household = '120120' if visit == '2018-19' else '12120'
    assert list(frame.index) == [(visit, household, '2_10'), (visit, household, '2_11')]
    # Synthetic addresses may exercise the reader but never the held-release receipt.
    assert '_pinned_s16a_operand' not in frame.attrs
    assert frame.AreaUnit.tolist() == ['hectares', 'hectares']
    assert frame.xs('2_11', level='plot_id').Area.item() == 3.
    if visit == '2021-22':
        assert frame.Latitude.iloc[0] == 12.25 and pd.isna(frame.Latitude.iloc[1])
        assert pd.isna(frame.Longitude.iloc[0]) and frame.Longitude.iloc[1] == -1.25
    else:
        assert not {'Latitude', 'Longitude'} & set(frame.columns)
    leaf = data_root('Burkina_Faso') / visit / '_' / f'{TABLE}.parquet'
    assert leaf.is_file() and local_tools.read_parquet_cache_hash(leaf) is None
    assert not (data_root('Burkina_Faso') / 'var' / f'{TABLE}.parquet').exists()
    frame.to_pickle(data_root() / 'answer.pickle')
    (data_root() / 'keys.json').write_text(json.dumps(expected))


def run(config, root, payload, address, visit):
    target = root / 'dvc-cache' / address[:2] / address[2:]
    target.parent.mkdir(parents=True)
    target.write_bytes(payload)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_BUILD_WORKERS': '1', 'LSMS_MAKE_JOBS': '1',
           'PLOT_FEATURE_PACKAGE': str(PACKAGE), 'PYTHONDONTWRITEBYTECODE': '1'}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS', 'PYTHONPYCACHEPREFIX'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__, visit], cwd=PACKAGE.parent,
                   env=env, check=True, timeout=75)
    assert not list(config.rglob('*.parquet'))
    return pd.read_pickle(root / 'answer.pickle'), json.loads((root / 'keys.json').read_text())


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='uses the relative stock GNU Make producer')
@pytest.mark.parametrize('visit', tuple(VISITS))
def test_stock_burkina_plot_wave_uses_current_declared_source(tmp_path, visit):
    config, payload, address = prepare(tmp_path, visit)
    helper = config / '_/burkina_faso.py'
    previous, stat = helper.read_bytes(), helper.stat()
    pyc = Path(py_compile.compile(str(helper), cfile=importlib.util.cache_from_source(str(helper)),
                                 doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    old_bytecode = pyc.read_bytes()
    original, original_keys = run(config, tmp_path / 'original', payload, address, visit)
    assert original.xs('2_10', level='plot_id').Area.item() == 2.
    token = b'use_gps = (gps_flag == 1) & area_gps.notna()'
    assert previous.count(token) == 1
    helper.write_bytes(previous.replace(token, token.replace(b'== 1', b'== 2')))
    os.utime(helper, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert (helper.stat().st_size, helper.stat().st_mtime_ns) == (stat.st_size, stat.st_mtime_ns)
    actual, current_keys = run(config, tmp_path / 'stale-bytecode', payload, address, visit)
    assert all(a != b for a, b in zip(original_keys, current_keys))
    assert pyc.read_bytes() == old_bytecode
    held = pyc.with_suffix('.held')
    pyc.rename(held)
    try:
        expected, exact_keys = run(config, tmp_path / 'clean-reference', payload, address, visit)
    finally:
        held.rename(pyc)
    assert current_keys == exact_keys
    assert expected.xs('2_10', level='plot_id').Area.item() == 1.25
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    assert actual.attrs == expected.attrs


if __name__ == '__main__':
    child(*sys.argv[1:])
