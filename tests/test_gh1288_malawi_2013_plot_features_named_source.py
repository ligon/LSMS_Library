"""The IHPS 2013 plot Wave runs the exact declared country source."""
import ast
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest

from lsms_library import __file__ as package_file

PACKAGE = Path(package_file).resolve().parent
STOCK = PACKAGE / 'countries' / 'Malawi'
WAVE = '2013-14'
RECIPE = STOCK / WAVE / '_/plot_features.py'
PANEL_ID = '1001-001'


def test_uses_existing_declared_source_binding():
    tree = ast.parse(RECIPE.read_bytes())
    assert not any(isinstance(node, ast.ImportFrom) and node.module == 'malawi'
                   for node in ast.walk(tree)), 'IHPS plot recipe still imports its helper by name'
    assert any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == '_exec_declared_source_module' for node in ast.walk(tree))


def project(tmp_path, root):
    config = tmp_path / 'countries' / 'Malawi'
    for visit in ('', WAVE):
        dest = config / visit / '_'
        dest.mkdir(parents=True)
        for entry in (STOCK / visit / '_').iterdir():
            if entry.is_file() and (entry.suffix in {'.py', '.org', '.yml'} or entry.name == 'Makefile'):
                shutil.copyfile(entry, dest / entry.name)
    docs = config / WAVE / 'Documentation'
    docs.mkdir()
    shutil.copyfile(STOCK / WAVE / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')
    data = config / WAVE / 'Data'
    data.mkdir()
    for member, frame in {
        'AG_MOD_C_13.dta': dict(y2_hhid=[PANEL_ID] * 2, ag_c00=[1, 2], ag_c04a=[1.25, 3.],
                               ag_c04b=[2, 2], ag_c04c=[2., float('nan')]),
        'AG_MOD_D_13.dta': dict(y2_hhid=[PANEL_ID] * 2, ag_d00=[1, 2], ag_d02=[11, 9],
                               ag_d03=[1, 6], ag_d21=[1, 2], ag_d28a=[7, 1],
                               ag_d14=[1, 4], ag_d25a=[2, 1]),
    }.items():
        source = tmp_path / member
        pd.DataFrame(frame).to_stata(source, version=118, write_index=False)
        payload = source.read_bytes()
        address = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        (data / (member + '.dvc')).write_text(f'outs:\n- md5: {address}\n  size: {len(payload)}\n  path: {member}\n')
        blob = root / 'dvc-cache' / address[:2] / address[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        blob.write_bytes(payload)
    return config


def launch(config, root):
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PLOT_FEATURE_PACKAGE': str(PACKAGE)}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__], cwd=PACKAGE.parent,
                   env=env, check=True, timeout=70)
    assert not list(config.rglob('*.parquet'))
    return pd.read_pickle(root / 'answer.pickle'), (root / 'keys.txt').read_text().splitlines()


def child():
    from lsms_library import Country, local_tools
    from lsms_library.paths import countries_root, data_root
    assert PACKAGE == Path(os.environ['PLOT_FEATURE_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert local_tools._DVC_CACHE_DIR == data_root() / 'dvc-cache'
    model = Country('Malawi', preload_panel_ids=False)
    wave = model[WAVE]
    assert 'plot_features' in wave.data_scheme and 'plot_features' not in wave.resources
    keys = [model._table_cache_hash('plot_features', [WAVE]), wave._input_hash('plot_features')]
    assert all(keys)
    frame = wave.plot_features()
    assert frame.index.names == ['t', 'i', 'plot_id']
    assert list(frame.index) == [(WAVE, PANEL_ID, p) for p in ('1', '2')]
    assert frame.Area.tolist() == pytest.approx([0.809372, 3.])
    assert frame.PlotOwned.tolist() == [True, False]
    assert frame.Fallow.tolist() == [False, True]
    root = data_root('Malawi')
    physical = root / WAVE / '_/plot_features.parquet'
    assert physical.is_file() and local_tools.read_parquet_cache_hash(physical) is None
    assert not (root / 'var/plot_features.parquet').exists()
    frame.to_pickle(data_root() / 'answer.pickle')
    (data_root() / 'keys.txt').write_text('\n'.join(keys))


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock GNU Make Wave recipe')
def test_ihps_plot_uses_configured_helper_with_unchanged_grain(tmp_path):
    run1, run2 = tmp_path / 'first', tmp_path / 'second'
    root1, root2 = run1 / 'managed', run2 / 'managed'
    config1, config2 = project(run1, root1), project(run2, root2)
    source = config2 / '_/malawi.py'
    previous = source.read_bytes()
    marker = b'irrigated = (wcode != 7)'
    assert previous.count(marker) == 1
    source.write_bytes(previous.replace(marker, b'irrigated = (wcode != 6)'))
    before, old_keys = launch(config1, root1)
    after, new_keys = launch(config2, root2)
    assert all(a != b for a, b in zip(old_keys, new_keys))
    assert str(before.Irrigated.dtype) == 'boolean'
    assert before.Irrigated.tolist() == [False, True]
    expected = before.copy()
    expected.loc[(WAVE, PANEL_ID, '1'), 'Irrigated'] = True
    pd.testing.assert_frame_equal(after, expected, check_exact=True)
    assert after.attrs == before.attrs


if __name__ == '__main__':
    child()
