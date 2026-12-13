"""Ordinary Malawi plot recipes must use the configured country source."""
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
IHS3, IHPS, IHS5 = '2010-11', '2013-14', '2019-20'
PANEL_ID = '1001-001'
KEYS = {
    IHS3: [('81001', '1'), ('81001', '2')],
    IHPS: [(PANEL_ID, '1'), (PANEL_ID, '2')],
    IHS5: [('cs-19-81001', '1_1'), (PANEL_ID, '1_1')],
}


@pytest.mark.parametrize('wave', KEYS)
def test_uses_existing_declared_source_binding(wave):
    tree = ast.parse((STOCK / wave / '_/plot_features.py').read_bytes())
    assert not any(isinstance(node, ast.ImportFrom) and node.module == 'malawi'
                   for node in ast.walk(tree)), 'plot recipe still imports its helper by name'
    assert any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == '_exec_declared_source_module' for node in ast.walk(tree))


def generated_frames(wave):
    if wave in (IHS3, IHPS):
        c, d, ident = (
            ('Full_Sample/Agriculture/ag_mod_c.dta', 'Full_Sample/Agriculture/ag_mod_d.dta',
             dict(case_id=[81001] * 2)) if wave == IHS3
            else ('AG_MOD_C_13.dta', 'AG_MOD_D_13.dta', dict(y2_hhid=[PANEL_ID] * 2))
        )
        return {
            c: dict(ident, ag_c00=[1, 2], ag_c04a=[1.25, 3.], ag_c04b=[2, 2],
                    ag_c04c=[2., float('nan')]),
            d: dict(ident, ag_d00=[1, 2], ag_d02=[11, 9], ag_d03=[1, 6], ag_d21=[1, 2],
                    ag_d28a=[7, 1], ag_d14=[1, 4], ag_d25a=[2, 1]),
        }
    assert wave == IHS5
    frames = {}
    for i, (component, suffix, ident) in enumerate((
        ('Cross_Sectional', '', dict(case_id=[81001])),
        ('Panel', '_19', dict(y4_hhid=[PANEL_ID])),
    )):
        keys = dict(ident, gardenid=[1], plotid=[1])
        frames[f'{component}/ag_mod_c{suffix}.dta'] = dict(
            keys, ag_c04a=[[1.25, 3.][i]], ag_c04b=[2], ag_c04c=[[2., float('nan')][i]])
        frames[f'{component}/ag_mod_d{suffix}.dta'] = dict(
            keys, ag_d02=[[11, 9][i]], ag_d21=[[1, 2][i]], ag_d28a=[[7, 1][i]],
            ag_d14=[[1, 4][i]], ag_d25a=[[2, 1][i]])
    return frames


def project(tmp_path, root, wave):
    config = tmp_path / 'countries' / 'Malawi'
    for visit in ('', wave):
        dest = config / visit / '_'
        dest.mkdir(parents=True)
        for entry in (STOCK / visit / '_').iterdir():
            if entry.is_file() and (entry.suffix in {'.py', '.org', '.yml'} or entry.name == 'Makefile'):
                shutil.copyfile(entry, dest / entry.name)
    docs = config / wave / 'Documentation'
    docs.mkdir()
    shutil.copyfile(STOCK / wave / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')
    data = config / wave / 'Data'
    for member, frame in generated_frames(wave).items():
        source = tmp_path / 'invented' / member
        source.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(frame).to_stata(source, version=118, write_index=False)
        payload = source.read_bytes()
        address = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        sidecar = data / (member + '.dvc')
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        sidecar.write_text(f'outs:\n- md5: {address}\n  size: {len(payload)}\n  path: {source.name}\n')
        blob = root / 'dvc-cache' / address[:2] / address[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        blob.write_bytes(payload)
    return config


def launch(config, root, wave):
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PLOT_FEATURE_PACKAGE': str(PACKAGE)}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__, wave], cwd=PACKAGE.parent,
                   env=env, check=True, timeout=70)
    assert not list(config.rglob('*.parquet'))
    return pd.read_pickle(root / 'answer.pickle'), (root / 'keys.txt').read_text().splitlines()


def child(wave_label):
    from lsms_library import Country, local_tools
    from lsms_library.paths import countries_root, data_root
    assert PACKAGE == Path(os.environ['PLOT_FEATURE_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert local_tools._DVC_CACHE_DIR == data_root() / 'dvc-cache'
    model = Country('Malawi', preload_panel_ids=False)
    wave = model[wave_label]
    assert 'plot_features' in wave.data_scheme and 'plot_features' not in wave.resources
    keys = [model._table_cache_hash('plot_features', [wave_label]), wave._input_hash('plot_features')]
    assert all(keys)
    frame = wave.plot_features()
    assert frame.index.names == ['t', 'i', 'plot_id']
    expected_keys = [(wave_label, i, p) for i, p in KEYS[wave_label]]
    assert frame.index.is_unique and set(frame.index) == set(expected_keys)
    if wave_label == IHPS:
        assert list(frame.index) == expected_keys
    ordered = frame.loc[expected_keys]
    assert ordered.Area.tolist() == pytest.approx([0.809372, 3.])
    assert ordered.Fallow.tolist() == [False, True]
    if wave_label == IHS5:
        assert ordered[['Tenure', 'TenureSystem', 'PlotOwned']].isna().to_numpy().all()
    else:
        assert ordered.PlotOwned.tolist() == [True, False]
        assert ordered.TenureSystem.tolist()[1] == 'leasehold'
    root = data_root('Malawi')
    physical = root / wave_label / '_/plot_features.parquet'
    assert physical.is_file() and local_tools.read_parquet_cache_hash(physical) is None
    assert not (root / 'var/plot_features.parquet').exists()
    frame.to_pickle(data_root() / 'answer.pickle')
    (data_root() / 'keys.txt').write_text('\n'.join(keys))


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock GNU Make Wave recipe')
@pytest.mark.parametrize('wave', KEYS)
def test_stock_plot_uses_configured_helper_with_unchanged_grain(tmp_path, wave):
    run1, run2 = tmp_path / 'first', tmp_path / 'second'
    root1, root2 = run1 / 'managed', run2 / 'managed'
    config1, config2 = project(run1, root1, wave), project(run2, root2, wave)
    source = config2 / '_/malawi.py'
    previous = source.read_bytes()
    marker = b'irrigated = (wcode != 7)'
    assert previous.count(marker) == 1
    source.write_bytes(previous.replace(marker, b'irrigated = (wcode != 6)'))
    before, old_keys = launch(config1, root1, wave)
    after, new_keys = launch(config2, root2, wave)
    assert all(a != b for a, b in zip(old_keys, new_keys))
    assert str(before.Irrigated.dtype) == 'boolean'
    assert before.loc[[(wave, i, p) for i, p in KEYS[wave]], 'Irrigated'].tolist() == [False, True]
    expected = before.copy()
    expected.loc[(wave, *KEYS[wave][0]), 'Irrigated'] = True
    pd.testing.assert_frame_equal(after, expected, check_exact=True)
    assert after.attrs == before.attrs


if __name__ == '__main__':
    child(*sys.argv[1:])
