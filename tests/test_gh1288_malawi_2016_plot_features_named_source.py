"""An ordinary stock Malawi plot cache must contain the country source it names."""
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

WAVE = '2016-17'
TABLE = 'plot_features'
PACKAGE = Path(package_file).resolve().parent
STOCK = PACKAGE / 'countries' / 'Malawi'
XS, PANEL = 'cs-17-101', '1001-001'
XS_D = 'Cross_Sectional/ag_mod_d.dta'


def stata(directory, name, values):
    path = directory / name
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(values).to_stata(path, version=118, write_index=False)
    return path


def configure(tmp_path):
    config = tmp_path / 'countries' / 'Malawi'
    for folder in ('', WAVE):
        src, dst = STOCK / folder / '_', config / folder / '_'
        dst.mkdir(parents=True)
        for path in src.iterdir():
            if path.is_file() and (path.suffix in {'.py', '.yml', '.org'} or path.name == 'Makefile'):
                shutil.copyfile(path, dst / path.name)
    inventory = config / WAVE / 'Documentation' / 'SOURCE.org'
    inventory.parent.mkdir()
    shutil.copyfile(STOCK / WAVE / 'Documentation' / inventory.name, inventory)
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    # GH #1577 ruling A (a): 2016-17's sample hook reads the IHPS 2013 cover's
    # `stratum` for each panel EA (not a wave here: no SOURCE.org).
    stata(config / '2013-14' / 'Data', 'HH_MOD_A_FILT_13.dta',
          {'ea_id': ['10101017'], 'stratum': ['North - Rural']})
    data = config / WAVE / 'Data'
    for component, suffix, idmap, ea, gps, unit, est, water in (
        ('Cross_Sectional', '', {'case_id': [101]}, '10101016', 2., 1, 1.5, 7),
        ('Panel', '_16', {'y3_hhid': [PANEL]}, '10101017', float('nan'), 2, 3., 1),
    ):
        # GH #1577 "Fix v and stratum": the Panel cover's case_id (an IHS3 id
        # whose first 8 digits are the draw EA) is read by the sample hook.
        cover_ids = {'case_id': [ea + '0001']} if suffix else {}
        stata(data, f'{component}/hh_mod_a_filt{suffix}.dta',
              {**idmap, **cover_ids, 'ea_id': [ea], 'district': ['Chitipa'], 'region': ['North'],
               'reside': ['Rural'], 'hh_wgt': [2.], 'panelweight_2016': [3.]})
        ident = {**idmap, 'gardenid': [1], 'plotid': [1]}
        stata(data, f'{component}/ag_mod_c{suffix}.dta',
              {**ident, 'ag_c04a': [est], 'ag_c04b': [unit], 'ag_c04c': [gps]})
        fields = {**ident, 'hhid': ['invented'], 'ag_d02': [11], 'ag_d21': [1],
                  'ag_d28a': [water], 'ag_d14': [4 if suffix else 1], 'ag_d25a': [2 if suffix else 1]}
        if suffix:
            stata(data, f'{component}/ag_mod_d{suffix}.dta', fields)
        else:
            source = stata(tmp_path / 'private-source', XS_D, fields)
            payload = source.read_bytes()
            digest = hashlib.md5(payload, usedforsecurity=False).hexdigest()
            (data / (XS_D + '.dvc')).write_text(f'outs:\n- md5: {digest}\n  path: ag_mod_d.dta\n')
    assert not (data / XS_D).exists()  # only the restricted local L1 path can read this role
    return config, payload, digest


def select_i(frame, name):
    return frame.xs(name, level='i').iloc[0]


def child(mode, label):
    import pyarrow.parquet as pq
    from lsms_library import Country, country, local_tools
    from lsms_library.paths import countries_root, data_root

    assert PACKAGE == Path(os.environ['PLOT_FEATURE_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert data_root() == Path(os.environ['LSMS_DATA_DIR'])
    model = Country('Malawi', preload_panel_ids=False)
    assert model.waves == [WAVE]
    assert TABLE not in model[WAVE].resources and TABLE in model[WAVE].data_scheme
    assert model._owned_wave_contract(TABLE) is None  # no new ownership or private Make route
    key = model._table_cache_hash(TABLE, [WAVE])
    wave_key = model[WAVE]._input_hash(TABLE)
    assert key and wave_key
    if mode == 'warm':
        def forbid(*_, **__):
            raise AssertionError('warm generated Country/Sample must not run a producer')
        country._build_wave_script_target = forbid
        country.df_data_grabber = forbid
    served = model.plot_features(waves=[WAVE])
    assert served.index.names == ['i', 't', 'v', 'plot_id'] and served.index.is_unique
    assert set(served.index.get_level_values('i')) == {XS, PANEL}
    assert served.index.get_level_values('t').unique().tolist() == [WAVE]
    assert served.index.get_level_values('plot_id').unique().tolist() == ['1_1']
    # Same actual Sample join, including distinct owner EAs in the two components.
    # GH #1136 (2026-12-11): `v` follows `i`, so the cross-section household's
    # EA carries its `cs-17-` prefix; the IHPS EA stays bare.
    assert served.reset_index().set_index('i').v.to_dict() == {XS: 'cs-17-10101016',
                                                                PANEL: '10101017'}
    assert str(served.Irrigated.dtype) == 'boolean'
    assert served[['Tenure', 'TenureSystem', 'PlotOwned']].isna().to_numpy().all()
    assert select_i(served, XS).Area == pytest.approx(0.809372)
    assert select_i(served, PANEL).Area == 3.
    assert bool(select_i(served, PANEL).Irrigated)
    # Fallow must come from the actual D join for each owner, not a fallback.
    assert not bool(select_i(served, XS).Fallow) and bool(select_i(served, PANEL).Fallow)

    target = data_root('Malawi') / 'var' / f'{TABLE}.parquet'
    wave = data_root('Malawi') / WAVE / '_' / f'{TABLE}.parquet'
    assert local_tools.read_parquet_cache_hash(target) == key
    assert local_tools.read_parquet_cache_waves(target) == [WAVE]
    assert b'lsms_make_inputs' not in pq.read_schema(target).metadata
    assert local_tools.read_parquet_cache_hash(wave) is None
    managed_sample = data_root('Malawi') / 'var' / 'sample.parquet'
    assert local_tools.read_parquet_cache_hash(managed_sample) == model._table_cache_hash('sample', [WAVE])
    native = pd.read_parquet(wave)
    assert native.index.names == ['t', 'i', 'plot_id'] and len(native) == 2
    assert str(native.Irrigated.dtype) == 'boolean'
    assert bool(select_i(native, XS).Irrigated) == bool(select_i(served, XS).Irrigated)
    served.to_pickle(data_root() / f'{label}.pickle')
    print(json.dumps({'stage': label, 'wave_key': wave_key, 'country_key': key,
                      'xs_irrigated': bool(select_i(served, XS).Irrigated),
                      'panel_irrigated': bool(select_i(served, PANEL).Irrigated),
                      'rows': len(served), 'restricted_role': XS_D}, sort_keys=True))
    (data_root() / f'{label}.json').write_text(json.dumps([key, wave_key]))


def launch(config, root, payload, digest, mode, label):
    blob = root / 'dvc-cache' / digest[:2] / digest[2:]
    if mode == 'cold':
        blob.parent.mkdir(parents=True)
        blob.write_bytes(payload)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_ALLOW_INTREE_SOURCES': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PLOT_FEATURE_PACKAGE': str(PACKAGE), 'PYTHONDONTWRITEBYTECODE': '1'}
    for key in ('LSMS_NO_CACHE', 'LSMS_DATA_ROOT', 'VAR_DIR', 'MAKEFLAGS', 'MAKEFILES',
                'GNUMAKEFLAGS', 'MFLAGS', 'PYTHONPYCACHEPREFIX'):
        env.pop(key, None)
    # Keep this regression on ordinary relative Make, outside enrolled ownership.
    legacy_include = config.parent / 'relative-make-regression.mk'
    legacy_include.write_text('# No rules or variables. Keep the relative Make fallback.\n')
    env['MAKEFILES'] = str(legacy_include)
    subprocess.run([sys.executable, '-B', __file__, mode, label], env=env, check=True, timeout=75)
    assert blob.read_bytes() == payload
    assert not list(config.rglob('*.parquet'))
    return pd.read_pickle(root / f'{label}.pickle'), json.loads((root / f'{label}.json').read_text())


def state(root):
    paths = sorted((root / 'Malawi').rglob('*.parquet'))
    return [(p.relative_to(root), p.stat().st_ino, p.stat().st_mtime_ns, p.read_bytes()) for p in paths]


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the actual GNU Make stock wave script')
def test_stock_plot_features_uses_current_hash_named_country_module(tmp_path):
    config, payload, digest = configure(tmp_path)
    source = config / '_/malawi.py'
    old, stat_a = source.read_bytes(), source.stat()
    pyc = Path(py_compile.compile(str(source), cfile=importlib.util.cache_from_source(str(source)),
                                 doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    pyc_bytes = pyc.read_bytes()
    _, flags, mtime, size = struct.unpack('<IIII', pyc_bytes[:16])
    assert (flags, mtime, size) == (0, int(stat_a.st_mtime), len(old))
    a, keys_a = launch(config, tmp_path / 'a', payload, digest, 'cold', 'A')
    assert not bool(select_i(a, XS).Irrigated)

    token = b'irrigated = (wcode != 7)'
    assert old.count(token) == 1
    updated = old.replace(token, b'irrigated = (wcode != 6)')
    assert len(updated) == len(old)
    source.write_bytes(updated)
    os.utime(source, ns=(stat_a.st_atime_ns, stat_a.st_mtime_ns))
    assert (source.stat().st_size, source.stat().st_mtime_ns) == (stat_a.st_size, stat_a.st_mtime_ns)
    assert pyc.read_bytes() == pyc_bytes
    managed_b = tmp_path / 'stale-b'
    b, keys_b = launch(config, managed_b, payload, digest, 'cold', 'B-old-pyc')
    assert all(a != b for a, b in zip(keys_a, keys_b))
    before = state(managed_b)
    warm, warm_keys = launch(config, managed_b, payload, digest, 'warm', 'B-warm')
    assert warm_keys == keys_b and state(managed_b) == before
    assert pyc.read_bytes() == pyc_bytes

    # A clean, independent product root reads the same exact B declaration.
    held = pyc.with_suffix('.held')
    pyc.rename(held)
    try:
        clean, keys_clean = launch(config, tmp_path / 'clean-b', payload, digest, 'cold', 'B-clean')
    finally:
        held.rename(pyc)
    assert keys_clean == keys_b and pyc.read_bytes() == pyc_bytes
    expected = a.copy()
    expected.loc[expected.index.get_level_values('i') == XS, 'Irrigated'] = True
    pd.testing.assert_frame_equal(clean, expected)
    # Both rebuilt and warm results are visible even on a RED actor.
    assert [bool(select_i(frame, XS).Irrigated) for frame in (b, warm)] == [True, True]
    pd.testing.assert_frame_equal(b, clean)
    pd.testing.assert_frame_equal(warm, clean)


if __name__ == '__main__':
    child(*sys.argv[1:])
