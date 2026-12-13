"""Stock modern Tanzania clusters use the country source they were keyed to."""
import importlib.util
import os
from pathlib import Path
import py_compile
import shutil
import struct
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import country, local_tools
from lsms_library.paths import countries_root, data_root

STOCK = Path(ll.__file__).resolve().parent / 'countries' / 'Tanzania'
TABLE = 'cluster_features'


def configure(tmp_path, wave):
    config = tmp_path / 'countries' / 'Tanzania'
    for folder in ('', wave):
        src, dst = STOCK / folder / '_', config / folder / '_'
        dst.mkdir(parents=True)
        for p in src.iterdir():
            if p.is_file() and (p.suffix in {'.py', '.yml', '.org'} or p.name == 'Makefile'):
                shutil.copyfile(p, dst / p.name)
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')
    raw = config / wave / 'Data'
    raw.mkdir()
    source_data = {'hh_tracking_status': ['HOUSEHOLD FOUND - ORIGINAL LOCATION'] * 2}
    if wave == '2019-20':
        filename = 'HH_SEC_A.dta'
        source_data.update(sdd_hhid=['invented-a', 'invented-b'], clusterid=['011014002'] * 2,
                           t0_region=['DODOMA', 'ARUSHA'], t0_district=['DISTRICT-A', 'DISTRICT-B'],
                           sdd_rural=['RURAL'] * 2, sdd_cluster=['frame'] * 2)
    else:
        filename = 'hh_sec_a.dta'
        source_data.update(y5_hhid=['invented-a', 'invented-b'], y5_cluster=['01-01-014-00-002'] * 2,
                           hh_a01_1=['dodoma', 'arusha'], hh_a02_1=['district-a', 'district-b'],
                           y5_rural=['RURAL'] * 2, tracking_class=['EXTENDED SAMPLE'] * 2)
    pd.DataFrame(source_data).to_stata(raw / filename, version=118, write_index=False)
    return config


@pytest.fixture
def configured(tmp_path, monkeypatch, wave):
    config = configure(tmp_path, wave)
    managed = tmp_path / 'managed'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config.parent))
    monkeypatch.setenv('LSMS_DATA_DIR', str(managed))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')  # generated cover only
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.syspath_prepend(str(config / '_'))
    monkeypatch.setattr(sys, 'dont_write_bytecode', True)
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        assert ll.Country('Tanzania', preload_panel_ids=False).file_path == config
        yield config, managed
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


def build(wave):
    return ll.Country('Tanzania', preload_panel_ids=False).cluster_features(waves=[wave])


def keys(wave):
    c = ll.Country('Tanzania', preload_panel_ids=False)
    return c._table_cache_hash(TABLE, [wave]), c[wave]._input_hash(TABLE)


def paths(root, wave):
    root = root / 'Tanzania'
    return root / 'var' / f'{TABLE}.parquet', root / wave / '_' / f'{TABLE}.parquet'


@pytest.mark.parametrize('wave', ['2019-20', '2020-21'])
@pytest.mark.parametrize('stale', ['held-name', 'timestamp-pyc', 'mapping-link'])
def test_modern_cluster_rebuild_does_not_stamp_old_named_module(configured, wave, stale, monkeypatch):
    config, managed = configured
    source = config / '_' / 'tanzania.py'
    if stale == 'mapping-link':
        # An overlay can reuse a wave formatter while owning its own country
        # declaration, which is the file the Wave/Country keys fingerprint.
        donor = managed.parent / 'linked-donor' / 'Tanzania'
        donor_common, donor_wave = donor / '_', donor / wave / '_'
        donor_common.mkdir(parents=True)
        donor_wave.mkdir(parents=True)
        shutil.copyfile(source, donor_common / source.name)
        mapping = config / wave / '_' / 'mapping.py'
        mapping.rename(donor_wave / mapping.name)
        try:
            mapping.symlink_to(donor_wave / mapping.name)
        except (NotImplementedError, PermissionError):
            pytest.skip('fixture needs a file symlink')
    old = source.read_bytes()
    before = source.stat()
    old_pyc = Path(py_compile.compile(str(source), doraise=True,
                                     invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    old_pyc_bytes = old_pyc.read_bytes()
    _, flags, mtime, size = struct.unpack('<IIII', old_pyc_bytes[:16])
    assert (flags, mtime, size) == (0, int(before.st_mtime), len(old))
    spec = importlib.util.spec_from_file_location('tanzania', source)
    held = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, 'tanzania', held)
    spec.loader.exec_module(held)
    assert held.TZ_REGION_BY_CODE['01'] == 'DODOMA'

    keys_a = keys(wave)
    frame_a = build(wave)
    assert frame_a.index.names == ['t', 'v'] and frame_a.index.is_unique
    assert frame_a.index.get_level_values('t').tolist() == [wave]
    assert frame_a[['Region', 'District', 'Rural']].values.tolist() == [['Dodoma', 'DISTRICT-A', 'Rural']]
    paths_a = paths(managed, wave)
    assert tuple(map(local_tools.read_parquet_cache_hash, paths_a)) == keys_a

    replaced = old.replace(b"'01': 'DODOMA'", b"'01': 'ARUSHA'", 1)
    assert replaced != old and len(replaced) == len(old)
    source.write_bytes(replaced)
    os.utime(source, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert source.stat().st_size == before.st_size and source.stat().st_mtime_ns == before.st_mtime_ns
    if stale != 'held-name':
        monkeypatch.delitem(sys.modules, 'tanzania')
    keys_b = keys(wave)
    assert all(a and b and a != b for a, b in zip(keys_a, keys_b))
    frame_b = build(wave)
    assert tuple(map(local_tools.read_parquet_cache_hash, paths_a)) == keys_b
    assert local_tools.read_parquet_cache_waves(paths_a[0]) == [wave]
    wave_b = pd.read_parquet(paths_a[1])
    assert (frame_b['District'].tolist(), wave_b['District'].tolist()) == (['DISTRICT-B'], ['DISTRICT-B'])
    expected = frame_a.copy()
    expected['Region'] = pd.Series(['Arusha'], index=expected.index, dtype=frame_a['Region'].dtype)
    expected['District'] = pd.Series(['DISTRICT-B'], index=expected.index, dtype=frame_a['District'].dtype)
    pd.testing.assert_frame_equal(frame_b, expected)
    assert old_pyc.read_bytes() == old_pyc_bytes
    if stale == 'held-name':
        assert sys.modules['tanzania'] is held and held.TZ_REGION_BY_CODE['01'] == 'DODOMA'
    else:
        assert 'tanzania' not in sys.modules

    before_warm = [(p.stat().st_ino, p.stat().st_mtime_ns, p.read_bytes()) for p in paths_a]

    def forbid(*_, **__):
        raise AssertionError('current Country cache should not reread raw')

    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    pd.testing.assert_frame_equal(build(wave), expected)
    assert [(p.stat().st_ino, p.stat().st_mtime_ns, p.read_bytes()) for p in paths_a] == before_warm
