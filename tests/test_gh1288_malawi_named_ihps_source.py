"""An invented IHPS cluster follows the country source its public key names."""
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
from lsms_library.absent_columns import absent_columns
from lsms_library.paths import countries_root, data_root

STOCK = Path(ll.__file__).resolve().parent / 'countries' / 'Malawi'
TABLE = 'cluster_features'
PANEL_EDGE, PANEL_STAYER, IHS_EA = '10101016', '10101017', '10101018'
# The cross-section's EA as served: `v` follows `i`, so it carries the wave's
# `cs-YY-` prefix (GH #1136); the panel EAs above stay bare.
IHS_V = {'2016-17': 'cs-17-' + IHS_EA, '2019-20': 'cs-19-' + IHS_EA}
COORDS = {
    '2013-14': ('HH_MOD_A_FILT_13.dta', 'HouseholdGeovariables_IHPS_13.dta',
                'y2_hhid', 'LAT_DD_MOD', 'LON_DD_MOD', None, None, None),
    '2016-17': ('Panel/hh_mod_a_filt_16.dta', 'Panel/HouseholdGeovariablesIHPSY3.dta',
                'y3_hhid', 'lat_modified', 'lon_modified',
                'Cross_Sectional/householdgeovariablesihs4.dta', 'lat_modified', 'lon_modified'),
    '2019-20': ('Panel/hh_mod_a_filt_19.dta', 'Panel/householdgeovariables_y4.dta',
                'y4_hhid', 'lat_mod', 'lon_mod',
                'Cross_Sectional/householdgeovariables_ihs5.dta', 'ea_lat_mod', 'ea_lon_mod'),
}


def stata(raw, name, columns):
    path = raw / name
    path.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(columns).to_stata(path, version=118, write_index=False)


def configure(tmp_path, wave):
    config = tmp_path / 'countries' / 'Malawi'
    for folder in ('', wave):
        src, dst = STOCK / folder / '_', config / folder / '_'
        dst.mkdir(parents=True)
        for p in src.iterdir():
            # The fixture declares one IHPS round. The registry describes
            # missing coordinates in IHS2 and IHS6, outside that round.
            if not folder and p.name == 'absent_columns.yml':
                assert wave not in absent_columns('Malawi', TABLE)
                continue
            if p.is_file() and (p.suffix in {'.py', '.yml', '.org'} or p.name == 'Makefile'):
                shutil.copyfile(p, dst / p.name)
    marker = config / wave / 'Documentation' / 'SOURCE.org'
    marker.parent.mkdir()
    shutil.copyfile(STOCK / wave / 'Documentation' / marker.name, marker)
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')
    raw = config / wave / 'Data'
    cover, geo, key, lat, lon, xgeo, xlat, xlon = COORDS[wave]
    ids = ['0001-001', '0002-001']
    stata(raw, cover, {key: ids, 'dist_to_IHS3location': [.5, 0.],
                       'ea_id': [PANEL_EDGE, PANEL_STAYER], 'region': ['North'] * 2,
                       'district': ['Chitipa'] * 2, 'reside': ['Rural'] * 2})
    stata(raw, geo, {key: ids, lat: [-13.25, -13.75], lon: [34.25, 34.75]})
    if xgeo is not None:
        stata(raw, 'Cross_Sectional/hh_mod_a_filt.dta',
              {'case_id': ['invented'], 'ea_id': [IHS_EA], 'region': ['North'],
               'district': ['Chitipa'], 'reside': ['Urban']})
        stata(raw, xgeo, {'case_id': ['invented'], xlat: [-12.25], xlon: [33.25]})
    return config


@pytest.fixture
def configured(tmp_path, monkeypatch, wave):
    config = configure(tmp_path, wave)
    managed = tmp_path / 'managed'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config.parent))
    monkeypatch.setenv('LSMS_DATA_DIR', str(managed))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')  # generated inputs only
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.syspath_prepend(str(config / '_'))
    monkeypatch.setattr(sys, 'dont_write_bytecode', True)
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        assert ll.Country('Malawi', preload_panel_ids=False).file_path == config
        yield config, managed
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


def build(wave):
    return ll.Country('Malawi', preload_panel_ids=False).cluster_features(waves=[wave])


def keys(wave):
    c = ll.Country('Malawi', preload_panel_ids=False)
    return c._table_cache_hash(TABLE, [wave]), c[wave]._input_hash(TABLE)


CASES = [(wave, stale) for wave in COORDS for stale in ('held-name', 'timestamp-pyc')]
CASES += [('2013-14', 'mapping-link')]


@pytest.mark.parametrize('wave, stale', CASES)
def test_ihps_coordinate_rebuild_uses_its_declared_country_module(configured, wave, stale, monkeypatch):
    config, managed = configured
    source = config / '_' / 'malawi.py'
    if stale == 'mapping-link':
        donor = managed.parent / 'linked-donor' / 'Malawi'
        donor_common = donor / '_'
        donor_common.mkdir(parents=True)
        donor_wave = donor / wave / '_'
        donor_wave.mkdir(parents=True)
        shutil.copyfile(source, donor_common / source.name)
        mapping = config / wave / '_' / 'mapping.py'
        mapping.rename(donor_wave / mapping.name)
        try:
            mapping.symlink_to(donor_wave / mapping.name)
        except (NotImplementedError, PermissionError):
            pytest.skip('fixture needs a file symlink')
    old, stat_a = source.read_bytes(), source.stat()
    pyc = Path(py_compile.compile(str(source), doraise=True,
                                 invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    pyc_bytes = pyc.read_bytes()
    _, flags, mtime, size = struct.unpack('<IIII', pyc_bytes[:16])
    assert (flags, mtime, size) == (0, int(stat_a.st_mtime), len(old))
    spec = importlib.util.spec_from_file_location('malawi', source)
    held = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, 'malawi', held)
    spec.loader.exec_module(held)
    assert held.IHPS_STAYER_KM == 1.0

    keys_a = keys(wave)
    frame_a = build(wave)
    assert frame_a.index.names == ['t', 'v'] and frame_a.index.is_unique
    assert (frame_a.loc[(wave, PANEL_EDGE), 'Latitude'], frame_a.loc[(wave, PANEL_EDGE), 'Longitude']) == (
        -13.25, 34.25)
    assert (wave, PANEL_STAYER) in frame_a.index
    assert ((wave, IHS_V.get(wave)) in frame_a.index) == (wave != '2013-14')
    assert (wave, IHS_EA) not in frame_a.index
    root = managed / 'Malawi'
    outputs = root / 'var' / f'{TABLE}.parquet', root / wave / '_' / f'{TABLE}.parquet'
    assert tuple(map(local_tools.read_parquet_cache_hash, outputs)) == keys_a

    new = old.replace(b'IHPS_STAYER_KM = 1.0', b'IHPS_STAYER_KM = 0.1', 1)
    assert new != old and len(new) == len(old)
    source.write_bytes(new)
    os.utime(source, ns=(stat_a.st_atime_ns, stat_a.st_mtime_ns))
    assert (source.stat().st_size, source.stat().st_mtime_ns) == (stat_a.st_size, stat_a.st_mtime_ns)
    if stale != 'held-name':
        monkeypatch.delitem(sys.modules, 'malawi')
    keys_b = keys(wave)
    assert all(a and b and a != b for a, b in zip(keys_a, keys_b))
    frame_b = build(wave)
    assert tuple(map(local_tools.read_parquet_cache_hash, outputs)) == keys_b
    assert local_tools.read_parquet_cache_waves(outputs[0]) == [wave]
    expected = frame_a.copy()
    expected.loc[(wave, PANEL_EDGE), ['Latitude', 'Longitude']] = float('nan')
    fields = ['Latitude', 'Longitude']
    edge = (wave, PANEL_EDGE)
    country_missing = frame_b.loc[edge, fields].isna().to_numpy().all().item()
    wave_missing = pd.read_parquet(outputs[1]).loc[edge, fields].isna().to_numpy().all().item()
    assert (country_missing, wave_missing) == (True, True)
    pd.testing.assert_frame_equal(frame_b, expected)
    assert pyc.read_bytes() == pyc_bytes
    if stale == 'held-name':
        assert sys.modules['malawi'] is held and held.IHPS_STAYER_KM == 1.0
    else:
        assert 'malawi' not in sys.modules

    before = [(p.stat().st_ino, p.stat().st_mtime_ns, p.read_bytes()) for p in outputs]

    def forbid(*_, **__):
        raise AssertionError('current Country cache should not reread raw')

    monkeypatch.setattr(country, 'df_data_grabber', forbid)
    pd.testing.assert_frame_equal(build(wave), expected)
    assert [(p.stat().st_ino, p.stat().st_mtime_ns, p.read_bytes()) for p in outputs] == before
