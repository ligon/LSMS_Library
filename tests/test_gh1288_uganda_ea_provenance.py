"""Check all Uganda EA provenance branches against the actual W09 sample build.

Generated data only. See .coder/ledger/1288-uganda-ea-provenance-lookup.md.
"""
from collections import Counter
import os
from pathlib import Path
import shutil

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.derivations import _resolve_module
from lsms_library.paths import countries_root, data_root


LINK = 'Uganda::sample::ea-comm-link'
OWN = 'Uganda::sample::ea-own-comm'
SAME = 'Uganda::sample::ea-same-household'
YEAR = '2009-10'
IDS = ['1010100101', '1080800808', '1090900909', '1101101100']
DONORS = ('2005-06', '2010-11', '2011-12')
ORG_A = """#+name: comm_frame_ea
| comm7 | comm8 |
|-------+-------|
| 7163452 | 87654321 |
| 7163453 | 87777771 |

#+name: comm_ea
| comm8 | ea |
|-------+----|
| 87654321 | 41 |
"""
ORG_B = (ORG_A.replace('7163452 | 87654321', '7163452 | 87654322')
         .replace('7163453 | 87777771', '7163454 | 87777771')
         .replace('87654321 | 41', '88888888 | 42'))


@pytest.fixture
def uganda_sources(tmp_path, monkeypatch):
    source = Path(ll.__file__).resolve().parent / 'countries' / 'Uganda'
    root = tmp_path / 'countries' / 'Uganda'
    shutil.copytree(source, root, ignore=shutil.ignore_patterns('Data*', '*.dvc', '*.parquet'))
    for key, value in {
        'LSMS_COUNTRIES_ROOT': str(root.parent),
        'LSMS_DATA_DIR': str(tmp_path / 'data'),
        'LSMS_ISSUES_LOG': str(tmp_path / 'issues.log'),
        'LSMS_BUILD_BACKEND': 'dvc',
        'LSMS_BUILD_WORKERS': '1',
        'LSMS_SKIP_AUTH': '1',
        'LSMS_ALLOW_INTREE_SOURCES': '1',
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    for clear in (countries_root.cache_clear, data_root.cache_clear, _resolve_module.cache_clear):
        clear()

    def write(relative, fields):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(fields).to_stata(path, write_index=False, version=118)

    write(f'{YEAR}/Data/GSEC1.dta', {
        'HHID': IDS, 'comm': ['7163452', '88888888', '7654320', '7163453'],
        'wgt09': [1., 2., 3., 4.], 'stratum': [1] * 4,
        'urban': ['Rural'] * 4, 'h1aq1': [12] * 4, 'region': ['Central'] * 4,
    })
    write(f'{YEAR}/Data/UNPS_Geovars_0910.dta', {
        'HHID': IDS, 'lat_mod': [1., 2., 3., 4.], 'lon_mod': [31., 32., 33., 34.],
    })
    for name in ('AGSEC3B', 'GSEC12'):
        write(f'{YEAR}/Data/{name}.dta', {'HHID': IDS})
    for year in DONORS:
        write(f'{year}/Data/GSEC1.dta', {
            'HHID': IDS, 'comm': ['87654321', '88888888', '7654320', '88888888'],
        })
    write('2013-14/Data/GSEC1.dta', {
        'HHID': IDS, 'HHID_old': IDS, 'ea': [41., 88., float('nan'), float('nan')],
    })
    org = root / '_' / 'categorical_mapping.org'
    org.write_text(ORG_A)
    try:
        yield org
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()
        _resolve_module.cache_clear()


def test_registered_ea_inputs_and_replay_follow_the_current_org(uganda_sources, monkeypatch):
    org = uganda_sources
    country = ll.Country('Uganda', preload_panel_ids=False)
    wave = country[YEAR]
    target = data_root() / 'Uganda' / YEAR / '_' / 'sample.parquet'

    def wave_sample():
        frame = wave.grab_data('sample').reset_index().set_index('i').loc[IDS]
        key = wave._input_hash('sample')
        assert local_tools.read_parquet_cache_hash(target) == key
        return frame[['v', 'ea', 'Derivation']].astype('string'), key

    a, key_a = wave_sample()
    assert a['ea'].fillna('NA').tolist() == ['41', '88888888', 'NA', '87777771']
    assert list(country.derivation_inputs(LINK, wave=YEAR).index.get_level_values('i')) == [IDS[0]]
    assert list(country.derivation_inputs(OWN, wave=YEAR).index.get_level_values('i')) == [IDS[1], IDS[3]]
    assert country.derivation_inputs(SAME, wave=YEAR).empty
    registry = country.derivations()
    direct_a = registry[LINK].resolve()
    replay_a = registry[SAME].resolve()

    stat = org.stat()
    org.write_text(ORG_B)
    os.utime(org, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    now = org.stat()
    assert (now.st_ino, now.st_size, now.st_mtime_ns) == (stat.st_ino, stat.st_size, stat.st_mtime_ns)
    b, key_b = wave_sample()
    assert key_a != key_b
    assert b['v'].tolist() == ['87654322', '88888888', '7654320', '7163453']
    assert b['ea'].fillna('NA').tolist() == ['87654322', '42', 'NA', '42']
    assert b['Derivation'].fillna('NA').tolist() == [OWN, LINK, 'NA', SAME]
    assert registry[LINK].resolve() is direct_a and registry[SAME].resolve() is replay_a

    names = []
    real_get = local_tools.get_categorical_mapping

    def observe(*args, **kwargs):
        names.append(kwargs['tablename'])
        return real_get(*args, **kwargs)

    monkeypatch.setattr(local_tools, 'get_categorical_mapping', observe)

    def one_frame(operation, *args, **kwargs):
        names.clear()
        result = operation(*args, **kwargs)
        assert Counter(names) == {'comm_frame_ea': 1, 'comm_ea': 1}
        return result

    for key, iid in ((LINK, IDS[1]), (OWN, IDS[0])):
        inputs = one_frame(country.derivation_inputs, key, wave=YEAR)
        assert list(inputs.index.get_level_values('i')) == [iid]
        assert list(inputs.columns) == ['HHID', 'comm']
    same = one_frame(country.derivation_inputs, SAME, wave=YEAR)
    assert same.index.get_level_values('i').tolist() == [IDS[3]] * 3
    assert same['_source'].tolist() == [f'{year}/Data/GSEC1.dta' for year in DONORS]
    original = same.copy(deep=True)
    assert one_frame(replay_a, same).tolist() == ['42']
    pd.testing.assert_frame_equal(same, original)
    assert same.attrs == original.attrs
    ordinary = pd.DataFrame({'comm': ['7163452', '88888888', '7654320', '7163453', None]})
    labels = one_frame(direct_a, ordinary).astype('string').fillna('NA')
    assert labels.tolist() == ['87654322', '42', 'NA', 'NA', 'NA']
    pd.testing.assert_frame_equal(wave_sample()[0], b)
