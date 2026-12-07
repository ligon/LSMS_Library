"""A changed Panel cover must not inherit refresh ownership from the old one."""

import os
from pathlib import Path
import shutil
import sys

import pandas as pd

from lsms_library import Country, local_tools, paths
from lsms_library.countries.Malawi._ import malawi


_WAVE = '2024-25'
_MALAWI = Path(malawi.__file__).resolve().parents[1]
_PANEL = Path(f'Malawi/{_WAVE}/Data/Panel/hh_mod_a_filt_24.dta')
_IHS6 = Path(f'Malawi/{_WAVE}/Data/Cross_Sectional/hh_mod_a_filt.dta')


def _write_pointer(source, generation):
    sidecar = source.with_suffix('.dta.dvc')
    sidecar.parent.mkdir(parents=True, exist_ok=True)
    sidecar.write_text(f'outs:\n- md5: {generation * 32}\n  path: {source.name}\n')
    return sidecar


def test_unreadable_or_missing_pointer_bypasses_the_ownership_memo(monkeypatch, tmp_path):
    root = tmp_path / 'countries'
    source = root / _PANEL
    sidecar = _write_pointer(source, 'a')
    monkeypatch.setattr(paths, 'countries_root', lambda: root)
    previous = [None]
    reads = []

    def fake_reader(path, **kwargs):
        assert Path(path) == source
        reads.append(path)
        return pd.DataFrame({'y5_hhid': ['panel'], 'case_id': ['same'],
                             'y4_hhid': previous})

    monkeypatch.setattr(local_tools, 'get_dataframe', fake_reader)
    assert malawi.ihps24_refreshed() == {'panel': 'same'}
    assert malawi.ihps24_refreshed() == {'panel': 'same'}
    assert len(reads) == 1

    # A directory at the pointer path is unreadable as a file in normal and
    # privileged test environments. Losing the pointer entirely also bypasses.
    sidecar.unlink()
    sidecar.mkdir()
    previous[0] = 'old-panel'
    assert malawi.ihps24_refreshed() == {}
    sidecar.rmdir()
    previous[0] = None
    assert malawi.ihps24_refreshed() == {'panel': 'same'}
    assert len(reads) == 3

    # A different country root must not hit the same-generation entry.
    root = tmp_path / 'other-countries'
    source = root / _PANEL
    _write_pointer(source, 'a')
    previous[0] = 'other-panel'
    assert malawi.ihps24_refreshed() == {}
    assert len(reads) == 4


def test_sample_rebuild_uses_new_ownership_at_the_same_root(monkeypatch, tmp_path):
    root = tmp_path / 'countries'
    country_dir = root / 'Malawi'
    (country_dir / '_').mkdir(parents=True)
    (country_dir / _WAVE / '_').mkdir(parents=True)
    for name in ('data_scheme.yml', 'malawi.py', 'malawi_sample_component.py',
                 'malawi_shocks.py', 'categorical_mapping.org'):
        shutil.copyfile(_MALAWI / '_' / name, country_dir / '_' / name)
    for name in ('data_info.yml', 'mapping.py'):
        shutil.copyfile(_MALAWI / _WAVE / '_' / name, country_dir / _WAVE / '_' / name)
    documentation = country_dir / _WAVE / 'Documentation'
    documentation.mkdir()
    (documentation / 'SOURCE.org').touch()
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    cache = tmp_path / 'wave-cache'
    monkeypatch.setenv('LSMS_DATA_DIR', str(cache))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.delitem(sys.modules, 'malawi', raising=False)
    paths.countries_root.cache_clear()
    paths.data_root.cache_clear()

    sidecar = _write_pointer(root / _PANEL, 'a')
    _write_pointer(root / _IHS6, 'c')
    initial_stat = sidecar.stat()
    reads = []

    def fake_reader(path, **kwargs):
        key = Path(path).resolve().relative_to(root)
        assert key in (_PANEL, _IHS6)
        retained = 'b' * 32 in sidecar.read_text()
        reads.append((key, retained))
        if key == _PANEL:
            return pd.DataFrame({'case_id': ['same'], 'y5_hhid': ['panel'],
                                 'y4_hhid': ['old-panel' if retained else None],
                                 'ea_id': ['a'], 'district': ['Blantyre'],
                                 'reside': ['Urban'], 'region': ['South'],
                                 'hh_wgt': [2.], 'wt_cross': [3.], 'wt_long': [5.]})
        return pd.DataFrame({'case_id': ['same'], 'ea_id': ['a'], 'district': ['Blantyre'],
                             'reside': ['Urban'], 'region': ['South'], 'hh_wgt': [7.]})

    monkeypatch.setattr(local_tools, 'get_dataframe', fake_reader)
    first = Country('Malawi')[_WAVE]
    old = first.sample()
    before = first._input_hash('sample')
    assert list(old.index.get_level_values('i')) == ['cs-24-same']
    assert old.iloc[0]['ihps_hhid'] == 'panel'
    assert reads == [(_IHS6, False), (_PANEL, False), (_PANEL, False)]

    _write_pointer(root / _PANEL, 'b')
    os.utime(sidecar, ns=(initial_stat.st_atime_ns, initial_stat.st_mtime_ns))
    assert sidecar.stat().st_size == initial_stat.st_size
    assert sidecar.stat().st_mtime_ns == initial_stat.st_mtime_ns
    reads.clear()
    second = Country('Malawi')[_WAVE]
    after = second._input_hash('sample')
    assert after != before
    new = second.sample()
    assert list(new.index.get_level_values('i')) == ['cs-24-same', 'panel']
    assert new['SampleComponent'].tolist() == ['IHS', 'IHPS']
    assert pd.isna(new.iloc[0]['ihps_hhid'])
    assert reads == [(_IHS6, True), (_PANEL, True), (_PANEL, True)]
    parquet = cache / 'Malawi' / _WAVE / '_' / 'sample.parquet'
    assert local_tools.read_parquet_cache_hash(parquet) == after

    reads.clear()
    helper = second.formatting_functions['sample'].__globals__['ihps24_refreshed']
    helper.__globals__['_ihps24_refreshed'].cache_clear()
    warm = Country('Malawi')[_WAVE].sample()
    pd.testing.assert_frame_equal(new, warm)
    assert not reads

    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'clean-cache'))
    paths.data_root.cache_clear()
    clean = Country('Malawi')[_WAVE].sample()
    pd.testing.assert_frame_equal(new, clean)
    assert reads == [(_IHS6, True), (_PANEL, True), (_PANEL, True)]
