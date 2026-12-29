"""The declared Malawi shocks formatter must use the current leaf source."""
from pathlib import Path
import os
import shutil
import sys

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root, data_root


STOCK = Path(local_tools.__file__).resolve().parent / 'countries' / 'Malawi'
LEAF = 'malawi_shocks.py'


def _edit_leaf(path, *, first=1, second=2):
    old = f"'most severe': {first}".encode()
    new = f"'most severe': {second}".encode()
    st = path.stat()
    body = path.read_bytes()
    assert body.count(old) == 1
    path.write_bytes(body.replace(old, new))
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert path.stat().st_size == st.st_size
    assert path.stat().st_mtime_ns == st.st_mtime_ns


def _rank_hook(path):
    frame = pd.DataFrame({'Experienced': ['Yes'], 'Rank': ['Most severe']})
    hook = local_tools.get_formatting_functions(path, 'formatting_Malawi')['shocks']
    return int(hook(frame)['Rank'].item())


def test_two_paths_and_same_path_new_bytes_keep_independent_helpers(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, 'malawi_shocks', None)
    monkeypatch.delitem(sys.modules, 'malawi_shocks')
    roots = []
    for dirname in ('a', 'b'):
        root = tmp_path / dirname
        root.mkdir()
        # All table hooks load with mapping.py. Income hooks also bind
        # the refreshment rule from the sibling country source.
        for filename in ('mapping.py', 'malawi.py',
                         *(p.name for p in (STOCK / '_').glob('malawi_*.py'))):
            shutil.copyfile(STOCK / '_' / filename, root / filename)
        roots.append(root)
    a, b = roots
    _edit_leaf(b / LEAF, second=3)
    assert _rank_hook(a / 'mapping.py') == 1
    assert _rank_hook(b / 'mapping.py') == 3
    assert _rank_hook(a / 'mapping.py') == 1
    _edit_leaf(a / LEAF)
    assert _rank_hook(a / 'mapping.py') == 2
    assert _rank_hook(b / 'mapping.py') == 3
    assert 'malawi_shocks' not in sys.modules


def _source_frame(household_field, household, rank):
    return pd.DataFrame({
        household_field: [household], 'hh_u0a': ['Drought'],
        'hh_u01': ['Yes'], 'hh_u02': [rank],
        **{f'hh_u03{x}': ['Decrease'] for x in 'abcde'},
        **{f'hh_u04{x}': ['Relied on own savings'] for x in 'abc'},
        # GH #1917: unserved follow-ups the waves read raw (unanswered here).
        **{f: [None] for f in ('hh_u01_1', 'hh_u01_2a', 'hh_u01_2b', 'hh_u04_oth')},
    })


@pytest.fixture
def local_malawi(tmp_path, monkeypatch):
    root = tmp_path / 'countries'
    dest = root / 'Malawi'
    for folder in ('_', '2019-20/_', '2024-25/_'):
        (dest / folder).mkdir(parents=True)
        for src in (STOCK / folder).iterdir():
            if src.suffix in {'.py', '.yml', '.org'} and src.is_file():
                shutil.copyfile(src, dest / folder / src.name)
    for wave in ('2019-20', '2024-25'):
        doc = Path(wave) / 'Documentation' / 'SOURCE.org'
        (dest / doc).parent.mkdir()
        shutil.copyfile(STOCK / doc, dest / doc)
    managed = tmp_path / 'managed'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    monkeypatch.setenv('LSMS_DATA_DIR', str(managed))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.setitem(sys.modules, 'malawi_shocks', None)
    monkeypatch.delitem(sys.modules, 'malawi_shocks')
    countries_root.cache_clear()
    data_root.cache_clear()
    yield dest, managed
    countries_root.cache_clear()
    data_root.cache_clear()


@pytest.mark.parametrize('wave', ['2019-20', '2024-25'])
def test_real_yaml_hook_rebuilds_and_stamps_from_current_malawi_leaf(
        wave, local_malawi, monkeypatch):
    country, managed = local_malawi
    inputs = {
        'HH_MOD_U.dta': _source_frame('case_id', 'current', 'Most severe'),
        'hh_mod_u.dta': _source_frame('case_id', 'current', 'Most severe'),
        'hh_mod_u_24.dta': _source_frame('y5_hhid', 'panel', 3),
        'hh_mod_a_filt_24.dta': pd.DataFrame({
            'y5_hhid': ['panel'], 'y4_hhid': ['previous'], 'case_id': ['base'],
        }),
    }
    read = []

    def fixture_source(path, **kwargs):
        name = Path(path).name
        read.append(name)
        return inputs[name].copy(deep=True)

    monkeypatch.setattr(local_tools, 'get_dataframe', fixture_source)
    opened = Country('Malawi', preload_panel_ids=False)[wave]
    assert opened.file_path.parent == country
    cache = managed / 'Malawi' / wave / '_' / 'shocks.parquet'
    akey = opened._input_hash('shocks')
    a = opened.grab_data('shocks')
    observed = 1 if wave == '2019-20' else 3
    assert sorted(a['Rank'].tolist()) == ([1] if observed == 1 else [1, 3])
    assert a['Rank'].dtype == 'Int64'
    assert local_tools.read_parquet_cache_hash(cache) in (akey, akey.encode())

    _edit_leaf(country / '_' / LEAF)
    bkey = opened._input_hash('shocks')
    assert bkey != akey
    b = opened.grab_data('shocks')
    assert sorted(b['Rank'].tolist()) == ([2] if observed == 1 else [2, 3])
    assert local_tools.read_parquet_cache_hash(cache) in (bkey, bkey.encode())
    pd.testing.assert_frame_equal(a.drop(columns='Rank'), b.drop(columns='Rank'))
    assert read == (['HH_MOD_U.dta'] * 2 if wave == '2019-20' else [
        'hh_mod_u.dta', 'hh_mod_u_24.dta', 'hh_mod_a_filt_24.dta',
    ] * 2)

    def no_source(*args, **kwargs):
        pytest.fail('warm Malawi shocks attempted a generated source read')

    monkeypatch.setattr(local_tools, 'get_dataframe', no_source)
    parked = cache.stat()
    warm = Country('Malawi', preload_panel_ids=False)[wave].grab_data('shocks')
    pd.testing.assert_frame_equal(warm, b)
    assert cache.stat().st_ino == parked.st_ino
    assert cache.stat().st_mtime_ns == parked.st_mtime_ns
