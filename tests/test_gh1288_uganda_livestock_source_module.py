"""A real Uganda livestock Wave script must use the declared country module."""
from datetime import datetime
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

import lsms_library as ll
from lsms_library import local_tools
from lsms_library.paths import countries_root, data_root


PACKAGE = Path(ll.__file__).resolve().parents[1]
STOCK = PACKAGE / 'lsms_library' / 'countries' / 'Uganda'
WAVE = '2009-10'
WAVES = ('2005-06', WAVE, '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20')
TABLE = 'livestock'
HH = 'invented-uga-livestock'


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def configure(config, managed):
    (config / '.dvc').mkdir(parents=True)
    (config / '.dvc' / 'config').write_text('[core]\n    no_scm = true\n')
    root = config / 'Uganda'
    for visit in ('', *WAVES):
        target = root / visit / '_'
        target.mkdir(parents=True)
        for source in (STOCK / visit / '_').iterdir():
            if source.is_file() and (source.suffix in ('.org', '.py', '.yml') or source.name == 'Makefile'):
                shutil.copyfile(source, target / source.name)
    (root / '_' / 'panel_ids.json').write_text('{}')
    (root / '_' / 'updated_ids.json').write_text(json.dumps({w: {} for w in WAVES}))
    dest = root / WAVE / 'Data'
    dest.mkdir()
    for section, (species, head, value) in {
        'A': (['Indigenous cattle'], [0], [5]),
        'B': (['Male Goats', 'Pigs'], [3, 2], [25, 57]),
        'C': (['Broilers'], [0], [5]),
    }.items():
        prefix = 'a6' + section.lower() + 'q'
        n = len(species)
        # Match the actual named columns and three scripted Stata roles.
        raw = dest / f'AGSEC6{section}.dta'
        pd.DataFrame({'HHID': [HH] * n, prefix + '2': species, prefix + '5': head,
                      prefix + '6': value, prefix + '12': [0] * n,
                      prefix + '14': [0] * n}).to_stata(
            raw, write_index=False, version=118, time_stamp=datetime(2000, 1, 1))
        md5 = hashlib.md5(raw.read_bytes(), usedforsecurity=False).hexdigest()
        blob = managed / 'dvc-cache' / md5[:2] / md5[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        raw.rename(blob)
        raw.with_suffix('.dta.dvc').write_text(f'outs:\n- md5: {md5}\n  path: {raw.name}\n')
    return root


def keys(c):
    return c._table_cache_hash(TABLE, [WAVE]), c[WAVE]._input_hash(TABLE)


def artifacts(root):
    return (root / 'Uganda' / 'var' / 'livestock.parquet',
            root / 'Uganda' / WAVE / '_' / 'livestock.parquet')


def values(frame):
    assert len(frame) == 2 and frame.index.is_unique
    assert set(frame.index.get_level_values('t')) == {WAVE}
    assert set(frame.index.get_level_values('i')) == {HH}
    return dict(zip(frame.index.get_level_values('animal'), zip(frame['HeadCount'], frame['ValuePerAnimal'])))


def test_public_uganda_livestock_executes_declared_country_module(
        fresh_process_fingerprints, tmp_path, monkeypatch):
    config, managed = tmp_path / 'config', tmp_path / 'managed'
    own = configure(config, managed)
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config))
    monkeypatch.setenv('LSMS_DATA_DIR', str(managed))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('PYTHONDONTWRITEBYTECODE', '1')
    monkeypatch.delenv('PYTHONPYCACHEPREFIX', raising=False)
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        helper = own / '_' / 'uganda.py'
        wrapper = own / WAVE / '_' / 'livestock.py'
        original = helper.read_bytes()
        wrapper_digest = digest(wrapper)
        before, after = b"'male goats': 'Goats'", b"'male goats': 'Sheep'"
        assert len(before) == len(after) and original.count(before) == 1
        st = helper.stat()
        pyc = Path(importlib.util.cache_from_source(str(helper)))
        py_compile.compile(str(helper), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
        magic, flags, when, size = struct.unpack('<4sIII', pyc.read_bytes()[:16])
        assert (magic, flags, when, size) == (importlib.util.MAGIC_NUMBER, 0, int(st.st_mtime), st.st_size)
        old_pyc = digest(pyc)
        held = ll.Country('Uganda', preload_panel_ids=False)
        assert held.file_path == own and tuple(held.waves) == WAVES
        country_cache, wave_cache = artifacts(managed)
        a_keys = keys(held)
        assert values(held.livestock(waves=[WAVE])) == {'Goats': (3, 25), 'Pigs': (2, 57)}
        assert local_tools.read_parquet_cache_hash(country_cache) == a_keys[0]
        assert wave_cache.exists()

        helper.write_bytes(original.replace(before, after, 1))  # synthetic distinguishable B
        os.utime(helper, ns=(st.st_atime_ns, st.st_mtime_ns))
        assert (helper.stat().st_size, helper.stat().st_mtime_ns) == (st.st_size, st.st_mtime_ns)
        b_keys = keys(held)
        assert all(k1 != k2 for k1, k2 in zip(a_keys, b_keys))
        rebuilt = held.livestock(waves=[WAVE])
        assert local_tools.read_parquet_cache_hash(country_cache) == b_keys[0]

        clean = tmp_path / 'clean'
        shutil.copytree(config, clean, ignore=shutil.ignore_patterns('__pycache__'))
        assert not list(clean.rglob('*.pyc'))
        code = '''
import json, sys
from pathlib import Path
import pandas as pd
import lsms_library as ll
assert Path(ll.__file__).resolve().is_relative_to(Path.cwd())
c=ll.Country('Uganda', preload_panel_ids=False)
table='livestock'
w='2009-10'
pd.to_pickle(c.livestock(waves=[w]), sys.argv[1])
print(json.dumps([c._table_cache_hash(table,[w]), c[w]._input_hash(table)]))
'''
        def fresh(conf, where, label):
            output = tmp_path / f'{label}-generated.pkl'
            if where != managed:
                shutil.copytree(managed / 'dvc-cache', where / 'dvc-cache')
            proc = subprocess.run([sys.executable, '-B', '-c', code, str(output)],
                                  env=dict(os.environ, LSMS_COUNTRIES_ROOT=str(conf), LSMS_DATA_DIR=str(where)),
                                  cwd=PACKAGE, check=True, text=True, capture_output=True)
            assert tuple(json.loads(proc.stdout.splitlines()[-1])) == b_keys
            assert local_tools.read_parquet_cache_hash(artifacts(where)[0]) == b_keys[0]
            return pd.read_pickle(output)

        def state():
            return [(p.stat().st_ino, p.stat().st_mtime_ns, digest(p)) for p in artifacts(managed)]

        warm_state = state()
        # A fresh warm reader has no generated L1 bytes to recover from.
        l1 = managed / 'dvc-cache'
        withdrawn = tmp_path / 'withdrawn-l1'
        withdrawn.mkdir()
        blobs = [(p, withdrawn / (p.parent.name + p.name)) for p in l1.glob('*/*') if p.is_file()]
        assert len(blobs) == 3
        for p, stash in blobs:
            p.rename(stash)
        try:
            warm = fresh(config, managed, 'warm')
            assert state() == warm_state
        finally:
            for p, stash in blobs:
                stash.rename(p)
        stale_cold = fresh(config, tmp_path / 'cold-with-pyc', 'cold-with-pyc')
        clean_cold = fresh(clean, tmp_path / 'clean-cold', 'clean-cold')
        expected = {'Sheep': (3, 25), 'Pigs': (2, 57)}
        assert values(clean_cold) == expected
        assert digest(pyc) == old_pyc and digest(wrapper) == wrapper_digest
        assert [values(x) for x in (rebuilt, warm, stale_cold)] == [expected] * 3
        for x in rebuilt, warm, stale_cold:
            pd.testing.assert_frame_equal(x, clean_cold, check_exact=True)
            assert x.attrs == clean_cold.attrs
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()
