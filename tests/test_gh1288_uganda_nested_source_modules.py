"""Uganda's nested Age and education adapters use their declared source."""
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
WAVE = '2010-11'
WAVES = ('2005-06', '2009-10', WAVE, '2011-12', '2013-14', '2015-16', '2018-19', '2019-20')
HOUSEHOLD = 'invented-uga-01'
TABLES = ('household_roster', 'individual_education')
EDU = 'Educational Attainment'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def configure(path):
    root = path / 'Uganda'
    (path / '.dvc').mkdir(parents=True)
    (path / '.dvc' / 'config').write_text('[core]\n    no_scm = true\n')
    for folder in ('', *WAVES):
        target = root / folder / '_'
        target.mkdir(parents=True)
        for p in (STOCK / folder / '_').iterdir():
            if p.is_file() and (p.suffix in ('.org', '.py', '.yml') or p.name == 'Makefile'):
                shutil.copyfile(p, target / p.name)
    (root / '_' / 'panel_ids.json').write_text('{}')
    (root / '_' / 'updated_ids.json').write_text(json.dumps({w: {} for w in WAVES}))
    raw = root / WAVE / 'Data'
    raw.mkdir()
    options = {'version': 118, 'write_index': False, 'time_stamp': datetime(2000, 1, 1)}
    pd.DataFrame({
        'HHID': [HOUSEHOLD], 'PID': [1], 'h2q3': ['Male'], 'h2q4': ['Head'],
        'h2q5': [12], 'h2q8': [24], 'h2q9a': [99], 'h2q9b': [99], 'h2q9c': [9999],
    }).to_stata(raw / 'GSEC2.dta', **options)
    pd.DataFrame({'HHID': [HOUSEHOLD] * 2, 'PID': [1, 2], 'h4q7': [52., 7.]}).to_stata(
        raw / 'GSEC4.dta', value_labels={'h4q7': {7: 'Completed P.7'}}, **options)
    return root


def keys(model):
    return [[model._table_cache_hash(table, [WAVE]), model[WAVE]._input_hash(table)]
            for table in TABLES]


def paths(root):
    return [[root / 'Uganda' / 'var' / f'{table}.parquet',
             root / 'Uganda' / WAVE / '_' / f'{table}.parquet'] for table in TABLES]


def stored(root):
    return [[local_tools.read_parquet_cache_hash(p) for p in pair] for pair in paths(root)]


def sample(root, model):
    path = root / 'Uganda' / 'var' / 'sample.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(
        {'v': ['invented-cluster'], 'weight': [1.], 'panel_weight': [1.],
         'Rural': ['Rural'], 'strata': ['invented-stratum']},
        index=pd.MultiIndex.from_tuples([(HOUSEHOLD, WAVE)], names=['i', 't']),
    )
    local_tools.to_parquet(frame, path, absolute_path=True,
                           cache_hash=model._table_cache_hash('sample', WAVES),
                           cache_waves=list(WAVES))
    return path


def execute(model):
    return [getattr(model, table)(waves=[WAVE]) for table in TABLES]


def values(frames):
    assert [len(f) for f in frames] == [1, 2]
    assert all(set(f.index.get_level_values('t')) == {WAVE}
               and set(f.index.get_level_values('i')) == {HOUSEHOLD}
               and set(f.index.get_level_values('v')) == {'invented-cluster'}
               for f in frames)
    assert frames[1][EDU].iloc[1] == 'Primary complete'
    return frames[0]['Age'].item(), frames[1][EDU].iloc[0]


def test_public_uganda_nested_helpers_use_current_source(
        fresh_process_fingerprints, tmp_path, monkeypatch):
    config = tmp_path / 'config'
    managed = tmp_path / 'managed'
    own = configure(config)
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config))
    monkeypatch.setenv('LSMS_DATA_DIR', str(managed))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.setattr(sys, 'dont_write_bytecode', True)
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        # The edited copies provide unmistakable test markers, not policies.
        specs = [
            ('_age_helpers.py', b'return v if 0 <= v <= 130 else None',
             b'return v + 1 if 0<=v<=130 else None'),
            ('_education_helpers.py', b'df.loc[leftover, _COL] = "Unknown"',
             b'df.loc[leftover,_COL] = "Informal"'),
        ]
        wrapper = own / WAVE / '_' / 'mapping.py'
        wrapper_sha = sha(wrapper)
        variants = []
        for name, old, new in specs:
            helper = own / '_' / name
            original = helper.read_bytes()
            assert original == (STOCK / '_' / name).read_bytes()
            assert len(new) == len(old) and original.count(old) == 1
            st = helper.stat()
            pyc = Path(importlib.util.cache_from_source(str(helper)))
            py_compile.compile(str(helper), doraise=True,
                               invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
            magic, flags, when, size = struct.unpack('<4sIII', pyc.read_bytes()[:16])
            assert (magic, flags, when, size) == (
                importlib.util.MAGIC_NUMBER, 0, int(st.st_mtime), st.st_size)
            variants.append((helper, original.replace(old, new, 1), st, pyc, sha(pyc)))

        held = ll.Country('Uganda', preload_panel_ids=False)
        assert held.file_path == own and tuple(held.waves) == WAVES
        sample(managed, held)
        a_keys = keys(held)
        old_frames = execute(held)
        assert values(old_frames) == (24, 'Unknown') and stored(managed) == a_keys
        for helper, after, st, pyc, pyc_sha in variants:
            helper.write_bytes(after)
            os.utime(helper, ns=(st.st_atime_ns, st.st_mtime_ns))
            now = helper.stat()
            assert (now.st_size, now.st_mtime_ns) == (st.st_size, st.st_mtime_ns)
            assert helper.read_bytes() == after and sha(pyc) == pyc_sha

        current_sample = sample(managed, held)
        b_keys = keys(held)
        assert all(x != y for before, after in zip(a_keys, b_keys) for x, y in zip(before, after))
        rebuilt = execute(held)
        assert stored(managed) == b_keys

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
tables=('household_roster','individual_education')
w='2010-11'
pd.to_pickle([getattr(c,t)(waves=[w]) for t in tables], sys.argv[1])
print(json.dumps([[c._table_cache_hash(t,[w]), c[w]._input_hash(t)] for t in tables]))
'''
        def fresh(conf, where, label):
            output = tmp_path / f'{label}-generated.pkl'
            if where != managed:
                target = where / 'Uganda/var/sample.parquet'
                target.parent.mkdir(parents=True)
                shutil.copy2(current_sample, target)
            proc = subprocess.run([sys.executable, '-B', '-c', code, str(output)],
                                  env=dict(os.environ, LSMS_COUNTRIES_ROOT=str(conf),
                                           LSMS_DATA_DIR=str(where)), cwd=PACKAGE,
                                  check=True, text=True, capture_output=True)
            assert json.loads(proc.stdout.splitlines()[-1]) == stored(where) == b_keys
            return pd.read_pickle(output)  # only this test's generated public result

        def state():
            return [(p.stat().st_ino, p.stat().st_mtime_ns, sha(p))
                    for two in paths(managed) for p in two]
        before_warm = state()
        warm = fresh(config, managed, 'warm')
        assert state() == before_warm
        stale_pyc_cold = fresh(config, tmp_path / 'with-pyc', 'pyc-cold')
        clean_cold = fresh(clean, tmp_path / 'without-pyc', 'clean-cold')
        assert values(clean_cold) == (25, 'Informal')
        assert all(sha(pyc) == pyc_sha for _, _, _, pyc, pyc_sha in variants)
        assert sha(wrapper) == wrapper_sha
        assert not {'_uganda_age_helpers', '_uganda_education_helpers'} & sys.modules.keys()
        assert [values(f) for f in (rebuilt, warm, stale_pyc_cold)] == [(25, 'Informal')] * 3
        for candidate in (rebuilt, warm, stale_pyc_cold):
            for actual, expected in zip(candidate, clean_cold):
                pd.testing.assert_frame_equal(actual, expected, check_exact=True)
                assert actual.attrs == expected.attrs
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()
