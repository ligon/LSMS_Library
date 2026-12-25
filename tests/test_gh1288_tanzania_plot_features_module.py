"""Actual ordinary present-owner plot_features uses the hashed country module."""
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

from lsms_library import local_tools
from lsms_library.paths import data_root
from tests.test_gh1831_tanzania_plot_features_publication import stock, _answer, pytestmark
from tests.test_gh1831_tanzania_plot_publication import _call, _fresh
from tests.test_gh1196_parquet_index_policy import _exact

TABLE = 'plot_features'
# GH #2097: the wave scripts assert that the registered area rule reproduces
# Area, so the probe edit moves Irrigated rather than the area screen.
ORIGINAL = b'irrigated = irr.map({1: True, 2: False})'
ALTERED = b'irrigated = irr.map({1: False, 2: True})'


def _sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _keys(c, wave):
    return c._table_cache_hash(TABLE, [wave]), c[wave]._input_hash(TABLE)


def _country_file(root):
    return root / 'Tanzania/var/plot_features.parquet'


def _identity(path):
    st = path.stat()
    return st.st_ino, st.st_mtime_ns, _sha(path)


PROGRAM = """
import json, os, sys
import pandas as pd
from pathlib import Path
import lsms_library as ll
from lsms_library import country
from lsms_library.paths import countries_root
assert Path(ll.__file__).resolve().is_relative_to(Path.cwd())
assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
label = sys.argv[2]
if label == 'warm':
    old_grab = country.Wave.grab_data
    def guard(self, name, *args, **kwargs):
        if name == 'plot_features':
            raise AssertionError('warm path descended to plot_features Wave')
        return old_grab(self, name, *args, **kwargs)
    country.Wave.grab_data = guard
c = ll.Country('Tanzania', preload_panel_ids=False)
w = sys.argv[3]
df = c.plot_features(waves=[w], currency=None)
pd.to_pickle(df, sys.argv[1])
print(json.dumps([c._table_cache_hash('plot_features', [w]), c[w]._input_hash('plot_features')]))
"""


@pytest.mark.parametrize("wave, row, names", [
    ("2019-20", ("fixture-panel-sdd", "2019-20", "cluster-sdd", "7", "long rains"),
     ("AG_SEC_02.dta", "AG_SEC_3A.dta", "AG_SEC_3B.dta")),
    ("2020-21", ("fixture-panel-y5", "2020-21", "cluster-y5", "8", "long rains"),
     ("ag_sec_01.dta", "ag_sec_02.dta", "ag_sec_3a.dta", "ag_sec_3b.dta")),
], ids=["sdd", "y5"])
def test_actual_plot_features_uses_exact_declared_source(fresh_process_fingerprints, stock, tmp_path, monkeypatch,
                                                         wave, row, names):
    config, tz = stock
    managed = tmp_path / 'managed'
    monkeypatch.setenv('LSMS_DATA_DIR', str(managed))
    monkeypatch.setenv('PYTHONDONTWRITEBYTECODE', '1')
    monkeypatch.delenv('PYTHONPYCACHEPREFIX', raising=False)
    data_root.cache_clear()
    blobs = []
    for basename in names:
        raw = tz / wave / 'Data' / basename
        md5 = hashlib.md5(raw.read_bytes(), usedforsecurity=False).hexdigest()
        blob = managed / 'dvc-cache' / md5[:2] / md5[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        raw.rename(blob)
        raw.with_suffix('.dta.dvc').write_text(f'outs:\n- md5: {md5}\n  path: {raw.name}\n')
        blobs.append(blob)

    module = tz / '_/tanzania.py'
    wrapper = tz / wave / '_/plot_features.py'
    original = module.read_bytes()
    assert len(ORIGINAL) == len(ALTERED) and original.count(ORIGINAL) == 1
    file_digest = _sha(wrapper)
    st = module.stat()
    pyc = Path(importlib.util.cache_from_source(str(module)))
    py_compile.compile(str(module), doraise=True, invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP)
    headers = struct.unpack('<4sIII', pyc.read_bytes()[:16])
    assert headers == (importlib.util.MAGIC_NUMBER, 0, int(st.st_mtime), st.st_size)
    old_pyc = _identity(pyc)
    c = _fresh()
    assert c.file_path == tz
    keys_a = _keys(c, wave)
    answer_a = _call(TABLE, [wave], c)
    _answer(answer_a, [wave])
    cache = _country_file(managed)
    assert local_tools.read_parquet_cache_hash(cache) == keys_a[0]
    assert local_tools.read_parquet_cache_waves(cache) is not None
    module.write_bytes(original.replace(ORIGINAL, ALTERED, 1))
    os.utime(module, ns=(st.st_atime_ns, st.st_mtime_ns))
    assert (module.stat().st_size, module.stat().st_mtime_ns) == (st.st_size, st.st_mtime_ns)
    keys_b = _keys(c, wave)
    assert all(a != b for a, b in zip(keys_a, keys_b))
    held = _call(TABLE, [wave], c)
    assert local_tools.read_parquet_cache_hash(cache) == keys_b[0]
    before_warm = _identity(cache)

    def fresh(conf, where, label):
        out = tmp_path / f'{label}-fixture.pkl'
        if where != managed:
            shutil.copytree(managed / 'dvc-cache', where / 'dvc-cache')
        env = dict(os.environ, LSMS_COUNTRIES_ROOT=str(conf), LSMS_DATA_DIR=str(where))
        proc = subprocess.run([sys.executable, '-B', '-c', PROGRAM, str(out), label, wave],
                              cwd=Path.cwd(),
                              env=env, text=True, capture_output=True, timeout=100)
        assert proc.returncode == 0, proc.stderr[-4000:]
        assert tuple(json.loads(proc.stdout.splitlines()[-1])) == keys_b
        assert local_tools.read_parquet_cache_hash(_country_file(where)) == keys_b[0]
        return pd.read_pickle(out)

    clean = tmp_path / 'clean'
    shutil.copytree(config, clean, ignore=shutil.ignore_patterns('__pycache__'))
    assert not list(clean.rglob('*.pyc'))
    clean_b = fresh(clean, tmp_path / 'clean-root', 'clean')
    inherited_b = fresh(config, tmp_path / 'old-pyc-root', 'old-pyc')
    print('pre-warm-values', json.dumps({
        'held': bool(held.at[row, 'Irrigated']),
        'clean_b': bool(clean_b.at[row, 'Irrigated']),
        'inherited_b': bool(inherited_b.at[row, 'Irrigated']),
    }))
    displaced = []
    for blob in blobs:
        dst = tmp_path / f'withheld-{blob.parent.name}{blob.name}'
        blob.rename(dst)
        assert not blob.exists()
        displaced.append((dst, blob))
    assert _keys(c, wave) == keys_b
    try:
        warm = fresh(config, managed, 'warm')
    finally:
        for dst, src in displaced:
            dst.rename(src)
    assert _identity(cache) == before_warm
    assert _identity(pyc) == old_pyc and _sha(wrapper) == file_digest

    expected = answer_a.copy()
    # The swapped coding flips every answered Irrigated value, both seasons.
    expected['Irrigated'] = ~answer_a['Irrigated']
    assert answer_a.at[row, 'Irrigated'] == True  # noqa: E712
    _exact(clean_b, expected)
    print('exact-generations', json.dumps({
        'wave': wave, 'country_key_changed': keys_a[0] != keys_b[0], 'wave_key_changed': keys_a[1] != keys_b[1],
        'old_irrigated': bool(answer_a.at[row, 'Irrigated']), 'expected_irrigated': bool(expected.at[row, 'Irrigated']),
        'held': bool(held.at[row, 'Irrigated']), 'fresh_warm_no_plot_source': bool(warm.at[row, 'Irrigated']),
        'cold_with_old_bytecode': bool(inherited_b.at[row, 'Irrigated']),
        'verified_clean_cold': bool(clean_b.at[row, 'Irrigated']),
        'warm_country_identity_unchanged': True, 'old_bytecode_unchanged': True,
    }))
    for observed in (held, warm, inherited_b):
        _exact(observed, expected)
