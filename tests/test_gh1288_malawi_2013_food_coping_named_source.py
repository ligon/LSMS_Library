"""One normal generated IHPS Module H Wave and its configured helper binding."""
import ast
from datetime import datetime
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
WAVE = '2013-14'
TABLE = 'food_coping'
MEMBER = 'HH_MOD_H_13.dta'
PANEL_IDS = ['1001-001', '1001-002']


def test_uses_existing_declared_source_binding():
    tree = ast.parse((STOCK / WAVE / '_/food_coping.py').read_bytes())
    assert not any(isinstance(node, ast.ImportFrom) and node.module == 'malawi'
                   for node in ast.walk(tree)), 'food-coping Wave still imports its helper by name'
    assert any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == '_exec_declared_source_module' for node in ast.walk(tree))


def project(private, root):
    config = private / 'countries' / 'Malawi'
    for visit in ('', WAVE):
        dest = config / visit / '_'
        dest.mkdir(parents=True)
        for entry in (STOCK / visit / '_').iterdir():
            if entry.is_file() and (entry.suffix in {'.py', '.org', '.yml'} or entry.name == 'Makefile'):
                shutil.copyfile(entry, dest / entry.name)
    docs = config / WAVE / 'Documentation'
    docs.mkdir()
    shutil.copyfile(STOCK / WAVE / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    dvc = config.parent / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')

    # Two rows on the released y2_hhid grain. Preserve zero, a missing
    # strategy/day (no substitute), and an out-of-range report.
    generated = private / MEMBER
    pd.DataFrame(dict(y2_hhid=PANEL_IDS, hh_h02a=[7, 2], hh_h02b=[0, 1],
                      hh_h02c=[3, float('nan')], hh_h02d=[4, 20],
                      hh_h02e=[5, 6])).to_stata(
        generated, version=118, write_index=False, time_stamp=datetime(2020, 1, 1))
    payload = generated.read_bytes()
    address = hashlib.md5(payload, usedforsecurity=False).hexdigest()
    role = config / WAVE / 'Data'
    role.mkdir()
    (role / (MEMBER + '.dvc')).write_text(
        f'outs:\n- md5: {address}\n  size: {len(payload)}\n  path: {MEMBER}\n')
    blob = root / 'dvc-cache' / address[:2] / address[2:]
    blob.parent.mkdir(parents=True)
    blob.write_bytes(payload)
    return config, blob


def launch(config, root):
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config.parent), 'LSMS_DATA_DIR': str(root),
           'LSMS_ISSUES_LOG': str(root / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'FOOD_COPING_PACKAGE': str(PACKAGE)}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__], cwd=PACKAGE.parent,
                   env=env, check=True, timeout=70)
    assert not list(config.rglob('*.parquet'))
    return pd.read_pickle(root / 'answer.pickle'), (root / 'keys.txt').read_text().splitlines()


def child():
    from lsms_library import Country, local_tools
    from lsms_library.paths import countries_root, data_root

    assert PACKAGE == Path(os.environ['FOOD_COPING_PACKAGE']).resolve()
    assert countries_root() == Path(os.environ['LSMS_COUNTRIES_ROOT'])
    assert local_tools._DVC_CACHE_DIR == data_root() / 'dvc-cache'
    model = Country('Malawi', preload_panel_ids=False)
    wave = model[WAVE]
    assert TABLE in wave.data_scheme and TABLE not in wave.resources
    keys = [model._table_cache_hash(TABLE, [WAVE]), wave._input_hash(TABLE)]
    assert all(keys)
    frame = wave.food_coping()
    assert frame.index.names == ['t', 'i', 'Strategy']
    assert frame.index.is_unique and set(frame.index.get_level_values('i')) == set(PANEL_IDS)

    root = data_root('Malawi')
    physical = root / WAVE / '_/food_coping.parquet'
    assert physical.is_file() and local_tools.read_parquet_cache_hash(physical) is None
    assert not (root / 'var/food_coping.parquet').exists()
    frame.to_pickle(data_root() / 'answer.pickle')
    (data_root() / 'keys.txt').write_text('\n'.join(keys))


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock GNU Make Wave recipe')
def test_stock_module_h_uses_configured_helper_with_unchanged_other_rows(tmp_path):
    first, second = tmp_path / 'first', tmp_path / 'second'
    root1, root2 = first / 'managed', second / 'managed'
    config1, _ = project(first, root1)
    config2, blob2 = project(second, root2)
    source = config2 / '_/malawi.py'
    old_line = b'days = days.where((days >= 0) & (days <= 7))'
    new_line = b'days = days.where((days >= 0) & (days <= 6))'
    actual = source.read_bytes()
    assert actual.count(old_line) == 1
    # Only an ordinary edit to the declared helper in the second generated
    # root. This makes the observed helper generation unambiguous.
    source.write_bytes(actual.replace(old_line, new_line))
    before, old_keys = launch(config1, root1)
    after, new_keys = launch(config2, root2)
    assert len(old_keys) == len(new_keys) == 2 and all(a != b for a, b in zip(old_keys, new_keys))
    assert list(before.columns) == ['Days'] and str(before.Days.dtype) == 'Int64'
    assert sorted(before.Days.tolist()) == [0, 1, 2, 3, 4, 5, 6, 7]
    assert before.loc[(WAVE, PANEL_IDS[0], 'LessPreferred'), 'Days'] == 7
    assert before.loc[(WAVE, PANEL_IDS[0], 'LimitPortion'), 'Days'] == 0
    assert (WAVE, PANEL_IDS[1], 'ReduceMeals') not in before.index
    assert (WAVE, PANEL_IDS[1], 'RestrictAdults') not in before.index
    pd.testing.assert_frame_equal(after, before.drop(index=(WAVE, PANEL_IDS[0], 'LessPreferred')),
                                  check_exact=True)
    assert after.attrs == before.attrs

    physical = root2 / 'Malawi' / WAVE / '_/food_coping.parquet'
    seal = (physical.stat().st_ino, physical.stat().st_mtime_ns, physical.read_bytes())
    blob2.rename(second / 'withheld-generated-module-h')
    warm, warm_keys = launch(config2, root2)
    pd.testing.assert_frame_equal(warm, after, check_exact=True)
    assert warm_keys == new_keys
    assert (physical.stat().st_ino, physical.stat().st_mtime_ns, physical.read_bytes()) == seal


if __name__ == '__main__':
    child()
