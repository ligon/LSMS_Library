"""The three ordinary ESS Section 7 leaves bind their configured helper."""
import ast
from datetime import datetime
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from unittest.mock import patch

import pandas as pd
import pytest
import yaml

import lsms_library as ll


ROOT = Path(ll.__file__).resolve().parents[1]
STOCK = ROOT / 'lsms_library/countries/Ethiopia'
TABLE = 'food_coping'
ROLES = {
    '2011-12': ('sect7_hh_w1.dta', 'household_id'),
    '2013-14': ('sect7_hh_w2.dta', 'household_id2'),
    '2015-16': ('sect7_hh_w3.dta', 'household_id2'),
}
ALL = [*ROLES, '2018-19', '2021-22']


@pytest.mark.parametrize('wave', ROLES)
def test_coping_leaf_binds_exact_configured_source(wave):
    path = STOCK / wave / '_/food_coping.py'
    tree = ast.parse(path.read_bytes())
    assert not any(isinstance(node, ast.ImportFrom) and node.module == 'ethiopia'
                   for node in ast.walk(tree)), 'leaf still imports the Ethiopia helper by name'
    assert any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == '_exec_declared_source_module' for node in ast.walk(tree))
    member, hhid = ROLES[wave]
    assert f"get_dataframe('../Data/{member}', convert_categoricals=False)" in path.read_text()
    assert f"food_coping_for_wave('{wave}', df, '{hhid}')" in path.read_text()


def ids(wave):
    return f'Invented-{wave}-A', f'Invented-{wave}-B'


def fixture(root, data):
    config = root / 'Ethiopia'
    for wave in ('', *ALL):
        shutil.copytree(STOCK / wave / '_', config / wave / '_',
                        ignore=shutil.ignore_patterns('__pycache__', '*.parquet', '*.dta'))
        if wave:
            docs = config / wave / 'Documentation'
            docs.mkdir()
            shutil.copyfile(STOCK / wave / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    (root / '.dvc').mkdir()
    (root / '.dvc/config').write_text('[core]\n    no_scm = true\n    analytics = false\n')
    blobs = []
    for ordinal, (wave, (member, hhid)) in enumerate(ROLES.items(), start=1):
        role = config / wave / 'Data' / member
        role.parent.mkdir()
        assert (STOCK / wave / 'Data' / (member + '.dvc')).is_file()
        other_id = 'household_id2' if hhid == 'household_id' else 'household_id'
        rows = {hhid: ids(wave), other_id: ('Not-The-Role-A', 'Not-The-Role-B')}
        rows.update({f'hh_s7q02_{letter}': values for letter, values in zip('abcdefgh',
                    ([7, ordinal], [0, 4], [float('nan'), 6], [ordinal, 0],
                     [5, float('nan')], [-1, 3], [8, 1], [2, 7]))})
        buffer = io.BytesIO()
        pd.DataFrame(rows).to_stata(buffer, version=118, write_index=False,
                                    time_stamp=datetime(2000, 1, 1))
        payload = buffer.getvalue()
        address = hashlib.md5(payload, usedforsecurity=False).hexdigest()
        role.with_suffix('.dta.dvc').write_text(yaml.safe_dump({'outs': [
            {'md5': address, 'size': len(payload), 'path': member, 'hash': 'md5'}]}))
        assert not role.exists()
        blob = data / 'dvc-cache' / address[:2] / address[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        blob.write_bytes(payload)
        blobs.append(blob)
    return blobs


def want(wave, ordinal):
    left, right = ids(wave)
    # Use literal labels and only the expected keys, independent of the reducer.
    rows = {
        left: {'LessPreferred': 7, 'LimitVariety': 0, 'ReduceMeals': ordinal,
               'RestrictAdults': 5, 'WholeDay': 2},
        right: {'LessPreferred': ordinal, 'LimitVariety': 4, 'LimitPortion': 6,
                'ReduceMeals': 0, 'BorrowFood': 3, 'NoFood': 1, 'WholeDay': 7},
    }
    return sorted(((wave, i, strategy), days)
                  for i, values in rows.items() for strategy, days in values.items())


def child(config, data, mode):
    from lsms_library import country, local_tools
    from lsms_library.paths import countries_root, data_root

    assert countries_root() == config and data_root() == data
    assert local_tools._DVC_CACHE_DIR == data / 'dvc-cache'
    model = ll.Country('Ethiopia', preload_panel_ids=False)
    assert model.file_path == config / 'Ethiopia' and model.waves == ALL
    assert [wave for wave in model.waves if TABLE in model[wave].data_scheme] == list(ROLES)
    assert not model._resolve_materialize_stages(TABLE, list(ROLES))
    assert model._owned_wave_contract(TABLE) is None
    keys = {}
    for ordinal, wave in enumerate(ROLES, start=1):
        owner = model[wave]
        assert owner.wave_folder == wave and TABLE not in owner.resources
        keys[wave] = [owner._input_hash(TABLE), model._table_cache_hash(TABLE, [wave])]
        assert all(keys[wave])
        leaf = data / 'Ethiopia' / wave / '_' / f'{TABLE}.parquet'
        assert leaf.is_file() == (mode == 'warm')
        if mode == 'cold':
            # Observe then delegate to the actual relative GNU Make producer.
            # Keys above and the entire fresh warm process are unpatched.
            with patch.object(country, '_build_wave_script_target',
                              wraps=country._build_wave_script_target) as make:
                frame = owner.food_coping()
            make.assert_called_once_with(model.file_path / '_',
                                         Path(wave) / '_' / f'{TABLE}.parquet', force=False)
        else:
            frame = owner.food_coping()
        assert frame.index.names == ['t', 'i', 'Strategy'] and frame.index.is_unique
        assert list(frame.columns) == ['Days'] and str(frame.Days.dtype) == 'Int64'
        assert list(zip(frame.index, frame.Days)) == want(wave, ordinal)
        assert leaf.is_file() and local_tools.read_parquet_cache_hash(leaf) is None
        snapshot = data / f'{wave}-answer.pickle'
        if mode == 'cold':
            frame.to_pickle(snapshot)
        else:
            cold = pd.read_pickle(snapshot)
            pd.testing.assert_frame_equal(frame, cold, check_exact=True)
            assert frame.attrs == cold.attrs
    evidence = data / 'keys.json'
    if mode == 'cold':
        evidence.write_text(json.dumps(keys))
    else:
        assert json.loads(evidence.read_text()) == keys
    assert not (data / 'Ethiopia' / 'var' / f'{TABLE}.parquet').exists()


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock GNU Make Wave recipe')
def test_ordinary_ess_section7_roles_cold_and_fresh_warm(tmp_path):
    config, data = tmp_path / 'countries', tmp_path / 'managed'
    blobs = fixture(config, data)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config), 'LSMS_DATA_DIR': str(data),
           'LSMS_ISSUES_LOG': str(data / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PYTHONPATH': str(ROOT)}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)

    def invoke(mode):
        subprocess.run([sys.executable, '-B', __file__, str(config), str(data), mode],
                       cwd=ROOT, env=env, check=True, timeout=90)
        assert not list(config.rglob('*.parquet'))

    invoke('cold')
    leaves = [data / 'Ethiopia' / wave / '_' / f'{TABLE}.parquet' for wave in ROLES]

    def signatures():
        return [(leaf.stat().st_ino, leaf.stat().st_mtime_ns, leaf.read_bytes()) for leaf in leaves]

    cold = signatures()
    for blob in blobs:
        blob.rename(tmp_path / ('withheld-' + blob.parent.name + blob.name))
        assert not blob.exists()
    invoke('warm')
    assert signatures() == cold


if __name__ == '__main__':
    child(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
