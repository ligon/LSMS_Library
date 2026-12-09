"""Configured-source binding on the ordinary ESS1–3 individual-labor leaves."""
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

import pandas as pd
import pytest
import yaml

import lsms_library as ll


ROOT = Path(ll.__file__).resolve().parents[1]
STOCK = ROOT / 'lsms_library/countries/Ethiopia'
TABLE = 'people_last7days'
ROLES = {
    '2011-12': ('sect4_hh_w1.dta', 'household_id', 'individual_id'),
    '2013-14': ('sect4_hh_w2.dta', 'household_id2', 'individual_id2'),
    '2015-16': ('sect4_hh_w3.dta', 'household_id2', 'individual_id2'),
}
ALL = [*ROLES, '2018-19', '2021-22']
COLUMNS = ['farm_work', 'SOB_work', 'wage_work', 'farm_hrs', 'SB_hrs', 'wage_hrs',
           'industry', 'working_age']


@pytest.mark.parametrize('wave', ROLES)
def test_early_people_leaf_reads_configured_source(wave):
    path = STOCK / wave / '_/people_last7days.py'
    code = path.read_text()
    tree = ast.parse(code)
    assert not any(isinstance(node, ast.ImportFrom) and node.module == 'ethiopia'
                   for node in ast.walk(tree)), 'leaf imports its configured helper by bare name'
    assert any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == '_exec_declared_source_module' for node in ast.walk(tree))
    member, hhid, pid = ROLES[wave]
    assert f"get_dataframe('../Data/{member}', convert_categoricals=False)" in code
    assert f"hhid='{hhid}', pid='{pid}'" in code
    assert f"people_last7days_for_wave('{wave}', lab, colmap)" in code


def roles_and_blobs(config, data):
    owner = config / 'Ethiopia'
    for wave in ('', *ALL):
        shutil.copytree(STOCK / wave / '_', owner / wave / '_',
                        ignore=shutil.ignore_patterns('__pycache__', '*.parquet', '*.dta'))
        if wave:
            docs = owner / wave / 'Documentation'
            docs.mkdir()
            shutil.copyfile(STOCK / wave / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    (config / '.dvc').mkdir()
    (config / '.dvc/config').write_text('[core]\n    no_scm = true\n    analytics = false\n')
    blobs = []
    for ordinal, (wave, (member, hhid, pid)) in enumerate(ROLES.items(), start=1):
        role = owner / wave / 'Data' / member
        role.parent.mkdir()
        assert (STOCK / wave / 'Data' / (member + '.dvc')).is_file()
        other_hh = 'household_id2' if hhid == 'household_id' else 'household_id'
        other_pid = 'individual_id2' if pid == 'individual_id' else 'individual_id'
        rows = {hhid: ['Invented-HHA', 'Invented-HHA', 'Invented-HHB', 'Invented-HHA'],
                pid: ['P1', 'P2', 'P3', 'P1'],
                other_hh: ['Wrong-Household'] * 4, other_pid: ['D1', 'D2', 'D3', 'D4'],
                'hh_s4q04': [ordinal + 1, 0, None, 77],
                'hh_s4q05': [0, ordinal + 4, -1, 66],
                'hh_s4q07': [None, 0, ordinal + 7, 55],
                'hh_s4q11_b': [1, 2, 4, 6], 'hh_s4q09': [1, 2, None, 1],
                'hh_s4q01': [' X ', 'N', 'X', 'N']}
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


def check_answer(frame, wave, ordinal):
    assert frame.index.names == ['t', 'i', 'pid'] and frame.index.is_unique
    assert list(frame.index) == [(wave, 'Invented-HHA', 'P1'), (wave, 'Invented-HHA', 'P2'),
                                 (wave, 'Invented-HHB', 'P3')]
    assert list(frame.columns) == COLUMNS
    assert list(map(str, frame.dtypes)) == ['boolean'] * 3 + ['Float64'] * 3 + ['string', 'boolean']
    observed = [tuple(None if pd.isna(val) else val for val in row)
                for row in frame.itertuples(index=False, name=None)]
    # Preserve current nullable-mask behavior: a missing hour stays missing,
    # while the corresponding activity flag is False on these stock rows.
    assert observed == [(True, False, False, ordinal + 1, 0., None, 'Agriculture', True),
                        (False, True, False, 0., ordinal + 4, 0., None, False),
                        (False, None, True, None, -1., ordinal + 7, None, True)]


def child(config, data, phase):
    from lsms_library import local_tools
    from lsms_library.paths import countries_root, data_root

    assert countries_root() == config and data_root() == data
    assert local_tools._DVC_CACHE_DIR == data / 'dvc-cache'
    model = ll.Country('Ethiopia', preload_panel_ids=False)
    assert model.file_path == config / 'Ethiopia' and model.waves == ALL
    assert all(TABLE in model[wave].data_scheme for wave in ALL)
    assert not model._resolve_materialize_stages(TABLE, list(ROLES))
    assert model._owned_wave_contract(TABLE) is None
    assert shutil.which('make') and (model.file_path / '_/Makefile').is_file()
    keys = {}
    for ordinal, wave in enumerate(ROLES, start=1):
        owner = model[wave]
        assert owner.wave_folder == wave and TABLE not in owner.resources
        keys[wave] = [owner._input_hash(TABLE), model._table_cache_hash(TABLE, [wave])]
        assert all(keys[wave])
        leaf = data / 'Ethiopia' / wave / '_' / f'{TABLE}.parquet'
        assert leaf.is_file() == (phase == 'warm')
        frame = owner.people_last7days()
        check_answer(frame, wave, ordinal)
        assert leaf.is_file() and local_tools.read_parquet_cache_hash(leaf) is None
        snapshot = data / f'{wave}-answer.pickle'
        if phase == 'cold':
            frame.to_pickle(snapshot)
        else:
            cold = pd.read_pickle(snapshot)
            pd.testing.assert_frame_equal(frame, cold, check_exact=True)
            assert frame.attrs == cold.attrs
    evidence = data / 'keys.json'
    if phase == 'cold':
        evidence.write_text(json.dumps(keys))
    else:
        assert json.loads(evidence.read_text()) == keys
    assert not (data / 'Ethiopia' / 'var' / f'{TABLE}.parquet').exists()
    assert not any((data / 'Ethiopia' / wave / '_' / f'{TABLE}.parquet').exists()
                   for wave in ALL[3:])


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock GNU Make Wave recipe')
def test_ordinary_ess1_3_people_roles_cold_and_fresh_warm(tmp_path):
    config, data = tmp_path / 'countries', tmp_path / 'managed'
    blobs = roles_and_blobs(config, data)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config), 'LSMS_DATA_DIR': str(data),
           'LSMS_ISSUES_LOG': str(data / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PYTHONPATH': str(ROOT)}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)

    def invoke(phase):
        subprocess.run([sys.executable, '-B', __file__, str(config), str(data), phase],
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
