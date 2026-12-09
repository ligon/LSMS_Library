"""The four ordinary Niger livestock leaves use their configured helper."""
import ast
from datetime import datetime
import hashlib
from io import BytesIO
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
from unittest.mock import patch

import pandas as pd
import pytest


ROOT = Path(__file__).resolve().parents[1]
STOCK = ROOT / 'lsms_library/countries/Niger'
TABLE = 'livestock'
ROLES = {
    '2011-12': 'NER_2011_ECVMA_v01_M_Stata8/ecvmaas4a_p2.dta',
    '2014-15': 'NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS4AP2.dta',
    '2018-19': 's17_me_ner2018.dta',
    '2021-22': 's17_me_ner2021.dta',
}
COLUMNS = ['HeadCount', 'HeadAcquired', 'HeadSold']


@pytest.mark.parametrize('wave', ROLES)
def test_livestock_leaf_uses_lexical_configured_helper(wave):
    path = STOCK / wave / '_/livestock.py'
    text = path.read_text()
    tree = ast.parse(text)
    assert not any(isinstance(node, ast.ImportFrom) and node.module == 'niger'
                   for node in ast.walk(tree)), 'leaf still imports Niger helper by name'
    assert "Path(__file__).absolute().parents[2] / '_' / 'niger.py'" in text
    assert any(isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
               and node.func.id == 'get_formatting_functions' for node in ast.walk(tree))
    assert f"'../Data/{ROLES[wave]}'" in text


def own_role(wave):
    if wave in ('2011-12', '2014-15'):
        data = pd.DataFrame({
            'hid': [703] * 5 + [704], 'grappe': [7] * 6, 'menage': [3] * 6,
            'extension': [2] * 5 + [0],
            'as4aq04': [111, 112, 211, 231, 999, 111],
            'as4aq05': [1, 1, 2, 1, 1, 1],
            'as4aq11': [2., 4., 99., 0., 99., 7.],
            'as4aq43': [0., None, 99., None, 99., 3.],
            'as4aq51': [1., 0., 99., None, 99., 2.],
        })
        if wave == '2011-12':
            return data.drop(columns=['grappe', 'menage', 'extension'])
        return data.drop(columns='hid').rename(columns=str.upper)
    species = 's17q02' if wave == '2018-19' else 's17q01'
    decoy = 's17q01' if wave == '2018-19' else 's17q02'
    return pd.DataFrame({
        'grappe': [7] * 5, 'menage': [3, 3, 3, 3, 4],
        species: [1, 3, 2, 999, 1], decoy: [9] * 5,
        's17q03': [1, 1, 2, 1, 1], 's17q06': [6., 0., 99., 99., 7.],
        's17q08': [0., None, 99., 99., 3.], 's17q10': [1., None, 99., 99., 2.],
    })


def expected(wave):
    first, second = {
        '2011-12': ('703', '704'), '2014-15': ('70032', '70030'),
        '2018-19': ('E_7003', 'E_7004'), '2021-22': ('E_7003', 'E_7004'),
    }[wave]
    return sorted([((wave, first, 'Cattle'), (6., 0., 1.)),
                   ((wave, first, 'Goats'), (0., None, None)),
                   ((wave, second, 'Cattle'), (7., 3., 2.))])


def setup(root, data):
    config = root / 'Niger'
    for wave in ('', *ROLES):
        dest = config / wave / '_'
        dest.mkdir(parents=True)
        for source in (STOCK / wave / '_').iterdir():
            if source.is_file() and (source.suffix in ('.py', '.org', '.yml') or source.name == 'Makefile'):
                shutil.copyfile(source, dest / source.name)
        if wave:
            docs = config / wave / 'Documentation'
            docs.mkdir()
            shutil.copyfile(STOCK / wave / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (config / '_' / (name + '.json')).write_text('{}')
    (root / '.dvc').mkdir()
    (root / '.dvc/config').write_text('[core]\n    no_scm = true\n    analytics = false\n')

    blobs = []
    for wave, member in ROLES.items():
        relative = Path(wave) / 'Data' / member
        assert (STOCK / relative).with_suffix('.dta.dvc').is_file()
        buffer = BytesIO()
        own_role(wave).to_stata(buffer, version=118, write_index=False,
                                time_stamp=datetime(2000, 1, 1))
        raw = buffer.getvalue()
        digest = hashlib.md5(raw, usedforsecurity=False).hexdigest()
        sidecar = (config / relative).with_suffix('.dta.dvc')
        sidecar.parent.mkdir(parents=True)
        sidecar.write_text(f'outs:\n- md5: {digest}\n  size: {len(raw)}\n  path: {relative.name}\n')
        assert not (config / relative).exists()
        blob = data / 'dvc-cache' / digest[:2] / digest[2:]
        blob.parent.mkdir(parents=True, exist_ok=True)
        blob.write_bytes(raw)
        blobs.append(blob)
    return blobs


def child(config, data, mode):
    import lsms_library as ll
    from lsms_library import country, local_tools
    from lsms_library.paths import countries_root, data_root

    assert Path(ll.__file__).resolve() == ROOT / 'lsms_library/__init__.py'
    assert countries_root() == config and data_root() == data
    assert local_tools._DVC_CACHE_DIR == data / 'dvc-cache'
    model = ll.Country('Niger', preload_panel_ids=False)
    assert model.file_path == config / 'Niger' and model.waves == list(ROLES)
    assert not model._resolve_materialize_stages(TABLE, list(ROLES))
    assert model._owned_wave_contract(TABLE) is None
    keys = {}
    for wave in ROLES:
        owner = model[wave]
        assert owner.wave_folder == wave and TABLE in owner.data_scheme and TABLE not in owner.resources
        keys[wave] = [owner._input_hash(TABLE), model._table_cache_hash(TABLE, [wave])]
        assert all(keys[wave])
        leaf = data / 'Niger' / wave / '_' / f'{TABLE}.parquet'
        assert leaf.is_file() == (mode == 'warm')
        if mode == 'cold':
            # Observe and delegate to the actual configured relative GNU Make rule.
            with patch.object(country, '_build_wave_script_target',
                              wraps=country._build_wave_script_target) as make:
                frame = owner.livestock()
            make.assert_called_once_with(model.file_path / '_',
                                         Path(wave) / '_' / f'{TABLE}.parquet', force=False)
        else:
            frame = owner.livestock()
        rows = expected(wave)
        assert frame.index.names == ['t', 'i', 'animal'] and frame.index.is_unique
        assert frame.index.tolist() == [index for index, _ in rows]
        assert list(frame) == COLUMNS
        for name, values in zip(COLUMNS, zip(*(values for _, values in rows))):
            pd.testing.assert_extension_array_equal(frame[name].array, pd.array(values, dtype='Float64'))
        assert leaf.is_file() and local_tools.read_parquet_cache_hash(leaf) is None
        snap = data / f'{wave}-answer.pkl'
        if mode == 'cold':
            frame.to_pickle(snap)
        else:
            cold = pd.read_pickle(snap)
            pd.testing.assert_frame_equal(frame, cold, check_exact=True)
            assert frame.attrs == cold.attrs
    evidence = data / 'keys.json'
    if mode == 'cold':
        evidence.write_text(json.dumps(keys))
    else:
        assert json.loads(evidence.read_text()) == keys
    assert not (data / 'Niger' / 'var' / f'{TABLE}.parquet').exists()


@pytest.mark.skipif(sys.platform != 'linux' or not shutil.which('make'),
                    reason='exercise the stock relative GNU Make recipes')
def test_four_ordinary_livestock_roles_cold_and_fresh_warm(tmp_path):
    config, data = tmp_path / 'countries', tmp_path / 'managed'
    blobs = setup(config, data)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config), 'LSMS_DATA_DIR': str(data),
           'LSMS_ISSUES_LOG': str(data / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PYTHONPATH': str(ROOT)}
    for key in ('LSMS_DATA_ROOT', 'LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)

    def run(mode):
        subprocess.run([sys.executable, '-B', __file__, str(config), str(data), mode],
                       cwd=ROOT, env=env, check=True, timeout=110)
        assert not list(config.rglob('*.parquet'))

    run('cold')
    leaves = [data / 'Niger' / wave / '_' / f'{TABLE}.parquet' for wave in ROLES]

    def signatures():
        return [(leaf.stat().st_ino, leaf.stat().st_mtime_ns, leaf.read_bytes()) for leaf in leaves]

    before = signatures()
    for blob in set(blobs):
        blob.rename(tmp_path / ('withheld-' + blob.parent.name + blob.name))
        assert not blob.exists()
    run('warm')
    assert signatures() == before


if __name__ == '__main__':
    child(Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3])
