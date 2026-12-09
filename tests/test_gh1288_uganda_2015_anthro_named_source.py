"""One ordinary generated Uganda anthropometry Wave and its exact source binding."""
import ast
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
STOCK = ROOT / 'lsms_library/countries/Uganda'
WAVE = '2015-16'
NAME = 'anthropometry'
HOUSEHOLD = 'H99003-05-01'
DRIVER = STOCK / WAVE / '_/anthropometry.py'
SOURCE = 'gsec6_1.dta'


def test_only_the_declared_country_module_supplies_formatter_and_maps():
    body = ast.parse(DRIVER.read_text()).body
    assert not any(isinstance(stmt, ast.ImportFrom) and stmt.module == 'uganda'
                   for stmt in body), 'bare Uganda import cannot establish the declared helper'
    assignments = {stmt.targets[0].id: (i, stmt.value)
                   for i, stmt in enumerate(body) if isinstance(stmt, ast.Assign)
                   and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name)}
    spec, position = assignments['_spec'][1], assignments['_spec'][0]
    assert ast.unparse(spec.func) == 'importlib.util.spec_from_file_location'
    assert ast.unparse(spec.args[1]) == "Path(__file__).absolute().parents[2] / '_' / 'uganda.py'"
    assert ast.unparse(assignments['_uganda'][1]) == 'importlib.util.module_from_spec(_spec)'
    execute = next(i for i, stmt in enumerate(body)
                   if isinstance(stmt, ast.Expr)
                   and ast.unparse(stmt) == '_exec_declared_source_module(_spec, _uganda)')
    assert position < assignments['_uganda'][0] < execute
    for name in ('anthropometry_for_wave', 'ANTHRO_COLMAPS', 'ANTHRO_FILES'):
        index, source = assignments[name]
        assert execute < index and ast.unparse(source) == f'_uganda.{name}'
    guard = next(i for i, stmt in enumerate(body) if isinstance(stmt, ast.If)
                 and ast.unparse(stmt.test) == 'ANTHRO_FILES[t] != _DECLARED_ANTHRO_SOURCE')
    assert isinstance(body[guard].body[0], ast.Raise)
    assert execute < guard < assignments['df'][0]
    assert ast.unparse(assignments['df'][1]) == 'get_dataframe(ANTHRO_FILES[t])'


def fixture(tmp_path):
    config = tmp_path / 'countries'
    data = tmp_path / 'managed'
    for src in sorted(STOCK.glob('*/_')) + [STOCK / '_']:
        dest = config / 'Uganda' / src.relative_to(STOCK)
        dest.mkdir(parents=True)
        for path in src.iterdir():
            if path.is_file() and (path.suffix in {'.py', '.yml', '.org'} or path.name == 'Makefile'):
                shutil.copyfile(path, dest / path.name)

    # Stock Make prerequisites are generated too; no panel IDs are read.
    for name in ('panel_ids', 'updated_ids'):
        (config / 'Uganda' / '_' / f'{name}.json').write_text('{}')
    dvc = config / '.dvc'
    dvc.mkdir()
    (dvc / 'config').write_text('[core]\n    no_scm = true\n')
    sidecar = config / 'Uganda' / WAVE / 'Data' / f'{SOURCE}.dvc'
    sidecar.parent.mkdir()
    invented = tmp_path / SOURCE
    pd.DataFrame({
        'hhid': [HOUSEHOLD] * 3,
        'pid': [1, 2, 3],
        'h6q27a': [11.5, 14.0, 0.0],
        'h6q28a': [83.5, 0.0, 0.0],
        'h6q28b': [84.0, 90.0, 0.0],
        'h6q4': [15, 24, 30],
    }).to_stata(invented, write_index=False, version=118)
    raw = invented.read_bytes()
    digest = hashlib.md5(raw, usedforsecurity=False).hexdigest()
    sidecar.write_text(f'outs:\n- md5: {digest}\n  path: {SOURCE}\n')
    blob = data / 'dvc-cache' / digest[:2] / digest[2:]
    blob.parent.mkdir(parents=True)
    blob.write_bytes(raw)
    assert not list(config.rglob('*.dta'))
    return config, data


def launch(config, data, mode):
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config), 'LSMS_DATA_DIR': str(data),
           'LSMS_BUILD_BACKEND': 'dvc', 'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1',
           'LSMS_BUILD_WORKERS': '1', 'LSMS_MAKE_JOBS': '1', 'PYTHONPATH': str(ROOT),
           'PYTHONDONTWRITEBYTECODE': '1'}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS', 'MAKEOVERRIDES'):
        env.pop(key, None)
    subprocess.run([sys.executable, '-B', __file__, mode], cwd=ROOT, env=env,
                   check=True, timeout=45)
    return json.loads((data / f'{mode}.json').read_text())


def child(mode):
    from lsms_library import Country, country, local_tools, __file__ as package_file
    from lsms_library.paths import countries_root, data_root

    assert Path(package_file).resolve() == ROOT / 'lsms_library/__init__.py'
    cfg, data = countries_root(), data_root()
    assert local_tools._COUNTRIES_DIR == cfg and local_tools._DVC_CACHE_DIR == data / 'dvc-cache'
    assert len(list((data / 'dvc-cache').glob('*/*'))) == 1
    model = Country('Uganda', preload_panel_ids=False)
    assert model.file_path == cfg / 'Uganda'
    wave = model[WAVE]
    assert NAME in wave.data_scheme and NAME not in wave.resources
    key = wave._input_hash(NAME)
    assert key
    out = data / f'Uganda/{WAVE}/_/{NAME}.parquet'
    assert out.exists() == (mode == 'warm')

    make = country._run_wave_script_command
    calls = []

    def observe(command, cwd, env, **kwargs):
        assert Path(command[0]).name == 'make' and cwd == cfg / 'Uganda/_'
        assert command[-1] == f'../{WAVE}/_/{NAME}.parquet'
        calls.append(command[-1])
        return make(command, cwd, env, **kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(country, '_run_wave_script_command', observe)
        result = wave.anthropometry().sort_index()
    assert result.index.names == ['t', 'i', 'pid'] and result.index.is_unique
    assert list(result.index) == [(WAVE, HOUSEHOLD, '1'), (WAVE, HOUSEHOLD, '2')]
    assert list(result.columns) == ['Weight', 'Height', 'MUAC', 'Age_months']
    assert all(dtype == pd.Float64Dtype() for dtype in result.dtypes)
    assert result.Weight.tolist() == [11.5, 14.]
    assert result.Height.tolist() == [83.5, 90.]
    assert result.MUAC.isna().all()
    assert result.Age_months.tolist() == [15., 24.]
    assert out.is_file() and not list(cfg.rglob('*.parquet'))
    assert not (data / f'Uganda/var/{NAME}.parquet').exists()
    stamp = out.stat()
    receipt = {'mode': mode, 'wave_key': key, 'rows': len(result), 'recipes': calls,
               'identity': [stamp.st_ino, stamp.st_mtime_ns, hashlib.sha256(out.read_bytes()).hexdigest()]}
    print(json.dumps(receipt, sort_keys=True))
    (data / f'{mode}.json').write_text(json.dumps(receipt, sort_keys=True))


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock standalone Wave GNU Make recipe')
def test_real_generated_ordinary_wave_and_fresh_warm(tmp_path):
    cfg, data = fixture(tmp_path)
    cold, warm = [launch(cfg, data, mode) for mode in ('cold', 'warm')]
    assert cold['recipes'] == [f'../{WAVE}/_/{NAME}.parquet']
    assert not warm['recipes']
    assert warm['wave_key'] == cold['wave_key']
    assert warm['identity'] == cold['identity']


if __name__ == '__main__':
    child(sys.argv[1])
