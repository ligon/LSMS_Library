"""Keep actual Uganda compiler source-execution coverage inexpensive."""
import ast
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import local_tools

PACKAGE = Path(ll.__file__).resolve().parents[1]
STOCK = PACKAGE / 'lsms_library' / 'countries' / 'Uganda'
WAVE, CONTROL = '2009-10', '2010-11'
VISITS = ('2005-06', WAVE, CONTROL, '2011-12', '2013-14', '2015-16', '2018-19', '2019-20')


@pytest.mark.parametrize('table', ['assets', 'livestock'])
def test_compiler_uses_its_exact_declared_country_module(tmp_path, table):
    config, data = tmp_path / 'config', tmp_path / 'data'
    root, own = config / 'Uganda', config / 'Uganda' / '_'
    own.mkdir(parents=True)
    for name in ('data_scheme.yml', 'uganda.py', f'{table}.py'):
        shutil.copyfile(STOCK / '_' / name, own / name)
    maps = {v: {} for v in VISITS}
    maps[WAVE] = {'invented-09': 'invented-A'}
    maps[CONTROL] = {'invented-10': 'invented-C'}
    (own / 'updated_ids.json').write_text(json.dumps(maps))
    (own / 'panel_ids.json').write_text('{}')
    expected_visits = VISITS if table == 'assets' else VISITS[1:]
    for i, visit in enumerate(VISITS):
        leaf = root / visit / '_'
        leaf.mkdir(parents=True)
        shutil.copyfile(STOCK / visit / '_' / 'data_info.yml', leaf / 'data_info.yml')
        if visit not in expected_visits:
            continue
        shutil.copyfile(STOCK / visit / '_' / f'{table}.py', leaf / f'{table}.py')
        raw_id = {WAVE: 'invented-09', CONTROL: 'invented-10'}.get(visit, f'invented-untouched-{i}')
        item_name, item = ('j', 'Radio') if table == 'assets' else ('animal', 'Cattle')
        fields = {'Value': [i + 1.]} if table == 'assets' else {'HeadCount': [i + 1.], 'ValuePerAnimal': [30. + i]}
        # The asset leaf does not carry t; its compiler adds that level.
        # The livestock leaf already emits a labelled (t, i, animal) index.
        labels = (raw_id, item) if table == 'assets' else (visit, raw_id, item)
        axes = ['i', item_name] if table == 'assets' else ['t', 'i', item_name]
        frame = pd.DataFrame(fields, index=pd.MultiIndex.from_tuples([labels], names=axes))
        leaf_output = data/'Uganda'/visit/'_'/f'{table}.parquet'
        leaf_output.parent.mkdir(parents=True)
        local_tools.to_parquet(frame, leaf_output, absolute_path=True)

    # Test the declaration without creating an old bytecode file or another
    # named module. The actual compiler must select its country source in
    # addition to producing the expected generated rows.
    compiler = own / f'{table}.py'
    parsed = ast.parse(compiler.read_text())
    loads = [n.value for n in parsed.body if isinstance(n, ast.Assign)
             and any(isinstance(t, ast.Name) and t.id == 'id_walk' for t in n.targets)]
    expected = ast.parse("get_formatting_functions(country.file_path / '_' / 'uganda.py', 'uganda')['id_walk']", mode='eval').body
    assert [ast.dump(n) for n in loads] == [ast.dump(expected)]
    env = dict(os.environ, LSMS_COUNTRIES_ROOT=str(config), LSMS_DATA_DIR=str(data),
               LSMS_SKIP_AUTH='1', PYTHONDONTWRITEBYTECODE='1',
               PYTHONPATH=os.pathsep.join(dict.fromkeys([str(PACKAGE), *os.environ.get('PYTHONPATH', '').split(os.pathsep)])))
    env.pop('PYTHONPYCACHEPREFIX', None)
    out = data/'Uganda'/'var'/f'{table}.parquet'
    out.parent.mkdir(parents=True)

    def compile_here():
        invoked = subprocess.run([sys.executable, '-B', f'{table}.py'], cwd=own, env=env,
                                 text=True, capture_output=True)
        assert invoked.returncode == 0, invoked.stderr[-5000:]
        frame = pd.read_parquet(out)
        assert tuple(frame.index.get_level_values('t')) == expected_visits
        assert frame.index.is_unique and frame.attrs.get('id_converted') is True
        return frame

    compiled = compile_here()
    households = dict(zip(compiled.index.get_level_values('t'), compiled.index.get_level_values('i')))
    assert households[WAVE] == 'invented-A' and households[CONTROL] == 'invented-C'
    assert all(households[visit].startswith('invented-untouched-')
               for visit in expected_visits if visit not in {WAVE, CONTROL})
