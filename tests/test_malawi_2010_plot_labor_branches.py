"""Own IHS3 D45/D49 labor branches through the ordinary stock producer."""
import hashlib
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]
STOCK = ROOT / 'lsms_library/countries/Malawi'
WAVE = '2010-11'
RAW = 'Data/Full_Sample/Agriculture/ag_mod_d.dta'
CASE = '81001'


def _stock_project(config, data):
    malawi = config / 'Malawi'
    for visit in ('', '2004-05', WAVE, '2013-14', '2016-17', '2019-20', '2024-25'):
        target = malawi / visit / '_'
        target.mkdir(parents=True)
        for item in (STOCK / visit / '_').iterdir():
            if item.is_file() and (item.suffix in ('.py', '.org', '.yml') or item.name == 'Makefile'):
                shutil.copyfile(item, target / item.name)
        if visit:
            docs = malawi / visit / 'Documentation'
            docs.mkdir()
            shutil.copyfile(STOCK / visit / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (malawi / '_' / (name + '.json')).write_text('{}')
    (config / '.dvc').mkdir()
    (config / '.dvc/config').write_text('[core]\n    no_scm = true\n    analytics = false\n')

    # Omitted operands are genuinely missing, not synthetic zeroes. Plot rows
    # 5–7 intentionally share the same canonical unknown_plot carrier.
    rows = [
        dict(ag_d00=1, ag_d45=1, ag_d49=1, ag_d46a=3, ag_d46b=0, ag_d46c=2,
             ag_d46d=8, ag_d46e=1, ag_d50a=7, ag_d50b=2, ag_d50c=1, ag_d42b=2, ag_d42c=4),
        dict(ag_d00=2, ag_d45=2, ag_d49=2, ag_d47a=1, ag_d48c=4, ag_d47b=10,
             ag_d48d=20, ag_d52a=4, ag_d54b=3, ag_d46a=80, ag_d50a=80),
        dict(ag_d00=3, ag_d49=6, ag_d47c=2, ag_d54c=3, ag_d46a=80, ag_d50a=80),
        dict(ag_d00=4, ag_d45=1, ag_d49=1, ag_d47a=2, ag_d54a=6, ag_d46a=80, ag_d50a=80),
        dict(ag_d00=5, ag_d45=1, ag_d49=2, ag_d48b=0, ag_d46a=80),
        dict(ag_d45=1, ag_d49=1, ag_d46a=4, ag_d50a=3, ag_d42b=1, ag_d42c=3),
        dict(ag_d45=1, ag_d49=1, ag_d46b=0, ag_d47a=0, ag_d48a=0),
        dict(ag_d45=2, ag_d49=2, ag_d47a=6, ag_d47b=2, ag_d52a=9),
        dict(ag_d00=8, ag_d46a=80, ag_d46b=70, ag_d50a=80),
        dict(ag_d45=1, ag_d49=1, ag_d47a=0, ag_d54a=0),
        dict(ag_d00=2, ag_d45=2, ag_d49=2, ag_d47a=3, ag_d47b=30, ag_d52a=1),
    ]
    member = malawi / WAVE / RAW
    member.parent.mkdir(parents=True)
    generated = data / 'invented.dta'
    generated.parent.mkdir(parents=True)
    pd.DataFrame(rows).assign(case_id=int(CASE)).to_stata(generated, version=118, write_index=False)
    blob = generated.read_bytes()
    digest = hashlib.md5(blob, usedforsecurity=False).hexdigest()
    member.with_suffix('.dta.dvc').write_text(yaml.safe_dump({'outs': [
        {'hash': 'md5', 'md5': digest, 'path': member.name, 'size': len(blob)}]}))
    addressed = data / 'dvc-cache' / digest[:2] / digest[2:]
    addressed.parent.mkdir(parents=True)
    generated.rename(addressed)
    return addressed


def _public_stock(data):
    from lsms_library import Country, local_tools as lt, __file__ as package_file
    from lsms_library.paths import countries_root, data_root

    assert Path(package_file).resolve() == ROOT / 'lsms_library/__init__.py'
    assert data_root() == data
    assert lt._DVC_CACHE_DIR == data / 'dvc-cache'
    model = Country('Malawi', preload_panel_ids=False)
    wave = model[WAVE]
    assert 'plot_labor' in wave.data_scheme and 'plot_labor' not in wave.resources
    assert not model._resolve_materialize_stages('plot_labor', [WAVE])
    _, pins = model._owned_wave_contract('plot_labor')
    assert pins[WAVE] == hashlib.sha256((wave.file_path / '_/plot_labor.py').read_bytes()).hexdigest()
    sample = pd.DataFrame({'v': ['invented-v'], 'weight': [1.], 'panel_weight': [1.],
        'strata': ['invented-strata'], 'Rural': ['Rural'], 'Region': ['invented-region'],
        'District': ['invented-district']},
        index=pd.MultiIndex.from_tuples([(CASE, WAVE)], names=['i', 't']))
    sample.attrs['id_converted'] = True
    dest = data / 'Malawi/var/sample.parquet'
    dest.parent.mkdir(parents=True)
    key = model._table_cache_hash('sample', model.waves)
    lt.to_parquet(sample, dest, absolute_path=True, cache_hash=key, cache_waves=model.waves)
    assert model.sample(waves=[WAVE])['v'].tolist() == ['invented-v']

    before = data / 'Malawi/var/plot_labor.parquet'
    physical = data / f'Malawi/{WAVE}/_/plot_labor.parquet'
    assert not before.exists() and not physical.exists()
    result = model.plot_labor(waves=[WAVE])
    assert physical.exists() and before.exists()
    assert lt.read_parquet_cache_waves(before) == [WAVE]
    assert lt.read_parquet_cache_hash(before) == model._table_cache_hash('plot_labor', [WAVE])
    assert not list(countries_root().rglob('*.parquet'))
    assert result.index.is_unique and {'i', 't', 'plot_id', 'source', 'labor_obs', 'v'} == set(result.index.names)
    assert set(result.index.get_level_values('v')) == {'invented-v'}
    assert set(result.index.get_level_values('i')) == {CASE}
    assert result.PersonDays.dtype == result.Wage.dtype == pd.Float64Dtype()

    indexed = result.reset_index().set_index(['plot_id', 'source', 'labor_obs'])
    ref = next(i for i in indexed.index.get_level_values('labor_obs') if i.endswith(':7'))[:-1]
    assert 'Full_Sample/Agriculture/ag_mod_d.dta@dvc:' in ref
    legacy = 'unresolved_observation'
    controls = {
        ('1', 'family', legacy): (8., None),
        ('2', 'hired', legacy): (8., 15.),
        ('2', 'other', legacy): (8., None),
        ('3', 'hired', legacy): (2., None),
        ('3', 'other', legacy): (3., None),
        ('4', 'hired', legacy): (2., None),
        ('4', 'other', legacy): (6., None),
        ('5', 'hired', legacy): (0., 0.),
        ('unknown_plot', 'family', ref + '5'): (3., None),
        ('unknown_plot', 'hired', ref + '7'): (6., 2.),
        ('unknown_plot', 'other', ref + '7'): (9., None),
    }
    admitted = {
        ('1', 'hired', legacy): (6., 4.),
        ('1', 'other', legacy): (10., None),
        ('unknown_plot', 'hired', ref + '5'): (4., None),
        ('unknown_plot', 'hired', ref + '6'): (None, 0.),
        ('unknown_plot', 'other', ref + '5'): (3., None),
    }

    def exact(k, expected):
        for val, e in zip(indexed.loc[k, ['PersonDays', 'Wage']], expected, strict=True):
            assert pd.isna(val) if e is None else val == e

    for k, row in controls.items():
        exact(k, row)
    assert set(admitted) <= set(indexed.index), 'eligible IHS3 affirmative combined labor keys omitted'
    for k, row in admitted.items():
        exact(k, row)
    assert set(indexed.index) == controls.keys() | admitted.keys()
    result.to_pickle(data / 'expected.pkl')


def _warm_stock(data):
    from lsms_library import Country, __file__ as package_file
    assert Path(package_file).resolve() == ROOT / 'lsms_library/__init__.py'
    incumbent = data / 'Malawi/var/plot_labor.parquet'
    identity = incumbent.stat().st_ino, incumbent.read_bytes()
    assert not list((data / 'dvc-cache').glob('*/*'))
    actual = Country('Malawi', preload_panel_ids=False).plot_labor(waves=[WAVE])
    expected = pd.read_pickle(data / 'expected.pkl')
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    assert actual.attrs == expected.attrs
    assert (incumbent.stat().st_ino, incumbent.read_bytes()) == identity


@pytest.mark.skipif(sys.platform != 'linux' or shutil.which('make') is None,
                    reason='exercises the stock ordinary GNU Make leaf')
def test_ihs3_reported_plot_labor_branches_through_stock_make(tmp_path):
    config, data = tmp_path / 'countries', tmp_path / 'managed'
    blob = _stock_project(config, data)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config), 'LSMS_DATA_DIR': str(data),
           'LSMS_ISSUES_LOG': str(tmp_path / 'issues.log'), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'PYTHONPATH': str(ROOT)}
    for key in ('LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES', 'LSMS_DATA_ROOT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)

    def run(mode):
        subprocess.run([sys.executable, '-B', __file__, mode, str(data)],
                       check=True, env=env, cwd=ROOT, timeout=75)

    run('cold')
    blob.rename(tmp_path / 'withheld-invented.dta')
    run('warm')


if __name__ == '__main__':
    {'cold': _public_stock, 'warm': _warm_stock}[sys.argv[1]](Path(sys.argv[2]))
