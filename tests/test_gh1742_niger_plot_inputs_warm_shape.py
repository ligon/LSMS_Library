"""Real ordinary Niger plot-input scripts, only generated own-release roles."""
import hashlib
from io import BytesIO
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pandas as pd
import pytest

from tests.test_gh1696_niger_parcel_inputs import _household_sources, _parcel_source


ROOT = Path(__file__).resolve().parents[1]
STOCK = ROOT / 'lsms_library/countries/Niger'
OLD, MODERN = '2014-15', '2018-19'
VISITS = ['2011-12', OLD, MODERN, '2021-22']
COMMON = ['Quantity', 'Purchased', 'Quantity_purchased']
ACQUISITION = ['Unit_purchased', 'Value_purchased', 'Received_as_gift',
               'Quantity_received_as_gift', 'Unit_received_as_gift']
# GH #2395: 2014-15 emits the purchase unit and the amount paid, and no gift.
COLUMNS = {OLD: COMMON + ['Unit_purchased', 'Value_purchased', 'Applied'], MODERN: COMMON + ACQUISITION + ['Applied']}


def setup(root):
    config = root / 'countries'
    country = config / 'Niger'
    for wave in ('', *VISITS):
        out = country / wave / '_'
        out.mkdir(parents=True)
        for path in (STOCK / wave / '_').iterdir():
            if path.is_file() and (path.suffix in ('.py', '.org', '.yml') or path.name == 'Makefile'):
                shutil.copyfile(path, out / path.name)
        if wave:
            docs = country / wave / 'Documentation'
            docs.mkdir()
            shutil.copyfile(STOCK / wave / 'Documentation/SOURCE.org', docs / 'SOURCE.org')
    for name in ('panel_ids', 'updated_ids'):
        (country / '_' / (name + '.json')).write_text('{}')
    (config / '.dvc').mkdir()
    (config / '.dvc/config').write_text('[core]\n    no_scm = true\n    analytics = false\n')

    def stage(wave, member, frame, *, labels=None):
        relative = Path(wave) / 'Data' / member
        assert (STOCK / relative).with_suffix('.dta.dvc').is_file()
        stream = BytesIO()
        frame.to_stata(stream, version=118, write_index=False, value_labels=labels)
        body = stream.getvalue()
        md5 = hashlib.md5(body, usedforsecurity=False).hexdigest()
        sidecar = (country / relative).with_suffix('.dta.dvc')
        sidecar.parent.mkdir(parents=True, exist_ok=True)
        sidecar.write_text(f'outs:\n- md5: {md5}\n  size: {len(body)}\n  path: {relative.name}\n')
        for run in (wave, 'wider'):
            addressed = root / run / 'dvc-cache' / md5[:2] / md5[2:]
            addressed.parent.mkdir(parents=True, exist_ok=True)
            addressed.write_bytes(body)

    old = pd.DataFrame(dict(GRAPPE=[7], MENAGE=[3], EXTENSION=[2], AS02CQ02=[1],
        AS02CQ03=[1], AS02CQ04=[1], AS02CQ05A=[2.], AS02CQ05B=[1], AS02CQ07=[1], AS02CQ08A=[1.25],
        AS02CQ08B=[3], AS02CQ08C=[750.]))
    stage(OLD, 'NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS02CP1.dta', old,
          labels={'AS02CQ02': {1: 'engrais organique'}, 'AS02CQ04': {1: 'mil'}, 'AS02CQ05B': {1: 'kg'},
                  'AS02CQ08B': {3: 'Kilogramme'}})
    numeric, labelled = _household_sources(MODERN)
    labels = {col: dict(zip(numeric.loc[labelled[col].notna(), col], labelled[col].dropna()))
              for col in ('s16bq01', 's16bq03b', 's16bq05', 's16bq07b', 's16bq08', 's16bq09b')}
    stage(MODERN, 's16b_me_ner2018.dta', numeric, labels=labels)
    stage(MODERN, 's16a_me_ner2018.dta', _parcel_source(MODERN).apply(pd.to_numeric))
    return config


def child(mode, data):
    import lsms_library as ll
    from lsms_library import local_tools as lt, _wave_column_schema
    from lsms_library.paths import countries_root, data_root
    import pyarrow.parquet as pq

    assert Path(ll.__file__).resolve() == ROOT / 'lsms_library/__init__.py'
    assert data_root() == data and lt._DVC_CACHE_DIR == data / 'dvc-cache'
    assert countries_root() == data.parent / 'countries'
    model = ll.Country('Niger', preload_panel_ids=False)
    table = 'plot_inputs'
    target = data / 'Niger/var/plot_inputs.parquet'
    wave_paths = [data / 'Niger' / w / '_/plot_inputs.parquet' for w in COLUMNS]
    if mode != 'warm':
        sample = pd.DataFrame({'v': ['invented-old', 'invented-modern'],
                               'weight': [1., 1.], 'Rural': ['Rural', 'Rural'],
                               'strata': ['Invented', 'Invented']},
            index=pd.MultiIndex.from_tuples([('70032', OLD), ('E_17004', MODERN)], names=['i', 't']))
        sample.attrs['id_converted'] = True
        target.parent.mkdir(parents=True)
        lt.to_parquet(sample, target.with_name('sample.parquet'), absolute_path=True,
                      cache_hash=model._table_cache_hash('sample', VISITS), cache_waves=VISITS)
        waves = list(COLUMNS) if mode == 'wider' else [mode]
        assert all(table in model[w].data_scheme and table not in model[w].resources for w in waves)
        assert not model._resolve_materialize_stages(table, waves)
        assert not target.exists() and not any(p.exists() for p in wave_paths)
        produced = model.plot_inputs(waves=waves)
        assert set(produced.index.unique('t')) == set(waves)
        assert lt.read_parquet_cache_hash(target) == model._table_cache_hash(table, waves)
        assert lt.read_parquet_cache_waves(target) == waves
        for wave in waves:
            assert list(pd.read_parquet(data / 'Niger' / wave / '_/plot_inputs.parquet')) == COLUMNS[wave]
        if len(waves) == 1:
            assert list(produced) == COLUMNS[mode]
            produced.to_pickle(data / 'cold.pkl')
        return

    assert not list((data / 'dvc-cache').glob('*/*')) and not any(p.exists() for p in wave_paths)
    incumbent = target.stat().st_ino, target.read_bytes()
    observed = {}
    plot_id_dtypes = {}
    for wave, columns in COLUMNS.items():
        cold = pd.read_pickle(data.parent / wave / 'cold.pkl')
        warm = model.plot_inputs(waves=[wave])
        observed[wave] = list(warm)
        plot_id_dtypes[wave] = tuple(
            frame.index.get_level_values('plot_id').dtype for frame in (cold, warm))
        assert cold.index.names == warm.index.names and cold.index.tolist() == warm.index.tolist()
        assert cold.index.is_unique and warm.index.is_unique
        pd.testing.assert_frame_equal(cold.reset_index(drop=True),
                                      warm[columns].reset_index(drop=True), check_exact=True)
        assert warm.Applied.dtype == pd.BooleanDtype()
        if wave == OLD:
            assert warm.Applied.isna().all() and warm.Quantity_purchased.item() == 1.25
            assert warm.Value_purchased.item() == 750. and warm.Unit_purchased.item() == 'Kg'
        else:
            household = warm.xs('Farm-level', level='plot_id')
            parcel = warm[warm.index.get_level_values('plot_id') != 'Farm-level']
            assert household.Applied.isna().all()
            assert household.Quantity_purchased.dropna().tolist() == [3.]
            assert household.Value_purchased.dropna().tolist() == [1500.]
            assert household.Quantity_received_as_gift.dropna().tolist() == [4.]
            assert parcel[ACQUISITION].isna().all(axis=None)
            assert {True, False} <= set(parcel.Applied.dropna())
            assert {0., 2.} <= set(parcel.Quantity.dropna())
    assert (target.stat().st_ino, target.read_bytes()) == incumbent
    assert not list((data / 'dvc-cache').glob('*/*')) and not any(p.exists() for p in wave_paths)
    assert observed == COLUMNS, ('warm columns must match both cold emitters', observed)
    meta = pq.read_metadata(target).metadata
    assert _wave_column_schema.decode(meta[_wave_column_schema.KEY]) == COLUMNS
    expected_plot_id = {wave: (pd.StringDtype(), pd.StringDtype()) for wave in COLUMNS}
    assert plot_id_dtypes == expected_plot_id, ('cold and warm plot_id dtypes', plot_id_dtypes)


@pytest.mark.parametrize('wave', VISITS)
def test_niger_constructs_only_the_farm_level_plot_id_as_nullable_string(wave):
    from lsms_library.local_tools import get_formatting_functions

    tail = get_formatting_functions(STOCK / '_/niger.py', 'niger')['_finish_plot_inputs']
    source = pd.DataFrame({'i': ['invented-household'] * 2, 'input': ['Urea', 'Manure'],
                           'input_obs': ['slot:1', 'slot:2'], 'Quantity': [0., 2.], 'u': ['Kg', 'Kg']},
                          index=[9, 4])
    household = tail(source.copy(), wave)
    farm = household.index.get_level_values('plot_id')
    assert farm.tolist() == ['Farm-level', 'Farm-level']
    assert farm.dtype == pd.StringDtype()
    assert household.index.get_level_values('i').tolist() == ['invented-household'] * 2
    assert household.index.get_level_values('input_obs').tolist() == ['slot:1', 'slot:2']
    assert household.Quantity.tolist() == [0., 2.]
    assert tail(source.iloc[:0].copy(), wave).index.get_level_values('plot_id').dtype == pd.StringDtype()

    explicit = pd.Series(pd.Categorical(['2_3', '2_7']), index=source.index)
    parcel = tail(source.assign(plot_id=explicit), wave)
    key = parcel.index.get_level_values('plot_id')
    assert key.dtype == explicit.dtype and key.tolist() == explicit.tolist()
    pd.testing.assert_frame_equal(parcel.droplevel('plot_id'), household.droplevel('plot_id'))


@pytest.mark.skipif(sys.platform != 'linux' or not shutil.which('make'),
                    reason='exercises the stock ordinary GNU Make leaves and cooperative reader')
def test_wider_niger_plot_inputs_preserves_both_own_cold_column_orders(tmp_path):
    config = setup(tmp_path)
    env = {**os.environ, 'LSMS_COUNTRIES_ROOT': str(config), 'LSMS_BUILD_BACKEND': 'dvc',
           'LSMS_SKIP_AUTH': '1', 'LSMS_OFFLINE': '1', 'LSMS_BUILD_WORKERS': '1',
           'LSMS_MAKE_JOBS': '1', 'LSMS_ISSUES_LOG': str(tmp_path / 'issues.log'),
           'PYTHONPATH': str(ROOT), 'XDG_CONFIG_HOME': str(tmp_path / 'config'),
           'LSMS_CONFIG_DIR': str(tmp_path / 'config')}
    for key in ('LSMS_DATA_ROOT', 'LSMS_NO_CACHE', 'LSMS_ALLOW_INTREE_SOURCES',
                'LSMS_READ_STRICT', 'LSMS_CLUSTER_STRICT', 'VAR_DIR',
                'MAKEFLAGS', 'MAKEFILES', 'GNUMAKEFLAGS', 'MFLAGS'):
        env.pop(key, None)

    def run(mode, root):
        subprocess.run([sys.executable, '-B', __file__, mode, str(root)], cwd=ROOT,
                       env={**env, 'LSMS_DATA_DIR': str(root)}, check=True, timeout=75)

    for mode in (*COLUMNS, 'wider'):
        run(mode, tmp_path / mode)
    wider = tmp_path / 'wider'
    (wider / 'dvc-cache').rename(tmp_path / 'withheld-l1')
    for wave in COLUMNS:
        (wider / 'Niger' / wave / '_/plot_inputs.parquet').rename(tmp_path / f'withheld-{wave}.parquet')
    run('warm', wider)


if __name__ == '__main__':
    child(sys.argv[1], Path(sys.argv[2]))
