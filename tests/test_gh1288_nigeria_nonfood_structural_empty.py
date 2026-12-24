"""The stock Nigeria compiler's absent W5 visits must not launch a build."""
from pathlib import Path
from shutil import copytree, ignore_patterns

import pandas as pd
import pytest
import yaml

from lsms_library.country import Country, _is_constructed_empty
from lsms_library.paths import countries_root, data_root


TABLE = 'nonfood_expenditures'
W5 = ('2023Q3', '2024Q1')
NIGERIA = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Nigeria'


@pytest.fixture
def nigeria(tmp_path, monkeypatch):
    """Use the real config and compiler declaration, without any survey data."""
    config = tmp_path / 'countries'
    for folder in ('', '2010-11', '2012-13', '2015-16', '2018-19', '2023-24'):
        copytree(NIGERIA / folder / '_', config / 'Nigeria' / folder / '_',
                 ignore=ignore_patterns('*.parquet', '__pycache__'))
    data = tmp_path / 'data'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(config))
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'):
        monkeypatch.delenv(key, raising=False)
    assert countries_root() == config
    assert data_root() == data

    def no_sample(*_args, **_kwargs):
        pytest.fail('an answer without households must not reach Sample')

    monkeypatch.setattr(Country, '_join_v_from_sample', no_sample)
    yield Country('Nigeria'), config
    assert not any(path.is_file() for path in data.rglob('*'))


@pytest.mark.parametrize('waves', [(W5[0],), (W5[1],), W5], ids=['pp', 'ph', 'both'])
def test_w5_only_serves_typed_empty_without_build(nigeria, monkeypatch, waves):
    country, _ = nigeria

    def no_aggregation(*_args, **_kwargs):
        pytest.fail('undeclared W5 nonfood reached country aggregation')

    monkeypatch.setattr(Country, '_aggregate_wave_data', no_aggregation)
    frame = country.nonfood_expenditures(waves=list(waves), currency=None)
    assert frame.empty and _is_constructed_empty(frame)
    assert frame.index.names == ['i', 't', 'v', 'j']
    assert frame.index.levels[2].dtype == pd.StringDtype()
    assert list(frame.columns) == ['Expenditure', 'RecallWindow']  # GH #2326
    assert frame['Expenditure'].dtype == pd.Float64Dtype()


def test_stock_makefile_can_add_an_inert_comment(nigeria, monkeypatch):
    country, config = nigeria
    makefile = config / 'Nigeria' / '_' / 'Makefile'
    makefile.write_bytes(b'# Local annotation\n' + makefile.read_bytes())

    def no_aggregation(*_args, **_kwargs):
        pytest.fail('inert Makefile comments do not change stock ownership')

    monkeypatch.setattr(Country, '_aggregate_wave_data', no_aggregation)
    frame = country.nonfood_expenditures(waves=list(W5), currency=None)
    assert frame.empty and _is_constructed_empty(frame)


@pytest.mark.parametrize('mode', ['mixed', 'visit_stage', 'country_stage', 'make',
                                  'assume_fresh', 'custom_make', 'custom_compiler',
                                  'custom_wave'])
def test_other_owners_and_routes_keep_country_dispatch(nigeria, monkeypatch, mode):
    country, config = nigeria
    waves = ['2019Q1', W5[0]] if mode == 'mixed' else list(W5)
    if mode in ('visit_stage', 'country_stage'):
        stage = {'country': 'Nigeria', 'table': TABLE}
        if mode == 'visit_stage':
            stage['wave'] = W5[1]  # Only one of the two requested visits is configured.
        materialize = {
            'foreach': {'test_owner': stage},
            'do': {'cmd': 'false', 'outs': ['${item.country}/var/${item.table}.parquet']},
        }
        (config / 'dvc.yaml').write_text(
            yaml.safe_dump({'stages': {'materialize': materialize}}), encoding='utf-8')
        assert country._resolve_materialize_stages(TABLE, [W5[1]])
        if mode == 'visit_stage':
            assert not country._resolve_materialize_stages(TABLE, [W5[0]])
    elif mode == 'make':
        monkeypatch.setenv('LSMS_BUILD_BACKEND', 'make')
    elif mode == 'assume_fresh':
        country.assume_cache_fresh = True
    elif mode == 'custom_make':
        (config / 'Nigeria' / '_' / 'Makefile').write_text(
            '$(VAR_DIR)/nonfood_expenditures.parquet: fixture_w5.py\n'
            '\tpython fixture_w5.py "$@"\n', encoding='utf-8')
    elif mode == 'custom_compiler':
        compiler = config / 'Nigeria' / '_' / 'nonfood_expenditures.py'
        # A custom compiler can keep the literal and original loop, then
        # use a second owner. A literal on its own cannot prove absence.
        compiler.write_bytes(compiler.read_bytes() + b'\nproduce_other_rows()\n')
    elif mode == 'custom_wave':
        leaf = config / 'Nigeria' / '2010-11' / '_' / 'nonfood_expenditures.py'
        leaf.write_bytes(leaf.read_bytes() + b'\nproduce_other_visits()\n')

    calls = []
    expected = pd.DataFrame({'Expenditure': [42.]}, index=pd.MultiIndex.from_tuples(
        [('invented', waves[0], '1-2-3', 'Cigarettes or tobacco')], names=['i', 't', 'v', 'j']))

    def aggregate(self, selected, method_name, currency=None):
        assert self is country
        calls.append((selected, method_name, currency))
        return expected.copy()

    monkeypatch.setattr(Country, '_aggregate_wave_data', aggregate)
    result = country.nonfood_expenditures(waves=waves, currency=None)
    assert calls == [(waves, TABLE, None)]
    pd.testing.assert_frame_equal(result, expected)
