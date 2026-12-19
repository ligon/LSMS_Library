"""Real derived dispatch with generated food/sample rows, never native inputs.

The canonical route and fallback boundary are anchored in
.coder/ledger/1281-tanzania-retire-legacy-food.md sections 2 through 4.
"""
import shutil
import warnings
from pathlib import Path

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.country import LegacyFallbackWarning
from lsms_library.local_tools import read_parquet_cache_hash, to_parquet
from lsms_library.paths import data_root

TANZANIA = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Tanzania/_'
WAVES = ['2019-20', '2020-21']
SCHEME = """Country: {country}
Waves: ['2019-20', '2020-21']
Data Scheme:
  food_acquired:
    index: (t, v, i, j, u, s)
    Quantity: float
    Expenditure: float
  sample:
    index: (t, i)
    v: str
"""
FOOD = """food_acquired:
  file: food.csv
  idxvars: {{v: cluster, i: household, j: item, u: unit, s: source}}
  myvars: {{Quantity: quantity, Expenditure: {cost}}}
"""
SAMPLE = """sample:
  file: sample.csv
  idxvars: {i: household}
  myvars: {v: cluster}
"""


@pytest.fixture
def fixture_root(tmp_path, monkeypatch):
    for key, value in {
        'LSMS_COUNTRIES_ROOT': str(tmp_path / 'countries'),
        'LSMS_DATA_DIR': str(tmp_path / 'data'),
        'LSMS_ISSUES_LOG': str(tmp_path / 'issues.log'),
        'LSMS_BUILD_BACKEND': 'dvc',
        'LSMS_BUILD_WORKERS': '1',
        'LSMS_SKIP_AUTH': '1',
        'LSMS_ALLOW_INTREE_SOURCES': '1',
    }.items():
        monkeypatch.setenv(key, value)
    for key in ('LSMS_NO_CACHE', 'LSMS_GRAIN_STRICT', 'LSMS_READ_STRICT',
                'LSMS_QUANTITY_STRICT'):
        monkeypatch.delenv(key, raising=False)
    data_root.cache_clear()
    try:
        yield tmp_path
    finally:
        data_root.cache_clear()


def _fixtures(root, mode):
    countries = root / 'countries'
    for name, purchased in [('Tanzania', 11), ('Ethiopia', 37)]:
        country = countries / name
        common = country / '_'
        common.mkdir(parents=True)
        (common / 'data_scheme.yml').write_text(SCHEME.format(country=name))
        if name == 'Tanzania':
            for filename in ('Makefile', 'CONTENTS.org', 'tanzania.py',
                             'food_expenditures.py'):
                original = TANZANIA / filename
                if original.exists():
                    shutil.copyfile(original, common / filename)
        for wave in WAVES:
            config, data = country / wave / '_', country / wave / 'Data'
            config.mkdir(parents=True)
            data.mkdir()
            late = name == 'Tanzania' and wave == WAVES[1]
            config_text = SAMPLE
            if not (late and mode == 'absent'):
                config_text += FOOD.format(
                    cost='missing_cost' if late and mode == 'broken' else 'cost')
                (data / 'food.csv').write_text('cluster,household,item,unit,source,quantity,cost\n'
                    f'{name}V,a,Rice,kg,purchased,2,{purchased}\n'
                    f'{name}V,b,Rice,kg,produced,3,19\n')
            (config / 'data_info.yml').write_text(config_text)
            (data / 'sample.csv').write_text(f'household,cluster\na,{name}V\nb,{name}V\n')
            # The fixture uses YAML with stock extraction rather than native
            # script-path waves. Do not call Tanzania's old two-argument
            # helper as if it were the fixture's YAML table hook.
            (config / 'mapping.py').write_text(
                'def food_acquired(df): return df\ndef sample(df): return df\n')
    return countries / 'Tanzania' / '_'


def _pooled(names, waves):
    return ll.Feature('food_expenditures')(names, waves=waves)


@pytest.mark.skipif(shutil.which('make') is None, reason='needs make rule probing')
def test_declared_failure_never_uses_a_legacy_food_result(fixture_root):
    config = _fixtures(fixture_root, 'broken')
    country = ll.Country('Tanzania', preload_panel_ids=False)

    # Plant both generations of obsolete artifacts: relative operands which
    # the actual old script could multiply, and a managed output that the
    # exact candidate would grade hash-fresh if consulted.
    legacy = pd.MultiIndex.from_tuples(
        [('Rice', WAVES[1], 'legacy1'), ('Rice', WAVES[1], 'legacy2')],
        names=['j', 't', 'i'])
    for name, column, values in [('food_unitvalues', 'Price', [20., 40.]),
                                 ('food_quantities', 'Quantity', [30., 35.])]:
        pd.DataFrame({column: values}, index=legacy).to_parquet(config / f'{name}.parquet')
    managed = data_root('Tanzania') / 'var' / 'food_expenditures.parquet'
    managed.parent.mkdir(parents=True)
    cached = pd.MultiIndex.from_tuples(
        [(WAVES[1], 'legacyV', 'legacy1', 'Rice', 'purchased'),
         (WAVES[1], 'legacyV', 'legacy2', 'Rice', 'purchased')],
        names=['t', 'v', 'i', 'j', 's'])
    fingerprint = country._table_cache_hash('food_expenditures', WAVES)
    assert fingerprint
    to_parquet(pd.DataFrame({'Expenditure': [600., 1400.]}, index=cached), managed,
               cache_hash=fingerprint, cache_waves=WAVES)
    assert read_parquet_cache_hash(managed) == fingerprint
    original = managed.read_bytes()

    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        for kwargs in ({}, {'basis': 'total'}):
            with pytest.raises(RuntimeError, match=r"Tanzania/2020-21.*food_acquired.*KeyError") as failure:
                country.food_expenditures(waves=WAVES, **kwargs)
            assert isinstance(failure.value.__cause__, KeyError)
            assert 'missing_cost' in str(failure.value.__cause__)
            assert not getattr(failure.value, '__notes__', [])
        mixed = _pooled(['Tanzania', 'Ethiopia'], WAVES)
    assert not any(issubclass(w.category, LegacyFallbackWarning) for w in seen)
    assert any('Failed to load food_expenditures for Tanzania' in str(w.message) for w in seen)
    pd.testing.assert_frame_equal(mixed, _pooled(['Ethiopia'], WAVES))
    assert managed.read_bytes() == original
    assert not (config / 'food_expenditures.parquet').exists()
    assert not (managed.parent / 'food_acquired.parquet').exists()


@pytest.mark.skipif(shutil.which('make') is None, reason='needs make rule probing')
@pytest.mark.parametrize('mode', ['clean', 'absent'])
def test_canonical_food_and_real_absence_preserve_their_meaning(fixture_root, mode):
    config = _fixtures(fixture_root, mode)
    waves = WAVES if mode == 'clean' else WAVES[1:]
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        country = ll.Country('Tanzania', preload_panel_ids=False)
        out = country.food_expenditures(waves=waves)
        mixed = _pooled(['Tanzania', 'Ethiopia'], waves)
        if mode == 'clean':
            assert out.Expenditure.tolist() == [11., 11.]
            assert country.food_expenditures(waves=waves, basis='total').Expenditure.sum() == 60.
            assert set(mixed.index.get_level_values('country')) == {'Tanzania', 'Ethiopia'}
            assert mixed.Expenditure.sum() == 96.
        else:
            assert out.empty
            pd.testing.assert_frame_equal(mixed, _pooled(['Ethiopia'], waves))
    assert not any(issubclass(w.category, LegacyFallbackWarning) for w in seen)
    assert not (config / 'food_expenditures.parquet').exists()
    assert not (data_root('Tanzania') / 'var' / 'food_expenditures.parquet').exists()
