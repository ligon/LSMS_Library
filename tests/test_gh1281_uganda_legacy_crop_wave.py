"""Uganda native crop readers admit producer evidence, never row counts."""
from pathlib import Path
import runpy
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

from lsms_library import country as C
from lsms_library import local_tools as LT
from lsms_library.countries.Uganda._ import uganda
from lsms_library.errors import WaveInputGenerationError
from lsms_library.paths import data_root


PRODUCERS = ('2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20')
TABLE = 'crop_production'


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()
    yield tmp_path
    data_root.cache_clear()


def _frame(year, value):
    index = pd.MultiIndex.from_tuples([(year, 'invented', 'A')], names=['t', 'i', 'season'])
    return pd.DataFrame({'Quantity': [float(value)]}, index=index)


def _write(path, year, value, key=None):
    path.parent.mkdir(parents=True, exist_ok=True)
    LT.to_parquet(_frame(year, value), path, absolute_path=True, cache_hash=key)


@pytest.mark.parametrize('year', PRODUCERS)
def test_declared_crop_legacy_refused_but_current_a_only_is_warm(root, monkeypatch, year):
    wave = C.Country('Uganda')[year]
    key = wave._input_hash(TABLE)
    path = root / 'Uganda' / year / '_' / f'{TABLE}.parquet'
    assert key and not wave.resources.get(TABLE)
    calls = []

    def build(cwd, target, *, force):
        calls.append(force)
        _write(path, year, 2, key)

    monkeypatch.setattr(C, '_build_wave_script_target', build)
    _write(path, year, 1)  # same rows/season as a healthy empty-B result
    assert wave.grab_data(TABLE).Quantity.tolist() == [2]
    assert calls == [True] and LT.read_parquet_cache_hash(path) == key
    before = path.stat().st_ino, path.read_bytes()
    assert wave.grab_data(TABLE).Quantity.tolist() == [2]
    assert calls == [True] and (path.stat().st_ino, path.read_bytes()) == before
    monkeypatch.setenv('LSMS_NO_CACHE', 'yes')
    assert wave.grab_data(TABLE).Quantity.tolist() == [2]
    assert calls == [True, True]


@pytest.mark.parametrize('incumbent', [None, 'wrong-generation'])
def test_successful_recipe_cannot_be_followed_by_unproved_name(root, monkeypatch, incumbent):
    year = '2019-20'
    wave = C.Country('Uganda')[year]
    path = root / 'Uganda' / year / '_' / f'{TABLE}.parquet'
    key = wave._input_hash(TABLE)
    calls = []
    _write(path, year, 1, incumbent)

    def replace_after_build(cwd, target, *, force):
        calls.append(force)
        _write(path, year, 2, key)
        # Another writer, outside the launch: no GH #2079 stamp either.
        token = LT._WAVE_STAMP_SCOPE.set(None)
        try:
            _write(path, year, 3, incumbent)
        finally:
            LT._WAVE_STAMP_SCOPE.reset(token)

    monkeypatch.setattr(C, '_build_wave_script_target', replace_after_build)
    with pytest.raises(WaveInputGenerationError, match='does not prove'):
        wave.grab_data(TABLE)
    assert calls == [True]


def test_warm_use_is_bound_to_the_opened_descriptor(root, monkeypatch):
    year = '2019-20'
    wave = C.Country('Uganda')[year]
    path = root / 'Uganda' / year / '_' / f'{TABLE}.parquet'
    with C._launch_wave_stamp(wave, TABLE):   # GH #2079: a launched write
        _write(path, year, 2, wave._input_hash(TABLE))
    original = C._read_script_wave_parquet

    def replace_after_open(*args, **kwargs):
        outcome = original(*args, **kwargs)
        _write(path, year, 3)
        return outcome

    def must_not_build(*args, **kwargs):
        pytest.fail('the admitted descriptor did not need a rebuild')

    monkeypatch.setattr(C, '_read_script_wave_parquet', replace_after_open)
    monkeypatch.setattr(C, '_build_wave_script_target', must_not_build)
    assert wave.grab_data(TABLE).Quantity.tolist() == [2]
    assert LT.read_parquet_cache_hash(path) is None


def test_same_uganda_wave_other_table_is_guarded_the_same_way(root, monkeypatch):
    """GH #2079 (ruling 2026-12-20) generalised this issue's guard: one
    mechanism for every script wave, so the other table's hashless parquet is
    refused and forced too (this test used to pin that it was read)."""
    year = '2019-20'
    wave = C.Country('Uganda')[year]
    table = 'food_acquired'
    path = root / 'Uganda' / year / '_' / f'{table}.parquet'
    _write(path, year, 4)
    calls = []

    def build(cwd, target, *, force):
        calls.append(force)
        _write(path, year, 5)
    monkeypatch.setattr(C, '_build_wave_script_target', build)
    assert wave.grab_data(table).Quantity.tolist() == [5]
    assert calls == [True] and LT.read_parquet_cache_hash(path) is None


@pytest.mark.parametrize('year', PRODUCERS)
def test_producer_will_not_publish_after_key_changes(year, monkeypatch):
    path = Path(uganda.__file__).resolve().parent.parent / year / '_' / f'{TABLE}.py'
    keys = iter(('initial', 'changed'))
    fake_wave = SimpleNamespace(_input_hash=lambda name: next(keys))
    reads = []

    def read(source, **kwargs):
        reads.append(source)
        return pd.DataFrame()

    monkeypatch.setitem(sys.modules, 'uganda', uganda)
    monkeypatch.setattr(C, 'Country', lambda *a, **k: {year: fake_wave})
    monkeypatch.setattr(LT, 'get_dataframe', read)
    # This test targets generation ownership, not GH829's sale correction.
    if year == '2015-16':
        def read(source, **kwargs):
            reads.append(source)
            return pd.DataFrame({'a5aq8': [1.0], 'a5bq8': [1.0]})
        monkeypatch.setattr(LT, 'get_dataframe', read)
    monkeypatch.setattr(uganda, 'crop_production_for_wave', lambda *a, **k: _frame(year, 1))
    monkeypatch.setattr(LT, 'to_parquet', lambda *a, **k: pytest.fail('published after drift'))
    with pytest.raises(WaveInputGenerationError, match='changed during Wave build'):
        runpy.run_path(str(path))
    assert len(reads) == 4
