"""Public derived dispatch with synthetic YAML and a real legacy route.

See the derived-dispatch follow-up in .coder/ledger/1281-wave-config-error.md.
"""
import os
import shutil
import warnings
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

import lsms_library as ll
from lsms_library import currency
from lsms_library.country import LegacyFallbackWarning
from lsms_library.local_tools import (read_parquet_cache_hash,
                                      read_parquet_cache_waves, to_parquet)
from lsms_library.paths import countries_root, data_root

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
    # Stock Feature currency presentation can cache the temporary
    # Ethiopia/Tanzania schemes by name. Restore those dependent caches too.
    caches = (countries_root, data_root, currency._load_country_scheme,
              currency._monetary_columns, currency._all_monetary_columns)
    for cache in caches:
        cache.cache_clear()
    try:
        yield tmp_path
    finally:
        for cache in caches:
            cache.cache_clear()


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
                # Other accepted work may remove this obsolete script. The
                # explicit missing-Make case still exercises the legacy route.
                if mode == 'absent' and filename == 'food_expenditures.py':
                    continue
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


@pytest.fixture(params=[False, True], ids=['ordinary-make', 'without-make'])
def malformed_with_legacy(request, fixture_root, monkeypatch):
    config = _fixtures(fixture_root, 'broken')
    if request.param:
        real_which = shutil.which
        monkeypatch.setattr(shutil, 'which',
                            lambda tool, *a, **kw: None if tool == 'make' else real_which(tool, *a, **kw))
    country = ll.Country('Tanzania', preload_panel_ids=False)
    managed = _install_current_legacy(country)
    original = managed.read_bytes()

    yield country

    assert managed.read_bytes() == original
    assert not (config / 'food_expenditures.parquet').exists()
    assert not (managed.parent / 'food_acquired.parquet').exists()


def _install_current_legacy(country):
    managed = data_root('Tanzania') / 'var' / 'food_expenditures.parquet'
    managed.parent.mkdir(parents=True, exist_ok=True)
    cached = pd.MultiIndex.from_tuples(
        [(WAVES[1], 'legacyV', 'legacy1', 'Rice', 'purchased'),
         (WAVES[1], 'legacyV', 'legacy2', 'Rice', 'purchased')],
        names=['t', 'v', 'i', 'j', 's'])
    fingerprint = country._table_cache_hash('food_expenditures', WAVES)
    assert fingerprint
    to_parquet(pd.DataFrame({'Expenditure': [600., 1400.]}, index=cached), managed,
               cache_hash=fingerprint, cache_waves=WAVES)
    assert read_parquet_cache_hash(managed) == fingerprint
    return managed


@pytest.mark.parametrize('basis', [{}, {'basis': 'total'}], ids=['bare', 'total'])
def test_declared_food_failure_reaches_country(malformed_with_legacy, basis):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        with pytest.raises(RuntimeError) as failure:
            malformed_with_legacy.food_expenditures(waves=WAVES, **basis)
    # Check the public failure first so this test can also show the stock
    # behavior, where no exception reaches Country's caller.
    from lsms_library.errors import DeclaredWaveConfigError
    error = failure.value
    assert type(error) is DeclaredWaveConfigError
    assert isinstance(error.__cause__, KeyError)
    assert 'missing_cost' in str(error.__cause__)
    assert str(error) == (
        "Tanzania/2020-21: declared table 'food_acquired' "
        f"failed with KeyError: {error.__cause__}. Check this wave's "
        "configuration and source columns."
    )
    assert not getattr(error, '__notes__', [])
    assert not any(issubclass(w.category, LegacyFallbackWarning) for w in seen)


def test_declared_food_failure_excludes_only_its_country(malformed_with_legacy):
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        mixed = _pooled(['Tanzania', 'Ethiopia'], WAVES)
    pd.testing.assert_frame_equal(mixed, _pooled(['Ethiopia'], WAVES))
    assert mixed.Expenditure.tolist() == [37., 37.]
    assert not any(issubclass(w.category, LegacyFallbackWarning) for w in seen)
    assert any('Failed to load food_expenditures for Tanzania' in str(w.message)
               and 'missing_cost' in str(w.message) for w in seen)


@pytest.mark.parametrize('mode', ['clean', 'absent'])
def test_healthy_and_undeclared_food_keep_their_existing_results(fixture_root, mode):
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


LATE = WAVES[-1:]
_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY = b'lsms_food_acquired_direct_empty_waves_v1'


def _late_fixture(root, mode='empty'):
    config = _fixtures(root, 'absent' if mode == 'undeclared' else 'clean')
    # Construct an explicit opt-in to the genuine legacy route independently
    # of whether the country still ships the old executable obsolete script.
    legacy = config / 'food_expenditures.py'
    if not legacy.exists():
        legacy.write_text('raise AssertionError("Serve the managed artifact, do not run this script")\n')
    late = config.parent / LATE[0]
    if mode == 'empty':
        (late / 'Data' / 'food.csv').write_text(
            'cluster,household,item,unit,source,quantity,cost\n')
    if mode == 'legacy-only':
        scheme = config / 'data_scheme.yml'
        scheme.write_text(scheme.read_text().replace(
            '  food_acquired:\n    index: (t, v, i, j, u, s)\n'
            '    Quantity: float\n    Expenditure: float\n',
            '  food_expenditures:\n    index: (t, v, i, j, s)\n    Expenditure: float\n'))
    if mode == 'missing':
        yaml = late / '_' / 'data_info.yml'
        yaml.write_text(yaml.read_text().replace('file: food.csv', 'file: missing.csv'))
    country = ll.Country('Tanzania', preload_panel_ids=False)
    return country, _install_current_legacy(country)


def _track_legacy_reads(monkeypatch, managed):
    reads = []
    real = ll.Country._read_l2_country_cache

    def tracked(self, method_name, path, *args, **kwargs):
        if Path(path) == managed:
            reads.append(method_name)
        return real(self, method_name, path, *args, **kwargs)

    monkeypatch.setattr(ll.Country, '_read_l2_country_cache', tracked)
    return reads


@pytest.mark.parametrize('basis', [{}, {'basis': 'total'}], ids=['bare', 'total'])
def test_successful_empty_food_does_not_offer_legacy(fixture_root, monkeypatch, basis):
    country, managed = _late_fixture(fixture_root)
    canonical_file = managed.with_name('food_acquired.parquet')
    actual = country.food_acquired(waves=LATE)
    assert actual.empty and actual.attrs['_constructed_empty']
    assert not canonical_file.exists()  # No previously materialized country answer.
    reads = _track_legacy_reads(monkeypatch, managed)
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        cold = country.food_expenditures(waves=LATE, **basis)
    assert cold.empty and 'Expenditure' in cold
    assert not reads
    assert not any(issubclass(w.category, LegacyFallbackWarning) for w in seen)

    # A genuine mixed build records the successful zero member without rows.
    mixed = country.food_expenditures(waves=WAVES, **basis)
    assert mixed.Expenditure.sum() == (30. if basis else 11.)
    assert set(mixed.index.get_level_values('t')) == set(WAVES[:1])
    assert read_parquet_cache_waves(canonical_file) == WAVES
    assert pq.read_schema(canonical_file).metadata[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY] == b'["2020-21"]'
    assert read_parquet_cache_hash(canonical_file) == country._table_cache_hash('food_acquired', LATE)
    actual = ll.Country('Tanzania', preload_panel_ids=False).food_acquired(waves=LATE)
    assert actual.empty and not actual.attrs.get('_constructed_empty')
    warm = ll.Country('Tanzania', preload_panel_ids=False).food_expenditures(waves=LATE, **basis)
    # The cached parquet can retain populated MultiIndex dictionaries where
    # the freshly built zero frame has empty dictionaries. Neither has rows.
    assert warm.empty and list(warm.columns) == list(cold.columns)
    assert warm.index.names == cold.index.names
    denominated = ll.Country('Tanzania', preload_panel_ids=False).food_expenditures(
        waves=LATE, currency='index', **basis)
    # Existing currency labels are per row and add no level to zero rows.
    pd.testing.assert_frame_equal(denominated, warm)
    denominated_mixed = country.food_expenditures(waves=WAVES, currency='index', **basis)
    assert set(denominated_mixed.index.get_level_values('currency')) == {'TZS'}
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        feature = ll.Feature('food_expenditures')
        pooled = feature(['Tanzania', 'Ethiopia'], waves=LATE, **basis)
    pd.testing.assert_frame_equal(pooled, feature(['Ethiopia'], waves=LATE, **basis))
    assert not reads
    assert not any('Failed to load food_expenditures for Tanzania' in str(w.message) for w in seen)


@pytest.mark.parametrize('mode', ['undeclared', 'missing', 'mixed-undeclared', 'legacy-only'])
def test_absent_and_undeclared_food_proofs_still_offer_legacy(fixture_root, monkeypatch, mode):
    country, managed = _late_fixture(fixture_root, 'empty' if mode == 'mixed-undeclared' else mode)
    requested = ['2014-15', *LATE] if mode == 'mixed-undeclared' else LATE
    if mode == 'legacy-only':
        assert 'food_acquired' not in country.data_scheme
    if mode == 'missing':
        with pytest.raises(FileNotFoundError):
            country.food_acquired(waves=requested)
    reads = _track_legacy_reads(monkeypatch, managed)
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        legacy = country.food_expenditures(waves=requested, basis='total')
    assert legacy.Expenditure.tolist() == [600., 1400.]
    assert reads
    assert any(issubclass(w.category, LegacyFallbackWarning) for w in seen) == (mode == 'missing')


@pytest.mark.parametrize('opaque', ['assumed', 'inferred', 'drops', 'make', 'stage',
                                    'missing-receipt', 'bad-receipt', 'wrong-wave'])
def test_warm_food_without_producer_proof_still_offers_legacy(fixture_root, monkeypatch, opaque):
    country, managed = _late_fixture(fixture_root)
    canonical_file = managed.with_name('food_acquired.parquet')
    if opaque == 'stage':
        real = ll.Country._resolve_materialize_stages

        def with_stage(self, method_name, waves):
            if self is country and method_name == 'food_acquired' and LATE[0] in waves:
                return [object()]
            return real(self, method_name, waves)

        monkeypatch.setattr(ll.Country, '_resolve_materialize_stages', with_stage)
    assert not country.food_acquired(waves=WAVES).empty
    assert read_parquet_cache_waves(canonical_file) == WAVES
    read = ll.Country('Tanzania', preload_panel_ids=False, assume_cache_fresh=opaque == 'assumed')
    if opaque == 'stage':
        assert _FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY not in pq.read_schema(canonical_file).metadata
    if opaque not in {'assumed', 'stage'}:
        stored = pq.read_table(canonical_file)
        metadata = dict(stored.schema.metadata)
        assert _FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY in metadata
        if opaque == 'inferred':
            del metadata[b'lsms_cache_waves']
        elif opaque == 'drops':
            metadata[b'lsms_build_drops'] = b'[{"cause":"config","file":"food.csv","required":[]}]'
        elif opaque == 'make':
            metadata[b'lsms_make_inputs'] = b'{"tables":{},"sources":{}}'
        elif opaque == 'missing-receipt':
            del metadata[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY]
        elif opaque == 'bad-receipt':
            metadata[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY] = b'\xff'
        elif opaque == 'wrong-wave':
            metadata[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY] = b'["2019-20"]'
        pq.write_table(stored.replace_schema_metadata(metadata), canonical_file)
    actual = read.food_acquired(waves=LATE)
    assert actual.empty and not actual.attrs.get('_constructed_empty')
    legacy = read.food_expenditures(waves=LATE, basis='total')
    assert legacy.Expenditure.tolist() == [600., 1400.]


def test_unstamped_readonly_wave_cannot_attest_cold_or_warm(fixture_root, monkeypatch):
    country, legacy = _late_fixture(fixture_root, 'clean')
    canonical = legacy.with_name('food_acquired.parquet')
    wave_file = data_root('Tanzania') / LATE[0] / '_' / canonical.name
    wave_file.parent.mkdir(parents=True)
    index = pd.MultiIndex.from_arrays([[]] * 6, names=['t', 'v', 'i', 'j', 'u', 's'])
    to_parquet(pd.DataFrame({'Expenditure': pd.Series(dtype=float),
                             'Quantity': pd.Series(dtype=float)}, index=index), wave_file)
    frozen, old = wave_file.read_bytes(), legacy.read_bytes()
    wave_file.chmod(0o400)
    wave_file.parent.chmod(0o500)
    try:
        if os.access(wave_file.parent, os.W_OK):
            pytest.skip('requires unprivileged POSIX directory mode enforcement')
        assert country.food_expenditures(waves=LATE, basis='total').Expenditure.sum() == 2000.
        assert not canonical.exists()
        assert country.food_acquired(waves=WAVES).Expenditure.sum() == 30.
        metadata = pq.read_schema(canonical).metadata
        assert _FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY not in metadata
        assert read_parquet_cache_waves(canonical) == WAVES
        assert read_parquet_cache_hash(canonical) == country._table_cache_hash('food_acquired', LATE)
        assert ll.Country('Tanzania').food_expenditures(waves=LATE, basis='total').Expenditure.sum() == 2000.
        assert wave_file.read_bytes() == frozen and read_parquet_cache_hash(wave_file) is None
        assert legacy.read_bytes() == old
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
        assert country.food_expenditures(waves=LATE, basis='total').Expenditure.sum() == 30.
    finally:
        wave_file.parent.chmod(0o700)


@pytest.mark.parametrize('dvc_repo', [False, True], ids=['manual', 'local-repo'])
def test_no_cache_mixed_publish_keeps_the_same_proof(fixture_root, monkeypatch, dvc_repo):
    country, managed = _late_fixture(fixture_root)
    if dvc_repo:
        from dvc.repo import Repo
        Repo.init(str(countries_root()), no_scm=True).close()
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    assert country.food_acquired(waves=WAVES).Expenditure.sum() == 30.
    canonical = managed.with_name('food_acquired.parquet')
    assert _FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY in pq.read_schema(canonical).metadata
    assert not (data_root('Tanzania') / WAVES[0] / '_' / canonical.name).exists()
    monkeypatch.delenv('LSMS_NO_CACHE')
    assert ll.Country('Tanzania').food_expenditures(waves=LATE, basis='total').empty


def test_generation_drift_after_direct_wave_cannot_publish_current_proof(fixture_root, monkeypatch):
    from lsms_library.country import Wave
    from lsms_library.errors import CountryInputGenerationError
    country, managed = _late_fixture(fixture_root)
    source = country[LATE[0]].file_path / 'Data' / 'food.csv'
    real = Wave.food_acquired
    changed = []

    def drift(self, *, _with_origin=False):
        out = real(self, _with_origin=_with_origin)
        if self.year in LATE and self.country is country and _with_origin:
            assert out[0].empty and out[1] == 'memory'
            with source.open('a') as stream:
                stream.write('TanzaniaV,a,Rice,kg,purchased,2,31\n')
            changed.append(True)
        return out

    monkeypatch.setattr(Wave, 'food_acquired', drift)
    with pytest.raises(CountryInputGenerationError, match='inputs changed'):
        country.food_acquired(waves=WAVES)
    assert changed == [True]
    assert not managed.with_name('food_acquired.parquet').exists()


@pytest.mark.parametrize('initially_proved', [False, True])
def test_only_the_opened_food_snapshot_contributes_the_proof(fixture_root, monkeypatch, initially_proved):
    from lsms_library import country as module
    country, managed = _late_fixture(fixture_root)
    assert not country.food_acquired(waves=WAVES).empty
    canonical = managed.with_name('food_acquired.parquet')
    replacement = canonical.with_name('replacement.parquet')
    stored = pq.read_table(canonical)
    opaque = dict(stored.schema.metadata)
    del opaque[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY]
    if initially_proved:
        pq.write_table(stored.replace_schema_metadata(opaque), replacement)
    else:
        shutil.copyfile(canonical, replacement)
        pq.write_table(stored.replace_schema_metadata(opaque), canonical)
    assert read_parquet_cache_hash(canonical) == read_parquet_cache_hash(replacement)
    real = module._read_open_country_parquet_cache
    did_swap = []

    def swap(path, stream, *args, **kwargs):
        if Path(path) == canonical and not did_swap:
            os.replace(replacement, path)
            did_swap.append(True)
        return real(path, stream, *args, **kwargs)

    monkeypatch.setattr(module, '_read_open_country_parquet_cache', swap)
    actual = ll.Country('Tanzania').food_expenditures(waves=LATE, basis='total')
    assert did_swap == [True]
    assert actual.Expenditure.sum() == (0. if initially_proved else 2000.)


def test_an_equal_key_cache_read_cannot_attest_a_different_frame(fixture_root, monkeypatch):
    country, managed = _late_fixture(fixture_root)
    assert not country.food_acquired(waves=WAVES).empty
    canonical = managed.with_name('food_acquired.parquet')
    read = ll.Country('Tanzania')
    real = ll.Country._read_l2_country_cache
    replaced = []

    def substitute(self, method, path, waves, **kwargs):
        result = real(self, method, path, waves, **kwargs)
        if Path(path) == canonical and '_food_empty_evidence' in kwargs:
            nested = read.food_acquired(waves=waves)
            assert nested.empty and result[0].empty and nested is not result[0]
            replaced.append(True)
            return nested, *result[1:]
        return result

    monkeypatch.setattr(ll.Country, '_read_l2_country_cache', substitute)
    actual = read.food_expenditures(waves=LATE, basis='total')
    assert replaced == [True]
    assert actual.Expenditure.sum() == 2000.


def test_a_late_generation_change_cannot_relabel_an_earlier_food_receipt(fixture_root, monkeypatch):
    country, managed = _late_fixture(fixture_root)
    wave = country[LATE[0]].file_path
    late_yaml = wave / '_/data_info.yml'
    (wave / 'Data/good.csv').write_text('cluster,household,item,unit,source,quantity,cost\n'
                                       'TanzaniaV,a,Rice,kg,purchased,2,31\n')
    canonical = managed.with_name('food_acquired.parquet')
    checked = country._table_cache_hash('food_acquired', WAVES)
    replace = os.replace
    touched = []

    def swap(candidate, target):
        if Path(target) == canonical and not touched:
            assert read_parquet_cache_hash(candidate) == checked
            receipt = pq.read_schema(candidate).metadata[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY]
            assert receipt == b'["2020-21"]'
            edit = late_yaml.with_name('replacement.yml')
            stat = late_yaml.stat()
            edit.write_text(late_yaml.read_text().replace('food.csv', 'good.csv'))
            os.utime(edit, ns=(stat.st_atime_ns, stat.st_mtime_ns))
            replace(edit, late_yaml)
            assert late_yaml.stat().st_size == stat.st_size
            touched.append(True)
        return replace(candidate, target)

    monkeypatch.setattr(os, 'replace', swap)
    assert country.food_acquired(waves=WAVES).Expenditure.sum() == 30.
    assert touched == [True]
    assert read_parquet_cache_hash(canonical) == checked
    assert _FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY in pq.read_schema(canonical).metadata
    assert ll.Country('Tanzania')._table_cache_hash('food_acquired', LATE) != checked
    assert ll.Country('Tanzania').food_expenditures(waves=LATE, basis='total').Expenditure.sum() == 31.
    assert _FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY not in pq.read_schema(canonical).metadata


def test_a_country_builder_replacement_cannot_inherit_wave_proof(fixture_root):
    country, legacy = _late_fixture(fixture_root)
    canonical = legacy.with_name('food_acquired.parquet')
    plugin = country.file_path / '_' / 'food_acquired.py'
    plugin.write_text("""import pandas as pd
from lsms_library.local_tools import to_parquet
from lsms_library.paths import data_root
index = pd.MultiIndex.from_tuples(
    [('2019-20', 'builder', 'b', 'Rice', 'kg', 'purchased')],
    names=['t', 'v', 'i', 'j', 'u', 's'])
to_parquet(pd.DataFrame({'Quantity': [6.], 'Expenditure': [73.]}, index=index),
           data_root('Tanzania') / 'var' / 'food_acquired.parquet')
""")
    _install_current_legacy(country)
    prior = legacy.read_bytes()
    assert not canonical.exists()
    cold = country.food_expenditures(waves=LATE, basis='total')
    assert canonical.exists()
    assert pq.read_table(canonical).to_pandas().Expenditure.sum() == 73.
    assert read_parquet_cache_waves(canonical) == LATE
    assert read_parquet_cache_hash(canonical) == country._table_cache_hash('food_acquired', LATE)
    assert _FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY not in pq.read_schema(canonical).metadata
    assert cold.Expenditure.sum() == 2000.
    warm = ll.Country('Tanzania').food_expenditures(waves=LATE, basis='total')
    assert warm.Expenditure.sum() == 2000.
    assert legacy.read_bytes() == prior


def test_repeated_empty_request_normalizes_only_its_receipt(fixture_root):
    country, legacy = _late_fixture(fixture_root)
    canonical = legacy.with_name('food_acquired.parquet')
    requested = WAVES + LATE
    assert country.food_acquired(waves=requested).Expenditure.sum() == 30.
    assert read_parquet_cache_waves(canonical) == requested
    receipt = pq.read_schema(canonical).metadata[_FOOD_ACQUIRED_DIRECT_EMPTY_WAVES_KEY]
    assert receipt == b'["2020-21"]'
    assert ll.Country('Tanzania').food_expenditures(waves=LATE, basis='total').empty
