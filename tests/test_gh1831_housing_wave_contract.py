"""Review the explicitly paired housing Wave build boundary using public config."""
from pathlib import Path
import shutil
import sys

import pytest
import yaml

from lsms_library import Country, country


SOURCE = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Nigeria'


@pytest.mark.skipif(sys.platform != 'linux' or not shutil.which('make'),
                    reason='requires the bounded Linux GNU Make route')
@pytest.mark.parametrize('second', ['success', 'timeout', 'other_make'])
def test_slow_make_probe_rechecks_the_version(monkeypatch, second):
    """GH #1957. Slow startup cannot establish that the command is GNU Make."""
    for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS', 'LSMS_NO_CACHE'):
        monkeypatch.delenv(key, raising=False)
    obj = Country('Nigeria', preload_panel_ids=False)
    attempts = []

    def probe(args, *, env, capture_output, timeout):
        assert args[1:] == ['--version'] and capture_output
        attempts.append(timeout)
        if len(attempts) == 1 or second == 'timeout':
            raise country.subprocess.TimeoutExpired(args, timeout)
        version = b'GNU Make 4.4' if second == 'success' else b'other make'
        return country.subprocess.CompletedProcess(args, 0, stdout=version)

    monkeypatch.setattr(country.subprocess, 'run', probe)
    if second == 'timeout':
        with pytest.warns(RuntimeWarning, match='Nigeria/housing.*timed out'):
            assert obj._owned_wave_contract('housing') is None
    else:
        contract = obj._owned_wave_contract('housing')
        assert (contract is not None) == (second == 'success')
    assert len(attempts) == 2 and 0 < attempts[0] < attempts[1]


def test_operational_make_digest_keeps_recipe_and_continuation_text(tmp_path):
    file = tmp_path / 'Makefile'
    file.write_bytes(b'# introductory comment\nthing: input\\\n # continued text\n\tpython make_it.py\n')
    original = country._wave_leaf_make_digest(file)
    file.write_bytes(b'# a different note\nthing: input\\\n # continued text\n\tpython make_it.py\n')
    assert country._wave_leaf_make_digest(file) == original
    file.write_bytes(b'# a different note\nthing: input\\\n # changed continued text\n\tpython make_it.py\n')
    assert country._wave_leaf_make_digest(file) != original
    file.write_bytes(b'thing: input\\\n # continued text\n\tpython make_it.py --extra\n')
    assert country._wave_leaf_make_digest(file) != original


@pytest.mark.skipif(sys.platform != 'linux' or not shutil.which('make'),
                    reason='requires the bounded Linux GNU Make route')
def test_actual_housing_pairs_match_but_changed_leaf_or_make_override_does_not(tmp_path, monkeypatch):
    roots = tmp_path / 'countries'
    local = roots / 'Nigeria'
    common = local / '_'
    common.mkdir(parents=True)
    for name in ['Makefile', 'data_scheme.yml', 'nigeria.py']:
        shutil.copyfile(SOURCE / '_' / name, common / name)
    for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS', 'LSMS_NO_CACHE'):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(roots))
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    obj = Country('Nigeria', preload_panel_ids=False)
    contract = obj._owned_wave_contract('housing')
    assert contract is not None
    declaration = yaml.safe_load((common / 'data_scheme.yml').read_text())['Independent Wave Leaves']
    scope = country._OwnedWaveScope(obj, 'housing', 'fixture-start', *contract, {})
    for folder in declaration['housing']['scripts']:
        wave = next(obj[w] for w in obj.waves if obj.wave_folder_map[w] == folder)
        script = local / folder / '_/housing.py'
        script.parent.mkdir(parents=True)
        shutil.copyfile(SOURCE / folder / '_/housing.py', script)
        assert scope.admits(wave, 'housing', script)
        script.write_bytes(script.read_bytes() + b'\n# requires revisiting the paired producer declaration\n')
        assert not scope.admits(wave, 'housing', script)
    text = (common/'Makefile').read_text()
    (common/'Makefile').write_text('# another inert note\n'+text)
    assert obj._owned_wave_contract('housing') == contract
    shutil.copyfile(SOURCE / wave.wave_folder / '_/housing.py', script)
    assert scope.admits(wave, 'housing', script)
    for name in ('GNUmakefile', 'makefile'):
        alternate = common / name
        alternate.mkdir()
        assert obj._owned_wave_contract('housing') is None
        assert not scope.admits(wave, 'housing', script)
        alternate.rmdir()
    (common/'Makefile').write_text(text+'\nexport DIFFERENT_RECIPE_ENV = yes\n')
    assert obj._owned_wave_contract('housing') is None
    (common/'Makefile').write_text(text)
    assert obj._owned_wave_contract('sample') is None
    with monkeypatch.context() as scoped:
        scoped.setenv('MAKEFILES', '/not-admitted')
        assert obj._owned_wave_contract('housing') is None
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    assert obj._owned_wave_contract('housing') is None


@pytest.fixture
def housing_scope(tmp_path, monkeypatch):
    roots = tmp_path / 'countries'
    local = roots / 'Nigeria'
    common = local / '_'
    common.mkdir(parents=True)
    for name in ('Makefile', 'data_scheme.yml', 'nigeria.py'):
        shutil.copyfile(SOURCE / '_' / name, common / name)
    scripts = local / '2010-11/_'
    scripts.mkdir(parents=True)
    script = scripts / 'housing.py'
    shutil.copyfile(SOURCE / '2010-11/_/housing.py', script)
    (scripts / 'data_info.yml').write_text('{}\n')
    for name in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS', 'LSMS_NO_CACHE'):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(roots))
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'data'))
    obj = Country('Nigeria', preload_panel_ids=False)
    return country._OwnedWaveScope(
        obj, 'housing', 'fixture-start', country._wave_leaf_make_digest(common/'Makefile'),
        {'2010-11': country.cached_file_hash(script)}, {},
    )


@pytest.mark.parametrize('fault', (
    'none', 'unknown-visit', 'null-visit', 'null-household',
    'missing-household', 'missing-floor', 'empty-physical', 'added-t', 'mixed-foreign',
))
def test_owned_housing_physical_frame_requires_an_actual_known_visit(housing_scope, fault):
    import pandas as pd

    values = [('2011Q1', '1')]
    if fault == 'unknown-visit':
        values = [('2013Q1', '1')]
    elif fault == 'mixed-foreign':
        values.append(('2013Q1', '2'))
    elif fault == 'null-visit':
        values = [(None, '1')]
    elif fault == 'null-household':
        values = [('2011Q1', None)]
    idx = pd.MultiIndex.from_tuples(values, names=['t', 'i'])
    frame = pd.DataFrame({'Roof': 'Iron', 'Floor': 'Dirt'}, index=idx)
    if fault == 'missing-household':
        frame = frame.reset_index('i')
    elif fault == 'missing-floor':
        frame = frame.drop(columns='Floor')
    elif fault == 'empty-physical':
        frame = frame.iloc[:0]
    elif fault == 'added-t':
        frame = frame.reset_index('t')
    assert bool(housing_scope.valid_physical_frame(
        housing_scope.country['2010Q3'], frame)) is (fault == 'none')


def test_housing_siblings_cannot_substitute_a_new_descriptor(housing_scope):
    from contextlib import ExitStack

    scope = housing_scope
    pp = scope.country['2010Q3']
    ph = scope.country['2011Q1']
    with ExitStack() as held:
        scope.hold_shared_slots([pp.year, ph.year], held)
        slot = scope.slots[pp.wave_folder]
        slot.write_bytes(b'original')
        scope.record(pp, slot)
        first_path, first_file = scope.open_ordinary_sibling(pp, 'housing', held)
        assert first_path == slot and first_file.read() == b'original'
        artifact = scope.consumed(ph, 'housing', first_path, first_file)
        assert isinstance(artifact, country._OwnedWaveArtifact)
        assert artifact.opening_key == scope.opening_key
        assert artifact.folder == pp.wave_folder == ph.wave_folder
        assert artifact.identity == scope.retained[slot]
        replacement = slot.with_name('alternate')
        replacement.write_bytes(b'replaced')
        replacement.replace(slot)
        with slot.open('rb') as later:
            assert not scope.consumed(ph, 'housing', slot, later)
        assert scope.consumed(ph, 'housing', first_path, first_file)
        assert scope.open_ordinary_sibling(ph, 'housing', held) == (None, None)
        scope.record(ph, slot)
        assert scope.open_ordinary_sibling(ph, 'housing', held) == (None, None)
    assert not slot.parent.exists()


@pytest.fixture
def ordered_housing(tmp_path, monkeypatch, housing_scope):
    """Exact Country and Wave routing around a small invented local producer."""
    import pandas as pd
    from lsms_library import local_tools

    obj = housing_scope.country
    floor_wave = {
        '2010-11': '2011Q1', '2012-13': '2013Q1', '2015-16': '2015Q3',
        '2018-19': '2018Q3', '2023-24': '2024Q1',
    }
    scheme_path = obj.file_path / '_/data_scheme.yml'
    scheme = yaml.safe_load(scheme_path.read_text())
    scheme['Data Scheme'] = {'housing': scheme['Data Scheme']['housing']}
    scheme_path.write_text(yaml.safe_dump(scheme))
    scripts = {}
    for folder in floor_wave:
        local = obj.file_path / folder / '_'
        local.mkdir(parents=True, exist_ok=True)
        script = local / 'housing.py'
        shutil.copyfile(SOURCE / folder / '_/housing.py', script)
        (local / 'data_info.yml').write_text('{}\n')
        scripts[folder] = country.cached_file_hash(script)
    shutil.copyfile(SOURCE / '_/housing.py', obj.file_path / '_/housing.py')
    pair = housing_scope.make_digest, scripts
    # Leave Make identity/metadata checks covered above. No host Make or DVC
    # repository is needed for these ordinary serial orchestration tests.
    monkeypatch.setattr(Country, '_owned_wave_contract',
                        lambda self, table: pair if table == 'housing' else None)
    monkeypatch.setattr(Country, '_resolve_materialize_stages', lambda *args: [])
    monkeypatch.setattr(local_tools, '_warm_dvc_cache_for_feature', lambda *args, **kwargs: None)
    monkeypatch.setattr(country, '_REBUILD_HISTORY', {})
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    obj = Country('Nigeria', preload_panel_ids=False)
    started = []

    def local_leaf(script, retained, *_):
        folder = script.parent.parent.name
        started.append(folder)
        index = pd.MultiIndex.from_tuples([(floor_wave[folder], 'fixture')], names=['t', 'i'])
        data = pd.DataFrame({'Roof': ['Iron'], 'Floor': ['Cement']}, index=index)
        # The public write is the launched one (GH #2079 stamp); the handoff
        # holds the same bytes, as local_tools._publish_parquet links them.
        country.to_parquet(data, retained.parent.parent / retained.name, absolute_path=True)
        shutil.copyfile(retained.parent.parent / retained.name, retained)

    monkeypatch.setattr(country, '_run_retained_wave_leaf', local_leaf)
    prefix = ['2010Q3', '2013Q1', '2011Q1']
    ordered = prefix + [w for w in obj.waves if w not in prefix]
    cache = tmp_path / 'data/Nigeria/var/housing.parquet'
    return obj, ordered, cache, started


def test_owned_empty_does_not_run_later_primary_before_intervening_failure(
    ordered_housing, monkeypatch,
):
    obj, ordered, cache, started = ordered_housing

    def fault(_path, _country, table, wave=None, *, footer=None, physical_rows=None):
        if table == 'housing' and wave in ('2013Q1', '2011Q1'):
            assert footer is not None
            assert physical_rows == 1
            raise ValueError(wave)

    monkeypatch.setattr(country, '_replay_wave_stamp', fault)
    with pytest.raises(ValueError, match='^2013Q1$'):
        obj.housing(waves=ordered)
    assert started == ['2010-11', '2012-13']
    assert not cache.exists()


def test_unqualified_owned_empty_recovers_wave_row_in_order_without_stamping(
    ordered_housing, monkeypatch,
):
    from subprocess import CompletedProcess
    import pandas as pd

    obj, ordered, cache, _ = ordered_housing
    live = cache.parent.parent / '2010-11/_/housing.parquet'
    replaced = False
    legacy_targets = []

    def replace_owned_output(path, _country, table, wave=None, *, footer=None,
                             physical_rows=None):
        nonlocal replaced
        if replaced or table != 'housing' or wave != '2010Q3':
            return
        assert footer is not None
        assert physical_rows == 1
        held = Path(path)
        assert held.parent.parent / held.name == live
        index = pd.MultiIndex.from_tuples(
            [('2010Q3', 'fixture'), ('2011Q1', 'fixture')], names=['t', 'i'])
        frame = pd.DataFrame({'Roof': ['Iron', 'Iron'], 'Floor': ['Wood', 'Tile']}, index=index)
        country.to_parquet(frame, live, absolute_path=True)
        other = held.with_name('replacement.parquet')
        country.to_parquet(frame, other, absolute_path=True)
        other.replace(held)
        replaced = True

    def managed_make_noop(argv, **_):
        # GNU Make accepts the already present target without a recipe.
        assert argv[:2] == ['make', '-s'] and Path(argv[-1]) == live and live.is_file(), argv
        legacy_targets.append(Path(argv[-1]))
        return CompletedProcess(argv, 0, stderr=b'')

    monkeypatch.setattr(country, '_replay_wave_stamp', replace_owned_output)
    monkeypatch.setattr(country.subprocess, 'run', managed_make_noop)
    result = obj.housing(waves=ordered)
    assert list(result.index.get_level_values('t'))[:3] == ordered[:3]
    assert result.xs('2010Q3', level='t')['Floor'].tolist() == ['Wood']
    assert replaced and legacy_targets == [live]
    assert not cache.exists()
