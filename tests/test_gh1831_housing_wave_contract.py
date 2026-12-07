"""Review the explicitly paired housing Wave build boundary using public config."""
from pathlib import Path
import shutil
import sys

import pytest
import yaml

from lsms_library import Country, country


SOURCE = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Nigeria'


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
