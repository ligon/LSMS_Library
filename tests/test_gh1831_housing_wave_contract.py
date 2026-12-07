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
