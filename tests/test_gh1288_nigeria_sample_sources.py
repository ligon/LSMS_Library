"""Wave Sample pointer declarations. The actual sampling producer never reads data here."""

import ast
from copy import deepcopy
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root


NIGERIA = countries_root() / 'Nigeria'
WAVES = ('2010-11', '2012-13', '2015-16', '2018-19', '2023-24')
ROLES = ('pp', 'ph', 'pp_roster', 'ph_roster', 'pp_supplement', 'ph_supplement')


@pytest.fixture(scope='module')
def covers():
    spec = importlib.util.spec_from_file_location('_nigeria_1288_sample', NIGERIA / '_/nigeria.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.ROUND_COVERS


def script(wave):
    return NIGERIA / wave / '_/sample.py'


@pytest.mark.parametrize('wave', WAVES)
def test_sample_literals_resolve_to_the_registry_owned_sidecars(wave, covers):
    p = script(wave)
    tree = ast.parse(p.read_text())
    wave_nodes = [node for node in tree.body if isinstance(node, ast.Assign)
                  and isinstance(node.targets[0], ast.Name)
                  and node.targets[0].id == '_SAMPLE_WAVE']
    assert len(wave_nodes) == 1 and ast.literal_eval(wave_nodes[0].value) == wave
    refs = list(local_tools.scan_script_data_refs(p))
    raw_refs = [ref for ref in refs if ref.endswith('.dta')]
    expected = {f'../Data/{covers[wave][role]}' for role in ROLES if covers[wave].get(role)}
    assert set(raw_refs) == expected
    assert len(raw_refs) == len(expected) == (5 if wave == '2012-13' else 4)
    assert set(refs) == expected | {'sample.parquet'}
    for ref in raw_refs:
        beside = (p.parent / ref).resolve()
        from_data = (NIGERIA / wave / 'Data' / ref).resolve()
        assert beside == from_data and beside.is_relative_to(NIGERIA / wave / 'Data')
        assert beside.with_name(beside.name + '.dvc').is_file()


def run_script(wave, covers, monkeypatch, *, optimize=0, source=None, calls=None):
    p = script(wave)
    traced = [] if calls is None else calls
    frame = object()

    def sample_for_wave(folder):
        traced.append(('producer', folder))
        return frame

    def to_parquet(value, path, **kwargs):
        assert value is frame and not kwargs
        traced.append(('writer', path))

    monkeypatch.setattr(sys, 'path', sys.path.copy())
    monkeypatch.setitem(sys.modules, 'nigeria', SimpleNamespace(
        ROUND_COVERS=covers, sample_for_wave=sample_for_wave))
    monkeypatch.setattr(local_tools, 'to_parquet', to_parquet)
    exec(compile(p.read_text() if source is None else source, str(p), 'exec', optimize=optimize),
         {'__file__': str(p)})
    return traced


@pytest.mark.parametrize('wave', WAVES)
def test_guard_preserves_the_actual_builder_and_writer_call(wave, covers, monkeypatch):
    actual = deepcopy(covers)
    actual[wave]['geo'] = ('not-read-by-sample.dta', 'lat', 'lon')
    expected = deepcopy(actual)
    assert run_script(wave, actual, monkeypatch) == [('producer', wave), ('writer', 'sample.parquet')]
    assert actual == expected


@pytest.mark.parametrize('wave', WAVES)
@pytest.mark.parametrize('drift', ['own_role', 'missing_roster', 'new_supplement', 'bad_anchor'])
def test_role_drift_is_terminal_even_with_assertions_disabled(wave, drift, covers, monkeypatch):
    altered = deepcopy(covers)
    spec = altered[wave]
    source = None
    if drift == 'own_role':
        spec['pp'], spec['ph'] = spec['ph'], spec['pp']
    elif drift == 'missing_roster':
        del spec['ph_roster']
    elif drift == 'new_supplement':
        spec['ph_supplement'] = 'invented-extra.dta'
    else:
        good = f'../Data/{spec["pp"]}'
        source = script(wave).read_text().replace(repr(good), repr(good.removeprefix('../')), 1)
    calls = []
    with pytest.raises(RuntimeError, match='Sample source declaration differs from ROUND_COVERS'):
        run_script(wave, altered, monkeypatch, optimize=2, source=source, calls=calls)
    assert not calls


def test_w2_supplement_deletion_is_terminal(covers, monkeypatch):
    actual = deepcopy(covers)
    del actual['2012-13']['pp_supplement']
    calls = []
    with pytest.raises(RuntimeError, match='Sample source declaration differs from ROUND_COVERS'):
        run_script('2012-13', actual, monkeypatch, optimize=2, calls=calls)
    assert not calls
