"""Exact ordinary Niger plot-input leaves, not compiler or science changes."""
import ast
from pathlib import Path
from types import SimpleNamespace

import pytest

from lsms_library.country import _OwnedWaveScope
from lsms_library.yaml_utils import load_yaml


ROOT = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Niger'
WAVES = ('2011-12', '2014-15', '2018-19', '2021-22')
SHARED = {'niger_i': 'i', **{name: name for name in (
    '_input_maps', '_input_labels', '_unit_labels', '_finish_plot_inputs')}}
EARLY = {name: name for name in ('_crop_maps', '_crop_labels', '_ecvma_input_observations')}
MODERN = {name: name for name in ('_seed_crop_labels', 'ehcvm_parcel_plot_inputs',
                                  'ehcvm_plot_inputs_with_parcels')}
EXTRA = {'2011-12': ('ecvma_2011_input_rulings', 'check_ecvma_2011_input_rulings', 'withhold_ecvma_2011_answers'),
         '2021-22': ('_na_exact',)}


@pytest.mark.parametrize('wave', WAVES)
def test_stock_plot_input_binds_only_the_configured_country_operands(wave):
    source = ROOT / wave / '_/plot_inputs.py'
    tree = ast.parse(source.read_bytes())
    assert not any(isinstance(node, ast.ImportFrom) and node.module == 'niger'
                   for node in ast.walk(tree))
    bindings = [node for node in tree.body if isinstance(node, ast.Assign)
                and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name)]
    country = next(node.value for node in bindings if node.targets[0].id == '_country')
    expected = "get_formatting_functions(Path(__file__).absolute().parents[2] / '_' / 'niger.py', 'niger')"
    assert ast.dump(country) == ast.dump(ast.parse(expected, mode='eval').body)
    aliases = {node.targets[0].id: ast.literal_eval(node.value.slice) for node in bindings
               if isinstance(node.value, ast.Subscript) and isinstance(node.value.value, ast.Name)
               and node.value.value.id == '_country'}
    extra = {name: name for name in EXTRA.get(wave, ())}
    assert aliases == SHARED | (EARLY if wave in WAVES[:2] else MODERN) | extra
    writers = [node for node in ast.walk(tree) if isinstance(node, ast.Call)
               and isinstance(node.func, ast.Name) and node.func.id == 'to_parquet']
    assert len(writers) == 1 and ast.literal_eval(writers[0].args[1]) == 'plot_inputs.parquet'


@pytest.fixture
def enrollment(tmp_path, monkeypatch):
    with (ROOT / '_/data_scheme.yml').open() as source:
        tables = load_yaml(source)['Independent Wave Leaves']
    entry = tables['plot_inputs']
    assert set(entry['scripts']) == set(WAVES)
    assert set(entry) == {'make', 'scripts'}
    assert entry['make'] == tables['plot_features']['make']
    for key in ('MAKEFILES', 'MAKEFLAGS', 'GNUMAKEFLAGS', 'MFLAGS'):
        monkeypatch.delenv(key, raising=False)
    make = tmp_path / '_/Makefile'
    make.parent.mkdir()
    make.write_bytes((ROOT / '_/Makefile').read_bytes())
    scope = _OwnedWaveScope(SimpleNamespace(file_path=tmp_path), 'plot_inputs', 'fixture-key',
                            entry['make'], entry['scripts'], {})
    assert b'../%/_/plot_inputs.parquet: ../%/_/plot_inputs.py niger.py categorical_mapping.org\n' in make.read_bytes()
    assert b'\t(cd $(@D) && python plot_inputs.py)\n' in make.read_bytes()
    return scope, make


@pytest.mark.parametrize('wave', WAVES)
def test_plot_input_recipe_pin_is_the_real_physical_leaf(enrollment, wave):
    scope, _ = enrollment
    visit = SimpleNamespace(country=scope.country, wave_folder=wave)
    script = ROOT / wave / '_/plot_inputs.py'
    assert scope.admits(visit, 'plot_inputs', script)
    assert not scope.admits(visit, 'plot_inputs', ROOT / '_/plot_inputs.py')
    assert not scope.admits(visit, 'plot_features', script)


@pytest.mark.parametrize('changed', ['make', 'leaf', 'inherited'])
def test_plot_input_pin_does_not_adopt_another_supplier(enrollment, changed, tmp_path, monkeypatch):
    scope, make = enrollment
    visit = SimpleNamespace(country=scope.country, wave_folder=WAVES[1])
    script = ROOT / visit.wave_folder / '_/plot_inputs.py'
    assert scope.admits(visit, 'plot_inputs', script)
    if changed == 'make':
        prior = make.read_bytes()
        assert b'python plot_inputs.py' in prior
        make.write_bytes(prior.replace(b'python plot_inputs.py', b'python -B plot_inputs.py'))
    elif changed == 'leaf':
        candidate = tmp_path / script.name
        candidate.write_bytes(script.read_bytes() + b'\n# outside reviewed digest\n')
        script = candidate
    else:
        monkeypatch.setenv('MAKEFILES', str(tmp_path / 'include.mk'))
    assert not scope.admits(visit, 'plot_inputs', script)
