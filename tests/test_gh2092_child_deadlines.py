"""GH #2092: the Uganda Make tests' child deadlines keep headroom on a loaded runner.

Three tests launch a child interpreter that builds through real Make.  Each
child is finite, and each deadline sits between the headroom a loaded xdist
run needs and the 600 s per-test limit CI hands pytest-timeout.  Pure AST: no
child is launched here.
"""
from __future__ import annotations

import ast
from pathlib import Path

import pytest

TESTS = Path(__file__).resolve().parent
FILES = ('test_gh1288_uganda_income_inputs.py',
         'test_gh1288_uganda_2015_plot_features_named_source.py',
         'test_gh1288_uganda_seven_plot_wave_sources.py')
FLOOR, CEILING = 300, 600


def _deadlines(path):
    tree = ast.parse(path.read_text(encoding='utf-8'))
    constants = {t.id: node.value.value for node in tree.body
                 if isinstance(node, ast.Assign) and isinstance(node.value, ast.Constant)
                 for t in node.targets if isinstance(t, ast.Name)}
    found = []
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == 'run' and isinstance(node.func.value, ast.Name)
                and node.func.value.id == 'subprocess'):
            kw = {k.arg: k.value for k in node.keywords}
            value = kw.get('timeout')
            if isinstance(value, ast.Name):
                value = constants.get(value.id)
            elif isinstance(value, ast.Constant):
                value = value.value
            found.append(value)
    return found


@pytest.mark.parametrize('name', FILES)
def test_every_child_has_a_finite_deadline_with_headroom(name):
    deadlines = _deadlines(TESTS / name)
    assert deadlines, f'{name}: no subprocess.run found'
    for value in deadlines:
        assert isinstance(value, (int, float)), f'{name}: a child has no literal deadline'
        assert FLOOR <= value < CEILING, f'{name}: deadline {value} s'
