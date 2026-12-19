"""The older factor-owning Ethiopia plot leaves use their declared helper."""
import ast
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Ethiopia'


@pytest.mark.parametrize('wave', ('2011-12', '2013-14', '2015-16', '2018-19'))
def test_factor_owning_recipe_uses_declared_helper(wave):
    tree = ast.parse((ROOT / wave / '_/plot_features.py').read_bytes())
    assert not any(isinstance(n, ast.ImportFrom) and n.module == 'ethiopia'
                   for n in ast.walk(tree)), 'ESS plot recipe still imports its helper by name'
    assert any(isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
               and n.func.id == '_exec_declared_source_module' for n in ast.walk(tree))
