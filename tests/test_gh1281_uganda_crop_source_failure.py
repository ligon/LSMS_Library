"""A declared Uganda crop input cannot disappear behind a successful Wave."""
import ast
import runpy
from pathlib import Path
import sys

import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.countries.Uganda._ import uganda


COUNTRY = Path(uganda.__file__).resolve().parent.parent
WAVES = ('2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20')
ROLES = ('df5a', 'df5b', 'df4a', 'df4b')


def read_paths(script):
    declared = {
        n.targets[0].id: ast.literal_eval(n.value.args[0])
        for n in ast.parse(script.read_text()).body
        if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name)
        and n.targets[0].id in ROLES and isinstance(n.value, ast.Call)
        and isinstance(n.value.func, ast.Name)
        and n.value.func.id in ('get_dataframe', '_try')
    }
    assert tuple(declared) == ROLES
    return declared


@pytest.mark.parametrize("wave", WAVES)
@pytest.mark.parametrize(("role","error"), [("df5b", FileNotFoundError), ("df4b", ValueError)])
def test_declared_wave_read_failure_is_never_none(wave, role, error, monkeypatch):
    script = COUNTRY / wave / "_/crop_production.py"
    paths = read_paths(script)
    assert all((script.parent / value).with_suffix(".dta.dvc").is_file()
               for value in paths.values())
    reads = []
    stopped = error(paths[role])

    def read(path, *, convert_categoricals):
        assert not convert_categoricals
        reads.append(path)
        if path == paths[role]:
            raise stopped
        return pd.DataFrame()

    def post_read(*args, **kwargs):
        pytest.fail("an incomplete read must not reach aggregation or publication")

    monkeypatch.setitem(sys.modules, 'uganda', uganda)
    monkeypatch.setattr(uganda, 'crop_production_for_wave', post_read)
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', post_read)
    with pytest.raises(error) as exc:
        runpy.run_path(str(script))
    assert exc.value is stopped
    assert reads == list(paths.values())[:ROLES.index(role)+1]
