"""Physical plot owners declare the same local factors their loader consumes."""

import ast
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root


ROOT = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Ethiopia'
OWNERS = ('2011-12', '2013-14', '2015-16', '2018-19')
NON_OWNER = '2021-22'
TABLE = 'plot_features'
FILE = 'ET_local_area_unit_conversion.dta'
REF = f'../Data/{FILE}'


def _source(wave):
    return ROOT / wave / 'Data' / FILE


def _script(wave):
    return ROOT / wave / '_' / f'{TABLE}.py'


def test_only_the_four_authorized_physical_scripts_declare_the_held_factors():
    authority = ast.parse((ROOT / '_/ethiopia.py').read_text())
    def literal(name):
        return ast.literal_eval(next(n.value for n in authority.body
            if isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name
                                                for t in n.targets)))
    assert literal('LOCAL_AREA_UNIT_FILE') == FILE
    assert literal('LOCAL_AREA_UNIT_WAVES') == OWNERS
    for wave in (*OWNERS, NON_OWNER):
        assert (REF in local_tools.scan_script_data_refs(_script(wave))) == (wave in OWNERS)
        assert _source(wave).with_suffix('.dta.dvc').is_file() == (wave in OWNERS)


def test_stock_private_make_collector_finds_the_same_four_owned_factor_sources(monkeypatch):
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(ROOT.parent))
    assert countries_root() == ROOT.parent
    c = Country('Ethiopia', preload_panel_ids=False)
    _, found = c._make_declared_inputs(TABLE, _with_sources=True)
    assert {p for p in found if p.name == FILE} == {_source(wave) for wave in OWNERS}


@pytest.mark.parametrize('wave', OWNERS)
@pytest.mark.parametrize('missing_owner, optimize', [(False, 2), (True, 0), (None, 0)])
def test_guard_checks_loader_authority_before_io(tmp_path, monkeypatch, wave, missing_owner, optimize):
    calls = []
    frame = pd.DataFrame({'value': [1]})
    factor_file = 'changed.dta' if missing_owner is False else FILE
    owners = () if missing_owner is True else OWNERS
    def read(path, *, convert_categoricals):
        assert convert_categoricals is False
        calls.append(path)
        return frame
    def produce(t, sect2, sect3, colmap, *, geovar):
        assert (t, sect2 is frame, sect3 is frame, geovar is frame) == (wave, True, True, True)
        assert 'area_est' in colmap
        calls.append('produce')
        return frame
    def write(df, path):
        assert df is frame
        calls.append(path)
    monkeypatch.setattr(local_tools, '_test_ethiopia_plot_builder', produce, raising=False)
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', write)
    # The fixture is the configured country file loaded by the real recipe.
    helper = tmp_path / '_/ethiopia.py'
    helper.parent.mkdir()
    helper.write_text(
        f'LOCAL_AREA_UNIT_FILE = {factor_file!r}\n'
        f'LOCAL_AREA_UNIT_WAVES = {owners!r}\n'
        'from lsms_library.local_tools import _test_ethiopia_plot_builder as plot_features_for_wave\n'
    )
    script = tmp_path / wave / '_/plot_features.py'
    script.parent.mkdir(parents=True)
    script.write_bytes(_script(wave).read_bytes())
    code = compile(script.read_bytes(), str(script), 'exec', optimize=optimize)
    if missing_owner is not None:
        with pytest.raises(RuntimeError, match='local area factor source declaration differs'):
            exec(code, {'__file__': str(script), '__name__': '__main__'})
        assert calls == []
    else:
        exec(code, {'__file__': str(script), '__name__': '__main__'})
        assert set(calls[:3]) == set(local_tools.scan_script_data_refs(script)) - {REF, TABLE+'.parquet'}
        assert calls[3:] == ['produce', TABLE+'.parquet']
