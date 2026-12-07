"""Restricted 2016 reader uses held bytes without constructing the DVC index."""
import ast
import io
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Malawi/2016-17/_'


def reader(namespace, script):
    # Isolate the real reader call from this executable script's top-level builds.
    tree = ast.parse(script.read_text())
    if script.stem == 'plot_inputs':
        node, = [n for n in tree.body if isinstance(n, ast.Assign)
                 and any(isinstance(t, ast.Name) and t.id == 'd_xs' for t in n.targets)]
        assert node.value.func.id == 'read_module_d_columns'
        assert node.value.args[1].id == '_D_USECOLS'
        code = compile(ast.Expression(node.value), str(script), 'eval')

        def bound(path, columns):
            # Use a disposable mirror of the driver's logical source path.
            return eval(code, dict(Path=Path, _D_USECOLS=columns,
                                   __file__=str(namespace['_COUNTRIES_DIR'] /
                                                'Malawi/2016-17/_/plot_inputs.py'),
                                   read_module_d_columns=namespace['read_module_d_columns']))

        return bound
    node = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == '_read_usecols')
    exec(compile(ast.Module(body=[node], type_ignores=[]), str(script), 'exec'), namespace)
    return namespace['_read_usecols']


@pytest.mark.parametrize('script_name', ['plot_inputs', 'plot_features'])
@pytest.mark.parametrize('cached', [True, False])
@pytest.mark.parametrize('decoder_failure', [False, True])
def test_restricted_reader_bytes_options_and_cleanup(tmp_path, monkeypatch, cached, decoder_failure, script_name):
    import os
    import tempfile
    import pyreadstat
    from lsms_library import local_tools
    from lsms_library.countries.Malawi._.malawi import read_module_d_columns
    payload = b'invented source bytes, including \xff'
    blob = tmp_path / 'blob'
    blob.write_bytes(payload)
    calls = []
    temporary = []
    columns = ['case_id', 'ag_d21'] if script_name == 'plot_features' else ['case_id', 'ag_d39d']
    expected = object()
    failure = ValueError('invented decoder failure')

    def ensure(path):
        calls.append(('ensure', path))

    def resolve(path):
        calls.append(('resolve', path))
        return blob if cached else None

    def dvc_open(path):
        assert not cached, 'cached source must not construct the DVC index'
        calls.append(('dvc', path))
        return io.BytesIO(payload)

    def decode(path, **kwargs):
        temporary.append(Path(path))
        assert Path(path).read_bytes() == payload
        if kwargs == {'metadataonly': True}:
            assert script_name == 'plot_inputs'
            return None, SimpleNamespace(column_names=columns)
        assert kwargs == {'usecols': columns, 'apply_value_formats': False}
        if decoder_failure:
            raise failure
        return expected, object()

    namespace = dict(os=os, tempfile=tempfile, _ensure_dvc_pulled=ensure,
                     _dvc_cache_path=resolve, _COUNTRIES_DIR=tmp_path,
                     _dvc_working_directory=lambda _: nullcontext(),
                     DVCFS=SimpleNamespace(open=dvc_open),
                     pyreadstat=SimpleNamespace(read_dta=decode),
                     read_module_d_columns=read_module_d_columns)
    for name in ('_ensure_dvc_pulled', '_dvc_cache_path', '_COUNTRIES_DIR', '_dvc_working_directory', 'DVCFS'):
        monkeypatch.setattr(local_tools, name, namespace[name])
    monkeypatch.setattr(pyreadstat, 'read_dta', decode)
    fn = reader(namespace, SCRIPTS / (script_name + '.py'))
    relative = 'Malawi/2016-17/Data/Cross_Sectional/ag_mod_d.dta'
    if decoder_failure:
        with pytest.raises(ValueError) as exc:
            fn(relative, columns)
        assert exc.value is failure
    else:
        assert fn(relative, columns) is expected
    assert [c[0] for c in calls] == ['ensure', 'resolve'] + ([] if cached else ['dvc'])
    declared = str(tmp_path / relative) if script_name == 'plot_inputs' else relative
    assert calls[:2] == [('ensure', declared), ('resolve', declared)]
    if not cached:
        assert calls[-1] == ('dvc', relative)
    assert len(temporary) == (2 if script_name == 'plot_inputs' else 1)
    assert len(set(temporary)) == 1 and not temporary[0].exists()
    assert blob.read_bytes() == payload


def test_historical_d_source_binds_wave_country_and_strict_make(monkeypatch):
    from lsms_library import country as module
    from lsms_library import local_tools

    c = module.Country('Malawi', preload_panel_ids=False)
    wave = c['2016-17']
    script = wave.file_path / '_/plot_inputs.py'
    source = wave.file_path / 'Data/Cross_Sectional/ag_mod_d.dta'
    assert source.with_suffix('.dta.dvc').is_file()
    assert '../Data/Cross_Sectional/ag_mod_d.dta' in local_tools.scan_script_data_refs(script)
    _, strict_sources = c._make_declared_inputs('plot_inputs', _with_sources=True)
    assert source in strict_sources
    assert not any(p.name == 'ag_mod_d.dta' and '/_/Malawi/' in str(p) for p in strict_sources)

    real_fingerprint = module.source_fingerprint
    variation = ''

    def fingerprint(path):
        result = real_fingerprint(path)
        return result + variation if Path(path) == source else result

    monkeypatch.setattr(module, 'source_fingerprint', fingerprint)

    def keys():
        return (c['2016-17']._input_hash('plot_inputs'),
                c._table_cache_hash('plot_inputs', c.waves),
                c['2019-20']._input_hash('plot_inputs'))

    before = keys()
    variation = '-invented-other-digest'
    after = keys()
    assert all(key is not None for key in before + after)
    assert before[0] != after[0] and before[1] != after[1]
    assert before[2] == after[2]
