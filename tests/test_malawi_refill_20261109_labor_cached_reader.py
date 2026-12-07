"""Inert-byte controls for the real 2016 Malawi labor restricted reader.

Exercise path, two-stage column selection and cleanup without survey data
or a real decoder. Never execute the top-level wave script.
"""
import ast
import io
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest


SCRIPT = (Path(__file__).resolve().parents[1]
          / 'lsms_library/countries/Malawi/2016-17/_/plot_labor.py')
SOURCE = 'Malawi/2016-17/Data/Cross_Sectional/ag_mod_d.dta'


def _actual_driver_read(root, requested, reader):
    tree = ast.parse(SCRIPT.read_text())
    assigned = {n.targets[0].id: n.value for n in tree.body
                if isinstance(n, ast.Assign) and isinstance(n.targets[0], ast.Name)}
    node = assigned['d_xs']
    assert node.func.id == 'read_module_d_columns'
    expression = compile(ast.Expression(node), str(SCRIPT), 'eval')
    return eval(expression, dict(Path=Path, read_module_d_columns=reader,
                                 D_XS_SOURCE=ast.literal_eval(assigned['D_XS_SOURCE']),
                                 _D_LABOR_COLS=requested,
                                 __file__=str(root / 'Malawi/2016-17/_/plot_labor.py')))


@pytest.mark.parametrize('cached', [True, False])
@pytest.mark.parametrize('failure_stage', [None, 'metadata', 'columns'])
def test_labor_cached_or_fallback_bytes_two_decodes_and_cleanup(
        tmp_path, monkeypatch, cached, failure_stage):
    import pyreadstat
    from lsms_library import local_tools
    from lsms_library.countries.Malawi._.malawi import read_module_d_columns
    payload = b'invented non-Stata bytes\x00\xff'
    blob = tmp_path / 'inert-blob'
    blob.write_bytes(payload)
    requested = ['ag_d42c1', 'absent', 'case_id', 'ag_d42b1']
    available = ['case_id', 'ag_d42b1', 'ag_d42c1']
    expected_columns = ['ag_d42c1', 'case_id', 'ag_d42b1']
    calls = []
    decode_calls = []
    temporary_paths = []
    expected = object()
    failure = ValueError('invented ' + str(failure_stage) + ' failure')

    def ensure(path):
        assert path == str(tmp_path / SOURCE)
        calls.append('ensure')

    def resolve(path):
        assert path == str(tmp_path / SOURCE)
        calls.append('resolve')
        return blob if cached else None

    @contextmanager
    def dvc_directory(path):
        assert not cached, 'held blob must bypass DVC directory/index setup'
        assert path == tmp_path
        calls.append('dvc_enter')
        try:
            yield
        finally:
            calls.append('dvc_exit')

    def dvc_open(path):
        assert not cached, 'held blob must bypass DVCFS.open'
        assert path == SOURCE
        calls.append('dvc_open')
        return io.BytesIO(payload)

    def decode(path, **kwargs):
        p = Path(path)
        temporary_paths.append(p)
        assert p != blob and p.suffix == '.dta'
        assert p.read_bytes() == payload
        decode_calls.append(kwargs)
        if len(decode_calls) == 1:
            assert kwargs == {'metadataonly': True}
            if failure_stage == 'metadata':
                raise failure
            return object(), SimpleNamespace(column_names=available)
        assert len(decode_calls) == 2
        assert kwargs == {'usecols': expected_columns, 'apply_value_formats': False}
        if failure_stage == 'columns':
            raise failure
        return expected, object()

    monkeypatch.setattr(local_tools, '_ensure_dvc_pulled', ensure)
    monkeypatch.setattr(local_tools, '_dvc_cache_path', resolve)
    monkeypatch.setattr(local_tools, '_COUNTRIES_DIR', tmp_path)
    monkeypatch.setattr(local_tools, '_dvc_working_directory', dvc_directory)
    monkeypatch.setattr(local_tools, 'DVCFS', SimpleNamespace(open=dvc_open))
    monkeypatch.setattr(pyreadstat, 'read_dta', decode)
    if failure_stage is not None:
        with pytest.raises(ValueError) as caught:
            _actual_driver_read(tmp_path, requested, read_module_d_columns)
        assert caught.value is failure
    else:
        assert _actual_driver_read(tmp_path, requested, read_module_d_columns) is expected

    assert calls == ['ensure', 'resolve'] + (
        [] if cached else ['dvc_enter', 'dvc_open', 'dvc_exit'])
    assert len(decode_calls) == (1 if failure_stage == 'metadata' else 2)
    assert len(set(temporary_paths)) == 1
    assert all(not p.exists() for p in temporary_paths)
    assert blob.read_bytes() == payload
    assert requested == ['ag_d42c1', 'absent', 'case_id', 'ag_d42b1']
