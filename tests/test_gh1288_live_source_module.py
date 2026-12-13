"""Declared source bytes, not timestamp bytecode, own live Country code."""
import importlib.util
import os
from pathlib import Path
import py_compile
import shutil

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root, data_root


PACKAGE = Path(local_tools.__file__).resolve().parent


def _replace_with_timestamp_bytecode(path, old, new):
    original = path.read_bytes()
    stat = path.stat()
    assert original.count(old) == 1 and len(old) == len(new)
    compiled = Path(py_compile.compile(
        str(path), doraise=True,
        invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP))
    assert compiled == Path(importlib.util.cache_from_source(str(path)))
    stale = compiled.read_bytes()
    path.write_bytes(original.replace(old, new, 1))
    os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert path.stat().st_size == stat.st_size
    assert path.stat().st_mtime_ns == stat.st_mtime_ns
    assert compiled.read_bytes() == stale
    return compiled, stale


def test_formatter_executes_current_equal_stat_source(tmp_path):
    path = tmp_path / 'mapping.py'
    path.write_bytes(b'def output(): return "old", __name__, __file__, __package__\n')
    a = local_tools.get_formatting_functions(path, 'formatting_demo')['output']
    compiled, stale = _replace_with_timestamp_bytecode(path, b'"old"', b'"new"')
    b = local_tools.get_formatting_functions(path, 'formatting_demo')['output']
    assert a() == ('old', 'formatting_demo', str(path), '')
    assert b() == ('new', 'formatting_demo', str(path), '')
    assert compiled.read_bytes() == stale


def test_stock_tanzania_wave_authority_executes_current_equal_stat_source(
        tmp_path, monkeypatch):
    cfg = tmp_path / 'countries' / 'Tanzania'
    (cfg / '_').mkdir(parents=True)
    owner = cfg / '_' / 'tanzania.py'
    shutil.copyfile(PACKAGE / 'countries/Tanzania/_/tanzania.py', owner)
    shutil.copyfile(PACKAGE / 'countries/Tanzania/_/data_scheme.yml', owner.with_name('data_scheme.yml'))
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(cfg.parent))
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path / 'managed'))
    countries_root.cache_clear()
    data_root.cache_clear()
    try:
        c = Country('Tanzania', preload_panel_ids=False)
        assert c.file_path == cfg
        assert c['2019-20'].wave_folder == '2019-20'
        compiled, stale = _replace_with_timestamp_bytecode(
            owner, b"'2019-20':'2019-20'", b"'2019-20':'2020-21'")
        # The changed destination is an invented marker in the private
        # projection, not an edit to Tanzania's actual wave definition.
        assert c['2019-20'].wave_folder == '2020-21'
        assert c['2020-21'].wave_folder == '2020-21'
        assert compiled.read_bytes() == stale
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()


def test_same_source_compiles_once_but_keeps_fresh_module_namespaces(tmp_path):
    script = tmp_path / 'mapping.py'
    script.write_text('state = []\ndef output():\n    state.append(1)\n    return __name__, len(state)\n')
    first = local_tools.get_formatting_functions(script, 'formatting_first')['output']
    second = local_tools.get_formatting_functions(script, 'formatting_second')['output']
    assert first() == ('formatting_first', 1)
    assert first() == ('formatting_first', 2)
    assert second() == ('formatting_second', 1)
