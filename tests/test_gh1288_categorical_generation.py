"""Generated Org controls for a Country held across mapping edits."""
import os

import pandas as pd

from lsms_library import Country
from lsms_library import country as country_module


def _write(path, label):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        '#+name: Roof\n'
        '| Alternate Spelling | Preferred Label |\n'
        '| concrete slab      | ' + label + ' |\n',
        encoding='utf-8',
    )


def _set_config(tmp_path, monkeypatch):
    root = tmp_path / 'first'
    registry = root / 'Mali/_/data_scheme.yml'
    registry.parent.mkdir(parents=True)
    registry.write_text('Data Scheme: {}\n', encoding='utf-8')
    active = [root]
    monkeypatch.setattr(country_module, 'countries_root', lambda: active[0])
    return root, active


def _label(c):
    return c.categorical_mapping['Roof']['Preferred Label'].item()


def test_active_country_org_edit_refreshes_parsed_memo(tmp_path, monkeypatch):
    root, _ = _set_config(tmp_path, monkeypatch)
    p = root / 'Mali/_/categorical_mapping.org'
    ignored = root / '_/categorical_mapping.org'
    _write(p, 'Concrete')
    _write(ignored, 'ignored!')
    c = Country('Mali', preload_panel_ids=False)
    assert _label(c) == 'Concrete'
    old = c.categorical_mapping
    assert c.categorical_mapping is old
    _write(ignored, 'Ignored2')
    assert c.categorical_mapping is old
    stat = p.stat()
    _write(p, 'New-Cast')
    os.utime(p, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert (p.stat().st_size, p.stat().st_mtime_ns) == (stat.st_size, stat.st_mtime_ns)
    assert _label(c) == 'New-Cast'
    assert c.categorical_mapping is not old
    assert old['Roof']['Preferred Label'].item() == 'Concrete'


def test_directory_membership_parent_fallback_and_root_change(tmp_path, monkeypatch):
    root, active = _set_config(tmp_path, monkeypatch)
    parent = root / '_/categorical_mapping.org'
    country_level = root / 'Mali/_/categorical_mapping/roof.org'
    country_level.parent.mkdir(parents=True)
    _write(parent, 'parent label')
    c = Country('Mali', preload_panel_ids=False)
    assert _label(c) == 'parent label'
    _write(country_level, 'directory label')
    assert _label(c) == 'directory label'
    country_level.unlink()
    assert _label(c) == 'parent label'
    active[0] = tmp_path / 'second'
    _write(active[0] / 'Mali/_/categorical_mapping.org', 'different root')
    assert _label(c) == 'different root'
    m = c.categorical_mapping
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    assert c.categorical_mapping is m


def test_build_mapper_retains_current_categorical_capture(tmp_path, monkeypatch):
    root, _ = _set_config(tmp_path, monkeypatch)
    p = root / 'Mali/_/categorical_mapping.org'
    raw = pd.DataFrame({'Roof': ['concrete slab']})
    _write(p, 'Concrete')
    assert country_module._apply_build_categorical_mappings('Mali', raw.copy()).Roof.item() == 'Concrete'
    _write(p, 'New-Cast')
    assert country_module._apply_build_categorical_mappings('Mali', raw.copy()).Roof.item() == 'New-Cast'
    assert raw.Roof.item() == 'concrete slab'


def test_memo_parses_its_own_bytes_across_atomic_org_replacement(tmp_path, monkeypatch):
    root, _ = _set_config(tmp_path, monkeypatch)
    p = root / 'Mali/_/categorical_mapping.org'
    _write(p, 'Concrete')
    c = Country('Mali', preload_panel_ids=False)
    assert _label(c) == 'Concrete'
    _write(p, 'New-Cast')
    loader = country_module.load_categorical_level
    intervened = []

    def replace_during_parse(level, *args, **kwargs):
        if level != p.parent:
            return loader(level, *args, **kwargs)
        swap = p.with_suffix('.tmp')
        _write(swap, 'Alt-Roof')
        swap.replace(p)
        intervened.append(True)
        try:
            return loader(level, *args, **kwargs)
        finally:
            _write(swap, 'New-Cast')
            swap.replace(p)

    with monkeypatch.context() as m:
        m.setattr(country_module, 'load_categorical_level', replace_during_parse)
        observed = _label(c)
    assert intervened == [True]
    assert observed == _label(c) == _label(Country('Mali')) == 'New-Cast'
