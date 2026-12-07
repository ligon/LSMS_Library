"""A declared Country fallback cannot publish early to the live cache."""
import subprocess
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, country, local_tools


TABLE = 'livestock'
WAVES = ['2010Q3', '2011Q1']
LEAF = """import sys
import pandas as pd
from lsms_library.local_tools import to_parquet
idx = pd.MultiIndex.from_tuples(
    [('2010Q3', '21', 'Goat'), ('2011Q1', '22', 'Goat')], names=['t', 'i', 'animal'])
answer = pd.DataFrame({'HeadCount': [3., 4.]}, index=idx)
target = sys.argv[2] if len(sys.argv) == 4 else '../var/livestock.parquet'
to_parquet(answer, target)
"""


def _fixture(tmp_path, monkeypatch, *, has_repo, source=LEAF, declared=True):
    cfg = tmp_path / 'countries'
    data = tmp_path / 'data'
    common = cfg / 'Nigeria' / '_'
    common.mkdir(parents=True)
    scheme = 'Country: Nigeria\nWaves: [2010Q3, 2011Q1]\n'
    if declared:
        scheme += 'Country Fallback Scripts: [livestock]\n'
    scheme += 'Data Scheme:\n  livestock:\n    index: (t,i,animal)\n    HeadCount: float\n'
    (common / 'data_scheme.yml').write_text(scheme)
    script = common / 'livestock.py'
    script.write_text(source)
    if has_repo:
        (cfg / '.dvc').mkdir()
        (cfg / '.dvc/config').write_text('[core]\n    no_scm = true\n')
    for wave in WAVES:
        folder = cfg / 'Nigeria' / wave / '_'
        folder.mkdir(parents=True)
        (folder / 'data_info.yml').write_text('{}\n')
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(cfg))
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_DATA_ROOT', str(data))
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.setattr(local_tools, '_warm_dvc_cache_for_feature', lambda *a, **kw: None)
    live = data / 'Nigeria' / 'var' / 'livestock.parquet'
    live.parent.mkdir(parents=True)
    old = pd.DataFrame({'HeadCount': [9.]}, index=pd.MultiIndex.from_tuples(
        [('2010Q3', '21', 'Goat')], names=['t', 'i', 'animal']))
    local_tools.to_parquet(old, live, absolute_path=True, cache_hash='rejected', cache_waves=WAVES)
    return script, live


def _call():
    return Country('Nigeria', preload_panel_ids=False).livestock()


def _snapshot(path):
    if not path.exists():
        return None
    st = path.stat()
    return path.read_bytes(), st.st_ino, st.st_mtime_ns


@pytest.mark.parametrize('has_repo', [False, True])
def test_owned_child_keeps_the_incumbent_until_the_ordinary_stamp(tmp_path, monkeypatch, has_repo):
    script, live = _fixture(tmp_path, monkeypatch, has_repo=has_repo)
    incumbent = _snapshot(live)
    real_run = subprocess.run
    selected = []

    def track(args, *a, **kw):
        if len(args) >= 2 and str(args[1]) == str(script):
            assert _snapshot(live) == incumbent
            result = real_run(args, *a, **kw)
            assert _snapshot(live) == incumbent
            assert args[2] == '--lsms-country-script-output'
            selected.append(Path(args[3]))
            assert selected[0].is_file()
            return result
        return real_run(args, *a, **kw)

    monkeypatch.setattr(country.subprocess, 'run', track)
    assert _call().HeadCount.tolist() == [3, 4]
    assert len(selected) == 1 and not selected[0].parent.exists()
    assert local_tools.read_parquet_cache_waves(live) == WAVES
    assert _snapshot(live) != incumbent


@pytest.mark.parametrize('child', ['pass\n', 'raise SystemExit(7)\n'])
def test_failed_or_no_output_child_cannot_borrow_the_incumbent(tmp_path, monkeypatch, child):
    _, live = _fixture(tmp_path, monkeypatch, has_repo=True, source=child)
    incumbent = _snapshot(live)
    if child.startswith('pass'):
        with pytest.raises(RuntimeError, match='did not write its own output'):
            _call()
    else:
        with pytest.raises(subprocess.CalledProcessError) as error:
            _call()
        assert error.value.returncode == 7
    assert _snapshot(live) == incumbent
    assert not list(live.parent.glob('.lsms-country-script-*'))


def test_undeclared_country_script_keeps_legacy_destination(tmp_path, monkeypatch):
    script, live = _fixture(tmp_path, monkeypatch, has_repo=True, declared=False)
    real_run = subprocess.run
    callbacks = []

    def track(args, *a, **kw):
        built = real_run(args, *a, **kw)
        if len(args) == 2 and str(args[1]) == str(script):
            callbacks.append(live.is_file())
        return built

    monkeypatch.setattr(country.subprocess, 'run', track)
    assert _call().HeadCount.tolist() == [3, 4]
    assert callbacks == [True]


def test_country_script_argument_is_opt_in(tmp_path):
    from lsms_library.local_tools import country_script_output
    canonical = '../var/livestock.parquet'
    flag = '--lsms-country-script-output'
    slot = tmp_path / '.lsms-country-script-example' / 'livestock.parquet'
    assert country_script_output(canonical, ['producer']) == canonical
    assert country_script_output(canonical, ['producer', flag, str(slot)]) == str(slot)
    with pytest.raises(ValueError, match='requires exactly one destination'):
        country_script_output(canonical, ['producer', flag])
    with pytest.raises(ValueError, match='Invalid'):
        country_script_output(canonical, ['producer', flag, str(tmp_path / slot.name)])
