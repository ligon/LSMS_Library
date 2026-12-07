"""A declared Country fallback cannot publish early to the live cache."""
import shlex
import subprocess
import sys
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import Country, country, local_tools, _country_publication


TABLE = 'livestock'
WAVES = ['2010Q3', '2011Q1']
LEAF = """# LSMS_COUNTRY_FALLBACK: owned-output-v1
import sys
import pandas as pd
from lsms_library.local_tools import to_parquet
idx = pd.MultiIndex.from_tuples(
    [('2010Q3', '21', 'Goat'), ('2011Q1', '22', 'Goat')], names=['t', 'i', 'animal'])
answer = pd.DataFrame({'HeadCount': [3., 4.]}, index=idx)
target = sys.argv[2] if len(sys.argv) == 3 else '../var/livestock.parquet'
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


def _forbid_guard(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail('not an eligible cooperative Country publisher')
    monkeypatch.setattr(_country_publication, 'publish', forbidden)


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
    guarded = []
    publish = _country_publication.publish

    def record(candidate, target, **kwargs):
        assert target == live and candidate != live
        assert local_tools.read_parquet_cache_waves(candidate) == WAVES
        assert kwargs['completed_waves'] == WAVES
        assert _snapshot(live) == incumbent
        guarded.append(True)
        return publish(candidate, target, **kwargs)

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
    monkeypatch.setattr(_country_publication, 'publish', record)
    assert _call().HeadCount.tolist() == [3, 4]
    assert guarded == ([True] if _country_publication.supports_cooperative_publication() else [])
    assert len(selected) == 1 and not selected[0].parent.exists()
    assert local_tools.read_parquet_cache_waves(live) == WAVES
    assert _snapshot(live) != incumbent


@pytest.mark.parametrize('child', ['pass\n', 'raise SystemExit(7)\n'])
def test_failed_or_no_output_child_cannot_borrow_the_incumbent(tmp_path, monkeypatch, child):
    _, live = _fixture(tmp_path, monkeypatch, has_repo=True, source='# LSMS_COUNTRY_FALLBACK: owned-output-v1\n' + child)
    incumbent = _snapshot(live)
    _forbid_guard(monkeypatch)
    if child.startswith('pass'):
        with pytest.raises(RuntimeError, match='did not write its own output'):
            _call()
    else:
        with pytest.raises(subprocess.CalledProcessError) as error:
            _call()
        assert error.value.returncode == 7
    assert _snapshot(live) == incumbent
    assert not list(live.parent.glob('.lsms-country-script-*'))


@pytest.mark.parametrize('scalar_mark', [False, True], ids=['unmarked', 'malformed-scalar'])
def test_undeclared_country_script_keeps_legacy_destination(tmp_path, monkeypatch, scalar_mark):
    script, live = _fixture(tmp_path, monkeypatch, has_repo=True, declared=False)
    if scalar_mark:
        scheme = script.with_name('data_scheme.yml')
        scheme.write_text('Country Fallback Scripts: livestock\n' + scheme.read_text())
    _forbid_guard(monkeypatch)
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


def test_a_stale_declaration_does_not_execute_an_unmarked_script(tmp_path, monkeypatch):
    _, live = _fixture(tmp_path, monkeypatch, has_repo=False,
                       source=LEAF.replace('# LSMS_COUNTRY_FALLBACK: owned-output-v1\n', ''))
    incumbent = _snapshot(live)
    _forbid_guard(monkeypatch)
    with pytest.raises(RuntimeError, match='has not opted into private output'):
        _call()
    assert _snapshot(live) == incumbent


@pytest.mark.parametrize('full_lookup_error', [False, True])
def test_a_configured_subset_keeps_legacy_fallback(tmp_path, monkeypatch, full_lookup_error):
    script, live = _fixture(tmp_path, monkeypatch, has_repo=True)
    real_run = subprocess.run
    callbacks = []
    lookups = []

    def stage_lookup(self, table, waves):
        assert table == TABLE
        lookups.append(list(waves))
        if waves == WAVES:
            if full_lookup_error:
                raise country.DvcException('injected unavailable configured Repo stage')
            return []  # real resolver's all-or-none response
        if waves == WAVES[:1]:
            return [object()]
        return []

    def track(args, *a, **kw):
        built = real_run(args, *a, **kw)
        if len(args) >= 2 and str(args[1]) == str(script):
            callbacks.append(args[2:])
        return built

    monkeypatch.setattr(country.Country, '_resolve_materialize_stages', stage_lookup)
    _forbid_guard(monkeypatch)
    monkeypatch.setattr(country.subprocess, 'run', track)
    assert _call().HeadCount.tolist() == [3, 4]
    assert lookups == [WAVES, WAVES[:1]]
    assert callbacks == [[]]  # legacy selected live target, not private protocol
    assert live.is_file()


def test_custom_make_without_standalone_declaration_keeps_its_route(tmp_path, monkeypatch):
    script, live = _fixture(tmp_path, monkeypatch, has_repo=True, declared=False)
    _forbid_guard(monkeypatch)
    # A genuine explicit custom target, not the standalone script with a name match.
    custom = script.with_name('custom.py')
    custom.write_text(LEAF.replace('[3., 4.]', '[13., 14.]'))
    script.with_name('Makefile').write_text(f'{live}:\n\t{shlex.quote(sys.executable)} custom.py\n')
    assert _call().HeadCount.tolist() == [13, 14]
    assert local_tools.read_parquet_cache_waves(live) == WAVES


@pytest.mark.parametrize('mode', ['no-cache', 'unselected-platform'])
def test_owned_result_preserves_explicit_bypass(tmp_path, monkeypatch, mode):
    _, live = _fixture(tmp_path, monkeypatch, has_repo=True)
    assert _call().HeadCount.tolist() == [3, 4]
    prior = _snapshot(live)
    # A stale seed keeps the platform control on the producer path; no-cache
    # should instead deliberately overwrite a valid wider incumbent.
    if mode == 'no-cache':
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
    else:
        assert local_tools.stamp_parquet_hash(live, 'rejected', cache_waves=WAVES)
        monkeypatch.setattr(_country_publication, 'supports_cooperative_publication', lambda: False)
    _forbid_guard(monkeypatch)
    result = Country('Nigeria', preload_panel_ids=False).livestock(waves=WAVES[:1])
    assert result.HeadCount.tolist() == [3]
    assert local_tools.read_parquet_cache_waves(live) == (WAVES[:1] if mode == 'no-cache' else WAVES)
    assert _snapshot(live) != prior


def test_owned_country_fallback_does_not_guard_after_an_opaque_wave_legacy_attempt(tmp_path, monkeypatch):
    # This custom PH Wave getter cannot prove emptiness. Its ordinary Wave
    # fallback executes the Country script at the legacy live destination,
    # and then discards that PP-only payload for the requested PH wave.
    pp_only = LEAF.replace("('2010Q3', '21', 'Goat'), ('2011Q1', '22', 'Goat')",
                           "('2010Q3', '21', 'Goat')").replace('[3., 4.]', '[3.]')
    script, live = _fixture(tmp_path, monkeypatch, has_repo=True, source=pp_only)
    u = Country('Nigeria', preload_panel_ids=False)
    ph = WAVES[1:]
    (u[ph[0]].file_path / '_/data_info.yml').write_text('livestock: {}\n')
    grab_data = country.Wave.grab_data
    run = subprocess.run
    calls = []

    def custom(wave, name, *, _with_origin=False):
        if wave.year == ph[0] and name == TABLE:
            empty = pd.DataFrame()
            return (empty, 'missing') if _with_origin else empty
        return grab_data(wave, name, _with_origin=_with_origin)

    def track(args, *a, **kw):
        if not isinstance(args, str) and len(args) >= 2 and str(args[1]) == str(script):
            before = _snapshot(live)
            completed = run(args, *a, **kw)
            if len(args) == 2:
                calls.append('legacy-wave-live')
                assert before != _snapshot(live)
                assert local_tools.read_parquet_cache_hash(live) is None
            else:
                calls.append('owned-country-private')
                assert args[2] == '--lsms-country-script-output' and Path(args[3]).is_file()
                assert before == _snapshot(live)
            return completed
        return run(args, *a, **kw)

    monkeypatch.setattr(country.Wave, 'grab_data', custom)
    monkeypatch.setattr(country.subprocess, 'run', track)
    _forbid_guard(monkeypatch)
    assert u.livestock(waves=ph).empty
    assert calls == ['legacy-wave-live', 'owned-country-private']
    assert local_tools.read_parquet_cache_hash(live) == u._table_cache_hash(TABLE, ph)
    assert local_tools.read_parquet_cache_waves(live) == WAVES  # old rejected cache supplied PP union
    assert Country('Nigeria', preload_panel_ids=False).livestock(waves=ph).empty
    assert calls == ['legacy-wave-live', 'owned-country-private']
