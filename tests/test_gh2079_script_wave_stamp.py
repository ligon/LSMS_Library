"""GH #2079 (ruling 2026-12-20): a direct Wave read cannot serve a script-path
wave parquet that does not prove its current inputs.

Every launch of a wave script hands the child the key its parent computed
(``_LSMS_WAVE_STAMP``); ``to_parquet`` writes it into the footer
(``lsms_wave_stamp``) for exactly the target it names.  The script-path read
gate serves a candidate only when that stamp names the visit's current
``_script_wave_key``; otherwise it refuses, forces Make (``-B``) and checks the
same opened file again after the build.  Config-only: no source data is read.
The producers are test doubles of ``_build_wave_script_target`` that write
in-process through ``to_parquet``, inside the launch scope ``grab_data`` sets.
"""
import json
import os
import shutil
import subprocess
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import country as C
from lsms_library import local_tools as LT
from lsms_library.paths import data_root


@pytest.fixture
def root(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.delenv(LT._WAVE_STAMP_ENV, raising=False)
    monkeypatch.setattr(C, '_WAVE_STAMP_BUILT', set())
    C._WAVE_GATE_REFUSAL.set(None)
    data_root.cache_clear()
    yield tmp_path
    data_root.cache_clear()


def _frame(visits, value):
    idx = pd.MultiIndex.from_tuples([(v, f'hh{k}') for k, v in enumerate(visits)], names=['t', 'i'])
    return pd.DataFrame({'x': [float(value)] * len(visits)}, index=idx)


def _write(path, visits, value, **kwargs):
    path.parent.mkdir(parents=True, exist_ok=True)
    LT.to_parquet(_frame(visits, value), path, absolute_path=True, **kwargs)


def _stamp(path):
    return LT._CountryCacheFooter(open(path, 'rb'))._wave_stamp()


# The cells the brief names: Mali and Niger 2014-15 people_last7days (the
# issue's own reproduction), Uganda plot_features (#1931), a Nigeria round
# and a Tanzania 2008-15 round (both multi-visit folders).
CELLS = [('Mali', '2014-15', 'people_last7days'),
         ('Niger', '2014-15', 'people_last7days'),
         ('Uganda', '2019-20', 'plot_features'),
         ('Nigeria', '2012Q3', 'plot_features'),
         ('Tanzania', '2010-11', 'household_roster')]


def _cell(country, visit, table):
    c = C.Country(country, preload_panel_ids=False)
    wave = c[visit]
    path = wave._script_parquet_candidates(table)[0]
    visits = sorted(v for v in c.waves if c[v].wave_folder == wave.wave_folder)
    assert table in wave.data_scheme and not wave.resources.get(table)
    assert (c.file_path / '_' / 'Makefile').is_file()
    return c, wave, path, visits


def _producer(path, visits, calls, value=2):
    def build(cwd, target, *, force):
        calls.append(force)
        _write(path, visits, value)   # inside grab_data's launch scope: stamped
    return build


@pytest.mark.parametrize(('country', 'visit', 'table'), CELLS)
@pytest.mark.parametrize('incumbent', ['hashless', 'other-inputs'])
def test_unproved_wave_parquet_is_refused_and_rebuilt(root, monkeypatch, country, visit,
                                                      table, incumbent):
    c, wave, path, visits = _cell(country, visit, table)
    if incumbent == 'hashless':
        _write(path, visits, 1)                       # before the upgrade
    else:
        wrong = json.dumps({f'{country}/{wave.wave_folder}/{table}':
                            {'visits': {v: '0' * 64 for v in visits}}})
        token = LT._WAVE_STAMP_SCOPE.set(wrong)
        try:
            _write(path, visits, 1)
        finally:
            LT._WAVE_STAMP_SCOPE.reset(token)
    calls = []
    monkeypatch.setattr(C, '_build_wave_script_target', _producer(path, visits, calls))
    assert wave.grab_data(table).x.tolist() == [2.0]
    assert calls == [True], 'a refused file must force Make (-B), not let it mtime-skip'
    assert _stamp(path)['visits'][visit] == C._script_wave_key(wave, table)
    before = path.stat().st_ino, path.read_bytes()
    assert wave.grab_data(table).x.tolist() == [2.0]       # warm: no rebuild
    assert calls == [True] and (path.stat().st_ino, path.read_bytes()) == before


UGANDA_PLOT_WAVES = ['2005-06', '2009-10', '2010-11', '2011-12',
                     '2013-14', '2015-16', '2018-19', '2019-20']


@pytest.mark.parametrize('visit', UGANDA_PLOT_WAVES)
def test_every_uganda_plot_wave_refuses_a_hashless_file(root, monkeypatch, visit):
    """GH #1931: all eight Uganda plot_features waves are script-path and
    covered by the one mechanism (no per-producer list)."""
    c = C.Country('Uganda', preload_panel_ids=False)
    assert sorted(v for v in c.waves
                  if 'plot_features' in c[v].data_scheme
                  and (c[v].file_path / '_' / 'plot_features.py').is_file()) == UGANDA_PLOT_WAVES
    c, wave, path, visits = _cell('Uganda', visit, 'plot_features')
    _write(path, visits, 1)
    calls = []
    monkeypatch.setattr(C, '_build_wave_script_target', _producer(path, visits, calls))
    assert wave.grab_data('plot_features').x.tolist() == [2.0]
    assert calls == [True]
    assert _stamp(path)['visits'][visit] == C._script_wave_key(wave, 'plot_features')


@pytest.mark.parametrize(('country', 'first', 'table'),
                         [('Tanzania', '2008-09', 'household_roster'),
                          ('Nigeria', '2012Q3', 'plot_features'),
                          ('Tanzania', '2008-09', 'household_geovariables')])
def test_one_build_serves_every_visit_of_a_folder(root, monkeypatch, country, first, table):
    """A folder's one output carries every visit's key, so alternating visits
    cost one build (Tanzania's household_geovariables is a LogicalTableWave)."""
    c, wave, path, visits = _cell(country, first, table)
    declared = [v for v in visits if table in c[v].data_scheme]
    assert len(declared) >= 2
    _write(path, visits, 1)
    calls = []
    monkeypatch.setattr(C, '_build_wave_script_target', _producer(path, visits, calls))
    for v in declared + declared[::-1]:
        assert c[v].grab_data(table).x.tolist() == [2.0]
    assert calls == [True]
    assert sorted(_stamp(path)['visits']) == sorted(declared)
    for v in declared:
        assert _stamp(path)['visits'][v] == C._script_wave_key(c[v], table)


def test_exit_zero_without_output_never_serves_the_old_file(root, monkeypatch):
    """#1931's acceptance: a recipe that exits 0 without writing leaves the
    refused file in place; the same-open check after Make refuses it, and the
    bytes are untouched."""
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')
    _write(path, visits, 1)
    before = path.read_bytes()
    monkeypatch.setattr(C, '_build_wave_script_target', lambda *a, **k: None)
    with pytest.raises(C._UnprovedScriptWave, match='does not prove'):
        wave.grab_data('plot_features')
    assert path.read_bytes() == before


def test_failed_rebuild_raises_and_leaves_the_artifact(root, monkeypatch):
    """R7 a (#1931): an offline first rebuild fails loudly (the child names
    the missing source on stderr; the parent raises) and the old file stays."""
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')
    _write(path, visits, 1)
    before = path.stat().st_ino, path.read_bytes()

    def offline(cwd, target, *, force):
        raise subprocess.CalledProcessError(2, ['make', '-B', str(target)])
    monkeypatch.setattr(C, '_build_wave_script_target', offline)
    with pytest.raises(subprocess.CalledProcessError):
        wave.grab_data('plot_features')
    assert (path.stat().st_ino, path.read_bytes()) == before


def test_inputs_changed_during_the_build_are_refused(root, monkeypatch):
    c, wave, path, visits = _cell('Mali', '2014-15', 'people_last7days')
    real = C.Wave._input_hash

    def build(cwd, target, *, force):
        _write(path, visits, 2)    # stamped with the launch-time key
        monkeypatch.setattr(C.Wave, '_input_hash',
                            lambda self, t: 'edited' if t == 'people_last7days' else real(self, t))
    monkeypatch.setattr(C, '_build_wave_script_target', build)
    with pytest.raises(C._UnprovedScriptWave, match='names other inputs'):
        wave.grab_data('people_last7days')


def test_a_producer_key_must_agree_with_the_stamp(root, monkeypatch):
    """Uganda's seven crop producers also write lsms_cache_hash; it must agree."""
    c, wave, path, visits = _cell('Uganda', '2019-20', 'crop_production')

    def build(cwd, target, *, force):
        _write(path, visits, 2, cache_hash='another-generation')
    monkeypatch.setattr(C, '_build_wave_script_target', build)
    with pytest.raises(C._UnprovedScriptWave, match='own lsms_cache_hash'):
        wave.grab_data('crop_production')


def test_no_makefile_country_refuses_loudly_and_serves_a_stamped_file(root, monkeypatch):
    """Albania has no _/Makefile, so the Wave route cannot rebuild: a refused
    file raises (never absence); a file a launch stamped is served."""
    c = C.Country('Albania', preload_panel_ids=False)
    wave = c['2005']
    assert not (c.file_path / '_' / 'Makefile').exists()
    path = wave._script_parquet_candidates('plot_features')[0]
    _write(path, ['2005'], 1)
    before = path.read_bytes()
    # The remedy named works when var/ is warm too (PR #2225 review, F2).
    with pytest.raises(C._UnprovedScriptWave,
                       match=r"no _/Makefile.*cache clear --country 'Albania' --method plot_features"):
        wave.grab_data('plot_features')
    assert path.read_bytes() == before
    with C._launch_wave_stamp(wave, 'plot_features'):
        _write(path, ['2005'], 3)
    assert wave.grab_data('plot_features').x.tolist() == [3.0]


def test_market_lookup_hands_an_unbuildable_refusal_to_the_country_loader(root, monkeypatch):
    """``_market_lookup`` is the one internal direct Wave read.  In a country
    with no _/Makefile it treats a refused file as it treats a cold one
    (GH #1440): the Country loader answers, which evicts and rebuilds the
    file (#479), so ``Country(...).table(market=...)`` does not raise after
    the upgrade.  Pakistan 1991: script ``cluster_features``, no Makefile."""
    c = C.Country('Pakistan', preload_panel_ids=False)
    assert c.waves == ['1991'] and not (c.file_path / '_' / 'Makefile').exists()
    wave = c['1991']
    assert not wave.resources.get('cluster_features')
    path = wave._script_parquet_candidates('cluster_features')[0]
    _write(path, ['1991'], 1)                       # hashless: written outside a launch
    before = path.read_bytes()
    with pytest.raises(C._UnbuildableScriptWave):
        wave.cluster_features()
    loaded = pd.DataFrame({'Region': ['Punjab']},
                          index=pd.MultiIndex.from_tuples([('1991', 'v1')], names=['t', 'v']))
    calls = []
    monkeypatch.setattr(C.Country, 'cluster_features',
                        lambda self, *a, **k: calls.append(1) or loaded, raising=False)
    lookup = c._market_lookup('Region')
    assert calls == [1]
    assert lookup[['t', 'v', 'm']].values.tolist() == [['1991', 'v1', 'Punjab']]
    assert path.read_bytes() == before              # the Wave route never touched it


def test_no_cache_serves_only_what_this_process_built(root, monkeypatch):
    c, wave, path, visits = _cell('Niger', '2014-15', 'people_last7days')
    with C._launch_wave_stamp(wave, 'people_last7days'):
        _write(path, visits, 1)                     # a current stamp, no session
    calls = []
    monkeypatch.setattr(C, '_build_wave_script_target', _producer(path, visits, calls))
    assert wave.grab_data('people_last7days').x.tolist() == [1.0] and calls == []
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    assert wave.grab_data('people_last7days').x.tolist() == [2.0] and calls == [True]
    assert _stamp(path)['session'] == C._WAVE_STAMP_SESSION
    assert wave.grab_data('people_last7days').x.tolist() == [2.0] and calls == [True]
    monkeypatch.setattr(C, '_WAVE_STAMP_SESSION', 'another-process')
    monkeypatch.setattr(C, '_WAVE_STAMP_BUILT', set())    # nothing built there yet
    assert wave.grab_data('people_last7days').x.tolist() == [2.0] and calls == [True, True]


def _publish_as_another_process(path, visits, value, visit_keys=None):
    """Write *path* as another process on the same root would: its own token,
    and the current keys (or *visit_keys*)."""
    theirs = json.loads(LT._WAVE_STAMP_SCOPE.get())
    for entry in theirs.values():
        entry['session'] = 'another-process'
        if visit_keys is not None:
            entry['visits'] = visit_keys
    token = LT._WAVE_STAMP_SCOPE.set(json.dumps(theirs))
    try:
        _write(path, visits, value)
    finally:
        LT._WAVE_STAMP_SCOPE.reset(token)


def test_no_cache_accepts_a_current_file_another_process_published(root, monkeypatch):
    """PR #2225 review, F1: under LSMS_NO_CACHE a second process on the same
    root publishes the same wave, with the current key and its own token,
    between this process's make and its open.  That file is current: it is
    served, and the warm gate does not rebuild it again in this process."""
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')
    calls = []

    def build(cwd, target, *, force):
        calls.append(force)
        _write(path, visits, 3)                              # ours
        _publish_as_another_process(path, visits, 4)         # theirs, published last
    monkeypatch.setattr(C, '_build_wave_script_target', build)
    assert wave.grab_data('plot_features').x.tolist() == [4.0] and calls == [False]
    assert _stamp(path)['session'] == 'another-process'
    assert wave.grab_data('plot_features').x.tolist() == [4.0] and calls == [False]


MULTI_VISIT = [('Tanzania', '2008-09', 'household_roster'),
               ('Nigeria', '2012Q3', 'plot_features')]


@pytest.mark.parametrize(('country', 'first', 'table'), MULTI_VISIT)
def test_no_cache_one_accepted_build_serves_every_visit_of_its_folder(
        root, monkeypatch, country, first, table):
    """PR #2225 round-2 review (ruling 2026-12-21): a folder's one output that another
    process published while this one built is accepted for every visit its
    stamp names, so reading the folder's other visits launches nothing more.
    The review measured 50 launches where 20 were needed (Tanzania 2008-15
    housing, 4 processes x 5 rounds)."""
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    c, wave, path, visits = _cell(country, first, table)
    declared = [v for v in visits if table in c[v].data_scheme]
    assert len(declared) >= 2 and declared[0] == first
    calls = []

    def build(cwd, target, *, force):
        calls.append(force)
        _publish_as_another_process(path, visits, 4)        # theirs, current keys
    monkeypatch.setattr(C, '_build_wave_script_target', build)
    for v in declared + declared[::-1]:
        assert c[v].grab_data(table).x.tolist() == [4.0]
    assert calls == [False]
    assert _stamp(path)['session'] == 'another-process'


def test_no_cache_folder_record_does_not_cover_a_visit_whose_key_moved(root, monkeypatch):
    """The record names each visit's key, and the warm gate checks the key
    first: a visit whose inputs moved after the folder was accepted is
    refused and rebuilt, not served from the record."""
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    country, first, table = MULTI_VISIT[0]
    c, wave, path, visits = _cell(country, first, table)
    other = [v for v in visits if table in c[v].data_scheme and v != first][0]
    calls = []

    def build(cwd, target, *, force):
        calls.append(force)
        _publish_as_another_process(path, visits, 4)
    monkeypatch.setattr(C, '_build_wave_script_target', build)
    assert c[first].grab_data(table).x.tolist() == [4.0] and calls == [False]
    real = C.Wave._input_hash
    monkeypatch.setattr(C.Wave, '_input_hash',
                        lambda self, t: 'edited' if (str(self.year), t) == (other, table)
                        else real(self, t))
    assert c[other].grab_data(table).x.tolist() == [4.0] and calls == [False, True]
    assert _stamp(path)['visits'][other] == C._script_wave_key(c[other], table)


def test_a_folder_built_without_the_lever_is_rebuilt_under_it(root, monkeypatch):
    """The record is kept only under the lever: a folder built in this
    process without it is rebuilt once when the lever is set, then every
    visit is served."""
    country, first, table = MULTI_VISIT[0]
    c, wave, path, visits = _cell(country, first, table)
    declared = [v for v in visits if table in c[v].data_scheme]
    calls = []
    monkeypatch.setattr(C, '_build_wave_script_target', _producer(path, visits, calls))
    for v in declared:
        assert c[v].grab_data(table).x.tolist() == [2.0]
    assert calls == [False] and 'session' not in _stamp(path)
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    for v in declared[::-1] + declared:      # from a visit other than the one that launched
        assert c[v].grab_data(table).x.tolist() == [2.0]
        assert calls == [False, True], f'{v}: the first read under the lever rebuilds, then none'


def test_no_cache_still_refuses_another_process_with_other_inputs(root, monkeypatch):
    """The key is still required after the build: a file another process
    published for OTHER inputs is refused, under the lever or not."""
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')

    def build(cwd, target, *, force):
        _publish_as_another_process(path, visits, 4, {v: '0' * 64 for v in visits})
    monkeypatch.setattr(C, '_build_wave_script_target', build)
    with pytest.raises(C._UnprovedScriptWave, match='names other inputs'):
        wave.grab_data('plot_features')


def test_no_makefile_country_under_no_cache_serves_a_current_file(root, monkeypatch):
    """PR #2225 review, F2: where the Wave route cannot rebuild, the lever
    does not refuse a file whose stamp names the current inputs, whichever
    process wrote it; a file without one still raises."""
    c = C.Country('Albania', preload_panel_ids=False)
    wave = c['2005']
    path = wave._script_parquet_candidates('plot_features')[0]
    monkeypatch.setenv('LSMS_NO_CACHE', '1')
    with C._launch_wave_stamp(wave, 'plot_features'):
        _publish_as_another_process(path, ['2005'], 5)
    assert wave.grab_data('plot_features').x.tolist() == [5.0]
    _write(path, ['2005'], 1)                                # hashless
    with pytest.raises(C._UnbuildableScriptWave, match='no launch stamp'):
        wave.grab_data('plot_features')


@pytest.mark.parametrize('name', ['Makefile', 'data_scheme.yml'])
def test_the_key_covers_the_country_makefile_and_scheme(root, monkeypatch, name):
    """PR #2225 review, F3 (R1): an edit to the country's _/Makefile (whose
    wave rule is the recipe) or _/data_scheme.yml refuses a stamped wave file
    and rebuilds it once."""
    c, wave, path, visits = _cell('Mali', '2014-15', 'people_last7days')
    with C._launch_wave_stamp(wave, 'people_last7days'):
        _write(path, visits, 1)
    calls = []
    monkeypatch.setattr(C, '_build_wave_script_target', _producer(path, visits, calls))
    assert wave.grab_data('people_last7days').x.tolist() == [1.0] and calls == []
    edited, real = c.file_path / '_' / name, C.cached_file_hash
    monkeypatch.setattr(C, 'cached_file_hash',
                        lambda p, *a, **k: 'edited' if Path(p) == edited else real(p, *a, **k))
    assert wave.grab_data('people_last7days').x.tolist() == [2.0] and calls == [True]
    assert wave.grab_data('people_last7days').x.tolist() == [2.0] and calls == [True]


class _Launched(Exception):
    pass


def test_a_country_route_launch_carries_the_stamp(root, monkeypatch):
    """PR #2225 review, F3 (R2): run_make_target's children carry the whole
    map.  Tajikistan has no _/Makefile, so a cold Country call launches the
    country script itself (try_script), which launches the wave scripts with
    the environment it was given.  The launch is intercepted: nothing runs."""
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    monkeypatch.setattr(LT, '_warm_dvc_cache_for_feature', lambda *a, **k: None)
    c = C.Country('Tajikistan', preload_panel_ids=False)
    assert not (c.file_path / '_' / 'Makefile').exists()
    seen, real = [], subprocess.run

    def run(cmd, *a, **k):
        if any(str(part).endswith('life_satisfaction.py') for part in cmd):
            seen.append((k.get('env') or {}).get(LT._WAVE_STAMP_ENV))
            raise _Launched
        return real(cmd, *a, **k)
    monkeypatch.setattr(subprocess, 'run', run)
    with pytest.raises(_Launched):
        c.life_satisfaction()
    assert seen and seen[0] is not None, 'a Country-route launch must carry the stamp'
    assert json.loads(seen[0]) == json.loads(C._wave_stamp_json(c, 'life_satisfaction'))


def test_the_retained_leaf_launch_carries_the_stamp(root, monkeypatch):
    """PR #2225 review, F3 (R3): the #1748 direct-child launch."""
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')
    seen = []
    monkeypatch.setattr(subprocess, 'run',
                        lambda cmd, *a, **k: seen.append(k['env'].get(LT._WAVE_STAMP_ENV)))
    with C._launch_wave_stamp(wave, 'plot_features'):
        C._run_retained_wave_leaf(wave.file_path / '_' / 'plot_features.py',
                                  root / 'retained.parquet')
    assert seen[0] == C._wave_stamp_json(c, 'plot_features', folders={wave.wave_folder})


def _failing_command(seen):
    def fail(cmd, cwd, env, **k):
        seen.append(list(cmd))
        raise subprocess.CalledProcessError(2, cmd)
    return fail


def _notes(raised):
    return ' '.join(getattr(raised.value, '__notes__', []))


@pytest.mark.parametrize(('incumbent', 'reason'),
                         [('hashless', 'carries no launch stamp'),
                          ('lever', 'LSMS_NO_CACHE is set and this process has not built it')])
def test_a_failed_build_the_gate_forced_says_why(root, monkeypatch, incumbent, reason):
    """PR #2225 review, F4: a build the read gate forced that then fails (a
    Makefile with no rule for the target, an offline source) names the
    gate's reason, and the refused file is left in place.  Through the real
    runner: only the command is replaced."""
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')
    if incumbent == 'hashless':
        _write(path, visits, 1)
    else:
        with C._launch_wave_stamp(wave, 'plot_features'):
            _write(path, visits, 1)                  # current key, no session
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
    before = path.read_bytes()
    seen = []
    monkeypatch.setattr(C, '_run_wave_script_command', _failing_command(seen))
    with pytest.raises(subprocess.CalledProcessError) as raised:
        wave.grab_data('plot_features')
    assert len(seen) == 1 and ('-B' in seen[0] or seen[0][0] != 'make')
    assert 'the read gate forced this build' in _notes(raised)
    assert reason in _notes(raised) and str(path) in _notes(raised)
    assert path.read_bytes() == before
    assert C._WAVE_GATE_REFUSAL.get() is None, 'the runner consumes the record'


def test_a_failed_build_forced_by_an_intree_artefact_says_so(root, monkeypatch):
    """grab_data also forces for a GH #803 file at the in-tree Make target
    name; the note names that cause.  The config tree is a private copy (as
    GH #2152's ``barren_tree``), so nothing is written under the package."""
    from lsms_library.paths import countries_root
    tree = root / 'countries'
    shutil.copytree(countries_root() / 'Uganda', tree / 'Uganda',
                    ignore=shutil.ignore_patterns('*.parquet', '__pycache__'))
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(tree))
    countries_root.cache_clear()
    try:
        wave = C.Country('Uganda', preload_panel_ids=False)['2019-20']
        intree = wave.file_path / '_' / 'plot_features.parquet'
        assert intree.parent.is_relative_to(tree)
        intree.write_bytes(b'an artefact')
        seen = []
        monkeypatch.setattr(C, '_run_wave_script_command', _failing_command(seen))
        with pytest.raises(subprocess.CalledProcessError) as raised:
            wave.grab_data('plot_features')
        assert len(seen) == 1 and ('-B' in seen[0] or seen[0][0] != 'make')
        assert 'in-tree file sits at the Make target name' in _notes(raised)
    finally:
        countries_root.cache_clear()


@pytest.mark.parametrize(('force', 'record'), [(True, None), (True, '2018-19'), (False, '2019-20')])
def test_a_build_the_gate_did_not_force_has_no_note(root, monkeypatch, force, record):
    """PR #2225 round-2 review, N1: *force* alone is not the gate's refusal.  A caller that
    forces on its own account (Niger's wave_producers.py) gets no note; nor
    does a build of another target than the one the gate refused, or an
    unforced build.  The record is consumed either way."""
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')
    if record is not None:
        refused = c[record].file_path / '_' / 'plot_features.parquet'
        C._WAVE_GATE_REFUSAL.set((os.path.abspath(refused), 'refused it'))
    seen = []
    monkeypatch.setattr(C, '_run_wave_script_command', _failing_command(seen))
    with pytest.raises(subprocess.CalledProcessError) as raised:
        C._build_wave_script_target(c.file_path / '_', Path('2019-20/_/plot_features.parquet'),
                                    force=force)
    assert seen and 'read gate' not in _notes(raised)
    assert C._WAVE_GATE_REFUSAL.get() is None


def test_the_gate_clears_an_unconsumed_record_when_it_serves(root, monkeypatch):
    """Each gate call replaces the record, so one left by a refusal whose build
    never reached the runner (the retained-leaf route) is not read later."""
    c, wave, path, visits = _cell('Uganda', '2019-20', 'plot_features')
    target = wave.file_path / '_' / 'plot_features.parquet'
    C._WAVE_GATE_REFUSAL.set((os.path.abspath(target), 'an earlier refusal'))
    with C._launch_wave_stamp(wave, 'plot_features'):
        _write(path, visits, 1)
    assert wave.grab_data('plot_features').x.tolist() == [1.0]
    assert C._WAVE_GATE_REFUSAL.get() is None


def test_niger_producer_forced_leaf_failure_has_no_gate_note(root, monkeypatch):
    """PR #2225 round-2 review, N1 (repro: ``python wave_producers.py livestock``
    offline in an empty root): the producer forces every native leaf; a
    failed leaf build must not claim the read gate refused a file."""
    import importlib.util
    script = C.Country('Niger', preload_panel_ids=False).file_path / '_' / 'wave_producers.py'
    spec = importlib.util.spec_from_file_location('_niger_wave_producers_2225', script)
    producers = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(producers)
    seen = []
    monkeypatch.setattr(C, '_run_wave_script_command', _failing_command(seen))
    with pytest.raises(subprocess.CalledProcessError) as raised:
        producers.produce('livestock')
    assert len(seen) == 1
    if seen[0][0] == 'make':
        assert '-B' in seen[0] and seen[0][-1] == '../2011-12/_/livestock.parquet'
    assert 'read gate' not in _notes(raised)


def test_the_launcher_hands_the_child_its_folder_stamp(root, monkeypatch):
    c, wave, path, visits = _cell('Nigeria', '2013Q1', 'plot_features')
    seen = []
    monkeypatch.setattr(C, '_run_wave_script_command',
                        lambda cmd, cwd, env, **k: seen.append(env.get(LT._WAVE_STAMP_ENV)))
    target = Path(wave.wave_folder) / '_' / 'plot_features.parquet'
    C._build_wave_script_target(c.file_path / '_', target)
    assert seen == [None], 'an unlaunched process hands no stamp'
    # A process launched with a stamp re-launching its own leaves (Niger's
    # wave_producers.py) hands that stamp on; its own scope replaces it.
    monkeypatch.setenv(LT._WAVE_STAMP_ENV, '{"inherited": {}}')
    C._build_wave_script_target(c.file_path / '_', target)
    assert seen[1] == '{"inherited": {}}'
    with C._launch_wave_stamp(wave, 'plot_features'):
        C._build_wave_script_target(c.file_path / '_', target)
    stamp = json.loads(seen[2])
    assert list(stamp) == [f'Nigeria/{wave.wave_folder}/plot_features']
    assert sorted(stamp[f'Nigeria/{wave.wave_folder}/plot_features']['visits']) == visits


def test_a_non_launching_child_gets_no_inherited_stamp(root, monkeypatch):
    """Only the three launchers hand a stamp on; every other child of
    ``_script_subprocess_env`` (make probes, the YAML and Other materialisers)
    is built without one, whatever its parent carried."""
    monkeypatch.setenv(LT._WAVE_STAMP_ENV, '{"inherited": {}}')
    assert LT._WAVE_STAMP_ENV not in C._script_subprocess_env()


def test_to_parquet_stamps_only_the_named_target(root, monkeypatch):
    stamp = {'Mali/2014-15/people_last7days': {'visits': {'2014-15': 'k'}}}
    monkeypatch.setenv(LT._WAVE_STAMP_ENV, json.dumps(stamp))
    named = root / 'Mali' / '2014-15' / '_' / 'people_last7days.parquet'
    for other in (root / 'Mali' / '2014-15' / '_' / 'plot_labor.parquet',
                  root / 'Mali' / 'var' / 'people_last7days.parquet',
                  root / 'Mali' / '2017-18' / '_' / 'people_last7days.parquet'):
        _write(other, ['2014-15'], 1)
        assert _stamp(other) is None, other
    _write(named, ['2014-15'], 1)
    assert _stamp(named) == stamp['Mali/2014-15/people_last7days']


def test_country_route_launch_stamps_every_folder_of_the_table(root, monkeypatch):
    """run_make_target's children (country targets whose prerequisites are
    wave parquets, and the no-Makefile try_script route) get the whole map."""
    c = C.Country('Mali', preload_panel_ids=False)
    stamp = json.loads(C._wave_stamp_json(c, 'people_last7days'))
    folders = {c[v].wave_folder for v in c.waves
               if 'people_last7days' in c[v].data_scheme
               and (c[v].file_path / '_' / 'people_last7days.py').is_file()}
    assert set(stamp) == {f'Mali/{f}/people_last7days' for f in folders}
    assert C._wave_stamp_json(c, 'no_such_table') is None
