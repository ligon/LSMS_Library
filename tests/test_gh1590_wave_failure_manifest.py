"""Failed producers must never become warm, completed wave coverage.

Use the real Country/Wave, YAML extraction, normalization and parquet gates;
replace only source-reader, DVC and subprocess IO leaves (GH1281/GH1292).
"""
from contextlib import nullcontext
import json
import os
from pathlib import Path
import subprocess
from types import SimpleNamespace

import pandas as pd
import pytest
import yaml

from lsms_library import country as C, local_tools as L, _parallel_waves as P
from lsms_library.paths import countries_root, data_root


NAME = 'Coverage1590'
GOOD, BAD, EMPTY, ABSENT = '2000', '2001', '2002', '2003'
WAVES = [GOOD, BAD, EMPTY, ABSENT]


@pytest.fixture
def survey(tmp_path, monkeypatch):
    root, data = tmp_path / 'countries', tmp_path / 'data'
    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'dvc')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.delenv('VAR_DIR', raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()
    C._REBUILD_HISTORY.clear()
    country_dir = root / NAME
    for folder in ['_', *(f'{w}/_' for w in WAVES)]:
        (country_dir / folder).mkdir(parents=True)
    entry = {'index': '(t, i)', 'x': 'float'}
    scheme = {'Country': NAME, 'Waves': WAVES, 'Data Scheme': {'facts': entry}}
    (country_dir / '_/data_scheme.yml').write_text(yaml.safe_dump(scheme))
    for w in WAVES:
        info = {} if w == ABSENT else {'facts': {
            'file': f'{w}.csv', 'idxvars': {'i': 'hhid'}, 'myvars': {'x': 'raw_x'}}}
        (country_dir / w / '_/data_info.yml').write_text(yaml.safe_dump(info))

    class NoStageRepo:
        def __init__(self, *args, **kwargs):
            pass

        def close(self):
            pass

    monkeypatch.setattr(C, 'Repo', NoStageRepo)
    monkeypatch.setattr(C.Country, '_resolve_materialize_stages', lambda *args: [])
    monkeypatch.setattr(L, '_warm_dvc_cache_for_feature', lambda *args, **kwargs: None)
    original_reader = L.get_dataframe
    original_getter = C.Wave.grab_data

    class Survey:
        fault = None
        reads = []
        getters = []
        unavailable_source = None
        country_path = country_dir
        cache = data / NAME / 'var/facts.parquet'

        def country(self):
            return C.Country(NAME, preload_panel_ids=False)

        def load(self, waves=None, country=None):
            return (country or self.country())._aggregate_wave_data(waves, 'facts')

        def no_repo(self):
            def missing(*args, **kwargs):
                raise C.DvcException('synthetic missing repo')
            monkeypatch.setattr(C, 'Repo', missing)

        def script(self):
            (country_dir / BAD / '_/data_info.yml').write_text('facts: {}\n')
            (country_dir / BAD / '_/facts.py').write_text('# synthetic subprocess boundary\n')

        def panel(self):
            scheme['Data Scheme'].update(panel_ids=entry, updated_ids=entry)
            (country_dir / '_/data_scheme.yml').write_text(yaml.safe_dump(scheme))
            target = data / NAME / '_'
            target.mkdir(parents=True, exist_ok=True)
            (target / 'panel_ids.json').write_text('{}')
            (target / 'updated_ids.json').write_text('{corrupt')
            return target / 'updated_ids.json'

    fake = Survey()

    def source_reader(path, **kwargs):
        path = Path(path)
        if path.suffix == '.csv' and path.stem in WAVES:
            fake.reads.append(path.stem)
            if path.stem == fake.unavailable_source:
                raise FileNotFoundError('synthetic unavailable declared source')
            if path.stem == EMPTY:
                return pd.DataFrame({'hhid': pd.Series([], dtype='str'),
                                     'raw_x': pd.Series([], dtype=float)})
            return pd.DataFrame({'hhid': ['synthetic'], 'raw_x': [float(path.stem)]})
        return original_reader(path, **kwargs)

    def getter(self, name, *, _with_origin=False):
        fake.getters.append(self.year)
        if self.year == BAD and fake.fault == 'hook':
            raise AttributeError('synthetic hook defect')
        if self.year == BAD and fake.fault == 'missing':
            frame = pd.DataFrame()
            return (frame, 'missing') if _with_origin else frame
        return original_getter(self, name, _with_origin=_with_origin)

    def script_run(argv, *args, **kwargs):
        assert Path(argv[1]) == country_dir / BAD / '_/facts.py'
        if fake.fault == 'script':
            raise subprocess.CalledProcessError(7, argv)
        if fake.fault == 'missing':
            return subprocess.CompletedProcess(argv, 0)
        frame = pd.DataFrame({'t': [BAD], 'i': ['synthetic'], 'x': [2001.0]}).set_index(['t', 'i'])
        if fake.fault == 'script_empty':
            frame = frame.iloc[:0]
        out = data / NAME / BAD / '_/facts.parquet'
        out.parent.mkdir(parents=True, exist_ok=True)
        L.to_parquet(frame, out, absolute_path=True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(L, 'get_dataframe', source_reader)
    monkeypatch.setattr(C.Wave, 'grab_data', getter)
    monkeypatch.setattr(C.subprocess, 'run', script_run)
    try:
        yield fake
    finally:
        countries_root.cache_clear()
        data_root.cache_clear()
        C._REBUILD_HISTORY.clear()


def refused(*waves):
    """A declared wave with no output is an error, not an absence (GH #1748)."""
    return pytest.raises(C.LostWaveError, match=', '.join(waves))


@pytest.mark.parametrize('write_site', ['no_stage', 'dvc_fallback'])
@pytest.mark.parametrize('workers', [1, 2])
@pytest.mark.parametrize('fault,error', [('hook', AttributeError),
                                        ('script', subprocess.CalledProcessError)])
def test_failed_wave_aborts_without_stamping_old_or_new_cache(
        survey, monkeypatch, write_site, workers, fault, error):
    monkeypatch.setenv('LSMS_BUILD_WORKERS', str(workers))
    assert P.build_workers(len(WAVES)) == workers
    if write_site == 'dvc_fallback':
        survey.no_repo()
    if fault == 'script':
        survey.script()
    survey.fault = fault
    with pytest.raises(error):
        survey.load()
    assert not survey.cache.exists()
    old = pd.DataFrame({'t': [GOOD], 'i': ['old'], 'x': [1.0]}).set_index(['t', 'i'])
    survey.cache.parent.mkdir(parents=True, exist_ok=True)
    L.to_parquet(old, survey.cache, absolute_path=True,
                 cache_hash='previous-orchestrator', cache_waves=WAVES)
    before = survey.cache.read_bytes()
    with pytest.raises(error):
        survey.load([BAD])
    assert survey.cache.read_bytes() == before
    survey.fault = None
    got = survey.load()
    assert set(got.index.get_level_values('t')) == {GOOD, BAD}
    assert L.read_parquet_cache_waves(survey.cache) == WAVES


@pytest.mark.parametrize('write_site', ['no_stage', 'dvc_fallback'])
def test_missing_output_never_becomes_complete_and_repair_heals(survey, write_site):
    if write_site == 'dvc_fallback':
        survey.no_repo()
    survey.fault = 'missing'
    with refused(BAD):
        survey.load()
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, EMPTY, ABSENT]
    survey.getters.clear()
    assert set(survey.load([GOOD]).index.get_level_values('t')) == {GOOD}
    assert survey.getters == []  # the waves that completed stay served
    with refused(BAD):
        survey.load([BAD])
    assert BAD in survey.getters
    assert BAD not in L.read_parquet_cache_waves(survey.cache)
    survey.fault = None
    assert len(survey.load([BAD])) == 1
    assert L.read_parquet_cache_waves(survey.cache) == WAVES


def test_empty_and_unsupported_are_completed_and_distinct_subsets_converge(survey):
    good = survey.load([GOOD])
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD]
    assert survey.load([EMPTY]).empty
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, EMPTY]
    survey.load([BAD, ABSENT])
    assert L.read_parquet_cache_waves(survey.cache) == WAVES
    survey.getters.clear()
    pd.testing.assert_frame_equal(survey.load([GOOD]), good)
    assert survey.load([EMPTY, ABSENT]).empty
    assert survey.getters == []


def test_produced_script_empty_is_coverage_but_missing_output_is_not(survey):
    survey.script()
    survey.fault = 'script_empty'
    got = survey.load()
    assert set(got.index.get_level_values('t')) == {GOOD}
    assert L.read_parquet_cache_waves(survey.cache) == WAVES
    survey.getters.clear()
    assert survey.load([BAD]).empty
    assert survey.getters == []


def test_missing_primary_subsource_is_not_a_successful_empty(survey):
    # GH675 allows unavailable enrichment drops; its primary source still
    # raises. Preserve that distinction rather than accepting a zero-row
    # result or making every optional source absence fatal.
    path = survey.country_path / BAD
    (path / 'Data').mkdir()
    (path / f'Data/{BAD}.csv.dvc').write_text(
        f'outs:\n- md5: 00000000000000000000000000000000\n  path: {BAD}.csv\n')
    (path / '_/data_info.yml').write_text(yaml.safe_dump({'facts': {
        'dfs': ['only'], 'only': {'file': f'{BAD}.csv', 'idxvars': {'i': 'hhid'},
                                  'myvars': {'x': 'raw_x'}}, 'merge_on': ['i'],
        'final_index': ['t', 'i']}}))
    survey.unavailable_source = BAD
    with pytest.raises(FileNotFoundError, match='synthetic unavailable declared source'):
        survey.load()
    assert not survey.cache.exists()


@pytest.mark.parametrize('warm', [False, True])
@pytest.mark.parametrize('payload,error', [(b'{corrupt', json.JSONDecodeError),
                                         (b'\xff', UnicodeDecodeError)])
def test_corrupt_json_repeated_same_country_refuses_then_recovers(survey, warm, payload, error):
    if warm:
        survey.load()
    path = survey.panel()
    path.write_bytes(payload)
    country = survey.country()
    before = survey.cache.read_bytes() if survey.cache.exists() else None
    for _ in range(2):
        with pytest.raises(error):
            survey.load(country=country)
        assert not country._panel_ids_attempted
        assert country._updated_ids_cache is None
        assert (survey.cache.read_bytes() if survey.cache.exists() else None) == before
    path.write_text('{}')
    assert len(survey.load(country=country)) == 2
    assert country._panel_ids_attempted and country.updated_ids == {}


@pytest.mark.parametrize('scenario', [
    'healthy', 'missing', 'failed_existing', 'fallback', 'missing_only',
    'failed_missing', 'failed_empty', 'failed_missing_no_cache',
])
def test_stage_producer_only_covers_proven_outputs(survey, monkeypatch, scenario):
    stage_dir = survey.cache.parent.parent / 'stages'
    stage_dir.mkdir(parents=True)
    infos, stages = [], {}
    if scenario == 'failed_missing_no_cache':
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
    requested = [BAD] if scenario == 'missing_only' else [GOOD, BAD]
    for w in requested:
        path = stage_dir / f'{w}.parquet'
        if scenario != 'fallback' and (w == GOOD or 'missing' not in scenario):
            frame = pd.DataFrame({'t': [w], 'i': ['stage'], 'x': [float(w)]}).set_index(['t', 'i'])
            if w == BAD and scenario == 'failed_empty':
                frame = frame.iloc[:0]
            L.to_parquet(frame, path, absolute_path=True)
        ref = f'dvc.yaml:{w}'
        infos.append(SimpleNamespace(stage_ref=ref, fmt='parquet', wave=w, output_path=path))

        def reproduce(w=w):
            if scenario == 'fallback' or (scenario.startswith('failed_') and w == BAD):
                raise RuntimeError('synthetic stage producer failure')

        stages[w] = SimpleNamespace(addressing=ref, status=lambda **kw: {'dirty': True}, reproduce=reproduce)

    class StageRepo:
        lock = nullcontext()
        stage = SimpleNamespace(load_one=lambda file, name: stages[name])

        def __init__(self, *args, **kwargs):
            pass

        def close(self):
            pass

    monkeypatch.setattr(C, 'Repo', StageRepo)
    monkeypatch.setattr(C.Country, '_resolve_materialize_stages', lambda *args: infos)
    lost = 'missing' in scenario or scenario == 'failed_empty'
    if lost:
        with refused(BAD):
            survey.load(requested)
        if scenario == 'missing_only':
            assert not survey.cache.exists()
            return
        assert L.read_parquet_cache_waves(survey.cache) == [GOOD]
        got = survey.load([GOOD])
    else:
        got = survey.load(requested)
    if scenario == 'fallback':
        assert len(got) == 2 and not survey.cache.exists()
    else:
        expected = [GOOD, BAD] if scenario == 'healthy' else [GOOD]
        assert L.read_parquet_cache_waves(survey.cache) == expected
        # Existing stage fallback still returns available data; only the
        # completion claim changes when a failed stage left an old output.
        assert len(got) == (1 if lost else 2)
        if scenario != 'healthy':
            stages[BAD].reproduce = lambda: None
            fixed = pd.DataFrame({'t': [BAD], 'i': ['stage'], 'x': [2001.0]}).set_index(['t', 'i'])
            L.to_parquet(fixed, infos[1].output_path, absolute_path=True)
            assert len(survey.load([BAD])) == 1
            # A no-cache subset rebuild deliberately writes just the request.
            expected = [BAD] if scenario == 'failed_missing_no_cache' else [GOOD, BAD]
            assert L.read_parquet_cache_waves(survey.cache) == expected


# Independent review boundary probes, retained as regression controls.
def test_successful_script_without_output_cannot_claim_warm_missing_wave(survey):
    survey.script()
    survey.load([GOOD])
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD]
    survey.fault = 'missing'
    with refused(BAD):
        survey.load([BAD])
    assert BAD not in L.read_parquet_cache_waves(survey.cache)


def test_non_utf8_present_crosswalk_is_not_optional_absence(survey):
    path = survey.panel()
    path.write_bytes(b'\xff')
    country = survey.country()
    for _ in range(2):
        with pytest.raises(UnicodeDecodeError):
            survey.load(country=country)
        assert not country._panel_ids_attempted
    assert not survey.cache.exists()


def test_clean_stage_status_cannot_revalidate_a_poisoned_old_manifest(survey,monkeypatch):
    infos=[];stages={}
    folder=survey.cache.parent.parent/'stage-controls';folder.mkdir(parents=True)
    for wave in [GOOD,BAD]:
        path=folder/(wave+'.parquet')
        frame=pd.DataFrame({'t':[wave],'i':['synthetic'],'x':[float(wave)]}).set_index(['t','i'])
        L.to_parquet(frame,path,absolute_path=True)
        ref='dvc.yaml:'+wave
        infos.append(SimpleNamespace(stage_ref=ref,fmt='parquet',wave=wave,output_path=path))
        stages[wave]=SimpleNamespace(addressing=ref,status=lambda **kw:{},reproduce=lambda:None)
    class Repo:
        lock=nullcontext()
        stage=SimpleNamespace(load_one=lambda file,name:stages[name])
        def __init__(self,*args,**kwargs):pass
        def close(self):pass
    monkeypatch.setattr(C,'Repo',Repo)
    monkeypatch.setattr(C.Country,'_resolve_materialize_stages',lambda *args:infos)
    poisoned=pd.DataFrame({'t':[GOOD],'i':['synthetic'],'x':[float(GOOD)]}).set_index(['t','i'])
    survey.cache.parent.mkdir(parents=True,exist_ok=True)
    L.to_parquet(poisoned,survey.cache,absolute_path=True,cache_hash='previous-orchestrator',cache_waves=[GOOD,BAD])
    got=survey.load([BAD])
    assert len(got)==1
    assert set(got.index.get_level_values('t'))=={BAD}


@pytest.mark.parametrize('workers',[1,2])
def test_noop_make_cannot_claim_a_missing_wave_from_country_cache(survey,monkeypatch,workers):
    import subprocess
    monkeypatch.setenv('LSMS_BUILD_WORKERS',str(workers))
    survey.script()
    (survey.country_path/BAD/'_'/ 'Makefile').write_text('# synthetic no-output recipe\n')
    survey.load([GOOD])
    survey.fault='missing'
    calls=[]
    def noop(argv, *args, **kwargs):
        calls.append(argv)
        return subprocess.CompletedProcess(argv, 0)
    monkeypatch.setattr(C.subprocess,'run',noop)
    with refused(BAD):
        survey.load([BAD])
    assert all(c[0] == 'make' for c in calls[:-1])
    assert calls[0][0] == 'make'
    assert Path(calls[-1][1]) == survey.country_path / BAD / '_/facts.py'
    assert BAD not in L.read_parquet_cache_waves(survey.cache)


@pytest.mark.parametrize('write_site', ['no_stage', 'dvc_fallback'])
@pytest.mark.parametrize('producer', ['make', 'script'])
@pytest.mark.parametrize('prior', ['stale', 'fresh_short', 'bypass_present', 'bypass_absent'])
def test_country_fallback_can_serve_but_not_publish_an_unchanged_target(
        survey, monkeypatch, write_site, producer, prior):
    if write_site == 'dvc_fallback':
        survey.no_repo()
    for w in WAVES:
        (survey.country_path / w / '_/data_info.yml').write_text('{}\n')
    country_dir = survey.country_path / '_'
    script = country_dir / 'facts.py'
    if producer == 'make':
        (country_dir / 'Makefile').write_text('# Make behavior supplied by test IO leaf\n')
        monkeypatch.setattr(C.shutil, 'which', lambda *args, **kwargs: 'make')
    else:
        script.write_text('# Script behavior supplied by test IO leaf\n')

    c = survey.country()
    expected_hash = c._table_cache_hash('facts', WAVES)
    old_hash = 'previous-orchestrator' if prior == 'stale' else expected_hash
    old_waves = WAVES if prior.startswith('bypass') else [GOOD]
    request = GOOD if prior == 'bypass_present' else BAD
    if prior.startswith('bypass'):
        monkeypatch.setenv('LSMS_NO_CACHE', '1')
    old = pd.DataFrame({'t': [GOOD], 'i': ['old'], 'x': [7.0]}).set_index(['t', 'i'])
    survey.cache.parent.mkdir(parents=True)
    L.to_parquet(old, survey.cache, absolute_path=True,
                 cache_hash=old_hash, cache_waves=old_waves)

    def receipt():
        stat = survey.cache.stat()
        return (stat.st_ino, stat.st_mtime_ns, survey.cache.read_bytes(),
                L.read_parquet_cache_hash(survey.cache),
                L.read_parquet_cache_waves(survey.cache))

    calls = []
    produce = False

    def run(argv, *args, **kwargs):
        if producer == 'make':
            assert argv[0] == 'make'
            if '-n' in argv:
                return subprocess.CompletedProcess(argv, 0, stdout='', stderr='')
        else:
            assert Path(argv[1]) == script
        calls.append(produce)
        if produce:
            frame = pd.DataFrame({'t': [GOOD, BAD], 'i': ['rebuilt', 'rebuilt'],
                                  'x': [51.0, 52.0]}).set_index(['t', 'i'])
            L.to_parquet(frame, survey.cache, absolute_path=True)
        return subprocess.CompletedProcess(argv, 0, stderr='')

    monkeypatch.setattr(C.subprocess, 'run', run)
    before = receipt()
    first = survey.load([request], country=c)
    assert list(first.index.names) == ['i', 't']
    assert first['x'].tolist() == ([7.0] if request == GOOD else [])
    assert receipt() == before
    pd.testing.assert_frame_equal(survey.load([request]), first)
    assert calls == [False, False]  # no fake warm hit for the second request
    assert receipt() == before

    if not prior.startswith('bypass'):
        produce = True
        repaired = survey.load([BAD])
        assert repaired['x'].tolist() == [52.0]
        assert L.read_parquet_cache_hash(survey.cache) == expected_hash
        assert L.read_parquet_cache_waves(survey.cache) == [GOOD, BAD]
        assert calls == [False, False, True]
        after = receipt()
        assert after != before
        pd.testing.assert_frame_equal(survey.load([BAD]), repaired)
        assert calls == [False, False, True]
        assert receipt() == after


def test_country_fallback_full_union_evicts_and_publishes(survey, monkeypatch):
    for w in WAVES:
        (survey.country_path / w / '_/data_info.yml').write_text('{}\n')
    script = survey.country_path / '_/facts.py'
    script.write_text('# Script behavior supplied by test IO leaf\n')
    old = pd.DataFrame({'t': [GOOD], 'i': ['old'], 'x': [7.0]}).set_index(['t', 'i'])
    survey.cache.parent.mkdir(parents=True)
    L.to_parquet(old, survey.cache, absolute_path=True,
                 cache_hash='previous-orchestrator', cache_waves=[GOOD, EMPTY, ABSENT])
    writes = []

    def run(argv, *args, **kwargs):
        assert Path(argv[1]) == script
        assert not survey.cache.exists()  # full-union #866 eviction is unchanged
        new = pd.DataFrame({'t': [BAD], 'i': ['new'], 'x': [9.0]}).set_index(['t', 'i'])
        L.to_parquet(new, survey.cache, absolute_path=True)
        writes.append(True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.subprocess, 'run', run)
    c = survey.country()
    got = survey.load([BAD], country=c)
    assert got['x'].tolist() == [9.0]
    assert L.read_parquet_cache_hash(survey.cache) == c._table_cache_hash('facts', WAVES)
    assert L.read_parquet_cache_waves(survey.cache) == WAVES
    pd.testing.assert_frame_equal(survey.load([BAD]), got)
    assert writes == [True]


@pytest.mark.parametrize('route',['hook','script'])
def test_terminal_failure_retains_original_exception_object(survey,monkeypatch,route):
    import subprocess
    if route=='hook':
        error=AttributeError('sentinel-hook-failure')
        original=C.Wave.grab_data
        def fail(self,name,**kwargs):
            if self.year==BAD:raise error
            return original(self,name,**kwargs)
        monkeypatch.setattr(C.Wave,'grab_data',fail)
    else:
        survey.script()
        error=subprocess.CalledProcessError(71,['synthetic-script'],output='sentinel-out',stderr='sentinel-err')
        def fail(*args,**kwargs):raise error
        monkeypatch.setattr(C.subprocess,'run',fail)
    with pytest.raises(type(error)) as caught:
        survey.load()
    assert caught.value is error
    assert not survey.cache.exists()


@pytest.mark.parametrize('producer', ['script', 'make'])
@pytest.mark.parametrize('warm', [False, True])
@pytest.mark.parametrize('workers', [1, 2])
def test_country_output_written_by_wave_producer_proves_coverage(survey, monkeypatch, producer, warm, workers):
    monkeypatch.setenv('LSMS_BUILD_WORKERS', str(workers))
    assert P.build_workers(2) == workers
    survey.script()
    if warm:
        survey.load([GOOD])
    if producer == 'make':
        (survey.country_path / BAD / '_/Makefile').write_text('# synthetic recipe\n')

    def write_country(argv, *args, **kwargs):
        assert (argv[0] == 'make') == (producer == 'make')
        frame = pd.DataFrame({'t': [BAD], 'i': ['synthetic'], 'x': [2001.0]}).set_index(['t', 'i'])
        survey.cache.parent.mkdir(parents=True, exist_ok=True)
        L.to_parquet(frame, survey.cache, absolute_path=True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.subprocess, 'run', write_country)
    # Two requested targets exercise a real two-worker prebuild even when
    # no country output exists yet. A warm request expands through coverage.
    got = survey.load([BAD] if warm else [GOOD, BAD])
    bad = got[got.index.get_level_values('t') == BAD]
    assert len(bad) == 1 and bad['x'].tolist() == [2001.0]
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, BAD]
    survey.getters.clear()
    pd.testing.assert_frame_equal(survey.load([BAD]), bad)
    assert survey.getters == []


def test_parallel_primary_builds_join_before_ordered_shared_country_fallbacks(
        survey, monkeypatch, tmp_path):
    """A sibling write cannot certify a no-op producer (reviewer counterexample).

    Check actual execution PIDs/order, not just the requested worker count.
    The original mutual-wait race reproducer remains in the review artifacts;
    its required concurrent fallback execution is now deliberately forbidden.
    """
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '2')
    assert P.build_workers(3) == 2
    for wave in (BAD, EMPTY):
        (survey.country_path / wave / '_/data_info.yml').write_text('facts: {}\n')
        (survey.country_path / wave / '_/facts.py').write_text('# synthetic producer\n')
    survey.load([GOOD])
    events = tmp_path / 'primary-events'
    primary = C.Wave.grab_data
    parent_pid = os.getpid()
    calls = []
    repaired = False

    def getter(self, name, *, _with_origin=False):
        if self.year in (BAD, EMPTY):
            value = pd.DataFrame()
            result = (value, 'missing') if _with_origin else value
        else:
            result = primary(self, name, _with_origin=_with_origin)
        with events.open('a') as stream:
            stream.write(f'{self.year} {os.getpid()}\n')
        return result

    def produce(argv, *args, **kwargs):
        wave = Path(argv[1]).parent.parent.name
        assert wave in (BAD, EMPTY)
        # Every primary worker has finished before any legacy invocation.
        observed = [line.split() for line in events.read_text().splitlines()]
        assert {row[0] for row in observed} == {GOOD, BAD, EMPTY}
        assert all(int(row[1]) != parent_pid for row in observed)
        assert os.getpid() == parent_pid
        calls.append(wave)
        if wave == EMPTY or repaired:
            frame = pd.DataFrame({'t': [wave], 'i': ['synthetic'],
                                  'x': [float(wave)]}).set_index(['t', 'i'])
            L.to_parquet(frame, survey.cache, absolute_path=True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.Wave, 'grab_data', getter)
    monkeypatch.setattr(C.subprocess, 'run', produce)
    with refused(BAD):
        survey.load([BAD, EMPTY])
    assert calls == [BAD, EMPTY]
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, EMPTY]

    repaired = True
    events.write_text('')
    calls.clear()
    got = survey.load([BAD])
    assert calls == [BAD, EMPTY]
    assert got['x'].tolist() == [float(BAD)]
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, BAD, EMPTY]
    calls.clear()
    events.write_text('')
    pd.testing.assert_frame_equal(survey.load([BAD]), got)
    assert len(survey.load([GOOD, EMPTY])) == 2
    assert calls == [] and events.read_text() == ''


@pytest.mark.parametrize('workers', [1, 2])
def test_shared_folder_fallback_retains_per_wave_filter(survey, monkeypatch, workers):
    monkeypatch.setenv('LSMS_BUILD_WORKERS', str(workers))
    # GOOD and BAD share a physical folder; EMPTY supplies a second primary
    # target so the parallel case is real, rather than the one-target path.
    scheme_path = survey.country_path / '_/data_scheme.yml'
    scheme = yaml.safe_load(scheme_path.read_text())
    scheme['wave_folder_map'] = {BAD: GOOD}
    scheme_path.write_text(yaml.safe_dump(scheme))
    (survey.country_path / GOOD / '_/data_info.yml').write_text('facts: {}\n')
    (survey.country_path / GOOD / '_/facts.py').write_text('# shared-wave producer\n')
    primary = C.Wave.grab_data

    def getter(self, name, *, _with_origin=False):
        if self.year in (GOOD, BAD):
            value = pd.DataFrame()
            return (value, 'missing') if _with_origin else value
        return primary(self, name, _with_origin=_with_origin)

    def produce(argv, *args, **kwargs):
        assert Path(argv[1]) == survey.country_path / GOOD / '_/facts.py'
        frame = pd.DataFrame({'t': [GOOD, BAD], 'i': ['synthetic'] * 2,
                              'x': [float(GOOD), float(BAD)]}).set_index(['t', 'i'])
        out = survey.cache.parent.parent / GOOD / '_/facts.parquet'
        out.parent.mkdir(parents=True, exist_ok=True)
        L.to_parquet(frame, out, absolute_path=True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.Wave, 'grab_data', getter)
    monkeypatch.setattr(C.subprocess, 'run', produce)
    country = survey.country()
    assert country.waves == WAVES
    targets = {w: country[w].wave_folder for w in (GOOD, BAD, EMPTY)}
    assert P.build_workers(len(P.group_waves_by_target(list(targets), targets))) == workers
    got = survey.load([GOOD, BAD, EMPTY], country=country)
    assert len(got) == 2 and got.index.is_unique
    assert got.groupby(level='t')['x'].sum().to_dict() == {GOOD: float(GOOD), BAD: float(BAD)}
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, BAD, EMPTY]
    pd.testing.assert_frame_equal(survey.load([GOOD, BAD, EMPTY]), got)


def test_failed_make_write_does_not_certify_later_noop_invocation(survey, monkeypatch):
    survey.script()
    survey.load([GOOD])
    (survey.country_path / BAD / '_/Makefile').write_text('# synthetic recipe\n')
    calls = []

    def partial_then_noop(argv, *args, **kwargs):
        calls.append(argv)
        if len(calls) == 1:
            frame = pd.DataFrame({'t': [GOOD], 'i': ['synthetic'], 'x': [2000.0]}).set_index(['t', 'i'])
            L.to_parquet(frame, survey.cache, absolute_path=True)
            raise subprocess.CalledProcessError(1, argv)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.subprocess, 'run', partial_then_noop)
    with refused(BAD):
        survey.load([BAD])
    # The second call leaves the first one's output alone. It must not
    # terminate the search before the remaining targets and wave script.
    assert [c[0] for c in calls[:-1]] == ['make'] * 5
    assert Path(calls[-1][1]) == survey.country_path / BAD / '_/facts.py'
    assert BAD not in L.read_parquet_cache_waves(survey.cache)


@pytest.mark.parametrize('scenario', ['unchanged', 'failed_unchanged', 'rewritten', 'new'])
def test_country_stage_cannot_reuse_rejected_cache_but_can_produce_output(survey, monkeypatch, scenario):
    if scenario != 'new':
        old = pd.DataFrame({'t': [GOOD], 'i': ['synthetic'], 'x': [2000.0]}).set_index(['t', 'i'])
        survey.cache.parent.mkdir(parents=True, exist_ok=True)
        L.to_parquet(old, survey.cache, absolute_path=True,
                     cache_hash='previous-orchestrator', cache_waves=[GOOD, BAD])
    before = survey.cache.read_bytes() if survey.cache.exists() else None
    calls = []

    def reproduce():
        calls.append(True)
        if scenario in ('rewritten', 'new'):
            # Distinct values prove this positive came from the stage, not
            # from the fallback YAML producer's ordinary 2001.0 value.
            frame = pd.DataFrame({'t': [BAD], 'i': ['synthetic'], 'x': [91.0]}).set_index(['t', 'i'])
            survey.cache.parent.mkdir(parents=True, exist_ok=True)
            L.to_parquet(frame, survey.cache, absolute_path=True)
        elif scenario == 'failed_unchanged':
            raise RuntimeError('synthetic country stage failure')

    info = SimpleNamespace(stage_ref='dvc.yaml:all', fmt='parquet', wave=None,
                           output_path=survey.cache)
    stage = SimpleNamespace(addressing=info.stage_ref, status=lambda **kw: {}, reproduce=reproduce)

    class Repo:
        lock = nullcontext()
        stage = SimpleNamespace(load_one=lambda *args: stage)

        def __init__(self, *args, **kwargs):
            pass

        def close(self):
            pass

    monkeypatch.setattr(C, 'Repo', Repo)
    monkeypatch.setattr(C.Country, '_resolve_materialize_stages', lambda *args: [info])
    got = survey.load([BAD])
    assert len(got) == 1 and set(got.index.get_level_values('t')) == {BAD}
    assert calls == [True]
    if scenario in ('rewritten', 'new'):
        assert got['x'].tolist() == [91.0]
    else:
        assert got['x'].tolist() == [2001.0]
        assert survey.cache.read_bytes() == before
        assert L.read_parquet_cache_hash(survey.cache) == 'previous-orchestrator'

@pytest.mark.parametrize('manual', [False, True])
def test_an_expanded_missing_wave_cannot_veto_a_requested_empty(survey, manual):
    if manual:
        survey.no_repo()
    survey.script()
    country = survey.country()
    assert len(survey.load([BAD], country=country)) == 1
    survey.fault = 'missing'
    survey.getters.clear()
    frame = survey.load([EMPTY], country=country)
    assert frame.empty and 'x' in frame
    assert set(survey.getters) == {BAD, EMPTY}
    # The empty answer leaves the earlier coverage alone.
    assert L.read_parquet_cache_waves(survey.cache) == [BAD]
    survey.fault = None
    assert len(survey.load([BAD, EMPTY], country=country)) == 1


@pytest.mark.parametrize('peer', [
    'narrow', 'unmarked', 'empty', 't_column', 'foreign_wave', 'direct',
])
def test_only_the_requested_wave_can_satisfy_a_fallback(survey, monkeypatch, peer):
    survey.script()
    survey.fault = 'missing'
    (survey.country_path / BAD / '_/Makefile').write_text('# fake target\n')
    target = survey.cache.parent.parent / BAD / '_/facts.parquet'
    calls = []

    def write(path, label, **kwargs):
        frame = pd.DataFrame({'t': [label], 'i': ['synthetic'], 'x': [float(label)]})
        frame = frame.set_index(['t', 'i'])
        if peer == 'empty' and path == survey.cache:
            frame = frame.iloc[:0]
        if peer == 't_column' and path == survey.cache:
            frame = frame.reset_index('t')
        path.parent.mkdir(parents=True, exist_ok=True)
        L.to_parquet(frame, path, absolute_path=True, **kwargs)

    def produce(argv, *args, **kwargs):
        calls.append(argv[0])
        if len(calls) == 1:
            if peer == 'foreign_wave':
                write(target, GOOD)
            elif peer == 'direct':
                write(survey.cache, BAD)
            else:
                write(survey.cache, GOOD, cache_waves=[GOOD] if peer == 'narrow' else None)
        elif argv[0] != 'make':
            write(target, BAD)
        return subprocess.CompletedProcess(argv, 0, stderr='')

    monkeypatch.setattr(C.subprocess, 'run', produce)
    got = survey.load([GOOD, BAD])
    assert got.groupby(level='t').x.sum().to_dict() == {GOOD: float(GOOD), BAD: float(BAD)}
    assert (calls == ['make']) == (peer == 'direct')
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, BAD]


@pytest.mark.parametrize("output", ["wave", "private", "country"])
@pytest.mark.parametrize("column", [False, True])
@pytest.mark.parametrize("label", [BAD, int(BAD)])
def test_script_year_matches_the_served_wave_and_warm_subset(
        survey, monkeypatch, output, column, label):
    survey.script()
    survey.fault = 'missing'

    def produce(argv, *args, **kwargs):
        path = {"wave": survey.cache.parent.parent / BAD / '_/facts.parquet',
                "private": Path(kwargs['env'][C._WAVE_RESULT]),
                "country": survey.cache}[output]
        frame = pd.DataFrame({'t': [label], 'i': ['invented'], 'x': [7.0]}).set_index(['t', 'i'])
        if column:
            frame = frame.reset_index('t')
        path.parent.mkdir(parents=True, exist_ok=True)
        L.to_parquet(frame, path, absolute_path=True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.subprocess, 'run', produce)
    both = survey.load([GOOD, BAD])
    assert both.groupby(level='t').x.sum().to_dict() == {GOOD: float(GOOD), BAD: 7.0}
    assert L.read_parquet_cache_waves(survey.cache) == [GOOD, BAD]
    survey.getters.clear()
    assert survey.load([BAD]).x.tolist() == [7.0]
    assert not survey.getters


@pytest.mark.parametrize('output', ['public', 'retained'])
@pytest.mark.parametrize('missing', ['i', 'x', 'all'])
def test_unrelated_empty_parquet_cannot_complete_a_wave(survey, monkeypatch, output, missing):
    survey.script()
    survey.fault = 'missing'

    def empty_file(argv, *, env, **kwargs):
        data = pd.DataFrame({'t': [BAD], 'i': ['row'], 'x': [1.]})
        if missing == 'all':
            frame = pd.DataFrame()
        else:
            frame = data.set_index(['t', 'i']).rename_axis(
                index={'i': 'q'} if missing == 'i' else {}).rename(
                columns={'x': 'z'} if missing == 'x' else {}).iloc[:0]
        path = (Path(env[C._WAVE_RESULT]) if output == 'retained' else
                survey.cache.parent.parent / BAD / '_' / 'facts.parquet')
        path.parent.mkdir(exist_ok=True, parents=True)
        L.to_parquet(frame, path, absolute_path=True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.subprocess, 'run', empty_file)
    with pytest.raises(C.LostWaveError) as exc:
        survey.load([GOOD, BAD])
    assert exc.value.waves == (BAD,)
    if survey.cache.exists():
        assert BAD not in L.read_parquet_cache_waves(survey.cache)


@pytest.mark.parametrize('candidate', ['foreign', 'foreign-empty', 'unverifiable', 'undated', 'current'])
def test_legacy_wave_checks_the_country_publication_before_reusing_it(
        survey, monkeypatch, candidate):
    survey.script()
    survey.fault = 'missing'
    expected = survey.country()._table_cache_hash('facts', [GOOD, BAD])
    assert expected

    def publish(argv, **kwargs):
        # A second process completes its own B while our script exits
        # successfully without writing a wave file.
        other = pd.DataFrame({'t': [BAD], 'i': ['row'], 'x': [88.]}).set_index(['t', 'i'])
        markers = {'cache_hash': expected if candidate == 'current' else 'other-inputs',
                   'cache_waves': [BAD]}
        if candidate == 'foreign-empty':
            other = other.iloc[:0]
        elif candidate == 'unverifiable':
            del markers['cache_hash']
        elif candidate == 'undated':
            other = other.droplevel('t')
            markers = {}
        survey.cache.parent.mkdir(exist_ok=True, parents=True)
        L.to_parquet(other, survey.cache, absolute_path=True, **markers)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.subprocess, 'run', publish)
    if candidate == 'current':
        out = survey.load([GOOD, BAD])
        assert out.xs(BAD, level='t').x.tolist() == [88.]
    else:
        with pytest.raises(C.LostWaveError) as exc:
            survey.load([GOOD, BAD])
        assert exc.value.waves == (BAD,)
        if survey.cache.exists() and L.read_parquet_cache_hash(survey.cache) == expected:
            assert L.read_parquet_cache_waves(survey.cache) == [GOOD]
            assert set(L.get_dataframe(survey.cache).index.unique('t')) == {GOOD}


@pytest.mark.parametrize('shared', [False, True])
def test_only_a_single_visit_folder_supplies_the_year_on_an_empty_wave(
        survey, monkeypatch, shared):
    survey.script()
    survey.fault = 'missing'
    if shared:
        path = survey.country_path / '_/data_scheme.yml'
        schema = yaml.safe_load(path.read_text())
        schema['wave_folder_map'] = {EMPTY: BAD}
        path.write_text(yaml.safe_dump(schema))

    def empty_file(argv, *, env, **kwargs):
        frame = pd.DataFrame({'i': ['row'], 'x': [1.]}).set_index('i').iloc[:0]
        L.to_parquet(frame, Path(env[C._WAVE_RESULT]), absolute_path=True)
        return subprocess.CompletedProcess(argv, 0)

    monkeypatch.setattr(C.subprocess, 'run', empty_file)
    if shared:
        with pytest.raises(C.LostWaveError) as exc:
            survey.load([GOOD, BAD])
        assert exc.value.waves == (BAD,)
    else:
        assert set(survey.load([GOOD, BAD]).index.unique('t')) == {GOOD}
        assert L.read_parquet_cache_waves(survey.cache) == [GOOD, BAD]
