"""GH #1829: a cold Nigeria post-planting housing request is its own typed empty.

Ruling (option B, @ligon 2026-12-01).  The W1 housing script writes only
post-harvest ``2011Q1`` rows into the shared ``2010-11`` folder, so the
post-planting visit ``2010Q3`` has none.  Before the fix a cold
``housing(waves=['2010Q3'])`` sent that zero to the per-wave legacy fallback,
whose Make targets include the country rule ``$(VAR_DIR)/housing.parquet``:
every folder was built, an unavailable W2 input failed the W1-only request,
and with every input present the request published other visits' rows under
a manifest naming only ``2010Q3``.

Now the visit's own wave script runs once, the output this invocation owns
(the #1748 handoff) proves the visit's slice empty, and that typed empty is
served with no builder and no write.  A configured stage still wins, a real
producer failure still raises, a positive or mixed request hands the same
output to the ordinary builder (one W1 run), and a covered warm cache is
served as before.

The fixture style is the #1824 regression test's: the real Nigeria metadata,
wave and country scripts, Makefile, Country/Wave path and GNU Make run on
invented in-tree sources under a private countries root.  Every wave's cover
and roster exists because the Country path joins ``v`` from an all-wave
``sample`` (#1897, documented, not changed).  No survey data are read.
"""
from contextlib import nullcontext
import importlib.util
from pathlib import Path
import os
import shutil
import subprocess
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as R
from lsms_library import country as C
from lsms_library import local_tools as L
from lsms_library.local_tools import format_id, read_parquet_cache_waves
from lsms_library.paths import countries_root, data_root


pytestmark = pytest.mark.skipif(
    shutil.which('make') is None or os.name == 'nt',
    reason='requires POSIX GNU Make',
)

SOURCE = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Nigeria'
_spec = importlib.util.spec_from_file_location('_gh1829_nigeria', SOURCE / '_/nigeria.py')
NIGERIA = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(NIGERIA)

W1, W2 = '2010-11', '2012-13'
PP, PH = '2010Q3', '2011Q1'
HOUSEHOLDS = (10001, 10002, 10003)
EAS = (10, 10, 20)
GEO = {'state': {1: 'abia'}, 'zone': {1: 'south east'},
       'sector': {1: 'urban', 2: 'rural'}}
#: Each folder's housing input and its (roof, floor) variables, as the wave
#: scripts name them.  W1/W2 map lower-case labels; W3-W5 strip a "1. " prefix.
HOUSING = {
    '2010-11': ('Post Harvest Wave 1/Household/sect8_harvestw1.dta', 's8q7', 's8q8'),
    '2012-13': ('Post Harvest Wave 2/Household/sect8_harvestw2.dta', 's8q7', 's8q8'),
    '2015-16': ('sect11_plantingw3.dta', 's11q7', 's11q8'),
    '2018-19': ('sect11_plantingw4.dta', 's11q7', 's11q8'),
    '2023-24': ('Post Harvest Wave 5/Household/sect9_harvestw5.dta', 's9q10', 's9q11'),
}
ROOF, FLOOR = (1, 2, 1), (2, 1, 1)
#: The served labels: the W1 script's own mapping, then Nigeria's
#: ``categorical_mapping.org`` Roof/Floor tables (Grass -> Thatch, ...).
W1_ROOF = {1: 'Iron Sheets', 2: 'Thatch'}
W1_FLOOR = {1: 'Cement', 2: 'Earth'}


def location(members=1):
    """Every invented household in state 1, LGA 101, a real (nonzero) EA."""
    n = len(HOUSEHOLDS) * members
    frame = pd.DataFrame({
        'hhid': np.repeat(np.array(HOUSEHOLDS, dtype='int32'), members),
        'state': np.ones(n, dtype='int8'),
        'lga': np.full(n, 101, dtype='int16'),
        'ea': np.repeat(np.array(EAS, dtype='int16'), members),
        'zone': np.ones(n, dtype='int8'),
        'sector': np.repeat(np.array([1, 2, 2], dtype='int8'), members),
    })
    return frame, dict(GEO)


def cover_files(folder):
    """``{relative path: (frame, value labels)}`` for one folder's sample inputs
    (the #1824 fixture's, from the producer's own ``ROUND_COVERS``)."""
    spec = NIGERIA.ROUND_COVERS[folder]
    files = {}
    for rnd in ('pp', 'ph'):
        frame, labels = location()
        for weight in dict.fromkeys([spec['weight'], spec['panel_weight']]):
            frame[weight] = np.array([1.5, 2.5, 3.5])
        frame[spec[rnd + '_result']] = np.ones(len(frame), dtype='int8')
        labels[spec[rnd + '_result']] = {1: 'completed'}
        strata = spec['strata']
        if isinstance(strata, tuple):
            frame[strata[0]] = np.ones(len(frame), dtype='int8')
        elif strata not in frame:
            frame[strata] = np.ones(len(frame), dtype='int8')
            labels[strata] = {1: 'south east urban'}
        same = NIGERIA._PH_SAME_LOCATION.get(folder)
        if rnd == 'ph' and same:
            frame[same[0]] = np.full(len(frame), int(same[1]), dtype='int8')
            labels[same[0]] = {int(same[1]): sorted(same[2])[0]}
        files[spec[rnd]] = (frame, labels)
        files[spec[rnd + '_roster']] = location(members=2)
        if spec.get(rnd + '_supplement'):
            files[spec[rnd + '_supplement']] = location()
    return files


def housing_file(folder):
    """One folder's invented housing input with labelled roof/floor codes."""
    relative, roof, floor = HOUSING[folder]
    numbered = folder not in (W1, W2)
    names = {1: 'iron sheets', 2: 'grass'}, {1: 'smooth cement', 2: 'smoothed mud'}
    if numbered:
        names = tuple({k: f'{k}. {v.upper()}' for k, v in d.items()} for d in names)
    frame = pd.DataFrame({'hhid': np.array(HOUSEHOLDS, dtype='int32'),
                          roof: np.array(ROOF, dtype='int8'),
                          floor: np.array(FLOOR, dtype='int8')})
    return relative, frame, {roof: names[0], floor: names[1]}


def oracle():
    """The served W1 post-harvest rows, from the invented codes directly."""
    rows = [(PH, format_id(h), W1_ROOF[r], W1_FLOOR[f])
            for h, r, f in zip(HOUSEHOLDS, ROOF, FLOOR)]
    return _plain(pd.DataFrame(rows, columns=['t', 'i', 'Roof', 'Floor']))


def _plain(flat):
    """Values only: object dtype, (t, i) index, sorted."""
    flat = flat[['t', 'i', 'Roof', 'Floor']].astype(object)
    return flat.set_index(['t', 'i']).sort_index()


def served(frame):
    """Roof/Floor at (t, i), after checking the joined cluster identity."""
    flat = frame.reset_index()
    expected = {format_id(h): f'1/101/{ea}' for h, ea in zip(HOUSEHOLDS, EAS)}
    assert flat['v'].tolist() == flat['i'].map(expected).tolist()
    return _plain(flat)


def folder_of(run):
    """The physical folder a housing producer run builds, or 'country'."""
    kind, target = run
    path = Path(target)
    if kind == 'make' and path.parent.name != '_':
        return 'country'                       # .../var/housing.parquet
    folder = path.parent.parent.name
    return 'country' if folder == 'Nigeria' else folder


@pytest.fixture
def nigeria(tmp_path, monkeypatch):
    root, data = tmp_path / 'countries', tmp_path / 'data'
    target = root / 'Nigeria'
    ignore = shutil.ignore_patterns('__pycache__', '*.pyc', '*.parquet')
    shutil.copytree(SOURCE / '_', target / '_', ignore=ignore)
    for folder in NIGERIA.Waves:
        shutil.copytree(SOURCE / folder / '_', target / folder / '_', ignore=ignore)

    monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(root))
    monkeypatch.setenv('LSMS_DATA_DIR', str(data))
    monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
    monkeypatch.setenv('LSMS_SKIP_AUTH', '1')
    monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
    monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
    monkeypatch.setenv('PYTHONDONTWRITEBYTECODE', '1')
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    monkeypatch.delenv('LSMS_BUILD_BACKEND', raising=False)
    monkeypatch.delenv('VAR_DIR', raising=False)
    countries_root.cache_clear()
    data_root.cache_clear()
    C._REBUILD_HISTORY.clear()

    commands = []
    original_run = subprocess.run

    def spy(cmd, *args, **kwargs):
        commands.append([str(part) for part in cmd])
        return original_run(cmd, *args, **kwargs)

    monkeypatch.setattr(subprocess, 'run', spy)

    def write(folder, relative, frame, labels=None):
        path = target / folder / 'Data' / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_stata(path, write_index=False, version=118, value_labels=labels)

    class Fixture:
        cache = data / 'Nigeria/var/housing.parquet'

        def survey(self, missing=()):
            """Every wave's sample inputs and every housing input but *missing*."""
            for folder in NIGERIA.Waves:
                for relative, (frame, labels) in cover_files(folder).items():
                    write(folder, relative, frame, labels)
                if folder not in missing:
                    relative, frame, labels = housing_file(folder)
                    write(folder, relative, frame, labels)

        def repo(self, route):
            if route == 'no_stage':
                class NoStageRepo:
                    def __init__(self, *args, **kwargs):
                        pass

                    def close(self):
                        pass

                monkeypatch.setattr(C, 'Repo', NoStageRepo)
                monkeypatch.setattr(C.Country, '_resolve_materialize_stages',
                                    lambda *args: [])
            else:
                def missing(*args, **kwargs):
                    raise C.DvcException('invented unavailable repo')
                monkeypatch.setattr(C, 'Repo', missing)

        def stage(self, frame):
            """A configured, clean DVC stage that owns the PP visit's output."""
            path = tmp_path / 'stages' / 'housing_pp.parquet'
            path.parent.mkdir(parents=True)
            L.to_parquet(frame, path, absolute_path=True)
            info = SimpleNamespace(stage_ref='dvc.yaml:housing_pp', fmt='parquet',
                                   wave=PP, output_path=path)
            stage = SimpleNamespace(addressing=info.stage_ref,
                                    status=lambda **kw: {}, reproduce=lambda: None)

            class StageRepo:
                lock = nullcontext()
                stage = SimpleNamespace(load_one=lambda *args: stage)

                def __init__(self, *args, **kwargs):
                    pass

                def close(self):
                    pass

            def resolve(country, method, waves):
                # The real resolver is all-or-none per request (country.py).
                return [info] if method == 'housing' and list(map(str, waves)) == [PP] else []

            monkeypatch.setattr(C, 'Repo', StageRepo)
            monkeypatch.setattr(C.Country, '_resolve_materialize_stages', resolve)

        def country(self):
            return C.Country('Nigeria', preload_panel_ids=False)

        start = 0

        def request(self, waves):
            self.start = len(commands)
            return self.country().housing(waves=waves)

        def runs(self):
            """Housing producer runs of the last request: (kind, target).

            A ``make -n`` dry run executes no recipe and is not a run."""
            out = []
            for cmd in commands[self.start:]:
                if Path(cmd[0]).name == 'make':
                    if cmd[-1].endswith('housing.parquet') and '-n' not in cmd:
                        out.append(('make', cmd[-1]))
                elif len(cmd) > 1 and Path(cmd[1]).name == 'housing.py':
                    out.append(('python', cmd[1]))
            return out

        def outputs(self):
            return sorted(p.relative_to(data).as_posix()
                          for p in data.rglob('housing.parquet'))

        def coverage(self):
            return read_parquet_cache_waves(self.cache) if self.cache.exists() else None

        def handoffs(self):
            return list(data.rglob(f'{L._WAVE_HANDOFF_PREFIX}*'))

    yield Fixture()
    countries_root.cache_clear()
    data_root.cache_clear()


def assert_one_w1_run(nigeria):
    """Exactly one W1 housing producer run, and no W2 or country build."""
    assert [folder_of(r) for r in nigeria.runs()] == [W1], nigeria.runs()


@pytest.mark.parametrize('route', ['no_stage', 'no_repo'])
@pytest.mark.parametrize('w2', ['unavailable', 'available'])
def test_cold_pp_visit_is_its_typed_empty_and_is_never_stamped(nigeria, route, w2):
    nigeria.survey(missing=(W2,) if w2 == 'unavailable' else ())
    nigeria.repo(route)

    pp = nigeria.request([PP])

    assert len(pp) == 0
    assert_one_w1_run(nigeria)
    assert not nigeria.cache.exists()          # served, not stamped
    assert not [p for p in nigeria.outputs() if W2 in p]
    assert not nigeria.handoffs() and C._PROVEN_WAVE_OUTPUTS.get() is None

    # Not cached, so a repeat is proved again from its own single W1 run.
    again = nigeria.request([PP])
    pd.testing.assert_frame_equal(again, pp)
    assert_one_w1_run(nigeria)
    assert not nigeria.cache.exists()

    # The positive visit: its own rows from one W1 run, stamped with only itself.
    ph = nigeria.request([PH])
    pd.testing.assert_frame_equal(served(ph), oracle())
    assert_one_w1_run(nigeria)
    assert nigeria.coverage() == [PH]
    # The proven empty is the positive frame's own typed zero-row slice.
    pd.testing.assert_frame_equal(pp, ph.iloc[:0])

    # A later PP request beside that cache leaves its bytes and manifest alone.
    before = nigeria.cache.read_bytes()
    pd.testing.assert_frame_equal(nigeria.request([PP]), pp)
    assert_one_w1_run(nigeria)
    assert nigeria.cache.read_bytes() == before


#: The other four housing visits whose own folder script writes only the
#: sibling visit (#1281 inventory: 2012Q3 -> 2013Q1, 2016Q1 -> 2015Q3,
#: 2019Q1 -> 2018Q3, 2023Q3 -> 2024Q1).
@pytest.mark.parametrize('visit, folder', [('2012Q3', '2012-13'), ('2016Q1', '2015-16'),
                                           ('2019Q1', '2018-19'), ('2023Q3', '2023-24')])
def test_other_housing_visits_need_only_their_own_folder(nigeria, visit, folder):
    nigeria.survey(missing=tuple(f for f in NIGERIA.Waves if f != folder))
    nigeria.repo('no_repo')

    result = nigeria.request([visit])

    assert len(result) == 0
    assert [folder_of(r) for r in nigeria.runs()] == [folder], nigeria.runs()
    assert not nigeria.cache.exists()


def test_mixed_request_hands_one_w1_output_to_the_builder(nigeria):
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')

    both = nigeria.request([PP, PH])

    pd.testing.assert_frame_equal(served(both), oracle())
    assert_one_w1_run(nigeria)
    assert nigeria.coverage() == [PH]           # the proven PP visit is not claimed
    assert not nigeria.handoffs()

    # The same coverage now serves the positive visit warm, with no producer.
    pd.testing.assert_frame_equal(served(nigeria.request([PH])), oracle())
    assert nigeria.runs() == []


def test_configured_stage_outranks_the_proof(nigeria):
    nigeria.survey(missing=(W2,))
    positive = pd.DataFrame({'t': [PP], 'i': [format_id(HOUSEHOLDS[0])],
                             'Roof': ['Concrete'], 'Floor': ['Wood']}).set_index(['t', 'i'])
    nigeria.stage(positive)

    result = nigeria.request([PP])

    assert nigeria.runs() == []                 # neither the proof nor a builder ran W1
    flat = result.reset_index()
    assert flat[['t', 'i', 'Roof', 'Floor']].astype(object).values.tolist() == [
        [PP, format_id(HOUSEHOLDS[0]), 'Concrete', 'Wood']]


@pytest.mark.parametrize('visit', [PP, PH])
def test_w1_producer_failure_raises_without_w2_or_output(nigeria, visit):
    nigeria.survey(missing=(W1,))
    nigeria.repo('no_repo')

    with pytest.raises(subprocess.CalledProcessError):
        nigeria.request([visit])

    assert_one_w1_run(nigeria)
    assert nigeria.outputs() == []
    assert not nigeria.handoffs()


def test_covered_warm_cache_is_served_without_a_producer(nigeria):
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')
    country = nigeria.country()
    warm = oracle().iloc[:1]
    nigeria.cache.parent.mkdir(parents=True)
    L.to_parquet(warm, nigeria.cache, absolute_path=True,
                 cache_hash=country._table_cache_hash('housing', list(country.waves)),
                 cache_waves=list(country.waves))
    before = nigeria.cache.read_bytes()

    assert len(nigeria.request([PP])) == 0
    assert nigeria.runs() == []
    assert len(nigeria.request([PH])) == 1
    assert nigeria.runs() == []
    assert nigeria.cache.read_bytes() == before


def test_explicit_make_backend_keeps_its_whole_country_contract(nigeria, monkeypatch):
    """Make compatibility stays: explicit Make still needs every folder."""
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')
    monkeypatch.setenv('LSMS_BUILD_BACKEND', 'make')

    with pytest.raises(subprocess.CalledProcessError) as failure:
        nigeria.request([PP])

    # Its private transaction still prepares every declared folder, so the
    # refused W2 input fails the W1-only request; nothing is published.
    assert Path(failure.value.cmd[-1]).parent.parent.name == W2
    assert not nigeria.cache.exists()


def test_the_route_is_outside_every_build_fingerprint():
    """The new route moves no cache hash: none of it is fingerprint text."""
    route = {f'lsms_library.country.Country.{name}' for name in (
        '_serve_with_proven_empty_visits', '_proven_visit_candidates',
        '_wave_target_has_rule', '_servable_cached_waves', '_prove_empty_visits',
        '_finish_proven_empty')}
    route.add('lsms_library.country._handed_wave_output')
    assert route <= R._EXCLUDED_CALLABLES
    R.clear_caches()
    seen, parts = set(), []
    for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    names = {p.split('=')[0] for p in parts}
    callers = {'lsms_library.country.Country.__getattr__',
               'lsms_library.country.Country.test_all_data_schemes',
               'lsms_library.country.Wave._fresh_script_parquet'}
    assert not (route | callers) & names
