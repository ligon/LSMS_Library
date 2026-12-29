"""GH #1829: a cold request for logical visits that all prove empty is that typed empty.

Ruling (option B, @ligon 2026-12-01; strict form the same day).  The Nigeria
W1 housing script writes only post-harvest ``2011Q1`` rows into the shared
``2010-11`` folder, so the post-planting visit ``2010Q3`` has none.  Before the
fix a cold ``housing(waves=['2010Q3'])`` sent that zero to the per-wave legacy
fallback, whose Make targets include the country rule
``$(VAR_DIR)/housing.parquet``: every folder was built, an unavailable W2 input
failed the W1-only request, and with every input present the request
published other visits' rows under a manifest naming only ``2010Q3``.

Now the visit's own wave script runs once, the output this invocation owns
(the #1748 handoff) proves the visit's slice empty, and that typed empty is
served with no builder and no write -- but only when EVERY requested visit
proves empty.  Positive, mixed and refused requests take the ordinary route,
reading the bytes the proof already produced (one producer run).  A
configured stage still wins, a real producer failure still raises, and a
covered warm cache is served as before.

The fixture style is the #1824 regression test's: the real country metadata,
wave and country scripts, Makefile, Country/Wave path and GNU Make run on
invented in-tree sources under a private countries root.  Producer runs are
counted by a line prepended to each copied script, so a ``make`` that finds
its target up to date is not a run.  Nigeria's cases keep every wave's cover
and roster because the Country path joins ``v`` from an all-wave ``sample``
(#1897, documented, not changed); the Tanzania and GhanaAHIES cases replace
that join with the identity instead.  No survey data are read.
"""
from contextlib import nullcontext
import errno
import importlib.util
from pathlib import Path
import os
import shutil
import subprocess
import textwrap
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from lsms_library import _build_registry as R
from lsms_library import country as C
from lsms_library import local_tools as L
from lsms_library.errors import DeclaredWaveConfigError
from lsms_library.local_tools import format_id, read_parquet_cache_waves
from lsms_library.paths import countries_root, data_root


pytestmark = pytest.mark.skipif(
    shutil.which('make') is None or os.name == 'nt',
    reason='requires POSIX GNU Make',
)

COUNTRIES = Path(__file__).resolve().parents[1] / 'lsms_library/countries'
SOURCE = COUNTRIES / 'Nigeria'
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
RUN_LOG = 'GH1829_RUN_LOG'
#: Prepended to each copied producer script: one line per actual execution,
#: naming the folder it ran in (the country script logs its country).
LOGGER = (f"import os as _gh1829_os, pathlib as _gh1829_path\n"
          f"with open(_gh1829_os.environ['{RUN_LOG}'], 'a') as _gh1829_log:\n"
          f"    _gh1829_log.write(_gh1829_path.Path.cwd().parent.name + '\\n')\n")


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


def proven(frame):
    """Was this frame answered by the proven-empty route (an unstored answer)?"""
    return frame.attrs.get(C._CONSTRUCTED_EMPTY_ATTR) is True


class Harness:
    """A private copy of one country's metadata and scripts, with invented data."""

    def __init__(self, tmp_path, monkeypatch, name, table, folders):
        self.root = tmp_path / 'countries'
        self.data = tmp_path / 'data'
        self.target = self.root / name
        self.name, self.table, self.monkeypatch = name, table, monkeypatch
        self.log = tmp_path / 'runs.log'
        ignore = shutil.ignore_patterns('__pycache__', '*.pyc', '*.parquet')
        shutil.copytree(COUNTRIES / name / '_', self.target / '_', ignore=ignore)
        for folder in folders:
            shutil.copytree(COUNTRIES / name / folder / '_', self.target / folder / '_',
                            ignore=ignore)
        for script in [self.target / '_' / f'{table}.py',
                       *(self.target / f / '_' / f'{table}.py' for f in folders)]:
            if script.exists():
                self.prepend(script, '')

        monkeypatch.setenv('LSMS_COUNTRIES_ROOT', str(self.root))
        monkeypatch.setenv('LSMS_DATA_DIR', str(self.data))
        monkeypatch.setenv('LSMS_ALLOW_INTREE_SOURCES', '1')
        monkeypatch.setenv('LSMS_SKIP_AUTH', '1')
        monkeypatch.setenv('LSMS_BUILD_WORKERS', '1')
        monkeypatch.setenv('LSMS_ISSUES_LOG', str(tmp_path / 'issues.log'))
        monkeypatch.setenv('PYTHONDONTWRITEBYTECODE', '1')
        monkeypatch.setenv(RUN_LOG, str(self.log))
        monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
        monkeypatch.delenv('LSMS_BUILD_BACKEND', raising=False)
        monkeypatch.delenv('VAR_DIR', raising=False)
        countries_root.cache_clear()
        data_root.cache_clear()
        C._REBUILD_HISTORY.clear()
        self.cache = self.data / name / 'var' / f'{table}.parquet'
        self.start = 0

    def prepend(self, script, head='', tail=''):
        """Re-write a copied producer: run logger, then *head*, original, *tail*."""
        text = script.read_text()
        if text.startswith(LOGGER):
            text = text[len(LOGGER):]
        script.write_text(LOGGER + head + text + tail)

    def write(self, folder, relative, frame, labels=None):
        path = self.target / folder / 'Data' / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        frame.to_stata(path, write_index=False, version=118, value_labels=labels)

    def repo(self, route='no_repo'):
        if route == 'no_stage':
            class NoStageRepo:
                def __init__(self, *args, **kwargs):
                    pass

                def close(self):
                    pass

            self.monkeypatch.setattr(C, 'Repo', NoStageRepo)
            self.monkeypatch.setattr(C.Country, '_resolve_materialize_stages',
                                     lambda *args: [])
        else:
            def missing(*args, **kwargs):
                raise C.DvcException('invented unavailable repo')
            self.monkeypatch.setattr(C, 'Repo', missing)

    def country(self, **attrs):
        country = C.Country(self.name, preload_panel_ids=False)
        for key, value in attrs.items():
            setattr(country, key, value)
        return country

    def request(self, waves, **attrs):
        self.start = len(self.all_runs())
        return getattr(self.country(**attrs), self.table)(waves=waves)

    def all_runs(self):
        return self.log.read_text().split() if self.log.exists() else []

    def runs(self):
        """Producer scripts actually executed by the last request, by folder."""
        return self.all_runs()[self.start:]

    def outputs(self):
        return sorted(p.relative_to(self.data).as_posix()
                      for p in self.data.rglob(f'{self.table}.parquet'))

    def coverage(self):
        return read_parquet_cache_waves(self.cache) if self.cache.exists() else None

    def handoffs(self):
        return list(self.data.rglob(f'{L._WAVE_HANDOFF_PREFIX}*'))


class NigeriaHousing(Harness):
    def __init__(self, tmp_path, monkeypatch):
        super().__init__(tmp_path, monkeypatch, 'Nigeria', 'housing', list(NIGERIA.Waves))
        self.tmp_path = tmp_path

    def survey(self, missing=()):
        """Every wave's sample inputs and every housing input but *missing*."""
        for folder in NIGERIA.Waves:
            for relative, (frame, labels) in cover_files(folder).items():
                self.write(folder, relative, frame, labels)
            if folder not in missing:
                relative, frame, labels = housing_file(folder)
                self.write(folder, relative, frame, labels)

    def script(self, folder):
        return self.target / folder / '_' / 'housing.py'

    def stage(self, frame):
        """A configured, clean DVC stage that owns the PP visit's output."""
        path = self.tmp_path / 'stages' / 'housing_pp.parquet'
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

        self.monkeypatch.setattr(C, 'Repo', StageRepo)
        self.monkeypatch.setattr(C.Country, '_resolve_materialize_stages', resolve)


@pytest.fixture
def nigeria(tmp_path, monkeypatch):
    yield NigeriaHousing(tmp_path, monkeypatch)
    countries_root.cache_clear()
    data_root.cache_clear()


# ---------------------------------------------------------------------------
# Nigeria housing: the reproduced defect and the ruling's conditions
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('route', ['no_stage', 'no_repo'])
@pytest.mark.parametrize('w2', ['unavailable', 'available'])
def test_cold_pp_visit_is_its_typed_empty_and_is_never_stamped(nigeria, route, w2):
    nigeria.survey(missing=(W2,) if w2 == 'unavailable' else ())
    nigeria.repo(route)

    pp = nigeria.request([PP])

    assert len(pp) == 0 and proven(pp)
    assert nigeria.runs() == [W1]
    assert not nigeria.cache.exists()          # served, not stamped
    assert not [p for p in nigeria.outputs() if W2 in p]
    assert not nigeria.handoffs() and C._PROVEN_WAVE_OUTPUTS.get() is None

    # Not cached, so a repeat is proved again from its own single W1 run.
    again = nigeria.request([PP])
    pd.testing.assert_frame_equal(again, pp)
    assert nigeria.runs() == [W1]
    assert not nigeria.cache.exists()

    # The positive visit: its own rows from one W1 run, stamped with only itself.
    ph = nigeria.request([PH])
    pd.testing.assert_frame_equal(served(ph), oracle())
    assert nigeria.runs() == [W1]
    assert nigeria.coverage() == [PH]
    # The proven empty is the positive frame's own typed zero-row slice.
    pd.testing.assert_frame_equal(pp, ph.iloc[:0])

    # A later PP request beside that cache leaves its bytes and manifest alone.
    before = nigeria.cache.read_bytes()
    pd.testing.assert_frame_equal(nigeria.request([PP]), pp)
    assert nigeria.runs() == [W1]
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

    assert len(result) == 0 and proven(result)
    assert nigeria.runs() == [folder]
    assert not nigeria.cache.exists()


def test_mixed_request_keeps_the_ordinary_route_with_one_w1_run(nigeria, monkeypatch):
    """Strict option B: a mixed request is not narrowed.  As on development it
    runs W1 once, needs no W2, stamps both visits and then stays warm -- even
    while every housing producer is refused (reviewer probe repeat_unavail)."""
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')

    both = nigeria.request([PP, PH])

    pd.testing.assert_frame_equal(served(both), oracle())
    assert not proven(both)
    assert nigeria.runs() == [W1]
    assert nigeria.coverage() == [PP, PH]
    assert not nigeria.handoffs()

    allowed = subprocess.run

    def refuse(cmd, *args, **kwargs):
        argv = [str(part) for part in cmd]
        if any('housing' in part for part in argv) and '-n' not in argv:
            raise subprocess.CalledProcessError(2, cmd, 'invented: producer unavailable')
        return allowed(cmd, *args, **kwargs)

    monkeypatch.setattr(subprocess, 'run', refuse)
    for waves in ([PP, PH], [PP], [PH]):
        again = nigeria.request(waves)
        assert nigeria.runs() == [], waves
        assert len(again) == (0 if waves == [PP] else 3)
    pd.testing.assert_frame_equal(served(nigeria.request([PP, PH])), oracle())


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


def test_direct_empty_proof_keeps_the_declared_wave_failure(nigeria, monkeypatch):
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')
    original = C.Wave.grab_data
    bad_source = KeyError('housing_source_column')

    def broken_visit(wave, name, **kwargs):
        if wave.year == PP and name == 'housing':
            assert kwargs == {'_with_origin': True}
            raise bad_source
        return original(wave, name, **kwargs)

    monkeypatch.setattr(C.Wave, 'grab_data', broken_visit)
    with pytest.raises(DeclaredWaveConfigError) as exc:
        nigeria.request([PP])
    assert str(exc.value) == (
        "Nigeria/2010Q3: declared table 'housing' failed with KeyError: "
        "'housing_source_column'. Check this wave's configuration and source columns."
    )
    assert exc.value.__cause__ is bad_source
    assert nigeria.runs() == [W1]
    assert not nigeria.cache.exists()
    assert not nigeria.handoffs() and C._PROVEN_WAVE_OUTPUTS.get() is None


@pytest.mark.parametrize('visit', [PP, PH])
def test_w1_producer_failure_raises_without_w2_or_output(nigeria, visit):
    nigeria.survey(missing=(W1,))
    nigeria.repo('no_repo')

    with pytest.raises(subprocess.CalledProcessError):
        nigeria.request([visit])

    assert nigeria.runs() == [W1]
    assert nigeria.outputs() == []
    assert not nigeria.handoffs()


def test_covered_warm_cache_is_served_without_a_producer(nigeria):
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')
    country = nigeria.country()
    nigeria.cache.parent.mkdir(parents=True)
    L.to_parquet(oracle().iloc[:1], nigeria.cache, absolute_path=True,
                 cache_hash=country._table_cache_hash('housing', list(country.waves)),
                 cache_waves=list(country.waves))
    before = nigeria.cache.read_bytes()

    assert len(nigeria.request([PP])) == 0
    assert nigeria.runs() == []
    assert len(nigeria.request([PH])) == 1
    assert nigeria.runs() == []
    assert nigeria.cache.read_bytes() == before


@pytest.mark.parametrize('assume', [False, True])
def test_hash_fresh_cache_without_manifest_is_served_warm(nigeria, assume):
    """A hash-fresh country cache with no #891 manifest covers every wave by the
    gate's legacy rule, with or without ``assume_cache_fresh`` (reviewer probe
    fresh_no_manifest); no producer runs even though W1's input is missing."""
    nigeria.survey(missing=(W1,))
    nigeria.repo('no_repo')
    country = nigeria.country()
    nigeria.cache.parent.mkdir(parents=True)
    L.to_parquet(oracle().iloc[:1], nigeria.cache, absolute_path=True,
                 cache_hash=country._table_cache_hash('housing', list(country.waves)))
    assert nigeria.coverage() is None

    result = nigeria.request([PP], assume_cache_fresh=assume)

    assert len(result) == 0 and not proven(result)
    assert nigeria.runs() == []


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


# ---------------------------------------------------------------------------
# The issue's acceptance cases: each is refused as proof and falls back to the
# ordinary route (the reviewer's probes).  ``proven`` is False on every answer.
# ---------------------------------------------------------------------------

_REWRITE = textwrap.dedent('''
    import pandas as _gh_pd
    from lsms_library.local_tools import to_parquet as _gh_to, get_dataframe as _gh_get
    from lsms_library.paths import data_root as _gh_root
    _gh_out = _gh_get(str(_gh_root('Nigeria') / '2010-11' / '_' / 'housing.parquet')).reset_index()
    ''')
FAULTS = {
    # exit 0 without writing the managed output
    'exit0_nowrite': ('import sys as _gh_sys; _gh_sys.exit(0)\n', ''),
    # writes its output, then fails
    'fail_after_write': ('', '\nimport sys as _gh_sys; _gh_sys.exit(3)\n'),
    # a row belonging to another folder's visit
    'foreign_rows': ('', _REWRITE + textwrap.dedent('''
        _gh_x = _gh_out.iloc[:1].copy(); _gh_x['t'] = '2012Q3'
        _gh_to(_gh_pd.concat([_gh_out, _gh_x]).set_index(['t', 'i']), 'housing.parquet')
        ''')),
    # a declared required column missing
    'wrong_schema': ('', _REWRITE + textwrap.dedent('''
        _gh_to(_gh_out.drop(columns=['Roof']).set_index(['t', 'i']), 'housing.parquet')
        ''')),
}


@pytest.mark.parametrize('fault', sorted(FAULTS))
def test_acceptance_faults_are_not_proof(nigeria, fault):
    nigeria.survey()
    nigeria.repo('no_repo')
    nigeria.prepend(nigeria.script(W1), *FAULTS[fault])

    if fault == 'fail_after_write':
        # A failed producer raises before any builder runs: one run, nothing else.
        with pytest.raises(subprocess.CalledProcessError):
            nigeria.request([PP])
        assert nigeria.runs() == [W1]
        assert not nigeria.cache.exists() and not nigeria.handoffs()
        return
    if fault == 'exit0_nowrite':
        # No owned output: the ordinary route descends to the country
        # compiler, which cannot find W1's output, as on development.
        with pytest.raises(subprocess.CalledProcessError):
            nigeria.request([PP])
        assert 'Nigeria' in nigeria.runs()
        assert not nigeria.cache.exists()
        return
    # Refused rows or schema: the ordinary route answers, stamping PP as it does.
    result = nigeria.request([PP])
    assert not proven(result)
    assert 'Nigeria' in nigeria.runs()
    assert nigeria.coverage() == [PP]


def test_acceptance_incumbent_output_is_not_proof(nigeria):
    """An earlier good W1 output is on disk; now W1 exits 0 writing nothing."""
    nigeria.survey()
    nigeria.repo('no_repo')
    nigeria.request([PH])
    nigeria.cache.unlink()                      # cold country tier; wave file kept
    assert (nigeria.data / 'Nigeria' / W1 / '_' / 'housing.parquet').exists()
    nigeria.prepend(nigeria.script(W1), *FAULTS['exit0_nowrite'])

    with pytest.raises(subprocess.CalledProcessError):
        nigeria.request([PP])

    assert nigeria.runs()[0] == W1 and 'Nigeria' in nigeria.runs()
    assert not nigeria.cache.exists()


# ---------------------------------------------------------------------------
# The rule is general: one Tanzania and one GhanaAHIES shared-folder table
# ---------------------------------------------------------------------------

def _no_sample_join(monkeypatch):
    # The all-wave `sample` join (#1897) is a separate, unchanged route; these
    # fixtures carry no covers for it.
    monkeypatch.setattr(C.Country, '_join_v_from_sample', lambda self, df: df)


@pytest.fixture
def tanzania(tmp_path, monkeypatch):
    """Tanzania food_coping: the ``2008-15`` folder carries four logical visits;
    the invented UPD file has round 2 (``2010-11``) only."""
    h = Harness(tmp_path, monkeypatch, 'Tanzania', 'food_coping',
                ['2008-15', '2019-20', '2020-21'])
    frame = pd.DataFrame({'round': np.full(3, 2, dtype='int8'),
                          'r_hhid': ['0101-001', '0101-002', '0102-001']})
    for n in range(1, 9):
        frame[f'hh_02_{n}'] = np.array([n % 8, (n + 1) % 8, 0], dtype='float64')
    h.write('2008-15', 'upd4_hh_h.dta', frame)
    h.repo('no_repo')
    _no_sample_join(monkeypatch)
    yield h
    countries_root.cache_clear()
    data_root.cache_clear()


def test_tanzania_logical_visits(tanzania):
    empty = tanzania.request(['2008-09'])
    assert len(empty) == 0 and proven(empty)
    assert tanzania.runs() == ['2008-15']
    assert not tanzania.cache.exists()

    positive = tanzania.request(['2010-11'])
    assert not proven(positive)
    assert set(positive.index.get_level_values('t')) == {'2010-11'}
    assert set(positive.index.get_level_values('i')) == {'0101-001', '0101-002', '0102-001'}
    assert tanzania.runs() == ['2008-15']
    assert tanzania.coverage() == ['2010-11']


@pytest.fixture
def ghana(tmp_path, monkeypatch):
    """GhanaAHIES food_security: four quarters share each year folder; the
    invented 2022 file has first-quarter households only."""
    h = Harness(tmp_path, monkeypatch, 'GhanaAHIES', 'food_security',
                ['2022', '2023', '2024'])
    frame = pd.DataFrame({'cluster': np.array([101, 101, 102], dtype='int16'),
                          'HholdID': np.array([1, 2, 1], dtype='int16'),
                          'quarter': ['2022Q1'] * 3})
    labels = {}
    for n in range(1, 9):
        frame[f's5q{n}'] = np.array([1, 2, 1], dtype='int8')
        labels[f's5q{n}'] = {1: 'Yes', 2: 'No'}
    h.write('2022', '2022 AHIES Q1-Q4_SEC567_edt.dta', frame, labels)
    h.repo('no_repo')
    _no_sample_join(monkeypatch)
    yield h
    countries_root.cache_clear()
    data_root.cache_clear()


def test_ghana_ahies_logical_visits(ghana):
    empty = ghana.request(['2022Q2'])
    assert len(empty) == 0 and proven(empty)
    assert ghana.runs() == ['2022']
    assert not ghana.cache.exists()

    positive = ghana.request(['2022Q1'])
    assert not proven(positive)
    assert sorted(positive.index.get_level_values('i')) == ['101-1', '101-2', '102-1']
    assert set(positive.index.get_level_values('t')) == {'2022Q1'}
    assert ghana.runs() == ['2022']
    assert ghana.coverage() == ['2022Q1']


# ---------------------------------------------------------------------------
# The route moves no cache hash, and hands the builder a path, never a frame
# ---------------------------------------------------------------------------

def test_the_route_is_outside_every_build_fingerprint():
    """The new route moves no cache hash: none of it is fingerprint text."""
    route = {f'lsms_library.country.Country.{name}' for name in (
        '_serve_with_proven_empty_visits', '_proven_visit_candidates',
        '_wave_target_has_rule', '_servable_cached_waves', '_prove_empty_visits',
        '_finish_proven_empty')}
    route |= {'lsms_library.country._handed_wave_output',
              'lsms_library.country._publish_copy_exclusively'}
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


def test_handoff_gives_grab_data_a_path_and_restores_an_evicted_output(tmp_path):
    """The builder decodes the handed file with grab_data's own (fingerprinted)
    reader, so no cached byte depends on the excluded proof code; an output the
    builder's eviction removed is put back as the producer left it."""
    retained = tmp_path / 'held' / 'facts.parquet'
    retained.parent.mkdir()
    L.to_parquet(pd.DataFrame({'x': [1.0]}, index=pd.Index(['a'], name='i')),
                 retained, absolute_path=True)
    public = tmp_path / 'facts.parquet'
    token = C._PROVEN_WAVE_OUTPUTS.set({('Land', 'facts', str(public)): retained})
    try:
        assert C._handed_wave_output('Land', 'other', [public]) is None
        assert C._handed_wave_output('Land', 'facts', [public]) == (retained, None, False)
        assert public.read_bytes() == retained.read_bytes()
        public.write_bytes(b'another writer')          # never replaced
        C._handed_wave_output('Land', 'facts', [public])
        assert public.read_bytes() == b'another writer'
        public.unlink()
        retained.unlink()                               # its directory was emptied
        assert C._handed_wave_output('Land', 'facts', [public]) is None
        assert not public.exists()
    finally:
        C._PROVEN_WAVE_OUTPUTS.reset(token)
    assert C._handed_wave_output('Land', 'facts', [public]) is None


@pytest.mark.parametrize('race', [False, True])
def test_restore_without_hard_links_never_replaces_a_racing_writer(tmp_path, monkeypatch, race):
    """Where hard links fail, the restore copies into an exclusively created
    name: a writer that publishes first -- even at the last step before ours --
    keeps its file; with no race the producer's exact bytes are restored."""
    retained = tmp_path / 'held' / 'facts.parquet'
    retained.parent.mkdir()
    L.to_parquet(pd.DataFrame({'x': [1.0]}, index=pd.Index(['a'], name='i')),
                 retained, absolute_path=True)
    public = tmp_path / 'facts.parquet'
    real_open, real_replace = os.open, os.replace

    def is_public(path):
        try:
            return Path(os.fsdecode(path)).absolute() == public
        except TypeError:
            return False

    def writer():
        if race and not public.exists():
            public.write_bytes(b'racing writer')

    def no_link(*args, **kwargs):
        raise OSError(errno.EPERM, 'invented: no hard links here')

    def opening(path, flags, *args, **kwargs):
        if is_public(path):
            writer()
        return real_open(path, flags, *args, **kwargs)

    def replacing(source, target, *args, **kwargs):
        if is_public(target):
            writer()
        return real_replace(source, target, *args, **kwargs)

    monkeypatch.setattr(os, 'link', no_link)
    monkeypatch.setattr(os, 'open', opening)
    monkeypatch.setattr(os, 'replace', replacing)
    token = C._PROVEN_WAVE_OUTPUTS.set({('Land', 'facts', str(public)): retained})
    try:
        assert C._handed_wave_output('Land', 'facts', [public]) == (retained, None, False)
    finally:
        C._PROVEN_WAVE_OUTPUTS.reset(token)
    expected = b'racing writer' if race else retained.read_bytes()
    assert public.read_bytes() == expected
    assert sorted(p.name for p in tmp_path.iterdir()) == ['facts.parquet', 'held']


def test_handoff_removed_mid_request_rebuilds_through_make(nigeria, monkeypatch):
    """The retained copy vanishes after the proof and before the builder reads
    it: no hand-off, so the builder rebuilds through Make as on development."""
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')
    ordinary = C.Country._aggregate_wave_data

    def builder(self, *args, **kwargs):
        if kwargs.get('method_name', args[1] if len(args) > 1 else None) == 'housing':
            for held in nigeria.handoffs():
                shutil.rmtree(held)
        return ordinary(self, *args, **kwargs)

    monkeypatch.setattr(C.Country, '_aggregate_wave_data', builder)

    ph = nigeria.request([PH])

    pd.testing.assert_frame_equal(served(ph), oracle())
    assert nigeria.runs() == [W1, W1]           # the proof's run, then Make's
    assert nigeria.coverage() == [PH]
    assert not nigeria.handoffs()


@pytest.mark.parametrize("peer", ["unmarked", "foreign", "removed"])
def test_public_change_after_make_cannot_displace_a_retained_visit(
        nigeria, monkeypatch, peer):
    """The shared W1 proof still applies if a peer changes its public path."""
    nigeria.survey(missing=(W2,))
    nigeria.repo('no_repo')
    public = nigeria.data / 'Nigeria' / W1 / '_' / 'housing.parquet'
    original = subprocess.run
    intervened = False

    def run(argv, *args, **kwargs):
        nonlocal intervened
        result = original(argv, *args, **kwargs)
        if (not intervened and str(argv[0]) == 'make' and '-n' not in argv
                and str(argv[-1]) == str(public)):
            held = C._PROVEN_WAVE_OUTPUTS.get()[('Nigeria', 'housing', str(public.absolute()))]
            assert public.is_file() and held.is_file()
            if peer == 'removed':
                public.rename(public.with_name('moved.parquet'))
            else:
                unrelated = pd.DataFrame({
                    't': [PP], 'i': [format_id(HOUSEHOLDS[0])],
                    'Floor': ['unrelated'], 'Roof': ['unrelated'],
                }).set_index(['t', 'i'])
                tag = 'foreign' if peer == 'foreign' else None
                L.to_parquet(unrelated, public, absolute_path=True, cache_hash=tag)
                assert not os.path.samefile(held, public)
                assert L.read_parquet_cache_hash(public) == tag
            intervened = True
        return result

    monkeypatch.setattr(subprocess, 'run', run)
    both = nigeria.request([PP, PH])
    assert intervened
    pd.testing.assert_frame_equal(served(both), oracle())
    assert nigeria.runs() == [W1]
    assert nigeria.coverage() == [PP, PH] and not nigeria.handoffs()
    assert nigeria.request([PP]).empty
    pd.testing.assert_frame_equal(served(nigeria.request([PH])), oracle())
