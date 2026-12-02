"""GH #1824: a cold Nigeria W1 post-harvest food_coping request needs no W2 coping.

Before #1794 the W1 script served no 2011Q1 rows, so the empty slice sent the
cold Country path into the country-level legacy fallback, which also built the
W2 target and failed when W2's planting input was unavailable.  #1794 gave
2011Q1 its own Section 12 source (ledger 587-nigeria-w12-ph-coping).  This pins
the Country-level result on the landed revision.

The real Nigeria metadata, wave and country scripts, Makefile, Country/Wave
path and GNU Make run here.  Only the source files are invented: they sit in
the copied tree under a private countries root (``LSMS_ALLOW_INTREE_SOURCES``).
As in the issue's reproduction, only W2's coping inputs are unavailable; every
wave's cover and roster exists, because the Country path joins ``v`` from an
all-wave ``sample`` (``Country._join_v_from_sample``).  The cover file list is
the producer's own ``ROUND_COVERS``.  The DVC leaves follow the #1590 fixture
(ledger 1590-wave-failure-manifest): a stage-less Repo, or one that cannot
open.  No survey data are read.
"""
import importlib.util
from pathlib import Path
import os
import shutil
import subprocess

import numpy as np
import pandas as pd
import pytest

from lsms_library import country as C
from lsms_library.local_tools import format_id, read_parquet_cache_waves
from lsms_library.paths import countries_root, data_root


pytestmark = pytest.mark.skipif(
    shutil.which('make') is None or os.name == 'nt',
    reason='requires POSIX GNU Make',
)

SOURCE = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Nigeria'
_spec = importlib.util.spec_from_file_location('_gh1824_nigeria', SOURCE / '_/nigeria.py')
NIGERIA = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(NIGERIA)

W1, W2 = '2010-11', '2012-13'
STRATEGIES = ('LessPreferred', 'LimitVariety', 'LimitPortion', 'ReduceMeals',
              'RestrictAdults', 'BorrowFood', 'NoFood', 'SleepHungry',
              'WholeDayNoFood')
HOUSEHOLDS = (10001, 10002, 10003)
EAS = (10, 10, 20)
#: The coping inputs, as the W1 and W2 wave scripts name them.
COPING = {
    (W1, 'pp'): 'Post Planting Wave 1/Household/sect9_plantingw1.dta',
    (W1, 'ph'): 'Post Harvest Wave 1/Household/sect12_harvestw1.dta',
    (W2, 'pp'): 'Post Planting Wave 2/Household/sect9_plantingw2.dta',
    (W2, 'ph'): 'Post Harvest Wave 2/Household/sect12_harvestw2.dta',
}
PREFIX = {'pp': 's9q1', 'ph': 's12q1'}
GEO = {'state': {1: 'abia'}, 'zone': {1: 'south east'},
       'sector': {1: 'urban', 2: 'rural'}}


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
    """``{relative path: (frame, value labels)}`` for one folder's sample inputs."""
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


def battery(visit):
    """Invented day counts: PP and PH differ, with a zero and a true missing."""
    base = 1 if visit == 'pp' else 4
    frame = {'hhid': np.array(HOUSEHOLDS, dtype='int32')}
    for k, letter in enumerate('abcdefghi'):
        days = [(base + k + row) % 8 for row in range(len(HOUSEHOLDS))]
        frame[PREFIX[visit] + letter] = np.array(days, dtype='float64')
    frame = pd.DataFrame(frame)
    frame.loc[1, PREFIX[visit] + 'c'] = np.nan
    return frame


def oracle(visit, t):
    """The served long frame, computed from the invented battery directly."""
    raw = battery(visit)
    rows = []
    for _, record in raw.iterrows():
        for letter, strategy in zip('abcdefghi', STRATEGIES):
            value = record[PREFIX[visit] + letter]
            if pd.notna(value):
                rows.append((t, format_id(int(record['hhid'])), strategy, int(value)))
    return (pd.DataFrame(rows, columns=['t', 'i', 'Strategy', 'Days'])
            .set_index(['t', 'i', 'Strategy']).sort_index())


def served(frame):
    """Days at (t, i, Strategy), after checking the joined cluster identity."""
    flat = frame.reset_index()
    expected = {format_id(h): f'1/101/{ea}' for h, ea in zip(HOUSEHOLDS, EAS)}
    assert flat['v'].tolist() == flat['i'].map(expected).tolist()
    flat['Days'] = flat['Days'].astype(int)
    return flat.set_index(['t', 'i', 'Strategy'])[['Days']].sort_index()


def assert_no_w2_coping(nigeria):
    """W1's coping producer ran once; no W2 coping and no country coping build did.

    Since GH #1829 a cold logical-visit request runs that wave script directly
    as its proven-empty check and hands the output to the builder, so the one
    W1 run is either its Make target or that direct run, never both."""
    assert nigeria.coping_runs() == [W1], nigeria.make_targets()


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
        def survey(self, w2_coping=True):
            """Every wave's sample inputs, W1's coping, and optionally W2's."""
            for folder in NIGERIA.Waves:
                for relative, (frame, labels) in cover_files(folder).items():
                    write(folder, relative, frame, labels)
            for (folder, visit), relative in COPING.items():
                if folder == W1 or w2_coping:
                    write(folder, relative, battery(visit))

        def remove(self, folder, visit):
            (target / folder / 'Data' / COPING[folder, visit]).unlink()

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

        def request(self, waves):
            country = C.Country('Nigeria', preload_panel_ids=False)
            return country.food_coping(waves=waves)

        def make_targets(self):
            """Make targets built; a ``make -n`` rule probe builds nothing."""
            return [cmd[-1] for cmd in commands if Path(cmd[0]).name == 'make'
                    and '-n' not in cmd]

        def script_runs(self):
            """Direct script runs other than a wave's own coping producer."""
            return [cmd for cmd in commands if Path(cmd[0]).name != 'make'
                    and not self._coping_script(cmd)]

        @staticmethod
        def _coping_script(cmd):
            return (len(cmd) == 2 and Path(cmd[1]).name == 'food_coping.py'
                    and Path(cmd[1]).parent.parent.name in NIGERIA.Waves)

        def coping_runs(self):
            """The physical folder (or 'country') of every coping producer run."""
            runs = [Path(t).parent.parent.name if Path(t).parent.name == '_' else 'country'
                    for t in self.make_targets() if t.endswith('food_coping.parquet')]
            runs += [Path(cmd[1]).parent.parent.name for cmd in commands
                     if self._coping_script(cmd)]
            return [run if run in NIGERIA.Waves else 'country' for run in runs]

        def coping_outputs(self):
            return sorted(p.relative_to(data).as_posix()
                          for p in data.rglob('food_coping.parquet'))

        def country_coverage(self):
            """The country cache's stamped build coverage, or None if unwritten."""
            path = data / 'Nigeria/var/food_coping.parquet'
            return read_parquet_cache_waves(path) if path.exists() else None

    yield Fixture()
    countries_root.cache_clear()
    data_root.cache_clear()


@pytest.mark.parametrize('route', ['no_stage', 'no_repo'])
@pytest.mark.parametrize('w2', ['unavailable', 'available'])
def test_cold_then_warm_w1_ph_serves_own_rows_without_w2_coping(nigeria, route, w2):
    nigeria.survey(w2_coping=(w2 == 'available'))
    nigeria.repo(route)

    cold = served(nigeria.request(['2011Q1']))

    pd.testing.assert_frame_equal(cold, oracle('ph', '2011Q1'))
    assert_no_w2_coping(nigeria)
    assert nigeria.script_runs() == []
    assert not [p for p in nigeria.coping_outputs() if W2 in p]
    # The parent caches the W1 folder union it built (GH #891), claiming only W1.
    assert set(nigeria.country_coverage() or ()) <= {'2010Q3', '2011Q1'}

    warm = served(nigeria.request(['2011Q1']))

    pd.testing.assert_frame_equal(warm, cold)
    assert_no_w2_coping(nigeria)


def test_pp_visit_is_unchanged(nigeria):
    nigeria.survey(w2_coping=False)
    nigeria.repo('no_repo')

    result = nigeria.request(['2010Q3'])

    pd.testing.assert_frame_equal(served(result), oracle('pp', '2010Q3'))
    assert_no_w2_coping(nigeria)


def test_missing_w1_ph_source_refuses_without_w2_or_coping_output(nigeria):
    nigeria.survey(w2_coping=True)
    nigeria.remove(W1, 'ph')
    nigeria.repo('no_repo')

    with pytest.raises(subprocess.CalledProcessError):
        nigeria.request(['2011Q1'])

    assert_no_w2_coping(nigeria)
    assert set(nigeria.make_targets()) <= {f'../{W1}/_/food_coping.parquet'}
    assert nigeria.coping_outputs() == []
