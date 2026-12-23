"""GH #2182 follow-up: a cached table built from other cached tables points at
their derivations (``attrs['derivations']``) and carries no row key of its own.

The 2026-09-11 "One level up" decision (``SkunkWorks/derived_values.org``): a
table that consumes derived rows "did not derive those rows; it should point
at the table that did, not relabel them".  Uganda ``income`` sums
``earnings`` and ``enterprise_income`` (``Cache Dependencies`` in its
``data_scheme.yml``), so ``income().attrs['derivations']`` lists every key
``earnings`` carries, with its row count and ``'in': 'earnings'`` (ruled
2026-12-22, option (a)).

Tiers: synthetic (always run, no credentials) and held Uganda (credential
gated).
"""
from __future__ import annotations

import importlib.util
import inspect
from pathlib import Path

import pandas as pd
import pytest

from lsms_library import country as C
from lsms_library import _build_registry as R

GATE = 'Uganda::earnings::gate-zero'
DROPPED = 'Uganda::earnings::unrecorded-dropped'
EST = 'Uganda::earnings::set-rate-estimate'
PART = 'Uganda::earnings::partial-sum'
QN = 'lsms_library.country._point_at_upstream_derivations'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2182p', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for Uganda earnings')


def _entry(rows, table, columns=('v',)):
    return {'rows': rows, 'columns': list(columns), 'in': table}


def _frame(waves=('w1', 'w2')):
    idx = pd.MultiIndex.from_tuples([(w, f'h{k}') for k, w in enumerate(waves)], names=['t', 'i'])
    return pd.DataFrame({'income': [1.0] * len(waves)}, index=idx)


class _Fake:
    """Only what the pointer touches: a name, the dependency graph, and one
    method per dependency that records the waves it was asked for."""

    def __init__(self, graph, summaries, name='Testland', fail=None):
        self.name = name
        self._country_cache_dependencies = graph
        self.calls = []
        self._summaries, self._fail = summaries, fail

    def __getattr__(self, dep):
        if dep.startswith('_'):
            raise AttributeError(dep)

        def read(**kwargs):
            self.calls.append((dep, kwargs.get('waves')))
            if self._fail == dep:
                raise _StrictLeverError('nested read refused')
            out = pd.DataFrame()
            out.attrs['derivations'] = {self.name: self._summaries[dep]}
            return out
        return read


class _StrictLeverError(Exception):
    """Stands in for a strict lever's error, which subclasses Exception."""


# ---------------------------------------------------------------------------
# synthetic
# ---------------------------------------------------------------------------

def test_the_pointer_names_every_dependency_key_with_its_count():
    fake = _Fake({'owner': ('dep', 'other')},
                 {'dep': {'Testland::dep::a': _entry(3, 'dep'),
                          'Testland::dep::b': _entry(0, 'dep')},
                  'other': {}})
    df = _frame()
    C._point_at_upstream_derivations(fake, df, 'owner')
    assert df.attrs['derivations'] == {'Testland': {
        'Testland::dep::a': _entry(3, 'dep'), 'Testland::dep::b': _entry(0, 'dep')}}
    # each dependency is read for exactly the waves this frame serves
    assert fake.calls == [('dep', ['w1', 'w2']), ('other', ['w1', 'w2'])]
    assert 'Derivation' not in df.columns


def test_the_waves_follow_the_served_slice():
    fake = _Fake({'owner': ('dep',)}, {'dep': {'Testland::dep::a': _entry(1, 'dep')}})
    C._point_at_upstream_derivations(fake, _frame(('w2',)), 'owner')
    assert fake.calls == [('dep', ['w2'])]


def test_the_tables_own_summary_is_kept_and_wins_a_shared_key():
    """The overwrite hazard: ``derivations.attach`` replaces a country's whole
    summary, so the pointer runs after it and merges key by key.  An entry
    with an empty table slot can appear on both sides; the table's own wins."""
    fake = _Fake({'owner': ('dep',)},
                 {'dep': {'Testland::dep::a': _entry(3, 'dep'),
                          '::::shared': _entry(9, 'dep')}})
    df = _frame()
    own = {'Testland::owner::x': _entry(2, 'owner'), '::::shared': _entry(1, 'owner')}
    df.attrs['derivations'] = {'Testland': dict(own), 'Elsewhere': {'k': _entry(5, 'z')}}
    C._point_at_upstream_derivations(fake, df, 'owner')
    got = df.attrs['derivations']
    assert got['Elsewhere'] == {'k': _entry(5, 'z')}
    assert got['Testland'] == {**own, 'Testland::dep::a': _entry(3, 'dep')}


def test_a_table_that_is_not_an_owner_is_untouched():
    fake = _Fake({'owner': ('dep',)}, {'dep': {'Testland::dep::a': _entry(3, 'dep')}})
    df = _frame()
    C._point_at_upstream_derivations(fake, df, 'dep')
    assert 'derivations' not in df.attrs and fake.calls == []


@pytest.mark.parametrize('graph', [None, {}, 'not a mapping'])
def test_a_stand_in_without_a_graph_is_untouched(graph):
    class Stub:
        name = 'Testland'
    stub = Stub()
    if graph is not None:
        stub._country_cache_dependencies = graph
    df = _frame()
    C._point_at_upstream_derivations(stub, df, 'owner')
    assert 'derivations' not in df.attrs


def test_a_failed_dependency_read_warns_and_never_raises():
    fake = _Fake({'owner': ('bad', 'dep')},
                 {'dep': {'Testland::dep::a': _entry(3, 'dep')}}, fail='bad')
    df = _frame()
    with pytest.warns(UserWarning, match=r"could not read 'bad'.*_StrictLeverError"):
        C._point_at_upstream_derivations(fake, df, 'owner')
    assert df.attrs['derivations'] == {'Testland': {'Testland::dep::a': _entry(3, 'dep')}}


def test_a_frame_serving_no_wave_lists_the_registered_entries_at_zero_without_a_read():
    """Config only: Uganda's registry names four earnings keys."""
    fake = _Fake({'income': ('earnings',)}, {}, name='Uganda', fail='earnings')
    df = _frame(())
    C._point_at_upstream_derivations(fake, df, 'income')
    got = df.attrs['derivations']['Uganda']
    assert fake.calls == []
    assert {GATE, DROPPED, EST, PART} <= set(got)
    assert all(got[k]['rows'] == 0 and got[k]['in'] == 'earnings' for k in (GATE, DROPPED, EST, PART))


def test_finalize_result_points_after_the_tables_own_summary():
    src = inspect.getsource(C.Country._finalize_result)
    own = src.index('_attach_table_derivations(df, self.name, method_name)')
    assert src.index('_point_at_upstream_derivations(self, df, method_name)') > own


def test_the_pointer_is_in_no_build_fingerprint():
    """Read path only: excluded, and no closure part names it."""
    assert QN in R._EXCLUDED_CALLABLES
    seen, parts = set(), []
    for _qn, (fn, _tables) in R._BUILD_TRANSFORMS.items():
        parts += R._closure_parts(fn, seen)
    assert not [p for p in parts if p.split('=')[0] == QN]


def test_uganda_declares_the_income_dependencies():
    from lsms_library import Country
    uga = Country('Uganda', preload_panel_ids=False)
    assert uga._country_cache_dependencies == {'income': ('earnings', 'enterprise_income')}


# ---------------------------------------------------------------------------
# held Uganda
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def uganda():
    from lsms_library import Country
    return Country('Uganda', preload_panel_ids=False)


def _summary(frame):
    return frame.attrs['derivations']['Uganda']


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('waves', [None, ['2019-20'], ['2018-19']])
def test_held_income_points_at_every_earnings_key(uganda, waves):
    kw = {} if waves is None else {'waves': waves}
    income = uganda.income(**kw)
    assert 'Derivation' not in income.columns
    want = {k: v for k, v in _summary(uganda.earnings(**kw)).items() if v['in'] == 'earnings'}
    got = {k: v for k, v in _summary(income).items() if v['in'] == 'earnings'}
    assert got == want and {GATE, DROPPED, EST, PART} <= set(got)


@pytest.mark.requires_s3
@needs_data
def test_held_income_counts_in_2019_20(uganda):
    got = _summary(uganda.income(waves=['2019-20']))
    assert {k: got[k]['rows'] for k in (EST, PART, GATE, DROPPED)} == {
        EST: 862, PART: 48, GATE: 1_764, DROPPED: 0}
    before = _summary(uganda.income(waves=['2018-19']))
    assert before[EST]['rows'] == 0 and before[PART]['rows'] == 0


@pytest.mark.requires_s3
@needs_data
def test_held_the_counts_are_earnings_rows(uganda):
    """``income.py`` drops an all-zero total, so a gate-zero household has an
    income row only through its enterprise income; every estimate has one."""
    earn, income = uganda.earnings(), uganda.income()
    keys = earn['Derivation'].astype(object).fillna('').str.split('+')
    inc = set(zip(income.index.get_level_values('t'), income.index.get_level_values('i')))

    def reach(key, wave=None):
        rows = earn[keys.map(lambda ks: key in ks).to_numpy()]
        if wave is not None:
            rows = rows[rows.index.get_level_values('t') == wave]
        pairs = list(zip(rows.index.get_level_values('t'), rows.index.get_level_values('i')))
        return len(pairs), sum(p in inc for p in pairs)

    assert reach(GATE) == (11_741, 4_413)
    assert reach(GATE, '2019-20') == (1_764, 594)
    assert reach(EST) == (862, 862)


@pytest.mark.requires_s3
@needs_data
def test_held_feature_carries_the_pointer(uganda):
    from lsms_library import Feature
    got = Feature('income')(['Uganda']).attrs['derivations']['Uganda']
    assert got[EST] == _summary(uganda.income())[EST]
