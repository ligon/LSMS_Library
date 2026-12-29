"""GH #2182 follow-up: a cached table built from other cached tables points at
their derivations (``attrs['derivations']``) and carries no row key of its own.

The 2026-09-11 "One level up" decision (``SkunkWorks/derived_values.org``): a
table that consumes derived rows "did not derive those rows; it should point
at the table that did, not relabel them".  Uganda ``income`` sums
``earnings`` and ``enterprise_income`` (``Cache Dependencies`` in its
``data_scheme.yml``), so ``income().attrs['derivations']`` lists every key
``earnings`` carries, with its row count and ``'in': 'earnings'`` (ruled
2026-12-22, option (a)).

A dependency that cannot be read still has its registered keys listed, at
``rows: None`` ("count unread"; ``rows: 0`` is "read, and none"), with a
``DerivationPointerWarning``, and the failure is remembered in the process
until the dependency's country parquet is written or removed (review of PR
#2305, F1 and F2; review of PR #2318, F-A and F-C; review e0bf26cc, R-1, R-2
and R-4).

Tiers: synthetic (always run, no credentials) and held Uganda (credential
gated).
"""
from __future__ import annotations

import importlib.util
import inspect
import json
import os
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import country as C
from lsms_library import _build_registry as R

GATE = 'Uganda::earnings::gate-zero'
DROPPED = 'Uganda::earnings::unrecorded-dropped'
EST = 'Uganda::earnings::set-rate-estimate'
PART = 'Uganda::earnings::partial-sum'
QN = 'lsms_library.country._point_at_upstream_derivations'
EARNINGS_KEYS = (GATE, DROPPED, EST, PART)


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
        self.assume_cache_fresh = False
        self._country_cache_dependencies = graph
        self.calls = []
        self._summaries, self._fail = summaries, fail
        self.on_read = None             # a side effect of the read, before it fails


    def __getattr__(self, dep):
        if dep.startswith('_'):
            raise AttributeError(dep)

        def read(**kwargs):
            self.calls.append((dep, kwargs.get('waves')))
            if self.on_read is not None:
                self.on_read(dep)
            if self._fail == dep:
                raise _StrictLeverError('nested read refused')
            out = pd.DataFrame()
            out.attrs['derivations'] = {self.name: self._summaries[dep]}
            return out
        return read


class _StrictLeverError(Exception):
    """Stands in for a strict lever's error, which subclasses Exception."""


@pytest.fixture(autouse=True)
def _forget_failed_reads():
    """The failure memo is process state; no test may see another's."""
    C._FAILED_DEPENDENCY_READS.clear()
    yield
    C._FAILED_DEPENDENCY_READS.clear()


def _uganda_fake(fail='earnings', other=None):
    """Uganda's registry (config only) behind a fake whose ``earnings`` read fails."""
    return _Fake({'income': ('earnings', 'other')}, {'other': other or {}},
                 name='Uganda', fail=fail)


def _unread(fake_summary):
    return {k: v for k, v in fake_summary.items() if v['in'] == 'earnings'}


@pytest.fixture
def root(monkeypatch, tmp_path):
    """A private data root.  The memo key stats ``<root>/<country>/var/<dep>.parquet``,
    so a memo test must not see the session's real root, where another worker
    may be building Uganda's ``earnings``."""
    monkeypatch.setattr(C, 'data_root', lambda *a: tmp_path)
    return tmp_path


def _built(root, country='Uganda', dep='earnings', ns=None):
    """Write (or rewrite) a dependency's country parquet, with a chosen mtime."""
    path = root / country / 'var' / f'{dep}.parquet'
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'stand-in')
    if ns is not None:
        os.utime(path, ns=(ns, ns))
    return path


COUNTS = {GATE: 11_741, DROPPED: 0, EST: 862, PART: 48}


def _earnings_fake():
    """Uganda ``income`` <- ``earnings`` alone, failing until ``_fail`` is cleared."""
    return _Fake({'income': ('earnings',)},
                 {'earnings': {k: _entry(n, 'earnings', ('Earnings',)) for k, n in COUNTS.items()}},
                 name='Uganda', fail='earnings')


def _point(fake, frame=None):
    """One pointer call: the earnings rows it lists, and its warnings' text."""
    df = _frame() if frame is None else frame
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always')
        C._point_at_upstream_derivations(fake, df, 'income')
    said = [str(w.message) for w in seen if issubclass(w.category, C.DerivationPointerWarning)]
    got = {k: v['rows'] for k, v in (df.attrs.get('derivations') or {}).get('Uganda', {}).items()
           if v['in'] == 'earnings'}
    return got, said


def _reads(fake, dep='earnings'):
    return len([c for c in fake.calls if c[0] == dep])


UNREAD = dict.fromkeys(COUNTS)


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
    with pytest.warns(C.DerivationPointerWarning, match=r"could not read 'bad'.*_StrictLeverError"):
        C._point_at_upstream_derivations(fake, df, 'owner')
    # 'bad' registers nothing, so nothing of it can be listed
    assert df.attrs['derivations'] == {'Testland': {'Testland::dep::a': _entry(3, 'dep')}}
    assert issubclass(C.DerivationPointerWarning, UserWarning)


def test_a_failed_read_lists_the_registered_keys_unread():
    """F1: a failed read must not look like "no derivations".  Each registered
    key of the dependency is listed with ``rows: None`` and ``'in'`` set."""
    df = _frame()
    with pytest.warns(C.DerivationPointerWarning,
                      match=r"could not read 'earnings'.*_StrictLeverError.*4 registered key"):
        C._point_at_upstream_derivations(_uganda_fake(), df, 'income')
    got = _unread(df.attrs['derivations']['Uganda'])
    assert set(got) == set(EARNINGS_KEYS)
    assert all(v['rows'] is None and v['in'] == 'earnings' for v in got.values())
    assert got[EST]['columns'] == ['Earnings']


@pytest.mark.parametrize('count', [0, 5])
def test_an_unread_entry_gives_way_to_a_count_from_a_later_dependency(count):
    """A count of 0 is a count: it replaces an unread entry as 5 does (F-C)."""
    df = _frame()
    with pytest.warns(C.DerivationPointerWarning):
        C._point_at_upstream_derivations(
            _uganda_fake(other={GATE: _entry(count, 'earnings')}), df, 'income')
    got = df.attrs['derivations']['Uganda']
    assert got[GATE] == _entry(count, 'earnings')
    assert got[EST]['rows'] is None


def test_a_failed_read_is_remembered_for_the_process(root):
    """F2: the repeat call does not try again, still warns, still lists unread."""
    fake = _uganda_fake()
    for attempt in range(2):
        df = _frame()
        with pytest.warns(C.DerivationPointerWarning) as seen:
            C._point_at_upstream_derivations(fake, df, 'income')
        assert all(v['rows'] is None for v in _unread(df.attrs['derivations']['Uganda']).values())
        said = ' '.join(str(w.message) for w in seen)
        assert ('remembered from an earlier call' in said) == (attempt == 1)
        assert '_StrictLeverError' in said
    assert [c for c in fake.calls if c[0] == 'earnings'] == [('earnings', ['w1', 'w2'])]
    assert [c for c in fake.calls if c[0] == 'other'] == [('other', ['w1', 'w2'])] * 2


@pytest.mark.parametrize('change', ['waves', 'data_root', 'countries_root', 'lever',
                                    'assume_cache_fresh'])
def test_a_different_request_root_or_lever_tries_again(change, root, monkeypatch, tmp_path):
    fake = _uganda_fake()
    with pytest.warns(C.DerivationPointerWarning):
        C._point_at_upstream_derivations(fake, _frame(), 'income')
    frame = _frame()
    if change == 'waves':
        frame = _frame(('w2',))
    elif change == 'data_root':
        monkeypatch.setattr(C, 'data_root', lambda *a: tmp_path / 'elsewhere')
    elif change == 'countries_root':
        monkeypatch.setattr(C, 'countries_root', lambda *a: tmp_path / 'config')
    elif change == 'lever':
        monkeypatch.setenv('LSMS_READ_STRICT', '1')
    else:
        fake.assume_cache_fresh = True
    with pytest.warns(C.DerivationPointerWarning) as seen:
        C._point_at_upstream_derivations(fake, frame, 'income')
    assert not any('remembered' in str(w.message) for w in seen)
    assert len([c for c in fake.calls if c[0] == 'earnings']) == 2


def test_a_failure_is_remembered_per_country(root):
    """Two countries with a dependency of the same name do not share a
    failure: the second country reads and counts (F-C)."""
    _point(_earnings_fake())
    good = _Fake({'income': ('earnings',)},
                 {'earnings': {'Testland::earnings::k': _entry(4, 'earnings')}})
    df = _frame()
    with warnings.catch_warnings():
        warnings.simplefilter('error', C.DerivationPointerWarning)
        C._point_at_upstream_derivations(good, df, 'income')
    assert good.calls == [('earnings', ['w1', 'w2'])]
    assert df.attrs['derivations'] == {'Testland': {'Testland::earnings::k': _entry(4, 'earnings')}}


def test_a_registry_that_cannot_be_read_never_raises(root, monkeypatch):
    """After a failed read the registry lookup is guarded too: a malformed
    ``derivations.yml`` raises ``ValueError`` in the loader.  Nothing is listed
    for that dependency, it still warns, and a later dependency's keys are
    still listed (F-C)."""
    D = importlib.import_module('lsms_library.derivations')

    def broken(*args, **kwargs):
        raise ValueError('Uganda::earnings::gate-zero: unknown field(s)')
    monkeypatch.setattr(D, 'summary_for_frame', broken)
    fake = _uganda_fake(other={'Uganda::other::k': _entry(2, 'other')})
    df = _frame()
    with pytest.warns(C.DerivationPointerWarning, match=r"could not read 'earnings'.*0 registered key"):
        C._point_at_upstream_derivations(fake, df, 'income')
    assert df.attrs['derivations'] == {'Uganda': {'Uganda::other::k': _entry(2, 'other')}}


def test_a_build_after_the_outage_retries(root):
    """F-A, the reviewer's first run: ``earnings`` cannot be read and its
    parquet is absent; the repeat during the outage is remembered; the outage
    ending alone does not retry (no build yet); ``earnings()`` succeeding
    writes the parquet, and the next call counts."""
    fake = _earnings_fake()
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' not in said[0]
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' in said[0]
    assert "until the country parquet of 'earnings' is written or removed" in said[0]
    fake._fail = None
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' in said[0]
    _built(root)
    got, said = _point(fake)
    assert got == COUNTS and _reads(fake) == 2 and said == []


def test_a_rebuild_or_a_cache_clear_retries(root):
    """F-A, the reviewer's second run: the parquet is present when the read
    fails.  A rewrite (a new mtime) retries; ``cache clear`` (the parquet
    removed) retries; each new failure is remembered in its turn; the rebuild
    after the clear writes the parquet and the next call counts."""
    path = _built(root, ns=1_000_000_000)
    fake = _earnings_fake()
    _point(fake)
    _point(fake)
    assert _reads(fake) == 1
    _built(root, ns=2_000_000_000)
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 2 and 'remembered' not in said[0]
    _point(fake)
    assert _reads(fake) == 2
    path.unlink()
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 3 and 'remembered' not in said[0]
    _point(fake)
    assert _reads(fake) == 3
    fake._fail = None
    _built(root, ns=3_000_000_000)
    got, said = _point(fake)
    assert got == COUNTS and _reads(fake) == 4 and said == []


def test_another_parquet_changing_does_not_retry(root):
    """Only the dependency's own country parquet is in the key: the table's
    own, another dependency's, or another country's do not retry."""
    fake = _earnings_fake()
    _point(fake)
    _built(root, dep='income')
    _built(root, dep='enterprise_income')
    _built(root, country='Mali')
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' in said[0]


@pytest.mark.parametrize('effect', ['evicts', 'writes'])
def test_a_read_that_changes_the_parquet_and_fails_is_remembered(root, effect):
    """The failure is stored under the key as the read left it.  A failed
    rebuild can evict the stale parquet first, or write it and fail after;
    either way the repeat is remembered and does not pay again."""
    path = root / 'Uganda' / 'var' / 'earnings.parquet'
    if effect == 'evicts':
        _built(root, ns=1_000_000_000)
    fake = _earnings_fake()
    fake.on_read = ((lambda dep: path.unlink()) if effect == 'evicts' else
                    (lambda dep: _built(root, ns=2_000_000_000)))
    _point(fake)
    fake.on_read = None
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' in said[0]


def test_a_failure_remembered_while_absent_does_not_return_when_absent_again(root):
    """R-1, the reviewer's real-data sequence: a failure with the parquet
    absent, remembered through the outage; ``earnings()`` builds the parquet
    and the counts return; then ``cache clear --method earnings`` removes it.
    The parquet is absent again, as it was when the failure was stored, but
    the call that saw it built dropped the entry, so the next call reads."""
    fake = _earnings_fake()
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' in said[0]
    fake._fail = None
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' in said[0]
    path = _built(root)
    got, said = _point(fake)
    assert got == COUNTS and _reads(fake) == 2 and said == []
    assert not C._FAILED_DEPENDENCY_READS
    path.unlink()
    got, said = _point(fake)
    assert got == COUNTS and _reads(fake) == 3 and said == []


def test_a_rewrite_one_millisecond_later_retries(root):
    """R-4: the whole ``mtime_ns`` counts, not whole seconds.  The same
    bytes rewritten in place (same size, same inode) 1 ms later, the clock
    step on ``/local``, retry the read."""
    path = _built(root, ns=1_000_000_000)
    fake = _earnings_fake()
    _point(fake)
    ino = path.stat().st_ino
    _built(root, ns=1_001_000_000)
    assert path.stat().st_ino == ino and path.stat().st_size == len(b'stand-in')
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 2 and 'remembered' not in said[0]


@pytest.mark.parametrize('change', ['size', 'inode'])
def test_a_rewrite_that_keeps_the_mtime_retries(root, change):
    """R-2: on Lustre the mtime steps a whole second, and ``os.replace`` can
    carry an old mtime.  A rewrite with the same mtime retries when it changes
    the size, or the inode."""
    path = _built(root, ns=1_000_000_000)
    fake = _earnings_fake()
    _point(fake)
    before = path.stat()
    if change == 'size':
        path.write_bytes(b'a longer stand-in')
    else:
        new = path.with_name('earnings.parquet.new')
        new.write_bytes(b'stand-in')
        os.replace(new, path)
    os.utime(path, ns=(1_000_000_000, 1_000_000_000))
    after = path.stat()
    assert after.st_mtime_ns == before.st_mtime_ns
    assert (after.st_size != before.st_size) if change == 'size' else (after.st_ino != before.st_ino)
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 2 and 'remembered' not in said[0]


def test_a_parquet_that_cannot_be_stated_for_another_reason_still_reads(root):
    """R-4: any ``OSError`` from the stat means "no state", not only
    ``FileNotFoundError``.  Here ``var`` is a file, so the stat raises
    ``NotADirectoryError``; the read still happens and counts."""
    (root / 'Uganda').mkdir(parents=True)
    (root / 'Uganda' / 'var').write_bytes(b'not a directory')
    fake = _earnings_fake()
    fake._fail = None
    got, said = _point(fake)
    assert got == COUNTS and _reads(fake) == 1 and said == []


def test_a_key_that_raises_after_the_failed_read_keeps_the_first(root, monkeypatch):
    """R-4: recomputing the key after a failed read is guarded.  If it
    raises, the failure is stored under the key from before the read, the
    pointer itself does not raise, and the repeat is remembered."""
    real, n = C._dependency_read_key, [0]

    def second_call_raises(*args):
        n[0] += 1
        if n[0] == 2:
            raise RuntimeError('stat refused')
        return real(*args)
    monkeypatch.setattr(C, '_dependency_read_key', second_call_raises)
    fake = _earnings_fake()
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and n[0] == 2
    got, said = _point(fake)
    assert got == UNREAD and _reads(fake) == 1 and 'remembered' in said[0]


def test_the_remembered_warning_names_every_setting_that_retries(root):
    """R-5: the warning lists what the guide lists."""
    fake = _earnings_fake()
    _point(fake)
    got, said = _point(fake)
    for setting in ('wave request', 'data root', 'config root', 'assume_cache_fresh', 'LSMS_*'):
        assert setting in said[0], setting


def test_a_successful_read_is_not_remembered():
    fake = _Fake({'owner': ('dep',)}, {'dep': {'Testland::dep::a': _entry(1, 'dep')}})
    for _ in range(2):
        C._point_at_upstream_derivations(fake, _frame(), 'owner')
    assert len(fake.calls) == 2 and not C._FAILED_DEPENDENCY_READS


def test_unread_survives_feature_merge_json_and_parquet(tmp_path):
    """``rows: None`` is safe wherever the summary goes: ``merge_attrs`` (the
    ``Feature`` carrier), JSON, and ``to_parquet``'s attrs round trip."""
    D = importlib.import_module('lsms_library.derivations')   # ll.derivations is a function
    from lsms_library import feature as FE
    df = _frame()
    with pytest.warns(C.DerivationPointerWarning):
        C._point_at_upstream_derivations(_uganda_fake(), df, 'income')
    record = df.attrs['derivations']
    assert D.merge_attrs([df, {'derivations': {'Mali': {'k': _entry(2, 'z')}}}]) == {
        **record, 'Mali': {'k': _entry(2, 'z')}}
    carrier = next(c for c in FE._ATTRS_CARRIERS if 'derivations' in c.keys)
    out = pd.DataFrame()
    carrier.attach(out, [dict(df.attrs)])
    assert out.attrs['derivations'] == record
    assert json.loads(json.dumps(record)) == record
    path = tmp_path / 'p.parquet'
    df.to_parquet(path)
    assert pd.read_parquet(path).attrs['derivations'] == record


def test_a_nan_wave_is_not_requested():
    """F3: a NaN ``t`` would otherwise be asked for as a wave called 'nan'."""
    fake = _Fake({'owner': ('dep',)}, {'dep': {'Testland::dep::a': _entry(1, 'dep')}})
    idx = pd.MultiIndex.from_arrays([['w1', np.nan], ['h0', 'h1']], names=['t', 'i'])
    C._point_at_upstream_derivations(fake, pd.DataFrame({'x': [1, 2]}, index=idx), 'owner')
    assert fake.calls == [('dep', ['w1'])]


def test_the_first_dependency_keeps_a_shared_key():
    """F3 / F5: when two dependencies list one key, the first one's count is kept."""
    fake = _Fake({'owner': ('first', 'second')},
                 {'first': {'Testland::x::k': _entry(3, 'x')},
                  'second': {'Testland::x::k': _entry(7, 'x')}})
    df = _frame()
    C._point_at_upstream_derivations(fake, df, 'owner')
    assert df.attrs['derivations']['Testland']['Testland::x::k'] == _entry(3, 'x')


def test_a_t_column_gives_the_served_waves_and_no_t_reads_all():
    """F3: ``t`` as a column scopes the read as ``t`` in the index does."""
    fake = _Fake({'owner': ('dep',)}, {'dep': {'Testland::dep::a': _entry(1, 'dep')}})
    C._point_at_upstream_derivations(
        fake, pd.DataFrame({'t': ['w2', 'w2', 'w1'], 'x': [1, 2, 3]}), 'owner')
    C._point_at_upstream_derivations(fake, pd.DataFrame({'x': [1]}), 'owner')
    assert fake.calls == [('dep', ['w1', 'w2']), ('dep', None)]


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
    names = {QN, 'lsms_library.country._dependency_read_key',
             'lsms_library.country._FAILED_DEPENDENCY_READS',
             'lsms_library.country.DerivationPointerWarning'}
    assert not [p for p in parts if p.split('=')[0] in names]
    assert not [p for p in parts if '_FAILED_DEPENDENCY_READS' in p.split('=')[0]]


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
    # F4 (review of PR #2305): one partial-sum household has no income row
    assert reach(PART) == (48, 47)


@pytest.mark.requires_s3
@needs_data
def test_held_feature_carries_the_pointer(uganda):
    from lsms_library import Feature
    got = Feature('income')(['Uganda']).attrs['derivations']['Uganda']
    assert got[EST] == _summary(uganda.income())[EST]
