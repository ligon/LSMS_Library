"""GH #2003: Tanzania 2019-20 family plot labor from ``AG_SEC_3A_time.dta``.

The NPS-SDD release splits the long-rains family-labor block over two
files.  ``AG_SEC_3A`` holds the task gates and the worker roster IDs;
``AG_SEC_3A_time`` repeats them and adds each member's days and hours per
day.  The wave script checks both seasons, one-to-one on
``(sdd_hhid, plotnum)``.

Script tier (data-free): the actual wave script runs on invented frames
read by file name, so a script that drops the merge serves no family row.
Served tier (``requires_s3``): the built 2019-20 table's counts.
"""
import ast
import hashlib
import runpy
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root

requires_s3 = pytest.mark.requires_s3  # registered marker: -m "not requires_s3" deselects

SOURCE = countries_root() / 'Tanzania'
WAVE = SOURCE / '2019-20' / '_'
SCRIPT = WAVE / 'plot_labor.py'
NAN = np.nan

GATES = ['ag3a_72a', 'ag3a_72e', 'ag3a_72i']
IDS = [f'ag3a_72{t}_{n}' for t in 'bfj' for n in range(1, 11)]
DAYS = [f'ag3a_72{t}_{n}' for t in 'cgk' for n in range(1, 11)]
HOURS = [f'ag3a_72{t}_{n}' for t in 'dhl' for n in range(1, 11)]
HIRED = ['ag3a_73'] + [f'ag3a_74_{task}{s}' for task in (1, 2, 3) for s in 'abcd']
LABELS = ['interview__key', 'plotname', 'plotid_nps4']   # shared, non-key, never summed


def _sec3a():
    """Three invented plots.  H1/1: hired and family; H1/2: every answer
    No; H2/1: hire unanswered, one member listed with a recorded zero."""
    rows = [dict(sdd_hhid='H1', plotnum=1.0, ag3a_72a=1, ag3a_72e=1, ag3a_72i=2,
                 ag3a_72b_1=1, ag3a_72b_2=2, ag3a_72f_1=1,
                 ag3a_73=1, ag3a_74_1a=2, ag3a_74_2b=3, ag3a_74_1d=1000),
            dict(sdd_hhid='H1', plotnum=2.0, ag3a_72a=2, ag3a_72e=2, ag3a_72i=2,
                 ag3a_73=2),
            dict(sdd_hhid='H2', plotnum=1.0, ag3a_72a=1, ag3a_72e=2, ag3a_72i=2,
                 ag3a_72b_1=3)]
    for r in rows:
        r.update(interview__key='k-' + r['sdd_hhid'], plotname='invented',
                 plotid_nps4=f"P-{r['sdd_hhid']}-{int(r['plotnum'])}")
    cols = ['sdd_hhid', 'plotnum'] + LABELS + GATES + IDS + HIRED
    return pd.DataFrame([{c: r.get(c, NAN) for c in cols} for r in rows])


def _time():
    """The companion file: rows reversed, int plot key, hours far from zero."""
    days = {('H1', 1): dict(ag3a_72c_1=4, ag3a_72c_2=3, ag3a_72g_1=5,
                            ag3a_72d_1=600, ag3a_72d_2=600, ag3a_72h_1=600),
            ('H2', 1): dict(ag3a_72c_1=0, ag3a_72d_1=8)}
    a = _sec3a()
    rows = []
    for _, r in a.iloc[::-1].iterrows():
        row = dict(sdd_hhid=r['sdd_hhid'], plotnum=np.int8(r['plotnum']))
        row.update({c: r[c] for c in LABELS + GATES + IDS})
        row.update({c: NAN for c in DAYS + HOURS})
        row.update(days.get((r['sdd_hhid'], int(r['plotnum'])), {}))
        rows.append(row)
    return pd.DataFrame(rows)


@pytest.fixture
def run_wave(monkeypatch):
    monkeypatch.chdir(WAVE)
    monkeypatch.syspath_prepend(str(SOURCE / '_'))
    monkeypatch.delitem(sys.modules, 'tanzania', raising=False)
    written = []
    monkeypatch.setattr(local_tools, 'to_parquet',
                        lambda df, *a, **k: written.append(df.copy(deep=True)))
    reads = []

    def run(sec3a=None, time=None, sec3b=None, time3b=None):
        if sec3b is None:
            sec3b = _sec3a().rename(columns=lambda c: c.replace('ag3a_', 'ag3b_'))
            for n in ('03', '10', '18', '15', '25', '28a', '28d'):
                sec3b['ag3b_' + n] = 1
        if time3b is None:
            time3b = _time().rename(columns=lambda c: c.replace('ag3a_', 'ag3b_'))
        frames = {'AG_SEC_3A.dta': _sec3a() if sec3a is None else sec3a,
                  'AG_SEC_3A_time.dta': _time() if time is None else time,
                  'AG_SEC_3B.dta': sec3b, 'AG_SEC_3B_time.dta': time3b}

        def reader(path, **kwargs):
            reads.append(Path(path).name)
            return frames[Path(path).name].copy(deep=True)

        monkeypatch.setattr(local_tools, 'get_dataframe', reader)
        runpy.run_path(str(SCRIPT), run_name='__gh2003__')
        assert len(written) == 1
        return written[-1], reads
    return run


def test_family_days_come_from_the_time_file(run_wave):
    out, reads = run_wave()
    assert sorted(reads) == ['AG_SEC_3A.dta', 'AG_SEC_3A_time.dta', 'AG_SEC_3B.dta', 'AG_SEC_3B_time.dta']
    assert out.index.names == ['t', 'i', 'plot_id', 'source', 'season'] and out.index.is_unique
    assert list(out.columns) == ['PersonDays', 'Wage', 'Derivation', 'SourceMember', 'season_year']
    assert out.season_year.isna().all()
    assert out.xs('short rains', level='season').PersonDays.sum() == 17
    out = out.xs('long rains', level='season')
    # GH #2115: the hire No over blank day cells is keyed as the gate's zero,
    # and so (ruling Q5, 2026-12-20) are three family task gates all No over
    # blank slots; GH #2142 (U3): every other served day count is a
    # member-day sum.
    assert out['Derivation'].to_dict() == {
        ('2019-20', 'H1', '1', 'family'): '::plot_labor::member-day-sum',
        ('2019-20', 'H1', '1', 'hired'): '::plot_labor::member-day-sum',
        ('2019-20', 'H1', '2', 'family'): '::plot_labor::gate-zero',
        ('2019-20', 'H1', '2', 'hired'): '::plot_labor::gate-zero',
        ('2019-20', 'H2', '1', 'family'): '::plot_labor::member-day-sum'}
    expected = {
        ('2019-20', 'H1', '1', 'family'): (12.0, None),   # 4 + 3 + 5 days; hours not summed
        ('2019-20', 'H1', '1', 'hired'): (5.0, 1000.0),
        ('2019-20', 'H1', '2', 'family'): (0.0, None),    # family gates all No (Q5)
        ('2019-20', 'H1', '2', 'hired'): (0.0, 0.0),      # hire No
        ('2019-20', 'H2', '1', 'family'): (0.0, None),    # a recorded zero is served
    }
    assert sorted(out.index) == sorted(expected)
    for key, (days, wage) in expected.items():
        assert out.at[key, 'PersonDays'] == days, key
        assert pd.isna(out.at[key, 'Wage']) if wage is None else out.at[key, 'Wage'] == wage


def test_hired_rows_are_the_helper_on_sec3a_alone(run_wave):
    out, _ = run_wave()
    out = out.xs('long rains', level='season')[['PersonDays', 'Wage', 'Derivation']]
    import tanzania
    alone = tanzania.plot_labor_for_wave('2019-20', _sec3a(), dict(hhid='sdd_hhid', plot='plotnum'))
    assert not (alone.index.get_level_values('source') == 'family').any()
    pd.testing.assert_frame_equal(out.xs('hired', level='source', drop_level=False),
                                  alone.xs('hired', level='source', drop_level=False))


def _drop_plot(t):
    return t[t['sdd_hhid'] != 'H2']


def _duplicate_plot(t):
    return pd.concat([t, t.iloc[[0]]], ignore_index=True)


def _set(column, value, hh='H2'):
    """Change one column on household ``hh``'s rows (H2 has one plot)."""
    def edit(t):
        t = t.copy()
        t.loc[t['sdd_hhid'] == hh, column] = value
        return t
    return edit


def _null_plot(t):
    return t.assign(plotnum=t['plotnum'].astype(float).where(t['sdd_hhid'] != 'H2'))


def _drop_days(plots):
    """Blank every day slot on the given (hh, plot) pairs; IDs stay listed."""
    def edit(t):
        t = t.copy()
        hit = [(h, int(p)) in plots for h, p in zip(t['sdd_hhid'], t['plotnum'])]
        t.loc[hit, DAYS] = NAN
        return t
    return edit


def _no_workers(t):
    return t.assign(**{c: NAN for c in IDS + [c for c in DAYS if c in t]})


@pytest.mark.parametrize('sec3a, time, error, match', [
    (None, _drop_plot, AssertionError, 'different plots'),
    (None, _duplicate_plot, pd.errors.MergeError, 'one-to-one'),
    (_null_plot, _null_plot, AssertionError, 'null plot key'),
    (None, _set('ag3a_72b_1', 9), AssertionError, 'ag3a_72b_1 disagrees'),
    (None, _set('ag3a_72a', 2), AssertionError, 'ag3a_72a disagrees'),
    (None, _set('interview__key', 'k-other'), AssertionError, 'interview__key disagrees'),
    (None, _set('plotid_nps4', 'P-H2-9'), AssertionError, 'plotid_nps4 disagrees'),
    # A blank against a value is a disagreement, from either file (two blanks agree).
    (None, _set('ag3a_72b_1', NAN), AssertionError, 'ag3a_72b_1 disagrees'),
    # The files store a blank plotid_nps4 as empty text (1,077 of 2,305 rows),
    # never as a missing value (#2175 review, finding 5).
    (_set('plotid_nps4', ''), None, AssertionError, 'plotid_nps4 disagrees'),
    (None, lambda t: t.drop(columns=IDS), AssertionError, 'found 3$'),
    (None, lambda t: t.drop(columns='ag3a_72e'), AssertionError, 'found 32'),
    (None, lambda t: t.drop(columns='ag3a_72k_10'), AssertionError, 'found 29'),
    (lambda a: a.assign(ag3a_72c_1=1.0), None, AssertionError, 'already carries'),
    (None, _set('ag3a_72c_2', NAN, hh='H1'), AssertionError,
     '1 worker.s. listed in ag3a_72b_2 have no days in ag3a_72c_2'),
    (None, _drop_days({('H1', 1)}), AssertionError, 'listed in ag3a_72b_1 have no days'),
    # The listed-worker guard covers every task: weeding, and harvest.
    (None, _set('ag3a_72g_1', NAN, hh='H1'), AssertionError,
     '1 worker.s. listed in ag3a_72f_1 have no days in ag3a_72g_1'),
    (_set('ag3a_72j_1', 1), _set('ag3a_72j_1', 1), AssertionError,
     '1 worker.s. listed in ag3a_72j_1 have no days in ag3a_72k_1'),
    (_no_workers, _no_workers, AssertionError, 'no family rows'),
], ids=['missing-plot', 'duplicate-plot', 'null-plot-key', 'id-disagrees',
        'gate-disagrees', 'interview-key-disagrees', 'plot-label-disagrees',
        'id-blank-in-time-file', 'plot-label-blank-in-3a',
        'ids-not-in-time-file', 'gate-not-in-time-file', 'missing-slot',
        'slot-in-3a', 'listed-worker-without-days', 'days-lost-on-all-but-one-plot',
        'listed-weeder-without-days', 'listed-harvester-without-days',
        'no-workers'])
def test_script_refuses_a_bad_pairing(run_wave, sec3a, time, error, match):
    with pytest.raises(error, match=match):
        run_wave(sec3a=None if sec3a is None else sec3a(_sec3a()),
                 time=None if time is None else time(_time()))


# ---------------------------------------------------------------------------
# Every shared column and every day slot (#2175 review, finding 5)
# ---------------------------------------------------------------------------
#
# The cases above change 4 of the 36 shared columns and day slots 1 and 2.  A
# guard weakened to those columns or slots, or one that reads a blank gate,
# an empty-text label, or a blank on either side as agreement, passed them.
# Here one plot (H1/1) lists a worker in all 30 ID slots with days in all 30
# day slots, and each shared column and day slot is disturbed in turn.

SHARED = LABELS + GATES + IDS                      # the 36 non-key columns both files carry


def _full():
    """H1/1 with every gate Yes, all 30 worker slots listed and all 30 day
    slots recorded; the other plots as in ``_sec3a`` / ``_time``."""
    a, t = _sec3a(), _time()
    for df in (a, t):
        hit = (df['sdd_hhid'] == 'H1') & (df['plotnum'].astype(int) == 1)
        df.loc[hit, GATES] = 1
        for task in 'bfj':
            for n in range(1, 11):
                df.loc[hit, f'ag3a_72{task}_{n}'] = n
    hit = (t['sdd_hhid'] == 'H1') & (t['plotnum'].astype(int) == 1)
    t.loc[hit, DAYS] = 1.0
    return a, t


def _disturb(df, col, kind):
    df = df.copy()
    hit = (df['sdd_hhid'] == 'H1') & (df['plotnum'].astype(int) == 1)
    text = col in LABELS
    if kind == 'changed':
        value = 'changed' if text else df.loc[hit, col].iloc[0] + 100
    else:   # blank: what the reader returns for a blank cell of that column
        value = '' if text else NAN
    df.loc[hit, col] = value
    return df


def test_the_full_plot_builds(run_wave):
    a, t = _full()
    out, _ = run_wave(sec3a=a, time=t)
    assert out.at[('2019-20', 'H1', '1', 'family', 'long rains'), 'PersonDays'] == 30.0


@pytest.mark.parametrize('kind', ['changed', 'blank'])
@pytest.mark.parametrize('side', ['sec3a', 'time'])
@pytest.mark.parametrize('col', SHARED)
def test_every_shared_column_must_agree(run_wave, col, side, kind):
    a, t = _full()
    if side == 'sec3a':
        a = _disturb(a, col, kind)
    else:
        t = _disturb(t, col, kind)
    with pytest.raises(AssertionError, match=f'{col} disagrees'):
        run_wave(sec3a=a, time=t)


@pytest.mark.parametrize('day', DAYS)
def test_every_listed_worker_needs_days(run_wave, day):
    a, t = _full()
    task, slot = day[len('ag3a_72')], day.rsplit('_', 1)[1]
    worker = f"ag3a_72{dict(c='b', g='f', k='j')[task]}_{slot}"
    t = _disturb(t, day, 'blank')
    with pytest.raises(AssertionError, match=f'1 worker.s. listed in {worker} have no days in {day}$'):
        run_wave(sec3a=a, time=t)


@pytest.mark.parametrize('col', SHARED)
def test_both_short_rain_files_must_agree(run_wave, col):
    time = _set(col, 'changed' if col in LABELS else 42)(_time())
    time = time.rename(columns=lambda c: c.replace('ag3a_', 'ag3b_'))
    with pytest.raises(AssertionError, match=col.replace('ag3a_', 'ag3b_') + ' disagrees'):
        run_wave(time3b=time)


def test_script_reads_all_four_sources_by_literal_path():
    """String-literal reads put all four DVC sidecars in the content hash."""
    calls = [node for node in ast.walk(ast.parse(SCRIPT.read_text()))
             if isinstance(node, ast.Call) and getattr(node.func, 'id', None) == 'get_dataframe']
    assert [c.args[0].value for c in calls] == ['../Data/AG_SEC_3A.dta',
                                                '../Data/AG_SEC_3A_time.dta',
                                                '../Data/AG_SEC_3B.dta',
                                                '../Data/AG_SEC_3B_time.dta']


def test_independent_leaf_pin_names_this_script():
    from lsms_library import Country
    pinned = Country('Tanzania', preload_panel_ids=False).resources[
        'Independent Wave Leaves']['plot_labor']['scripts']['2019-20']
    assert pinned == hashlib.sha256(SCRIPT.read_bytes()).hexdigest()


# ---------------------------------------------------------------------------
# Served tier
# ---------------------------------------------------------------------------


@pytest.fixture(scope='module')
def served():
    from lsms_library import Country
    frame = Country('Tanzania').plot_labor(waves=['2019-20'])
    assert set(frame.index.get_level_values('season')) == {'long rains', 'short rains'}
    return frame.xs('long rains', level='season').reset_index()


@requires_s3
def test_served_2019_20_family_rows(served):
    fam = served[served['source'] == 'family']
    # 1,017 plots of reported days, and (ruling Q5, 2026-12-20) 14 whose three
    # task gates all say No over blank slots: a family 0 keyed gate-zero.
    assert len(fam) == 1031 and fam['i'].nunique() == 608
    assert fam['PersonDays'].sum() == 61246
    reported = fam['Derivation'] == '::plot_labor::member-day-sum'
    gate_zero = fam['Derivation'] == '::plot_labor::gate-zero'
    assert int(reported.sum()) == 1017 and (fam.loc[reported, 'PersonDays'] > 0).all()
    assert int(gate_zero.sum()) == 14 and (fam.loc[gate_zero, 'PersonDays'] == 0).all()
    assert fam['Wage'].isna().all()


@requires_s3
def test_served_2019_20_hired_rows_unchanged(served):
    hired = served[served['source'] == 'hired']
    assert len(hired) == 1031 and hired['i'].nunique() == 608
    assert hired['PersonDays'].sum() == 8517 and hired['Wage'].sum() == 46491540
    fam = served[served['source'] == 'family']
    assert set(zip(fam['i'], fam['plot_id'])) <= set(zip(hired['i'], hired['plot_id']))
    assert served.loc[served['PersonDays'] > 0, 'i'].nunique() == 608
