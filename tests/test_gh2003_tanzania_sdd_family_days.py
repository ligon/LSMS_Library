"""GH #2003: Tanzania 2019-20 family plot labor from ``AG_SEC_3A_time.dta``.

The NPS-SDD release splits the long-rains family-labor block over two
files.  ``AG_SEC_3A`` holds the task gates and the worker roster IDs;
``AG_SEC_3A_time`` repeats them and adds each member's days and hours per
day.  The wave script merges only the 30 day slots, one-to-one on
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
from tests.conftest import requires_s3

SOURCE = countries_root() / 'Tanzania'
WAVE = SOURCE / '2019-20' / '_'
SCRIPT = WAVE / 'plot_labor.py'
NAN = np.nan

GATES = ['ag3a_72a', 'ag3a_72e', 'ag3a_72i']
IDS = [f'ag3a_72{t}_{n}' for t in 'bfj' for n in range(1, 11)]
DAYS = [f'ag3a_72{t}_{n}' for t in 'cgk' for n in range(1, 11)]
HOURS = [f'ag3a_72{t}_{n}' for t in 'dhl' for n in range(1, 11)]
HIRED = ['ag3a_73'] + [f'ag3a_74_{task}{s}' for task in (1, 2, 3) for s in 'abcd']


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
    cols = ['sdd_hhid', 'plotnum'] + GATES + IDS + HIRED
    return pd.DataFrame([{c: r.get(c, NAN) for c in cols} for r in rows])


def _time():
    """The companion file: rows reversed, int plot key, hours far from zero."""
    days = {('H1', 1): dict(ag3a_72c_1=4, ag3a_72c_2=3, ag3a_72g_1=5,
                            ag3a_72d_1=600, ag3a_72d_2=600, ag3a_72h_1=600),
            ('H2', 1): dict(ag3a_72c_1=0, ag3a_72d_1=8)}
    a = _sec3a()
    rows = []
    for _, r in a.iloc[::-1].iterrows():
        row = dict(interview__key='k-' + r['sdd_hhid'], sdd_hhid=r['sdd_hhid'],
                   plotnum=np.int8(r['plotnum']), plotname='invented')
        row.update({c: r[c] for c in GATES + IDS})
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

    def run(sec3a=None, time=None):
        frames = {'AG_SEC_3A.dta': _sec3a() if sec3a is None else sec3a,
                  'AG_SEC_3A_time.dta': _time() if time is None else time}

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
    assert sorted(reads) == ['AG_SEC_3A.dta', 'AG_SEC_3A_time.dta']
    assert out.index.names == ['t', 'i', 'plot_id', 'source'] and out.index.is_unique
    assert list(out.columns) == ['PersonDays', 'Wage']
    expected = {
        ('2019-20', 'H1', '1', 'family'): (12.0, None),   # 4 + 3 + 5 days; hours not summed
        ('2019-20', 'H1', '1', 'hired'): (5.0, 1000.0),
        ('2019-20', 'H1', '2', 'hired'): (0.0, 0.0),      # hire No; family gates all No
        ('2019-20', 'H2', '1', 'family'): (0.0, None),    # a recorded zero is served
    }
    assert sorted(out.index) == sorted(expected)
    for key, (days, wage) in expected.items():
        assert out.at[key, 'PersonDays'] == days, key
        assert pd.isna(out.at[key, 'Wage']) if wage is None else out.at[key, 'Wage'] == wage


def test_hired_rows_are_the_helper_on_sec3a_alone(run_wave):
    out, _ = run_wave()
    import tanzania
    alone = tanzania.plot_labor_for_wave('2019-20', _sec3a(), dict(hhid='sdd_hhid', plot='plotnum'))
    assert not (alone.index.get_level_values('source') == 'family').any()
    pd.testing.assert_frame_equal(out.xs('hired', level='source', drop_level=False),
                                  alone.xs('hired', level='source', drop_level=False))


def _drop_plot(t):
    return t[t['sdd_hhid'] != 'H2']


def _duplicate_plot(t):
    return pd.concat([t, t.iloc[[0]]], ignore_index=True)


def _disagree(t):
    t = t.copy()
    t.loc[t['sdd_hhid'] == 'H2', 'ag3a_72b_1'] = 9
    return t


@pytest.mark.parametrize('sec3a, time, error, match', [
    (None, _drop_plot, AssertionError, 'different plots'),
    (None, _duplicate_plot, pd.errors.MergeError, 'one-to-one'),
    (None, _disagree, AssertionError, 'ag3a_72b_1 disagrees'),
    (None, lambda t: t.drop(columns='ag3a_72k_10'), AssertionError, 'found 29'),
    (lambda a: a.assign(ag3a_72c_1=1.0), None, AssertionError, 'already carries'),
    (None, lambda t: t.assign(**{c: NAN for c in DAYS}), AssertionError, 'no family rows'),
], ids=['missing-plot', 'duplicate-plot', 'id-disagrees', 'missing-slot',
        'slot-in-3a', 'no-days'])
def test_script_refuses_a_bad_pairing(run_wave, sec3a, time, error, match):
    with pytest.raises(error, match=match):
        run_wave(sec3a=None if sec3a is None else sec3a(_sec3a()),
                 time=None if time is None else time(_time()))


def test_script_reads_both_sources_by_literal_path():
    """String-literal reads put both DVC sidecars in the content hash; the
    short-rains AG_SEC_3B_time is not read."""
    calls = [node for node in ast.walk(ast.parse(SCRIPT.read_text()))
             if isinstance(node, ast.Call) and getattr(node.func, 'id', None) == 'get_dataframe']
    assert [c.args[0].value for c in calls] == ['../Data/AG_SEC_3A.dta',
                                                '../Data/AG_SEC_3A_time.dta']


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
    return Country('Tanzania').plot_labor(waves=['2019-20']).reset_index()


@requires_s3
def test_served_2019_20_family_rows(served):
    fam = served[served['source'] == 'family']
    assert len(fam) == 1017 and fam['i'].nunique() == 605
    assert fam['PersonDays'].sum() == 61246 and (fam['PersonDays'] > 0).all()
    assert fam['Wage'].isna().all()


@requires_s3
def test_served_2019_20_hired_rows_unchanged(served):
    hired = served[served['source'] == 'hired']
    assert len(hired) == 1031 and hired['i'].nunique() == 608
    assert hired['PersonDays'].sum() == 8517 and hired['Wage'].sum() == 46491540
    fam = served[served['source'] == 'family']
    assert set(zip(fam['i'], fam['plot_id'])) <= set(zip(hired['i'], hired['plot_id']))
    assert served.loc[served['PersonDays'] > 0, 'i'].nunique() == 608
