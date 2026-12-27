"""The Tanzania 2020-21 plot_labor wave script's refusals (review of PR 2200, F1).

Before the review the script asserted only a unique, non-empty index, so a
release without the family task gates, or with a day slot missing, built
quietly.  It now refuses what 2019-20's script refuses, less the two-file
merge: a file without the 3 task gates and 30 worker-ID slots, anything but
30 day slots, a listed worker without days in that slot, and a result with no
family row of reported days.  The builder refuses a gate answer that is not a
code.  All frames here are invented.
"""
import runpy
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.paths import countries_root

SOURCE = countries_root() / 'Tanzania'
WAVE = SOURCE / '2020-21' / '_'
SCRIPT = WAVE / 'plot_labor.py'
NAN = np.nan

GATES = ['ag3a_72a', 'ag3a_72e', 'ag3a_72i']
IDS = [f'ag3a_72{t}_{n}' for t in 'bfj' for n in range(1, 11)]
DAYS = [f'ag3a_72{t}_{n}' for t in 'cgk' for n in range(1, 11)]
HIRED = ['ag3a_73'] + [f'ag3a_74_{task}{s}' for task in (1, 2, 3) for s in 'abcd']


def _sec3a():
    """Three invented plots.  H1/1: hired and family days; H1/2: every
    answer No over blank cells; H2/1: hire unanswered, one member listed with
    a recorded zero."""
    rows = [dict(y5_hhid='H1', plot_id=1.0, ag3a_72a=1, ag3a_72e=1, ag3a_72i=2,
                 ag3a_72b_1=1, ag3a_72b_2=2, ag3a_72f_1=1,
                 ag3a_72c_1=4, ag3a_72c_2=3, ag3a_72g_1=5,
                 ag3a_73=1, ag3a_74_1a=2, ag3a_74_2b=3, ag3a_74_1d=1000),
            dict(y5_hhid='H1', plot_id=2.0, ag3a_72a=2, ag3a_72e=2, ag3a_72i=2,
                 ag3a_73=2),
            dict(y5_hhid='H2', plot_id=1.0, ag3a_72a=1, ag3a_72e=2, ag3a_72i=2,
                 ag3a_72b_1=3, ag3a_72c_1=0)]
    cols = ['y5_hhid', 'plot_id'] + GATES + IDS + DAYS + HIRED
    return pd.DataFrame([{c: r.get(c, NAN) for c in cols} for r in rows])


@pytest.fixture
def run_wave(monkeypatch):
    monkeypatch.chdir(WAVE)
    monkeypatch.syspath_prepend(str(SOURCE / '_'))
    monkeypatch.delitem(sys.modules, 'tanzania', raising=False)
    written = []
    monkeypatch.setattr(local_tools, 'to_parquet',
                        lambda df, *a, **k: written.append(df.copy(deep=True)))

    def run(sec3a, sec3b=None):
        if sec3b is None:
            sec3b = _sec3a().rename(columns=lambda c: c.replace('ag3a_', 'ag3b_'))
            sec3b['ag3b_00'] = [1, 1, 2]

        def reader(path, **kwargs):
            assert kwargs.get('convert_categoricals') is False
            frames = {'ag_sec_3a.dta': sec3a, 'ag_sec_3b.dta': sec3b}
            return frames[Path(path).name].copy(deep=True)

        monkeypatch.setattr(local_tools, 'get_dataframe', reader)
        runpy.run_path(str(SCRIPT), run_name='__tz2020_plot_labor__')
        assert len(written) == 1
        return written[-1]
    return run


def test_the_held_shape_builds(run_wave):
    out = run_wave(_sec3a())
    short = out.xs('short rains', level='season')
    assert short.PersonDays.to_dict() == {
        ('2020-21', 'H1', '1', 'family'): 12., ('2020-21', 'H1', '1', 'hired'): 5.,
        ('2020-21', 'H1', '2', 'family'): 0., ('2020-21', 'H1', '2', 'hired'): 0.}
    assert short.SourceMember.eq('5639/ag_sec_3b.dta').all()
    out = out.xs('long rains', level='season')
    assert out.SourceMember.eq('5639/ag_sec_3a.dta').all()
    assert out['Derivation'].to_dict() == {
        ('2020-21', 'H1', '1', 'family'): '::plot_labor::member-day-sum',
        ('2020-21', 'H1', '1', 'hired'): '::plot_labor::member-day-sum',
        ('2020-21', 'H1', '2', 'family'): '::plot_labor::gate-zero',
        ('2020-21', 'H1', '2', 'hired'): '::plot_labor::gate-zero',
        ('2020-21', 'H2', '1', 'family'): '::plot_labor::member-day-sum'}
    assert out['PersonDays'].to_dict() == {
        ('2020-21', 'H1', '1', 'family'): 12.0, ('2020-21', 'H1', '1', 'hired'): 5.0,
        ('2020-21', 'H1', '2', 'family'): 0.0, ('2020-21', 'H1', '2', 'hired'): 0.0,
        ('2020-21', 'H2', '1', 'family'): 0.0}


def _set(col, value, hh='H1', plot=1.0):
    def edit(a):
        a = a.copy()
        a.loc[(a['y5_hhid'] == hh) & (a['plot_id'] == plot), col] = value
        return a
    return edit


@pytest.mark.parametrize('edit, error, match', [
    (lambda a: a.drop(columns=GATES), AssertionError, 'found 30$'),
    (lambda a: a.drop(columns='ag3a_72e'), AssertionError, 'found 32'),
    (lambda a: a.rename(columns={g: g.upper() for g in GATES}), AssertionError, 'found 30$'),
    (lambda a: a.drop(columns=IDS), AssertionError, 'found 3$'),
    (lambda a: a.drop(columns='ag3a_72k_10'), AssertionError, 'found 29'),
    (_set('ag3a_72c_2', NAN), AssertionError,
     '1 worker.s. listed in ag3a_72b_2 have no days in ag3a_72c_2'),
    (_set('ag3a_72j_1', 1), AssertionError,
     '1 worker.s. listed in ag3a_72j_1 have no days in ag3a_72k_1'),
    (lambda a: a.assign(**{c: NAN for c in IDS + DAYS}), AssertionError, 'no family rows'),
    (lambda a: a.assign(**{g: a[g].map({1: 'Yes', 2: 'No'}) for g in GATES}), ValueError,
     'answer.s. to ag3a_72a are not codes'),
    (lambda a: a.assign(ag3a_73=a['ag3a_73'].map({1: 'Yes', 2: 'No'})), ValueError,
     'answer.s. to ag3a_73 are not codes'),
], ids=['gates-dropped', 'one-gate-dropped', 'gates-renamed', 'ids-dropped',
        'slot-dropped', 'listed-worker-without-days', 'listed-harvester-without-days',
        'no-workers', 'gates-value-labelled', 'hire-gate-value-labelled'])
def test_script_refuses(run_wave, edit, error, match):
    with pytest.raises(error, match=match):
        run_wave(edit(_sec3a()))


def test_y5_short_rains_are_also_checked_for_missing_days(run_wave):
    short = _sec3a().rename(columns=lambda c: c.replace('ag3a_', 'ag3b_'))
    short['ag3b_00'] = 1
    short.loc[0, 'ag3b_72c_2'] = NAN
    with pytest.raises(AssertionError, match='listed in ag3b_72b_2 have no days'):
        run_wave(_sec3a(), short)
