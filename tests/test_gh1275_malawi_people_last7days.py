"""GH #1275 (R25 a): Malawi 2024-25 people_last7days from Module E.

Invented inputs only.  The driver is run as its own ``__main__``; the frame it
would write is captured.  IHS6 owns the shared refreshment interview, the
Panel half keys on ``id_code`` (not its longitudinal ``PID``), partial totals
sum the answered activities, an unknown age stays unknown, industry is NA,
and GH #1967 adds provenance to the eight original columns.
"""
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import local_tools

MALAWI = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Malawi'
WAVE = '2024-25'
DRIVER = MALAWI / WAVE / '_/people_last7days.py'
XS, PN = 'Cross_Sectional', 'Panel'
N = None
SEVEN = ['hh_e07a', 'hh_e07b', 'hh_e07c', 'hh_e08', 'hh_e09', 'hh_e10', 'hh_e11']
COLUMNS = ['farm_work', 'SOB_work', 'wage_work', 'farm_hrs', 'SB_hrs', 'wage_hrs',
           'wage_industry', 'working_age', 'Derivation']


def _e(key, pid, rows):
    return pd.DataFrame([(*r[:2], *r[2]) for r in rows], columns=[key, pid, *SEVEN]).assign(
        hh_e20b=1111)


def _b(key, pid, rows):
    return pd.DataFrame(rows, columns=[key, pid, 'hh_b05a'])


def _files():
    xs = [('shared', 1, (1, 2, 4, 8, 16, 32, 64)), ('own', 1, (3, N, N, N, N, 0, N)),
          ('own', 2, (N,) * 7), ('own', 3, (N,) * 7), ('own', 4, (0,) * 7)]
    pn = [('retained', 1, (N, N, N, N, N, N, 5)), ('refresh', 1, (9,) * 7)]
    return {
        f'{XS}/hh_mod_a_filt.dta': pd.DataFrame({'case_id': ['shared', 'own']}),
        f'{PN}/hh_mod_a_filt_24.dta': pd.DataFrame({
            'y5_hhid': ['retained', 'refresh'], 'y4_hhid': ['old', None],
            'case_id': ['baseline', 'shared']}),
        f'{XS}/hh_mod_e.dta': _e('case_id', 'PID', xs),
        f'{XS}/hh_mod_b.dta': _b('case_id', 'PID', [('shared', 1, 30), ('own', 1, 40),
                                                     ('own', 2, 3), ('own', 3, None), ('own', 4, 12)]),
        f'{PN}/hh_mod_e_24.dta': _e('y5_hhid', 'id_code', pn).assign(PID=[1001, 1002]),
        f'{PN}/hh_mod_b_24.dta': _b('y5_hhid', 'id_code', [('retained', 1, N), ('refresh', 1, 30)]).assign(
            PID=[2001, 2002]),
    }


@pytest.fixture
def modern_e(monkeypatch):
    from lsms_library.countries.Malawi._ import malawi

    files = _files()
    calls = []

    def read(path, **kwargs):
        key = Path(path).resolve().relative_to(MALAWI / WAVE / 'Data').as_posix()
        calls.append(key)
        return files[key].copy(deep=True)

    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setitem(sys.modules, 'malawi', malawi)
    malawi._ihps24_refreshed.cache_clear()
    try:
        yield files, calls
    finally:
        malawi._ihps24_refreshed.cache_clear()


def _run(monkeypatch):
    writes = []

    def take(frame, filename):
        assert filename == 'people_last7days.parquet'
        writes.append(frame.copy(deep=True))

    monkeypatch.setattr(local_tools, 'to_parquet', take)
    runpy.run_path(str(DRIVER), run_name='__main__')
    [written] = writes
    return written


def test_hours_eligibility_and_shape(modern_e, monkeypatch):
    out = _run(monkeypatch)
    assert list(out.index.names) == ['t', 'i', 'pid'] and out.index.is_unique
    assert list(out.columns) == COLUMNS
    answered = out[['farm_hrs', 'SB_hrs', 'wage_hrs']].notna().any(axis=1)
    assert out.loc[answered, 'Derivation'].eq(
        'Malawi::people_last7days::partial-sum-hours').fillna(False).all()
    assert out.loc[~answered, 'Derivation'].isna().all()
    rows = out.droplevel('t')
    assert set(rows.index) == {('cs-24-shared', '1'), ('cs-24-own', '1'), ('cs-24-own', '2'),
                               ('cs-24-own', '3'), ('cs-24-own', '4'), ('retained', '1')}
    full = rows.loc[('cs-24-shared', '1')]
    assert (full['farm_hrs'], full['SB_hrs'], full['wage_hrs']) == (7, 24, 96)
    assert bool(full['farm_work']) and bool(full['wage_work']) and bool(full['working_age'])
    partial = rows.loc[('cs-24-own', '1')]
    assert partial['farm_hrs'] == 3 and pd.isna(partial['SB_hrs']) and partial['wage_hrs'] == 0
    # A recorded 0 beside an unanswered activity: the total is 0, the stock flag NA.
    assert pd.isna(partial['SOB_work']) and pd.isna(partial['wage_work'])
    child = rows.loc[('cs-24-own', '2')]
    assert not bool(child['working_age']) and pd.isna(child['farm_hrs'])
    unknown = rows.loc[('cs-24-own', '3')]
    assert pd.isna(unknown['working_age']) and unknown.isna().all()
    zero = rows.loc[('cs-24-own', '4')]
    assert zero['farm_hrs'] == 0 and not bool(zero['farm_work']) and bool(zero['working_age'])
    retained = rows.loc[('retained', '1')]
    assert retained['wage_hrs'] == 5 and bool(retained['wage_work'])
    assert pd.isna(retained['working_age'])
    assert out['wage_industry'].isna().all() and str(out['wage_industry'].dtype) == 'string'


@pytest.mark.parametrize('case', ['outside-cover', 'repeated-person', 'roster-repeat'])
def test_changed_release_fails_rather_than_shrinks(modern_e, monkeypatch, case):
    files, _ = modern_e
    if case == 'outside-cover':
        files[f'{XS}/hh_mod_e.dta'].loc[0, 'case_id'] = 'stranger'
    elif case == 'repeated-person':
        files[f'{XS}/hh_mod_e.dta'].loc[1, 'PID'] = 2
    else:
        files[f'{XS}/hh_mod_b.dta'].loc[1, 'PID'] = 2
    # The shared cover helpers name this table, not crop_production (MW24 N3).
    match = 'people_last7days has a record outside' if case == 'outside-cover' else None
    with pytest.raises(ValueError, match=match):
        _run(monkeypatch)
