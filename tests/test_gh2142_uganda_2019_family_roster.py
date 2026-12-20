"""GH #2142 -- Uganda 2019-20 plot_labor reads the family-labor rosters.

2019-20 asks family labor per household member, in separate rosters
``Data1/Agric/AGSEC3A_1.dta`` / ``AGSEC3B_1.dta``: one row per (plot, member),
gate ``s3aq33`` / ``s3bq33`` (1 Yes / 2 No) and days ``s3aq33_1`` /
``s3bq33_1``.  The library said the roster was not in-repo and served
2019-20 hired labor only.  Both rosters are tracked; ``_family_roster_days``
now sums the members' days per plot (a "No" is 0, a member with no answer is
missing, ``min_count=1``) and serves a ``family`` row per plot.

Tiers: config pins and synthetic builds (always run); the held rosters
(credential gated).
"""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

T = '2019-20'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2142', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC3A_1/3B_1')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def test_2019_20_declares_both_family_rosters():
    cm = ug.LABOR_COLMAPS[T]
    assert cm['A']['family_roster'] == {
        'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
        'worker': 'fam_labour__id', 'flag': 's3aq33', 'days': 's3aq33_1'}
    assert cm['B']['family_roster'] == {
        'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
        'worker': 'fam_labour_3b__id', 'flag': 's3bq33', 'days': 's3bq33_1'}
    assert 'family' not in cm['A'] and 'family' not in cm['B']


def test_the_wave_script_reads_both_rosters_loudly():
    script = countries_root() / 'Uganda' / T / '_' / 'plot_labor.py'
    tree = ast.parse(script.read_text())
    loads = sorted(ast.literal_eval(n.args[0]) for n in ast.walk(tree)
                   if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                   and n.func.id == 'get_dataframe'
                   and isinstance(n.args[0], ast.Constant))
    assert loads == ['../Data1/Agric/AGSEC3A_1.dta', '../Data1/Agric/AGSEC3B_1.dta']
    call = next(n for n in ast.walk(tree) if isinstance(n, ast.Call)
                and isinstance(n.func, ast.Name) and n.func.id == 'plot_labor_for_wave')
    assert any(k.arg == 'family_rosters' for k in call.keywords)
    # Each visit is bound to its own roster (a sorted list cannot see a swap).
    [rosters] = [n.value for n in ast.walk(tree) if isinstance(n, ast.Assign)
                 and isinstance(n.targets[0], ast.Name)
                 and n.targets[0].id == 'family_rosters']
    assert {ast.literal_eval(k): ast.literal_eval(v.args[0])
            for k, v in zip(rosters.keys, rosters.values)} == {
        'A': '../Data1/Agric/AGSEC3A_1.dta', 'B': '../Data1/Agric/AGSEC3B_1.dta'}


# ---------------------------------------------------------------------------
# synthetic
# ---------------------------------------------------------------------------

def _main(prefix, plots):
    n = len(plots)
    return pd.DataFrame({'hhid': ['h1'] * n, 'parcelID': [1] * n, 'pltid': plots,
                         f'{prefix}34': [1] * n, f'{prefix}35a': [2.0] * n,
                         f'{prefix}35b': [np.nan] * n, f'{prefix}35c': [np.nan] * n,
                         f'{prefix}36': [100.0] * n})


# plot: [(gate, days), ...] over its members
MEMBERS = {
    1: [(1, 10.0), (1, 5.0), (2, np.nan)],        # 15
    2: [(2, np.nan), (2, np.nan)],                 # all No -> reported 0
    3: [(np.nan, np.nan), (1, 4.0)],               # one member unanswered -> 4
    4: [(np.nan, np.nan), (np.nan, np.nan)],       # nothing answered -> not served
    5: [(1, 7.0)],                                 # no AGSEC3A row: served on its key
    6: [(1, np.nan), (2, np.nan)],                 # a Yes without days, a No -> NA
    7: [(1, np.nan), (1, 4.0)],                    # a Yes without days beside 4 -> 4
    8: [(1, np.nan)],                              # a Yes without days alone -> NA
}


def _roster(prefix, worker, members=MEMBERS):
    rows = [{'hhid': 'h1', 'parcelID': 1, 'pltid': plot, worker: k + 1,
             f'{prefix}33': gate, f'{prefix}33_1': days}
            for plot, ms in members.items() for k, (gate, days) in enumerate(ms)]
    return pd.DataFrame(rows)


def _build(rosters):
    return ug.plot_labor_for_wave(T, _main('s3aq', [1, 2, 3, 4, 6]),
                                  _main('s3bq', [1, 2]), ug.LABOR_COLMAPS[T],
                                  source_refs={'A': 'a', 'B': 'b'},
                                  family_rosters=rosters)


def test_members_are_summed_per_plot():
    out = _build({'A': _roster('s3aq', 'fam_labour__id')})
    fam = out.xs('family', level='source').reset_index().set_index('plot_id')['PersonDays']
    assert fam.dropna().to_dict() == {'h1-1-1': 15.0, 'h1-1-2': 0.0, 'h1-1-3': 4.0,
                                      'h1-1-5': 7.0, 'h1-1-7': 4.0}
    # A reported "Yes, worked" with no day count, and no member reporting days:
    # built NA, never the 0 that its "No" member sums to.  (The API then drops
    # such a row, as it drops an all-blank plot: a family row has no Wage.)
    assert sorted(fam[fam.isna()].index) == ['h1-1-6', 'h1-1-8']
    assert str(fam.dtype) == 'Float64'
    assert set(out.xs('family', level='source').index.get_level_values('season')) == {'A'}
    assert set(out.xs('family', level='source').index.get_level_values('labor_obs')) \
        == {'unresolved_observation'}


def test_each_visit_reads_its_own_roster():
    out = _build({'A': _roster('s3aq', 'fam_labour__id'),
                  'B': _roster('s3bq', 'fam_labour_3b__id', {1: [(1, 3.0)]})})
    fam = out.xs('family', level='source').reset_index()
    b = fam[fam['season'] == 'B']
    assert b[['plot_id', 'PersonDays']].values.tolist() == [['h1-1-1', 3.0]]


def test_hired_rows_are_unchanged_by_the_rosters():
    with_rosters = _build({'A': _roster('s3aq', 'fam_labour__id')})
    without = _build(None)
    pd.testing.assert_frame_equal(with_rosters.xs('hired', level='source', drop_level=False),
                                  without)


def test_duplicate_members_and_missing_keys_are_refused():
    r = _roster('s3aq', 'fam_labour__id')
    with pytest.raises(ValueError, match='duplicate'):
        _build({'A': pd.concat([r, r.iloc[[0]]], ignore_index=True)})
    r2 = r.copy()
    r2.loc[0, 'pltid'] = np.nan
    with pytest.raises(ValueError, match='no plot'):
        _build({'A': r2})


def test_a_roster_needs_its_declaration_and_excludes_family_cells():
    cm = {'A': dict(ug.LABOR_COLMAPS[T]['A'])}
    r = _roster('s3aq', 'fam_labour__id')
    with pytest.raises(ValueError, match='declares no family_roster'):
        ug.plot_labor_for_wave(T, None, None, {'A': {}}, family_rosters={'A': r})
    cm['A']['family'] = ['s3aq99']
    with pytest.raises(ValueError, match='both declared'):
        ug.plot_labor_for_wave(T, None, None, cm, family_rosters={'A': r})


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@needs_data
def test_held_rosters():
    from lsms_library.local_tools import get_dataframe
    base = countries_root() / 'Uganda' / T
    a = get_dataframe(str(base / 'Data' / 'Agric' / 'agsec3a.dta'), convert_categoricals=False)
    b = get_dataframe(str(base / 'Data' / 'Agric' / 'agsec3b.dta'), convert_categoricals=False)
    ra = get_dataframe(str(base / 'Data1' / 'Agric' / 'AGSEC3A_1.dta'), convert_categoricals=False)
    rb = get_dataframe(str(base / 'Data1' / 'Agric' / 'AGSEC3B_1.dta'), convert_categoricals=False)
    refs = {'A': 'a', 'B': 'b'}
    new = ug.plot_labor_for_wave(T, a, b, ug.LABOR_COLMAPS[T], source_refs=refs,
                                 family_rosters={'A': ra, 'B': rb})
    old = ug.plot_labor_for_wave(T, a, b, ug.LABOR_COLMAPS[T], source_refs=refs)
    pd.testing.assert_frame_equal(new.xs('hired', level='source', drop_level=False), old)
    fam = new.xs('family', level='source').reset_index()
    got = {s: (len(g), float(g['PersonDays'].sum()), int((g['PersonDays'] == 0).sum()),
               int(g['PersonDays'].isna().sum()))
           for s, g in fam.groupby('season')}
    # Measured 2026-12-18: plots built, family person-days, reported zeros, and
    # plots built NA (one B plot: a "Yes" without days, a "No", four blank).
    # The API drops that NA row (a family row has no Wage, and
    # _finalize_result drops rows with no data), so it serves 6,382 B plots.
    assert got == {'A': (5819, 207877.0, 160, 0), 'B': (6383, 223396.0, 204, 1)}
    # Roster plots with no row in that visit's AGSEC3A / 3B, served on their keys.
    for season, main, n in (('A', a, 16), ('B', b, 13)):
        keys = set(ug._plot_key(ug._format_agsec_hhid(main['hhid'], T),
                                main['parcelID'].apply(ug.format_id),
                                main['pltid'].apply(ug.format_id)))
        f = fam[fam['season'] == season]
        assert int((~f['plot_id'].isin(keys)).sum()) == n
    # Incomplete rosters: plots whose members are all unanswered (not served)
    # and plots mixing answered and unanswered members (served, answered sum).
    for roster, gate, days, worker, want in (
            (ra, 's3aq33', 's3aq33_1', 'fam_labour__id', (81, 16)),
            (rb, 's3bq33', 's3bq33_1', 'fam_labour_3b__id', (62, 12))):
        answered = roster[gate].notna() | roster[days].notna()
        per_plot = answered.groupby([roster['hhid'], roster['parcelID'], roster['pltid']])
        assert (int((~per_plot.any()).sum()), int((per_plot.any() & ~per_plot.all()).sum())) == want
