"""GH #1834: serve every experienced shock, ranked or not, in Tanzania and Malawi.

Section R (Tanzania) and Module U / AB (Malawi) ask an occurrence question of
every listed shock, rank up to three of those reported, and ask the effect and
coping follow-ups only of the ranked ones.  The finalizer's all-null drop
deleted every unranked experienced shock.  The ruling (2026-12-01) keeps that
drop and serves the occurrence answer (``Experienced``) and the rank (``Rank``)
instead, so the unranked row has content.

The actual producers run here on invented rows: the Tanzania scripts through
``runpy`` and the Malawi YAML waves through ``Wave.grab_data``, then the real
``Country._finalize_result``.  The source-backed counts are in the
``requires_s3`` tests at the end.
"""
from pathlib import Path
import runpy

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root, data_root

ROOT = countries_root()
INDEX = ['t', 'i', 'Shock']
DATA_INFO = Path(local_tools.__file__).resolve().parent / 'data_info.yml'


def _public(country, built):
    c = Country(country, preload_panel_ids=False)
    out = c._finalize_result(built.copy(), c.resources['Data Scheme']['shocks'], 'shocks')
    return out.reorder_levels(INDEX).sort_index()


def _short(i):
    return str(i).rsplit('-', 1)[-1] if str(i).startswith('cs-') else str(i)


# --------------------------------------------------------------- contract

def test_columns_are_registered_optional_canonical_and_declared():
    shocks = yaml.safe_load(DATA_INFO.read_text())['Columns']['shocks']
    assert shocks['Experienced']['type'] == 'bool'
    assert shocks['Rank']['type'] == 'int'
    assert shocks['Experienced']['optional'] and shocks['Rank']['optional']
    for country in ('Tanzania', 'Malawi'):
        scheme = Country(country, preload_panel_ids=False).resources['Data Scheme']['shocks']
        assert scheme['Experienced'] == 'bool' and scheme['Rank'] == 'int'


# --------------------------------------------------------------- Tanzania

TZ_FOLLOW = {'2008-15': ('hr_03', ['hr_06_1', 'hr_06_2', 'hr_06_3']),
             '2019-20': ('hh_r03', ['hh_r04_1', 'hh_r04_2']),
             '2020-21': ('hh_r03', ['hh_r04_1', 'hh_r04_2'])}


def _tz_section_r(folder, yes, no):
    """Invented Section R grid: (household, shock, Q1, Q2, effect, coping)."""
    rows = [('h1', 'Drought', yes, 'MOST SEVERE', 'INCOME LOSS', 'SOLD ASSETS'),
            ('h1', 'Floods', yes, None, None, None),
            ('h1', 'Theft', yes, 'SECOND MOST SEVERE', 'NEITHER', 'DID NOT DO ANYTHING'),
            ('h1', 'Fire', no, None, None, None),
            # Answered NO but ranked and followed up (Tanzania R4 4085-001).
            ('h2', 'Illness', no, 'THIRD MOST SEVERE', 'INCOME LOSS', 'DID NOT DO ANYTHING'),
            # Every reported shock unranked: the household had no served row.
            ('h3', 'Drought', yes, None, None, None),
            ('h3', 'Theft', None, None, None, None)]
    effect, coping = TZ_FOLLOW[folder]
    hh, sid, occ, rank = {'2008-15': ('r_hhid', 'hr_00', 'hr_01', 'hr_02'),
                          '2019-20': ('sdd_hhid', 'shock_id', 'hh_r01', 'hh_r02'),
                          '2020-21': ('y5_hhid', 'shockid', 'hh_r01', 'hh_r02')}[folder]
    df = pd.DataFrame(rows, columns=[hh, sid, occ, rank, effect, coping[0]])
    for col in coping[1:]:
        df[col] = None
    for col in (occ, rank, effect, *coping):
        df[col] = df[col].astype('category')
    if folder == '2008-15':
        # GH #1917: unserved follow-ups the script reads raw as evidence.
        for col in ('hr_04', 'hr_05_1', 'hr_05_2'):
            df[col] = None
        df['round'] = 4
        # Each household-round arrives once per descendant panel line (GH #637).
        df = pd.concat([df.assign(UPHI=1), df.assign(UPHI=2)], ignore_index=True)
    return df


@pytest.fixture
def run_tz(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT / 'Tanzania' / '_'))

    def run(folder, raw):
        written = []
        monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **k: raw.copy())
        monkeypatch.setattr(local_tools, 'to_parquet',
                            lambda df, *a, **k: written.append(df.copy()))
        runpy.run_path(str(ROOT / 'Tanzania' / folder / '_' / 'shocks.py'),
                       run_name='__gh1834__')
        assert len(written) == 1
        return written[0]
    return run


def _check_tanzania(built, t):
    assert built.index.is_unique
    keys = {(_short(i), s) for _, i, s in built.index}
    # The NO row with no follow-up (h1 Fire) and the unanswered one (h3
    # Theft) are not rows; the NO row that was ranked and followed up is.
    assert keys == {('h1', 'Drought'), ('h1', 'Floods'), ('h1', 'Theft'),
                    ('h2', 'Illness'), ('h3', 'Drought')}
    assert built['Experienced'].dtype == 'boolean'
    assert built['Rank'].dtype == 'Int64'

    public = _public('Tanzania', built)
    # The unranked rows survive the (unchanged) all-null drop.
    assert len(public) == 5
    no = public.loc[(t, 'h2', 'Illness')]
    assert no['Experienced'] == False and no['Rank'] == 3  # noqa: E712
    assert no['HowCoped0'] == 'DID NOT DO ANYTHING'
    assert public['Experienced'].sum() == 4
    unranked = public.loc[(t, 'h1', 'Floods')]
    assert bool(unranked['Experienced']) and pd.isna(unranked['Rank'])
    follow = [c for c in public.columns if c.startswith(('Affected', 'HowCoped'))]
    assert unranked[follow].isna().all()
    assert public.loc[(t, 'h3', 'Drought'), 'Experienced']
    ranked = public.loc[(t, 'h1', 'Drought')]
    assert ranked['Rank'] == 1 and ranked['AffectedIncome'] and not ranked['AffectedAssets']
    assert ranked['HowCoped0'] == 'SOLD ASSETS'
    assert public.loc[(t, 'h1', 'Theft'), 'Rank'] == 2
    assert public['Rank'].dtype == 'Int64' and public['Experienced'].dtype == 'boolean'


def _labels(folder):
    return ('yes', 'no') if folder == '2020-21' else ('YES', 'NO')


@pytest.mark.parametrize('folder', list(TZ_FOLLOW))
def test_tanzania_scripts_serve_every_yes_shock_with_its_rank(run_tz, folder):
    built = run_tz(folder, _tz_section_r(folder, *_labels(folder)))
    _check_tanzania(built, {'2008-15': '2014-15'}.get(folder, folder))


@pytest.fixture
def tz_yaml_wave(tmp_path, monkeypatch):
    """The served route for 2019-20 / 2020-21: YAML before the wave scripts."""
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()

    def build(folder, raw):
        monkeypatch.setattr(local_tools, 'get_dataframe', lambda *a, **k: raw.copy())
        return Country('Tanzania', preload_panel_ids=False)[folder].grab_data('shocks')
    yield build
    data_root.cache_clear()


@pytest.mark.parametrize('folder', ['2019-20', '2020-21'])
def test_tanzania_yaml_waves_serve_every_yes_shock_with_its_rank(tz_yaml_wave, folder):
    built = tz_yaml_wave(folder, _tz_section_r(folder, *_labels(folder)))
    _check_tanzania(built, folder)


@pytest.mark.parametrize('folder', list(TZ_FOLLOW))
def test_tanzania_refuses_an_unknown_label(run_tz, folder):
    raw = _tz_section_r(folder, *_labels(folder))
    rank = 'hr_02' if folder == '2008-15' else 'hh_r02'
    raw[rank] = raw[rank].astype(object).replace({'MOST SEVERE': 'WORST'}).astype('category')
    with pytest.raises(ValueError, match='unrecognised Q1/Q2 labels'):
        run_tz(folder, raw)


@pytest.mark.parametrize('folder', ['2019-20', '2020-21'])
def test_tanzania_yaml_refuses_an_unknown_occurrence_label(tz_yaml_wave, folder):
    raw = _tz_section_r(folder, *_labels(folder))
    raw['hh_r01'] = raw['hh_r01'].astype(object).replace({_labels(folder)[0]: 'MAYBE'})
    with pytest.raises(ValueError, match='unrecognised Q1/Q2 labels'):
        tz_yaml_wave(folder, raw)


# --------------------------------------------------------------- Malawi

MW_WAVES = {
    # wave: file, hhid, shock, occurrence, rank, (Yes, No), (rank labels)
    '2004-05': ('sec_ab.dta', 'case_id', 'ab02', 'ab01', 'ab03',
                ('Yes', 'No'), (1.0, 2.0, 3.0, 'Not ranked')),
    '2010-11': ('Full_Sample/Household/hh_mod_u.dta', 'case_id', 'hh_u0a', 'hh_u01', 'hh_u02',
                ('Yes', 'No'), ('Most Severe', 'Second most severe', 'Third most severe', None)),
    '2013-14': ('HH_MOD_U_13.dta', 'y2_hhid', 'hh_u0a', 'hh_u01', 'hh_u02',
                ('YES', 'NO'), ('MOST SEVERE', 'SECOND MOST SEVERE', 'THIRD MOST SEVERE', None)),
    '2016-17': ('Cross_Sectional/hh_mod_u.dta', 'case_id', 'hh_u0a', 'hh_u01', 'hh_u02',
                ('Yes', 'No'), ('Most Severe', 'Second Most Severe', 'Third', None)),
    '2019-20': ('Cross_Sectional/HH_MOD_U.dta', 'case_id', 'hh_u0a', 'hh_u01', 'hh_u02',
                ('Yes', 'No'), ('Most Severe', 'Second Most Severe', 'Third', None)),
}


def _mw_module(wave):
    _, hh, shock, occ, rank, (yes, no), (r1, r2, r3, unranked) = MW_WAVES[wave]
    rows = [('a', 'Drought', yes, r1, 'x'),
            ('a', 'Floods', yes, unranked, None),
            ('a', 'Theft', yes, r3, 'x'),
            ('a', 'Earthquakes', no, None, None),
            # No, but followed up: the occurrence question decides.
            ('b', 'Floods', no, r2, 'x'),
            ('b', 'Theft', None, None, None),
            # Every reported shock unranked: absent from the served table before.
            ('c', 'Drought', yes, unranked, None),
            ('c', 'Floods', yes, unranked, None)]
    df = pd.DataFrame(rows, columns=[hh, shock, occ, rank, 'fu'])
    answered = df.pop('fu').notna()
    if wave == '2004-05':
        df['ab04'] = np.where(answered, 'Income loss', None)
        for col in ('ab07a', 'ab07b', 'ab07c'):
            df[col] = np.where(answered, 'Spent cash savings', None)
    else:
        for col in ('hh_u03a', 'hh_u03b', 'hh_u03c', 'hh_u03d', 'hh_u03e'):
            df[col] = np.where(answered, 'Decrease' if wave != '2013-14' else 'DECREASE', None)
        for col in ('hh_u04a', 'hh_u04b', 'hh_u04c'):
            df[col] = np.where(answered, 'Relied on own savings', None)
    # GH #1917: unserved follow-ups each wave now reads raw as evidence.
    for col in MW_RAW_FOLLOWUPS.get(wave, ()):
        df[col] = None
    return df


MW_RAW_FOLLOWUPS = {
    '2004-05': ('ab05', 'ab06a', 'ab06b', 'ab07aoth', 'ab07both', 'ab07coth'),
    '2010-11': ('hh_u04a_os', 'hh_u04b_os', 'hh_u04c_os'),
    '2019-20': ('hh_u01_1', 'hh_u01_2a', 'hh_u01_2b'),
}


@pytest.fixture
def malawi_wave(tmp_path, monkeypatch):
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()

    def build(wave, raw):
        name = Path(MW_WAVES[wave][0]).name

        def read(fn, **kwargs):
            if Path(fn).name != name:
                raise FileNotFoundError(fn)
            return raw.copy()
        monkeypatch.setattr(local_tools, 'get_dataframe', read)
        return Country('Malawi', preload_panel_ids=False)[wave].grab_data('shocks')
    yield build
    data_root.cache_clear()


@pytest.mark.parametrize('wave', list(MW_WAVES))
def test_malawi_serves_every_reported_shock_with_its_rank(malawi_wave, wave):
    built = malawi_wave(wave, _mw_module(wave))
    # a/Earthquakes (No, no follow-up) and b/Theft (unanswered) are not rows;
    # b/Floods (No, but ranked and followed up) is, with Experienced False.
    assert {(_short(i), s) for _, i, s in built.index} == {
        ('a', 'Drought'), ('a', 'Floods'), ('a', 'Theft'), ('b', 'Floods'),
        ('c', 'Drought'), ('c', 'Floods')}
    public = _public('Malawi', built)
    assert len(public) == 6
    assert public['Experienced'].dtype == 'boolean'
    assert public['Rank'].dtype == 'Int64'
    experienced = {(_short(i), s): e for (_, i, s), e in public['Experienced'].items()}
    assert experienced.pop(('b', 'Floods')) == False  # noqa: E712
    assert all(experienced.values())
    rank = {(_short(i), s): r for (_, i, s), r in public['Rank'].items()}
    assert rank[('a', 'Drought')] == 1 and rank[('a', 'Theft')] == 3
    assert rank[('b', 'Floods')] == 2
    for key in [('a', 'Floods'), ('c', 'Drought'), ('c', 'Floods')]:
        assert pd.isna(rank[key])
    follow = [c for c in public.columns if c.startswith(('Affected', 'HowCoped'))]
    unranked = public[public['Rank'].isna()]
    assert unranked[follow].isna().all(axis=None)
    ranked = public[public['Rank'].notna()]
    assert ranked['AffectedIncome'].all() and ranked['HowCoped0'].notna().all()


@pytest.mark.parametrize('wave', ['2004-05', '2019-20'])
def test_malawi_refuses_unknown_labels_and_an_empty_screen(malawi_wave, wave):
    _, _, _, occ, rank, *_ = MW_WAVES[wave]
    raw = _mw_module(wave)
    with pytest.raises(ValueError, match='unrecognised occurrence'):
        malawi_wave(wave, raw.assign(**{occ: raw[occ].replace({raw[occ].iloc[0]: 'Maybe'})}))
    with pytest.raises(ValueError, match='unrecognised rank'):
        malawi_wave(wave, raw.assign(**{rank: raw[rank].replace({raw[rank].iloc[0]: 'Worst'})}))
    with pytest.raises(ValueError, match='occurrence screen is empty'):
        malawi_wave(wave, raw.assign(**{occ: None}))


# --------------------------------------------------------------- data

@pytest.mark.requires_s3
def test_tanzania_served_rows_are_the_reported_shocks_of_section_r(fresh_process_fingerprints):
    served = Country('Tanzania').shocks()
    got = {str(t): int(n) for t, n in served.groupby(level='t', observed=True).size().items()}
    # Every YES row, plus R4's one NO row that was ranked and followed up.
    assert got == {'2008-09': 10241, '2010-11': 10216, '2012-13': 10741,
                   '2014-15': 8527, '2019-20': 864, '2020-21': 5067}
    assert served['Experienced'].notna().all()
    r4 = served.xs('2014-15', level='t')
    assert int((~r4['Experienced']).sum()) == 1
    assert r4['Rank'].notna().sum() == 6723
    follow = [c for c in r4.columns if c.startswith(('Affected', 'HowCoped'))]
    # Follow-ups exist exactly where the shock is ranked in R4.
    assert (r4[follow].notna().any(axis=1) == r4['Rank'].notna()).all()


@pytest.mark.requires_s3
def test_malawi_2019_20_serves_every_yes_and_the_households_with_none_ranked():
    path = ROOT / 'Malawi' / '2019-20' / 'Data' / 'Cross_Sectional' / 'HH_MOD_U.dta'
    raw = local_tools.get_dataframe(str(path), convert_categoricals=False)
    yes = raw[raw['hh_u01'].eq(1)]
    served = Country('Malawi').shocks(waves=['2019-20'])
    assert len(served) == len(yes) == 44757
    assert served['Rank'].notna().sum() == raw['hh_u02'].notna().sum() == 21024
    ranked_hh = set(yes.loc[yes['hh_u02'].notna(), 'case_id'].map(local_tools.format_id))
    unranked_only = set(yes['case_id'].map(local_tools.format_id)) - ranked_hh
    assert len(unranked_only) == 832
    hh = set(served.index.get_level_values('i'))
    assert {'cs-19-' + i for i in unranked_only} <= hh


def test_experienced_is_not_flagged_as_a_constant_column():
    """True on every row of most waves by construction (GH #1834)."""
    from lsms_library.diagnostics import _check_no_constant_columns
    df = pd.DataFrame({'Experienced': pd.array([True] * 3, dtype='boolean'),
                       'HowCoped0': ['a', 'b', 'c']})
    assert _check_no_constant_columns(df).status == 'pass'
    # The exemption is by name: any other constant column still warns.
    assert _check_no_constant_columns(df.assign(Other=1)).status == 'warn'
