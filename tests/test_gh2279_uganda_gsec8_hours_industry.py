"""GH #2279 -- Design & empirical audit tests for Uganda people_last7days hours
and industry (2005-06 GSEC7/GSEC7B and 2009-10..2019-20 GSEC8).

Tiers:
- Offline synthetic & static wiring tests (always run): cover Malawi/Tanzania-
  style main+secondary job routing, same-bucket summation, 3-activity (>2-job)
  edge cases, status vs ag-disambiguation routing, non-worker NA vs gate-zero
  modes, 4-regime ISIC harmonization + secondary-job wage_industry fallback,
  2005-06 Option 1 (NA) vs Option 2 (single-activity) handling, GSEC7B
  deduplication, and static isolation (unimported by Uganda builders).
- Held-data L1 tests (``@pytest.mark.requires_s3``): pin exact 8-wave row
  counts, 3-activity counts, ISIC industry and secondary wage_industry
  coverage, 2005-06 single- vs multi-activity breakdown, hours tail checks, and
  0 Uganda cache-hash movement.
"""
from __future__ import annotations

import ast

import numpy as np
import pandas as pd
import pytest

from lsms_library import _uganda_gsec8_hours_industry_audit as audit
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

UGANDA = countries_root() / 'Uganda'
NA = np.nan


# ---------------------------------------------------------------------------
# Synthetic helpers
# ---------------------------------------------------------------------------

def _synthetic_gsec8_wave(wave: str, rows: list[dict], ages: list[float]):
    """Build synthetic GSEC8 + GSEC2 frames using ``wave``'s exact column names."""
    p_src = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    h_src = audit.UGANDA_GSEC8_HOURS_INDUSTRY_SOURCES[wave]
    n = len(rows)
    act_data: dict[str, list] = {
        p_src['hhid']: ['H1'] * n,
        p_src['pid']: [str(k + 1) for k in range(n)],
        p_src['wage'][0]: [r.get('wage', 2) for r in rows],
        p_src['sob'][0]: [r.get('sob1', 2) for r in rows],
        p_src['sob'][1]: [r.get('sob2', 2) for r in rows],
        p_src['farm'][0]: [r.get('farm', 2) for r in rows],
        h_src['main_status']: [r.get('q22', NA) for r in rows],
        h_src['sec_status']: [r.get('q41', NA) for r in rows],
        h_src['main_industry_col']: [r.get('ind1', NA) for r in rows],
        h_src['sec_industry_col']: [r.get('ind2', NA) for r in rows],
    }
    if h_src.get('main_industry_alt_col'):
        act_data[h_src['main_industry_alt_col']] = [r.get('ind1_alt', NA) for r in rows]
    if h_src.get('sec_industry_alt_col'):
        act_data[h_src['sec_industry_alt_col']] = [r.get('ind2_alt', NA) for r in rows]

    for idx_d, col in enumerate(h_src['main_hours_cols']):
        act_data[col] = [
            r['main_days'][idx_d] if 'main_days' in r else NA for r in rows
        ]

    sec_cols = h_src['sec_hours_cols']
    if len(sec_cols) == 1:
        act_data[sec_cols[0]] = [r.get('sec_hrs', NA) for r in rows]
    else:
        for idx_d, col in enumerate(sec_cols):
            act_data[col] = [
                r['sec_days'][idx_d] if 'sec_days' in r else NA for r in rows
            ]

    act = pd.DataFrame(act_data)
    ros = pd.DataFrame({
        p_src['r_hhid']: ['H1'] * n,
        p_src['r_pid']: [str(k + 1) for k in range(n)],
        p_src['age']: ages,
    })
    if p_src.get('age_99_year'):
        ros[p_src['age_99_year']] = [1985] * n
    return act, ros


def _synthetic_2005(rows: list[dict], ages: list[float], g7b_rows: list[dict] | None = None):
    n = len(rows)
    act_data: dict[str, list] = {
        'HHID': ['1001'] * n,
        'PID': [str(k + 1) for k in range(n)],
        'hh7q2': [r.get('wage', 2) for r in rows],
        'hh7q3': [r.get('farm', 2) for r in rows],
        'hh7q4': [r.get('sob', 2) for r in rows],
    }
    for idx_d, d in enumerate(range(10, 17)):
        act_data[f'hh7q{d}a'] = [
            r['days'][idx_d] if 'days' in r else NA for r in rows
        ]
    act = pd.DataFrame(act_data)
    ros = pd.DataFrame({
        'HHID': ['1001'] * n,
        'PID': [str(k + 1) for k in range(n)],
        'h2q9': ages,
    })
    if g7b_rows is None:
        return act, ros, None
    g7b = pd.DataFrame(g7b_rows)
    return act, ros, g7b


# ---------------------------------------------------------------------------
# Offline synthetic tests: routing, multi-job, ISIC, 2005-06, wiring
# ---------------------------------------------------------------------------

def test_main_and_secondary_same_and_different_bucket_routing():
    rows = [
        # Person 1: main=farm (q22=6, 20h), sec=wage (q41=1, 12h) -> different buckets
        {'wage': 1, 'farm': 1, 'q22': 6, 'q41': 1,
         'main_days': [4, 4, 4, 4, 4, 0, 0], 'sec_hrs': 12.0,
         'ind1': '0111', 'ind2': '4711'},
        # Person 2: main=SB own-account (q22=3, 30h), sec=SB unpaid (q41=4, 15h) -> SAME bucket sums!
        {'sob1': 1, 'sob2': 1, 'q22': 3, 'q41': 4,
         'main_days': [5, 5, 5, 5, 5, 5, 0], 'sec_hrs': 15.0,
         'ind1': '4711', 'ind2': '5610'},
        # Person 3: main=apprentice (q22=5, 40h), no sec -> unbucketed (all 3 hrs NA)
        {'q22': 5, 'main_days': [8, 8, 8, 8, 8, 0, 0], 'ind1': '1410'},
        # Person 4: non-worker (all False, no job slots)
        {},
        # Person 5: temporarily absent (all flags False, q22=6, main_days all 0)
        {'q22': 6, 'main_days': [0, 0, 0, 0, 0, 0, 0], 'ind1': '0111'},
    ]
    act, ros = _synthetic_gsec8_wave('2015-16', rows, [30, 35, 19, 25, 40])

    out_na = audit.map_uganda_hours_and_industry('2015-16', act, ros, nonworker_hours='na')
    assert list(out_na.index.names) == ['t', 'i', 'pid']
    for col in ('farm_hrs', 'SB_hrs', 'wage_hrs'):
        assert str(out_na[col].dtype) == 'Float64'
    for col in ('industry', 'wage_industry'):
        assert str(out_na[col].dtype) == 'string'

    # Person 1: farm=20, SB=NA, wage=12; industry=Agriculture, wage_industry=Services (sec fallback!)
    assert out_na['farm_hrs'].iloc[0] == 20.0
    assert pd.isna(out_na['SB_hrs'].iloc[0])
    assert out_na['wage_hrs'].iloc[0] == 12.0
    assert out_na['industry'].iloc[0] == 'Agriculture'
    assert out_na['wage_industry'].iloc[0] == 'Services'

    # Person 2: same-bucket SB sum = 30 + 15 = 45
    assert pd.isna(out_na['farm_hrs'].iloc[1])
    assert out_na['SB_hrs'].iloc[1] == 45.0
    assert pd.isna(out_na['wage_hrs'].iloc[1])
    assert out_na['industry'].iloc[1] == 'Services'
    assert pd.isna(out_na['wage_industry'].iloc[1])

    # Person 3: apprentice unbucketed, main industry preserved
    assert pd.isna(out_na['farm_hrs'].iloc[2])
    assert pd.isna(out_na['SB_hrs'].iloc[2])
    assert pd.isna(out_na['wage_hrs'].iloc[2])
    assert out_na['industry'].iloc[2] == 'Manufacturing'
    assert pd.isna(out_na['wage_industry'].iloc[2])

    # Person 4: non-worker stays NA under nonworker_hours='na'
    assert out_na.loc[out_na.index[3], ['farm_hrs', 'SB_hrs', 'wage_hrs']].isna().all()

    # Person 5: recorded 0 hours stays 0.0
    assert out_na['farm_hrs'].iloc[4] == 0.0
    assert pd.isna(out_na['SB_hrs'].iloc[4])

    # Under gate_zero mode: Person 4's explicit False flags become 0.0, while Person 1's SB=False becomes 0.0
    out_gz = audit.map_uganda_hours_and_industry('2015-16', act, ros, nonworker_hours='gate_zero')
    assert out_gz['SB_hrs'].iloc[0] == 0.0
    assert list(out_gz.loc[out_gz.index[3], ['farm_hrs', 'SB_hrs', 'wage_hrs']]) == [0.0, 0.0, 0.0]


def test_three_activity_worker_and_2018_19_daily_other_jobs_sum():
    # 3-activity worker (wage=True, SOB=True, farm=True) in 2019-20 (daily s8q43a..g).
    # Main job = farm (14h), secondary = wage (21h) -> SB has NO job slot -> NA even under gate_zero!
    rows = [
        {
            'wage': 1, 'sob1': 1, 'sob2': 2, 'farm': 1,
            'q22': 6, 'q41': 1,
            'main_days': [2, 2, 2, 2, 2, 2, 2],
            'sec_days': [3, 3, 3, 3, 3, 3, 3],
            'ind1': 1, 'ind2': 85,
        },
        # Partial daily grid (2 days recorded, 5 NA): min_count=1 sums recorded days
        {
            'wage': 1, 'q22': 1,
            'main_days': [6, 4, NA, NA, NA, NA, NA],
            'ind1': 41,
        },
    ]
    act, ros = _synthetic_gsec8_wave('2019-20', rows, [35, 28])
    out = audit.map_uganda_hours_and_industry('2019-20', act, ros, nonworker_hours='gate_zero')

    assert out['farm_hrs'].iloc[0] == 14.0
    assert out['wage_hrs'].iloc[0] == 21.0
    # SOB_work is True, so gate_zero MUST NOT turn unmeasured 3rd-activity SB_hrs into 0!
    assert pd.isna(out['SB_hrs'].iloc[0])
    assert out['industry'].iloc[0] == 'Agriculture'
    assert out['wage_industry'].iloc[0] == 'Services'

    assert out['wage_hrs'].iloc[1] == 10.0
    assert out['industry'].iloc[1] == 'Construction'
    assert out['wage_industry'].iloc[1] == 'Construction'

    diag = audit.audit_wave('2019-20', act, ros)
    assert diag['three_activity_workers'] == 1
    assert diag['main_hours']['days_partial'] == 1
    assert diag['wage_industry_from_main'] == 1
    assert diag['wage_industry_from_sec_fallback'] == 1


def test_status_vs_ag_disambiguation_routing():
    # Paper-wave mis-coding: q22=3 (own-account), ag industry (11), farm_work=True, SOB_work=False
    rows = [
        {'farm': 1, 'sob1': 2, 'sob2': 2, 'wage': 2, 'q22': 3,
         'main_days': [3, 3, 3, 3, 3, 0, 0], 'ind1': 11},
        # Genuine non-farm own-account business with SOB_work=True stays SB under both rules
        {'farm': 1, 'sob1': 1, 'sob2': 2, 'wage': 2, 'q22': 3,
         'main_days': [5, 5, 5, 5, 5, 0, 0], 'ind1': 11},
    ]
    act, ros = _synthetic_gsec8_wave('2009-10', rows, [40, 42])

    pure = audit.map_uganda_hours_and_industry('2009-10', act, ros, routing='status')
    disambig = audit.map_uganda_hours_and_industry('2009-10', act, ros, routing='status_ag_disambig')

    assert pure['SB_hrs'].iloc[0] == 15.0 and pd.isna(pure['farm_hrs'].iloc[0])
    assert disambig['farm_hrs'].iloc[0] == 15.0 and pd.isna(disambig['SB_hrs'].iloc[0])
    # Person 2 has SOB_work=True -> stays SB under both
    assert pure['SB_hrs'].iloc[1] == 25.0 and disambig['SB_hrs'].iloc[1] == 25.0


def test_isic_harmonization_all_four_regimes_utilities_and_sentinels():
    # rev31_3digit (2005-06, 2009-10, 2010-12 h8q20a)
    s31 = pd.Series([11, 20, 50, 141, 154, 401, 452, 525, 990, 999, 1, NA])
    m31 = audit.harmonize_uganda_isic(s31, regime='rev31_3digit', utilities='Manufacturing', unknown='na')
    assert [None if pd.isna(x) else x for x in m31] == [
        'Agriculture', 'Agriculture', 'Fishing', 'Mining', 'Manufacturing',
        'Manufacturing', 'Construction', 'Services', 'Services', None, None, None,
    ]
    m31_other = audit.harmonize_uganda_isic(s31, regime='rev31_3digit', utilities='Utilities', unknown='Other')
    assert m31_other.iloc[5] == 'Utilities'
    assert m31_other.iloc[9] == 'Other' and m31_other.iloc[10] == 'Other'
    assert pd.isna(m31_other.iloc[11])

    # rev31_section (2010-11, 2011-12 h8q20b)
    s_sec = pd.Series([1, 2, 3, 4, 5, 6, 7, 17, 99, NA])
    m_sec = audit.harmonize_uganda_isic(s_sec, regime='rev31_section', utilities='Services', unknown='na')
    assert [None if pd.isna(x) else x for x in m_sec] == [
        'Agriculture', 'Fishing', 'Mining', 'Manufacturing', 'Services',
        'Construction', 'Services', 'Services', None, None,
    ]

    # rev4_4digit (2013-14, 2015-16 string h8q20B including Y9998 / Z9999 / '')
    s44 = pd.Series(['0111', '0311', '0810', '1071', '3510', '3811', '4100', '8510', 'Y9998', 'Z9999', ''])
    m44_na = audit.harmonize_uganda_isic(s44, regime='rev4_4digit', utilities='Manufacturing', unknown='na')
    assert [None if pd.isna(x) else x for x in m44_na] == [
        'Agriculture', 'Fishing', 'Mining', 'Manufacturing', 'Manufacturing',
        'Manufacturing', 'Construction', 'Services', None, None, None,
    ]
    m44_oth = audit.harmonize_uganda_isic(s44, regime='rev4_4digit', utilities='Manufacturing', unknown='Other')
    assert m44_oth.iloc[8] == 'Other' and m44_oth.iloc[9] == 'Other' and pd.isna(m44_oth.iloc[10])

    # rev4_2digit (2018-19, 2019-20 h8q20b_twoDigit)
    s42 = pd.Series([1, 2, 3, 8, 10, 38, 42, 47, 99, NA])
    m42 = audit.harmonize_uganda_isic(s42, regime='rev4_2digit', utilities='Manufacturing', unknown='na')
    assert [None if pd.isna(x) else x for x in m42] == [
        'Agriculture', 'Agriculture', 'Fishing', 'Mining', 'Manufacturing',
        'Manufacturing', 'Construction', 'Services', 'Services', None,
    ]


def test_2010_11_section_with_3digit_fallback():
    rows = [
        # h8q20b blank, h8q20a = 50 (Fishing) -> fallback fills Fishing
        {'farm': 1, 'q22': 6, 'main_days': [2]*7, 'ind1': NA, 'ind1_alt': 50},
        # h8q20b = 7 (Services) present -> takes h8q20b
        {'wage': 1, 'q22': 1, 'main_days': [8]*5 + [0, 0], 'ind1': 7, 'ind1_alt': 525},
    ]
    act, ros = _synthetic_gsec8_wave('2010-11', rows, [30, 35])
    out = audit.map_uganda_hours_and_industry('2010-11', act, ros)
    assert list(out['industry']) == ['Fishing', 'Services']
    assert pd.isna(out['wage_industry'].iloc[0]) and out['wage_industry'].iloc[1] == 'Services'


def test_2005_06_option1_vs_option2_and_gsec7b_dedup():
    rows = [
        # 1: farm-only (21h)
        {'farm': 1, 'days': [3, 3, 3, 3, 3, 3, 3]},
        # 2: SB-only (35h)
        {'sob': 1, 'days': [5, 5, 5, 5, 5, 5, 5]},
        # 3: wage-only (40h)
        {'wage': 1, 'days': [8, 8, 8, 8, 8, 0, 0]},
        # 4: multi-activity farm+wage (50h) -> NA under BOTH Option 1 and Option 2
        {'farm': 1, 'wage': 1, 'days': [10, 10, 10, 10, 10, 0, 0]},
        # 5: 0 flags
        {},
    ]
    # Include a blank duplicate for person 1 in GSEC7B (mirroring held 2005-06 release)
    g7b_rows = [
        {'HHID': '1001', 'PID': '1', 'h7bq2': NA, 'h7bq4b': NA},
        {'HHID': '1001', 'PID': '1', 'h7bq2': 3.0, 'h7bq4b': 11.0},
        {'HHID': '1001', 'PID': '2', 'h7bq2': 2.0, 'h7bq4b': 525.0},
        {'HHID': '1001', 'PID': '3', 'h7bq2': 4.0, 'h7bq4b': 801.0},
        {'HHID': '1001', 'PID': '4', 'h7bq2': 7.0, 'h7bq4b': 452.0},
    ]
    act, ros, g7b = _synthetic_2005(rows, [30, 32, 34, 36, 20], g7b_rows)

    # Option 1 (recommended conservative): all hours NA, industry/wage_industry served
    opt1 = audit.map_uganda_hours_and_industry('2005-06', act, ros, gsec7b=g7b, mode_2005='na')
    assert opt1[['farm_hrs', 'SB_hrs', 'wage_hrs']].isna().all().all()
    assert [None if pd.isna(x) else x for x in opt1['industry']] == [
        'Agriculture', 'Services', 'Services', 'Construction', None,
    ]
    assert [None if pd.isna(x) else x for x in opt1['wage_industry']] == [
        None, None, 'Services', 'Construction', None,
    ]

    # Option 2 (single-activity attribution): persons 1-3 attributed, person 4 (multi) NA
    opt2 = audit.map_uganda_hours_and_industry(
        '2005-06', act, ros, gsec7b=g7b, mode_2005='single_activity'
    )
    assert opt2['farm_hrs'].iloc[0] == 21.0 and pd.isna(opt2['wage_hrs'].iloc[0])
    assert opt2['SB_hrs'].iloc[1] == 35.0
    assert opt2['wage_hrs'].iloc[2] == 40.0
    assert opt2.loc[opt2.index[3], ['farm_hrs', 'SB_hrs', 'wage_hrs']].isna().all()

    # Conflicting non-blank duplicate in GSEC7B MUST raise
    bad_g7b = pd.DataFrame([
        {'HHID': '1001', 'PID': '1', 'h7bq2': 3.0, 'h7bq4b': 11.0},
        {'HHID': '1001', 'PID': '1', 'h7bq2': 4.0, 'h7bq4b': 801.0},
    ])
    with pytest.raises(ValueError, match='conflicting duplicate'):
        audit.map_uganda_hours_and_industry('2005-06', act, ros, gsec7b=bad_g7b)


def test_audit_module_not_imported_by_uganda_builders():
    """Prototype stays unimported by production Uganda builders (0 hashes moved)."""
    paths = [UGANDA / '_' / 'uganda.py'] + [
        UGANDA / w / '_' / 'people_last7days.py' for w in audit.WAVES
    ]
    for path in paths:
        tree = ast.parse(path.read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert '_uganda_gsec8_hours_industry_audit' not in alias.name, path
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ''
                assert '_uganda_gsec8_hours_industry_audit' not in mod, path


# ---------------------------------------------------------------------------
# Held-data L1 tests (credential/L1 gated via @pytest.mark.requires_s3)
# ---------------------------------------------------------------------------

# Pinned 8-wave empirical metrics:
# (rows, 3-activity workers, industry_nn, wage_industry_nn)
PINNED_HELD = {
    '2005-06': (13423, 63, 7885, 1236),
    '2009-10': (13805, 78, 8796, 1562),
    '2010-11': (12598, 70, 7154, 1276),
    '2011-12': (13595, 40, 8510, 1286),
    '2013-14': (14751, 34, 7825, 1480),
    '2015-16': (11504, 24, 7666, 1398),
    '2018-19': (8723, 33, 6702, 1540),
    '2019-20': (11193, 29, 7689, 1637),
}

# Pinned Uganda people_last7days baseline cache hashes (pre-Tier-C ruling; MUST NOT MOVE)
PINNED_PEOPLE_LAST7DAYS_COUNTRY_HASH = (
    'ba6e894658e36b7cc1c965afb0ffd51e3b7b5431bc313e7aa99a2eeeed5a353a'
)
PINNED_PEOPLE_LAST7DAYS_WAVE_HASHES = {
    '2005-06': 'cf2b2d24487a5bf288388ac7f3918ddb762bfc6d4b86afa7c5981f4cb1943c56',
    '2009-10': '5a3bfd70568ef923801b9522d5d69c40fe15d08ac882e56d7021e0f928025238',
    '2010-11': '0196ccadf5c04a753561ebbf4438eff539b44eb4209c99e434040147c4cadd2c',
    '2011-12': '06c67766c93dacdb25add8f5890be4ab7dc3683a4ead22b16d201b5847478e34',
    '2013-14': 'd73ad2b34b40cb820ac773585579becf3a7b156455793dd037d1444d98f3aab9',
    '2015-16': '86481e0b8339de1278cc751f31437d935aba3e65798ee085a49208a38d57802b',
    '2018-19': 'dac9f2e92e8234c13c77bc63415eee76079d4370cd7ac6be036915f1d75360c6',
    '2019-20': '0464fa5cd8436e55d1ab5b894c7a34699abfe353b65e4fb310dfa7d64548b097',
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('wave', audit.WAVES)
def test_held_wave_empirical_pins(wave):
    act, ros, g7b = audit.load_held_wave_inputs(wave)
    diag = audit.audit_wave(wave, act, ros, gsec7b=g7b, routing='status')
    rows, n3, ind_nn, wage_ind_nn = PINNED_HELD[wave]
    assert diag['rows'] == rows
    assert diag['three_activity_workers'] == n3
    assert diag['industry_nn'] == ind_nn
    assert diag['wage_industry_nn'] == wage_ind_nn
    # No daily cell equals 99 or 999 in any wave; no single main-job total exceeds 168
    assert diag['main_hours']['any_day_99'] == 0
    assert diag['main_hours']['any_day_999'] == 0
    assert diag['main_hours']['gt_168'] == 0
    if wave == '2009-10':
        assert diag['main_hours']['any_day_gt24'] == 21
    else:
        assert diag['main_hours']['any_day_gt24'] == 0


@pytest.mark.requires_s3
def test_held_2005_06_single_vs_multi_activity_breakdown():
    act, ros, g7b = audit.load_held_wave_inputs('2005-06')
    diag = audit.audit_wave('2005-06', act, ros, gsec7b=g7b)
    assert diag['single_activity_total'] == 6052
    assert diag['multi_activity_total'] == 1116
    b = diag['single_vs_multi_2005']
    assert b['1_only_farm']['n'] == 4275 and b['1_only_farm']['median_pos'] == 16.0
    assert b['1_only_SB']['n'] == 883 and b['1_only_SB']['median_pos'] == 41.0
    assert b['1_only_wage']['n'] == 894 and b['1_only_wage']['median_pos'] == 44.0
    assert b['2_farm_SB']['n'] == 500
    assert b['2_farm_wage']['n'] == 459
    assert b['2_SB_wage']['n'] == 94
    assert b['3_all']['n'] == 63


@pytest.mark.requires_s3
def test_held_uganda_people_last7days_cache_hashes_unchanged():
    from lsms_library import Country

    uga = Country('Uganda', preload_panel_ids=False)
    assert uga._table_cache_hash('people_last7days', uga.waves) == PINNED_PEOPLE_LAST7DAYS_COUNTRY_HASH
    for w, expected in PINNED_PEOPLE_LAST7DAYS_WAVE_HASHES.items():
        assert uga[w]._input_hash('people_last7days') == expected, w
