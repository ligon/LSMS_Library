"""GH #2183 (P6, "switch now", 2026-12-21) -- Uganda people_last7days.

``people_last7days`` is now person-level seven-day work, one row per person
the activity module holds, at ``(t, i, pid)``: ``wage_work`` (Q4),
``SOB_work`` (Q6 own business OR Q8 unpaid help in a household business),
``farm_work`` (Q12) from GSEC8 (2009-10 on), and GSEC7 cols 2-4 in 2005-06.
A skipped question is NA, never False.  ``working_age`` is the roster age at
or above the module's floor, NA where the age is unknown.

The household counts of people present in the last 7 days that the name used
to serve are ``members_present_last7days``, with the same values.

Tiers: synthetic (always run), wiring (always run), held GSEC8 / GSEC7 /
GSEC2 (credential gated).
"""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2183', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw GSEC2 / GSEC7 / GSEC8')

UGANDA = countries_root() / 'Uganda'
WAVES = ['2005-06', '2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20']
FLAGS = ['wage_work', 'SOB_work', 'farm_work', 'working_age']
NA = np.nan


def _frames(wave, rows, ages, years=None):
    """A synthetic activity file and roster in ``wave``'s variable names."""
    src = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    qs = [src['wage'][0], *src['sob'], src['farm'][0]]
    act = pd.DataFrame(rows, columns=qs)
    act[src['hhid']] = 1001.0
    act[src['pid']] = [f'{k + 1}' for k in range(len(act))]
    roster = pd.DataFrame({src['r_hhid']: 1001.0, src['r_pid']: [f'{k + 1}' for k in range(len(ages))],
                           src['age']: ages})
    if years is not None:
        roster[src['age_99_year']] = years
    return act, roster


def _build(wave, rows, ages, years=None):
    return ug.people_last7days_for_wave(wave, *_frames(wave, rows, ages, years))


def _vals(series):
    return [None if pd.isna(v) else bool(v) for v in series]


def test_a_skip_is_na_and_never_no():
    # wage, run a business, help in one, farm
    out = _build('2019-20', [[1, 2, 2, 1], [2, 2, 2, 2], [NA, NA, NA, NA]], [30, 30, 30])
    assert list(out.index.names) == ['t', 'i', 'pid']
    assert list(out.columns) == FLAGS
    assert all(str(out[c].dtype) == 'boolean' for c in FLAGS)
    assert _vals(out['wage_work']) == [True, False, None]
    assert _vals(out['farm_work']) == [True, False, None]
    assert _vals(out['SOB_work']) == [False, False, None]


def test_the_flags_stay_boolean_through_a_parquet(tmp_path):
    out = _build('2019-20', [[1, 2, 2, 1], [NA, NA, NA, NA]], [30, NA])
    out.to_parquet(tmp_path / 'p7.parquet')
    back = pd.read_parquet(tmp_path / 'p7.parquet')
    assert {c: str(back[c].dtype) for c in FLAGS} == {c: 'boolean' for c in FLAGS}
    pd.testing.assert_frame_equal(back, out)


def test_own_business_is_q6_or_q8_kleene():
    rows = [[2, 1, 2, 2], [2, 2, 1, 2], [2, 2, 2, 2], [2, 1, NA, 2], [2, 2, NA, 2], [2, NA, NA, 2]]
    out = _build('2015-16', rows, [30] * len(rows))
    assert _vals(out['SOB_work']) == [True, True, False, True, None, None]


def test_2005_06_reads_section_7_columns():
    src = ug.PEOPLE_LAST7DAYS_SOURCES['2005-06']
    assert (src['wage'], src['farm'], src['sob']) == (['hh7q2'], ['hh7q3'], ['hh7q4'])
    out = _build('2005-06', [[1, 2, 1]], [40])
    assert _vals(out.iloc[0]) == [True, False, True, True]


#: The Section 8 question each flag reads, by question NUMBER, 2009-10 on:
#: Q4 worked for pay, Q6 ran a business, Q8 helped without pay in a household
#: business, Q12 worked on the household's farm (CONTENTS.org, the
#: people_last7days table).  The variable names differ by wave only in prefix
#: and zero padding.  A static pin for every wave: the review of PR #2243 (F4,
#: mutant D) swapped 2018-19's Q8 and Q12 and no credential-free test failed.
QUESTION_NUMBERS = {'wage': [4], 'sob': [6, 8], 'farm': [12]}


@pytest.mark.parametrize('wave', WAVES[1:])
def test_each_flag_reads_its_question_number(wave):
    src = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    prefix = 'h8q' if wave < '2018-19' else 's8q'
    for flag, numbers in QUESTION_NUMBERS.items():
        cols = src[flag]
        assert all(c.startswith(prefix) for c in cols), (wave, flag, cols)
        assert [int(c[len(prefix):]) for c in cols] == numbers, (wave, flag, cols)


def test_an_unexpected_code_is_refused():
    with pytest.raises(ValueError, match='codes outside 1 Yes / 2 No'):
        _build('2019-20', [[3, 2, 2, 1]], [30])


def test_working_age_is_the_module_floor_and_unknown_is_na():
    rows = [[2, 2, 2, 2]] * 4
    early = _build('2010-11', rows, [4, 5, NA, 60])       # floor 5
    late = _build('2013-14', rows, [9, 10, NA, 60])       # floor 10
    assert _vals(early['working_age']) == [False, True, None, True]
    assert _vals(late['working_age']) == [False, True, None, True]
    assert {w: ug.PEOPLE_LAST7DAYS_SOURCES[w]['floor'] for w in WAVES} == {
        '2005-06': 5, '2009-10': 5, '2010-11': 5, '2011-12': 5,
        '2013-14': 10, '2015-16': 10, '2018-19': 10, '2019-20': 10}


def test_2011_12_age_99_without_a_birth_year_is_unknown():
    rows = [[2, 2, 2, 2]] * 4
    out = _build('2011-12', rows, [99, 99, 99, 40], years=[NA, 9999, 1912, NA])
    assert _vals(out['working_age']) == [None, None, True, True]
    # only 2011-12 carries the rule (GH #2068, U14)
    assert [w for w in WAVES if ug.PEOPLE_LAST7DAYS_SOURCES[w].get('age_99_year')] == ['2011-12']


def test_an_ambiguous_or_missing_roster_key_gives_no_age():
    act, roster = _frames('2019-20', [[2, 2, 2, 2], [2, 2, 2, 2]], [30, 30])
    roster = pd.concat([roster, roster.iloc[[0]].assign(h2q8=8)])   # person 1 twice
    roster = roster[roster['pid'] != '2']                            # person 2 absent
    out = ug.people_last7days_for_wave('2019-20', act, roster)
    assert out['working_age'].isna().all()


def test_ids_are_formatted_and_keys_unique():
    out = _build('2009-10', [[2, 2, 2, 2]], [30])
    assert out.index[0] == ('2009-10', '1001', '1')
    act, roster = _frames('2009-10', [[2, 2, 2, 2], [1, 2, 2, 2]], [30, 30])
    act['PID'] = '1'
    with pytest.raises(ValueError, match='repeated'):
        ug.people_last7days_for_wave('2009-10', act, roster)
    act, roster = _frames('2009-10', [[2, 2, 2, 2]], [30])
    act['HHID'] = NA
    with pytest.raises(ValueError, match='blank household or person id'):
        ug.people_last7days_for_wave('2009-10', act, roster)


# ---------------------------------------------------------------------------
# wiring
# ---------------------------------------------------------------------------

def _scheme():
    text = (UGANDA / '_' / 'data_scheme.yml').read_text()
    return yaml.safe_load(text.replace('!make', ''))['Data Scheme']


def test_the_schemes():
    scheme = _scheme()
    p7 = scheme['people_last7days']
    assert p7['index'] == '(t, i, pid)' and p7['materialize'] == 'make'
    assert {k: v for k, v in p7.items() if k not in ('index', 'materialize')} == {
        c: 'bool' for c in FLAGS}
    assert scheme['members_present_last7days'] == {
        'index': '(i, t)', 'Men': 'int', 'Women': 'int', 'Boys': 'int', 'Girls': 'int'}


def test_every_wave_builds_it_from_its_own_activity_file():
    for wave in WAVES:
        path = UGANDA / wave / '_' / 'people_last7days.py'
        tree = ast.parse(path.read_text())
        calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)
                 and getattr(n.func, 'id', None) == 'people_last7days_for_wave']
        assert len(calls) == 1 and calls[0].args[0].value == wave, wave
        reads = [n.args[0].value for n in ast.walk(tree) if isinstance(n, ast.Call)
                 and getattr(n.func, 'id', None) == 'get_dataframe']
        assert len(reads) == 2, wave
        assert any('gsec8' in r.lower() or 'gsec7.' in r.lower() for r in reads), (wave, reads)
        assert any('gsec2.' in r.lower() for r in reads), (wave, reads)


def test_the_counts_moved_and_no_hook_keeps_the_old_name():
    tree = ast.parse((UGANDA / '_' / 'uganda.py').read_text())
    names = {n.name for n in tree.body if isinstance(n, ast.FunctionDef)}
    # A module function named after a table is applied as that table's hook.
    assert 'people_last7days' not in names
    assert {'members_present_last7days', 'people_last7days_for_wave'} <= names
    declared = {w: yaml.safe_load((UGANDA / w / '_' / 'data_info.yml').read_text())
                for w in WAVES}
    assert not [w for w, d in declared.items() if 'people_last7days' in d]
    assert sorted(w for w, d in declared.items() if 'members_present_last7days' in d) == [
        '2005-06', '2009-10', '2013-14', '2018-19', '2019-20']


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

FILES = {'2005-06': ('GSEC7.dta', 'GSEC2.dta'), '2013-14': ('GSEC8_1.dta', 'GSEC2.dta'),
         '2015-16': ('gsec8.dta', 'gsec2.dta'), '2019-20': ('HH/gsec8.dta', 'HH/gsec2.dta')}

# rows; wage, SOB, farm, working_age as (True, False, NA)
HELD = {
    '2005-06': (13423, (1510, 11913, 0), (1540, 11883, 0), (5297, 8126, 0), (13421, 2, 0)),
    '2009-10': (13805, (1613, 12123, 69), (1726, 12001, 78), (5740, 7995, 70), (13803, 0, 2)),
    '2010-11': (12598, (1370, 11176, 52), (1497, 11049, 52), (5503, 7041, 54), (12534, 23, 41)),
    '2011-12': (13595, (1333, 12259, 3), (1416, 12175, 4), (5890, 7701, 4), (13525, 6, 64)),
    '2013-14': (14751, (1552, 10238, 2961), (1564, 10225, 2962), (5548, 6241, 2962), (11875, 2872, 4)),
    '2015-16': (11504, (1487, 9989, 28), (1521, 9955, 28), (5251, 6225, 28), (11504, 0, 0)),
    '2018-19': (8723, (1586, 7137, 0), (1501, 7222, 0), (4408, 4315, 0), (8723, 0, 0)),
    '2019-20': (11193, (1635, 9558, 0), (1362, 9831, 0), (5025, 6168, 0), (11193, 0, 0)),
}


def _tally(s):
    return (int(s.eq(True).sum()), int(s.eq(False).sum()), int(s.isna().sum()))


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', WAVES)
def test_held_wave(wave):
    from lsms_library.local_tools import get_dataframe
    act_f, ros_f = FILES.get(wave, ('GSEC8.dta', 'GSEC2.dta'))
    act = get_dataframe(str(UGANDA / wave / 'Data' / act_f), convert_categoricals=False)
    ros = get_dataframe(str(UGANDA / wave / 'Data' / ros_f), convert_categoricals=False)
    out = ug.people_last7days_for_wave(wave, act, ros)
    rows, wage, sob, farm, working = HELD[wave]
    assert len(out) == rows and out.index.is_unique
    assert _tally(out['wage_work']) == wage
    assert _tally(out['farm_work']) == farm
    src = ug.PEOPLE_LAST7DAYS_SOURCES[wave]
    q = act[src['sob']].apply(pd.to_numeric)
    any_yes = q.eq(1).any(axis=1)
    all_no = q.eq(2).all(axis=1)
    assert _tally(out['SOB_work']) == (int(any_yes.sum()), int(all_no.sum()),
                                       int((~any_yes & ~all_no).sum()))
    assert _tally(out['SOB_work']) == sob
    assert _tally(out['working_age']) == working
