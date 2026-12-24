"""Malawi 2013-14 and 2016-17 anthropometry: which visit the age comes from (GH #2023, #2355).

``Age_months`` is years x 12 + months.  People measured at Visit 2 get the
Visit 2 age, others the Visit 1 age; a blank one gives way to the other visit.  Malawi/_/CONTENTS.org, 2026-12-23.
"""
import ast
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root

MALAWI = Path(__file__).resolve().parents[1] / 'lsms_library/countries/Malawi'
sys.path.insert(0, str(MALAWI / '_'))
import malawi as mw  # noqa: E402

NONE = float('nan')
LATER = {'2013-14': 'Panel B - 2 Visits', '2016-17': 'Panel B 2 Visits'}
VISIT2 = ('hh_b06_3a', 'hh_b06_3b')
BOTH = {'age_visit2': VISIT2, 'measured_visit2': LATER['2016-17']}
# roster file, Module V file, household, person in Module V, person in the served table
PANEL = {'2013-14': ('HH_MOD_B_13.dta', 'HH_MOD_V_13.dta', 'y2_hhid', 'PID', 'hh_b01'),
         '2016-17': ('Panel/hh_mod_b_16.dta', 'Panel/hh_mod_v_16.dta', 'y3_hhid', 'id_code',
                     'id_code')}


def _ages(roster, **kwargs):
    health = roster[['h', 'p']].assign(hh_v08=10.0, hh_v09=80.0)
    block = mw._anthropometry_block(
        health, roster, t='2016-17', hh_id_health='h', pid_health='p',
        hh_id_roster='h', pid_roster='p', **kwargs)
    return block['Age_months'].to_numpy(float)


@pytest.fixture
def roster():
    return pd.DataFrame({
        'h': 'a', 'p': range(1, 8), 'hh_b03': 'MALE',
        # Both visits; Visit 1 months only; Visit 2 only: with months, without, a baby,
        # months only; neither visit.
        'hh_b05a': [2, NONE, NONE, NONE, NONE, NONE, NONE],
        'hh_b05b': [7, 5, NONE, NONE, NONE, NONE, NONE],
        'hh_b06_3a': [3, 1, 4, 7, 0, NONE, NONE],
        'hh_b06_3b': [1, 2, 3, NONE, 8, 9, NONE],
        'interview_status': ['Panel A - 2 Visits'] * 6 + [LATER['2016-17']],
        'hh_b06a': 5, 'hh_b06b': 2010})


def test_without_a_visit_1_age_visit_2_is_read(roster):
    np.testing.assert_array_equal(_ages(roster, **BOTH), [31, 5, 51, 84, 8, 9, NONE])
    np.testing.assert_array_equal(_ages(roster), [31, 5] + [NONE] * 5)


def test_people_measured_at_visit_2_get_the_visit_2_age(roster):
    everyone = roster.assign(interview_status=LATER['2016-17'])
    np.testing.assert_array_equal(_ages(everyone, **BOTH), [37, 14, 51, 84, 8, 9, NONE])
    # Visit 2 blank: the Visit 1 age stays.
    gap = everyone.assign(hh_b06_3a=[NONE, NONE, 4, 7, 0, NONE, NONE],
                          hh_b06_3b=[NONE, NONE, 3, NONE, 8, 9, NONE])
    np.testing.assert_array_equal(_ages(gap, **BOTH), [31, 5, 51, 84, 8, 9, NONE])


def test_an_unknown_visit_label_stops_the_build(roster):
    with pytest.raises(ValueError, match='no interview_status'):
        _ages(roster.assign(interview_status='Panel A - 2 Visits'), **BOTH)


@pytest.mark.parametrize('column', VISIT2)
def test_an_absent_or_empty_visit_2_column_stops_the_build(roster, column):
    with pytest.raises(KeyError, match=column):
        _ages(roster.drop(columns=column), **BOTH)
    with pytest.raises(ValueError, match=f'no values read.*{column}'):
        _ages(roster.assign(**{column: NONE}), **BOTH)


def test_only_the_halves_that_ask_twice_name_the_visit_2_columns():
    found = {}
    for wave in ('2010-11', '2013-14', '2016-17', '2019-20'):
        tree = ast.parse((MALAWI / wave / '_/anthropometry.py').read_text(encoding='utf-8'))
        found[wave] = [
            {k.arg: ast.literal_eval(k.value) for k in call.keywords
             if k.arg in ('age_visit2', 'measured_visit2')}
            for call in ast.walk(tree) if isinstance(call, ast.Call)
            and getattr(call.func, 'id', None) == '_anthropometry_block']
    twice = {w: {'age_visit2': VISIT2, 'measured_visit2': label} for w, label in LATER.items()}
    assert found == {'2010-11': [{}], '2013-14': [twice['2013-14']],
                     '2016-17': [{}, twice['2016-17']], '2019-20': [{}, {}]}


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
@pytest.mark.parametrize('wave, blank_ages, babies, later, moved',
                         [('2013-14', 10, 3, 1135, 1107), ('2016-17', 157, 21, 709, 322)])
def test_every_measured_person_has_an_age(wave, blank_ages, babies, later, moved):
    """The released files.  Counts and plain true/false values only."""
    file, health, household, person, line = PANEL[wave]
    data = countries_root() / 'Malawi' / wave / 'Data'
    raw, measured = (local_tools.get_dataframe(str(data / f), convert_categoricals=False)
                     for f in (file, health))
    measured = measured[measured['hh_v08'].notna() | measured['hh_v09'].notna()]
    country = Country('Malawi')
    served = country.anthropometry(waves=[wave]).reset_index()
    ids = country.updated_ids.get(wave, {})
    raw['i'] = raw[household].map(local_tools.format_id).map(lambda i: ids.get(i, i))
    raw['pid'] = raw[line].map(local_tools.format_id)
    twice = [bool(f.duplicated(k).any()) for f, k in (
        (raw, [household, person]), (measured, [household, person]),
        (raw, ['i', 'pid']), (served, ['i', 'pid']))]
    assert not any(twice), 'a person appears twice'
    raw = raw.merge(measured[[household, person]], on=[household, person])
    both = raw.merge(served, on=['i', 'pid'], how='left', indicator=True)
    known = bool((both['_merge'] == 'both').all())
    assert known, 'a measured panel person is missing from the served table'
    blank = both['hh_b05a'].isna()
    counts = int(blank.sum()), int(served['Age_months'].isna().sum())
    assert counts == (blank_ages, 0)
    age = both['Age_months'].astype(float)
    stated = [both[y] * 12 + both[m].fillna(0) for y, m in (('hh_b05a', 'hh_b05b'), VISIT2)]
    second = both['interview_status'].eq(2) & ~blank      # Panel B, two visits
    unanswered = int(both.loc[second, 'hh_b06_3a'].isna().sum())
    differ = int((stated[0] != stated[1])[second].sum())
    assert (int(second.sum()), unanswered, differ) == (later, 0, moved)
    kept = int((age != stated[0])[~blank & ~second].sum())
    assert kept == 0, 'an age is not the Visit 1 answer'
    wrong = int((age != stated[1])[blank | second].sum())
    assert wrong == 0, 'an age is not the Visit 2 answer'
    under_one = age[blank] < 12
    assert (int(under_one.sum()), int((age[blank] == 0).sum())) == (babies, 0)
    # Measured at Visit 2 (Panel B) or in one combined visit: never Panel A with two visits.
    visits = set(both.loc[blank, 'interview_status'].astype(int))
    assert visits <= {2, 3, 4}
