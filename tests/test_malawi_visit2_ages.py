"""Malawi 2013-14 and 2016-17: people with only a Visit 2 age have an age (GH #2023).

``hh_b05a`` is the age stated at Visit 1.  Where it is blank, the roster serves the age
stated at Visit 2, ``hh_b06_3a``.  A Visit 1 age never changes, and no age is worked out
from the birth date.  Malawi/_/CONTENTS.org, 2026-12-23.
"""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root, data_root

NONE = float('nan')
PANEL = {'2013-14': ('HH_MOD_B_13.dta', 'y2_hhid', 'hh_b01'),
         '2016-17': ('Panel/hh_mod_b_16.dta', 'y3_hhid', 'id_code')}


@pytest.fixture(params=sorted(PANEL))
def fake_roster(request, tmp_path, monkeypatch):
    """The real YAML and wave loader on made-up files."""
    wave = request.param
    file, household, person = PANEL[wave]
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()
    panel = pd.DataFrame({
        household: ['0001-001'] * 4 + ['0002-001'],
        person: [1, 2, 3, 4, 1],
        'hh_b03': 'FEMALE', 'hh_b04': 'HEAD', 'hh_b07': [0.0, 1, 2, 12, 0],
        # Both visits, the same or not; Visit 2 only (30, and 0); neither visit.
        'hh_b05a': [40.0, 30.0, NONE, NONE, NONE],
        'hh_b06_3a': [41.0, NONE, 30.0, 0.0, NONE],
        # The other age-like variables would each give another answer.
        'hh_b05b': [1.0, 2, 3, 4, 5], 'hh_b06_3b': [6.0, 7, 8, 9, 10],
        'hh_b06a': 'MAY', 'hh_b06b': [1950.0] * 5})
    cross = pd.DataFrame({
        'case_id': ['101', '101'], 'pid': [1, 2], 'hh_b03': 'MALE', 'hh_b04': 'HEAD',
        'hh_b05a': [43.0, NONE], 'hh_b07': [0.0, NONE],
        'hh_b06a': 'MAY', 'hh_b06b': [1950.0, 2005.0]})
    sources = {Path(file).name: panel, 'hh_mod_b.dta': cross}
    monkeypatch.setattr(local_tools, 'get_dataframe',
                        lambda fn, **_: sources[Path(fn).name].copy())
    yield Country('Malawi', preload_panel_ids=False)[wave], panel
    data_root.cache_clear()


def test_only_a_blank_visit_1_age_takes_the_visit_2_answer(fake_roster):
    wave, _ = fake_roster
    roster = wave.grab_data('household_roster')
    assert list(roster.columns) == ['Sex', 'Age', 'Relationship', 'MonthsAway']
    # The last person has a birth date and no stated age: still missing.
    people, ages = ['0001-001'] * 4 + ['0002-001'], [40, 30, 30, 0, NONE]
    if wave.year == '2016-17':
        people, ages = ['cs-17-101'] * 2 + people, [43, NONE] + ages
    assert list(roster.index.get_level_values('i')) == people
    np.testing.assert_array_equal(roster['Age'].to_numpy(float), ages)


def test_a_visit_2_column_without_values_stops_the_build(fake_roster):
    wave, panel = fake_roster
    panel['hh_b06_3a'] = NONE
    with pytest.raises(ValueError, match='no Visit 2 age was read'):
        wave.grab_data('household_roster')


@pytest.mark.filterwarnings('ignore')
def test_a_missing_visit_2_variable_stops_the_build(fake_roster):
    wave, panel = fake_roster
    panel.drop(columns='hh_b06_3a', inplace=True)
    with pytest.raises((KeyError, ValueError), match='hh_b06_3a'):
        wave.grab_data('household_roster')


# --- the released files.  Tests compare counts and plain true/false values. ---

class Served:
    """The frames of one wave.  Its printed form holds no rows."""

    def __init__(self, **frames):
        self.__dict__.update(frames)


def _unique_people(frame):
    return not bool(frame.duplicated(['i', 'pid']).any())


@pytest.fixture(scope='module', params=sorted(PANEL))
def served(request):
    wave = request.param
    file, household, person = PANEL[wave]
    country = Country('Malawi')
    roster = country.household_roster(waves=[wave]).reset_index()
    households = country.household_characteristics(waves=[wave]).reset_index()
    raw = local_tools.get_dataframe(str(countries_root() / 'Malawi' / wave / 'Data' / file),
                                    convert_categoricals=False)
    # The roster serves a panel household under its earlier-round id.
    ids = country.updated_ids.get(wave, {})
    raw['i'] = raw[household].map(local_tools.format_id).map(lambda i: ids.get(i, i))
    raw['pid'] = raw[person].map(local_tools.format_id)
    unique = _unique_people(raw), _unique_people(roster)
    assert unique == (True, True), 'a person appears twice (raw file, served roster)'
    both = raw.merge(roster, on=['i', 'pid'], how='left', indicator=True)
    known = bool((both['_merge'] == 'both').all())
    assert known, 'a panel person is missing from the served roster'
    return Served(wave=wave, both=both, roster=roster, households=households)


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_every_panel_person_has_the_age_stated_first(served):
    wave, both, roster = served.wave, served.both, served.roster
    blank = both['hh_b05a'].isna().to_numpy()
    age = both['Age'].astype(float).to_numpy()
    kept = bool((age[~blank] == both['hh_b05a'].to_numpy(float)[~blank]).all())
    assert kept, 'a Visit 1 age changed'
    stated = bool((age[blank] == both['hh_b06_3a'].to_numpy(float)[blank]).all())
    assert stated, 'a blank Visit 1 age is not served as the Visit 2 answer'
    counts = (len(roster), int(blank.sum()), int((age[blank] == 0).sum()),
              int(roster['Age'].isna().sum()))
    assert counts == {'2013-14': (20220, 121, 48, 0),
                      # The one left is in the cross-section, which asks once.
                      '2016-17': (53885 + 12266, 934, 112, 1)}[wave]


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_the_residence_rule_alone_decides_who_is_counted(served):
    wave, roster, households = served.wave, served.roster, served.households
    sizes = [c for c in households if c[:2] in ('F ', 'M ')]
    size = households.set_index('i')[sizes].astype(float).sum(axis=1)
    # Without an answer on months away (15 of the 121) nobody is counted, of any age.
    away = roster['MonthsAway'].astype(float)
    counted = roster[(away < 12) | (away.notna() & (roster['Age'] < 1))]
    want = counted[counted['Age'].notna() & counted['Sex'].notna()].groupby('i').size()
    same_households = set(size.index) == set(want.index)
    assert same_households, 'household sets differ'
    differ = int((size - want).ne(0).sum())
    assert differ == 0, 'household sizes differ from the residence rule'
    served_households = len(households)
    assert served_households == {'2013-14': 3998, '2016-17': 14948}[wave]


@pytest.mark.requires_s3
@pytest.mark.filterwarnings('ignore')
def test_working_age_tests_the_age_the_roster_serves():
    country = Country('Malawi')
    wave = '2016-17'                    # 2013-14 has its own eligibility marker, hh_e02
    people = country.people_last7days(waves=[wave]).reset_index()
    roster = country.household_roster(waves=[wave]).reset_index()
    unique = _unique_people(people), _unique_people(roster)
    assert unique == (True, True), 'a person appears twice (people_last7days, roster)'
    both = people.merge(roster[['i', 'pid', 'Age']], on=['i', 'pid'], how='left')
    unknown = int(both['working_age'].isna().sum())
    assert unknown == 0
    wrong = int((both['working_age'].astype(bool) != (both['Age'].astype(float) >= 5)).sum())
    assert wrong == 0, 'working_age does not follow the served age'
