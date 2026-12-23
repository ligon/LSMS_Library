"""Malawi 2016-17: people the panel first asked at Visit 2 have an age (GH #2023).

``hh_b05a`` is the Visit 1 age.  Where it is blank and the month and year of birth are
recorded, the roster serves the completed years at the household's Visit 2 date.  A
stated age never changes.  Malawi/_/CONTENTS.org, 2026-12-23.
"""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.paths import countries_root, data_root

WAVE = '2016-17'
NONE = float('nan')


def _hook(name):
    return Country('Malawi', preload_panel_ids=False)[WAVE].formatting_functions[name]


@pytest.mark.parametrize('month, year, visit, want', [
    ('JUNE', 1990, '2016-10-05', 26),
    ('NOVEMBER', 1990, '2016-10-05', 25),       # birthday still to come
    ('OCTOBER', 1990, '2016-10-05', 25),        # day unrecorded: the 15th
    ('OCTOBER', 1990, '2016-10-20', 26),
    ('FEBRUARY', 2000, '2017-03-10', 17),       # visited after the nominal year
    ('DECEMBER', 2016, '2017-01-10', 0),
    ('OCTOBER', 2016, '2016-10-05', 0),         # born in the month of the visit
    ('OCTOBER', 2016, '2016-10-25', 0),
    (11, 1990, '2016-10-05', 25),               # a code instead of its label
    (' november ', 1990.0, '2016-10-05', 25),
    (99, 1990, '2016-10-05', None),             # not a month: no guess from the year
    (0, 1990, '2016-10-05', None),
    (NONE, 1990, '2016-10-05', None),
    ('JUNE', NONE, '2016-10-05', None),
    ('JUNE', 9999, '2016-10-05', None),
    ('JUNE', 2017, '2016-10-05', None),         # born after the visit
    ('JUNE', 1990, None, None),                 # no nominal date
])
def test_the_age_is_completed_years_at_the_visit(month, year, visit, want):
    got = _hook('_age_at_visit')(month, year, pd.to_datetime(visit))
    assert (None if pd.isna(got) else got) == want


def test_an_unknown_month_label_is_an_error():
    with pytest.raises(ValueError, match='unknown month label'):
        _hook('_age_at_visit')('JUNO', 1990, pd.Timestamp('2016-10-05'))


@pytest.fixture
def fake_roster(tmp_path, monkeypatch):
    """The real YAML and wave loader on made-up files."""
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    monkeypatch.delenv('LSMS_NO_CACHE', raising=False)
    data_root.cache_clear()
    sources = {
        'hh_mod_b.dta': pd.DataFrame({
            'case_id': ['101', '101'], 'pid': [1, 2],
            'hh_b03': ['MALE', 'FEMALE'], 'hh_b04': ['HEAD', 'CHILD/ADOPTED CHILD'],
            'hh_b05a': [43.0, NONE], 'hh_b07': [0.0, NONE],
            # Not read for the cross-section, whose one blank age has no birth date.
            'hh_b06a': ['MAY', 'MAY'], 'hh_b06b': [1950.0, 2005.0]}),
        'hh_mod_b_16.dta': pd.DataFrame({
            'y3_hhid': ['0001-001'] * 4 + ['0002-001'] * 3,
            'id_code': [1, 2, 3, 4, 1, 2, 3],
            'hh_b03': 'FEMALE', 'hh_b04': 'HEAD',
            # Person 2 states 30 against a birth date giving 26: the statement stands.
            'hh_b05a': [40.0, 30.0, NONE, NONE, NONE, NONE, 0.0],
            'hh_b07': [0, 1, 2, 12, 0, 0, 0],
            'hh_b06a': ['MAY', 'JUNE', 'NOVEMBER', 'OCTOBER', 'FEBRUARY', 'DECEMBER', 'MAY'],
            'hh_b06b': [1976, 1990, 1990, 2016, 2000, 2016, 2014]}),
        'hh_mod_a_filt_16.dta': pd.DataFrame({
            'y3_hhid': ['0002-001', '0001-001', '0003-001', '0004-001'],
            'interviewdate_v2': ['2017-03-10', '2016-10-05', '', '##N/A##']}),
    }
    monkeypatch.setattr(local_tools, 'get_dataframe',
                        lambda fn, **_: sources[Path(fn).name].copy())
    yield Country('Malawi', preload_panel_ids=False)[WAVE], sources
    data_root.cache_clear()


def test_only_the_blank_panel_ages_are_filled(fake_roster):
    wave, _ = fake_roster
    roster = wave.grab_data('household_roster')
    assert list(roster.columns) == ['Sex', 'Age', 'Relationship', 'MonthsAway']
    assert list(roster.index) == [
        (WAVE, 'cs-17-101', '1'), (WAVE, 'cs-17-101', '2'),
        (WAVE, '0001-001', '1'), (WAVE, '0001-001', '2'),
        (WAVE, '0001-001', '3'), (WAVE, '0001-001', '4'),
        (WAVE, '0002-001', '1'), (WAVE, '0002-001', '2'), (WAVE, '0002-001', '3')]
    want = [43, NONE, 40, 30, 25, 0, 17, 0, 0]
    np.testing.assert_array_equal(roster['Age'].to_numpy(float), want)
    np.testing.assert_array_equal(roster['MonthsAway'].to_numpy(float),
                                  [0, NONE, 0, 1, 2, 12, 0, 0, 0])


@pytest.mark.parametrize('file, column', [
    ('hh_mod_b_16.dta', 'hh_b06a'), ('hh_mod_b_16.dta', 'hh_b06b'),
    ('hh_mod_a_filt_16.dta', 'interviewdate_v2')])
def test_a_source_column_without_values_stops_the_build(fake_roster, file, column):
    wave, sources = fake_roster
    sources[file][column] = NONE
    with pytest.raises(ValueError, match='no values read'):
        wave.grab_data('household_roster')


# --- the released files.  Failures must not print a household id. -----------

@pytest.fixture(scope='module')
def served():
    country = Country('Malawi')
    roster = country.household_roster(waves=[WAVE]).reset_index()
    households = country.household_characteristics(waves=[WAVE]).reset_index()
    data = countries_root() / 'Malawi' / WAVE / 'Data' / 'Panel'
    raw = local_tools.get_dataframe(str(data / 'hh_mod_b_16.dta'), convert_categoricals=False)
    cover = local_tools.get_dataframe(str(data / 'hh_mod_a_filt_16.dta'),
                                      convert_categoricals=False)
    raw = raw.merge(cover[['y3_hhid', 'interviewdate_v2']], on='y3_hhid',
                    how='left', validate='many_to_one')
    raw['i'] = raw['y3_hhid'].map(local_tools.format_id)
    # The roster serves the panel household under its earlier-round id.
    raw['i'] = raw['i'].map(lambda i: country.updated_ids[WAVE].get(i, i))
    raw['pid'] = raw['id_code'].map(local_tools.format_id)
    both = raw.merge(roster, on=['i', 'pid'], how='left', validate='one_to_one')
    known = bool(both['Relationship'].notna().all())
    assert known, 'a panel person is missing from the served roster'
    return both, roster, households


@pytest.mark.requires_s3
def test_every_stated_age_is_served_and_every_blank_one_is_filled(served):
    both, roster, _ = served
    people = len(roster)
    assert people == 53885 + 12266
    blank = both['hh_b05a'].isna().to_numpy()
    blanks = int(blank.sum())
    assert blanks == 934
    age = both['Age'].astype(float).to_numpy()
    same = bool((age[~blank] == both['hh_b05a'].to_numpy(float)[~blank]).all())
    assert same, 'a stated age changed'
    unfilled, unknown = int(np.isnan(age).sum()), int(roster['Age'].isna().sum())
    assert (unfilled, unknown) == (0, 1)                # one cross-section blank, no birth date


@pytest.mark.requires_s3
def test_the_filled_ages_agree_with_the_birth_date_and_the_visit_2_answer(served):
    both, _, _ = served
    rows = both[both['hh_b05a'].isna()]
    visit = pd.to_datetime(rows['interviewdate_v2'], format='%Y-%m-%d')
    months = (visit.dt.year - rows['hh_b06b']) * 12 + visit.dt.month - rows['hh_b06a']
    # Whole years since the month of birth, the birthday on the 15th.  ``age_handler``
    # rounds to 0.01 year, so a visit a day or two before the 15th may count as after.
    want = months // 12 - ((months % 12 == 0) & (visit.dt.day < 15) & (months > 0))
    close = (months % 12 == 0) & visit.dt.day.isin([13, 14])
    age = rows['Age'].astype(float)
    wrong = int((age != want)[~close].sum())
    assert wrong == 0
    wrong_near = int((~(age - want)[close].isin([0, 1])).sum())
    assert wrong_near == 0
    babies = int((age == 0).sum())
    assert babies == 116
    gaps = (age - rows['hh_b06_3a']).value_counts().to_dict()   # "How old is [NAME]? Visit2"
    assert gaps == {0: 806, -1: 98, 1: 30}


@pytest.mark.requires_s3
def test_the_residence_rule_alone_decides_who_is_counted(served):
    both, roster, households = served
    rows = both[both['hh_b05a'].isna()]
    away = rows['MonthsAway'].astype(float) == 12
    absent, absent_babies = int(away.sum()), int((rows.loc[away, 'Age'] < 1).sum())
    assert (absent, absent_babies) == (14, 0)
    left = rows['hhmember'] == 0
    not_members, not_members_absent = int(left.sum()), int((left & away).sum())
    assert (not_members, not_members_absent) == (87, 10)
    counts = [c for c in households if c[:2] in ('F ', 'M ')]
    size = households.set_index('i')[counts].astype(float).sum(axis=1)
    counted = roster[(roster['MonthsAway'].astype(float) < 12) | (roster['Age'] < 1)]
    want = counted[counted['Age'].notna() & counted['Sex'].notna()].groupby('i').size()
    same_households = set(size.index) == set(want.index)
    assert same_households, 'household sets differ'
    differ = int((size - want).ne(0).sum())
    assert differ == 0, 'household sizes differ from the residence rule'
    served_households = len(households)
    assert served_households == 14948
