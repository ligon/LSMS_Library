"""Cambodia 2019-20 individual_education describes household members.

Until 2026-12 it read hh_sec_3.dta, the list of the head's and spouse's children
who live elsewhere, numbered from 1 again.  1,450 of its 1,973 keys were also the
key of an unrelated household member.  The members' answers are in hh_sec_11.dta.
"""
from __future__ import annotations

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

WAVE = '2019-20'
DATA = countries_root() / 'Cambodia' / WAVE / 'Data'
LEVEL = 'Educational Attainment'
KEY = ['i', 'pid']

SERVED = {
    'No education': 1_208,  # 1,068 never attended, 140 attended but completed no class
    'Pre-primary': 168,
    'Primary incomplete': 2_264,
    'Primary complete': 496,
    'Lower secondary': 990,
    'Lower secondary complete': 134,
    'Upper secondary': 329,
    'Upper secondary complete': 175,
    'Vocational/Technical': 16,
    'Tertiary certificate/diploma': 32,
    'Bachelor': 121,
    'Postgraduate': 17,
    'Doctorate': 5,
    'Unknown': 11,          # 5 "Don't know", 6 "Other (Specify)"
}


def _mapping():
    wave = Country('Cambodia', preload_panel_ids=False)[WAVE]
    return wave.column_mapping('individual_education', wave.resources['individual_education'])


def test_the_members_section_is_read_under_the_roster_key():
    mapping = _mapping()
    ((path, source),) = [(k, v) for k, v in mapping.items() if isinstance(v, dict)]
    assert path.endswith('hh_sec_11.dta')
    assert source['idxvars']['pid'][0] == 'PID'
    assert source['idxvars']['i'][0] == 'HHID'
    assert source['myvars'][LEVEL][0] == ['s11q06']
    assert source['myvars']['_attended'] == 's11q04'


def test_never_attended_is_no_education_and_nothing_else_is_inferred():
    index = pd.MultiIndex.from_tuples([(WAVE, 'h', str(n)) for n in range(1, 6)],
                                      names=['t', 'i', 'pid'])
    raw = pd.DataFrame({LEVEL: ['Bachelor', None, None, None, 'Pre-primary'],
                        '_attended': pd.Categorical(['Yes', 'No', None, 'Yes', 'No'])},
                       index=index)
    out = _mapping()['df_edit'](raw)
    assert list(out.columns) == [LEVEL]
    assert out[LEVEL].iloc[[0, 1, 4]].tolist() == ['Bachelor', 'No education', 'Pre-primary']
    # Not asked, and attended without a recorded level: both stay missing.
    assert out[LEVEL].iloc[[2, 3]].isna().all()


@pytest.mark.parametrize('answers', [['no', 'Yes'], [2.0, 1.0], ['No ', 'Yes']])
def test_an_unknown_attendance_answer_stops_the_build(answers):
    """Read as anything else, 1,068 people would lose `No education` in silence."""
    index = pd.MultiIndex.from_tuples([(WAVE, 'h', '1'), (WAVE, 'h', '2')], names=['t', 'i', 'pid'])
    raw = pd.DataFrame({LEVEL: [None, 'Bachelor'], '_attended': answers}, index=index)
    with pytest.raises(ValueError, match='s11q04'):
        _mapping()['df_edit'](raw)


def _raw(name):
    raw = get_dataframe(str(DATA / name), convert_categoricals=False)
    raw = raw.rename(columns={'HHID': 'i', 'PID': 'pid'})
    return raw.assign(i=raw['i'].astype(str), pid=raw['pid'].astype(int).astype(str))


@pytest.fixture(scope='module')
def built():
    country = Country('Cambodia')

    def flat(table):
        return table.reset_index().astype({k: str for k in KEY})
    return flat(country.individual_education()), flat(country.household_roster()), _raw('hh_sec_11.dta')


@pytest.mark.requires_s3
def test_pinned_distribution(built):
    education, _, _ = built
    assert education[LEVEL].value_counts().to_dict() == SERVED
    assert len(education) == sum(SERVED.values()) == 5_966


@pytest.mark.requires_s3
def test_every_person_is_on_the_roster(built):
    education, roster, _ = built
    assert not education.duplicated(KEY).any()
    assert len(education.merge(roster[KEY], on=KEY)) == len(education)


@pytest.mark.requires_s3
def test_the_link_is_to_the_right_person(built):
    """Section 11 carries no sex or age, so check what depends on age.

    It is asked of people who had turned 3 on the day of the interview, and
    nobody attends school for more years than they have lived.  Linking to the
    next member of the household instead breaks the first rule about 700 times.
    """
    education, _, raw = built
    born = ['s02q04c', 's02q04b', 's02q04a']
    members = _raw('hh_sec_2.dta')[KEY + ['s02q05a', 's02_start_time', *born]]
    people = members.merge(education[KEY + [LEVEL]], on=KEY, how='left', indicator='served')
    assert len(people) == 6_351
    asked = people['served'].eq('both')
    # The 385 left missing were not asked, by age in completed years.
    assert people.loc[~asked, 's02q05a'].value_counts().to_dict() == {0: 109, 1: 134, 2: 127, 3: 15}
    # A full birth date separates the two groups without exception.  The 15
    # recorded as 3 were 1 to 67 days short of it.
    parts = people[born].apply(pd.to_numeric, errors='coerce')
    parts = parts.where(parts['s02q04b'].le(12) & parts['s02q04a'].le(31)).dropna()
    birth = pd.to_datetime(parts.set_axis(['year', 'month', 'day'], axis=1), errors='coerce').dropna()
    visit = pd.to_datetime(people['s02_start_time'].astype(str).str[:10])[birth.index]
    turned_three = visit >= birth + pd.DateOffset(years=3)
    assert (len(birth), (~turned_three).sum()) == (6_050, 377)
    assert turned_three.equals(asked[birth.index])
    years = raw.merge(members, on=KEY).dropna(subset=['s11q05'])
    assert len(years) == 4_898
    assert (years['s11q05'] > years['s02q05a']).sum() == 2


@pytest.mark.requires_s3
def test_each_answer_is_served_to_the_person_who_gave_it(built):
    education, _, raw = built
    people = raw.merge(education[KEY + [LEVEL]], on=KEY, how='left')
    never = people['s11q04'].eq(2)
    assert never.sum() == 1_068
    assert people.loc[never, 's11q06'].isna().all()
    assert people.loc[never, LEVEL].eq('No education').all()
    # No class completed / Other (Specify) / Don't know.
    for code, label, rows in [(88, 'No education', 140), (21, 'Unknown', 6), (9999, 'Unknown', 5)]:
        assert people.loc[people['s11q06'].eq(code), LEVEL].tolist() == [label] * rows
    # Neither answer: not asked, so not served.
    neither = people['s11q04'].isna() & people['s11q06'].isna()
    assert neither.sum() == 385
    assert people[LEVEL].isna().equals(neither)
