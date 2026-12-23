"""Babies born in the year of the visit are 0, and ``working_age`` tests the roster's age.

Ruling 31(a) (@ligon, 2026-12-22): a person whose age nothing gives, and whose birth
year is the year the household was visited, is served age 0.  Nobody else's age moves.
Ten EHCVM waves took ``people_last7days.working_age`` from the nominal survey year less
the birth year; they now test the age ``household_roster`` serves.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
import runpy
import sys

import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.derivations import records_for
from lsms_library.local_tools import infant_age
from lsms_library.paths import countries_root, data_root

NONE = float('nan')


@pytest.mark.parametrize('age, birth_year, visit, want', [
    (NONE, 2019, '2019-06-10T09:00:00', 0),
    (NONE, '2019', '2019-06-10', 0),                    # the year as text
    (NONE, 2014.0, 2014.0, 0),                          # a visit given as its year
    (NONE, 2018, '2019-06-10', None),                   # born the year before
    (NONE, 2020, '2019-06-10', None),                   # born after the visit's year
    (NONE, None, '2019-06-10', None),
    (NONE, 2019, None, None),                           # no visit date
    (NONE, NONE, NONE, None),
    (NONE, 'nsp', 'not a date', None),
    (3.0, 2019, '2019-06-10', 3.0),                     # a known age is never touched
    (0.4, 2019, '2019-06-10', 0.4),
])
def test_only_an_unknown_age_with_the_visits_birth_year_becomes_0(age, birth_year, visit, want):
    got = infant_age(age, birth_year, visit)
    assert (None if pd.isna(got) else got) == want


def _mapping(country, wave):
    """The wave's ``mapping.py``, with its folder and the country's importable."""
    folder = countries_root() / country / wave / '_'
    spec = importlib.util.spec_from_file_location('mapping', folder / 'mapping.py')
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def clean_modules(monkeypatch):
    before = dict(sys.modules)
    path = list(sys.path)
    yield
    sys.path[:] = path
    for name in ('mapping', 'niger', 'benin', 'togo', 'senegal', 'cotedivoire',
                 'burkina_faso', 'guinea_bissau'):
        sys.modules.pop(name, None)
        if name in before:
            sys.modules[name] = before[name]


#: Rosters whose hook works the age out itself: (stated, day, month, birth year, visit, served).
_HOOK_PEOPLE = [
    (NONE, 20, 6, 2022, '2022-06-10T09:00:00', 0),      # ten days after the visit
    (NONE, 20, 6, 2022, '2021-11-10T09:00:00', None),   # the year after the visit
    (4.0, 20, 6, 2022, '2022-06-10T09:00:00', 4),
    (NONE, 20, 6, 2010, '2022-06-10T09:00:00', 11),
]


@pytest.mark.parametrize('country, wave, shift', [
    ('Burkina_Faso', '2021-22', 0), ('Guinea-Bissau', '2021-22', 0),
    ('Mali', '2018-19', 3), ('Mali', '2021-22', 0)])
def test_the_hooks_that_keep_their_own_age_rule(clean_modules, monkeypatch, country, wave, shift):
    monkeypatch.syspath_prepend(str(countries_root() / country / '_'))
    stated, day, month, year, visit, want = zip(*_HOOK_PEOPLE)
    n = len(stated)
    visit = [str(int(v[:4]) - shift) + v[4:] for v in visit]
    frame = pd.DataFrame({
        'Age': [[a, d, m, y - shift] for a, d, m, y in zip(stated, day, month, year)],
        'interview_date': visit, 'Sex': ['F'] * n, 'Relationship': ['x'] * n,
        'MonthsSpent': [12.0] * n, 'StillMember': pd.Series([None] * n, dtype='string'),
        'DepartureReason': pd.Series([None] * n, dtype='string')},
        index=pd.MultiIndex.from_product([['h'], range(n)], names=['i', 'pid']))
    ages = _mapping(country, wave).household_roster(frame)['Age']
    assert [None if pd.isna(a) else int(a) for a in ages] == list(want)


@pytest.mark.parametrize('wave, other', [('2013-14', 2014), ('2011-12', 2012)])
def test_uganda_uses_the_visit_year_for_babies_only(wave, other):
    """The nominal year still decides every other age: born 2000 is ``other - 1`` less 2000."""
    # 2013-14 has a rule of its own for a baby born the year after the interview.
    joined_later = 0 if wave == '2013-14' else None
    nominal = other - 1
    people = [  # stated, day, month, birth year, visit year, served
        (None, None, None, other, other, 0),
        (None, None, None, other, nominal, joined_later),
        (None, None, None, 2000, other, nominal - 2000),
        (7, None, None, None, other, 7),
        (None, None, None, None, other, None),
        (None, None, None, other, NONE, None),
    ]
    frame = pd.DataFrame({'Age': [list(p[:4]) for p in people],
                          'VisitYear': [p[4] for p in people],
                          'Sex': 'F'})
    served = _mapping('Uganda', wave).household_roster(frame)
    assert [None if pd.isna(a) else int(a) for a in served['Age']] == [p[5] for p in people]
    assert 'VisitYear' not in served
    keyed = served['Derivation'].notna().tolist()
    assert keyed == [n == 1 and wave == '2013-14' for n in range(len(people))]


@pytest.mark.parametrize('wave', ['2011-12', '2013-14'])
def test_uganda_keeps_a_household_the_cover_does_not_list(monkeypatch, tmp_path, request, wave):
    """``merge_how: left``: the roster decides who is served, GSEC1 only adds the year."""
    year = int(wave[:4])
    files = {
        'GSEC2.dta': pd.DataFrame({
            'HHID': ['listed', 'unlisted'], 'PID': ['1', '1'], 'h2q3': 'Female',
            'h2q4': 'Head', 'h2q8': [NONE, 30.0], 'h2q9a': NONE, 'h2q9b': NONE,
            'h2q9c': [year, NONE], 'h2q5': 12.0}),
        'GSEC1.dta': pd.DataFrame({'HHID': ['listed', 'cover only'], 'year': [year, year]}),
    }
    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    monkeypatch.setattr(local_tools, 'get_dataframe',
                        lambda path, *_, **__: files[Path(path).name].copy())
    roster = Country('Uganda', preload_panel_ids=False)[wave].grab_data('household_roster')
    ages = roster['Age'].astype(float)
    assert ages.groupby(level='i').first().to_dict() == {'listed': 0.0, 'unlisted': 30.0}


JOINED_LATER = 'Uganda::household_roster::age-joined-after-interview'


def test_the_babies_who_joined_later_and_nobody_like_them():
    """No age, born in 2014, household interviewed in 2013: all three, or no change."""
    people = [  # stated, day, month, birth year, interview year, served, keyed
        (None, 5, 6, 2014, 2013, 0, True),
        (None, None, None, 2014, 2013, 0, True),
        (1, 5, 6, 2014, 2013, 1, False),              # a stated age stands
        (0, 5, 6, 2014, 2013, 0, False),
        (None, 5, 6, 2014, 2014, 0, False),           # ruling 31(a), not this rule
        (None, 5, 6, 2014, NONE, None, False),        # no recorded interview
        (None, 5, 6, 2014, 2012, None, False),
        (None, 5, 6, 2015, 2013, None, False),        # not a birth year of this wave
        (None, 10, 12, 2013, 2013, 0, False),         # has an age already
        (None, None, None, 201, 2013, None, False),
        (None, None, None, None, 2013, None, False),
    ]
    frame = pd.DataFrame({'Age': [list(p[:4]) for p in people],
                          'VisitYear': [p[4] for p in people], 'Sex': 'F'})
    module = _mapping('Uganda', '2013-14')
    served = module.household_roster(frame)
    assert [None if pd.isna(a) else int(a) for a in served['Age']] == [p[5] for p in people]
    assert served['Derivation'].eq(JOINED_LATER).fillna(False).tolist() == [p[6] for p in people]
    record = records_for('Uganda', 'household_roster')[JOINED_LATER]
    assert list(record.waves) == ['2013-14'] and module.KEY_JOINED_LATER == JOINED_LATER
    assert record.resolve('function').__name__ == 'joined_after_interview'


@pytest.mark.requires_s3
def test_the_thirty_who_joined_later_and_who_else_could_match():
    uganda = Country('Uganda', preload_panel_ids=False)
    served = uganda.household_roster(waves=['2013-14'])
    served.index = served.index.droplevel([n for n in served.index.names if n not in ('i', 'pid')])
    keyed = served['Derivation'].eq(JOINED_LATER).fillna(False)
    assert keyed.sum() == 30 and served['Age'][keyed].eq(0).all()
    assert served['Age'].isna().sum() == 4
    inputs = uganda.derivation_inputs(JOINED_LATER)
    unmatched = len(set(inputs.index.droplevel('t')) ^ set(served.index[keyed]))
    assert (unmatched, len(inputs)) == (0, 30)
    assert inputs['h2q6'].astype(str).eq('New born').sum() == 29
    assert set(inputs['month'].astype(int)) <= {10, 11, 12}

    data = countries_root() / 'Uganda' / '2013-14' / 'Data'
    people = local_tools.get_dataframe(str(data / 'GSEC2.dta'))
    cover = local_tools.get_dataframe(str(data / 'GSEC1.dta'))[['HHID', 'year', 'month']].astype(
        {'year': int, 'month': int})
    assert set(cover.loc[cover['year'] == 2013, 'month']) == {9, 10, 11, 12}
    assert cover.loc[cover['year'] == 2014, 'month'].max() == 10
    people = people.merge(cover, on='HHID', validate='many_to_one')
    # The two conditions other than "no age" pick out these 30 and nobody else.
    other = people[people['h2q9c'].eq(2014) & people['year'].eq(2013)]
    assert len(other) == 30 and other['h2q8'].isna().all()
    # Everybody else born in 2014 has an interview in 2014: 135 stated ages, 9 by 31(a).
    rest = people[people['h2q9c'].eq(2014) & people['year'].eq(2014)]
    assert (len(rest), rest['h2q8'].isna().sum()) == (144, 9)


# --- working_age in the EHCVM waves ---------------------------------------------------

#: (country, wave): (last part of the file names, stem of the employment file, visit year)
SCRIPTS = {
    ('Benin', '2018-19'): ('ben2018', 's04', 2019),
    ('Benin', '2021-22'): ('ben2021', 's04a', 2022),
    ('Burkina_Faso', '2018-19'): ('bfa2018', 's04', 2019),
    ('CotedIvoire', '2018-19'): ('CIV2018', 's04', 2019),
    ('CotedIvoire', '2021-22'): ('civ2021', 's04a', 2022),
    ('Guinea-Bissau', '2018-19'): ('gnb2018', 's04', 2019),
    ('Niger', '2018-19'): ('ner2018', 's04', 2019),
    ('Niger', '2021-22'): ('ner2021', 's04a', 2022),        # already the roster's age
    ('Senegal', '2018-19'): ('sen2018', 's04', 2019),
    ('Togo', '2018'): ('tgo2018', 's04', 2019),
    ('Togo', '2021-22'): ('tgo2021', 's04a', 2022),
}


def _people_script(monkeypatch, country, wave, people, visits):
    """Run the wave script; ``people``: (household, stated age, day, birth year)."""
    suffix, work, _ = SCRIPTS[country, wave]
    # The month is a name in the source, but a number in two waves.
    june = {'Guinea-Bissau/2018-19': 'Junho', 'CotedIvoire/2018-19': 6.0,
            'Niger/2021-22': 6.0}.get(
        f'{country}/{wave}', 'Juin')
    house, stated, day, year = zip(*people)
    line = [float(n) for n in range(11, 11 + len(people))]     # so that text sorts as numbers
    person = {'grappe': 1.0, 'menage': [float(h) for h in house],
              's01q00a': line, 's01q00aa': line, 'membres__id': line}
    files = {
        f's00_me_{suffix}.dta': pd.DataFrame({
            'grappe': 1.0, 'menage': [float(h) for h in visits], 's00q23a': list(visits.values())}),
        f's01_me_{suffix}.dta': pd.DataFrame({
            **person, 's01q04a': stated, 's01q03a': day, 's01q03b': june, 's01q03c': year}),
        f'{work}_me_{suffix}.dta': pd.DataFrame({
            **person, 's04q06': 2.0, 's04q07': 2.0, 's04q08': 2.0}),
    }
    folder = countries_root() / country / wave / '_'
    written = []
    with monkeypatch.context() as patch:
        patch.chdir(folder)
        patch.syspath_prepend(str(countries_root() / country / '_'))
        patch.syspath_prepend(str(folder))
        patch.delitem(sys.modules, 'mapping', raising=False)
        patch.setattr(local_tools, 'get_dataframe',
                      lambda path, *_, **__: files[Path(path).name].copy())
        patch.setattr(local_tools, 'to_parquet', lambda df, *_, **__: written.append(df))
        runpy.run_path(str(folder / 'people_last7days.py'))
    table, = written
    assert len(table) == len(people)
    return [None if pd.isna(f) else bool(f) for f in table['working_age']]


@pytest.mark.parametrize('country, wave', SCRIPTS)
def test_the_flag_uses_the_birthday_and_the_households_own_visit(
        clean_modules, monkeypatch, country, wave):
    """Households 1 and 2 share a cluster and were visited either side of 15 June."""
    year = SCRIPTS[country, wave][2]
    visits = {1: f'{year}-06-05T09:00:00', 2: f'{year}-06-25T09:00:00',
              3: f'{year - 1}-11-10T09:00:00'}
    people = [
        (1, NONE, 15, year - 6, False),       # five until the 15th
        (1, NONE, 1, year - 6, True),         # turned six on the 1st
        (1, 6.0, NONE, NONE, True),           # stated ages are taken as given
        (1, 5.0, NONE, NONE, False),
        (1, NONE, 15, year, False),           # a baby with a birth date after the visit
        (1, NONE, NONE, NONE, None),
        (2, NONE, 15, year - 6, True),        # turned six on the 15th
        (3, NONE, 15, year - 7, True),        # six at a visit in the nominal year
        (3, NONE, 15, year - 6, False),       # five at that visit
        (3, NONE, 15, year, None),            # born the year after the visit: unknown
    ]
    flags = _people_script(monkeypatch, country, wave, [p[:4] for p in people], visits)
    assert flags == [p[4] for p in people]


#: Rows of people_last7days, with the under-ones who gained one on 2026-12-23
#: (391, 270 and 258).  Burkina Faso, Cote d'Ivoire and Niger 2021-22 are pinned elsewhere.
PEOPLE_ROWS = {('Senegal', '2018-19'): 66_114, ('Guinea-Bissau', '2018-19'): 42_839,
               ('Niger', '2018-19'): 35_406}


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, wave', SCRIPTS)
def test_every_served_flag_agrees_with_the_served_age(country, wave):
    c = Country(country)
    people = c.people_last7days(waves=[wave]).reset_index()[['i', 'pid', 'working_age']]
    roster = c.household_roster(waves=[wave]).reset_index()[['i', 'pid', 'Age']]
    both = roster.merge(people, on=['i', 'pid'], validate='one_to_one')
    assert len(both) > 0.7 * len(roster)
    rows = len(people)
    assert rows == PEOPLE_ROWS.get((country, wave), rows)
    age = both['Age'].astype('Float64')
    known = age.notna().to_numpy()
    flag = both['working_age'].astype('boolean')
    assert flag[~known].isna().all()
    assert flag[known].astype(bool).equals(age[known].ge(6).astype(bool))


#: People who are 0 only because of the ruling.
BABIES = {
    ('Benin', '2018-19'): 24, ('Benin', '2021-22'): 2,
    ('Burkina_Faso', '2018-19'): 41, ('Burkina_Faso', '2021-22'): 38,
    ('CotedIvoire', '2018-19'): 21,
    ('Guinea-Bissau', '2018-19'): 14, ('Guinea-Bissau', '2021-22'): 2,
    ('Mali', '2018-19'): 51, ('Mali', '2021-22'): 16,
    ('Niger', '2018-19'): 92, ('Niger', '2021-22'): 1,
    ('Senegal', '2018-19'): 82, ('Togo', '2021-22'): 2,
    ('Uganda', '2011-12'): 1, ('Uganda', '2013-14'): 9,
}


@pytest.mark.requires_s3
@pytest.mark.parametrize('country, wave', BABIES)
def test_the_babies_of_each_wave(monkeypatch, tmp_path, request, country, wave):
    """Build the roster in an empty root and count what ``infant_age`` changes."""
    changed = []

    def counting(age, birth_year, visit):
        served = infant_age(age, birth_year, visit)
        if pd.isna(age) and pd.notna(served):
            changed.append(served)
        return served

    monkeypatch.setenv('LSMS_DATA_DIR', str(tmp_path))
    data_root.cache_clear()
    request.addfinalizer(data_root.cache_clear)
    monkeypatch.setattr(local_tools, 'infant_age', counting)
    Country(country, preload_panel_ids=False)[wave].grab_data('household_roster')
    assert changed == [0] * BABIES[country, wave]
