"""Check Ethiopia's original work questions and both populations (GH #2275)."""

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.countries.Ethiopia._.ethiopia_employment_screens import (
    EthiopiaScreenError, employment_screens,
)
from lsms_library.local_tools import format_id, id_walk
from lsms_library.paths import countries_root


# Served roster, Section 4, roster only, Section 4 only, annual wage jobs.
COVERAGE = {
    '2011-12': (18771, 18864, 1, 94, 726),
    '2013-14': (25968, 23785, 2183, 0, 1766),
    '2015-16': (26760, 23393, 3367, 0, 1446),
    '2018-19': (29503, 29503, 0, 0, 2562),
    '2021-22': (25374, 22688, 2686, 0, 2030),
}
EARLY = [f'hh_s4q{j:02}' for j in (1, *range(4, 10), 20, 31, 34, 37)]
LATER = [f's4q{j:02}' for j in (
    0, 1, 5, 7, 8, 10, 12, 14, *range(16, 25), *range(27, 34), 45, 48, 51, 53,
)] + ['s4q33b']
MEMBERSHIP = [[], ['hh_s1q04c'], ['hh_s1q04c'], ['s1q04', 's1q05'], ['s1q04', 's1q05']]
ALL = {'ET_' + q for q in EARLY + LATER + ['hh_s1q04c', 's1q04', 's1q05']}


@pytest.mark.parametrize('n, wave', enumerate(COVERAGE, 1))
def test_declared_sources(n, wave):
    path = countries_root() / 'Ethiopia' / wave / '_' / 'data_info.yml'
    definitions = yaml.safe_load(path.read_text().replace('!make', ''))
    spec = definitions['employment_screens']
    original = definitions['household_roster']
    assert spec['dfs'] == ['household_roster', 'work_questions']
    assert spec['merge_on'] == ['i', 'pid']
    assert spec['final_index'] == ['t', 'i', 'pid']
    suffix = '2' if n in (2, 3) else ''
    for key, section in [('household_roster', 1), ('work_questions', 4)]:
        source = spec[key]
        assert source['file'] == f'sect{section}_hh_w{n}.dta'
        assert source['converted_categoricals'] is False
        assert source['idxvars'] == original['idxvars'] == {
            'i': 'household_id' + suffix, 'pid': 'individual_id' + suffix,
        }
    roster = spec['household_roster']['myvars']
    assert all(roster[k] == v for k, v in original['myvars'].items())
    work = spec['work_questions']['myvars']
    assert {k: v for k, v in (roster | work).items() if k.startswith('ET_')} == {
        'ET_' + k: k for k in MEMBERSHIP[n - 1] + (EARLY if n <= 3 else LATER)
    }


def _merged():
    people = pd.MultiIndex.from_product([['2011-12'], ['home'], ['a', 'b', 'c', 'd']],
                                        names=['t', 'i', 'pid'])
    data = pd.DataFrame(index=people, columns=['ET_' + q for q in EARLY])
    data['_roster_line'] = ['a', 'b', 'c', 'd']
    data['_work_line'] = ['a', None, 'c', None]
    data['Age'] = [None, 4, None, None]
    data['Relationship'] = data['MonthsAway'] = data['Sex'] = None
    data['ET_hh_s4q01'] = ['', None, 'X', None]
    data['ET_hh_s4q07'] = [None, None, 0, None]
    data['ET_hh_s4q09'] = [None, None, 2, None]
    return data


def test_blank_section_is_present_even_if_the_roster_fields_are_empty():
    out = employment_screens(_merged())
    assert out.index.get_level_values('pid').tolist() == ['a', 'b', 'c']
    assert out.OnRoster.tolist() == [False, True, False]
    assert out.SectionPresent.tolist() == [True, False, True]
    assert set(out) == ALL | {'OnRoster', 'SectionPresent'}
    assert out.filter(regex='^ET_').iloc[:2].isna().all().all()
    assert tuple(out.iloc[2][['ET_hh_s4q01', 'ET_hh_s4q07', 'ET_hh_s4q09']]) == ('X', 0, 2)


@pytest.mark.parametrize('bad', [
    lambda a: pd.concat([a, a.iloc[:1]]),
    lambda a: a.assign(_roster_line=None),
    lambda a: a.drop(columns='_work_line'),
    lambda a: a.assign(_work_line=None),
    lambda a: a.drop(columns='ET_hh_s4q09'),
    lambda a: a.assign(ET_hh_s4q01='?'),
])
def test_bad_linkage_or_input_cannot_become_an_empty_wave(bad):
    with pytest.raises(EthiopiaScreenError):
        employment_screens(bad(_merged()))


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Ethiopia')
    screens = country.employment_screens()
    people = country.household_roster()
    jobs = country.labor()
    return lambda: (country, screens, people, jobs)


def _read(country, wave, n, section, questions):
    """Use original answers, independent of the YAML and missing-code policy."""
    suffix = '2' if n in (2, 3) else ''
    hh, person = 'household_id' + suffix, 'individual_id' + suffix
    raw = country[wave].sources.read(
        f'Data/sect{section}_hh_w{n}.dta', columns=[hh, person, *questions])
    raw = raw[questions].assign(t=wave, i=raw[hh].map(format_id), pid=raw[person].map(format_id))
    native = id_walk(raw.set_index(['t', 'i', 'pid']), country.updated_ids, state='raw')
    assert native.index.is_unique
    return native.droplevel('t')


@pytest.mark.requires_s3
@pytest.mark.parametrize('n, wave', enumerate(COVERAGE, 1))
def test_every_answer_and_key(served, n, wave):
    country, screens, people, jobs = served()
    block = screens.xs(wave, level='t')
    assert block.index.is_unique
    assert not block.index.get_level_values('v').isna().any()
    roster = people.xs(wave, level='t').reorder_levels(block.index.names)
    assert bool(block.index[block.OnRoster].sort_values().equals(roster.index.sort_values()))
    rows = block.droplevel('v').reorder_levels(['i', 'pid'])
    fields = EARLY if n < 4 else LATER
    members = _read(country, wave, n, 1, MEMBERSHIP[n - 1])
    questions = _read(country, wave, n, 4, fields)
    assert rows.index.is_unique and rows.index.isin(members.index).all()
    assert bool(rows.index[rows.SectionPresent].sort_values().equals(questions.index.sort_values()))
    assert (rows.OnRoster | rows.SectionPresent).all()
    slots = jobs.xs(wave, level='t')
    assert (len(roster), len(questions), (~rows.SectionPresent).sum(), (~rows.OnRoster).sum(),
            len(slots)) == COVERAGE[wave]
    assert set(rows) == ALL | {'OnRoster', 'SectionPresent'}
    unused = ALL - {'ET_' + q for q in fields + MEMBERSHIP[n - 1]}
    assert rows[list(unused)].isna().all().all()

    for source in (members, questions):
        for column in source:
            expected = source[column].reindex(rows.index)
            actual = rows['ET_' + column]
            if column == 'hh_s4q01':
                expected = expected.replace('', pd.NA)
            if column == 'hh_s4q05':
                # GH #2161. Preserve all the 98-hour reports.
                assert expected.eq(99).sum() == [0, 2, 1][n - 1]
                assert actual.eq(98).sum() == [3, 10, 8][n - 1]
                expected = expected.mask(expected.eq(99))
            assert bool(actual.isna().equals(expected.isna())), column
            known = expected.notna()
            assert bool(actual[known].eq(expected[known]).all()), column

    for slot, source in ([('main_12m', 'ET_hh_s4q09'), ('secondary_12m', 'ET_hh_s4q20')]
                         if n <= 3 else [('main_12m', 'ET_s4q33b')]):
        pay = slots.xs(slot, level='job').reorder_levels(block.index.names)
        answers = block.loc[pay.index]
        assert answers.OnRoster.all() and answers.SectionPresent.all()
        original = answers[source].map({1: 'Yes', 2: 'No'}).astype('string')
        assert bool(pay.JobScreen.astype('string').equals(original))


@pytest.mark.requires_s3
def test_later_annual_answer_and_released_indicator_are_distinct(served):
    _, screens, _, _ = served()
    w4 = screens.xs('2018-19', level='t')
    blank = w4.ET_s4q33.isna()
    assert (blank & w4.ET_s4q33b.eq(2)).sum() == 2598
    assert (blank & w4.ET_s4q33b.eq(1) & w4.ET_s4q12.eq(2) & w4.ET_s4q10.eq(1)).sum() == 291
    w5 = screens.xs('2021-22', level='t')
    assert w5.ET_s4q33.eq(2).fillna(False).equals(w5.ET_s4q33b.eq(2).fillna(False))


@pytest.mark.requires_s3
def test_country_subset_repeat_and_feature(served):
    _, screens, _, _ = served()
    expected = screens.sort_index()
    repeated = ll.Country('Ethiopia').employment_screens()
    assert bool(repeated.sort_index().equals(expected))
    subset = ll.Country('Ethiopia').employment_screens(waves=['2011-12'])
    assert bool(subset.sort_index().equals(expected.xs('2011-12', level='t', drop_level=False)))
    feat = ll.Feature('employment_screens')(['Ethiopia']).xs('Ethiopia', level='country')
    assert bool(feat.reorder_levels(screens.index.names).sort_index().equals(expected))
