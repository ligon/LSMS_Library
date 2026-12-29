"""Nigeria work questions at person and interview grain (GH #2275)."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Nigeria._.mapping import employment_screens
from lsms_library.local_tools import format_id, id_walk


# Independent inventory of the released forms. A shared stem need not
# identify the same item in the companion interview (especially W2).
EARLY_HARVEST = '1 2 3 4 5 7 9a 9b 16 17 19 21 28 29 31'
W3 = '1 4 5 6 7 8 10 12b1 15b1 23 25 28b1 36'
W4 = '1 4 5 5c 6 7a 7 8a 8b 8c 8d 8e 12b1 15b1 23'
W5 = ('1 4 6 8 10 11 13a 13b 13c 14 15 16 18 19a 19b 19c 20 21 22a 22b '
      '22 23 24 25 26 27a 27b 27c 28 29 32 34 35 37 38 42 48 51 53')
FORMS = {
    '2010Q3': ('sect3_plantingw1', 's3q', '1 4 5 6 7 8 10 12a 12b 19 20 22 24 31 32 34'),
    '2011Q1': ('sect3a_harvestw1', 's3aq', EARLY_HARVEST),
    '2012Q3': ('sect3a_plantingw2', 's3aq', '1 4 5 6 7 8 10 12a 12b 19 20 23 25 32 33 36'),
    '2013Q1': ('sect3a_harvestw2', 's3aq', EARLY_HARVEST),
    '2015Q3': ('sect3_plantingw3', 's3q', W3),
    '2016Q1': ('sect3_harvestw3', 's3q', W3 + ' 41 42'),
    '2018Q3': ('sect3_plantingw4', 's3q', W4 + ' 10 11a 11b'),
    '2019Q1': ('sect3a_harvestw4', 's3q', W4 + ' 8b1 8b2 8f 8g 10c 10e 10f 10g'),
    '2023Q3': ('sect4a_plantingw5', 's4aq', W5),
    '2024Q1': ('sect4a_harvestw5', 's4aq', W5),
}
# Native roster, served roster, section, all selected questions blank, jobs.
COUNTS = {
    '2010Q3': (27588, 27588, 23284, 11, 14800),
    '2011Q1': (28292, 28281, 23261, 278, 12486),
    '2012Q3': (29315, 29314, 26529, 105, 13097),
    '2013Q1': (30234, 30234, 27272, 3493, 11563),
    '2015Q3': (32139, 32139, 26735, 0, 1253),
    '2016Q1': (32827, 32827, 26176, 0, 1421),
    '2018Q3': (30346, 27607, 27607, 0, 1424),
    '2019Q1': (30337, 26557, 26557, 0, 1525),
    '2023Q3': (32009, 27421, 27421, 0, 9219),
    '2024Q1': (28256, 25662, 25662, 0, 7772),
}


def _example():
    return pd.DataFrame({
        't': ['2012Q3'] * 4, 'i': ['h'] * 4, 'pid': list('abcd'),
        '_native_member': [1, 2, 3, 4], '_section_member': [1, 2, None, None],
        '_roster_age': [22, None, None, None], '_roster_housing': [1, None, 2, None],
        'NG_s3aq7': [None, 2, None, None],
    }).set_index(['t', 'i', 'pid'])


def test_empty_answers_and_missing_sections_differ():
    rows = employment_screens(_example())
    assert rows.index.get_level_values('pid').tolist() == list('abc')
    assert rows.OnRoster.tolist() == [True, False, True]
    assert rows.SectionPresent.tolist() == [True, True, False]
    assert rows.NG_s3aq7.isna().tolist() == [True, False, True]
    assert rows.NG_s3aq7.iloc[1] == 2
    assert set(rows) == {'OnRoster', 'SectionPresent', 'NG_s3aq7'}


def test_reject_unmatched_members_duplicates_and_dropped_source():
    x = _example()
    with pytest.raises(RuntimeError, match='both source sections'):
        employment_screens(x.drop(columns='_section_member'))
    with pytest.raises(RuntimeError, match='unique'):
        employment_screens(pd.concat([x, x]))
    with pytest.raises(RuntimeError, match='native roster'):
        employment_screens(x.assign(_native_member=pd.NA))


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Nigeria')
    rows = country.employment_screens()
    roster = country.household_roster()
    jobs = country.labor()
    return lambda: (country, rows, roster, jobs)


def _source(country, t, stem, fields):
    frame = country[t].sources.read(stem + '.dta', columns=['hhid', 'indiv', *fields])
    keyed = frame.assign(t=t, i=frame.hhid.map(format_id), pid=frame.indiv.map(format_id))
    keyed = keyed.set_index(['t', 'i', 'pid'])[fields]
    assert keyed.index.is_unique
    return id_walk(keyed, country.updated_ids, state='raw')


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', FORMS)
def test_each_question_and_presence_flag_against_both_native_sources(served, t):
    country, all_rows, roster, jobs = served()
    rows = all_rows.xs(t, level='t', drop_level=False)
    members = roster.xs(t, level='t', drop_level=False).index.reorder_levels(rows.index.names)
    slots = jobs.xs(t, level='t', drop_level=False)
    people = slots.index.droplevel('job').reorder_levels(rows.index.names)
    stem, prefix, suffixes = FORMS[t]
    questions = [prefix + q for q in suffixes.split()]
    section = _source(country, t, stem, questions)
    original = _source(country, t, 'sect1_' + stem.split('_')[-1], [])
    assert section.index.isin(original.index).all()
    assert section.index.is_unique and original.index.is_unique
    assert rows.index.is_unique and rows.index.get_level_values('v').notna().all()
    assert members.is_unique and members.isin(rows.index).all()
    assert rows.OnRoster.eq(rows.index.isin(members)).all()
    assert slots.index.is_unique and people.isin(rows.index[rows.SectionPresent]).all()

    # The source reader returns original numeric fields without the YAML
    # mappings or the screening hook. Check even the rows with no response.
    native_keys = rows.index.droplevel('v').reorder_levels(section.index.names)
    assert native_keys.is_unique and native_keys.isin(original.index).all()
    assert section.index.isin(native_keys).all()
    assert rows.SectionPresent.eq(native_keys.isin(section.index)).all()
    expected = section.add_prefix('NG_').reindex(native_keys)
    actual = rows.filter(regex='^NG_').droplevel('v').reorder_levels(section.index.names)
    assert actual.drop(columns=expected.columns).isna().all().all()
    for name in expected:
        equal = actual[name].astype('Int64').equals(expected[name].astype('Int64'))
        assert equal, name
    blank = section.isna().all(axis=1).sum()
    assert (len(original), len(members), len(section), blank, len(slots)) == COUNTS[t]
    assert (~rows.OnRoster).sum() == int(t == '2012Q3')
    assert (rows.OnRoster | rows.SectionPresent).all()
    if t == '2012Q3':
        assert rows.index[~rows.OnRoster].isin(people).all()
        assert rows.NG_s3aq3.isna().all()  # Respondent ID at planting.


@pytest.mark.requires_s3
def test_visit_subset_cache_and_feature(served):
    country, rows, _, _ = served()
    assert rows.index.names == ['i', 't', 'v', 'pid']
    assert set(rows.index.get_level_values('t')) == set(FORMS)
    assert len(rows) == 287631
    assert rows.OnRoster.sum() == 287630 and (~rows.SectionPresent).sum() == 27127
    flags = {'OnRoster', 'SectionPresent'}
    names = {'NG_' + prefix + q for _, prefix, qs in FORMS.values() for q in qs.split()}
    assert set(rows) == flags | names
    assert all(str(rows[c].dtype) == 'boolean' and rows[c].notna().all() for c in flags)
    assert all(pd.api.types.is_integer_dtype(rows[c]) for c in names)
    # A selected wave carries optional fields from its physical folder
    # (#1742). Even a repeated visit must omit other folders' questions.
    times = ['2012Q3', '2016Q1', '2023Q3']
    subset = country.employment_screens(waves=times)
    expected = rows.loc[rows.index.get_level_values('t').isin(times)]
    waves = {FORMS[t][0][-2:] for t in times}
    wanted = {'NG_' + prefix + q for stem, prefix, qs in FORMS.values()
              if stem[-2:] in waves for q in qs.split()}
    assert set(subset) == wanted | flags
    assert expected.drop(columns=subset.columns).isna().all().all()
    same = subset.sort_index().equals(expected[subset.columns].sort_index())
    assert same
    pooled = ll.Feature('employment_screens')(['Nigeria'])
    assert pooled.index.names == ['country', 't', 'v', 'i', 'pid']
    assert len(pooled) == len(rows)
    nigeria = pooled.xs('Nigeria', level='country').reorder_levels(rows.index.names)
    same = nigeria.sort_index().equals(rows.sort_index())
    assert same


@pytest.mark.requires_s3
def test_keep_separate_gates_including_disagreements(served):
    _, rows, _, jobs = served()
    planting = rows.xs('2015Q3', level='t')
    assert (planting.NG_s3q4.eq(1) & planting.NG_s3q12b1.eq(2)).sum() == 8
    assert (planting.NG_s3q4.eq(2) & planting.NG_s3q12b1.eq(1)).sum() == 1
    assert planting.NG_s3q42.isna().all()
    harvest = rows.xs('2016Q1', level='t')
    assert (harvest.NG_s3q41.eq(1) & harvest.NG_s3q42.isna()).sum() == 1369
    asked = harvest.loc[harvest.NG_s3q41.eq(2), 'NG_s3q42']
    assert (asked.eq(1).sum(), asked.eq(2).sum(), asked.isna().sum()) == (94, 21705, 12)
    annual = jobs.xs(('2016Q1', 'annual'), level=['t', 'job'])
    assert harvest.loc[harvest.NG_s3q42.eq(1)].index.isin(
        annual.index.reorder_levels(harvest.index.names)).all()

    # In W4 the harvest interviewer check includes trainees. Planting omits them.
    for t, count, check in [('2018Q3', 328, 2), ('2019Q1', 433, 1)]:
        wave = rows.xs(t, level='t')
        work = wave[['NG_s3q4', 'NG_s3q5', 'NG_s3q6']].eq(1).any(axis=1)
        training_only = wave.NG_s3q7a.isin([1, 2]) & ~work
        assert wave.loc[training_only, 'NG_s3q7'].eq(check).sum() == count

    fifth = rows.loc[rows.index.get_level_values('t').isin(['2023Q3', '2024Q1'])]
    away = fifth.NG_s4aq22a.eq(1) | fifth.NG_s4aq22b.eq(1)
    assert (fifth.NG_s4aq21.eq(1) & away & fifth.NG_s4aq42.notna()).sum() == 243
    assert (fifth.NG_s4aq42.eq(3) & fifth.NG_s4aq53.eq(1)).sum() == 182
    assert (fifth.NG_s4aq42.eq(4) & fifth.NG_s4aq53.eq(2)).sum() == 55
