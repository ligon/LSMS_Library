"""Reconcile every W1–3 Nigerian job with the source, without printing member IDs."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Nigeria._.nigeria_employee_pay import (
    ANNUAL_STATUS_KEY, derive_w3_annual_status, labor_inputs,
)
from lsms_library.local_tools import format_id, get_dataframe, id_walk


pytestmark = pytest.mark.requires_s3
# Visit, release, prefix, outside-work screen and main/second question suffixes.
# Each slot is route, employer, apprentice, receipt, no-pay reason, pay and unit,
# extra gate, amount and unit, coded occupation, industry, months, weeks and hours.
W3 = (
    '12b1 15 15b1 - - 21a 21b 23 24a 24b 13b 14 16 17 18',
    '25 28 28b1 - - 34a 34b 36 37a 37b 26b 27 29 30 31',
)
SOURCES = {
    '2010Q3': ('Post Planting Wave 1/Household/sect3_plantingw1', 's3q', '4',
               '7 15 - 19 20 21a 21b 22 23a 23b 13 14 16 17 18',
               '24 27 - 31 32 33a 33b 34 35a 35b 25 26 28 29 30'),
    '2011Q1': ('Post Harvest Wave 1/Household/sect3a_harvestw1', 's3aq', '1',
               '4 12 - 16 17 18a 18b 19 20a 20b 10 11 13 14 15',
               '21 24 - 28 29 30a 30b 31 32a 32b 22 23 25 26 27'),
    '2012Q3': ('Post Planting Wave 2/Household/sect3a_plantingw2', 's3aq', '4',
               '7 15 - 19 20 21a 21b 23 24a 24b 13b 14 16 17 18',
               '25 28 - 32 33 34a 34b 36 37a 37b 26b 27 29 30 31'),
    '2013Q1': ('Post Harvest Wave 2/Household/sect3a_harvestw2', 's3aq', '1',
               '4 12a - 16 17 18a1 18a2 19 20a 20b 10b 11 13 14 15',
               '21 24a - 28 29 30a1 30a2 31 32a 32b 22b 23 25 26 27'),
    '2015Q3': ('sect3_plantingw3', 's3q', '4', *W3),
    '2016Q1': ('sect3_harvestw3', 's3q', '4', *W3),
}
# All people, main slots, second slots, all primary amounts, all extras,
# wage amounts including expected, zero wages, positive with periods,
# additional wage amounts, explicit first payments awaited.
COUNTS = {
    '2010Q3': (23284, 12458, 2342, 5305, 386, 1342, 7, 1326, 232, 6),
    '2011Q1': (23261, 10544, 1942, 5073, 323, 1397, 2, 1393, 220, 7),
    '2012Q3': (26529, 11047, 2050, 4498, 328, 1278, 1, 1272, 234, 0),
    '2013Q1': (27272, 9748, 1815, 5009, 341, 1274, 3, 1265, 262, 3),
    '2015Q3': (26735, 1213, 40, 1244, 218, 1244, 0, 1241, 218, 0),
    '2016Q1': (26176, 1309, 18, 1272, 216, 1272, 0, 1271, 216, 0),
}
UNITS = dict(enumerate(['Hour', 'Day', 'Week', 'Fortnight', 'Month', 'Quarter',
                        'Half Year', 'Year'], 1))
FLAGS = {'Yes': 1, 'No': 2}


@pytest.fixture(scope='module')
def served():
    c = ll.Country('Nigeria')
    jobs = c.labor()
    return lambda: (c, jobs)


def _same(left, right, dtype='Float64'):
    return (left.reset_index(drop=True).astype(dtype)
            .equals(right.reset_index(drop=True).astype(dtype)))


def _source(c, t):
    stem, prefix, outside, *slots = SOURCES[t]
    columns = [prefix + q for q in [outside, *' '.join(slots).split()] if q != '-']
    if t == '2016Q1':
        columns += ['s3q' + q for q in '41 42 43b 44b 45 46 47 48 49a 49b'.split()]
    source = get_dataframe(c[t].file_path / 'Data' / (stem + '.dta'),
                           columns=['hhid', 'indiv', *columns],
                           convert_categoricals=False, missing_codes=False)
    indexed = source.assign(t=t, i=source.hhid.map(format_id),
                            pid=source.indiv.map(format_id)).set_index(['t', 'i', 'pid'])
    answers = labor_inputs(t)
    same = answers.index.is_unique and answers.index.tolist() == indexed.index.tolist()
    assert same
    assert set(answers) == set(columns)
    for name in columns:
        assert _same(answers[name], indexed[name]), name
    return id_walk(indexed[columns], c.updated_ids, state='raw').sort_index()


def _component(rows, component, role, value, unit, screen=None):
    assert _same(rows[component], value.where(role))
    assert _same(rows[component + 'UnitCode'], unit.where(role))
    assert _same(rows[component + 'Unit'], unit.map(UNITS).where(role), 'string')
    assert _same(rows[component + 'Count'], pd.Series(1, index=value.index)
                 .where(role & unit.notna()))
    response = pd.Series('not-asked', index=role.index)
    response.loc[role] = 'no-answer'
    if screen is not None:
        assert _same(rows[component + 'Screen'].map(FLAGS), screen.where(role))
        response.loc[screen.eq(2)] = 'not-asked'
    response.loc[role & value.gt(0)] = 'amount'
    response.loc[role & value.eq(0)] = 'zero'
    assert _same(rows[component + 'Response'], response, 'string')


def _check_job(raw, rows, t, slot, questions):
    _, prefix, outside, *_ = SOURCES[t]
    values = [raw[prefix + q] if q != '-' else pd.Series(float('nan'), index=raw.index)
              for q in questions.split()]
    route, employer, apprentice, receipt, reason, amount, unit, extra, benefit, span, *details = values
    old = t < '2015Q3'
    # A general work screen by itself and a lone No to the extra question
    # are not evidence of the main job. Retain amounts even after No.
    fields = [employer, apprentice, receipt, reason, amount, unit, benefit, span, *details]
    keep = pd.concat(fields, axis=1).notna().any(axis=1) | extra.eq(1)
    if not old or slot == 'second':
        keep |= route.eq(1)
    got = rows.xs(slot, level='job').droplevel('v').reorder_levels(raw.index.names).sort_index()
    same = got.index.is_unique and got.index.tolist() == raw.index[keep].tolist()
    assert same
    assert _same(got.JobScreen.map(FLAGS), route[keep])
    assert _same(got.WageWorkLast7Days.map({True: 1, False: 2}), raw[prefix + outside][keep])
    assert _same(got.EmployerTypeCode, employer[keep])
    assert _same(got.Apprentice.map({True: 1, False: 2}), apprentice[keep])
    assert got.EmploymentStatusCode.isna().all()
    if old:
        assert _same(got.PayScreen.map(FLAGS), receipt[keep])
        assert _same(got.NoPayReasonCode, reason[keep])
        upper = 8 if t == '2013Q1' or (t == '2011Q1' and slot == 'main') else 9
        named = employer.between(1, upper)
        waiting = named & receipt.eq(2) & reason.eq(1) & amount.notna()
        wage = named & receipt.eq(1) & ~reason.isin([2, 3]) | waiting
        non = (employer.eq(upper + 1) | (employer.eq(10) & (t == '2013Q1'))
               | reason.isin([2, 3]))
        assert _same(got.ExpectedPay, waiting.where(waiting)[keep], 'boolean')
        assert _same(got.EarningsBasis.eq('expected first payment'), waiting[keep], 'boolean')
    else:
        wage = pd.Series(True, index=raw.index)
        non = ~wage
    for name, other, role in [('Earnings', 'OtherPay', wage),
                              ('NonEmployeePay', 'NonEmployeeOtherPay', non),
                              ('UnclassifiedPay', 'UnclassifiedOtherPay', ~wage & ~non)]:
        _component(got, name, role[keep], amount[keep], unit[keep])
        _component(got, other, role[keep], benefit[keep], span[keep], extra[keep])
    assert got.InKindPay.isna().all() and got.InKindPayResponse.eq('not-asked').all()


@pytest.mark.parametrize('t', SOURCES)
def test_original_fields_and_payment_periods_by_job(served, t):
    country, table = served()
    source = _source(country, t)
    visit = table.loc[table.index.get_level_values('t') == t]
    weekly = visit.loc[visit.index.get_level_values('job').isin(['main', 'second'])]
    assert weekly.index.is_unique
    for slot, questions in zip(('main', 'second'), SOURCES[t][3:]):
        _check_job(source, weekly, t, slot, questions)
    jobs = weekly.index.get_level_values('job')
    primary = ['Earnings', 'NonEmployeePay', 'UnclassifiedPay']
    additional = ['OtherPay', 'NonEmployeeOtherPay', 'UnclassifiedOtherPay']
    counts = (len(source), sum(jobs == 'main'), sum(jobs == 'second'),
              int(weekly[primary].count().sum()), int(weekly[additional].count().sum()),
              weekly.Earnings.count(), weekly.Earnings.eq(0).sum(),
              (weekly.Earnings.gt(0) & weekly.EarningsUnit.notna()).sum(),
              weekly.OtherPay.count(), weekly.ExpectedPay.sum())
    assert counts == COUNTS[t]
    assert weekly.Currency.eq('NGN').sum() == len(weekly)
    assert weekly[primary].notna().sum(axis=1).le(1).all()
    assert weekly[additional].notna().sum(axis=1).le(1).all()
    same = country.labor(waves=[t]).equals(visit)
    assert same


def test_both_gates_and_nonwage_roles(served):
    _, table = served()
    first = table.loc[table.index.get_level_values('t').isin(list(SOURCES)[:4])]
    assert len(first) == 51946
    assert first.Earnings.count() == 5291 and first.OtherPay.count() == 948
    assert first.NonEmployeePay.count() == 14279 and first.NonEmployeeOtherPay.count() == 391
    assert first.UnclassifiedPay.count() == 315 and first.UnclassifiedOtherPay.count() == 39
    assert first.EarningsResponse.eq('no-answer').sum() == 59
    assert (first.OtherPay.notna() & first.Earnings.isna()).sum() == 11
    assert (first.Earnings.isna() & first.EarningsUnit.notna()).sum() == 11
    assert (first.Earnings.gt(0) & first.EarningsUnit.isna()).sum() == 22
    assert first.Earnings.eq(0).sum() == 13
    assert (first.Earnings.notna() & first.NoPayReasonCode.eq(6)).sum() == 4
    assert (first.OtherPay.notna() & first.OtherPayScreen.isna()).sum() == 3
    pairs = first[['Earnings', 'EarningsUnit', 'OtherPay', 'OtherPayUnit']].notna().all(axis=1)
    assert pairs.sum() == 923
    assert (pairs & first.EarningsUnit.ne(first.OtherPayUnit)).sum() == 552
    assert first.ExpectedPay.notna().sum() == first.ExpectedPay.sum() == 16
    waiting = first.loc[first.ExpectedPay.eq(True)]
    assert waiting.Earnings.gt(0).sum() == waiting.EarningsUnit.notna().sum() == 16
    assert waiting.PayScreen.eq('No').sum() == waiting.NoPayReasonCode.eq(1).sum() == 16
    assert waiting.index.get_level_values('job').unique().tolist() == ['main']
    assert waiting.OtherPay.count() == 1
    primary = first[['Earnings', 'NonEmployeePay', 'UnclassifiedPay']].notna().any(axis=1)
    assert primary.sum() == 19885
    assert (primary & first.PayScreen.eq('No')).sum() == 92
    assert (primary & first.PayScreen.isna()).sum() == 28
    assert (~primary & first.PayScreen.eq('Yes')).sum() == 214
    assert (first.EmployerType.eq('Self-employed') & primary).sum() == 14168
    assert (first.EmployerType.eq('Household member') & primary).sum() == 107
    assert (first.EmployerType.eq('Other') & primary).sum() == 204
    assert (first.EmployerType.eq('Other') & first.PayScreen.eq('Yes') & primary).sum() == 201
    assert (first.EmployerTypeCode.isna() & primary).sum() == 109
    assert first.EmployerTypeCode.eq(12).sum() == first.NoPayReasonCode.eq(0).sum() == 1
    assert first.loc[first.EmployerTypeCode.eq(12), 'EmployerType'].isna().all()
    assert first.loc[first.NoPayReasonCode.eq(0), 'NoPayReason'].isna().all()
    assert first.Apprentice.isna().all()
    # Six primary amounts from named external employers still fail the
    # pay test. Two say Yes but also name unpaid family work.
    ext = first.EmployerType.notna() & ~first.EmployerType.isin(
        ['Other', 'Self-employed', 'Household member'])
    outside = first.loc[ext & primary & first.Earnings.isna()]
    assert len(outside) == 6
    assert outside.PayScreen.eq('No').sum() == outside.PayScreen.isna().sum() == 2
    assert outside.PayClassification.eq('unpaid reason after Yes').sum() == 2
    assert first.loc[first.Earnings.notna(), 'PayScreen'].isna().sum() == 0
    assert first.loc[first.Earnings.notna(), 'EmploymentStatus'].eq('employee').sum() == 5291
    assert first.loc[first.UnclassifiedPay.notna(), 'EmploymentStatus'].isna().all()
    assert first.loc[first.NonEmployeePay.notna(), 'EmploymentStatus'].isin(
        ['self-employed', 'unpaid family worker', 'apprenticeship or unpaid traineeship',
         'household member']).sum() == 14279


def test_four_weekly_amounts_without_screen_or_employer(served):
    _, table = served()
    weekly = table.loc[table.index.get_level_values('t').isin(['2015Q3', '2016Q1'])
                       & table.index.get_level_values('job').isin(['main', 'second'])]
    assert len(weekly) == 2580 and weekly.Earnings.count() == 2516
    assert weekly.OtherPay.count() == 434
    sparse = weekly.loc[weekly.Earnings.notna() & weekly.JobScreen.isna()]
    assert len(sparse) == 4
    assert sparse.index.get_level_values('t').unique().tolist() == ['2015Q3']
    assert sparse.PayClassification.eq('missing job screen and employer').sum() == 4
    assert sparse[['EmployerTypeCode', 'EmploymentStatus', 'Apprentice']].isna().all().all()
    assert sparse.Earnings.gt(0).sum() == sparse.EarningsUnit.notna().sum() == 4
    assert sparse.WageWorkLast7Days.eq(False).sum() == 4
    assert (weekly.Apprentice & weekly.Earnings.notna()).sum() == 118
    assert (weekly.OtherPay.notna() & weekly.Earnings.isna()).sum() == 14
    assert (weekly.OtherPayUnit.notna() & weekly.EarningsUnit.notna()
            & weekly.OtherPayUnit.ne(weekly.EarningsUnit)).sum() == 273


def test_weekly_conflicting_write_ins_have_their_own_flag(served):
    _, table = served()
    weekly = table.loc[table.index.get_level_values('t').isin(['2015Q3', '2016Q1'])
                       & table.index.get_level_values('job').isin(['main', 'second'])]
    other = weekly.loc[weekly.EmployerTypeCode.eq(11)]
    assert len(other) == 34 and other.EmployerConflict.notna().sum() == 32
    flagged = other.loc[other.EmployerConflict.eq(True)]
    assert flagged.groupby(level=['t', 'job'], observed=True).size().to_dict() == {
        ('2015Q3', 'main'): 2, ('2015Q3', 'second'): 6, ('2016Q1', 'second'): 1,
    }
    assert flagged.PayClassification.eq('self-employment write-in').sum() == 8
    assert flagged.PayClassification.eq('possible self-employment write-in').sum() == 1
    assert flagged.Earnings.gt(0).sum() == 9 and flagged.EarningsUnit.notna().sum() == 8
    assert flagged.Apprentice.sum() == 1 and flagged.WageWorkLast7Days.sum() == 9
    assert flagged.EmploymentStatus.isna().all() and flagged.Derivation.isna().all()
    assert weekly.EmploymentStatus.isna().sum() == 13
    assert weekly.EmploymentStatusInferred.isna().all()
    assert weekly.loc[weekly.EmployerTypeCode.eq(9), 'EmployerType'].eq(
        'Religious organization').sum() == 68


def test_annual_block_has_its_own_gate_and_employer_dictionary(served):
    country, table = served()
    raw = _source(country, '2016Q1')
    yes = raw.s3q42.eq(1)
    assert yes.sum() == 94 and (yes & raw.s3q41.eq(2)).sum() == 94
    assert (yes & (raw.s3q12b1.eq(1) | raw.s3q25.eq(1))).sum() == 0
    assert raw.loc[~yes, ['s3q48', 's3q49a', 's3q49b']].isna().all().all()
    got = table.xs('annual', level='job').droplevel('v').reorder_levels(raw.index.names)
    got = got.sort_index()
    selected = raw.loc[yes]
    same = got.index.is_unique and got.index.tolist() == selected.index.tolist()
    assert same
    assert got.JobScreen.eq('Yes').sum() == got.WageWorkLast7Days.eq(False).sum() == 94
    assert _same(got.EmployerTypeCode, selected.s3q48)
    assert _same(got.EmployerConflict, selected.s3q48.ge(4).where(selected.s3q48.notna()),
                 'boolean')
    assert got.EmployerConflict.sum() == 76
    external = selected.s3q48.between(1, 8)
    disputed = selected.s3q48.eq(9)
    religious = selected.s3q43b.isin([2460, 3470])
    employee = external | (disputed & religious)
    own = disputed & ~religious
    for name, role in [('Earnings', employee), ('NonEmployeePay', own),
                       ('UnclassifiedPay', selected.s3q48.isna())]:
        _component(got, name, role, selected.s3q49a, selected.s3q49b)
    assert got.EmploymentStatus.eq('employee').sum() == 81
    assert got.Earnings.gt(0).sum() == got.EarningsUnit.notna().sum() == 80
    assert got.EmploymentStatus.eq('self-employed').sum() == 10
    assert got.NonEmployeePay.gt(0).sum() == got.NonEmployeePayUnit.notna().sum() == 9
    assert got.EarningsBasis.eq('last or expected payment').sum() == 94
    for name in ['OtherPay', 'NonEmployeeOtherPay', 'UnclassifiedOtherPay', 'InKindPay']:
        assert got[name].isna().all() and got[name + 'Response'].eq('not-asked').all()
    assert got.EmployerTypeCode.isna().sum() == 3
    assert got.EmploymentStatus.isna().sum() == 3
    assert got.UnclassifiedPayResponse.eq('no-answer').sum() == 3
    for code, count, form, release in [
        (4, 63, 'Private sector, including paid apprentices', 'Parastatal'),
        (7, 1, 'International organization or diplomatic mission', 'Cooperative'),
        (8, 1, 'Religious organization', 'International organization or diplomatic mission'),
        (9, 11, 'Self-employed', 'Religious organization'),
    ]:
        group = got.loc[got.EmployerTypeCode.eq(code)]
        assert len(group) == group.EmployerType.eq(form).sum() == count
        assert group.EmployerTypeInFile.eq(release).sum() == count
    ambiguous = got.loc[got.EmployerTypeCode.eq(9)]
    assert ambiguous.EmploymentStatusInferred.sum() == ambiguous.EmployerConflict.sum() == 11
    assert ambiguous.PayClassification.eq('religious employer inferred from occupation').sum() == 1
    assert ambiguous.PayClassification.eq('self-employment inferred from annual form').sum() == 10
    assert ambiguous.NonEmployeePayResponse.eq('amount').sum() == 9
    assert ambiguous.EarningsResponse.eq('zero').sum() == 1
    assert ambiguous.NonEmployeePayResponse.eq('zero').sum() == 1
    assert ambiguous.UnclassifiedPay.isna().all()
    assert ambiguous.EarningsUnit.isna().all()
    assert ambiguous.NonEmployeePayUnit.isna().sum() == 2


def test_replay_inferred_annual_status_from_numeric_source_answers(served):
    country, table = served()
    key = ANNUAL_STATUS_KEY
    raw = country.derivation_inputs(key)
    assert set(raw) == {'s3q42', 's3q43b', 's3q48', 's3q49a', 's3q49b'}
    assert raw.index.is_unique and len(raw) == 11
    assert len(table) == 74560 and table.Derivation.notna().sum() == 11
    assert table.EmploymentStatusInferred.notna().sum() == 11
    marked = table.loc[table.Derivation.eq(key)].droplevel('v').reorder_levels(raw.index.names)
    assert len(marked) == 11 and marked.index.isin(raw.index).all()
    answers = raw.reindex(marked.index)
    status = derive_w3_annual_status(answers.s3q42, answers.s3q43b, answers.s3q48)
    assert _same(marked.EmploymentStatus, status, 'string')
    assert _same(marked.Earnings.fillna(marked.NonEmployeePay), answers.s3q49a)
    assert _same(marked.EarningsUnitCode.fillna(marked.NonEmployeePayUnitCode), answers.s3q49b)
    assert raw.equals(country.derivation_inputs(key, wave='2015-16'))
    assert raw.equals(country.derivation_inputs(key, wave='2016Q1'))
    for frame, count in [(table, 11), (ll.Feature('labor')(['Nigeria']), 11),
                         (country.labor(waves=['2016Q1']), 11),
                         (country.labor(waves=['2015Q3']), 0)]:
        summary = frame.attrs['derivations']['Nigeria'][key]
        assert summary['rows'] == count and summary['columns'] == ['EmploymentStatus']
