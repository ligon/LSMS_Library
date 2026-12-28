"""Check each Nigerian payment against its job and visit without printing keys."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Nigeria._.nigeria_employee_pay import labor_inputs
from lsms_library.local_tools import id_walk


# People, jobs, positive wages with period, zero, blank, additional wage
# payments, and original No / blank job or employee checks on all people.
ROUNDS = {
    '2018Q3': (27607, 1424, 1418, 4, 2, 172, 22455, 3728),
    '2019Q1': (26557, 1525, 1520, 4, 1, 266, 21776, 3256),
    '2023Q3': (27421, 9219, 1338, 110, 0, 326, 23184, 2789),
    '2024Q1': (25662, 7772, 1424, 75, 0, 237, 21683, 2480),
}


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Nigeria')
    table = country.labor()
    return lambda: (country, table)


def _same(data, source):
    return (data.reset_index(drop=True).astype('Float64')
            .equals(source.reset_index(drop=True).astype('Float64')))


@pytest.mark.requires_s3
@pytest.mark.parametrize('t', ROUNDS)
def test_source_answers_by_visit(served, t):
    country, table = served()
    rows, jobs, paid, zero, blank, extra, no, missing = ROUNDS[t]
    all_members = id_walk(labor_inputs(t), country.updated_ids, state='raw')
    w5 = t in ('2023Q3', '2024Q1')
    screen = 's4aq51' if w5 else 's3q12b1'
    assert len(all_members) == rows and all_members.index.is_unique
    assert int(all_members[screen].eq(2).sum()) == no
    assert int(all_members[screen].isna().sum()) == missing
    keep = all_members.s4aq42.notna() if w5 else all_members.s3q12b1.eq(1)
    native = all_members.loc[keep].sort_index()
    served_t = table.loc[table.index.get_level_values('t') == t]
    got = served_t.droplevel(['v', 'job']).reorder_levels(native.index.names).sort_index()
    same = got.index.is_unique and got.index.tolist() == native.index.tolist()
    assert same
    flag = {'Yes': 1, 'No': 2}
    assert _same(got.JobScreen.map(flag), native[screen])
    assert _same(got.WageWorkLast7Days.map({True: 1, False: 2}), native.s4aq4 if w5 else native.s3q4)
    assert _same(got.EmployerTypeCode, native.s4aq52 if w5 else native.s3q15)
    assert _same(got.Apprentice.map({True: 1, False: 2}), native.s4aq53 if w5 else native.s3q15b1)
    if w5:
        assert _same(got.EmploymentStatusCode, native.s4aq42)
        wage = native.s4aq42.isin([3, 4])
    else:
        assert got.EmploymentStatusCode.isna().all()
        wage = native.s3q12b1.eq(1)
    primary, unit = ('s4aq47', 's4aq47_tunit') if w5 else ('s3q21a', 's3q21b')
    other, span, gate = ('s4aq49a', 's4aq49b', 's4aq48') if w5 else ('s3q24a', 's3q24b', 's3q23')
    for column, active, amount, code in [
        ('Earnings', wage, primary, unit),
        ('NonEmployeePay', ~wage, primary, unit),
        ('InKindPay', wage & (t == '2018Q3'), other, span),
        ('OtherPay', wage & (t != '2018Q3'), other, span),
        ('NonEmployeeOtherPay', ~wage, other, span),
    ]:
        assert _same(got[column], native[amount].where(active))
        assert _same(got[column + 'UnitCode'], native[code].where(active))
        assert _same(got[column + 'Count'], pd.Series(1, index=native.index)
                     .where(active & native[code].notna()))
        if amount == other:
            assert _same(got[column + 'Screen'].map(flag), native[gate].where(active))
    counts = (len(got), int((got.Earnings.gt(0) & got.EarningsUnit.notna()).sum()),
              int(got.Earnings.eq(0).sum()), int(got.EarningsResponse.eq('no-answer').sum()),
              got.InKindPay.count() + got.OtherPay.count())
    assert counts == (jobs, paid, zero, blank, extra)


@pytest.mark.requires_s3
def test_period_labels_by_question_and_visit(served):
    _, table = served()
    for t, employees, others, label in [
        ('2023Q3', 50, 56, 'Quarter (4 months in file, 3 on form)'),
        ('2024Q1', 29, 26, 'Quarter'),
    ]:
        jobs = table.xs(t, level='t')
        for name, count in [('OtherPay', employees), ('NonEmployeeOtherPay', others)]:
            quarter = jobs.loc[jobs[name + 'UnitCode'].eq(6)]
            assert len(quarter) == count
            assert quarter[name + 'Unit'].eq(label).sum() == count
            assert quarter[name + 'Count'].eq(1).sum() == count
        for name in ('Earnings', 'NonEmployeePay'):
            primary = jobs.loc[jobs[name + 'UnitCode'].eq(6)]
            assert len(primary) > 0
            assert primary[name + 'Unit'].eq('Quarter').sum() == len(primary)


@pytest.mark.requires_s3
def test_wage_jobs_do_not_absorb_owner_or_family_pay(served):
    _, table = served()
    # This check is specific to the 2018–19 and 2023–24 main-job forms.
    # The earlier visits have different job slots and eligibility questions.
    table = table.loc[table.index.get_level_values('t').isin(ROUNDS)]
    assert len(table) == 19940 and table.index.is_unique
    assert table.index.names == ['i', 't', 'v', 'pid', 'job']
    assert all(table.index.get_level_values(k).notna().all() for k in table.index.names)
    assert set(table.index.get_level_values('job')) == {'main'}
    assert table.Currency.eq('NGN').sum() == len(table)
    assert table.EarningsResponse.value_counts().to_dict() == {
        'amount': 5700, 'zero': 193, 'no-answer': 3, 'not-asked': 14044,
    }
    assert table.InKindPayResponse.eq('no-answer').sum() == 3
    assert table.OtherPayResponse.eq('zero').sum() == 1
    assert table.NonEmployeePay.count() == 14044 and table.NonEmployeeOtherPay.count() == 494
    assert (table.NonEmployeePay.gt(0) & table.NonEmployeePayUnit.isna()).sum() == 1
    owner = table.EmploymentStatusCode.isin([1, 2, 5])
    assert table.WageWorkLast7Days[owner].sum() == 1043
    assert table.Earnings[owner].isna().all() and table.OtherPay[owner].isna().all()
    assert table.Apprentice[table.EmploymentStatusCode.eq(3)].sum() == 182
    assert (~table.Apprentice[table.EmploymentStatusCode.eq(4)]).sum() == 55
    assert table.EmployerTypeCode.eq(96).sum() == 22


@pytest.mark.requires_s3
def test_native_currency_repeated_reads_and_feature(served):
    country, table = served()
    with pytest.raises(TypeError, match='numeraire'):
        country.labor(numeraire='FX')
    same = ll.Country('Nigeria').labor().equals(table)
    assert same
    early = country.labor(waves=['2016Q1'])
    assert early.index.is_unique
    assert early.index.get_level_values('job').value_counts().to_dict() == {
        'main': 1309, 'second': 18, 'annual': 94,
    }
    weekly = early.loc[early.index.get_level_values('job') != 'annual']
    assert weekly.Earnings.count() == 1272 and weekly.OtherPay.count() == 216
    annual = early.xs('annual', level='job')
    assert annual.Earnings.gt(0).sum() == 80 and annual.Earnings.eq(0).sum() == 1
    assert annual.NonEmployeePay.count() == 10
    feature = ll.Feature('labor')
    for options in ({}, {'numeraire': 'FX'}):
        same = feature(['Nigeria'], **options).droplevel('country').equals(table)
        assert same
    for t in ROUNDS:
        subset = country.labor(waves=[t])
        expected = table.loc[table.index.get_level_values('t') == t]
        same = subset.equals(expected)
        assert same
