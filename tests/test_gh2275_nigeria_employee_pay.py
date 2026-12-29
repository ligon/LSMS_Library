"""Synthetic Nigerian main jobs, including the two different Q49b labels."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Nigeria._ import nigeria_employee_pay as pay
from lsms_library.currency import currency_for, is_monetary_table


def _people(t, *records):
    fields = 'recent screen employer apprentice amount period extra benefit span'.split()
    if t in ('2023Q3', '2024Q1'):
        fields.append('status')
    index = pd.MultiIndex.from_tuples(
        [(t, 'home', str(n)) for n in range(len(records))], names=['t', 'i', 'pid'])
    return pd.DataFrame(records, index=index, columns=fields).astype('Int64')


def test_two_sections_and_two_paths_for_benefits():
    job = dict(screen=1, recent=1, apprentice=1, employer=6, amount=30, period=4,
               extra=1, benefit=0, span=1)
    rows = pay.labor(pd.concat([_people(t, job, dict(screen=2), {})
                                for t in ('2018Q3', '2019Q1')]))
    assert rows.index.names == ['t', 'i', 'pid', 'job']
    assert rows.index.get_level_values('t').tolist() == ['2018Q3', '2019Q1']
    assert rows.index.get_level_values('job').tolist() == ['main', 'main']
    assert rows.JobScreen.eq('Yes').all()
    assert rows.EmploymentStatusCode.isna().all()
    assert rows.EmploymentStatus.eq('apprentice').all()
    assert rows.EmployerType.eq('NGO').all()
    assert rows.EarningsBasis.eq('last or expected cash payment').all()
    assert rows.Earnings.eq(30).all() and rows.EarningsResponse.eq('amount').all()
    assert rows.EarningsCount.eq(1).all() and rows.EarningsUnit.eq('Fortnight').all()
    assert rows.InKindPayResponse.tolist() == ['zero', 'not-asked']
    assert rows.OtherPayResponse.tolist() == ['not-asked', 'zero']
    assert rows.InKindPayUnit.iloc[0] == rows.OtherPayUnit.iloc[1] == 'Hour'
    assert rows.InKindPay.isna().tolist() == [False, True]
    assert rows.OtherPay.isna().tolist() == [True, False]
    assert rows.NonEmployeePay.isna().all()


def test_unknown_payment_and_skipped_payment_remain_distinct():
    rows = pay.labor(_people('2018Q3', dict(screen=1, extra=1),
                              dict(screen=1, extra=2, amount=0), dict(screen=2), {}))
    assert rows.EarningsResponse.tolist() == ['no-answer', 'zero']
    assert rows.EarningsUnit.isna().all() and rows.EarningsCount.isna().all()
    assert rows.InKindPayResponse.tolist() == ['no-answer', 'not-asked']
    assert rows.InKindPayScreen.tolist() == ['Yes', 'No']
    assert rows.InKindPay.isna().all()


@pytest.mark.parametrize('t, quarter', [
    ('2023Q3', 'Quarter (4 months in file, 3 on form)'), ('2024Q1', 'Quarter'),
])
def test_status_comes_from_the_job_and_each_amount_has_its_own_unit(t, quarter):
    shared = dict(amount=10, period=6, extra=1, benefit=2, span=6)
    records = [dict(shared, status=k, screen=2, recent=1) for k in (1, 2, 5)]
    records += [dict(shared, status=3, screen=1, recent=2, apprentice=1, employer=6),
                dict(shared, status=4, screen=1, recent=2, apprentice=2, employer=96),
                dict(screen=2), {}]
    jobs = pay.labor(_people(t, *records))
    assert jobs.EmploymentStatusCode.tolist() == [1, 2, 5, 3, 4]
    others, wages = jobs.iloc[:3], jobs.iloc[3:]
    assert others.WageWorkLast7Days.all() and not wages.WageWorkLast7Days.any()
    assert others[['Earnings', 'OtherPay', 'EarningsCount', 'OtherPayUnit']].isna().all().all()
    assert others.EarningsResponse.eq('not-asked').all()
    assert others.NonEmployeePay.eq(10).all() and others.NonEmployeeOtherPay.eq(2).all()
    assert others.NonEmployeePayUnit.eq('Quarter').all()
    assert others.NonEmployeeOtherPayUnit.eq(quarter).all()
    assert wages.EmploymentStatus.tolist() == ['employee', 'apprentice or intern']
    assert wages.Apprentice.tolist() == [True, False]
    assert wages.EmployerType.tolist() == ['Farm', 'Other']
    assert wages.EarningsBasis.eq('usual or expected earnings').all()
    assert wages.EarningsUnit.eq('Quarter').all() and wages.OtherPayUnit.eq(quarter).all()
    assert wages.EarningsUnitCode.eq(6).all() and wages.OtherPayUnitCode.eq(6).all()
    assert wages.OtherPayResponse.eq('amount').all()
    assert wages[['NonEmployeePay', 'NonEmployeeOtherPay']].isna().all().all()
    assert jobs.Currency.eq(currency_for('Nigeria', t)).all()
    assert not is_monetary_table('labor')
    assert 'Nigeria' in ll.Feature('labor').countries


@pytest.mark.parametrize('change', [dict(period=9), dict(screen=3), dict(status=6),
                                    dict(amount=-1), dict(status=None)])
def test_unknown_code_or_payment_outside_recorded_jobs_raises(change):
    source = _people('2023Q3', dict(status=3, amount=1, period=2, screen=1) | change)
    with pytest.raises(pay.NigeriaLaborError):
        pay.labor(source)


def test_repeated_member_is_refused():
    people = _people('2018Q3', dict(screen=1, amount=1, period=1))
    with pytest.raises(pay.NigeriaLaborError):
        pay.labor(pd.concat([people, people]))
