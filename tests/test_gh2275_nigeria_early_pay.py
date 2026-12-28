"""Nigeria early pay screens, per-job employer dictionaries and separate periods."""

import pandas as pd
import pytest

from lsms_library.countries.Nigeria._ import nigeria_employee_pay as pay


def _members(t, *rows):
    questions = 'occupation industry months weeks hours screen employer amount period extra benefit span'
    questions += ' apprentice' if t in ('2015Q3', '2016Q1') else ' receipt reason'
    cols = ['recent', *(slot + '_' + q for slot in ('main', 'second') for q in questions.split())]
    if t == '2016Q1':
        annual = 'check screen occupation industry months weeks hours employer amount period'
        cols += ['annual_' + q for q in annual.split()]
    index = pd.MultiIndex.from_tuples(
        [(t, 'home', str(n)) for n in range(len(rows))], names=['t', 'i', 'pid'])
    answers = pd.DataFrame(rows, columns=cols, index=index).astype('Int64')
    if t in ('2015Q3', '2016Q1'):
        for name in ('main_employer_text', 'second_employer_text'):
            answers[name] = pd.array([r.get(name) for r in rows], dtype='string')
    return answers


def test_first_payment_expected_only_when_an_amount_is_reported():
    external = dict(main_employer=2, main_receipt=2, main_reason=1)
    raw = _members(
        '2010Q3',
        dict(external, main_amount=70, main_period=2, main_extra=1, main_benefit=5, main_span=5),
        external, dict(external, main_reason=5, main_amount=80, main_period=4),
        dict(external, main_reason=6, main_receipt=1, main_amount=50),
        dict(main_employer=10, main_receipt=2, main_reason=1, main_amount=60),
    )
    jobs = pay.labor(raw)
    assert jobs.ExpectedPay.iloc[0] and jobs.ExpectedPay.iloc[1:].isna().all()
    assert jobs.Earnings.dropna().tolist() == [70, 50]
    assert jobs.EarningsBasis.iloc[0] == 'expected first payment'
    assert jobs.PayScreen.tolist() == ['No', 'No', 'No', 'Yes', 'No']
    assert jobs.NoPayReasonCode.tolist() == [1, 1, 5, 6, 1]
    assert jobs.NoPayReason.iloc[0] == 'Waiting for first payment'
    assert jobs.EarningsUnit.dropna().tolist() == ['Day']
    assert jobs.OtherPayUnit.dropna().tolist() == ['Month']
    assert jobs.UnclassifiedPay.dropna().tolist() == [80]
    assert jobs.UnclassifiedPayUnit.dropna().tolist() == ['Fortnight']
    assert jobs.NonEmployeePay.dropna().tolist() == [60]


def test_employer_codes_depend_on_the_visit_and_the_job():
    pairs = [
        dict(main_employer=n, main_amount=30, main_receipt=1,
             second_employer=n, second_receipt=1, second_amount=50)
        for n in (9, 10)
    ]
    first = pay.labor(_members('2011Q1', *pairs))
    assert first.EmployerType.tolist() == [
        'Self-employed', 'Other', 'Religious organization', 'Self-employed']
    assert first.Earnings.dropna().tolist() == [50]
    assert first.NonEmployeePay.dropna().tolist() == [30, 50]
    assert first.UnclassifiedPay.dropna().tolist() == [30]
    later = pay.labor(_members('2013Q1', *pairs))
    assert later.EmployerType.tolist() == ['Self-employed', 'Household member'] * 2
    assert later.Earnings.isna().all()
    assert later.NonEmployeePay.tolist() == [30, 30, 50, 50]


def test_preserve_no_blank_zero_and_unpaid_reasons():
    common = dict(main_employer=2, main_amount=0, main_period=2,
                  main_extra=2, main_benefit=4, main_span=3)
    result = pay.labor(_members(
        '2012Q3', dict(common, main_receipt=1), dict(common, main_receipt=2), common,
        dict(common, main_receipt=1, main_reason=2),
        dict(common, main_receipt=1, main_reason=3),
    ))
    assert result.EarningsResponse.tolist() == ['zero'] + ['not-asked'] * 4
    assert result.OtherPayResponse.iloc[0] == 'amount'
    assert result.OtherPayScreen.iloc[0] == 'No'
    assert result.UnclassifiedPay.dropna().tolist() == [0, 0]
    assert result.UnclassifiedOtherPay.dropna().tolist() == [4, 4]
    assert result.UnclassifiedOtherPayUnit.dropna().tolist() == ['Week', 'Week']
    assert result.NonEmployeePay.dropna().tolist() == [0, 0]
    assert result.NonEmployeeOtherPay.dropna().tolist() == [4, 4]
    assert result.PayClassification.tolist()[-2:] == ['unpaid reason after Yes'] * 2


def test_evidence_for_jobs_and_uncoded_answers():
    rows = pay.labor(_members(
        '2011Q1', {}, dict(recent=1, main_screen=1), dict(main_extra=2),
        dict(main_employer=12, main_reason=0), dict(main_period=4), dict(main_hours=2),
        dict(second_screen=1), dict(second_screen=2), dict(main_receipt=1, main_employer=7),
    ))
    assert len(rows) == 5 and rows.index.is_unique
    assert rows.index.get_level_values('job').tolist() == ['main'] * 4 + ['second']
    assert rows.EmployerTypeCode.iloc[0] == 12 and pd.isna(rows.EmployerType.iloc[0])
    assert rows.NoPayReasonCode.iloc[0] == 0 and pd.isna(rows.NoPayReason.iloc[0])
    assert rows.UnclassifiedPayUnit.iloc[1] == 'Fortnight'
    assert rows.UnclassifiedPayCount.iloc[1] == 1 and rows.UnclassifiedPay.isna().all()
    assert rows.EarningsResponse.iloc[3] == 'no-answer'
    assert rows.JobScreen.iloc[-1] == 'Yes' and pd.isna(rows.EmploymentStatus.iloc[-1])


def test_weekly_job_can_have_pay_without_known_status():
    rows = pay.labor(_members(
        '2015Q3', dict(recent=2, main_amount=23, main_period=2, main_hours=1),
        dict(main_screen=1, main_extra=1, main_benefit=10, main_span=3),
        dict(main_extra=2), dict(second_screen=1, second_apprentice=1, second_employer=9),
    ))
    assert rows.Earnings.dropna().tolist() == [23] and rows.EarningsUnit.iloc[0] == 'Day'
    assert rows.PayClassification.iloc[0] == 'missing job screen and employer'
    assert pd.isna(rows.EmploymentStatus.iloc[0]) and pd.isna(rows.JobScreen.iloc[0])
    assert not rows.WageWorkLast7Days.iloc[0]
    assert rows.EmploymentStatus.tolist()[1:] == ['employee', 'apprentice']
    assert rows.EarningsResponse.tolist() == ['amount', 'no-answer', 'no-answer']
    assert rows.OtherPay.dropna().tolist() == [10] and rows.OtherPayUnit.iloc[1] == 'Week'
    assert rows.EmployerType.iloc[-1] == 'Religious organization'
    assert rows.InKindPayResponse.eq('not-asked').all()


def test_weekly_write_in_flags_preserve_amount_and_ignore_personal_wording():
    weekly = dict(main_screen=1, main_employer=11, main_amount=46, main_period=4)
    raw = _members('2015Q3', *[dict(weekly, main_employer_text=text)
                               for text in ('SELF   EmployED', 'my own shop', 'Clerk', '')])
    jobs = pay.labor(raw)
    assert jobs.EmployerConflict.iloc[:3].tolist() == [True, True, False]
    assert pd.isna(jobs.EmployerConflict.iloc[-1])
    assert jobs.PayClassification.tolist()[:2] == [
        'self-employment write-in', 'possible self-employment write-in']
    assert jobs.Earnings.tolist() == [46] * 4 and jobs.EarningsUnit.eq('Fortnight').all()
    assert jobs.EmployerType.eq('Other').all()
    assert jobs.EmploymentStatus.isna().tolist() == [True, True, False, False]
    assert jobs.Derivation.isna().all()
    assert not any('text' in c.lower() for c in jobs)
    with pytest.raises(pay.NigeriaLaborError):
        pay.labor(raw.drop(columns=['main_employer_text']))
    with pytest.raises(pay.NigeriaLaborError):
        pay.labor(raw.drop(columns=['recent']))


def test_annual_code_nine_without_occupation_keeps_both_labels_and_no_status():
    common = dict(annual_screen=1, annual_check=2, annual_amount=56, annual_period=5)
    rows = pay.labor(_members(
        '2016Q1', dict(common, annual_employer=2), dict(common, annual_employer=4),
        dict(common, annual_employer=9), dict(annual_screen=1, annual_employer=9, annual_amount=0),
        dict(annual_screen=1), dict(annual_screen=2),
    ))
    assert rows.index.get_level_values('job').tolist() == ['annual'] * 5
    assert rows.EmployerConflict.iloc[:4].tolist() == [False, True, True, True]
    assert pd.isna(rows.EmployerConflict.iloc[-1])
    assert rows.EmployerType.iloc[1:3].tolist() == [
        'Private sector, including paid apprentices', 'Self-employed']
    assert rows.EmployerTypeInFile.iloc[1:3].tolist() == ['Parastatal', 'Religious organization']
    assert rows.EmploymentStatus.dropna().tolist() == ['employee'] * 2
    assert rows.Earnings.dropna().tolist() == [56, 56]
    assert rows.UnclassifiedPay.dropna().tolist() == [56, 0]
    assert rows.UnclassifiedPayUnit.dropna().tolist() == ['Month']
    assert rows.UnclassifiedPayResponse.tolist() == [
        'not-asked', 'not-asked', 'amount', 'zero', 'no-answer']
    assert rows.NonEmployeePay.isna().all()
    assert rows.UnclassifiedOtherPayResponse.eq('not-asked').all()
    assert rows.OtherPayResponse.eq('not-asked').all()
    with pytest.raises(pay.NigeriaLaborError):
        pay.labor(_members('2016Q1', dict(annual_screen=2, annual_amount=4)))


def test_annual_status_inference_uses_occupation_even_when_amounts_are_reversed():
    job = dict(annual_screen=1, annual_check=2, annual_employer=9)
    rows = pay.labor(_members(
        '2016Q1',
        dict(job, annual_occupation=2460, annual_amount=27, annual_period=4),
        dict(job, annual_occupation=3470, annual_amount=0),
        dict(job, annual_occupation=7231, annual_amount=0),
        dict(job, annual_occupation=7231, annual_amount=42, annual_period=1),
        dict(job, annual_occupation=2460, annual_employer=4, annual_amount=67, annual_period=2),
    ))
    assert rows.EmploymentStatus.tolist() == [
        'employee', 'employee', 'self-employed', 'self-employed', 'employee']
    assert rows.EmploymentStatusInferred.notna().tolist() == [True] * 4 + [False]
    assert rows.Derivation.dropna().tolist() == [pay.ANNUAL_STATUS_KEY] * 4
    assert rows.Earnings.dropna().tolist() == [27, 0, 67]
    assert rows.EarningsUnit.dropna().tolist() == ['Fortnight', 'Day']
    assert rows.NonEmployeePay.dropna().tolist() == [0, 42]
    assert rows.NonEmployeePayUnit.dropna().tolist() == ['Hour']
    assert rows.UnclassifiedPay.isna().all()
    with pytest.raises(KeyError):
        pay.inputs_w3_annual_status('2015Q3')


@pytest.mark.parametrize('bad', [
    dict(main_period=0), dict(main_reason=0), dict(second_employer=12),
    dict(second_amount=-2), dict(main_receipt=7), dict(second_span=9),
])
def test_codes_are_checked_against_their_own_question(bad):
    with pytest.raises(pay.NigeriaLaborError):
        pay.labor(_members('2010Q3', bad))
