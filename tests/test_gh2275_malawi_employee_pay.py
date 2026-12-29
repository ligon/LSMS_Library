"""Malawi Section E. Keep the employer, pay, period and evidence on one job."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Malawi._ import malawi_employee_pay as pay
from lsms_library.currency import is_monetary_table


def _form(wave, *answers):
    block = ll.Country('Malawi', preload_panel_ids=False)[wave].resources['labor']
    index = pd.MultiIndex.from_product(
        [[wave], ['test'], range(len(answers))], names=['t', 'i', 'pid'])
    assert all(set(row) <= set(block['myvars']) for row in answers)
    return pd.DataFrame(answers, index=index, columns=list(block['myvars']))


def test_2013_uses_respondent_answer_even_when_the_check_disagrees():
    data = _form('2013-14', {'e06_4': 1, 'e18': 2}, {'e06_4': 1},
                 {'e06_4': 2}, {'e19b': 8}, {'e32': 1, 'e39': 0})
    out = pay.labor(data)
    assert out.index.get_level_values('pid').tolist() == [0, 1, 3, 4]
    assert out.JobScreenConflict.tolist() == [True, True, False, False]
    assert out.EarningsResponse.tolist() == ['not-asked', 'no-answer', 'no-answer', 'zero']
    assert out.EmploymentStatus.isna().tolist() == [False, False, True, False]
    assert out.JobScreenCheck.iloc[0] == 'No'
    assert out.JobScreen.iloc[0] == 'Yes'


@pytest.mark.parametrize('wave,label', [
    ('2019-20', 'Federal government'), ('2024-25', 'Central government')])
def test_two_jobs_have_separate_periods_and_employers(monkeypatch, wave, label):
    monkeypatch.setattr(pay, '_DROP_REFRESH', lambda x: x)
    data = _form(wave, dict(e06_4=2, e21=9, e25=50, e26a=3, e26b=3,
                            e27=9999, e28a=2, e28b=4, e29=1, e32=1,
                            e35=3, e39=100, e40a='1', e40b=5, e41='.', e43=2))
    out = pay.labor(data)
    assert out.index.get_level_values('job').tolist() == ['main_12m', 'secondary_12m']
    assert out.EmployerType.tolist() == [label, 'Government']
    assert out.Earnings.tolist() == [50, 100]
    assert out.EarningsCount.tolist() == [3, 1]
    assert out.EarningsUnit.tolist() == ['Day', 'Month']
    assert out.JobScreenConflict.tolist() == [True, False]
    assert out.Apprentice.tolist() == [True, False]
    assert out.OtherPay.iloc[0] == 9999 and out.OtherPayCount.iloc[0] == 2
    assert out.OtherPayUnit.iloc[0] == 'Week' and pd.isna(out.OtherPay.iloc[1])
    assert out.Currency.eq('MWK').all() and not is_monetary_table('labor')


def test_early_duration_and_employer_rules():
    data = _form('2004-05', {'e18': 1, 'e21': 6, 'e25': 9, 'e26a': 0, 'e26b': 5},
                 {'e21': 7, 'e25': 0, 'e26a': 2}, {'e21': 8, 'e26a': 50, 'e26b': 3},
                 {'e22a': 2, 'e26a': 13, 'e26b': 5}, {'e28b': 4})
    out = pay.labor(data)
    assert len(out) == 4 and 'Apprentice' not in out
    assert out.EmployerType.tolist()[:3] == [
        'Other', 'Church or religious organization', 'Political party']
    assert out.EarningsCount.tolist() == [0, 2, 50, 13]
    assert out.EarningsPeriodIssue.tolist() == ['nonpositive', 'incomplete', 'over-31', 'over-year']
    assert pd.isna(out.EmploymentStatus.iloc[3])


def test_duplicate_person_and_invalid_pay_fail_closed():
    data = _form('2010-11', {'e18': 1, 'e25': -2})
    with pytest.raises(pay.MalawiLaborError):
        pay.labor(data)
    with pytest.raises(pay.MalawiLaborError):
        pay.labor(pd.concat([data, data]))
    with pytest.raises(pay.MalawiLaborError):
        pay.labor(data.drop(columns='e25'))
