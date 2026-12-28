"""Salary belongs to a job and its pay period in EHCVM sections 4B and 4C."""

import pandas as pd
import pytest

from lsms_library import missing_codes
from lsms_library.ehcvm_employee_pay import EHCVMJobError, labor


def _people(wave='2021-22'):
    df = pd.DataFrame({
        't': wave, 'v': 'a', 'i': 'h', 'pid': list('abcdef'),
        'main_phase': [1, 1, 1, 2, 2, None],
        'main_hours': [30, None, 10, None, 8, None],
        'main_status': [6, 8, None, 1, None, None],
        'main_period': [2, 1, None, None, None, None],
        'main_salary': [4000, 0, None, 0, 2000, None],
        'secondary_screen': [1, 1, 2, None, None, None],
        'secondary_status': [10, None, None, None, None, 3],
        'secondary_period': [None, None, None, None, None, 3],
        'secondary_salary': [None, None, None, None, None, 1500],
    })
    if wave == '2021-22':
        df['secondary_phase'] = [1, None, None, None, None, 2]
    return df.set_index(['t', 'v', 'i', 'pid'])


@pytest.mark.parametrize('wave', ['2018-19', '2021-22'])
def test_two_jobs_hours_alone_and_job_screen(wave):
    people = _people(wave)
    if wave == '2018-19':
        people['main_phase'] = people.main_phase.fillna(2)
    jobs = labor(people)
    assert jobs.index.names == ['t', 'i', 'pid', 'job']
    assert 'v' not in jobs.columns
    out = jobs.reset_index().set_index(['pid', 'job'])
    assert out.index.is_unique and len(out) == 8
    assert out.Currency.eq('XOF').all()
    m = out.xs('main_12m', level='job')
    assert m.index.tolist() == list('abcde')
    assert m.EmploymentStatus.dropna().to_dict() == {
        'a': 'employee', 'b': 'family worker', 'd': 'employee'}
    assert m.EarningsResponse.tolist() == [
        'amount', 'status-conflict', 'no-answer', 'zero', 'status-conflict']
    assert m.Earnings.dropna().to_dict() == {'a': 4000, 'd': 0}
    assert m.EarningsBasis.dropna().to_dict() == {'a': 'salary', 'd': 'salary'}
    assert m.EarningsUnit.dropna().to_dict() == {'a': 'Month', 'b': 'Week'}
    assert m.JobScreen.isna().all()
    s = out.xs('secondary_12m', level='job')
    assert s.index.tolist() == list('abf')
    assert s.EmploymentStatus.dropna().to_dict() == {'a': 'employer', 'f': 'employee'}
    assert s.vague.tolist() == [1, 1, 2]
    assert s.EarningsResponse.tolist() == ['not-asked', 'no-answer', 'amount']
    assert s.JobScreen.dropna().to_dict() == {'a': 'Yes', 'b': 'Yes'}
    assert s.Earnings.dropna().to_dict() == {'f': 1500}
    assert s.EarningsUnit.dropna().to_dict() == {'f': 'Quarter'}


def test_annual_job_does_not_imply_annual_pay():
    people = _people()
    people['main_period'] = [None, None, None, 4, None, None]
    main = labor(people).xs('main_12m', level='job').reset_index().set_index('pid')
    assert main.at['a', 'Earnings'] == 4000 and pd.isna(main.at['a', 'EarningsUnit'])
    assert main.at['d', 'EarningsUnit'] == 'Year'


def test_different_job_slots_cannot_hide_a_person_key_collision():
    # The first record supplies only a main job and the second only a
    # secondary job. Their household and person keys must still be distinct.
    people = _people().iloc[[2, 5]]
    people = people.rename(index={'f': 'c'}, level='pid')
    people = people.reset_index('v').assign(v=['a', 'b']).set_index('v', append=True)
    assert people.index.is_unique
    with pytest.raises(EHCVMJobError, match='without the source cluster'):
        labor(people)


def test_missing_section_or_ambiguous_person_is_an_error():
    people = _people()
    for broken in (people.drop(columns='secondary_salary'),
                   people.drop(columns='secondary_phase'),
                   pd.concat([people, people]), people.reset_index('v', drop=True),
                   people.rename(index={'a': ' '}, level='pid')):
        with pytest.raises(EHCVMJobError):
            labor(broken)


@pytest.mark.parametrize('column,code', [
    ('main_status', 11), ('secondary_status', -1), ('secondary_screen', 3),
    ('main_period', 5), ('secondary_period', 1.5), ('main_phase', 0),
    ('secondary_phase', 2),  # Disagrees with the same person's main section.
])
def test_check_status_period_and_phase(column, code):
    people = _people()
    people.iloc[0, people.columns.get_loc(column)] = code
    with pytest.raises(EHCVMJobError):
        labor(people)


@pytest.mark.parametrize('country,iso', [
    ('Burkina_Faso', 'bfa'), ('Mali', 'mli'), ('Niger', 'ner')])
def test_only_salary_codes_are_withheld(country, iso):
    arms = ['Panel/', 'Cross_Section/'] if iso == 'bfa' else ['']
    files = {f'2018-19/Data/s04_me_{iso}2018.dta': ['s04q43', 's04q58']}
    for arm in arms:
        for section, salary in [('b', 's04q43'), ('c', 's04q58')]:
            files[f'2021-22/Data/{arm}s04{section}_me_{iso}2021.dta'] = [salary]
    for file, salaries in files.items():
        raw = pd.DataFrame({'other': [9999, 0, 1, None]})
        for col in salaries:
            raw[col] = [9999, 0, 10000, None]
            raw[col + '_unite'] = [2, None, 4, None]
        out, mask, _ = missing_codes.decode(raw, country, file)
        assert set(mask.columns) == set(salaries)
        assert out.other.equals(raw.other)
        for col in salaries:
            assert mask[col].tolist() == [True, False, False, False]
            assert raw.at[0, col] == 9999 and pd.isna(out.at[0, col])
            assert out[col].dropna().tolist() == [0, 10000]
            assert out[col + '_unite'].equals(raw[col + '_unite'])
