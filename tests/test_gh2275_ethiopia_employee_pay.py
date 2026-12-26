"""Annual employee pay in Ethiopia. All examples here are synthetic."""

import pandas as pd
import pytest
import yaml

import lsms_library as ll
from lsms_library.countries.Ethiopia._ import ethiopia_employee_pay as pay
from lsms_library.currency import currency_for, is_monetary_table
from lsms_library.paths import countries_root


WAVES = ['2011-12', '2013-14', '2015-16', '2018-19', '2021-22']
QUESTIONS = ['gate', 'occupation', 'industry', 'employer', 'months', 'weeks',
             'hours', 'pay', 'period', 'other', 'other_period']


def forms(*rows, wave='2018-19'):
    slots = ['main', 'secondary'] if wave in WAVES[:3] else ['main']
    fields = QUESTIONS if wave in WAVES[:2] else [*QUESTIONS, 'method']
    if wave in WAVES[3:]:
        fields = [f for f in fields if f not in ('occupation', 'industry')]
    blank = {f'{slot}_{key}': None for slot in slots for key in fields}
    index = pd.MultiIndex.from_tuples(
        [(wave, 'house', str(n)) for n in range(len(rows))], names=['t', 'i', 'pid'])
    return pd.DataFrame([blank | values for values in rows], index=index)


@pytest.mark.parametrize('n, wave', enumerate(WAVES, start=1))
def test_annual_instrument(n, wave):
    path = countries_root() / 'Ethiopia' / wave / '_' / 'data_info.yml'
    block = yaml.safe_load(path.read_text().replace('!make', ''))['labor']
    assert block['file'] == f'sect4_hh_w{n}.dta'
    assert block['converted_categoricals'] is False
    suffix = '2' if n in (2, 3) else ''
    assert block['idxvars'] == {'i': 'household_id' + suffix, 'pid': 'individual_id' + suffix}
    fields = block['myvars']
    assert set(fields) == set(forms({}, wave=wave).columns)
    if n <= 3:
        assert fields['main_gate'] == 'hh_s4q09'
        assert fields['secondary_gate'] == 'hh_s4q20'
        assert fields['secondary_other_period'] == 'hh_s4q30'
    else:
        assert fields['main_gate'] == 's4q33b'
        assert fields['main_pay'] == 's4q40'
    assert currency_for('Ethiopia', wave) == 'ETB'
    assert not is_monetary_table('labor')
    assert set(ll.Feature('labor').countries) >= {'Ethiopia', 'GhanaLSS', 'Uganda'}


@pytest.mark.parametrize('wave, employer', [
    ('2011-12', 'Public works program'), ('2013-14', 'Public works program'),
    ('2015-16', 'Public works program'), ('2018-19', 'NGO'), ('2021-22', 'NGO'),
])
def test_distinct_pay_periods_and_employers(wave, employer):
    row = dict(main_gate=1, main_pay=600, main_period=4, main_other=7, main_other_period=2,
               main_employer=5, main_months=11, main_weeks=4, main_hours=98)
    if wave in WAVES[2:]:
        row['main_method'] = 3
    if wave in WAVES[:3]:
        row.update(secondary_gate=1, secondary_pay=30, secondary_period=1,
                   secondary_other=0, secondary_employer=9, secondary_hours=99)
    table = pay.labor(forms(row, wave=wave))
    assert table.index.names == ['t', 'i', 'pid', 'job']
    assert table.EarningsBasis.eq('last payment').all()
    assert table.EmploymentStatus.eq('employee').all()
    assert table.Currency.eq('ETB').all()
    main = table.loc[(wave, 'house', '0', 'main_12m')]
    assert (main.EmployerTypeCode, main.EmployerType) == (5, employer)
    assert (main.MonthsPerYear, main.WeeksPerMonth, main.HoursPerWeek) == (11, 4, 98)
    assert (main.Earnings, main.EarningsUnitCode, main.EarningsUnit) == (600, 4, 'Fortnight')
    assert (main.OtherPay, main.OtherPayUnitCode, main.OtherPayUnit) == (7, 2, 'Day')
    assert main.EarningsResponse == main.OtherPayResponse == 'amount'
    if wave in WAVES[2:]:
        assert main.PaymentMethod == 'Mobile banking' and main.PaymentMethodCode == 3
    else:
        assert pd.isna(main.PaymentMethod) and pd.isna(main.PaymentMethodCode)
    if wave in WAVES[:3]:
        other = table.loc[(wave, 'house', '0', 'secondary_12m')]
        assert other.EmployerTypeCode == 9 and pd.isna(other.EmployerType)
        assert other.Earnings == 30 and other.EarningsUnit == 'Hour'
        assert other.OtherPay == 0 and other.OtherPayResponse == 'zero'
        assert pd.isna(other.OtherPayUnit) and other.HoursPerWeek == 99
        assert pd.isna(other.PaymentMethod)
    else:
        assert len(table) == 1


def test_evidence_per_slot_and_conflicting_screens():
    source = forms(
        dict(main_gate=2),
        dict(main_gate=1),
        dict(main_gate=2, main_pay=12),
        dict(main_pay=0),
        dict(main_gate=2, main_employer=1),
        dict(main_other=0),
        dict(main_other_period=2),
        dict(main_period=2, main_method=1, main_months=0),
        dict(main_other=5, main_other_period=0),
        dict(main_months=4),
        dict(main_hours=7),
        {},
    ).astype('Int64')
    rows = pay.labor(source)
    assert rows.index.get_level_values('pid').tolist() == ['1', '2', '3', '4', '8', '9', '10']
    assert rows.EarningsResponse.tolist() == [
        'no-answer', 'amount', 'zero', 'not-asked', 'no-answer', 'no-answer', 'no-answer']
    assert rows.Earnings.isna().tolist() == [True, False, False, True, True, True, True]
    assert rows.JobScreen.iloc[0] == 'Yes'
    assert rows.JobScreen.iloc[1] == 'No' and rows.Earnings.iloc[1] == 12
    assert pd.isna(rows.EarningsUnit.iloc[1]) and pd.isna(rows.EarningsUnitCode.iloc[1])
    assert pd.isna(rows.JobScreen.iloc[2]) and rows.Earnings.iloc[2] == 0
    assert rows.OtherPay.iloc[4] == 5 and rows.OtherPayResponse.iloc[4] == 'amount'
    assert pd.isna(rows.OtherPayUnit.iloc[4]) and rows.OtherPayUnitCode.iloc[4] == 0
    assert rows.EmploymentStatus.isna().tolist() == [False, False, True, False, False, True, True]
    assert pay.labor(forms({}, dict(main_gate=2))).empty


def test_sparse_jobs_keep_the_qualifying_answers():
    source = forms(
        dict(secondary_occupation=9),
        dict(secondary_gate=2, secondary_industry=4, secondary_weeks=2),
        dict(secondary_industry=0),
        dict(secondary_occupation=-99),
        wave='2013-14',
    )
    rows = pay.labor(source)
    assert len(rows) == 2
    assert rows.index.get_level_values('job').tolist() == ['secondary_12m'] * 2
    assert rows.Occupation.iloc[0] == 9 and pd.isna(rows.Industry.iloc[0])
    assert rows.Industry.iloc[1] == 4 and rows.WeeksPerMonth.iloc[1] == 2
    assert rows.Earnings.isna().all() and rows.EmploymentStatus.isna().all()
    assert rows.EarningsResponse.tolist() == ['no-answer', 'not-asked']


def test_all_period_labels_and_code_without_label():
    source = forms(*(dict(main_pay=7, main_period=code, main_other_period=code)
                     for code in range(1, 10)))
    table = pay.labor(source)
    for column in ('EarningsUnit', 'OtherPayUnit'):
        assert table[column].iloc[:8].tolist() == [
            'Hour', 'Day', 'Week', 'Fortnight', 'Month', 'Quarter', 'Half Year', 'Year']
        assert pd.isna(table[column].iloc[-1])
        assert table[column + 'Code'].tolist() == list(range(1, 10))


def test_standalone_conversion_can_target_both_amounts(monkeypatch):
    def unexpected_lookup(*args, **kwargs):
        pytest.fail('synthetic pay conversion attempted a survey date lookup')

    monkeypatch.setattr('lsms_library.conversion._interview_dates', unexpected_lookup)
    rows = pay.labor(forms(dict(main_gate=1, main_pay=300, main_other=20),
                           dict(main_gate=1)))
    # These synthetic households have no survey interview. Skip the
    # automatic interview_date read and request wave-nominal dates.
    converted = ll.convert(rows, 'FX', country='Ethiopia',
                           columns=['Earnings', 'OtherPay'], interview_dates={})
    assert converted.Currency.tolist() == ['ETB', 'ETB']
    assert converted.currency.tolist() == ['FX', 'FX']
    assert converted.Earnings.iloc[0] != 300 and converted.OtherPay.iloc[0] != 20
    assert converted.Earnings.iloc[0] / converted.OtherPay.iloc[0] == pytest.approx(15)
    assert pd.isna(converted.Earnings.iloc[1]) and pd.isna(converted.OtherPay.iloc[1])


@pytest.mark.parametrize('bad', [
    lambda t: t.rename(index={'house': ' '}, level='i'),
    lambda t: t.rename(index={'0': None}, level='pid'),
    lambda t: pd.concat([t, t]),
    lambda t: t.drop(columns=['main_method']),
    lambda t: t.rename(index={'2018-19': 'new'}, level='t'),
    lambda t: t.assign(main_gate=3),
    lambda t: t.assign(main_pay=-99),
    lambda t: t.assign(main_other=-99),
    lambda t: t.assign(main_period=1.5),
    lambda t: t.assign(main_employer='malformed'),
])
def test_refuse_inconsistent_source_without_silently_losing_a_wave(bad):
    assert not issubclass(pay.EthiopiaLaborError, (KeyError, ValueError, RuntimeError))
    with pytest.raises(pay.EthiopiaLaborError):
        pay.labor(bad(forms(dict(main_gate=1))))
