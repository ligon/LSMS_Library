"""Synthetic NPS wage jobs. No pay is inferred from a blank."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Tanzania._ import tanzania_pay as pay
from lsms_library.currency import is_monetary_table


def forms(*rows, folder='2008-15'):
    blank = dict.fromkeys(pay.source_columns(folder))
    if folder == '2008-15':
        keys = {'round': 1, 'r_hhid': 'H', 'UPI': 1}
    elif folder == '2019-20':
        keys = {'sdd_hhid': 'S', 'sdd_indid': 2}
    else:
        keys = {'y5_hhid': 'R', 'indidy5': 3}
    return pd.DataFrame([blank | keys | answers for answers in rows])


def test_six_waves_no_duplicate_extended_and_no_automatic_labor_conversion():
    tz = ll.Country('Tanzania', preload_panel_ids=False)
    assert 'Tanzania' in ll.Feature('labor').countries
    assert 'labor' in tz.data_scheme
    assert not is_monetary_table('labor')
    assert set(tz.waves) == {
        '2008-09', '2010-11', '2012-13', '2014-15', '2019-20', '2020-21'}


def test_recent_job_preferred_and_unknown_window_independent_of_period():
    raw = forms(
        dict(he_24=1, he_25=1, he_48_1=600, he_48_2=5, he_51=36),
        dict(UPI=2, he_24=2, he_25=1, he_46=1),
        dict(UPI=3, he_24=2, he_25=2, he_48_1=2, he_48_2=3),
        dict(UPI=4, he_24=2, he_25=2),
        dict(UPI=5),
    )
    df = pay.labor(raw, '2008-15')
    assert df.index.names == ['t', 'i', 'pid', 'job']
    assert list(df.index.get_level_values('job')) == ['main_7d', 'main_12m', 'main']
    assert df.EarningsResponse.tolist() == ['amount', 'no-answer', 'amount']
    assert df.iloc[0].HoursLastWeek == 36 and pd.isna(df.iloc[0].HoursPerWeek)
    assert df.iloc[1].WorkLast7Days == 'No' and df.iloc[1].WorkLast12Months == 'Yes'
    assert df.iloc[2].ScreenConflict and pd.isna(df.iloc[2].JobWindow)
    assert df.iloc[2].EarningsUnit == 'Week'


def test_secondary_slot_has_its_own_period_schedule_and_status():
    raw = forms(
        dict(round=2, he_24=1, he_62=1, he_70_1=4, he_70_2=2,
             he_72_1=0, he_72_2=5, he_73=9, he_74=4, he_75=20, he_76=6),
        dict(round=3, he_20=1, he_08=1, he_38=2, he_39=2, he_56=6, he_41=9,
             he_48_1=800, he_48_2=7, he_50_1=70, he_50_2=1, he_61=1,
             he_77=2, he_70_1=400, he_70_2=3, he_76=0),
    )
    df = pay.labor(raw, '2008-15')
    annual = df.loc[('2010-11', 'H', '1', 'secondary_12m')]
    assert annual.Earnings == 4 and annual.EarningsUnit == 'Day'
    assert annual.OtherPay == 0 and annual.OtherPayUnit == 'Month'
    assert (annual.MonthsPerYear, annual.WeeksPerMonth,
            annual.HoursPerWeek, annual.HoursLastWeek) == (9, 4, 20, 6)
    own = df.loc[('2012-13', 'H', '1', 'main_7d')]
    assert own.SameJob == 'No' and not own.ScreenConflict
    assert own.EmploymentStatus == 'own account' and own.EmploymentStatusCode == 6
    assert own.EarningsResponse == own.OtherPayResponse == 'status-conflict'
    assert pd.isna(own.Earnings) and pd.isna(own.OtherPay)
    assert own.SelfEmploymentPay == 800 and own.EarningsUnit == 'Half Year'
    assert own.SelfEmploymentOtherPay == 70 and own.OtherPayUnit == 'Hour'
    other = df.loc[('2012-13', 'H', '1', 'secondary')]
    assert other.EmploymentStatusCode == 2 and pd.isna(other.JobWindow)
    assert other.Earnings == 400 and other.EarningsUnit == 'Week'
    assert pd.isna(other.SelfEmploymentPay) and other.HoursLastWeek == 0
    assert pd.isna(other.WorkLast7Days) and pd.isna(other.SameJob)


def test_upd_check_and_screen_only():
    df = pay.labor(forms(
        dict(round=3, he_08=1),
        dict(round=4, he_17=1, he_05=1, he_37=1, he_46=1, he_48_1=7),
        dict(round=4, UPI=2, he_05=1, he_37=3),
    ), '2008-15')
    assert df.ScreenOnly.tolist() == [True, False, True]
    assert df.ScreenConflict.tolist() == [False, True, True]
    assert df.Earnings.isna().tolist() == [True, False, True]
    assert df.JobWindow.tolist() == ['12 months', '7 days', '12 months']
    assert df.EmploymentStatus.isna().tolist() == [True, False, True]


def test_keep_contradiction_zero_skip_and_unknown_distinct():
    df = pay.labor(forms(
        dict(he_25=1, he_46=2, he_47=1, he_48_1=0, he_49=1, he_50_1=15),
        dict(UPI=2, he_25=1, he_46=2, he_47=1),
        dict(UPI=3, he_25=1, he_46=1, he_49=2),
        dict(UPI=4, he_25=1, he_48_1=15),
    ), '2008-15')
    assert df.PayConflict.tolist() == df.OtherPayConflict.tolist() == [True, False, False, False]
    assert df.EarningsResponse.tolist() == ['zero', 'not-asked', 'no-answer', 'amount']
    assert df.OtherPayResponse.tolist() == ['amount', 'not-asked', 'not-asked', 'no-answer']
    assert df.iloc[0].Earnings == 0 and df.iloc[0].OtherPay == 15
    assert pd.isna(df.iloc[0].EmploymentStatus)
    assert df.iloc[1].EmploymentStatus == 'unpaid apprentice or trainee'
    assert pd.isna(df.iloc[3].EarningsUnit)


@pytest.mark.parametrize('wave', ['2019-20', '2020-21'])
def test_late_forms_use_different_primary_pay_fields(wave):
    fields = (dict(hh_e35=1500, hh_e35_2=4) if wave == '2019-20'
              else dict(hh_e35a=1500, hh_e35b=4))
    raw = forms(dict(hh_e03=1, hh_e28=1, hh_e33=1, hh_e36=1, hh_e37a=25, hh_e37b=8,
                     hh_e38=13, hh_e40=201, hh_e41=9, hh_e45=1, hh_e49=2, hh_e50=3,
                     **fields), folder=wave)
    df = pay.labor(raw, wave)
    assert list(df.index.get_level_values('job')) == ['main_7d', 'secondary']
    main, second = df.iloc[0], df.iloc[1]
    assert main.Earnings == 1500 and main.EarningsUnit == 'Fortnight'
    assert main.OtherPay == 25 and main.OtherPayUnit == 'Year'
    assert main.Currency == 'TZS' and main.EarningsBasis == 'last or expected payment'
    assert main.MonthsPerYear == 13 and main.HoursPerWeek == 201
    assert main.HoursLastWeek == 9
    assert second.NoPayReason == 'Other' and pd.isna(second.JobWindow)
    if wave == '2020-21':
        raw = forms(dict(hh_e03=1, hh_e28=1, hh_e33=2, hh_e34=3), folder=wave)
        assert pay.labor(raw, wave).iloc[0].NoPayReason == 'Volunteer'


@pytest.mark.parametrize('bad', [
    lambda x: pd.concat([x, x]),
    lambda x: x.assign(UPI=None),
    lambda x: x.assign(r_hhid=' '),
    lambda x: x.assign(round=5),
    lambda x: x.drop(columns='he_62'),
    lambda x: x.assign(he_46=3),
    lambda x: x.assign(he_48_1=-90),
    lambda x: x.assign(he_48_2=1.5),
    lambda x: x.assign(he_50_1=-20),
    lambda x: x.assign(he_41='bad'),
])
def test_reject_bad_keys_and_invalid_answers(bad):
    with pytest.raises(pay.TanzaniaLaborError):
        pay.labor(bad(forms(dict(he_25=1))), '2008-15')
