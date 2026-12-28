"""Reconcile every Tanzanian employment slot to its own Section E answers."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.errors import NumeraireUnavailableWarning
from lsms_library.local_tools import format_id, get_dataframe, id_walk
from lsms_library.paths import countries_root


pytestmark = pytest.mark.requires_s3

# Rows, recorded primary amounts (including own account), zeros, amounts
# with a unit, and additional payments. Includes the 39 and 37 unmatched
# affirmative screens in 2012–13 and 2014–15.
_TOTALS = {
    '2008-09': [(1815, 1794, 5, 1791, 229)],
    '2010-11': [(3021, 2989, 4, 2987, 509), (200, 199, 0, 199, 21)],
    '2012-13': [(3994, 3910, 6, 3907, 875), (182, 177, 1, 177, 34)],
    '2014-15': [(3804, 3668, 4, 3664, 731), (272, 264, 0, 264, 60)],
    '2019-20': [(680, 679, 3, 673, 80), (6, 6, 0, 6, 0)],
    '2020-21': [(2427, 2409, 3, 2409, 282), (42, 42, 0, 42, 9)],
}


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Tanzania')
    table = country.labor()
    return lambda: (country, table)


def _section(raw, n, wave):
    if n <= 4:
        early = raw.loc[raw['round'].eq(n)].copy()
        return early.assign(t=wave, i=early.r_hhid.map(format_id), pid=early.UPI.map(format_id))
    hh, member = ('sdd_hhid', 'sdd_indid') if n == 5 else ('y5_hhid', 'indidy5')
    return raw.assign(t=wave, i=raw[hh].map(format_id), pid=raw[member].map(format_id))


def _native(people, n, secondary):
    """Select the source job independently of the code producing labor."""
    columns = ['EmployerTypeCode', 'PayScreen', 'NoPayReasonCode', 'Pay', 'EarningsUnitCode',
               'OtherPayScreen', 'Other', 'OtherPayUnitCode']
    if n <= 4:
        ids = ['41', '46', '47', '48_1', '48_2', '49', '50_1', '50_2']
        if secondary:
            ids = ['63', '68', '69', '70_1', '70_2', '71', '72_1', '72_2']
        answers = people[['he_' + q for q in ids]].set_axis(columns, axis=1)
        if n == 3:
            answers['EmploymentStatusCode'] = people['he_77' if secondary else 'he_56']
        if n > 1:
            for field, q in zip(['MonthsPerYear', 'WeeksPerMonth', 'HoursPerWeek'],
                                [73, 74, 75] if secondary else [52, 53, 54]):
                answers[field] = people[f'he_{q}']
        answers['HoursLastWeek'] = people['he_76' if secondary else 'he_51' if n <= 2 else 'he_55']
        if secondary:
            screen = people['he_62' if n == 2 else 'he_61']
            routed = screen.eq(1)
        else:
            recent, annual = [('24', '25'), ('24', '25'), ('20', '08'), ('17', '05')][n - 1]
            screen = people['he_' + recent]
            routed = screen.eq(1) | people['he_' + annual].eq(1)
            if n >= 3:
                routed |= people['he_38' if n == 3 else 'he_37'].isin([1, 2])
    else:
        if secondary:
            ids = ['46', '49', '50', '51a', '51b', '52', '53a', '53b']
        else:
            payment = ['35', '35_2'] if n == 5 else ['35a', '35b']
            ids = ['29', '33', '34', *payment, '36', '37a', '37b']
        answers = people[['hh_e' + q for q in ids]].set_axis(columns, axis=1)
        if not secondary:
            answers['MonthsPerYear'] = people.hh_e38
            answers['WeeksPerMonth'] = people.hh_e39
            answers['HoursPerWeek'] = people.hh_e40
        answers['HoursLastWeek'] = people['hh_e54' if secondary else 'hh_e41']
        screen = people['hh_e45' if secondary else 'hh_e03']
        routed = screen.eq(1)
    keep = routed | answers.notna().any(axis=1)
    if secondary:
        answers['JobScreen'] = screen
    else:
        answers['WorkLast7Days'] = screen
        if n <= 4:
            answers['WorkLast12Months'] = people['he_' + annual]
        if n >= 3:
            answers['JobCheckCode'] = people[{3: 'he_38', 4: 'he_37'}.get(n, 'hh_e28')]
        if n in (3, 4):
            answers['SameJob'] = people.he_39
    return answers.loc[keep]


@pytest.mark.parametrize('folder, filename, rounds', [
    ('2008-15', 'upd4_hh_e.dta', [1, 2, 3, 4]),
    ('2019-20', 'HH_SEC_E1.dta', [5]),
    ('2020-21', 'hh_sec_e1.dta', [6]),
])
def test_raw_payments_periods_screens_and_schedules(served, folder, filename, rounds):
    country, table = served()
    path = countries_root() / 'Tanzania' / folder / 'Data' / filename
    raw = get_dataframe(path, missing_codes=False, convert_categoricals=False)
    for n in rounds:
        wave = list(_TOTALS)[n - 1]
        people = _section(raw, n, wave).set_index(['t', 'i', 'pid'])
        for slot, counts in zip(['main', 'secondary'], _TOTALS[wave]):
            native = _native(people, n, slot == 'secondary')
            want = id_walk(native, country.updated_ids, state='raw').sort_index()
            selected = (table.index.get_level_values('t') == wave) & (
                table.index.get_level_values('job').str.startswith(slot))
            got = table.loc[selected].droplevel(['v', 'job']).reorder_levels(want.index.names)
            got = got.sort_index()
            same = got.index.is_unique and got.index.tolist() == want.index.tolist()
            assert same, (wave, slot)
            primary = got.Earnings.fillna(got.SelfEmploymentPay)
            other = got.OtherPay.fillna(got.SelfEmploymentOtherPay)
            for field in want:
                if field in ('Pay', 'Other'):
                    answer = primary if field == 'Pay' else other
                elif field.endswith('Screen') or field in ('WorkLast7Days', 'WorkLast12Months', 'SameJob'):
                    answer = got[field].map({'Yes': 1, 'No': 2})
                else:
                    answer = got[field]
                same = (answer.reset_index(drop=True).astype('Float64')
                        .equals(want[field].reset_index(drop=True).astype('Float64')))
                assert same, (wave, slot, field)
            actual = (len(got), primary.count(), primary.eq(0).sum(),
                      (primary.notna() & got.EarningsUnit.notna()).sum(), other.count())
            assert actual == counts


def test_own_account_conflicts_and_unsupported_windows(served):
    _, table = served()
    assert table.index.is_unique and len(table) == 16443
    assert (table.Earnings.count(), table.OtherPay.count()) == (16046, 2822)
    assert (table.SelfEmploymentPay.count(), table.SelfEmploymentOtherPay.count()) == (91, 8)
    assert (table.Earnings.notna() & table.EarningsUnit.notna()).sum() == 16028
    own = table.EmploymentStatusCode.eq(6).fillna(False)
    assert own.sum() == 93 and table.loc[own, ['Earnings', 'OtherPay']].isna().all().all()
    assert table.loc[~own, ['SelfEmploymentPay', 'SelfEmploymentOtherPay']].isna().all().all()
    assert table.ScreenOnly.sum() == 76
    assert table.loc[table.ScreenOnly, ['Earnings', 'OtherPay']].isna().all().all()
    assert table.PayConflict.sum() == 7 and table.OtherPayConflict.sum() == 7
    denied = table.PayScreen.eq('No').fillna(False)
    assert table.loc[denied].Earnings.count() == 5 and table.loc[denied].OtherPay.count() == 6
    unknown = table.index.get_level_values('job') == 'main'
    assert unknown.sum() == 27 and table.loc[unknown].Earnings.count() == 10
    assert table.loc[unknown].JobWindow.isna().all()
    missing_cluster = table.index.get_level_values('v').isna()
    assert table.loc[missing_cluster].Earnings.count() == 77


def test_country_feature_and_native_currency(served):
    country, table = served()
    assert table.Currency.eq('TZS').sum() == len(table)
    assert 'currency' not in table.index.names
    for trust in [False, True]:
        cached = ll.Country('Tanzania', assume_cache_fresh=trust).labor()
        same = cached.equals(table)
        assert same
    feature = ll.Feature('labor')
    same = feature(['Tanzania']).droplevel('country').equals(table)
    assert same
    for target in ['FX', 'PPP-2017']:
        with pytest.raises(TypeError, match='numeraire'):
            country.labor(numeraire=target)
        with pytest.warns(NumeraireUnavailableWarning, match='labor.*local currency'):
            local = feature(['Tanzania'], numeraire=target)
        same = local.droplevel('country').equals(table)
        assert same
