"""Compare each Ethiopian wage-job record to section 4, without disclosing keys."""

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.local_tools import format_id, get_dataframe, id_walk
from lsms_library.paths import countries_root

# By slot: rows, positive wages, zero, blank, paid with a period, paid
# with both period and a recognized employer, positive allowances.
ROUNDS = {
    '2011-12': [(694, 661, 7, 26, 661, 660, 91), (32, 29, 0, 3, 29, 28, 0)],
    '2013-14': [(1705, 1652, 2, 51, 1649, 1639, 363), (61, 57, 0, 4, 57, 57, 3)],
    '2015-16': [(1406, 1402, 3, 1, 1400, 1400, 288), (40, 38, 0, 2, 38, 38, 3)],
    '2018-19': [(2562, 2561, 0, 1, 2561, 2561, 500)],
    '2021-22': [(2030, 2030, 0, 0, 2030, 2030, 439)],
}


@pytest.fixture(scope='module')
def served():
    country = ll.Country('Ethiopia')
    table = country.labor()
    return lambda: (country, table)


def _native_job(raw, wave, n, slot):
    fields = ['gate', 'occupation', 'industry', 'EmployerTypeCode', 'MonthsPerYear',
              'WeeksPerMonth', 'HoursPerWeek', 'Earnings', 'EarningsUnitCode',
              'OtherPay', 'OtherPayUnitCode']
    if n < 4:
        start = 9 if slot == 'main_12m' else 20
        columns = [f'hh_s4q{k:02d}' + ('_b' if k in (10, 11, 21, 22) else '')
                   for k in range(start, start + 11)]
        if n == 3:
            columns.append('hh_s4q17a' if start == 9 else 'hh_s4q28a')
    else:
        columns = ['s4q33b', 's4q34b', 's4q34d', 's4q34', 's4q37', 's4q38',
                   's4q39', 's4q40', 's4q41', 's4q43', 's4q44', 's4q42']
    if n >= 3:
        fields.append('PaymentMethodCode')
    answers = raw[columns].set_axis(fields, axis=1)
    key = '2' if n in (2, 3) else ''
    answers = answers.assign(t=wave, i=raw['household_id' + key].map(format_id),
                             pid=raw['individual_id' + key].map(format_id))
    answers = answers.set_index(['t', 'i', 'pid'])
    # Exclude a unit answer or zero allowance with no evidence of a job.
    no_details = answers[['occupation', 'industry', 'MonthsPerYear', 'WeeksPerMonth',
                          'HoursPerWeek', 'OtherPay']].fillna(0).le(0).all(axis=1)
    absent = (answers.gate.ne(1) & answers.EmployerTypeCode.isna()
              & answers.Earnings.isna() & no_details)
    kept = answers.loc[~absent]
    if n < 4:
        return kept.rename(columns={'occupation': 'Occupation', 'industry': 'Industry'})
    # Check that occupation/industry alone would add no later records.
    assert kept.gate.eq(1).all()
    return kept.drop(columns=['occupation', 'industry'])


@pytest.mark.requires_s3
@pytest.mark.parametrize('n, wave', enumerate(ROUNDS, start=1))
def test_native_job_pairs_and_periods(served, n, wave):
    country, table = served()
    path = countries_root() / 'Ethiopia' / wave / 'Data' / f'sect4_hh_w{n}.dta'
    raw = get_dataframe(path, missing_codes=False, convert_categoricals=False)
    for slot, totals in zip(['main_12m', 'secondary_12m'], ROUNDS[wave]):
        native = _native_job(raw, wave, n, slot)
        want = id_walk(native, country.updated_ids, state='raw').sort_index()
        observed = table.xs(slot, level='job')
        observed = observed.loc[observed.index.get_level_values('t') == wave]
        got = observed.droplevel('v').reorder_levels(want.index.names).sort_index()
        same = (got.index.is_unique and want.index.is_unique
                and got.index.tolist() == want.index.tolist())
        assert same
        for field in want:
            answer = got[field] if field != 'gate' else got.JobScreen.map({'Yes': 1, 'No': 2})
            same = (answer.reset_index(drop=True).astype('Float64')
                    .equals(want[field].reset_index(drop=True).astype('Float64')))
            assert same, (wave, slot, field)
        paid = got.Earnings.gt(0)
        known = paid & got.EarningsUnit.notna()
        counts = (len(got), int(paid.sum()), int(got.Earnings.eq(0).sum()),
                  int(got.Earnings.isna().sum()), int(known.sum()),
                  int((known & got.EmployerType.notna()).sum()), int(got.OtherPay.gt(0).sum()))
        assert counts == totals


@pytest.mark.requires_s3
def test_served_jobs_include_explicit_zero_and_missing_answers(served):
    _, table = served()
    assert len(table) == 8530 and table.index.is_unique
    assert table.index.names == ['i', 't', 'v', 'pid', 'job']
    assert all(table.index.get_level_values(name).notna().all() for name in table.index.names)
    sparse = table.loc[table.EmploymentStatus.isna()]
    assert table.EmploymentStatus.eq('employee').sum() == len(table) - 6
    assert len(sparse) == 6 and sparse.Earnings.isna().all()
    assert sparse.EmployerTypeCode.isna().all() and sparse.OtherPay.isna().all()
    assert sparse[['Occupation', 'Industry']].notna().any(axis=1).all()
    assert sparse.Occupation.count() == 5 and sparse.Industry.count() == 2
    assert table.Currency.eq('ETB').sum() == len(table)
    assert table.EarningsResponse.value_counts().to_dict() == {
        'amount': 8430, 'zero': 12, 'no-answer': 78, 'not-asked': 10,
    }
    assert int((table.JobScreen.eq('No') & table.Earnings.gt(0)).sum()) == 46
    assert int((table.JobScreen.isna() & table.Earnings.gt(0)).sum()) == 16
    current = table.loc[table.index.get_level_values('t').isin(['2018-19', '2021-22'])]
    assert len(current) == 4592 and current.JobScreen.eq('Yes').sum() == len(current)
    assert int((current.OtherPayUnit != current.EarningsUnit).sum()) == 482
    assert current.Earnings.isna().sum() == 1
    paid = current.loc[current.Earnings.gt(0)]
    same_person = paid.index.droplevel(['t', 'v', 'job'])
    assert int(same_person.duplicated().sum()) == 863


@pytest.mark.requires_s3
def test_feature_and_repeat_reads_preserve_native_jobs(served):
    country, table = served()
    with pytest.raises(TypeError, match='numeraire'):
        country.labor(numeraire='FX')
    for trust in [False, True]:
        cached = ll.Country('Ethiopia', assume_cache_fresh=trust).labor()
        same = cached.equals(table)
        assert same
    jobs = ll.Feature('labor')
    full = jobs(['Ethiopia'])
    same = full.droplevel('country').equals(table)
    assert same
    years = ['2018-19', '2021-22']
    # Feature warns and removes columns empty in the entire selection.
    # The two occupational codes are present only in the early interviews.
    with pytest.warns(UserWarning, match='dropping all-NaN column.*Occupation.*Industry'):
        pooled = jobs(['Ethiopia'], waves=years)
    assert pooled.index.names == ['country', *table.index.names]
    got = pooled.droplevel('country')
    want = table.loc[table.index.get_level_values('t').isin(years)]
    assert set(want.columns[want.isna().all()]) == {'Occupation', 'Industry'}
    same = got.equals(want.drop(columns=['Occupation', 'Industry']))
    assert same
