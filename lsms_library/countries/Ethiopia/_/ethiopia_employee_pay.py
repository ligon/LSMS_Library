"""Ethiopian ESS section 4, annual wage employment (GH #2275).

The wave YAML selects the original numeric fields for each job. The two
amounts and their periods belong to one job, but answer different questions.
The interviews provide no separate count of units and no split of the usual
allowance between cash and goods. See CONTENTS.org for the exceptions.
"""

import pandas as pd

_TWO_JOBS = {'2011-12', '2013-14', '2015-16'}
_MAIN_ONLY = {'2018-19', '2021-22'}
_PERIOD = {
    1: 'Hour', 2: 'Day', 3: 'Week', 4: 'Fortnight', 5: 'Month',
    6: 'Quarter', 7: 'Half Year', 8: 'Year',
}
_EMPLOYER = {
    1: 'Private company', 2: 'Private individual', 3: 'Government',
    4: 'State-owned enterprise', 6: 'Church or religious organization',
    7: 'Political party', 8: 'Other',
}
_METHOD = {
    1: 'Cash', 2: 'Formal account', 3: 'Mobile banking',
    4: 'Regulated money transfer service', 5: 'Other',
}


class EthiopiaLaborError(Exception):
    """An invalid job block must propagate past the missing-wave fallback."""


def _response(amount, gate):
    """A recorded amount, including zero, takes priority over a skip."""
    answer = pd.Series('no-answer', index=gate.index, dtype='string')
    answer.loc[gate.eq(2)] = 'not-asked'
    answer.loc[amount.eq(0)] = 'zero'
    answer.loc[amount.gt(0)] = 'amount'
    return answer


def _job(df, wave, slot):
    """Keep evidence on the same job, even when its screen disagrees."""
    x = df.filter(regex=f'^{slot}_').rename(columns=lambda c: c.removeprefix(slot + '_'))
    if wave in ('2011-12', '2013-14'):
        x['method'] = pd.NA
    # Only the early forms need occupational codes to identify records.
    # The later wage blocks are covered in full by their annual screen.
    if wave in _MAIN_ONLY:
        x['occupation'] = x['industry'] = pd.NA
    fields = ['gate', 'occupation', 'industry', 'employer', 'months', 'weeks',
              'hours', 'pay', 'period', 'other', 'other_period', 'method']
    absent = set(fields) - set(x)
    if absent:
        raise EthiopiaLaborError(f'Ethiopia/labor: absent {slot} fields {sorted(absent)}')
    try:
        x = x[fields].apply(pd.to_numeric, errors='raise')
        for column in ['occupation', 'industry', 'employer', 'period', 'other_period', 'method']:
            x[column] = x[column].astype('Int64')
    except (TypeError, ValueError, OverflowError):
        raise EthiopiaLaborError(f'Ethiopia/labor: invalid numeric answer in {slot}') from None
    if x[['pay', 'other']].lt(0).any().any():
        raise EthiopiaLaborError('Ethiopia/labor: unexpected negative payment')
    if not x.gate.dropna().isin([1, 2]).all():
        raise EthiopiaLaborError('Ethiopia/labor: unknown wage-job screen')

    # A unit, an allowance of zero, or a zero duration alone does not
    # establish a job. In 2011-12, for example, 79 secondary-job allowance
    # periods appear with every other secondary field empty.
    details = x[['occupation', 'industry', 'months', 'weeks', 'hours']]
    employee = x.gate.eq(1) | x.employer.notna() | x.pay.gt(0) | x.other.gt(0)
    keep = (employee | x.pay.eq(0) | details.gt(0).any(axis=1)).fillna(False)
    job = x.loc[keep]
    employer = _EMPLOYER | {5: 'Public works program' if wave in _TWO_JOBS else 'NGO'}

    out = pd.DataFrame(index=job.index)
    out['job'] = slot + '_12m'
    out['JobScreen'] = job.gate.map({1: 'Yes', 2: 'No'}).astype('string')
    # The block asks only about paid work for a non-household employer.
    # A schedule or an occupation alone leaves employment unconfirmed.
    status = pd.Series('employee', index=job.index, dtype='string')
    out['EmploymentStatus'] = status.where(employee.loc[keep].fillna(False))
    out['Occupation'] = job.occupation
    out['Industry'] = job.industry
    out['EmployerTypeCode'] = job.employer
    out['EmployerType'] = job.employer.map(employer).astype('string')
    out['MonthsPerYear'] = job.months.astype('Float64')
    out['WeeksPerMonth'] = job.weeks.astype('Float64')
    out['HoursPerWeek'] = job.hours.astype('Float64')
    out['Currency'] = 'ETB'
    out['EarningsBasis'] = 'last payment'
    out['Earnings'] = job.pay.astype('Float64')
    out['EarningsResponse'] = _response(job.pay, job.gate)
    out['EarningsUnitCode'] = job.period
    out['EarningsUnit'] = job.period.map(_PERIOD).astype('string')
    out['PaymentMethodCode'] = job.method
    out['PaymentMethod'] = job.method.map(_METHOD).astype('string')
    out['OtherPay'] = job.other.astype('Float64')
    out['OtherPayResponse'] = _response(job.other, job.gate)
    out['OtherPayUnitCode'] = job.other_period
    out['OtherPayUnit'] = job.other_period.map(_PERIOD).astype('string')
    return out.set_index('job', append=True)


def labor(df):
    """One annual wage-job record per (t, i, pid, job), in nominal birr."""
    if sorted(df.index.names, key=str) != ['i', 'pid', 't']:
        raise EthiopiaLaborError('Ethiopia/labor: expected t, i and pid in section 4')
    people = df.reorder_levels(['t', 'i', 'pid'])
    keys = people.index.to_frame(index=False)
    blank = any(column.astype('string').str.strip().eq('').any() for _, column in keys.items())
    if not people.index.is_unique or keys.isna().any().any() or blank:
        raise EthiopiaLaborError('Ethiopia/labor: expected one section 4 row per identified person')
    if keys.t.nunique() != 1 or keys.t.iloc[0] not in _TWO_JOBS | _MAIN_ONLY:
        raise EthiopiaLaborError('Ethiopia/labor: expected one declared ESS wave')
    wave = keys.t.iloc[0]
    slots = ['main', 'secondary'] if wave in _TWO_JOBS else ['main']
    return pd.concat([_job(people, wave, slot) for slot in slots])
