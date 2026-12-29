"""Annual jobs and salary periods in sections 4B and 4C of the EHCVM."""

import pandas as pd


_STATUS = {
    1: 'employee', 2: 'employee', 3: 'employee', 4: 'employee',
    5: 'employee', 6: 'employee', 7: 'unpaid trainee or apprentice',
    8: 'family worker', 9: 'own-account worker', 10: 'employer',
}
_PERIOD = {1: 'Week', 2: 'Month', 3: 'Quarter', 4: 'Year'}
_ANSWER = {1: 'Yes', 2: 'No'}


class EHCVMJobError(Exception):
    """A partial or invalid section 4 must not pass as an absent wave."""


def _code(values, labels):
    if (values.notna() & ~values.isin(labels)).any():
        raise EHCVMJobError(f'Unexpected EHCVM labor code in {values.name}')
    return values.astype('Int64')


def _job(people, slot, phase, keep):
    """Read the status, salary and pay period of just one annual job."""
    job = people.loc[keep]
    code = _code(job[f'{slot}_status'], _STATUS)
    period = _code(job[f'{slot}_period'], _PERIOD)
    amount = job[f'{slot}_salary'].astype('Float64')
    employee = code.between(1, 6).fillna(False)

    # The occupation or employer does not establish employee status.
    # Q43/Q58 are asked only for categories 1–6. The source reader has
    # already decoded the adjudicated nonresponse codes in these fields.
    response = pd.Series('no-answer', index=job.index, dtype='string')
    response.loc[code.gt(6)] = 'not-asked'
    response.loc[employee & amount.notna()] = 'amount'
    response.loc[employee & amount.eq(0)] = 'zero'
    response.loc[~employee & amount.notna()] = 'status-conflict'

    out = pd.DataFrame(index=job.index)
    out['job'] = slot + '_12m'
    out['vague'] = phase.loc[keep].astype('Int64')
    out['JobScreen'] = pd.Series(pd.NA, index=job.index, dtype='string')
    if slot == 'secondary':
        out['JobScreen'] = job.secondary_screen.map(_ANSWER).astype('string')
    out['EmploymentStatusCode'] = code
    out['EmploymentStatus'] = code.map(_STATUS).astype('string')
    out['Currency'] = 'XOF'
    out['EarningsBasis'] = pd.Series('salary', index=job.index, dtype='string').where(employee)
    out['Earnings'] = amount.where(employee)
    out['EarningsResponse'] = response
    out['EarningsUnitCode'] = period
    out['EarningsUnit'] = period.map(_PERIOD).astype('string')
    return out.set_index('job', append=True)


def labor(people):
    """Keep one record per job. The survey phase identifies the interview."""
    if set(people.index.names) != {'t', 'v', 'i', 'pid'} or not people.index.is_unique:
        raise EHCVMJobError('Expected one EHCVM labor record per person and wave')
    keys = people.index.to_frame(index=False)
    if keys.isna().any().any() or any(c.astype('string').str.strip().eq('').any()
                                    for _, c in keys.items()):
        raise EHCVMJobError('EHCVM labor requires complete roster keys')
    if keys.t.nunique() != 1 or keys.t.iloc[0] not in ('2018-19', '2021-22'):
        raise EHCVMJobError('Expected one annual EHCVM labor wave')

    # The sections use the native cluster to identify a person. Check the
    # member key before splitting jobs. Country joins v from sample().
    people = people.droplevel('v')
    if not people.index.is_unique:
        raise EHCVMJobError('Duplicate EHCVM labor member key without the source cluster')

    split = keys.t.iloc[0] == '2021-22'
    required = {'main_phase', 'main_hours', 'secondary_screen',
                'main_status', 'main_salary', 'main_period',
                'secondary_status', 'secondary_salary', 'secondary_period'}
    if split:
        required.add('secondary_phase')
    absent = required.difference(people.columns)
    if absent:
        raise EHCVMJobError(f'Incomplete EHCVM labor source, missing {sorted(absent)}')

    phase = _code(people.main_phase, (1, 2))
    other = _code(people.secondary_phase, (1, 2)) if split else phase
    if phase.ne(other).any():
        raise EHCVMJobError('The two jobs belong to different fieldwork phases')
    screen = _code(people.secondary_screen, _ANSWER)
    # The 2021–22 files have different populations. Two Mali secondary
    # records lack any main file row. A Yes alone still records a job.
    main = people[['main_status', 'main_salary', 'main_period', 'main_hours']].notna().any(axis=1)
    second = people[['secondary_status', 'secondary_salary', 'secondary_period']].notna().any(axis=1)
    second |= screen.eq(1).fillna(False)
    return pd.concat([_job(people, 'main', phase, main),
                      _job(people, 'secondary', other.fillna(phase), second)])
