"""Nigeria main jobs at planting and harvest in W4 and W5 (GH #2275).

The worker's own job block determines the payment columns. A household
business owner can answer Yes to the general wage question in the same
week. See CONTENTS.org for the two questionnaires and their routing.
"""

import pandas as pd


_YES_NO = {1: 'Yes', 2: 'No'}
_PERIOD = {
    1: 'Hour', 2: 'Day', 3: 'Week', 4: 'Fortnight', 5: 'Month',
    6: 'Quarter', 7: 'Half Year', 8: 'Year',
}
_STATUS = {
    1: 'own business or farm',
    2: 'household or family business or farm',
    3: 'employee',
    4: 'apprentice or intern',
    5: 'helping a family member working for someone else',
}
_GOV = {1: 'Federal government', 2: 'State government', 3: 'Local government'}
_EMPLOYER_W4 = _GOV | {
    4: 'Parastatal', 5: 'Private sector, including paid apprentices',
    6: 'NGO', 7: 'Cooperative', 8: 'International organization or diplomatic mission',
    9: 'Religious organization', 10: 'Other',
}
_EMPLOYER_W5 = _GOV | {
    4: 'State-owned enterprise', 5: 'Private sector, including paid apprentices',
    6: 'Farm', 7: 'Household, domestic worker', 8: 'NGO', 9: 'Cooperative',
    10: 'International organization or diplomatic mission',
    11: 'Religious organization', 96: 'Other',
}


class NigeriaLaborError(Exception):
    """A malformed pay block must fail the build, including on the YAML path."""


def labor_inputs(t):
    """Original numeric answers for a visit, including No and blank screens.

    The index uses the source household and member IDs. To join the public
    table, apply ``id_walk(inputs, country.updated_ids, state='raw')`` once.
    """
    from lsms_library import Country
    from lsms_library.local_tools import format_id, get_dataframe

    wave = Country('Nigeria', preload_panel_ids=False)[t]
    spec = wave.resources.get('labor')
    if spec is None:
        raise ValueError(f'No Nigeria labor declaration for {t}')
    file = next(name for entry in spec['file'] for name, opts in entry.items()
                if opts['t'] == t)
    fields = list(spec['myvars'].values())
    data = get_dataframe(wave.file_path / 'Data' / file, convert_categoricals=False,
                         missing_codes=False, columns=['hhid', 'indiv', *fields])
    data = data.assign(t=t, i=data.hhid.map(format_id), pid=data.indiv.map(format_id))
    return data.set_index(['t', 'i', 'pid'])[fields]


def _payment(out, name, eligible, amount, period, *, screen=None, units=_PERIOD):
    """Route this component's answers and retain its independently reported period."""
    amount = amount.where(eligible)
    code = period.where(eligible).astype('Int64')
    response = pd.Series('no-answer', index=out.index, dtype='string')
    response.loc[~eligible] = 'not-asked'
    if screen is not None:
        out[name + 'Screen'] = screen.where(eligible).map(_YES_NO)
        response.loc[screen.eq(2)] = 'not-asked'
    response.loc[amount.notna()] = 'amount'
    response.loc[amount.eq(0)] = 'zero'
    out[name] = amount
    out[name + 'Response'] = response
    # The form asks for one interval. A blank unit supplies no count.
    out[name + 'Count'] = pd.Series(1, index=out.index, dtype='Int64').where(code.notna())
    out[name + 'UnitCode'] = code
    out[name + 'Unit'] = code.map(units)


def _visit(t, answers):
    w5 = t in ('2023Q3', '2024Q1')
    if not w5 and t not in ('2018Q3', '2019Q1'):
        raise NigeriaLaborError('Unexpected Nigeria labor visit')
    employers = _EMPLOYER_W5 if w5 else _EMPLOYER_W4
    domains = dict(recent=_YES_NO, screen=_YES_NO, apprentice=_YES_NO, extra=_YES_NO,
                   employer=employers, period=_PERIOD, span=_PERIOD)
    if w5:
        domains['status'] = _STATUS
    fields = [*domains, 'amount', 'benefit']
    if not set(fields).issubset(answers):
        raise NigeriaLaborError(f'Incomplete pay block in {t}')
    try:
        x = answers[fields].astype('float64')
    except (ValueError, TypeError):
        raise NigeriaLaborError(f'Invalid pay field in {t}') from None
    for field, codes in domains.items():
        if not x[field].dropna().isin(codes).all():
            raise NigeriaLaborError(f'Unknown {field} code in {t}')
    if x[['amount', 'benefit']].lt(0).any().any():
        raise NigeriaLaborError(f'Negative payment in {t}')

    # W4 Q12b1 opens the wage job. W5 Q51 checks employee status *after*
    # Q47 and is No for many people without a job. Q42 identifies the job.
    recorded = x.status.notna() if w5 else x.screen.eq(1)
    details = ['employer', 'apprentice', 'amount', 'period', 'extra', 'benefit', 'span']
    if x.loc[~recorded, details].notna().any().any():
        raise NigeriaLaborError(f'Job details outside the recorded jobs in {t}')
    job = x.loc[recorded]
    out = pd.DataFrame(index=job.index)
    out['job'] = 'main'
    out['JobScreen'] = job.screen.map(_YES_NO)
    out['WageWorkLast7Days'] = job.recent.map({1: True, 2: False}).astype('boolean')
    out['Apprentice'] = job.apprentice.map({1: True, 2: False}).astype('boolean')
    out['EmployerTypeCode'] = job.employer.astype('Int64')
    out['EmployerType'] = job.employer.map(employers)
    out['Currency'] = 'NGN'
    if w5:
        wage = job.status.isin([3, 4])
        out['EmploymentStatusCode'] = job.status.astype('Int64')
        out['EmploymentStatus'] = job.status.map(_STATUS)
        out['EarningsBasis'] = 'usual or expected earnings'
        out.loc[~wage, 'EarningsBasis'] = 'usual or expected earnings, net profit for a household business'
    else:
        wage = pd.Series(True, index=job.index)
        out['EmploymentStatusCode'] = pd.Series(pd.NA, index=job.index, dtype='Int64')
        out['EmploymentStatus'] = job.apprentice.map({1: 'apprentice', 2: 'employee'})
        out['EarningsBasis'] = 'last or expected cash payment'

    benefits = _PERIOD
    if t == '2023Q3':
        # Q49b only. Both W5 forms on p. 60 and the harvest file say 3.
        benefits = _PERIOD | {6: 'Quarter (4 months in file, 3 on form)'}
    _payment(out, 'Earnings', wage, job.amount, job.period)
    _payment(out, 'NonEmployeePay', ~wage, job.amount, job.period)
    _payment(out, 'InKindPay', wage & (t == '2018Q3'), job.benefit, job.span,
             screen=job.extra)
    _payment(out, 'OtherPay', wage & (t != '2018Q3'), job.benefit, job.span,
             screen=job.extra, units=benefits)
    _payment(out, 'NonEmployeeOtherPay', ~wage, job.benefit, job.span,
             screen=job.extra, units=benefits)
    return out.set_index('job', append=True)


def labor(df):
    """Wave hook for paired household visits, one record per main job."""
    if (df.empty or not df.index.is_unique or list(df.index.names) != ['t', 'i', 'pid']
            or df.index.to_frame(index=False).isna().any().any()):
        raise NigeriaLaborError('Missing or repeated Nigeria labor member keys')
    return pd.concat([_visit(t, group)
                      for t, group in df.groupby(level='t', sort=False, observed=True)])
