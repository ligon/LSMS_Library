"""Nigeria jobs at planting and harvest (GH #2275).

The worker's own job block determines the payment columns. A household
business owner can answer Yes to the general wage question in the same
week. See CONTENTS.org for the questions and their routing by visit.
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
_EMPLOYER_W3 = {k: v for k, v in _EMPLOYER_W4.items() if k <= 9} | {11: 'Other'}
_EMPLOYER_LONG = _EMPLOYER_W3 | {10: 'Self-employed'}
_EMPLOYER_SHORT = _GOV | {
    4: 'Private sector, including paid apprentices', 5: 'NGO', 6: 'Cooperative',
    7: 'International organization or diplomatic mission', 8: 'Religious organization',
    9: 'Self-employed', 10: 'Other',
}
_EMPLOYER_HOUSEHOLD = _EMPLOYER_SHORT | {10: 'Household member', 11: 'Other'}
_NO_PAY = {
    1: 'Waiting for first payment', 2: 'Unpaid family worker',
    3: 'Apprenticeship or unpaid traineeship', 4: 'Labour paying off debt',
    5: 'Payment upon completion of work', 6: 'Owed by employer', 7: 'Other',
}
_EARLY = ('2010Q3', '2011Q1', '2012Q3', '2013Q1')
_W3 = ('2015Q3', '2016Q1')
ANNUAL_STATUS_KEY = 'Nigeria::labor::w3-annual-employer'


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
    file, overrides = next((name, opts) for entry in spec['file']
                           for name, opts in entry.items() if opts['t'] == t)
    # The harvest forms can renumber every question. Respect the same
    # per-file overrides as Wave.column_mapping, including harvest-only fields.
    mapping = spec['myvars'] | {k: v for k, v in overrides.items() if k != 't'}
    # Free text is used only inside the W3 conflict check.
    fields = list(dict.fromkeys(v for k, v in mapping.items() if not k.endswith('_text')))
    data = get_dataframe(wave.file_path / 'Data' / file, convert_categoricals=False,
                         missing_codes=False, columns=['hhid', 'indiv', *fields])
    data = data.assign(t=t, i=data.hhid.map(format_id), pid=data.indiv.map(format_id))
    return data.set_index(['t', 'i', 'pid'])[fields]


def inputs_w3_annual_status(wave=None):
    """Raw occupation, employer and payment fields for each inferred status."""
    if wave not in (None, '2015-16', '2016Q1'):
        raise KeyError(f'Annual employer inference applies to 2016Q1, got {wave!r}')
    x = labor_inputs('2016Q1')
    columns = ['s3q42', 's3q43b', 's3q48', 's3q49a', 's3q49b']
    inferred = derive_w3_annual_status(x.s3q42, x.s3q43b, x.s3q48)
    answers = x.loc[inferred.notna(), columns].assign(job='annual')
    return answers.set_index('job', append=True)


def derive_w3_annual_status(s3q42, s3q43b, s3q48):
    """Resolve only the annual code 9 conflict, without using the pay amount."""
    disputed = s3q42.eq(1) & s3q48.eq(9) & s3q43b.notna()
    # Q43b lists religion professionals (2460) and non-ordained religion
    # associate professionals (3470). Here alone use the release's employer
    # list. Elsewhere within this dispute, follow the printed Q48 list.
    religious = s3q43b.isin([2460, 3470])
    status = pd.Series(pd.NA, index=s3q42.index, dtype='string')
    status.loc[disputed & religious] = 'employee'
    status.loc[disputed & ~religious] = 'self-employed'
    return status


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


def _checked(t, answers, domains, detail=()):
    """Check each coded question against its own visit and job."""
    fields = [*domains, 'amount', 'benefit', *detail]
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
    return x


def _job_fields(job, slot, employers):
    """Return the same columns on single-visit and pooled reads."""
    out = pd.DataFrame(index=job.index)
    out['job'] = slot
    out['JobScreen'] = job.screen.map(_YES_NO)
    flags = {1: True, 2: False}
    out['WageWorkLast7Days'] = job.recent.map(flags).astype('boolean')
    if 'apprentice' in job:
        out['Apprentice'] = job.apprentice.map(flags).astype('boolean')
    else:
        out['Apprentice'] = pd.Series(pd.NA, index=job.index, dtype='boolean')
    out['EmployerTypeCode'] = job.employer.astype('Int64')
    out['EmployerType'] = job.employer.map(employers)
    out['Currency'] = 'NGN'
    # Some of these questions appear on only one of the five forms.
    for name, dtype in (
        ('EmploymentStatusCode', 'Int64'), ('EmploymentStatus', 'string'),
        ('PayScreen', 'string'), ('NoPayReasonCode', 'Int64'), ('NoPayReason', 'string'),
        ('PayClassification', 'string'), ('ExpectedPay', 'boolean'),
        ('EmployerConflict', 'boolean'), ('EmployerTypeInFile', 'string'),
        ('EmploymentStatusInferred', 'boolean'), ('Derivation', 'string'),
    ):
        out[name] = pd.Series(pd.NA, index=job.index, dtype=dtype)
    out['EarningsBasis'] = 'last or expected payment'
    return out


def _job_pay(t, out, job, wage, nonemployee):
    """Partition both components using this job's status and own periods."""
    benefits = _PERIOD
    if t == '2023Q3':
        # Q49b only. Both W5 forms on p. 60 and the harvest file say 3.
        benefits = _PERIOD | {6: 'Quarter (4 months in file, 3 on form)'}
    uncertain = ~(wage | nonemployee)
    _payment(out, 'Earnings', wage, job.amount, job.period)
    _payment(out, 'NonEmployeePay', nonemployee, job.amount, job.period)
    _payment(out, 'UnclassifiedPay', uncertain, job.amount, job.period)
    # Annual Q49 has no supplementary payment question. W4 planting
    # alone asks specifically for the value of in-kind payments.
    supplement = out.job.ne('annual')
    _payment(out, 'InKindPay', wage & (t == '2018Q3'), job.benefit, job.span,
             screen=job.extra)
    _payment(out, 'OtherPay', wage & supplement & (t != '2018Q3'), job.benefit, job.span,
             screen=job.extra, units=benefits)
    _payment(out, 'NonEmployeeOtherPay', nonemployee & supplement, job.benefit, job.span,
             screen=job.extra, units=benefits)
    _payment(out, 'UnclassifiedOtherPay', uncertain & supplement, job.benefit, job.span,
             screen=job.extra)
    return out.set_index('job', append=True)


def _visit(t, answers):
    w5 = t in ('2023Q3', '2024Q1')
    if not w5 and t not in ('2018Q3', '2019Q1'):
        raise NigeriaLaborError('Unexpected Nigeria labor visit')
    employers = _EMPLOYER_W5 if w5 else _EMPLOYER_W4
    domains = dict(recent=_YES_NO, screen=_YES_NO, apprentice=_YES_NO, extra=_YES_NO,
                   employer=employers, period=_PERIOD, span=_PERIOD)
    if w5:
        domains['status'] = _STATUS
    x = _checked(t, answers, domains)

    # W4 Q12b1 opens the wage job. W5 Q51 checks employee status *after*
    # Q47 and is No for many people without a job. Q42 identifies the job.
    recorded = x.status.notna() if w5 else x.screen.eq(1)
    details = ['employer', 'apprentice', 'amount', 'period', 'extra', 'benefit', 'span']
    if x.loc[~recorded, details].notna().any().any():
        raise NigeriaLaborError(f'Job details outside the recorded jobs in {t}')
    job = x.loc[recorded]
    out = _job_fields(job, 'main', employers)
    if w5:
        wage = job.status.isin([3, 4])
        out['EmploymentStatusCode'] = job.status.astype('Int64')
        out['EmploymentStatus'] = job.status.map(_STATUS)
        out['EarningsBasis'] = 'usual or expected earnings'
        out.loc[~wage, 'EarningsBasis'] = 'usual or expected earnings, net profit for a household business'
    else:
        wage = pd.Series(True, index=job.index)
        out['EmploymentStatus'] = job.apprentice.map({1: 'apprentice', 2: 'employee'})
        out['EarningsBasis'] = 'last or expected cash payment'

    return _job_pay(t, out, job, wage, ~wage)


def _employer_codes(t, slot):
    """The first harvest changes its list between main and second jobs."""
    if t in _W3:
        return _EMPLOYER_W3
    if t == '2013Q1':
        return _EMPLOYER_HOUSEHOLD
    if t == '2011Q1' and slot == 'main':
        # Q12 has one unlabelled code outside the printed list.
        return _EMPLOYER_SHORT | {12: None}
    return _EMPLOYER_LONG


def _receipt_status(out, job):
    """W1–2. The receipt screen allows cash or payment in other forms."""
    out['PayScreen'] = job.receipt.map(_YES_NO)
    out['NoPayReasonCode'] = job.reason.astype('Int64')
    out['NoPayReason'] = job.reason.map(_NO_PAY)
    own = out.EmployerType.eq('Self-employed')
    family = out.EmployerType.eq('Household member')
    external = job.employer.between(1, 9) & ~own
    unpaid = job.reason.isin([2, 3])
    waiting = external & job.receipt.eq(2) & job.reason.eq(1) & job.amount.notna()
    wage = (external & job.receipt.eq(1) & ~unpaid) | waiting
    out.loc[waiting, 'ExpectedPay'] = True
    out.loc[waiting, 'EarningsBasis'] = 'expected first payment'

    status = pd.Series(pd.NA, index=out.index, dtype='string')
    status.loc[wage] = 'employee'
    status.loc[job.reason.eq(2)] = 'unpaid family worker'
    status.loc[job.reason.eq(3)] = 'apprenticeship or unpaid traineeship'
    status.loc[own] = 'self-employed'
    status.loc[family] = 'household member'
    out['EmploymentStatus'] = status

    which = status.copy()
    which.loc[waiting] = 'awaiting first payment'
    which.loc[which.isna() & out.EmployerType.eq('Other')] = 'other employer'
    which.loc[which.isna() & job.employer.isna()] = 'missing employer'
    which.loc[which.isna() & out.EmployerType.isna()] = 'unlabelled employer'
    which.loc[which.isna() & job.receipt.isna()] = 'blank receipt screen'
    which.loc[which.isna() & job.receipt.eq(2)] = 'no receipt reported'
    which.loc[external & unpaid & job.receipt.eq(1)] = 'unpaid reason after Yes'
    out['PayClassification'] = which
    return wage, own | family | unpaid


def _weekly_status(out, job, written):
    """A write-in can conflict with a wage question. Keep the pay and flag it."""
    out['EmploymentStatus'] = pd.Series('employee', index=job.index, dtype='string')
    out.loc[job.apprentice.eq(1), 'EmploymentStatus'] = 'apprentice'
    unknown = job.screen.isna() & job.employer.isna()
    out.loc[unknown, 'EmploymentStatus'] = pd.NA
    out['PayClassification'] = 'wage job'
    out.loc[unknown, 'PayClassification'] = 'missing job screen and employer'

    # Q15b/Q28b are free text. Report only the conflict, never the wording.
    other = job.employer.eq(11)
    text = written.astype('string').str.lower()
    normalized = text.str.replace('[^a-z]+', '', regex=True)
    explicit = normalized.isin(['self', 'selfemployed', 'selfemployment', 'myself', 'selfemploy'])
    longer = text.str.contains(
        r'\b(?:own[\s-]+(?:account|business|enterprise|shop)|sole[\s-]+(?:trader|propriet\w*))\b',
        na=False)
    out['EmployerConflict'] = (explicit | longer).astype('boolean').where(
        other & text.str.strip().ne(''))
    out.loc[other & explicit, 'PayClassification'] = 'self-employment write-in'
    out.loc[other & longer & ~explicit, 'PayClassification'] = 'possible self-employment write-in'
    out.loc[out.EmployerConflict.fillna(False), 'EmploymentStatus'] = pd.NA


def _annual_job(t, answers):
    """The harvest-only W3 slot asks about a last payment for a past-year job."""
    block = answers.filter(regex='^annual_').rename(columns=lambda k: k[len('annual_'):])
    block['recent'] = answers['recent']
    # Q49 is the only payment here.
    block[['extra', 'benefit', 'span']] = float('nan')
    domains = dict(recent=_YES_NO, check=_YES_NO, screen=_YES_NO, period=_PERIOD,
                   employer=_EMPLOYER_SHORT)
    x = _checked(t, block, domains, ('occupation', 'industry', 'months', 'weeks', 'hours',
                                   'extra', 'span'))
    recorded = x.screen.eq(1)
    if x.loc[~recorded, ['employer', 'amount', 'period']].notna().any().any():
        raise NigeriaLaborError(f'Annual pay outside a recorded job in {t}')
    job = x.loc[recorded]
    out = _job_fields(job, 'annual', _EMPLOYER_SHORT)
    # The Q48 form omits parastatal, shifting labels from code 4.
    # The release reuses the weekly list. At 9 even worker status differs.
    out['EmployerTypeInFile'] = job.employer.map(_EMPLOYER_W3)
    out['EmployerConflict'] = job.employer.ge(4).astype('boolean').where(job.employer.notna())
    wage = job.employer.between(1, 8)
    out.loc[wage, 'EmploymentStatus'] = 'employee'
    out.loc[wage, 'PayClassification'] = 'wage job'
    out.loc[job.employer.eq(9), 'PayClassification'] = 'conflicting employer lists'
    out.loc[job.employer.eq(10), 'PayClassification'] = 'other employer'
    out.loc[job.employer.isna(), 'PayClassification'] = 'missing employer'

    inferred = derive_w3_annual_status(job.screen, job.occupation, job.employer)
    known = inferred.notna()
    religious = inferred.eq('employee').fillna(False)
    own = inferred.eq('self-employed').fillna(False)
    out.loc[known, 'EmploymentStatus'] = inferred.loc[known]
    out.loc[known, 'EmploymentStatusInferred'] = True
    out.loc[known, 'Derivation'] = ANNUAL_STATUS_KEY
    out.loc[religious, 'PayClassification'] = 'religious employer inferred from occupation'
    out.loc[own, 'PayClassification'] = 'self-employment inferred from annual form'
    return _job_pay(t, out, job, wage | religious, own)


def _early_job(t, answers, slot):
    """Preserve the main and second blocks, with both payment periods."""
    prefix = slot + '_'
    block = answers.filter(regex='^' + prefix).rename(columns=lambda k: k[len(prefix):])
    block['recent'] = answers['recent']
    employers = _employer_codes(t, slot)
    domains = dict(recent=_YES_NO, screen=_YES_NO, employer=employers,
                   period=_PERIOD, extra=_YES_NO, span=_PERIOD)
    if t in _EARLY:
        # One unlabelled 0 occurs in 2011Q1 Q17. Keep the original code.
        reasons = set(_NO_PAY)
        if t == '2011Q1' and slot == 'main':
            reasons.add(0)
        domains.update(receipt=_YES_NO, reason=reasons)
    else:
        if 'employer_text' not in block:
            raise NigeriaLaborError(f'Missing {slot} employer write-in field in {t}')
        domains['apprentice'] = _YES_NO
    x = _checked(t, block, domains, ('occupation', 'industry', 'months', 'weeks', 'hours'))
    # A broad work Yes or just a No to an allowance question establishes
    # no job. A Yes to a specific wage or second-job question does.
    keep = x.drop(columns=['recent', 'screen', 'extra']).notna().any(axis=1) | x.extra.eq(1)
    if slot == 'second' or t in _W3:
        keep |= x.screen.eq(1)
    job = x.loc[keep]
    out = _job_fields(job, slot, employers)
    if t in _EARLY:
        wage, nonemployee = _receipt_status(out, job)
    else:
        wage = pd.Series(True, index=job.index)
        nonemployee = ~wage
        _weekly_status(out, job, block.loc[keep, 'employer_text'])
    return _job_pay(t, out, job, wage, nonemployee)


def labor(df):
    """Wave hook for paired household visits, one record per job slot."""
    if (df.empty or not df.index.is_unique or list(df.index.names) != ['t', 'i', 'pid']
            or df.index.to_frame(index=False).isna().any().any()):
        raise NigeriaLaborError('Missing or repeated Nigeria labor member keys')
    frames = []
    for t, group in df.groupby(level='t', sort=False, observed=True):
        if 'recent' not in group:
            raise NigeriaLaborError(f'Missing seven-day work question in {t}')
        if t in _EARLY or t in _W3:
            frames.extend(_early_job(t, group, job) for job in ('main', 'second'))
            if t == '2016Q1':
                frames.append(_annual_job(t, group))
        else:
            frames.append(_visit(t, group))
    return pd.concat(frames)
