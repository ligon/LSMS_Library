"""Section E annual wage jobs, separate from ganyu (GH #2275)."""

from pathlib import Path

import pandas as pd

from lsms_library._formatting_leaf import load_callable

_DROP_REFRESH = load_callable(Path(__file__).with_name('malawi.py'), 'drop_ihps24_refreshed')
_STATUS = 'Malawi::labor::wage-job'
_ANSWER = {1: 'Yes', 2: 'No'}
_UNIT = {3: 'Day', 4: 'Week', 5: 'Month'}
_EMPLOYER = {
    1: 'Private company', 2: 'Private individual', 3: 'Government',
    4: 'State-owned enterprise', 5: 'MASAF or public works programme',
    6: 'Church or religious organization', 7: 'Political party', 8: 'Other',
}
_MAIN = {
    '2004-05': _EMPLOYER | {6: 'Other', 7: _EMPLOYER[6], 8: _EMPLOYER[7]},
    '2019-20': _EMPLOYER | {9: 'Federal government', 10: 'Provincial government',
                           11: 'Local government'},
    '2024-25': _EMPLOYER | {9: 'Central government', 11: 'Local government'},
}


class MalawiLaborError(Exception):
    """Refuse a malformed job block even on the partial-wave fallback."""


def _members(df, wave):
    if wave == '2024-25':
        df = _DROP_REFRESH(df)
    if (df.empty or list(df.index.names) != ['t', 'i', 'pid']
            or not df.index.is_unique or df.index.to_frame(index=False).isna().any().any()):
        raise MalawiLaborError('Expected one Section E row per roster member')
    return df


def labor_inputs(wave):
    """Original Section E answers at person grain, including No and blank screens."""
    from lsms_library import Country, missing_codes
    from lsms_library.local_tools import df_data_grabber

    w = Country('Malawi', preload_panel_ids=False)[wave]
    spec = w.resources['labor']
    files = w.column_mapping('labor', spec)
    files.pop('df_edit')
    frames = []
    with missing_codes.native():
        for filename, mapping in files.items():
            raw = df_data_grabber(w.file_path / 'Data' / filename, mapping['idxvars'],
                                  convert_categoricals=False, missing_ok=len(files) > 1,
                                  **mapping['myvars'])
            frames.append(raw.rename(columns=spec['myvars']))
    data = pd.concat(frames, keys=[wave] * len(frames), names=['t'])
    return _members(data, wave)


def _payment(out, name, amount, count, unit, skipped):
    if amount.lt(0).any() or not unit.dropna().isin(_UNIT).all():
        raise MalawiLaborError(f'Invalid {name} or payment unit')
    response = pd.Series('no-answer', index=out.index, dtype='string')
    response.loc[skipped] = 'not-asked'
    response.loc[amount.notna()] = 'amount'
    response.loc[amount.eq(0)] = 'zero'
    out[name] = amount.astype('Float64')
    out[name + 'Response'] = response
    out[name + 'Count'] = count.astype('Int64')
    out[name + 'UnitCode'] = unit.astype('Int64')
    out[name + 'Unit'] = unit.map(_UNIT).astype('string')

    # Count is the number of units in the payment. Never force it to one.
    # Some long day counts fit within a year. Flag without replacing either value.
    issue = pd.Series(pd.NA, index=out.index, dtype='string')
    issue.loc[count.gt(31)] = 'over-31'
    issue.loc[count.gt(unit.map({3: 365, 4: 52, 5: 12}))] = 'over-year'
    period_expected = amount.notna() if name == 'Earnings' else amount.gt(0)
    issue.loc[(period_expected | count.notna() | unit.notna())
              & (count.isna() | unit.isna())] = 'incomplete'
    issue.loc[count.le(0)] = 'nonpositive'
    out[name + 'PeriodIssue'] = issue


def _job(people, wave, secondary):
    """E32–43 repeat the main job's questions with their own employer and periods."""
    offset = 14 if secondary else 0
    screen = 'e32' if secondary else ('e18' if wave <= '2010-11' else 'e06_4')
    checked = wave == '2013-14' and not secondary
    early = wave == '2004-05'
    fields = {'screen': screen, 'employer': f'e{21 + offset}',
              'pay': f'e{25 + offset}', 'count': f'e{26 + offset}a',
              'unit': f'e{26 + offset}b', 'other': f'e{27 + offset}',
              'other_count': f'e{28 + offset}a', 'other_unit': f'e{28 + offset}b'}
    if checked:
        fields['check'] = 'e18'
    if not early:
        fields['apprentice'] = f'e{29 + offset}'
    # These job codes or work durations sometimes stand alone. Ignore
    # standalone period labels and who decides how to spend the pay.
    if early:
        details = ['e19', 'e20', 'e22a', 'e23', 'e24']
    else:
        details = ['e33b', 'e34b'] if secondary else ['e19b', 'e20b']
        details += [f'e{n + offset}' for n in [22, 23, 24]]
        if wave >= '2013-14':
            details.append(f'e{24 + offset}_1')
    if not set([*fields.values(), *details]).issubset(people):
        raise MalawiLaborError(f'Incomplete Section E job block in {wave}')

    # Some files encode skipped secondary payments and counts as a literal dot.
    x = people[list(fields.values())].rename(columns={v: k for k, v in fields.items()})
    try:
        x = x.replace(r'^\s*\.?\s*$', float('nan'), regex=True).astype('float64')
    except (ValueError, TypeError):
        raise MalawiLaborError(f'Invalid numeric job answer in {wave}') from None
    employers = _EMPLOYER if secondary else _MAIN.get(wave, _EMPLOYER)
    for field in ['screen', 'check', 'apprentice', 'employer']:
        if field in x and not x[field].dropna().isin(
                employers if field == 'employer' else _ANSWER).all():
            raise MalawiLaborError(f'Unknown {field} code in {wave}')

    # The occupational classifications vary and can contain text or
    # special negative codes. Only positive numeric details support a row.
    detail = people[details].apply(pd.to_numeric, errors='coerce').gt(0).any(axis=1)
    employee = x.screen.eq(1) | x.employer.notna() | x.pay.gt(0) | x.other.gt(0)
    keep = employee | x.pay.eq(0) | detail
    if not early:
        keep |= x.apprentice.eq(1)
    job = x.loc[keep]
    out = pd.DataFrame(index=job.index)
    out['job'] = 'secondary_12m' if secondary else 'main_12m'
    out['JobScreen'] = job.screen.map(_ANSWER).astype('string')
    out['JobScreenConflict'] = job.screen.eq(2) & employee.loc[keep]
    if checked:
        out['JobScreenCheck'] = job.check.map(_ANSWER).astype('string')
        out['JobScreenConflict'] |= job.screen.eq(1) & ~job.check.eq(1)
    out['EmploymentStatus'] = pd.Series('employee', index=job.index, dtype='string').where(
        employee.loc[keep])
    out['Derivation'] = pd.Series(_STATUS, index=job.index, dtype='string').where(employee.loc[keep])
    out['EmployerTypeCode'] = job.employer.astype('Int64')
    out['EmployerType'] = job.employer.map(employers).astype('string')
    if not early:
        out['Apprentice'] = job.apprentice.map({1: True, 2: False}).astype('boolean')
    out['Currency'] = 'MWK'
    out['EarningsBasis'] = 'last payment'
    skipped = job['check' if checked else 'screen'].eq(2)
    _payment(out, 'Earnings', job.pay, job['count'], job.unit, skipped)
    _payment(out, 'OtherPay', job.other, job.other_count, job.other_unit, skipped)
    return out


def labor(df):
    """One row per annual wage job on the same person key as household_roster."""
    if 't' not in df.index.names or df.index.get_level_values('t').nunique() != 1:
        raise MalawiLaborError('Expected one Malawi wave')
    wave = df.index.get_level_values('t')[0]
    data = _members(df, wave)
    slots = [False] if wave == '2004-05' else [False, True]
    jobs = pd.concat([_job(data, wave, secondary) for secondary in slots])
    jobs['SampleComponent'] = 'IHPS' if wave == '2013-14' else 'IHS'
    if wave >= '2016-17':
        jobs.loc[~jobs.index.get_level_values('i').str.startswith('cs-'), 'SampleComponent'] = 'IHPS'
    for field, name in [('visit', 'Visit'), ('qx_type', 'QuestionnaireType'),
                        ('interview_status', 'InterviewStatusCode')]:
        if field in data:
            jobs[name] = data[field].reindex(jobs.index).astype('Int64')
    return jobs.set_index('job', append=True)
