"""Tanzania NPS section E work questions and wage jobs (#2275). See CONTENTS.org for routing.

UPD already contains both 2014–15 samples. Expand only the wage slots
present on the form. The main job's lookback and the period of its last
(or expected) payment answer different questions.
"""

import pandas as pd

from lsms_library.local_tools import format_id


_UPD = {1: '2008-09', 2: '2010-11', 3: '2012-13', 4: '2014-15'}
_KEYS = {
    '2008-15': ('r_hhid', 'UPI'),
    '2019-20': ('sdd_hhid', 'sdd_indid'),
    '2020-21': ('y5_hhid', 'indidy5'),
}
_YES_NO = {1: 'Yes', 2: 'No'}
_PERIOD = {
    1: 'Hour', 2: 'Day', 3: 'Week', 4: 'Fortnight', 5: 'Month',
    6: 'Quarter', 7: 'Half Year', 8: 'Year',
}
_POSITION = {
    1: 'Permanent', 2: 'Fixed term of at least one year with pension',
    3: 'Fixed term of at least one year without pension',
    4: 'Temporary, seasonal or freelance with pension',
    5: 'Temporary, seasonal or freelance without pension', 6: 'Own account',
}
_EMPLOYER = {
    1: 'Central government', 2: 'Local government', 3: 'Parastatal',
    4: 'Political party', 5: 'Cooperative', 6: 'NGO',
    7: 'International organization', 8: 'Religious organization',
    9: 'Private sector', 10: 'Other',
}
_REASON = {1: 'Apprenticeship or unpaid traineeship', 2: 'Labor paying off debt', 3: 'Other'}

# The second job has its own payment screens and periods. A dash denotes
# a question outside this form and slot. UPD question numbers are he_*.
_PAY = 'employer paid reason pay period extra other span months weeks hours last position'.split()
_MAIN = {
    '2008-09': '41 46 47 48_1 48_2 49 50_1 50_2 -  -  -  51 -',
    '2010-11': '41 46 47 48_1 48_2 49 50_1 50_2 52 53 54 51 -',
    '2012-13': '41 46 47 48_1 48_2 49 50_1 50_2 52 53 54 55 56',
    '2014-15': '41 46 47 48_1 48_2 49 50_1 50_2 52 53 54 55 -',
    '2019-20': '29 33 34 35   35_2 36 37a  37b  38 39 40 41 -',
    '2020-21': '29 33 34 35a  35b  36 37a  37b  38 39 40 41 -',
}
_SECOND = {
    '2010-11': '63 68 69 70_1 70_2 71 72_1 72_2 73 74 75 76 -',
    '2012-13': '63 68 69 70_1 70_2 71 72_1 72_2 73 74 75 76 77',
    '2014-15': '63 68 69 70_1 70_2 71 72_1 72_2 73 74 75 76 -',
    '2019-20': '46 49 50 51a  51b  52 53a  53b  -  -  -  54 -',
    '2020-21': '46 49 50 51a  51b  52 53a  53b  -  -  -  54 -',
}
_SCREENS = {
    #          7d 12m check same second
    '2008-09': '24 25 - - -',
    '2010-11': '24 25 - - 62',
    '2012-13': '20 08 38 39 61',
    '2014-15': '17 05 37 39 61',
    '2019-20': '03 - 28 - 45',
    '2020-21': '03 - 28 - 45',
}


class TanzaniaLaborError(Exception):
    """An invalid person or wage record must fail the wave build."""


def _fields(wave, secondary):
    prefix = 'he_' if wave in _UPD.values() else 'hh_e'
    questions = (_SECOND if secondary else _MAIN)[wave].split()
    names = _PAY + ['recent', 'annual', 'check', 'same', 'second']
    return {name: prefix + number
            for name, number in zip(names, questions + _SCREENS[wave].split(), strict=True)
            if number != '-'}


def source_columns(folder):
    """Read only the numeric job fields and the roster keys."""
    columns = set(_KEYS[folder])
    if folder == '2008-15':
        columns.add('round')
    for wave in (_UPD.values() if folder == '2008-15' else [folder]):
        columns.update(_fields(wave, False).values())
        if wave in _SECOND:
            columns.update(_fields(wave, True).values())
    return sorted(columns)


def _response(amount, skipped, own):
    answer = pd.Series('no-answer', index=amount.index, dtype='string')
    answer.loc[skipped] = 'not-asked'
    answer.loc[amount.notna()] = 'amount'
    answer.loc[amount.eq(0)] = 'zero'
    answer.loc[own & amount.notna()] = 'status-conflict'
    return answer


def _job(people, wave, secondary):
    fields = _fields(wave, secondary)
    # Put structural blanks and Stata missings on the same float scale
    # before comparisons. A missing screen never counts as an explicit No.
    names = _PAY + ['recent', 'annual', 'check', 'same', 'second']
    try:
        x = people[list(fields.values())].set_axis(list(fields), axis=1)
        x = x.reindex(columns=names).astype('float64')
    except (ValueError, TypeError):
        raise TanzaniaLaborError('Tanzania/labor: invalid numeric field') from None
    reasons = _REASON
    if wave == '2020-21' and not secondary:
        reasons = _REASON | {3: 'Volunteer', 4: 'Other'}
    both_windows = wave in ('2012-13', '2014-15')
    domains = {k: _YES_NO for k in ['paid', 'extra', 'recent', 'annual', 'same', 'second']}
    domains.update(employer=_EMPLOYER, position=_POSITION, reason=reasons,
                   period=_PERIOD, span=_PERIOD, check=[1, 2, 3] if both_windows else [1, 2])
    for field, domain in domains.items():
        if not x[field].dropna().isin(domain).all():
            raise TanzaniaLaborError(f'Tanzania/labor: unknown {field} code in {wave}')
    if x[['pay', 'other']].lt(0).any().any():
        raise TanzaniaLaborError('Tanzania/labor: negative payment')

    details = x[_PAY].notna().any(axis=1)
    if secondary:
        gate = x.second
        routed = gate.eq(1)
    else:
        # Prefer a current job, including where the earlier job differs.
        gate = x.recent.fillna(x.annual).mask(x.annual.eq(1), 1)
        if both_windows:
            routed = x.check.isin([1, 2])
        elif wave in _UPD.values():
            routed = gate.eq(1)
        else:
            routed = x.check.eq(1)
    keep = details | routed | gate.eq(1)
    job = x.loc[keep]
    out = pd.DataFrame(index=job.index)
    out['JobScreen'] = gate.loc[keep].map(_YES_NO)
    out['ScreenOnly'] = ~(details | routed).loc[keep]
    out['ScreenConflict'] = ~gate.loc[keep].eq(1)
    out['JobWindow'] = pd.Series(pd.NA, index=job.index, dtype='string')
    if secondary:
        out['job'] = 'secondary'
        if wave == '2010-11':
            out['job'] = 'secondary_12m'
            out['JobWindow'] = '12 months'
    else:
        out['job'] = 'main'
        out.loc[job.annual.eq(1), ['job', 'JobWindow']] = ['main_12m', '12 months']
        out.loc[job.recent.eq(1), ['job', 'JobWindow']] = ['main_7d', '7 days']
        out['WorkLast7Days'] = job.recent.map(_YES_NO)
        out['WorkLast12Months'] = job.annual.map(_YES_NO)
        out['JobCheckCode'] = job.check.astype('Int64')
        out['SameJob'] = job.same.map(_YES_NO)
        if both_windows:
            # Code 1 indicates one affirmative screen, 2 both and 3 neither.
            count = job[['recent', 'annual']].eq(1).sum(axis=1)
            out['ScreenConflict'] |= job.check.notna() & job.check.ne(count.replace(0, 3))
        else:
            out['ScreenConflict'] |= job.check.eq(2)

    own = job.position.eq(6)
    out['EmploymentStatusCode'] = job.position.astype('Int64')
    out['Position'] = job.position.map(_POSITION)
    out['EmployerTypeCode'] = job.employer.astype('Int64')
    out['EmployerType'] = job.employer.map(_EMPLOYER)
    out['PayScreen'] = job.paid.map(_YES_NO)
    out['OtherPayScreen'] = job.extra.map(_YES_NO)
    out['NoPayReasonCode'] = job.reason.astype('Int64')
    out['NoPayReason'] = job.reason.map(reasons)
    denied = job.paid.eq(2) | job.reason.notna()
    out['PayConflict'] = ((denied & job.pay.notna())
                          | (job.reason.notna() & job.paid.eq(1)))
    out['OtherPayConflict'] = ((denied & (job.other.notna() | job.extra.eq(1)))
                               | (job.extra.eq(2) & job.other.notna()))
    # The later wage questions explicitly include apprenticeships.
    role = 'employee' if wave in ('2008-09', '2010-11') else 'employee or apprentice'
    status = pd.Series(role, index=job.index, dtype='string')
    status.loc[job.reason.eq(1)] = 'unpaid apprentice or trainee'
    if wave == '2020-21' and not secondary:
        status.loc[job.reason.eq(3)] = 'volunteer'
    status.loc[out.ScreenOnly | out.PayConflict | out.OtherPayConflict] = pd.NA
    status.loc[own] = 'own account'
    out['EmploymentStatus'] = status

    out['MonthsPerYear'] = job.months
    out['WeeksPerMonth'] = job.weeks
    out['HoursPerWeek'] = job.hours
    out['HoursLastWeek'] = job['last']
    out['Currency'] = 'TZS'
    out['EarningsBasis'] = 'last or expected payment'
    out['Earnings'] = job.pay.mask(own)
    out['SelfEmploymentPay'] = job.pay.where(own)
    out['EarningsResponse'] = _response(job.pay, job.paid.eq(2), own)
    out['EarningsUnitCode'] = job.period.astype('Int64')
    out['EarningsUnit'] = job.period.map(_PERIOD)
    out['OtherPay'] = job.other.mask(own)
    out['SelfEmploymentOtherPay'] = job.other.where(own)
    skipped = job.extra.eq(2) | (job.extra.isna() & job.paid.eq(2))
    out['OtherPayResponse'] = _response(job.other, skipped, own)
    out['OtherPayUnitCode'] = job.span.astype('Int64')
    out['OtherPayUnit'] = job.span.map(_PERIOD)
    return out.set_index('job', append=True)


def _people(source, folder, table, section):
    """Use the same round, household and person key for screens and jobs."""
    hh, person = _KEYS[folder]
    waves = source['round'].map(_UPD) if folder == '2008-15' else folder
    people = source.assign(t=waves, i=source[hh].map(format_id), pid=source[person].map(format_id))
    keys = ['t', 'i', 'pid']
    invalid = people[keys].isna() | people[keys].isin(['', '.'])
    if invalid.any().any() or people.duplicated(keys).any():
        raise TanzaniaLaborError(f'Tanzania/{table}: expected one section {section} row per identified person')
    return people.set_index(keys)


# Section B in the two later rosters retains a person when at least one
# of Sex, Age, Relationship or MonthsAway is present (wave data_info.yml).
_ROSTER_ITEMS = ['hh_b02', 'hh_b04', 'hh_b05', 'hh_b10']
_QUESTIONS = {
    'E': ['he_' + q for q in (
        '01 02 04 05 06 07 08 09 10 11 12 15 17 18 19 20 21 22 23 24 25 26 '
        '30 31 33 34 36_1 36_2 37 38 39 46 49 61 62 68 71 82 83 91 92 '
        '112 113 115 116 118 119 120 121 126 127 130'
    ).split()],
    'E1': ['hh_e' + q for q in (
        '01_1 01 03 05 06a 07 09 10 11 12 12a 13 15 16 17 18 19 20 22 25 '
        '26 28 33 36 45 49 52 58 59'
    ).split()],
    'E2': ['hh_e' + q for q in '201_1 201 203 204 205 206'.split()],
}


def _screen_items(folder, section):
    if section == 'B':
        return [] if folder == '2008-15' else _ROSTER_ITEMS
    items = _QUESTIONS[section]
    if folder == '2019-20':
        items = [q for q in items if q not in ('hh_e06a', 'hh_e12a')]
    return items


def screen_columns(folder, section):
    """Read only the link, roster evidence and activity or routing codes."""
    keys = list(_KEYS[folder])
    if folder == '2008-15':
        keys.append('round')
    return keys + _screen_items(folder, section)


def employment_screens(folder, **sections):
    """Join native Section E records to B before the sample and panel joins.

    E1 and E2 have separate questions, including two age checks. Test
    presence on the union of their person keys before aligning the answers
    to B, so even an entirely blank form is distinguished from no record.
    """
    forms = ('E',) if folder == '2008-15' else ('E1', 'E2')

    def section(name):
        people = _people(sections[name], folder, 'employment_screens', name)
        return people[_screen_items(folder, name)]

    roster = section('B')
    answers = pd.concat([section(name) for name in forms], axis=1, verify_integrity=True)
    if not answers.index.isin(roster.index).all():
        raise TanzaniaLaborError('Tanzania/employment_screens: Section E person missing from B')
    result = pd.DataFrame(index=roster.index)
    result['OnRoster'] = True if folder == '2008-15' else roster.notna().any(axis=1)
    result['SectionPresent'] = result.index.isin(answers.index)
    result = result.loc[result.OnRoster | result.SectionPresent]
    # The pooled script cache also serves individual rounds. Keep a cold
    # single-round request identical, with unasked questions left missing.
    questions = [q for group in _QUESTIONS.values() for q in group]
    codes = answers.reindex(columns=questions).astype('Int64').add_prefix('TZ_')
    return result.join(codes, validate='one_to_one')


def labor(source, folder):
    """Expand main and secondary wage questions under the roster's person key."""
    missing = set(source_columns(folder)) - set(source)
    if missing:
        raise TanzaniaLaborError(f'Tanzania/labor: missing source columns {sorted(missing)}')
    people = _people(source, folder, 'labor', 'E')
    jobs = []
    for wave, group in people.groupby(level='t', sort=False):
        jobs.append(_job(group, wave, secondary=False))
        if wave in _SECOND:
            jobs.append(_job(group, wave, secondary=True))
    return pd.concat(jobs)
