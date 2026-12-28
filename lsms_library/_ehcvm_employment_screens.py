"""EHCVM employment questions by roster member and interview (GH #2275)."""

import pandas as pd

from .ehcvm_employee_pay import EHCVMJobError


_COMMON = '06 07 08 09 11 12 13 14 15 17 18 19 20 23 27 28a 28b 50'.split()
_SPLIT_ONLY = '10 18a 23a 50a 50b'.split()
_NIGER_ROSTER = ['roster_sex', 'roster_relationship', 'roster_stated_age',
                 'roster_birth_year', 'roster_presence']


def _niger_roster(people):
    """Reproduce the 2021–22 roster's all-empty row drop on this release."""
    # Only the original s01 fields providing Sex, Relationship, Age (including
    # birth year) or MonthsSpent confer support. A literal "." is blank.
    # One retained row has only birth evidence, another has membership No
    # but both sex and relationship. Keep membership as a separate question.
    support = people[_NIGER_ROSTER].apply(pd.to_numeric, errors='coerce')
    served = support.notna().any(axis=1)
    if not people.loc[~served, 'EHCVM_s01q00aa'].eq(2).fillna(False).all():
        raise EHCVMJobError('An unexpected Niger roster record lacks all support')
    return served


def _screens(people, niger):
    if set(people.index.names) != {'t', 'v', 'i', 'pid'}:
        raise EHCVMJobError('Expected EHCVM roster member keys')
    waves = people.index.unique('t')
    if len(waves) != 1 or waves[0] not in ('2018-19', '2021-22'):
        raise EHCVMJobError('Expected one EHCVM interview wave')
    split = waves[0] == '2021-22'
    sections = ['s04a', 's04b', 's04c'] if split else ['s04']
    questions = ['EHCVM_s04q' + q for q in _COMMON]
    if split:
        questions += ['EHCVM_s01q00aa'] + ['EHCVM_s04q' + q for q in _SPLIT_ONLY]
    required = {'roster_row', 'vague', *questions}
    for section in sections:
        required.update([section + '_row', section + '_phase'])
    if niger and split:
        required.update(_NIGER_ROSTER)
    missing = required.difference(people)
    if missing:
        raise EHCVMJobError(f'Incomplete EHCVM employment sources, missing {sorted(missing)}')

    # Outer joins let us detect a newly answered line without a roster key.
    # Niger 4A contains 539 blank lines outside the roster households,
    # including 299 with no member number. They cannot identify a person.
    member = people.roster_row.notna()
    if not member.all():
        extra = people.loc[~member]
        linked = people.index[member].get_level_values('i')
        if (not (niger and split)
                or extra.index.get_level_values('i').isin(linked).any()
                or extra.s04a_row.isna().any()
                or extra[['s04b_row', 's04c_row', *questions]].notna().any().any()):
            raise EHCVMJobError('Employment record outside the EHCVM roster')
        people = people.loc[member]

    keys = people.index.to_frame(index=False)
    if (not people.index.is_unique or keys.isna().any().any()
            or any(col.astype('string').str.strip().eq('').any() for _, col in keys.items())):
        raise EHCVMJobError('Expected a unique, complete EHCVM member key')
    if not people.vague.isin([1, 2]).all():
        raise EHCVMJobError('Missing or invalid EHCVM roster phase')

    # A first-round request must have the same columns before and after
    # the second wave has been cached. Leave its unasked questions missing.
    columns = ['vague', 'EHCVM_s01q00aa'] + [
        'EHCVM_s04q' + q for q in sorted(_COMMON + _SPLIT_ONLY)]
    out = people.reindex(columns=columns).astype('Int64')
    out['OnRoster'] = _niger_roster(people) if niger and split else True
    # A file row with every work answer blank still proves presence. In the
    # combined first round no independent section membership can be observed.
    for part in 'ABC':
        out[f'Section4{part}Present'] = pd.Series(pd.NA, index=out.index, dtype='boolean')
    out['SectionPresent'] = False
    for section in sections:
        present = people[section + '_row'].notna()
        phase = people[section + '_phase']
        if not present.equals(phase.notna()) or phase.ne(people.vague).loc[present].any():
            raise EHCVMJobError(f'EHCVM {section} and roster phases disagree')
        if split:
            out[f'Section4{section[-1].upper()}Present'] = present.astype('boolean')
        out['SectionPresent'] |= present
    # The sections share the original grappe. Country obtains the current
    # cluster from sample() each time it serves these household records.
    out = out.droplevel('v')
    if not out.index.is_unique:
        raise EHCVMJobError('Duplicate EHCVM member key without the source cluster')
    return out


def employment_screens(people):
    """Both EHCVM waves of Burkina Faso and Mali."""
    return _screens(people, niger=False)


def niger_employment_screens(people):
    """Niger also has original roster entries outside the served roster."""
    return _screens(people, niger=True)
