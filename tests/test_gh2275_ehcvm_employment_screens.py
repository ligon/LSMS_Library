"""Keep responses, file coverage and roster membership separate in EHCVM."""

import pandas as pd
import pytest

from lsms_library._ehcvm_employment_screens import (
    employment_screens, niger_employment_screens,
)
from lsms_library.ehcvm_employee_pay import EHCVMJobError


def _members(split=True):
    people = pd.DataFrame({
        't': '2021-22' if split else '2018-19', 'v': 'v', 'i': 'h',
        'pid': list('abcd'), 'vague': 1, 'roster_row': 1,
    }).set_index(['t', 'v', 'i', 'pid'])
    questions = '06 07 08 09 11 12 13 14 15 17 18 19 20 23 27 28a 28b 50'
    if split:
        questions += ' 10 18a 23a 50a 50b'
        people['EHCVM_s01q00aa'] = [2, None, 1, None]
        people['s04a_row'] = people['s04a_phase'] = [1, 1, 1, None]
        people['s04b_row'] = people['s04b_phase'] = [None, 1, 1, None]
        people['s04c_row'] = people['s04c_phase'] = [1, None, 1, None]
    else:
        people['s04_row'] = people['s04_phase'] = [1, 1, 1, None]
    for q in questions.split():
        people['EHCVM_s04q' + q] = None
    people['EHCVM_s04q27'] = [2, None, 1, None]
    people['EHCVM_s04q28b'] = [None, None, 9, None]
    people['EHCVM_s04q50'] = [None, None, 1, None]
    return people


@pytest.mark.parametrize('split', [False, True])
def test_blank_row_absent_section_and_two_conflicting_screens(split):
    out = employment_screens(_members(split))
    assert out.index.names == ['t', 'i', 'pid']
    assert 'v' not in out.columns
    assert out.SectionPresent.tolist() == [True, True, True, False]
    assert out.OnRoster.all()
    assert out.EHCVM_s04q27.isna().tolist() == [False, True, False, True]
    assert out.EHCVM_s04q27.iloc[0] == 2
    assert out.EHCVM_s04q28b.iloc[2] == 9 and out.EHCVM_s04q50.iloc[2] == 1
    if split:
        assert out.Section4BPresent.tolist() == [False, True, True, False]
        assert out.Section4CPresent.tolist() == [True, False, True, False]
        assert out.EHCVM_s01q00aa.iloc[0] == 2
    else:
        assert out.filter(regex='^Section4').isna().all().all()


def test_cluster_cannot_disambiguate_a_duplicate_person():
    people = _members()
    extra = people.iloc[[0]].rename(index={'v': 'another'}, level='v')
    with pytest.raises(EHCVMJobError, match='without the source cluster'):
        employment_screens(pd.concat([people, extra]))


def test_missing_source_duplicate_incomplete_key_and_phase_disagreement():
    people = _members()
    for broken in (people.drop(columns='s04c_row'), people.drop(columns='EHCVM_s04q27'),
                   pd.concat([people, people]), people.rename(index={'a': ' '}, level='pid'),
                   people.assign(s04a_phase=[1, 2, 1, None]), people.assign(s04b_phase=None)):
        with pytest.raises(EHCVMJobError):
            employment_screens(broken)


def test_niger_native_members_include_leavers_but_exclude_unlinked_lines():
    people = _members().assign(
        EHCVM_s01q00aa=[2, 2, 1, None], roster_sex=[1, None, 2, None],
        roster_relationship=[2, None, 3, None], roster_stated_age=None,
        roster_birth_year=['.', '.', '.', '2010'], roster_presence=None,
    )
    blank = people.iloc[[1]].rename(index={'h': 'outside'}, level='i').assign(
        roster_row=None, vague=None, EHCVM_s01q00aa=None, s04b_row=None, s04b_phase=None)
    out = niger_employment_screens(pd.concat([people, blank]))
    assert out.index.names == ['t', 'i', 'pid']
    assert 'v' not in out.columns
    assert out.OnRoster.tolist() == [True, False, True, True]
    assert out.EHCVM_s01q00aa.iloc[:2].tolist() == [2, 2]
    for extra in (blank.assign(EHCVM_s04q06=1), blank.assign(s04c_row=1)):
        with pytest.raises(EHCVMJobError):
            niger_employment_screens(pd.concat([people, extra]))
