"""GH #1917 (A3, ruling 2026-12-11 item 4): unserved follow-ups count, Malawi and Tanzania.

A row answered No, or left unanswered, is a shock row when it records any answer
the instrument asks only of experienced shocks, whether the table serves that
answer or not.  Each wave reads those answers raw as ``_followup_<var>``; the
country rule counts them and drops them.  A blank string is not an answer.

Invented rows through the actual producers (Malawi YAML waves via
``Wave.grab_data``, the Tanzania 2008-15 script via ``runpy``), then the real
``Country._finalize_result``.
"""
import pandas as pd
import pytest

from tests.test_gh1834_unranked_shocks import (  # noqa: F401  (fixtures)
    _labels, _mw_module, _public, _short, _tz_section_r, malawi_wave, run_tz)


def _keys(frame):
    return {(_short(i), s) for _, i, s in frame.index}


def _no_raw_reads(frame):
    assert not [c for c in frame.columns if c.startswith('_followup_')]


def _append(raw, rows):
    return pd.concat([raw, pd.DataFrame(rows)], ignore_index=True)


def test_malawi_no_row_with_only_a_coping_specify_text_is_served(malawi_wave):
    raw = _mw_module('2010-11')
    # a/Earthquakes is answered No and carries nothing else; give it the text
    # (2010-11 has six such rows, "GANYU" and "REPORTED TO POLICE").
    raw.loc[raw['hh_u0a'].eq('Earthquakes'), 'hh_u04a_os'] = 'GANYU'
    # A blank or whitespace-only text is not an answer.
    raw = _append(raw, [dict(case_id='d', hh_u0a='Theft', hh_u01='No', hh_u04b_os=''),
                        dict(case_id='d', hh_u0a='Fire', hh_u01='No', hh_u04c_os='   ')])
    built = malawi_wave('2010-11', raw)
    _no_raw_reads(built)
    assert ('a', 'Earthquakes') in _keys(built)
    assert not {('d', 'Theft'), ('d', 'Fire')} & _keys(built)
    public = _public('Malawi', built)
    row = public[[(_short(i), s) == ('a', 'Earthquakes') for _, i, s in public.index]].iloc[0]
    assert row['Experienced'] == False  # noqa: E712
    assert pd.isna(row['Rank']) and pd.isna(row['HowCoped0']) and pd.isna(row['AffectedIncome'])


def test_malawi_2019_no_row_with_only_an_occurrence_count_is_served(malawi_wave):
    raw = _mw_module('2019-20')
    raw.loc[raw['hh_u0a'].eq('Earthquakes'), 'hh_u01_1'] = 2
    built = malawi_wave('2019-20', raw)
    _no_raw_reads(built)
    assert ('a', 'Earthquakes') in _keys(built)
    assert built.loc[[k for k in built.index if k[2] == 'Earthquakes'], 'Experienced'].eq(False).all()


def _mw_2004_unanswered(**answers):
    # b/Theft has no ab01 answer; IHS2 gives every unranked shock ab03 code 9.
    raw = _mw_module('2004-05')
    row = raw['ab02'].eq('Theft') & raw['case_id'].eq('b')
    raw.loc[row, 'ab03'] = 'Not ranked'
    for column, value in answers.items():
        raw.loc[row, column] = value
    return raw


@pytest.mark.parametrize('filler', ['Not ranked', 9])
def test_malawi_2004_not_ranked_is_evidence_before_the_all_null_drop(malawi_wave, filler):
    # GH #1957: the rank answer establishes membership even when its
    # decoded value and every other served field are missing.
    built = malawi_wave('2004-05', _mw_2004_unanswered(ab03=filler))
    _no_raw_reads(built)
    assert ('b', 'Theft') in _keys(built)
    assert built.loc[('2004-05', 'b', 'Theft')].isna().all()
    assert ('b', 'Theft') not in _keys(_public('Malawi', built))


def test_malawi_2004_who_was_affected_is_a_follow_up(malawi_wave):
    # "Who was affected" (ab05) is asked only of a ranked shock.  (The wave's
    # L2 cache is keyed on its config, not on the invented rows, hence a test
    # of its own.)
    built = malawi_wave('2004-05', _mw_2004_unanswered(ab03=None, ab05='Household only'))
    _no_raw_reads(built)
    assert ('b', 'Theft') in _keys(built)
    assert built['Experienced'].isna().sum() == 1


@pytest.mark.parametrize('column, value', [('hr_04', 'YES'), ('hr_05_1', 2005), ('hr_05_2', 'MARCH')])
def test_tanzania_upd_no_row_with_only_an_unserved_follow_up_is_served(run_tz, column, value):
    raw = _tz_section_r('2008-15', *_labels('2008-15'))
    fire = raw['hr_00'].eq('Fire')
    raw[column] = raw[column].astype(object)
    raw.loc[fire, column] = value
    built = run_tz('2008-15', raw)
    _no_raw_reads(built)
    assert ('h1', 'Fire') in _keys(built)
    assert built.loc[('2014-15', 'h1', 'Fire'), 'Experienced'] == False  # noqa: E712


def test_tanzania_upd_blank_text_is_not_an_answer(run_tz):
    raw = _tz_section_r('2008-15', *_labels('2008-15'))
    raw['hr_04'] = raw['hr_04'].astype(object)
    raw.loc[raw['hr_00'].eq('Fire'), 'hr_04'] = ' '
    built = run_tz('2008-15', raw)
    assert ('h1', 'Fire') not in _keys(built)
