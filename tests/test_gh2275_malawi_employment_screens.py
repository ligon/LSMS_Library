"""Malawi's roster and work section can each contain an unmatched person."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.countries.Malawi._ import malawi_employment_screens as work


def _lines(wave, rows):
    index = pd.MultiIndex.from_product(
        [[wave], ['test'], range(len(rows))], names=['t', 'i', 'pid'])
    return pd.DataFrame(rows, index=index)


def test_empty_work_row_and_no_work_row_are_different():
    source = _lines('2004-05', [
        dict(_roster_member=0, _section_member=0, MW_e02=''),
        dict(_roster_member=1, MW_b05a=6),
        dict(_roster_member=2, _section_member=2, MW_e02='x', MW_e08=0, MW_e18=2),
        dict(_roster_member=3, _section_member=3, MW_e02='X', MW_e08=0.25),
        dict(_section_member=4, MW_e16=2),
    ])
    out = work.employment_screens(source)
    assert out.OnRoster.tolist() == [True, True, True, True, False]
    assert out.SectionPresent.tolist() == [True, False, True, True, True]
    assert out.MW_e02.isna().tolist() == [True, True, False, False, True]
    assert out.MW_e16.dropna().tolist() == [2]
    assert out.MW_e02.dropna().tolist() == ['x', 'X']
    assert out.MW_e08.dropna().tolist() == [0, 0.25]
    assert out.MW_e18.dropna().tolist() == [2]
    assert not {'_roster_member', '_section_member'}.intersection(out)


def test_age_at_each_visit_and_off_route_answers_survive():
    source = _lines('2013-14', [
        dict(_roster_member=0, _section_member=0, MW_hh_b05a=4, MW_hh_b06_3a=5,
             MW_hh_e06_4=1, MW_hh_e18=2, MW_hh_e32=2),
        dict(_roster_member=1, _section_member=1, MW_hh_b06_3a=7,
             MW_hh_e06_4=2, MW_hh_e32=1),
    ])
    out = work.employment_screens(source)
    assert out.SampleComponent.eq('IHPS').all()
    assert out.MW_hh_b05a.dropna().tolist() == [4]
    assert out.MW_hh_b06_3a.tolist() == [5, 7]
    assert out.MW_hh_e06_4.tolist() == [1, 2]
    assert out.MW_hh_e18.dropna().tolist() == [2]
    assert out.MW_hh_e32.tolist() == [2, 1]


def test_refuse_a_dropped_section_or_a_duplicate_line():
    row = _lines('2010-11', [dict(_roster_member=1, _section_member=1)])
    for bad in (row.drop(columns='_section_member'),
                row.assign(_section_member=None),
                pd.concat([row, row])):
        with pytest.raises(work.MalawiScreenError):
            work.employment_screens(bad)


def test_wave_configuration_includes_the_ihps_cover_and_both_sections():
    c = ll.Country('Malawi', preload_panel_ids=False)
    for wave in c.waves:
        info = c[wave].resources['employment_screens']
        assert info['merge_on'] == ['i', 'pid']
        assert all(info[part]['converted_categoricals'] is False for part in info['dfs'])
    assert c['2024-25'].resources['employment_screens']['panel_cover']['file'] == (
        'Panel/hh_mod_a_filt_24.dta')
