"""Measured GH #1957 controls at the native and public shock grains."""
import warnings

import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.country import datetime_reports, grain_reports
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.shock_events import ShockDateWarning


pytestmark = pytest.mark.requires_s3


def test_ihs2_rank_fillers_at_the_code_label_and_final_grains():
    source = countries_root() / 'Malawi' / '2004-05' / 'Data' / 'sec_ab.dta'
    raw = get_dataframe(source, convert_categoricals=False)
    labelled = get_dataframe(source)
    yes = raw.ab01.eq(1)
    fillers = raw.ab01.isna() & raw.ab03.eq(9)
    assert yes.sum() == 49038 and fillers.sum() == raw.ab01.isna().sum() == 46
    assert labelled.loc[fillers, 'ab03'].eq('Not ranked').all()
    coping = raw[['ab07a', 'ab07b', 'ab07c']].eq(99)
    assert coping.sum().tolist() == [185, 22181, 27042]
    assert not coping.loc[~yes].any(axis=None)
    for answers, distinct, shared, n_yes in [(raw, 45, 1, 1), (labelled, 39, 3, 4)]:
        keys = pd.MultiIndex.from_frame(answers[['case_id', 'ab02']])
        assert keys[fillers].nunique() == distinct
        assert len(keys[fillers].intersection(keys[yes])) == shared
        assert keys[yes].isin(keys[fillers]).sum() == n_yes

    c = Country('Malawi')
    built = c['2004-05'].grab_data('shocks')
    assert len(built) == 49084
    assert built.isna().all(axis=1).sum() == 46
    assert built.index.duplicated().sum() == 109
    only_empty = built.index[built.Experienced.isna()].difference(
        built.index[built.Experienced.notna()])
    assert len(only_empty) == 36
    public = c.shocks(waves=['2004-05'])
    assert len(public) == 48939 and public.Experienced.all()
    assert public.index.is_unique and public.Experienced.notna().all()
    report, = grain_reports('Malawi', 'shocks')
    assert (report['rows'], report['dropped'], report['destroyed'],
            report['conflicting_groups']) == (49084, 109, 97, 94)


def test_ihs6_and_refresh_survey_last_dates_agree_on_the_entire_grid():
    root = countries_root() / 'Malawi' / '2024-25' / 'Data'
    cover = get_dataframe(root / 'Panel/hh_mod_a_filt_24.dta', convert_categoricals=False)
    refresh = cover.loc[cover.y4_hhid.map(format_id).isna(), ['y5_hhid', 'case_id']]
    assert len(refresh) == 815 and refresh.nunique().eq(815).all()
    panel = get_dataframe(root / 'Panel/hh_mod_u_24.dta', convert_categoricals=False)
    ihs6 = get_dataframe(root / 'Cross_Sectional/hh_mod_u.dta', convert_categoricals=False)
    twins = panel.merge(refresh, on='y5_hhid', validate='many_to_one')
    shared = ihs6[ihs6.case_id.isin(refresh.case_id)]
    dates = ['hh_u01_2a', 'hh_u01_2b']
    keys = ['case_id', 'hh_u0a']
    a = twins.set_index(keys)[dates].sort_index()
    b = shared.set_index(keys)[dates].sort_index()
    assert len(a) == 26080 and a.index.is_unique and b.index.is_unique
    assert a.notna().any(axis=1).sum() == a.notna().all(axis=1).sum() == 5449
    pd.testing.assert_frame_equal(a, b, check_dtype=False, check_exact=True)
    out = Country('Malawi').shocks(waves=['2024-25'])
    unranked = out.loc[out.Rank.isna(), ['Year', 'Month']]
    assert unranked.Year.notna().sum() == 60991
    assert unranked.notna().any(axis=1).sum() == 61038


def test_upd_reports_one_year_per_interview_and_keeps_early_dates():
    path = countries_root() / 'Tanzania' / '2008-15' / 'Data' / 'upd4_hh_r.dta'
    raw = get_dataframe(path, convert_categoricals=False)
    keys = ['round', 'r_hhid', 'hr_00']
    assert raw.hr_05_1.eq(2090).sum() == 2
    assert raw.loc[raw.hr_05_1.eq(2090), 'UPHI'].nunique() == 2
    interviews = raw.drop_duplicates(keys)
    assert interviews.hr_05_1.eq(2090).sum() == 1
    waves = ['2008-09', '2010-11', '2012-13', '2014-15']
    with warnings.catch_warnings(record=True) as seen:
        warnings.simplefilter('always', ShockDateWarning)
        out = Country('Tanzania').shocks()
    messages = [str(w.message) for w in seen if w.category is ShockDateWarning]
    assert len(messages) == 3
    reports = datetime_reports('Tanzania', 'shocks')
    assert sum(r['out_of_range'] for r in reports) == 1
    for rnd, (wave, start, count) in enumerate(zip(waves[:3], [2003, 2005, 2007],
                                                   [45, 24, 34]), 1):
        reported = interviews.loc[interviews['round'].eq(rnd), 'hr_05_1']
        served = out.xs(wave, level='t').Year
        expected = reported[reported < start].astype(int).sort_values().tolist()
        assert len(expected) == count
        assert served[served < start].sort_values().tolist() == expected
        year, = [r for r in reports if r['column'] == 'Year' and r['wave'] == wave]
        assert year['outside_window'] == count
        assert year['out_of_range'] == int(rnd == 2)
        assert year['n'] == len(served)
    assert not out.Year.isin([2090, 9999]).any()
