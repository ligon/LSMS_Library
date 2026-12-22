"""Ethiopia ESS W1-W3 work dummies from hours: a blank answer serves NA (GH #2161).

Maintainer ruling 2026-12-21 (ledger ``sweep-missing-code-decisions-20261221``
§6 item 3): a blank hours answer serves the did-activity dummy NA; it serves
False only where a gate or screen question says the person did no such work.
ESS W1-W3 (``sect4_hh_w{1,2,3}``) ask hours only and put no per-activity gate
before them (``hh_s4q01`` marks members aged 7 or more; ``hh_s4q09`` asks about
employment over 12 months), so False comes from hours == 0 alone.  Before the
ruling ``Series.mask`` read a blank (NA) condition as a match and served False.
"""
import importlib.util
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root

ROOT = countries_root() / 'Ethiopia'
HOURS_WAVES = ('2011-12', '2013-14', '2015-16')
PAIRS = (('farm_hrs', 'farm_work'), ('SB_hrs', 'SOB_work'), ('wage_hrs', 'wage_work'))
W1_COLMAP = dict(
    hhid='household_id', pid='individual_id', dummy_from_hours=True,
    farm_hrs='hh_s4q04', sb_hrs='hh_s4q05', wage_hrs='hh_s4q07',
    industry='hh_s4q11_b', employed_gate='hh_s4q09', employed_no=2,
    working_age='hh_s4q01', working_age_marker='X')


@pytest.fixture(scope='module')
def eth():
    path = ROOT / '_' / 'ethiopia.py'
    sys.path.insert(0, str(path.parent))
    try:
        spec = importlib.util.spec_from_file_location('ethiopia_2161_dummy_test', path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


def _lab(farm, sob, wage):
    n = len(farm)
    return pd.DataFrame({
        'household_id': [f'10{k}' for k in range(n)], 'individual_id': ['1'] * n,
        'hh_s4q04': farm, 'hh_s4q05': sob, 'hh_s4q07': wage,
        'hh_s4q11_b': [np.nan] * n, 'hh_s4q09': [2.0] * n, 'hh_s4q01': ['X'] * n})


def test_blank_hours_serve_na_zero_serves_false(eth):
    nan = np.nan
    lab = _lab(farm=[5.0, 0.0, nan, 0.5, nan],
               sob=[nan, 3.0, 0.0, nan, nan],
               wage=[0.0, nan, 40.0, nan, nan])
    out = eth.people_last7days_for_wave('2011-12', lab, W1_COLMAP)
    assert len(out) == 5
    for col in ('farm_work', 'SOB_work', 'wage_work'):
        assert str(out[col].dtype) == 'boolean', col
    got = {col: out[col].astype(object).where(out[col].notna(), None).tolist()
           for col in ('farm_work', 'SOB_work', 'wage_work')}
    assert got == {'farm_work': [True, False, None, True, None],
                   'SOB_work': [None, True, False, None, None],
                   'wage_work': [False, None, True, None, None]}
    # A person with no hours at all has no dummy at all.
    assert out.iloc[4][['farm_work', 'SOB_work', 'wage_work']].isna().all()


def test_a_decoded_hours_code_serves_na(eth):
    """A decoded code (NA after the read) is a blank answer: NA, not False."""
    lab = _lab(farm=[np.nan, 98.0], sob=[np.nan, 1.0], wage=[0.0, 0.0])
    out = eth.people_last7days_for_wave('2011-12', lab, W1_COLMAP)
    assert out['farm_work'].isna().tolist() == [True, False]
    assert out['farm_work'].iloc[1] == True  # noqa: E712 -- a stored 98 is hours > 0
    assert out['SOB_work'].isna().tolist() == [True, False]


def test_a_wave_with_its_own_dummy_reads_it(eth):
    """W4-W5 read the per-activity screen (1 / 2), not the hours: False is its
    "no" alone, and a blank screen serves NA (it used to serve False)."""
    nan = np.nan
    lab = pd.DataFrame({'household_id': ['1', '2', '3'], 'individual_id': ['1', '1', '1'],
                        's4q05': [1, 2, nan], 's4q06': [nan, nan, nan],
                        's4q08': [2, 1, nan], 's4q09': [nan, 4.0, nan],
                        's4q12': [2, 2, nan], 's4q13': [nan, nan, nan]})
    colmap = dict(hhid='household_id', pid='individual_id',
                  farm_work='s4q05', sob_work='s4q08', wage_work='s4q12',
                  farm_hrs='s4q06', sb_hrs='s4q09', wage_hrs='s4q13')
    out = eth.people_last7days_for_wave('2018-19', lab, colmap)
    for col in ('farm_work', 'SOB_work', 'wage_work'):
        assert str(out[col].dtype) == 'boolean', col
    got = {col: out[col].astype(object).where(out[col].notna(), None).tolist()
           for col in ('farm_work', 'SOB_work', 'wage_work')}
    assert got == {'farm_work': [True, False, None],
                   'SOB_work': [False, True, None],
                   'wage_work': [False, False, None]}


@pytest.mark.requires_s3
def test_served_w4_w5_dummies_are_the_screen():
    """Served W4-W5: True / False / NA are the screen's 1 / 2 / blank,
    counted in the source (2018-19: 6,334 blanks per activity; 2021-22: 3,668)."""
    import lsms_library as ll
    from lsms_library.local_tools import get_dataframe
    df = ll.Country('Ethiopia').people_last7days(waves=['2018-19', '2021-22'])
    t = df.index.get_level_values('t')
    for wave, name, blanks in (('2018-19', 'sect4_hh_w4.dta', 6334), ('2021-22', 'sect4_hh_w5.dta', 3668)):
        src = get_dataframe(ROOT / wave / 'Data' / name, convert_categoricals=False)
        for var, work in (('s4q05', 'farm_work'), ('s4q08', 'SOB_work'), ('s4q12', 'wage_work')):
            code = pd.to_numeric(src[var], errors='coerce')
            served = df.loc[t == wave, work]
            assert str(served.dtype) == 'boolean', work
            assert int(code.isna().sum()) == int(served.isna().sum()) == blanks, (wave, work)
            assert int((served == True).sum()) == int((code == 1).sum()), (wave, work)  # noqa: E712
            assert int((served == False).sum()) == int((code == 2).sum()), (wave, work)  # noqa: E712


@pytest.mark.requires_s3
def test_served_dummies_follow_the_hours():
    """Served W1-W3: each dummy is NA exactly where its hours are NA, True
    where hours > 0, False where hours == 0."""
    import lsms_library as ll
    df = ll.Country('Ethiopia').people_last7days(waves=list(HOURS_WAVES))
    t = df.index.get_level_values('t')
    assert set(t) == set(HOURS_WAVES)
    for hours, work in PAIRS:
        h = df[hours].astype('Float64')
        w = df[work]
        assert str(w.dtype) == 'boolean', work
        assert (w.isna() == h.isna()).all(), work
        known = h.notna()
        assert (w[known].astype(bool) == (h[known] > 0).astype(bool)).all(), work
        assert int(w.isna().sum()) > 4000 * len(HOURS_WAVES), work
