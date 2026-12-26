"""GH #1987 -- Uganda 2010-11 crop_production reads the harvest END month.

``CROP_COLMAPS['2010-11']`` declared ``month: None`` for both visits, although
AGSEC5A / AGSEC5B carry ``a5aq6f`` / ``a5bq6f`` ("In what month did the harvest
end?", value-labelled Jan..Dec).  So every 2010-11 row served ``harvest_month``
NA.  The fix is the two config values; the builder's existing 1-12 mask is what
keeps an invalid code (one recorded ``20`` in ``a5aq6f``) unresolved.

Three tiers:

* config pins -- always run; the defect was a config value;
* a synthetic call of ``crop_production_for_wave`` with the real 2010-11 map,
  both visits, with valid, invalid and missing months -- always run;
* the raw 2010-11 files through the builder twice, with and without the month
  -- cache/credential gated: the recovered counts and every non-month value
  unchanged.
"""
from __future__ import annotations

import copy
import importlib.util
import os
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.paths import countries_root

WAVE = '2010-11'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_1987', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC5A/5B')


@pytest.fixture(scope='module')
def ug():
    path = countries_root() / 'Uganda' / '_' / 'uganda.py'
    spec = importlib.util.spec_from_file_location('uganda_gh1987', path)
    mod = importlib.util.module_from_spec(spec)
    sys.path.insert(0, str(path.parent))
    try:
        spec.loader.exec_module(mod)
    finally:
        sys.path.remove(str(path.parent))
    return mod


@pytest.fixture()
def in_wave_dir():
    prev = os.getcwd()
    os.chdir(countries_root() / 'Uganda' / WAVE / '_')
    try:
        yield
    finally:
        os.chdir(prev)


# ---------------------------------------------------------------------------
# config pins
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('season, column', [('A', 'a5aq6f'), ('B', 'a5bq6f')])
def test_2010_11_month_is_wired(ug, season, column):
    conds = ug.CROP_COLMAPS[WAVE][season]['conditions']
    assert [c['month'] for c in conds] == [column]


def test_2009_10_still_declares_no_month(ug):
    """2009-10 AGSEC5A/5B carry no 6e / 6f; ``None`` stays the honest value."""
    for season in ('A', 'B'):
        assert [c['month'] for c in ug.CROP_COLMAPS['2009-10'][season]['conditions']] == [None]


# ---------------------------------------------------------------------------
# synthetic build with the real 2010-11 map
# ---------------------------------------------------------------------------

def _synthetic(ug, months_a, months_b):
    crop = next(iter(ug._crop_label_map()))
    unit = next(iter(ug._harvest_unit_map()))
    cond = next(iter(ug._harvest_condition_map()))

    def harvest(p, months):
        n = len(months)
        return pd.DataFrame({
            'HHID': [f'1000{k:06d}' for k in range(n)],
            'prcid': [1] * n, 'pltid': list(range(1, n + 1)), 'cropID': [crop] * n,
            f'{p}q6a': [5.0] * n, f'{p}q6b': [cond] * n, f'{p}q6c': [unit] * n,
            f'{p}q6d': [2.0] * n, f'{p}q6f': months,
            f'{p}q7a': [1.0] * n, f'{p}q7b': [cond] * n, f'{p}q7c': [unit] * n,
            f'{p}q8': [100.0] * n,
        })

    def roster(q, n):
        return pd.DataFrame({'HHID': [f'1000{k:06d}' for k in range(n)],
                             'prcid': [1] * n, 'pltid': list(range(1, n + 1)),
                             'cropID': [crop] * n, f'a4{q}q7': [1] * n})

    return (harvest('a5a', months_a), harvest('a5b', months_b),
            roster('a', len(months_a)), roster('b', len(months_b)))


def _build(ug, frames, colmap):
    df5a, df5b, df4a, df4b = frames
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return ug.crop_production_for_wave(
            WAVE, df5a, df5b, df4a, colmap, df4b=df4b,
            source_refs={'A': 'synthetic:gh1987-A', 'B': 'synthetic:gh1987-B'})


def _without_month(colmap):
    cm = copy.deepcopy(colmap)
    for season in ('A', 'B'):
        for c in cm[season]['conditions']:
            c['month'] = None
    return cm


def test_both_visits_serve_the_recorded_month_and_leave_invalid_unresolved(ug, in_wave_dir):
    frames = _synthetic(ug, [6.0, 20.0, np.nan, 12.0], [1.0, 0.0, 11.0])
    out = _build(ug, frames, ug.CROP_COLMAPS[WAVE]).reset_index()
    got = {(r.season, r.plot_id.rsplit('-', 1)[-1]): r.harvest_month
           for r in out.itertuples()}
    assert got[('A', '1')] == 6 and got[('A', '4')] == 12
    assert pd.isna(got[('A', '2')]), 'code 20 is not a month; it must stay unresolved'
    assert pd.isna(got[('A', '3')]), 'a missing month must stay missing'
    assert got[('B', '1')] == 1 and got[('B', '3')] == 11
    assert pd.isna(got[('B', '2')]), 'code 0 is not a month'
    assert out['harvest_month'].dtype == pd.Int64Dtype()


def test_month_changes_nothing_else(ug, in_wave_dir):
    frames = _synthetic(ug, [6.0, 20.0, np.nan, 12.0], [1.0, 0.0, 11.0])
    wired = _build(ug, frames, ug.CROP_COLMAPS[WAVE])
    unwired = _build(ug, frames, _without_month(ug.CROP_COLMAPS[WAVE]))
    assert unwired['harvest_month'].isna().all()
    pd.testing.assert_frame_equal(wired.drop(columns='harvest_month'),
                                  unwired.drop(columns='harvest_month'))


# ---------------------------------------------------------------------------
# held source, through the real builder
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@needs_data
def test_raw_2010_11_recovers_the_months_and_nothing_else_moves(ug, in_wave_dir):
    from lsms_library.local_tools import get_dataframe

    def raw(name):
        return get_dataframe(f'../Data/{name}.dta', convert_categoricals=False)

    frames = (raw('AGSEC5A'), raw('AGSEC5B'), raw('AGSEC4A'), raw('AGSEC4B'))
    wired = _build(ug, frames, ug.CROP_COLMAPS[WAVE])
    unwired = _build(ug, frames, _without_month(ug.CROP_COLMAPS[WAVE]))
    month = wired['harvest_month']
    per_visit = month.notna().groupby(level='season').sum().to_dict()
    # Reporter's counts (GH #1987): 10,902 of 11,638 A rows and 9,393 of
    # 9,413 B rows; the one a5aq6f == 20 stays NA.
    assert per_visit == {'A': 10902, 'B': 9393}
    assert wired.groupby(level='season').size().to_dict() == {'A': 11638, 'B': 9413}
    assert month.dropna().between(1, 12).all()
    pd.testing.assert_frame_equal(wired.drop(columns='harvest_month'),
                                  unwired.drop(columns='harvest_month'))
