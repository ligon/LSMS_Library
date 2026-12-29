"""GH #2129: Uganda 2009-10's Q6d and 2005-06's Q3d are ``crop_production.KgFactor``.

Both are the survey's "conversion factor into kg" (``a5aq6d`` / ``a5bq6d``;
``a7aq3d`` / ``a7bq3d``, the Farm-level rows of GH #2152).  Rulings of 2026-12-20
and 2026-12-21 kept them out of the kg ladder, in a column of their own, until
its screen refused a report more than 10x from the mass its unit's label states.
GH #2216 added that rule, so they are wired like every other wave's and the
stop-gap column is gone.  A reported 0 is not a weight and is NA.

Tiers: config, static and synthetic (always run); held AGSEC5A/5B and 7A/7B
(credential gated).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root
from lsms_library.transformations import harvest_kg_factors

WAVE = '2009-10'
Q6D = {'A': 'a5aq6d', 'B': 'a5bq6d'}


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2129', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC5A/5B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _source(season, q6d, qty=None):
    cm = ug.CROP_COLMAPS[WAVE][season]
    cond = cm['conditions'][0]
    n = len(q6d)
    crop = next(iter(ug._crop_label_map()))
    unit = next(iter(ug._harvest_unit_map()))
    f = {cm['hhid']: ['1000000001'] * n, cm['parcel']: [1] * n,
         cm['plot']: list(range(1, n + 1)), cm['crop']: [crop] * n,
         cond['qty']: qty or [5.] * n, cond['unit']: [unit] * n, cond['condition']: [20] * n,
         cond['qty_sold']: [2.] * n, cond['unit_sold']: [unit] * n,
         cond['condition_sold']: [20] * n, cond['value_sold']: [900.] * n,
         Q6D[season]: q6d}
    return pd.DataFrame(f)


def _build(season, frame, colmap=None):
    a, b = (frame, None) if season == 'A' else (None, frame)
    return ug.crop_production_for_wave(WAVE, a, b, None, colmap or ug.CROP_COLMAPS[WAVE],
                                       source_refs={'A': 'synthetic:A', 'B': 'synthetic:B'})


# ---------------------------------------------------------------------------
# config and static
# ---------------------------------------------------------------------------

def _bindings(colmaps):
    return {(w, s): [c.get('kg_factor') for c in cm[s]['conditions']]
            for w, cm in colmaps.items() for s in 'AB' if cm.get(s)}


def test_both_waves_bind_the_ladder_factor():
    crop = _bindings(ug.CROP_COLMAPS)
    assert (crop[WAVE, 'A'], crop[WAVE, 'B']) == ([Q6D['A']], [Q6D['B']])
    farm = _bindings(ug.FARM_CROP_COLMAPS)
    assert farm == {('2005-06', 'A'): ['a7aq3d'], ('2005-06', 'B'): ['a7bq3d']}
    # every wave and slot binds its report now
    assert all(all(v) for v in {**crop, **farm}.values())


def test_the_stop_gap_column_is_gone():
    """It was never in a release: removed, not deprecated."""
    pkg = Path(lsms_library.__file__).parent
    for path in (pkg / 'data_info.yml', countries_root() / 'Uganda' / '_' / 'data_scheme.yml',
                 Path(ug.__file__)):
        assert 'factor_raw' not in path.read_text().lower(), path


# ---------------------------------------------------------------------------
# synthetic builds
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('season', 'AB')
def test_zero_and_blank_are_nan(season):
    out = _build(season, _source(season, q6d=[100., 0., np.nan])).reset_index()
    got = out.sort_values('plot_id')['KgFactor'].tolist()
    assert got[0] == 100.0 and pd.isna(got[1]) and pd.isna(got[2])
    assert str(out['KgFactor'].dtype) == 'Float64'


def test_the_factor_alone_admits_no_row():
    frame = _source('A', q6d=[100., 100.], qty=[np.nan, 5.])
    cond = ug.CROP_COLMAPS[WAVE]['A']['conditions'][0]
    frame[cond['qty_sold']] = [np.nan, 2.]
    frame[cond['value_sold']] = [np.nan, 900.]
    out = _build('A', frame).reset_index()
    assert len(out) == 1 and out['KgFactor'].tolist() == [100.0]


def test_a_named_factor_column_absent_from_the_source_raises():
    frame = _source('A', q6d=[100.]).drop(columns=Q6D['A'])
    with pytest.raises(ug.CropColmapError, match=Q6D['A']):
        _build('A', frame)


@pytest.mark.parametrize('season', 'AB')
def test_unhs_annex_codes_do_not_change_unps(season):
    """GH #2217. The same numbers occur in this later survey."""
    raw = _source(season, q6d=[1.] * 6)
    cm = ug.CROP_COLMAPS[WAVE][season]
    slot = cm['conditions'][0]
    raw.loc[5, cm['crop']] = 850
    for key in ('condition', 'condition_sold'):
        raw[slot[key]] = [10, 15, 25, 30, 34, 20]
    for key in ('unit', 'unit_sold'):
        raw[slot[key]] = 74
    out = _build(season, raw).reset_index()
    assert len(out) == 5 and not out['j'].eq('Curry').any()
    assert out['condition'].eq('unknown_condition').all()
    assert out['u'].eq('Unknown').all()
    assert out[['Condition_sold', 'Unit_sold']].isna().all().all()


def _harvest_frame(df):
    df = df.copy()
    df.attrs['country'] = 'Uganda'
    return df


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

#: ``(wave, visit): (served rows, rows with a positive factor, refusals by reason)``,
#: cold, 2026-12-24, before GH #2217. Under the rule with no exception for a report of exactly 1,
#: ``off_label`` would be 8 / 15 (2005-06, visits A / B) and 31 / 15 (2009-10).
HELD = {
    ('2005-06', 'A'): (10714, 9677, {'above_max': 37, 'off_label': 8}),
    ('2005-06', 'B'): (11473, 10568, {'kg_unit_not_one': 42, 'above_max': 4, 'off_label': 7}),
    ('2009-10', 'A'): (11989, 10104, {'kg_unit_not_one': 78, 'year_like': 1, 'above_max': 28,
                                      'off_label': 18}),
    ('2009-10', 'B'): (10920, 9730, {'kg_unit_not_one': 25, 'above_max': 9, 'off_label': 12}),
}
FILES = {'2005-06': 'AGSEC7', '2009-10': 'AGSEC5'}


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave, season', sorted(HELD))
def test_held_reports_are_served_as_recorded_and_the_far_ones_refused(wave, season):
    from lsms_library.local_tools import get_dataframe
    raw = get_dataframe(
        str(countries_root() / 'Uganda' / wave / 'Data' / f'{FILES[wave]}{season}.dta'),
        convert_categoricals=False)
    a, b = (raw, None) if season == 'A' else (None, raw)
    cm = {**ug.CROP_COLMAPS, **ug.FARM_CROP_COLMAPS}[wave]
    out = ug.crop_production_for_wave(wave, a, b, None, cm,
                                      source_refs={'A': 'synthetic:A', 'B': 'synthetic:B'})
    rows, factors, reasons = HELD[wave, season]
    previous = out
    if (wave, season) == ('2005-06', 'B'):
        # The one newly mapped line has its own positive Q3d. The previous
        # counts and the full set of refusals must still hold.
        curry = out.index.get_level_values('j') == 'Curry'
        assert int(curry.sum()) == int(raw['a7bq2b'].eq(850).sum()) == 1
        assert (len(out), int(out['KgFactor'].notna().sum())) == (11474, 10569)
        previous = out.loc[~curry]
    assert (len(previous), int(previous['KgFactor'].notna().sum())) == (rows, factors)
    assert out['KgFactor'].dropna().gt(0).all()
    f = harvest_kg_factors(_harvest_frame(out))
    assert f['kg_reported_refused_reason'].dropna().value_counts().to_dict() == reasons
    # What is still served more than 10x from its label is a report of exactly 1.
    off = f[f['kg_used_off_label']]
    assert off['kg_per_unit'].eq(1.0).all() and off['KgFactorSource'].eq('reported').all()
