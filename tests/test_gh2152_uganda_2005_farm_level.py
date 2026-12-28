"""GH #2152 (U13, ruled 2026-12-19) -- Uganda 2005-06 harvests on Farm-level rows.

2005-06 (UNHS) has no plot-level harvest.  AGSEC7A (second season of 2004,
first visit) and AGSEC7B (first season of 2005, second visit) record each
harvest per household, crop line and season.  They are served in
``crop_production`` with ``plot_id = 'Farm-level'`` and are never joined to the
plot roster (AGSEC4A / 4B allocate crops to plots without quantities, so a join
would multiply each harvest across the household's plots).  The line number is
the reported observation id; the sale has no unit of its own (``Unit_sold`` NA).

Tiers: config and synthetic builds (always run); held AGSEC7A/7B (credential
gated): totals by household x crop x season equal the source's, every row is
Farm-level, and ``harvest_kg`` keeps the rows.
"""
from __future__ import annotations

import copy
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as T
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

WAVE = '2005-06'


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2152', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC7A/7B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _codes():
    crop = {v: k for k, v in ug._crop_label_map().items()}
    unit = {v: k for k, v in ug._harvest_unit_map().items()}
    cond = {v: k for k, v in ug._harvest_condition_map().items()}
    return crop, unit, cond


def _source(season):
    """Five lines of one household plus one blank line, in the raw 7A/7B layout."""
    x = season.lower()
    crop, unit, cond = _codes()
    maize, beans = crop['Maize'], crop['Beans']
    sack, kg = unit['Sack (100 kgs)'], unit['Kg']
    dry, fresh = cond['dried_grain'], cond['fresh']
    return pd.DataFrame({
        'HHID': [1013000201.0] * 6,
        f'a7{x}q1': [1., 2., 3., 4., 5., np.nan],
        f'a7{x}q2a': ['MAIZE', 'MAIZE', 'BEANS', 'MANGOES', 'BEANS', ''],
        f'a7{x}q2b': [maize, maize, beans, 7560., beans, np.nan],
        f'a7{x}q3a': [sack, sack, kg, kg, 0., np.nan],
        f'a7{x}q3b': [2., 2., 30., 10., 0., 0.],
        f'a7{x}q3c': [dry, dry, fresh, fresh, 0., 0.],
        f'a7{x}q3d': [100., 100., 1., 1., 0., 0.],
        f'a7{x}q4a': [1., 0., np.nan, np.nan, 0., 0.],
        f'a7{x}q4b': [dry, 0., np.nan, np.nan, 0., 0.],
        f'a7{x}q5': [90000., np.nan, np.nan, np.nan, np.nan, np.nan],
    })


def _build(season, frame, colmap=None, df4a=None):
    a, b = (frame, None) if season == 'A' else (None, frame)
    return ug.crop_production_for_wave(
        WAVE, a, b, df4a, colmap or ug.FARM_CROP_COLMAPS[WAVE],
        source_refs={'A': 'synthetic:A', 'B': 'synthetic:B'})


@pytest.mark.parametrize('season', 'AB')
def test_household_crop_lines_are_farm_level_rows(season):
    out = _build(season, _source(season)).reset_index()
    # Lines 1-3 and 5; line 4's crop code is outside the codebook, line 6 is blank.
    assert out['production_obs'].tolist() == ['reported:1', 'reported:2', 'reported:3', 'reported:5']
    assert (out['plot_id'] == 'Farm-level').all() and (out['season'] == season).all()
    assert out['i'].unique().tolist() == ['1013000201']
    # Two equal maize lines stay two records (GH #1198).
    maize = out[out['j'] == 'Maize']
    assert len(maize) == 2 and maize['Quantity'].tolist() == [2.0, 2.0]
    # Q3d is the reported factor (GH #2129, since GH #2216's screen rule).
    assert maize['KgFactor'].tolist() == [100.0, 100.0]
    # The form has no sold unit; the sold condition is mapped.
    assert out['Unit_sold'].isna().all()
    assert maize['Condition_sold'].iloc[0] == 'dried_grain'
    assert maize['Value_sold'].iloc[0] == 90000.0
    # "IF NONE, WRITE 0": a zero harvest is served as recorded; unit 0 is Unknown,
    # condition 0 unknown, factor 0 NaN.
    none = out[out['production_obs'] == 'reported:5'].iloc[0]
    assert none['Quantity'] == 0 and none['u'] == 'Unknown'
    assert none['condition'] == 'unknown_condition' and pd.isna(none['KgFactor'])
    for col in ('intercropped', 'harvest_month', 'harvest_status', 'KgFactor_sold'):
        assert out[col].isna().all(), col
    assert out.set_index(['t', 'i', 'plot_id', 'j', 'u', 'condition', 'season',
                          'production_obs']).index.is_unique


@pytest.mark.parametrize('season', 'AB')
def test_unhs_annexes_keep_the_volume_range_and_decode_both_states(season):
    """GH #2217. A range is insufficient for a unit or sale weight."""
    raw = _source(season).iloc[:5].copy()
    q = f'a7{season.lower()}q'
    raw[q+'2b'] = 850
    raw[q+'3a'] = 74
    raw[q+'3b'] = 1.
    raw[q+'3c'] = [10, 15, 25, 30, 34]
    raw[q+'3d'] = np.nan
    raw[q+'4a'] = 1.
    raw[q+'4b'] = [34, 30, 25, 15, 10]
    frame = _build(season, raw)
    rows = frame.reset_index().sort_values('production_obs')
    terms = ['green', 'green_grain', 'fresh_grain', 'dry_at_harvest',
             'dry_at_harvest_in_pods']
    assert len(rows) == 5 and rows['j'].eq('Curry').all()
    assert rows['condition'].tolist() == terms
    assert rows['Condition_sold'].tolist() == terms[::-1]
    assert rows['u'].eq('Gologolo (four to five litres)').all()
    assert rows['Unit_sold'].isna().all()
    assert T.harvest_kg_factors(frame)['kg_per_unit'].isna().all()
    assert T.sold_kg_factors(frame)['kg_per_sold_unit'].isna().all()


def test_never_joined_to_the_plot_roster():
    """A roster passed in, even with an intercrop block declared, changes nothing."""
    frame = _source('A')
    plain = _build('A', frame)
    roster = pd.DataFrame({'HHID': [1013000201.0] * 3, 'a4aq2': [1, 1, 2],
                           'a4aq4': [1, 2, 1], 'a4aq7': [2, 2, 1],
                           'a4aq6': [_codes()[0]['Maize']] * 3})
    cm = copy.deepcopy(ug.FARM_CROP_COLMAPS[WAVE])
    cm['intercrop'] = {'hhid': 'HHID', 'parcel': 'a4aq2', 'plot': 'a4aq4',
                       'flag': 'a4aq7', 'crop': 'a4aq6'}
    joined = _build('A', frame, cm, df4a=roster)
    pd.testing.assert_frame_equal(joined, plain)
    assert len(joined) <= len(frame)


def test_a_farm_level_module_names_no_plot():
    cm = copy.deepcopy(ug.FARM_CROP_COLMAPS[WAVE])
    cm['A']['parcel'] = 'a7aq1'
    with pytest.raises(ug.CropColmapError):
        _build('A', _source('A'), cm)


def test_the_marker_is_the_transformations_spelling():
    assert ug._FARM_LEVEL == T._PLOT_FARM_LEVEL == 'Farm-level'


def test_wiring():
    assert set(ug.FARM_CROP_COLMAPS) == {WAVE} and WAVE not in ug.CROP_COLMAPS
    for season, x in (('A', 'a'), ('B', 'b')):
        cm = ug.FARM_CROP_COLMAPS[WAVE][season]
        assert cm['farm_level'] and cm['parcel'] is None and cm['plot'] is None
        assert (cm['production_id'], cm['crop']) == (f'a7{x}q1', f'a7{x}q2b')
        assert cm['conditions'] == [{
            'qty': f'a7{x}q3b', 'unit': f'a7{x}q3a', 'condition': f'a7{x}q3c',
            'kg_factor': f'a7{x}q3d', 'qty_sold': f'a7{x}q4a', 'unit_sold': None,
            'condition_sold': f'a7{x}q4b', 'value_sold': f'a7{x}q5', 'month': None}]
    assert ug.crop_visit_reference(WAVE, 'A') == (2004, 2)
    assert ug.crop_visit_reference(WAVE, 'B') == (2005, 1)
    script = (countries_root() / 'Uganda' / WAVE / '_' / 'crop_production.py').read_text()
    assert 'AGSEC7A.dta' in script and 'AGSEC7B.dta' in script
    assert 'AGSEC4' not in script.split('"""')[2], 'the plot roster must not be read'


def test_harvest_kg_keeps_a_farm_level_row_and_yield_kg_gives_it_none():
    crop = _build('A', _source('A'))
    kg = T.harvest_kg(crop)
    assert (kg.index.get_level_values('plot_id') == 'Farm-level').all()
    maize = kg.xs('Maize', level='j')['Harvest_kg']
    assert maize.sum() == pytest.approx(400.0)
    # Beside a plot row of the same household, only the plot row gets a yield.
    plot_row = crop.xs('reported:3', level='production_obs', drop_level=False).rename(
        index={'Farm-level': '1013000201-1-1'}, level='plot_id')
    both = pd.concat([crop, plot_row])
    plots = pd.DataFrame({'t': [WAVE], 'i': ['1013000201'], 'plot_id': ['1013000201-1-1'],
                          'Area': [0.5]}).set_index(['t', 'i', 'plot_id'])
    y = T.yield_kg(both, plots, on='plot')
    assert y.index.get_level_values('plot_id').tolist() == ['1013000201-1-1']
    assert y['Yield_kg'].tolist() == [pytest.approx(60.0)]
    assert T.yield_kg(crop, plots, on='plot').empty


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

#: Served rows per visit before the UNHS-only addition (cold, 2026-12-20).
HELD = {'A': 10714, 'B': 11473}


def _raw(season):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(countries_root() / 'Uganda' / WAVE / 'Data' / f'AGSEC7{season}.dta'),
                         convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('season', 'AB')
def test_held_totals_by_household_and_crop_equal_the_source(season):
    raw = _raw(season)
    out = _build(season, raw).reset_index()
    x = season.lower()
    num = lambda v: pd.to_numeric(raw[f'a7{x}q{v}'], errors='coerce')
    crop = ug._crop_label_map()
    assert 850 not in crop
    crop = {**crop, 850: 'Curry'}  # UNHS Annex 9, GH #2217
    j = num('2b').map(lambda k: crop.get(int(k)) if pd.notna(k) else None)
    keep = j.notna() & pd.concat([num('3b'), num('4a'), num('5')], axis=1).notna().any(axis=1)
    src = pd.DataFrame({'i': raw['HHID'].map(lambda v: str(int(v))), 'j': j,
                        'Quantity': num('3b'), 'Quantity_sold': num('4a'),
                        'Value_sold': num('5')})[keep]
    curry = num('2b').eq(850)
    assert int((keep & ~curry).sum()) == int(out['j'].ne('Curry').sum()) == HELD[season]
    assert int((keep & curry).sum()) == int(out['j'].eq('Curry').sum()) == int(season == 'B')
    assert len(out) == int(keep.sum()) == {'A': 10714, 'B': 11474}[season] and len(out) <= len(raw)
    assert (out['plot_id'] == 'Farm-level').all()
    cols = ['Quantity', 'Quantity_sold', 'Value_sold']
    want = src.groupby(['i', 'j'])[cols].sum(min_count=1)
    got = out.groupby(['i', 'j'])[cols].sum(min_count=1).astype('float64')
    pd.testing.assert_frame_equal(got.sort_index(), want.sort_index(), check_dtype=False)


@pytest.mark.requires_s3
@needs_data
def test_held_harvest_kg_keeps_every_household_crop_with_kilograms():
    """Every household-crop with positive kilograms is a Farm-level row of harvest_kg.

    harvest_kg drops a row whose kilograms are 0 or NaN (a zero harvest, or no
    factor), as in every wave, so the pairs are those of rows with positive kg.
    """
    out = pd.concat([_build(s, _raw(s)) for s in 'AB'])
    kg = T.harvest_kg(out)
    assert (kg.index.get_level_values('plot_id') == 'Farm-level').all()
    rowkg = (pd.to_numeric(out['Quantity'], errors='coerce')
             * T.harvest_kg_factors(out)['kg_per_unit'])
    pos = rowkg > 0
    pairs = set(zip(out.index.get_level_values('i')[pos], out.index.get_level_values('j')[pos]))
    assert set(zip(kg.index.get_level_values('i'), kg.index.get_level_values('j'))) == pairs
    assert kg['Harvest_kg'].sum() == pytest.approx(rowkg[pos].sum())
