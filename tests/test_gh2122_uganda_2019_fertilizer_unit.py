"""GH #2122 -- Uganda 2019-20 fertilizer quantities carry their recorded unit.

2019-20 is the one UNPS wave that asks a use unit for organic and inorganic
fertilizer (1 Kg / 2 Lts): ``s3aq04a`` / ``s3aq14a`` in AGSEC3A and
``s3bq04a`` / ``s3bq13a`` (sic: there is no ``s3bq14a``) in AGSEC3B.  The maps
named none of them, so ``plot_inputs_for_wave`` labelled every 2019-20
fertilizer quantity ``Kg``: litres included, and rows with no unit answer too.
Now a litre is ``Litre`` and a missing answer ``Unknown``.  Every other wave
prints the quantity in kg and keeps ``u = 'Kg'``.

A named unit column that is absent from the source now raises, because the
fallback label is invisible in the output.

Tiers: config pins and synthetic builds (always run); the held 2019-20
AGSEC3A/3B (credential gated).
"""
from __future__ import annotations

import copy
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as tr
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

UNITS_2019 = {('A', 'organic'): 's3aq04a', ('A', 'inorganic'): 's3aq14a',
              ('B', 'organic'): 's3bq04a', ('B', 'inorganic'): 's3bq13a'}


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2122', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC3A/3B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def test_2019_20_names_the_four_recorded_units():
    cm = ug.INPUT_COLMAPS['2019-20']
    got = {(s, blk): cm[s]['inputs'][blk].get('unit') for s, blk in UNITS_2019}
    assert got == UNITS_2019


@pytest.mark.parametrize('wave', ['2009-10', '2010-11', '2011-12', '2013-14',
                                  '2015-16', '2018-19'])
def test_other_waves_keep_the_printed_kg(wave):
    cm = ug.INPUT_COLMAPS[wave]
    for s in 'AB':
        for blk in ('organic', 'inorganic'):
            assert 'unit' not in cm[s]['inputs'][blk], (wave, s, blk)


def _season_frame(prefix, organic_unit, inorganic_unit, inorganic_unit_col):
    """Three plots per block: unit 1, unit 2, unit missing."""
    n = 3
    return pd.DataFrame({
        'hhid': ['h1'] * n, 'parcelID': [1] * n, 'pltid': [1, 2, 3],
        f'{prefix}04': [1] * n, f'{prefix}04a': organic_unit,
        f'{prefix}05': [10.0, 20.0, 30.0], f'{prefix}06': [2] * n,
        f'{prefix}07': [np.nan] * n, f'{prefix}08': [np.nan] * n,
        f'{prefix}13': [1] * n, f'{prefix}14': [1] * n,  # 1 = Nitrate
        inorganic_unit_col: inorganic_unit,
        f'{prefix}15': [1.0, 2.0, 3.0], f'{prefix}16': [2] * n,
        f'{prefix}17': [np.nan] * n, f'{prefix}18': [np.nan] * n,
        f'{prefix}22': [2] * n,
    })


def _build_2019(wave_map=None):
    a = _season_frame('s3aq', [1, 2, np.nan], [1, 2, np.nan], 's3aq14a')
    b = _season_frame('s3bq', [1, 2, np.nan], [1, 2, np.nan], 's3bq13a')
    cm = wave_map or ug.INPUT_COLMAPS['2019-20']
    return ug.plot_inputs_for_wave('2019-20', a, b, None, cm,
                                   source_refs={'A': 'synthetic:3A', 'B': 'synthetic:3B'})


def test_each_unit_code_is_served_and_a_missing_one_is_not_kg():
    flat = _build_2019().reset_index()
    for season in 'AB':
        for label in ('Organic Fertilizer', 'Nitrate Fertilizer'):
            rows = flat[(flat['season'] == season) & (flat['input'] == label)]
            got = dict(zip(rows['plot_id'], rows['u']))
            assert got == {'h1-1-1': 'Kg', 'h1-1-2': 'Litre', 'h1-1-3': 'Unknown'}, \
                (season, label, got)


def test_litres_never_enter_a_kg_total_when_volume_is_not_mass():
    pi = _build_2019()
    n = tr.nitrogen_kg(pi, volume_as_mass=False).reset_index()
    # Only plot 1's kg rows convert; the litre and the unknown-unit rows do not.
    assert sorted(n['plot_id']) == ['h1-1-1']
    assert n['Nitrogen_kg'].iloc[0] > 0


def test_2018_19_rows_keep_kg_without_a_unit_column():
    cm = ug.INPUT_COLMAPS['2018-19']
    a = _season_frame('s3aq', [1, 2, np.nan], [1, 2, np.nan], 's3aq14a')
    a = a.drop(columns=['s3aq04a', 's3aq14a'])
    out = ug.plot_inputs_for_wave('2018-19', a, None, None, cm,
                                  source_refs={'A': 'synthetic:3A'}).reset_index()
    fert = out[out['input'].isin(['Organic Fertilizer', 'Nitrate Fertilizer'])]
    assert len(fert) == 6 and (fert['u'] == 'Kg').all()


def test_a_named_unit_column_absent_from_the_source_raises():
    a = _season_frame('s3aq', [1, 2, np.nan], [1, 2, np.nan], 's3aq14a')
    a = a.drop(columns=['s3aq14a'])
    with pytest.raises(ug.CropColmapError, match='s3aq14a'):
        ug.plot_inputs_for_wave('2019-20', a, None, None, ug.INPUT_COLMAPS['2019-20'],
                                source_refs={'A': 'synthetic:3A'})


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@needs_data
def test_held_2019_20_units():
    from lsms_library.local_tools import get_dataframe
    base = countries_root() / 'Uganda' / '2019-20' / 'Data' / 'Agric'
    a = get_dataframe(str(base / 'agsec3a.dta'), convert_categoricals=False)
    b = get_dataframe(str(base / 'agsec3b.dta'), convert_categoricals=False)
    cm = ug.INPUT_COLMAPS['2019-20']
    old = copy.deepcopy(cm)
    for s in 'AB':
        for blk in ('organic', 'inorganic'):
            del old[s]['inputs'][blk]['unit']
    refs = {'A': 'synthetic:3A', 'B': 'synthetic:3B'}
    new_ = ug.plot_inputs_for_wave('2019-20', a, b, None, cm, source_refs=refs)
    old_ = ug.plot_inputs_for_wave('2019-20', a, b, None, old, source_refs=refs)
    pd.testing.assert_frame_equal(new_.drop(columns='u'), old_.drop(columns='u'))
    moved = pd.DataFrame({'season': new_.index.get_level_values('season'),
                          'old': old_['u'].to_numpy(), 'new': new_['u'].to_numpy()})
    moved = moved[moved['old'] != moved['new']]
    assert (moved['old'] == 'Kg').all()
    # Measured 2026-12-18 (1,708 rows in all): visit A 48 Litre (47 with a
    # positive quantity) + 6 Unknown, visit B 37 Litre (36 positive) + 3
    # Unknown, all from fertilizer rows.  The positive litre and missing-unit
    # counts are the issue's 5 + 42 / 4 + 2 (A) and 5 + 31 / 1 + 2 (B).
    assert moved.groupby(['season', 'new']).size().to_dict() == {
        ('A', 'Litre'): 48, ('A', 'Unknown'): 6,
        ('B', 'Litre'): 37, ('B', 'Unknown'): 3}
