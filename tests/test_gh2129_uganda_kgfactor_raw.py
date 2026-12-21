"""GH #2129 (U8, ruled 2026-12-20) -- Uganda 2009-10 crop_production.KgFactor_raw.

2009-10's harvest Q6d ("conversion factor into kg", ``a5aq6d`` / ``a5bq6d``)
is served as a RAW column the kg ladder does not read.  Wired as ``KgFactor``,
46 of the 138 reports more than 10x from their unit's stated mass pass the
reported-factor screen, so the ruling serves the answer under its own name and
moves no served kilogram.  A reported 0 is not a weight and is NA, as for
``KgFactor``; the column admits no row and is never copied into ``KgFactor``.

2005-06's harvest Q3d (``a7aq3d`` / ``a7bq3d``, AGSEC7A/7B, the Farm-level rows
of GH #2152) is served the same way (ruling 2026-12-21, PR #2206 review, until
GH #2216's stated-mass rule lands): wired as ``KgFactor`` it passed 23 of its
62 reports more than 10x from the stated weight.

Tiers: config, static and synthetic (always run); held AGSEC5A/5B and 7A/7B
(credential gated).
"""
from __future__ import annotations

import copy
import importlib.util
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

import lsms_library
from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root
from lsms_library.transformations import harvest_kg, harvest_kg_factors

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

def test_2009_10_q6d_is_raw_and_not_the_ladder_factor():
    """The mutant this pins: wiring 2009-10's Q6d as ``kg_factor``."""
    for wave, cm in ug.CROP_COLMAPS.items():
        for season in 'AB':
            conds = (cm.get(season) or {}).get('conditions', [])
            raw = [c.get('kg_factor_raw') for c in conds]
            if wave == WAVE:
                assert raw == [Q6D[season]], (wave, season)
                assert [c.get('kg_factor') for c in conds] == [None], (wave, season)
            else:
                assert raw == [None] * len(conds), (wave, season)


def test_2005_06_q3d_is_raw_and_not_the_ladder_factor():
    """The mutant this pins: wiring 2005-06's Q3d as ``kg_factor`` again before
    GH #2216's rule lands (ruling 2026-12-21)."""
    for season, x in (('A', 'a'), ('B', 'b')):
        conds = ug.FARM_CROP_COLMAPS['2005-06'][season]['conditions']
        assert [c.get('kg_factor_raw') for c in conds] == [f'a7{x}q3d'], season
        assert [c.get('kg_factor') for c in conds] == [None], season
    raw_waves = {w for w, cm in {**ug.CROP_COLMAPS, **ug.FARM_CROP_COLMAPS}.items()
                 for s in 'AB' for c in (cm.get(s) or {}).get('conditions', [])
                 if c.get('kg_factor_raw')}
    assert raw_waves == {'2005-06', WAVE}


def test_no_kg_rung_or_screen_names_the_column():
    """``harvest_kg`` / ``harvest_kg_factors`` / the screens read columns by
    name, so a name they never spell is a column they never read."""
    pkg = Path(lsms_library.__file__).parent
    for mod in ('transformations.py', 'quantity_audit.py', 'country.py', 'feature.py'):
        text = (pkg / mod).read_text()
        assert 'KgFactor_raw' not in text, mod
        # No prefix match either (e.g. startswith('KgFactor')) that would pick it up.
        assert not re.search(r"startswith\(\s*['\"]KgFactor", text), mod


def test_declared_optional():
    import yaml

    class _L(yaml.SafeLoader):
        pass
    _L.add_multi_constructor('!', lambda loader, suffix, node: None)
    scheme = yaml.load((countries_root() / 'Uganda' / '_' / 'data_scheme.yml').read_text(), Loader=_L)
    tables = scheme.get('Data Scheme', scheme)
    assert tables['crop_production']['KgFactor_raw'] == {'type': 'float', 'optional': True}
    canon = yaml.safe_load((Path(lsms_library.__file__).parent / 'data_info.yml').read_text())
    col = canon['Columns']['crop_production']['KgFactor_raw']
    assert col['type'] == 'float' and col['optional'] is True


# ---------------------------------------------------------------------------
# synthetic builds
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('season', 'AB')
def test_served_raw_zero_and_blank_are_nan_and_kgfactor_stays_empty(season):
    out = _build(season, _source(season, q6d=[100., 0., np.nan])).reset_index()
    out = out.sort_values('plot_id')
    got = out['KgFactor_raw'].tolist()
    assert got[0] == 100.0 and pd.isna(got[1]) and pd.isna(got[2])
    assert out['KgFactor'].isna().all()
    assert str(out['KgFactor_raw'].dtype) == 'Float64'


def test_the_raw_factor_alone_admits_no_row():
    frame = _source('A', q6d=[100., 100.], qty=[np.nan, 5.])
    cond = ug.CROP_COLMAPS[WAVE]['A']['conditions'][0]
    frame[cond['qty_sold']] = [np.nan, 2.]
    frame[cond['value_sold']] = [np.nan, 900.]
    out = _build('A', frame).reset_index()
    assert len(out) == 1 and out['KgFactor_raw'].tolist() == [100.0]


def test_a_named_raw_factor_column_absent_from_the_source_raises():
    frame = _source('A', q6d=[100.]).drop(columns=Q6D['A'])
    with pytest.raises(ug.CropColmapError, match=Q6D['A']):
        _build('A', frame)


def _harvest_frame(df):
    df = df.copy()
    df.attrs['country'] = 'Uganda'
    return df


def test_the_ladder_ignores_the_column_synthetic():
    """A factor wildly off its unit (1 kg per row) moves nothing."""
    out = _build('B', _source('B', q6d=[1., 1000., 3.]))
    plain = out.drop(columns='KgFactor_raw')
    f1 = harvest_kg_factors(_harvest_frame(out))
    f0 = harvest_kg_factors(_harvest_frame(plain))
    pd.testing.assert_frame_equal(f1, f0)
    k1 = harvest_kg(_harvest_frame(out))
    k0 = harvest_kg(_harvest_frame(plain))
    pd.testing.assert_frame_equal(k1, k0)
    assert k1.attrs.get('kg_factor_sources') == k0.attrs.get('kg_factor_sources')


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

#: Served rows carrying a positive Q6d, by visit (cold, 2026-12-20).
HELD = {'A': 10104, 'B': 9730}


def _raw(season):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(countries_root() / 'Uganda' / WAVE / 'Data' / f'AGSEC5{season}.dta'),
                         convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('season', 'AB')
def test_held_raw_factor_is_the_only_difference_and_moves_no_kilogram(season):
    raw = _raw(season)
    out = _build(season, raw)
    bare = copy.deepcopy(ug.CROP_COLMAPS[WAVE])
    bare[season]['conditions'][0].pop('kg_factor_raw')
    plain = _build(season, raw, bare)
    assert plain['KgFactor_raw'].isna().all()
    pd.testing.assert_frame_equal(out.drop(columns='KgFactor_raw'),
                                  plain.drop(columns='KgFactor_raw'))
    assert out['KgFactor'].isna().all()
    assert int(out['KgFactor_raw'].notna().sum()) == HELD[season]
    assert out['KgFactor_raw'].dropna().gt(0).all()
    k1 = harvest_kg(_harvest_frame(out))
    k0 = harvest_kg(_harvest_frame(out.drop(columns='KgFactor_raw')))
    pd.testing.assert_frame_equal(k1, k0)
    assert k1.attrs.get('kg_factor_sources') == k0.attrs.get('kg_factor_sources')


#: 2005-06 Farm-level rows carrying a positive Q3d, by visit (cold, step
#: ``ug16-f23``, 2026-12-21): the 20,245 that ``KgFactor`` carried before.
HELD_2005 = {'A': 9677, 'B': 10568}


def _raw_2005(season):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(countries_root() / 'Uganda' / '2005-06' / 'Data' / f'AGSEC7{season}.dta'),
                         convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('season', 'AB')
def test_held_2005_06_raw_factor_moves_no_kilogram(season):
    raw = _raw_2005(season)
    a, b = (raw, None) if season == 'A' else (None, raw)
    cm = ug.FARM_CROP_COLMAPS['2005-06']
    refs = {'A': 'synthetic:A', 'B': 'synthetic:B'}
    out = ug.crop_production_for_wave('2005-06', a, b, None, cm, source_refs=refs)
    bare = copy.deepcopy(cm)
    bare[season]['conditions'][0].pop('kg_factor_raw')
    plain = ug.crop_production_for_wave('2005-06', a, b, None, bare, source_refs=refs)
    assert plain['KgFactor_raw'].isna().all()
    pd.testing.assert_frame_equal(out.drop(columns='KgFactor_raw'),
                                  plain.drop(columns='KgFactor_raw'))
    assert out['KgFactor'].isna().all()
    assert int(out['KgFactor_raw'].notna().sum()) == HELD_2005[season]
    k1 = harvest_kg(_harvest_frame(out))
    k0 = harvest_kg(_harvest_frame(out.drop(columns='KgFactor_raw')))
    pd.testing.assert_frame_equal(k1, k0)
    assert k1.attrs.get('kg_factor_sources') == k0.attrs.get('kg_factor_sources')
