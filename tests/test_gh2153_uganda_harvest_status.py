"""GH #2153 (U10, ruled 2026-12-19) -- Uganda crop_production.harvest_status.

An optional string column on the rows a crop record already yields: Q5.3
"Did you harvest [crop] from this plot?" (2018-19 on) where recorded --
``fully_harvested`` / ``partially_harvested`` / ``not_harvested`` -- else Q5.2
"Is crop still immature?" (2011-12 on) -- ``immature`` / ``mature``.  A
record with a status and no quantity, sale or value adds NO row.

Tiers: synthetic builds (always run), wiring (always run), held AGSEC5A / 5B
(credential gated).
"""
from __future__ import annotations

import ast
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2153', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC5A/5B')

HH = 'c84b673ff1804b62a4766dcfffa77d48'
CM = {season: {'production_id': None, 'hhid': 'hhid', 'parcel': 'parcelID', 'plot': 'pltid',
               'crop': 'cropID',
               'conditions': [{'production_slot': 1, 'qty': 'q1'},
                              {'production_slot': 2, 'qty': 'q2'}]}
      for season in ('A', 'B')}
STATUS = {'A': {'immature': 'imm', 'harvested': 'hv'}, 'B': {'immature': 'imm'}}


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _raw(imm, hv, q1, q2=None):
    n = len(imm)
    crop = next(iter(ug._crop_label_map()))
    return pd.DataFrame({'hhid': [HH] * n, 'parcelID': [1] * n, 'pltid': list(range(1, n + 1)),
                         'cropID': [crop] * n, 'imm': imm, 'hv': hv,
                         'q1': q1, 'q2': q2 if q2 is not None else [np.nan] * n})


def _build(raw, season='A', status=STATUS):
    a, b = (raw, None) if season == 'A' else (None, raw)
    return ug.crop_production_for_wave('2019-20', a, b, None, CM, status=status,
                                       source_refs={'A': 'synthetic:A', 'B': 'synthetic:B'}).reset_index()


def test_q53_where_recorded_else_q52():
    raw = _raw(imm=[2, 2, 2, 2, 1, np.nan], hv=[1, 2, 3, np.nan, np.nan, np.nan],
               q1=[5., 3., 0., 4., 2., 1.])
    out = _build(raw).sort_values('plot_id')
    assert out['harvest_status'].tolist()[:5] == ['fully_harvested', 'partially_harvested',
                                                  'not_harvested', 'mature', 'immature']
    assert pd.isna(out['harvest_status'].tolist()[5])
    assert str(out['harvest_status'].dtype) == 'string'


def test_a_season_with_only_q52():
    out = _build(_raw(imm=[2, 1], hv=[1, 1], q1=[5., 2.]), season='B').sort_values('plot_id')
    assert out['harvest_status'].tolist() == ['mature', 'immature']


def test_a_status_alone_adds_no_row():
    raw = _raw(imm=[2, 2], hv=[2, 1], q1=[np.nan, 4.])
    out = _build(raw)
    assert len(out) == 1 and out['harvest_status'].tolist() == ['fully_harvested']
    # The same records with no status wiring yield the same rows.
    pd.testing.assert_frame_equal(out.drop(columns='harvest_status'),
                                  _build(raw, status=None).drop(columns='harvest_status'))


def test_every_slot_row_of_a_record_carries_its_status():
    out = _build(_raw(imm=[2], hv=[2], q1=[5.], q2=[3.]))
    assert len(out) == 2 and set(out['harvest_status']) == {'partially_harvested'}


def test_no_status_wiring_serves_na():
    out = _build(_raw(imm=[2], hv=[1], q1=[5.]), status=None)
    assert out['harvest_status'].isna().all()


def test_a_named_status_column_that_is_absent_is_refused():
    raw = _raw(imm=[2], hv=[1], q1=[5.]).drop(columns='hv')
    with pytest.raises(ug.CropColmapError, match="'hv'"):
        _build(raw)


def test_wiring_every_wave_that_asks_passes_its_status():
    assert set(ug.CROP_STATUS) == {'2011-12', '2013-14', '2015-16', '2018-19', '2019-20'}
    for wave in ug.CROP_COLMAPS:
        script = (countries_root() / 'Uganda' / wave / '_' / 'crop_production.py').read_text()
        calls = [n for n in ast.walk(ast.parse(script)) if isinstance(n, ast.Call)
                 and getattr(n.func, 'id', None) == 'crop_production_for_wave']
        assert len(calls) == 1, wave
        passes = any(k.arg == 'status' for k in calls[0].keywords)
        assert passes == (wave in ug.CROP_STATUS), wave


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

def _held(wave, season):
    from lsms_library.local_tools import get_dataframe
    data = countries_root() / 'Uganda' / wave / 'Data'
    name = f'AGSEC5{season}.dta'
    path = data / 'Agric' / name.lower() if wave == '2019-20' else data / name
    return get_dataframe(str(path), convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', sorted(ug.CROP_STATUS))
@pytest.mark.parametrize('season', ['A', 'B'])
def test_held_status_is_the_records_own_answer(wave, season):
    raw = _held(wave, season)
    a, b = (raw, None) if season == 'A' else (None, raw)
    out = ug.crop_production_for_wave(wave, a, b, None, ug.CROP_COLMAPS[wave],
                                      status=ug.CROP_STATUS[wave],
                                      source_refs={season: f'held:{wave}:{season}'})
    plain = ug.crop_production_for_wave(wave, a, b, None, ug.CROP_COLMAPS[wave],
                                        source_refs={season: f'held:{wave}:{season}'})
    pd.testing.assert_frame_equal(out.drop(columns='harvest_status'),
                                  plain.drop(columns='harvest_status'))
    assert plain['harvest_status'].isna().all()
    sc = ug.CROP_STATUS[wave][season]
    values = set(out['harvest_status'].dropna())
    allowed = set(ug.HARVEST_STATUS_IMMATURE.values())
    if 'harvested' in sc:
        allowed |= set(ug.HARVEST_STATUS_HARVESTED.values())
    assert values <= allowed
    assert out['harvest_status'].notna().mean() > 0.99
