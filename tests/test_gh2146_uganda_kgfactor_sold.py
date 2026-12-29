"""GH #2146 (U12, ruled 2026-12-19) -- Uganda 2015-16 crop_production.KgFactor_sold.

The sold unit's reported kilograms per unit, UNPS Q7d ("Record conversion
factor into kg of quantity/unit sold": ``A5AQ7D`` in AGSEC5A, in capitals, and
``a5bq7d`` in AGSEC5B), served raw on the record's rows, 2015-16 only.  Never
filled from the harvest ``KgFactor`` (Q6d), never inferred; a reported 0 is
not a weight and is NaN, as for ``KgFactor``.  It admits no row.  The
sale-above-harvest check is the shared diagnostic's, so nothing here flags it.

Tiers: config and synthetic builds (always run); held AGSEC5A/5B (credential
gated).
"""
from __future__ import annotations

import copy
import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

WAVE = '2015-16'
Q7D = {'A': 'A5AQ7D', 'B': 'a5bq7d'}


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_2146', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC5A/5B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _source(season, q6d, q7d, qty=None, sold=None):
    cm = ug.CROP_COLMAPS[WAVE][season]
    cond = cm['conditions'][0]
    n = len(q7d)
    crop = next(iter(ug._crop_label_map()))
    unit = next(iter(ug._harvest_unit_map()))
    f = {cm['hhid']: ['1000000001'] * n, cm['parcel']: [1] * n,
         cm['plot']: list(range(1, n + 1)), cm['crop']: [crop] * n,
         cm['production_id']: list(range(1, n + 1)),
         cond['qty']: qty or [5.] * n, cond['unit']: [unit] * n, cond['condition']: [20] * n,
         cond['qty_sold']: sold or [2.] * n, cond['unit_sold']: [unit] * n,
         cond['condition_sold']: [20] * n, cond['value_sold']: [900.] * n,
         cond['month']: [6] * n, cond['year']: [2015] * n,
         cond['kg_factor']: q6d, cond['kg_factor_sold']: q7d}
    return pd.DataFrame(f)


def _build(season, frame, colmap=None):
    a, b = (frame, None) if season == 'A' else (None, frame)
    return ug.crop_production_for_wave(WAVE, a, b, None, colmap or ug.CROP_COLMAPS[WAVE],
                                       source_refs={'A': 'synthetic:A', 'B': 'synthetic:B'})


@pytest.mark.parametrize('season', 'AB')
def test_served_raw_zero_and_blank_are_nan_never_the_harvest_factor(season):
    out = _build(season, _source(season, q6d=[10., 10., 10.], q7d=[25., 0., np.nan])).reset_index()
    out = out.sort_values('plot_id')
    got = out['KgFactor_sold'].tolist()
    assert got[0] == 25.0 and pd.isna(got[1]) and pd.isna(got[2])
    assert out['KgFactor'].tolist() == [10.0, 10.0, 10.0]
    assert str(out['KgFactor_sold'].dtype) == 'Float64'


def test_a_sold_factor_alone_admits_no_row():
    frame = _source('A', q6d=[np.nan, 10.], q7d=[25., 25.], qty=[np.nan, 5.], sold=[np.nan, 2.])
    frame[ug.CROP_COLMAPS[WAVE]['A']['conditions'][0]['value_sold']] = [np.nan, 900.]
    out = _build('A', frame).reset_index()
    assert len(out) == 1 and out['KgFactor_sold'].tolist() == [25.0]


def test_a_named_sold_factor_column_absent_from_the_source_raises():
    frame = _source('A', q6d=[10.], q7d=[25.]).drop(columns=Q7D['A'])
    with pytest.raises(ug.CropColmapError, match=Q7D['A']):
        _build('A', frame)


def test_only_2015_16_is_wired():
    for wave, cm in ug.CROP_COLMAPS.items():
        for season in 'AB':
            names = [c.get('kg_factor_sold') for c in (cm.get(season) or {}).get('conditions', [])]
            want = [Q7D[season]] if wave == WAVE else [None] * len(names)
            assert names == want, (wave, season)


def test_declared_optional():
    import yaml

    class _L(yaml.SafeLoader):
        pass
    _L.add_multi_constructor('!', lambda loader, suffix, node: None)
    scheme = yaml.load((countries_root() / 'Uganda' / '_' / 'data_scheme.yml').read_text(), Loader=_L)
    tables = scheme.get('Data Scheme', scheme)
    assert tables['crop_production']['KgFactor_sold'] == {'type': 'float', 'optional': True}


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

#: Served rows carrying a positive Q7d, by visit (cold, 2026-12-20).
HELD = {'A': 2662, 'B': 1902}


def _raw(season):
    from lsms_library.local_tools import get_dataframe
    return get_dataframe(str(countries_root() / 'Uganda' / WAVE / 'Data' / f'AGSEC5{season}.dta'),
                         convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('season', 'AB')
def test_held_sold_factor_is_the_only_difference(season):
    raw = _raw(season)
    out = _build(season, raw)
    bare = copy.deepcopy(ug.CROP_COLMAPS[WAVE])
    bare[season]['conditions'][0].pop('kg_factor_sold')
    plain = _build(season, raw, bare)
    assert plain['KgFactor_sold'].isna().all()
    pd.testing.assert_frame_equal(out.drop(columns='KgFactor_sold'),
                                  plain.drop(columns='KgFactor_sold'))
    assert int(out['KgFactor_sold'].notna().sum()) == HELD[season]
    assert out['KgFactor_sold'].dropna().gt(0).all()
