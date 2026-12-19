"""GH #1988 -- Uganda plot_inputs reads the visit-B seed roster (AGSEC4B).

``plot_inputs_for_wave`` read seed only from AGSEC4A and stamped every seed row
``season='A'``.  AGSEC4B, the visit-B plot-crop roster, is held in every wave
and asks the same seed questions.  It is now read through
``INPUT_COLMAPS[t]['seed_B']`` with its own source identity (``'seed_B'``).

Tiers: config pins and synthetic builds (always run); the held 4B files
(credential gated): every column a ``seed_B`` map names exists, and the
visit-A rows are unchanged by reading 4B.
"""
from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root

WAVES = ('2009-10', '2010-11', '2011-12', '2013-14', '2015-16', '2018-19', '2019-20')


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_1988', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC4A/4B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


# ---------------------------------------------------------------------------
# config pins
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('wave', WAVES)
def test_every_wave_declares_a_visit_b_seed_map(wave):
    sb = ug.INPUT_COLMAPS[wave].get('seed_B')
    assert sb, f'{wave}: no seed_B map'
    sa = ug.INPUT_COLMAPS[wave]['seed']
    assert set(sb) >= {'hhid', 'parcel', 'plot', 'crop', 'seed_type', 'purchased'}
    # Every visit-specific question is the 4B one, never 4A's.
    for key in ('qty', 'unit', 'seed_type', 'purchased'):
        if key in sb:
            assert re.match(r'(a4bq|s4bq|abaq)', sb[key]), (wave, key, sb[key])
            assert sb[key] != sa.get(key), (wave, key)


def test_2015_16_quantity_is_the_sic_spelling():
    assert ug.INPUT_COLMAPS['2015-16']['seed_B']['qty'] == 'abaq11a'


def test_2009_10_and_2010_11_declare_no_seed_quantity():
    for wave in ('2009-10', '2010-11'):
        assert 'qty' not in ug.INPUT_COLMAPS[wave]['seed_B']
        assert 'unit' not in ug.INPUT_COLMAPS[wave]['seed_B']


# ---------------------------------------------------------------------------
# synthetic builds with the real 2011-12 map
# ---------------------------------------------------------------------------

def _roster(prefix, crop, qty, unit, stype, bought, plots=(1,)):
    n = len(plots)
    return pd.DataFrame({
        'HHID': ['1000000001'] * n, 'parcelID': [1] * n, 'plotID': list(plots),
        'cropID': [crop] * n, f'{prefix}q11a': [qty] * n, f'{prefix}q11b': [unit] * n,
        f'{prefix}q13': [stype] * n, f'{prefix}q10': [bought] * n,
    })


def _build(df4a, df4b, refs=None):
    refs = refs or {'seed': 'synthetic:4A', 'seed_B': 'synthetic:4B'}
    return ug.plot_inputs_for_wave('2011-12', None, None, df4a, ug.INPUT_COLMAPS['2011-12'],
                                   df4b=df4b, source_refs=refs)


def _crop_unit():
    crop, label = next(iter(ug._crop_label_map().items()))
    units = iter(ug._harvest_unit_map().items())
    return crop, label, next(units), next(units)


def test_one_plot_reports_distinct_seed_in_each_visit():
    crop, label, (u1, l1), (u2, l2) = _crop_unit()
    a = _roster('a4a', crop, 5.0, u1, 1, 2)
    b = _roster('a4b', crop, 3.0, u2, 2, 1)
    out = _build(a, b).reset_index().set_index('season')
    assert set(out.index) == {'A', 'B'}
    assert out.loc['A', 'Quantity'] == 5.0 and out.loc['A', 'u'] == l1
    assert out.loc['B', 'Quantity'] == 3.0 and out.loc['B', 'u'] == l2
    assert out.loc['A', 'Improved'] == False and out.loc['B', 'Improved'] == True  # noqa: E712
    assert out.loc['B', 'Purchased'] == True  # noqa: E712  (a4bq10 == 1)
    assert (out['j'] == label).all() and (out['input'] == 'Seed').all()
    assert (out['plot_id'] == '1000000001-1-1').all()


def test_visit_a_rows_are_unchanged_by_reading_visit_b():
    crop, _, (u1, _), (u2, _) = _crop_unit()
    a = _roster('a4a', crop, 5.0, u1, 1, 2, plots=(1, 2))
    b = _roster('a4b', crop, 3.0, u2, 2, 1, plots=(2, 3))
    both = _build(a, b)
    alone = _build(a, None)
    pd.testing.assert_frame_equal(both.xs('A', level='season', drop_level=False), alone)
    assert both.xs('B', level='season').shape[0] == 2


def test_no_visit_b_roster_serves_no_visit_b_seed():
    crop, _, (u1, _), _ = _crop_unit()
    out = _build(_roster('a4a', crop, 5.0, u1, 1, 2), None)
    assert set(out.reset_index()['season']) == {'A'}


def test_visit_b_unknown_plot_uses_its_own_source_identity():
    crop, _, (u1, _), _ = _crop_unit()
    b = _roster('a4b', crop, 3.0, u1, 2, 1)
    b['plotID'] = np.nan
    out = _build(None, b).reset_index()
    assert out['plot_id'].tolist() == ['unknown_plot']
    assert out['input_obs'].tolist() == ['row:synthetic:4B:0']
    with pytest.raises(ValueError, match='verified source reference'):
        _build(None, b, refs={'seed': 'synthetic:4A'})


def test_conflicting_units_are_never_summed():
    """Two visit-B rows for one plot-crop in different units are not added.

    2011-12 household 3103001004 reports cassava twice on parcel 6, plot 5: 5 Kg
    and 2 bundles.  The legacy reducer served "7 Kg"; the row and its flags are
    kept, the quantity is served NA (PR #2170 review).
    """
    crop, label, (u1, l1), (u2, _) = _crop_unit()
    b = pd.concat([_roster('a4b', crop, 5.0, u1, 2, 1), _roster('a4b', crop, 2.0, u2, 1, 2)],
                  ignore_index=True)
    row = _build(None, b).reset_index()
    assert len(row) == 1
    assert pd.isna(row.loc[0, 'Quantity']) and pd.isna(row.loc[0, 'Quantity_purchased'])
    assert row.loc[0, 'u'] == l1
    assert row.loc[0, 'Purchased'] == True and row.loc[0, 'Improved'] == True  # noqa: E712
    assert str(_build(None, b)['Quantity'].dtype) == 'Float64'
    # A quantity whose unit was not recorded is not added to kilograms either.
    unknown = b.copy()
    unknown.loc[1, 'a4bq11b'] = np.nan
    assert _build(None, unknown)['Quantity'].isna().all()


def test_same_unit_duplicates_are_still_summed():
    """The legacy sum is unchanged where the units agree (or only one row has a
    quantity): 2011-12 household 4083000206's maize, 50 Kg + 10 Kg -> 60."""
    crop, _, (u1, l1), (u2, _) = _crop_unit()
    same = pd.concat([_roster('a4b', crop, 50.0, u1, 1, 1), _roster('a4b', crop, 10.0, u1, 1, 2)],
                     ignore_index=True)
    row = _build(None, same).reset_index()
    assert (row.loc[0, 'Quantity'], row.loc[0, 'u'], row.loc[0, 'Purchased']) == (60.0, l1, True)
    one_qty = pd.concat([_roster('a4b', crop, 4.0, u1, 1, 1), _roster('a4b', crop, np.nan, u2, 1, 1)],
                        ignore_index=True)
    assert _build(None, one_qty)['Quantity'].tolist() == [4.0]


# ---------------------------------------------------------------------------
# held source
# ---------------------------------------------------------------------------

def _raw(wave, name):
    from lsms_library.local_tools import get_dataframe
    base = countries_root() / 'Uganda' / wave / 'Data'
    path = base / 'Agric' / f'{name.lower()}.dta' if wave == '2019-20' else base / f'{name}.dta'
    return get_dataframe(str(path), convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', WAVES)
def test_every_named_visit_b_column_is_in_the_held_roster(wave):
    df4b = _raw(wave, 'AGSEC4B')
    named = {v for k, v in ug.INPUT_COLMAPS[wave]['seed_B'].items()}
    missing = sorted(named - set(df4b.columns))
    assert not missing, f'{wave}: seed_B names columns AGSEC4B lacks: {missing}'


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', WAVES)
def test_held_visit_a_seed_rows_unchanged(wave):
    df4a, df4b = _raw(wave, 'AGSEC4A'), _raw(wave, 'AGSEC4B')
    refs = {'seed': f'synthetic:{wave}:4A', 'seed_B': f'synthetic:{wave}:4B'}
    cm = ug.INPUT_COLMAPS[wave]
    both = ug.plot_inputs_for_wave(wave, None, None, df4a, cm, df4b=df4b, source_refs=refs)
    alone = ug.plot_inputs_for_wave(wave, None, None, df4a, cm, source_refs=refs)
    a_rows = both.xs('A', level='season', drop_level=False)
    pd.testing.assert_frame_equal(a_rows.sort_index(), alone.sort_index())
    assert both.xs('B', level='season').shape[0] > 0
