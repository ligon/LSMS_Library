"""GH #1988 (U4, ruled 2026-12-19) -- one planting reported in both visits.

AGSEC4B re-lists crops already in the ground and listed in AGSEC4A.  A visit-B
seed row whose plot and crop each roster lists once, with the same positive
quantity, unit and FULL planting month and year as the visit-A row, is the same
planting: its visit-B copy leaves ``plot_inputs``.  It is a registered deletion
(``Uganda::plot_inputs::seed-visit-b-repeat``, ``rows: 0``) whose ``inputs``
callable returns the dropped AGSEC4B rows.  A match on a "Don't know" month (99)
or year (9998) is not a full date and is kept.

Tiers: synthetic builds with the real maps (always run); the registry entry
(always run); the held rosters (credential gated): 467 repeats, by wave.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.derivations import derivation_records, resolve_callable
from lsms_library.countries.Uganda._ import uganda as ug


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_1988_repeat', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC4A/4B')

KEY = 'Uganda::plot_inputs::seed-visit-b-repeat'
HELD = {'2011-12': 27, '2013-14': 111, '2015-16': 83, '2018-19': 61, '2019-20': 185}  # 467


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _crop_unit():
    crop = next(iter(ug._crop_label_map()))
    units = iter(ug._harvest_unit_map().items())
    return crop, next(units), next(units)


def _roster(wave, visit, crop, qty, unit, month, year, plot=1, hhid='1000000001'):
    sc = ug.INPUT_COLMAPS[wave]['seed' if visit == 'A' else 'seed_B']
    mc, yc = ug.SEED_PLANTING[wave][visit]
    return pd.DataFrame({sc['hhid']: [hhid], sc['parcel']: [1], sc['plot']: [plot],
                         sc['crop']: [crop], sc['qty']: [qty], sc['unit']: [unit],
                         sc['seed_type']: [1], sc['purchased']: [2], sc['value']: [np.nan],
                         sc['used']: [np.nan],
                         mc: [month], yc: [year]})


def _build(wave, a, b):
    refs = {'seed': 'synthetic:4A', 'seed_B': 'synthetic:4B'}
    return ug.plot_inputs_for_wave(wave, None, None, a, ug.INPUT_COLMAPS[wave],
                                   df4b=b, source_refs=refs).reset_index()


def _seasons(wave, a, b):
    return sorted(_build(wave, a, b)['season'])


def test_a_repeat_keeps_visit_a_and_drops_visit_b():
    crop, (u1, l1), _ = _crop_unit()
    a = _roster('2011-12', 'A', crop, 5.0, u1, 3, 2)
    b = _roster('2011-12', 'B', crop, 5.0, u1, 3, 2)
    out = _build('2011-12', a, b)
    assert out['season'].tolist() == ['A']
    assert (out.loc[0, 'Quantity'], out.loc[0, 'u']) == (5.0, l1)
    # Without visit B the visit-A row is the same row.
    pd.testing.assert_frame_equal(out, _build('2011-12', a, b.iloc[0:0]))


@pytest.mark.parametrize('change', ['qty', 'unit', 'month', 'year', 'plot'])
def test_any_difference_keeps_both(change):
    crop, (u1, _), (u2, _) = _crop_unit()
    a = _roster('2011-12', 'A', crop, 5.0, u1, 3, 2)
    b = _roster('2011-12', 'B', crop, 5.0, u1, 3, 2)
    col = {'qty': 'a4bq11a', 'unit': 'a4bq11b', 'month': 'Crop_Planted_Month2',
           'year': 'Crop_Planted_Year2', 'plot': 'plotID'}[change]
    b[col] = {'qty': 4.0, 'unit': u2, 'month': 4, 'year': 1, 'plot': 2}[change]
    assert _seasons('2011-12', a, b) == ['A', 'B']


@pytest.mark.parametrize('wave, month, year', [
    ('2013-14', 99, 12),        # month "Don't know"
    ('2018-19', 1, 9998),       # year 9998, unlabelled don't-know
    ('2011-12', np.nan, 2),     # no month recorded
    ('2011-12', 3, np.nan),     # no year recorded
])
def test_a_date_that_is_not_full_is_never_a_repeat(wave, month, year):
    crop, (u1, _), _ = _crop_unit()
    hhid = 'H00110-04-01' if wave == '2013-14' else '1000000001'
    if wave == '2018-19':
        hhid = 'c84b673ff1804b62a4766dcfffa77d48'
    a = _roster(wave, 'A', crop, 5.0, u1, month, year, hhid=hhid)
    b = _roster(wave, 'B', crop, 5.0, u1, month, year, hhid=hhid)
    assert _seasons(wave, a, b) == ['A', 'B']


def test_a_crop_rostered_twice_in_a_visit_has_no_single_date():
    crop, (u1, _), _ = _crop_unit()
    a = _roster('2011-12', 'A', crop, 5.0, u1, 3, 2)
    b = pd.concat([_roster('2011-12', 'B', crop, 5.0, u1, 3, 2),
                   _roster('2011-12', 'B', crop, np.nan, u1, 3, 2)], ignore_index=True)
    assert _seasons('2011-12', a, b) == ['A', 'B']


def test_a_zero_quantity_is_not_a_repeat():
    crop, (u1, _), _ = _crop_unit()
    a = _roster('2011-12', 'A', crop, 0.0, u1, 3, 2)
    b = _roster('2011-12', 'B', crop, 0.0, u1, 3, 2)
    assert _seasons('2011-12', a, b) == ['A', 'B']


def test_a_named_planting_column_that_is_absent_is_refused():
    crop, (u1, _), _ = _crop_unit()
    a = _roster('2011-12', 'A', crop, 5.0, u1, 3, 2)
    b = _roster('2011-12', 'B', crop, 5.0, u1, 3, 2).drop(columns='Crop_Planted_Year2')
    with pytest.raises(ug.CropColmapError, match='Crop_Planted_Year2'):
        _build('2011-12', a, b)


def test_the_deletion_is_registered():
    rec = derivation_records('Uganda')[KEY]
    assert rec.rows == 0
    assert list(rec.waves) == list(HELD)
    # Resolved by path (a separate module object), so compare by name.
    assert resolve_callable(rec.function).__name__ == 'derive_seed_visit_b_repeat'
    assert resolve_callable(rec.inputs).__name__ == 'inputs_seed_visit_b_repeat'
    assert ug.SEED_REPEAT_KEY == KEY
    assert set(ug.SEED_PLANTING) == set(HELD)


# ---------------------------------------------------------------------------
# held rosters
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave, n', HELD.items())
def test_held_repeats_by_wave(wave, n):
    rows = ug.inputs_seed_visit_b_repeat(wave)
    assert len(rows) == n
    assert rows.index.names == ['t', 'i']
    # Each dropped row's own planting date and amount equal its visit-A row's.
    mb, yb = ug.SEED_PLANTING[wave]['B']
    ma, ya = ug.SEED_PLANTING[wave]['A']
    assert (rows[mb].to_numpy(dtype=float) == rows[f'a4_{ma}'].to_numpy(dtype=float)).all()
    assert (rows[yb].to_numpy(dtype=float) == rows[f'a4_{ya}'].to_numpy(dtype=float)).all()
    assert rows[mb].between(1, 12).all() and not rows[yb].isin([9998]).any()


@pytest.mark.requires_s3
@needs_data
def test_held_dont_know_matches_are_kept():
    kept = {('2013-14', 'H40609-04-01-1-1'), ('2018-19', '0cf284629d3f460eb8d1ac4e90b0639b-2-1'),
            ('2018-19', 'e4dbb00faed04f81b663c5fa6e6a8a57-0-1')}
    for wave in ('2013-14', '2018-19'):
        rows = ug.inputs_seed_visit_b_repeat(wave)
        assert not {(wave, p) for p in rows['plot_id']} & kept


def _held(wave, roster):
    """A held seed roster, read as the wave script reads it."""
    from lsms_library.local_tools import get_dataframe
    path_a, path_b = ug._seed_roster_paths(wave)
    return get_dataframe(str(path_a if roster == 'A' else path_b), convert_categoricals=False)


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave', HELD)
def test_held_build_drops_exactly_the_registered_rows(wave, monkeypatch):
    """The builder's drop and the inputs callable name the same rows.

    Built from the held rosters as the wave script reads them, against the same
    build with the repeat rule switched off: exactly the registry's rows leave,
    each a visit-B Seed row whose visit-A twin is still served."""
    df4a, df4b = _held(wave, 'A'), _held(wave, 'B')
    cm = ug.INPUT_COLMAPS[wave]
    refs = {'seed': 'held:4A', 'seed_B': 'held:4B'}
    built = ug.plot_inputs_for_wave(wave, None, None, df4a, cm, df4b=df4b, source_refs=refs)
    with monkeypatch.context() as m:
        m.setattr(ug, '_seed_visit_b_repeats',
                  lambda *a: ug.derive_seed_visit_b_repeat(pd.DataFrame(), pd.DataFrame()))
        whole = ug.plot_inputs_for_wave(wave, None, None, df4a, cm, df4b=df4b, source_refs=refs)
    gone = whole.loc[whole.index.difference(built.index)].reset_index()
    assert built.index.difference(whole.index).empty
    assert len(gone) == HELD[wave]
    assert set(gone['input']) == {'Seed'} and set(gone['season']) == {'B'}
    rows = ug.inputs_seed_visit_b_repeat(wave)
    assert sorted(gone['plot_id']) == sorted(rows['plot_id'])
    a_keys = set(built.reset_index().query("input == 'Seed' and season == 'A'")[['plot_id', 'j']]
                 .itertuples(index=False, name=None))
    assert set(gone[['plot_id', 'j']].itertuples(index=False, name=None)) <= a_keys
