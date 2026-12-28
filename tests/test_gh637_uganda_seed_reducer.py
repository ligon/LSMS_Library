"""GH #637 (U7, ruled 2026-12-19) -- Uganda plot_inputs' duplicate seed groups.

Two AGSEC4A / 4B rows for one (plot, crop) in one visit are one served row
(the grain lacks the roster's row identifier, GH #637).  Two of the reducer's
choices are ruled:

(i)  ``Purchased`` is the group's one answer where its rows agree, and NA where
     one row says purchased and another says not (3 held groups).
(ii) ``u`` is the unit of the row that holds the quantity; the first row's unit
     only where no row holds one (2 held 2018-19 coffee groups served
     ``u='Unknown'`` beside a quantity recorded in "Number of Units (General)").

Tiers: synthetic builds with the real 2011-12 map (always run); the held rosters
(credential gated).
"""
from __future__ import annotations

import importlib.util
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library.countries.Uganda._ import uganda as ug
from lsms_library.paths import countries_root


def _aws_creds_available() -> bool:
    spec = importlib.util.spec_from_file_location(
        '_shared_conftest_637_seed', Path(__file__).with_name('conftest.py'))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.aws_creds_available()


needs_data = pytest.mark.skipif(not _aws_creds_available(),
                                reason='no S3/DVC credentials for raw AGSEC4A/4B')


@pytest.fixture(autouse=True)
def native_mapping_directory(monkeypatch):
    monkeypatch.chdir(Path(ug.__file__).parent)


def _roster(qty, unit, stype, bought, prefix='a4b'):
    return pd.DataFrame({
        'HHID': ['1000000001'], 'parcelID': [1], 'plotID': [1], 'cropID': [_crop()],
        f'{prefix}q11a': [qty], f'{prefix}q11b': [unit], f'{prefix}q13': [stype],
        f'{prefix}q10': [bought], f'{prefix}q15': [np.nan], f'{prefix}q3': [np.nan],
        'Crop_Planted_Month2': [np.nan], 'Crop_Planted_Year2': [np.nan]})


def _crop():
    return next(iter(ug._crop_label_map()))


def _units():
    it = iter(ug._harvest_unit_map().items())
    return next(it), next(it)


def _build(*rows):
    b = pd.concat(rows, ignore_index=True)
    out = ug.plot_inputs_for_wave('2011-12', None, None, None, ug.INPUT_COLMAPS['2011-12'],
                                  df4b=b, source_refs={'seed_B': 'synthetic:4B'})
    assert len(out) == 1
    return out.reset_index().iloc[0]


@pytest.mark.parametrize('answers, expected', [
    ((1, 2), pd.NA),      # bought and not bought -> NA
    ((2, 1), pd.NA),
    ((1, 1), True),       # agreement is kept
    ((2, 2), False),
    ((1, np.nan), True),  # an unanswered row does not disagree
    ((np.nan, np.nan), pd.NA),
])
def test_purchased_is_na_only_where_rows_disagree(answers, expected):
    (u1, _), _ = _units()
    row = _build(_roster(5.0, u1, 1, answers[0]), _roster(3.0, u1, 1, answers[1]))
    if expected is pd.NA:
        assert pd.isna(row['Purchased'])
    else:
        assert row['Purchased'] == expected
    assert row['Quantity'] == 8.0  # the sum is unchanged by the flag


def test_unit_comes_from_the_row_that_holds_the_quantity():
    (u1, l1), _ = _units()
    # First row: no quantity, no unit ('Unknown'); second: 1,000 in u1.
    row = _build(_roster(np.nan, np.nan, 1, 2), _roster(1000.0, u1, 1, 2))
    assert row['u'] == l1 and row['Quantity'] == 1000.0


def test_without_any_quantity_the_first_rows_unit_is_kept():
    (u1, l1), (u2, l2) = _units()
    row = _build(_roster(np.nan, u1, 1, 2), _roster(np.nan, u2, 2, 2))
    assert row['u'] == l1 and pd.isna(row['Quantity'])
    assert row['Improved'] == True  # noqa: E712  Improved still takes any improved row


def test_unit_conflict_keeps_the_first_quantity_rows_unit():
    (u1, l1), (u2, _) = _units()
    row = _build(_roster(np.nan, u2, 1, 2), _roster(5.0, u1, 1, 2), _roster(2.0, u2, 1, 2))
    assert pd.isna(row['Quantity']) and row['u'] == l1


# ---------------------------------------------------------------------------
# held rosters
# ---------------------------------------------------------------------------

def _seed(wave):
    from lsms_library.local_tools import get_dataframe
    base = countries_root() / 'Uganda' / wave / 'Data'
    def read(name):
        path = base / 'Agric' / f'{name.lower()}.dta' if wave == '2019-20' else base / f'{name}.dta'
        return get_dataframe(str(path), convert_categoricals=False)
    df4a, df4b = read('AGSEC4A'), read('AGSEC4B')
    refs = {'seed': f'synthetic:{wave}:4A', 'seed_B': f'synthetic:{wave}:4B'}
    return ug.plot_inputs_for_wave(wave, None, None, df4a, ug.INPUT_COLMAPS[wave],
                                   df4b=df4b, source_refs=refs).reset_index()


@pytest.mark.requires_s3
@needs_data
@pytest.mark.parametrize('wave, hh, plot, crop, season', [
    ('2010-11', '3183000304', '1-4', 'Other Crop', 'A'),
    ('2011-12', '4083000206', '2-2', 'Maize', 'B'),
    ('2011-12', '3103001004', '6-5', 'Cassava', 'B'),
])
def test_held_disagreeing_purchase_groups_serve_na(wave, hh, plot, crop, season):
    df = _seed(wave)
    hit = df[(df['plot_id'] == f'{hh}-{plot}') & (df['j'] == crop) & (df['season'] == season)]
    assert len(hit) == 1, hit
    assert pd.isna(hit['Purchased'].iloc[0])


@pytest.mark.requires_s3
@needs_data
def test_held_2018_19_coffee_groups_carry_their_quantity_unit():
    df = _seed('2018-19')
    plots = ['c84b673ff1804b62a4766dcfffa77d48-2-6', 'da347790a6784255a72cf2500e5357d4-1-0']
    hit = df[df['plot_id'].isin(plots) & (df['j'] == 'Coffee') & (df['season'] == 'A')]
    assert hit.set_index('plot_id')['Quantity'].to_dict() == dict(zip(plots, [1000.0, 200.0])), hit
    assert (hit['u'] == 'Number of Units (General)').all(), hit[['plot_id', 'u']]
