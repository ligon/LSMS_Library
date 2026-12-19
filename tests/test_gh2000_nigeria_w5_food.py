"""Nigeria v02 W5 food. Exercise both physical inputs without survey data."""
import importlib
from pathlib import Path
import runpy
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library import transformations as xf
from lsms_library.derivations import records_for, resolve_callable
from lsms_library.errors import PeriodUnavailableError
from lsms_library.paths import countries_root
from lsms_library.recall import recall_records, to_period

ROOT = countries_root() / 'Nigeria'
KEY = 'Nigeria::food_acquired::w5-last-purchase-30d'
CONFLICT = 'Nigeria::food_acquired::w5-metric-conflict'
VISITS = {'2023Q3': 's6bq', '2024Q1': 's5bq'}


@pytest.fixture
def modules(monkeypatch):
    monkeypatch.setattr(sys, 'path', [str(ROOT / '_'), *sys.path])
    nigeria = importlib.import_module('nigeria')
    mapping = importlib.import_module('lsms_library.countries.Nigeria.2023-24._.mapping')
    monkeypatch.setitem(sys.modules, 'mapping', mapping)
    return nigeria, mapping


@pytest.mark.parametrize('t', VISITS)
def test_w5_cards_and_sizes(modules, t):
    nigeria, _ = modules
    items = nigeria.harmonized_food_labels(t)
    assert len({k for k in items if isinstance(k, int)}) == 112
    assert items[54] == 'Sheabutter'
    assert items[77] == 'Dry Pepper'
    assert items[96] == 'Other meat (excl. poultry)'  # PP p91, PH p79
    assert items[601] == 'Guava'
    assert 1 not in items  # Meals prepared away from home have a separate module.
    units = nigeria.food_unit_labels(t)
    assert len({k for k in units if isinstance(k, int)}) == 42
    u = pd.Series([20, 30, 40, 200, 211, 120, 120, 125, 130, 240, 3, 900, 900, None])
    sizes = pd.Series([0, 1, 3, 2, None, 50, 52, 51, 11, 24, 0, 99, 1, 0])
    text = pd.Series([''] * 11 + [' SACHET ', 'unreviewed answer', ''])
    assert nigeria.w5_food_unit(u, sizes, text, units).tolist() == [
        'small congo', 'medium mudu', 'very large derica', 'large Loaf',
        'Tuber', 'sachet (25 cubes)', 'sachet (50 cubes)', 'Packet (45 cubes)',
        'Sack/Bag (50 kg)', 'Bottle/Can (75 cl)', 'l', 'sachet', 'Unknown', 'Unknown',
    ]


@pytest.fixture
def acquired(modules, monkeypatch):
    """Same households at two visits, one with no recent purchase."""
    def read(file, *, convert_categoricals):
        assert not convert_categoricals
        names = {'sect6b_plantingw5.dta': 's6bq', 'sect5b_harvestw5.dta': 's5bq'}
        p = names[Path(file).name]
        # The Q7 unit, size and factor differ from consumption. Q3 includes
        # consumption from stock. It must never fill a missing Q7 or Q8.
        return pd.DataFrame({
            'hhid': [1, 2, 3], 'item_cd': [13, 96, 601],
            p+'2a': [12., 2., 2.], p+'2b': [90, 80, 80], p+'2b_os': [''] * 3,
            p+'2c': [1, 2, 0], p+'2_cvn': [0.3, 0.1, 0.2],
            p+'3': [9., 2., 1.], p+'4': [1., 0., 1.], p+'5': [2., 0., 0.],
            p+'6': [1, 1, 2], p+'7a': [5., 1., np.nan],
            p+'7b': [120., 900., np.nan], p+'7b_os': ['', 'unreviewed answer', ''],
            p+'7c': [50., 1., np.nan], p+'7_cvn': [0.12, np.nan, np.nan],
            p+'8': [700. if p == 's6bq' else 800., 40., np.nan],
        })

    return _build(monkeypatch, read)


def _build(monkeypatch, read):
    written = []
    monkeypatch.setattr(local_tools, 'get_dataframe', read)
    monkeypatch.setattr(local_tools, 'to_parquet', lambda df, path: written.append(df))
    runpy.run_path(str(ROOT / '2023-24' / '_' / 'food_acquired.py'))
    assert len(written) == 1
    return written[0]


def test_w5_source_pairing_and_window_replay(modules, acquired):
    _, mapping = modules
    assert acquired.index.is_unique and len(acquired) == 10
    bought = acquired.index.get_level_values('s') == 'purchased'
    assert acquired.loc[~bought, ['Derivation', 'Expenditure']].isna().all().all()
    assert acquired.loc[bought, 'Derivation'].eq(KEY).all()
    for t, bill in [('2023Q3', 700.), ('2024Q1', 800.)]:
        d = acquired.xs(t, level='t').reset_index().set_index(['i', 's'])
        x = d.loc[('1', 'purchased')]
        assert x.j == 'Rice--local' and x.u == 'sachet (25 cubes)'
        assert (x.Quantity, x.Expenditure) == (5., bill)
        assert x.Quantity_kg == pytest.approx(0.6)
        own, gifts = d.loc[('1', 'produced')], d.loc[('1', 'inkind')]
        assert own.u == gifts.u == 'medium heap'
        assert (own.Quantity, gifts.Quantity) == (1., 2.)
        assert (own.Quantity_kg, gifts.Quantity_kg) == pytest.approx((0.3, 0.6))
        assert d.loc[('2', 'purchased'), 'u'] == 'Unknown'
        assert pd.isna(d.loc[('2', 'purchased'), 'Quantity_kg'])
        assert ('3', 'purchased') not in d.index
    with pytest.raises(ValueError, match='already carries'):
        mapping.stamp_w5_last_purchase_window(acquired)

    record = records_for('Nigeria', 'food_acquired')[KEY]
    assert list(record.waves) == ['2023-24']
    assert dict(record.rows)['s'] == 'purchased'
    inputs = resolve_callable(record.inputs)()
    assert set(inputs.columns) == set(record.raw_variables)
    b = acquired.loc[bought].sort_index()
    assert inputs.index.equals(b.index)
    a = inputs.s6bq7a.combine_first(inputs.s5bq7a)
    cost = inputs.s6bq8.combine_first(inputs.s5bq8)
    kg = a * inputs.s6bq7_cvn.combine_first(inputs.s5bq7_cvn)
    pd.testing.assert_frame_equal(resolve_callable(record.function)(a, cost, kg),
                                  b[['Quantity', 'Expenditure', 'Quantity_kg']])


def test_w5_event_cannot_be_prorated(acquired):
    for t in VISITS:
        rec = recall_records('Nigeria')[t]
        assert rec.basis == 'questionnaire'
        assert rec.within_wave_variation == 'by-s'
        assert rec.total_exposure_days is None
    with pytest.raises(PeriodUnavailableError) as err:
        to_period(acquired[['Expenditure']], 'Nigeria', 'week', table='food_expenditures')
    assert set(err.value.unavailable) == set(VISITS)


def test_metric_conflict_holds_only_the_disputed_measurement(modules, monkeypatch):
    """Separate Q2 and Q7, including consumption without an acquisition (#2019)."""
    def read(file, *, convert_categoricals):
        assert not convert_categoricals
        p = 's6bq' if 'planting' in str(file) else 's5bq'
        return pd.DataFrame({
            'hhid': [1, 2, 3], 'item_cd': [13, 13, 13],
            p+'2a': [50., 250., 40.], p+'2b': [4, 2, 4], p+'2b_os': [''] * 3,
            p+'2c': [99] * 3, p+'2_cvn': [0.01, 1., 1.],
            p+'3': [10., 50., 40.], p+'4': [40., 150., 0.], p+'5': [0., 50., 0.],
            p+'6': [1, 1, 2], p+'7a': [100., 250., np.nan],
            p+'7b': [4., 2., np.nan], p+'7b_os': [''] * 3,
            p+'7c': [99., 99., np.nan], p+'7_cvn': [1., 0.001, np.nan],
            p+'8': [90., 100., np.nan],
        })

    nigeria, mapping = modules
    df = _build(monkeypatch, read)
    pd.testing.assert_frame_equal(mapping.w5_metric_conflicts(), pd.DataFrame([
        ('2023Q3', 's6bq2', 3, 2), ('2023Q3', 's6bq7', 2, 1),
        ('2024Q1', 's5bq2', 3, 2), ('2024Q1', 's5bq7', 2, 1),
    ], columns=['t', 'question', 'checked', 'conflicts']))
    assert len(df) == 10 and '3' not in df.index.get_level_values('i')
    held = nigeria._carries_key(df.Derivation, CONFLICT)
    bought = df.index.get_level_values('s') == 'purchased'
    assert (nigeria._carries_key(df.Derivation, KEY) == bought).all()
    assert held.sum() == 6
    assert (df.index.get_level_values('u') == 'Unknown').tolist() == held.tolist()
    assert df.loc[held, 'Quantity_kg'].isna().all()
    assert df.loc[held & bought, 'Expenditure'].eq(90.).all()
    assert df.loc[held & bought, 'Quantity'].eq(100.).all()
    assert sorted(df.loc[held & ~bought, 'Quantity']) == [50., 50., 150., 150.]
    assert df.loc[~held & bought, 'Quantity_kg'].eq(0.25).all()
    assert df.loc[~held & ~bought, 'Quantity_kg'].eq(0.4).all()
    assert df.Expenditure.sum() == 380.

    record = records_for('Nigeria', 'food_acquired')[CONFLICT]
    raw = resolve_callable(record.inputs)()
    assert set(raw.columns) == set(record.raw_variables)
    assert raw.index.equals(df.loc[held].index)
    for t, p in VISITS.items():
        x = raw.xs(t, level='t')
        assert x[p+'7b'].eq(4).sum() == 1 and x[p+'7_cvn'].eq(1).sum() == 1
        assert x[p+'2b'].eq(2).sum() == 2 and x[p+'2_cvn'].eq(1).sum() == 2
        replay = resolve_callable(record.function)(x[p+'7a'], x[p+'7b'], x[p+'7_cvn'])
        assert replay.isna().sum() == 1 and replay.eq(0.25).sum() == 2
    purchases = mapping.inputs_food_acquired_w5_last_purchase()
    assert purchases.index.equals(df.loc[bought].index)
    assert xf.food_kg_factors(df).loc[held, 'KgFactorSource'].eq('none').all()
    for units in ('kgvalue', 'unitvalue'):
        prices = xf.food_prices_from_acquired(df, units=units)
        assert len(prices) == 2 and set(prices.index.get_level_values('i')) == {'2'}
    native = xf.food_quantities_from_acquired(df, units='units')
    assert native.attrs['quantity_rows_dropped']['unknown'] == 6
    mixed = xf.food_quantities_from_acquired(df, units='kgs')
    assert mixed.xs('Unknown', level='u').Quantity.sum() == df.loc[held, 'Quantity'].sum()
