"""GH #1700: Panama 2008 ``food_acquired`` must compute ``Price`` after groupby.

``2008/Data/05alimentos.dta`` elicits quantity (``s11a6a``), unit code
(``s11a6b``), and total paid (``s11a6c``), with no unit-price variable.  When
multiple raw ``producto`` codes (``81``, ``82``, ``83`` -> ``Otros``) harmonize
to the same ``(t, i, j, u, 'purchased')`` key for a household, computing
``Price = Expenditure / Quantity`` *before* ``groupby`` and averaging via
``mean()`` yields the unweighted mean of row ratios instead of the
quantity-weighted ratio of sums ``sum(Expenditure) / sum(Quantity)``.
"""
from __future__ import annotations

import importlib.util

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


def _load_panama_2008_module():
    path = countries_root() / 'Panama' / '2008' / '_' / 'food_acquired.py'
    spec = importlib.util.spec_from_file_location('panama_2008_food_acquired_1700', path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope='module')
def panama_2008():
    return _load_panama_2008_module()


# ---------------------------------------------------------------------------
# Offline synthetic unit tests
# ---------------------------------------------------------------------------

def test_multi_row_purchased_group_uses_ratio_of_sums_not_mean_of_ratios(panama_2008):
    """Weighted ratio sum(E)/sum(Q) differs from unweighted mean(E_k/Q_k)."""
    rows = pd.DataFrame({
        't': ['2008', '2008', '2008', '2008', '2008'],
        'i': ['h1', 'h1', 'h2', 'h2', 'h2'],
        'j': ['Otros', 'Otros', 'Otros', 'Otros', 'Otros'],
        'u': ['unit', 'unit', 'pound', 'pound', 'pound'],
        's': ['purchased'] * 5,
        'Quantity': [12.0, 30.0, 1.0, 0.5, 0.5],
        'Expenditure': [1.0, 0.3, 0.53, 1.2, 0.4],
    })
    out = panama_2008.aggregate_food_acquired(rows)
    assert list(out.columns) == ['Quantity', 'Expenditure', 'Price']
    assert out['Price'].dtype == np.float64

    # Group h1: sum(Q)=42, sum(E)=1.3 -> ratio 1.3/42 (~0.030952), NOT mean(1/12, 0.3/30) (~0.046667)
    r1 = out.loc[('2008', 'h1', 'Otros', 'unit', 'purchased')]
    assert r1['Quantity'] == pytest.approx(42.0)
    assert r1['Expenditure'] == pytest.approx(1.3)
    assert r1['Price'] == pytest.approx(1.3 / 42.0, rel=0, abs=1e-12)
    assert not np.isclose(r1['Price'], np.mean([1.0 / 12.0, 0.3 / 30.0]), atol=1e-4)

    # Group h2: sum(Q)=2.0, sum(E)=2.13 -> ratio 1.065, NOT mean(0.53, 2.4, 0.8) (~1.243333)
    r2 = out.loc[('2008', 'h2', 'Otros', 'pound', 'purchased')]
    assert r2['Quantity'] == pytest.approx(2.0)
    assert r2['Expenditure'] == pytest.approx(2.13)
    assert r2['Price'] == pytest.approx(2.13 / 2.0, rel=0, abs=1e-12)


def test_build_food_acquired_collapses_multiple_producto_codes(panama_2008):
    """End-to-end raw-frame test mirroring producto 81/82/83 -> 'Otros'."""
    raw = pd.DataFrame({
        'hogar': [101, 101, 101, 102],
        'producto': [81, 82, 83, 1],
        's11a6a': [15.0, 10.0, np.nan, 2.0],
        's11a6b': [39.0, 39.0, np.nan, 20.0],
        's11a6c': [4.5, 1.0, np.nan, 3.0],
        's11a10a': [np.nan, np.nan, 5.0, 1.0],
        's11a10b': [np.nan, np.nan, 39.0, 20.0],
        's11a11a': [np.nan, np.nan, 1.0, 2.0],
        's11a11b': [np.nan, np.nan, 2.0, 1.0],
        's11a11c': [np.nan, np.nan, 2.0, 2.0],
        's11a11d': [np.nan, np.nan, 2.0, 2.0],
    })
    prod_text = pd.Series(['otros', 'otros', 'otros', 'leche en polvo'])
    item_map = {'otros': 'Otros', 'leche en polvo': 'Leche En Polvo'}

    out = panama_2008.build_food_acquired(raw, prod_text, item_map)
    assert out.index.names == ['t', 'i', 'j', 'u', 's']
    assert list(out.columns) == ['Quantity', 'Expenditure', 'Price']

    # Purchased Otros: Q=25, E=5.5 -> Price=0.22 (NOT mean(0.3, 0.1)=0.20)
    purch = out.loc[('2008', '101', 'Otros', 'unit', 'purchased')]
    assert purch['Quantity'] == pytest.approx(25.0)
    assert purch['Expenditure'] == pytest.approx(5.5)
    assert purch['Price'] == pytest.approx(5.5 / 25.0, rel=0, abs=1e-12)

    # Non-purchased rows keep Price = NaN
    prod = out.loc[('2008', '101', 'Otros', 'unit', 'produced')]
    assert prod['Quantity'] == pytest.approx(5.0)
    assert pd.isna(prod['Expenditure'])
    assert pd.isna(prod['Price'])

    inkind = out.loc[('2008', '102', 'Leche En Polvo', 'pound', 'inkind')]
    assert inkind['Quantity'] == pytest.approx(1.0)
    assert pd.isna(inkind['Price'])


def test_non_purchased_and_missing_or_zero_quantity_edge_cases(panama_2008):
    """Non-purchased rows and missing/zero Quantity or Expenditure yield Price=NaN."""
    rows = pd.DataFrame({
        't': ['2008'] * 7,
        'i': ['h_prod', 'h_inkind', 'h_other', 'h_qzero', 'h_qna', 'h_ena', 'h_cancel'],
        'j': ['Arroz'] * 7,
        'u': ['pound'] * 7,
        's': ['produced', 'inkind', 'other', 'purchased', 'purchased', 'purchased', 'purchased'],
        'Quantity': [4.0, 2.0, 3.0, 0.0, np.nan, 5.0, 2.0],
        'Expenditure': [8.0, np.nan, 6.0, 10.0, 10.0, np.nan, 4.0],
    })
    # Add a cancelling row for h_cancel so post-groupby Quantity sums to 0.0
    cancel = pd.DataFrame({
        't': ['2008'], 'i': ['h_cancel'], 'j': ['Arroz'], 'u': ['pound'],
        's': ['purchased'], 'Quantity': [-2.0], 'Expenditure': [6.0],
    })
    out = panama_2008.aggregate_food_acquired(pd.concat([rows, cancel], ignore_index=True))

    assert out['Price'].dtype == np.float64
    assert out['Price'].isna().all()
    # Non-purchased rows keep their Quantity; h_qzero/h_qna keep Expenditure with Quantity NaN
    assert out.loc[('2008', 'h_prod', 'Arroz', 'pound', 'produced'), 'Quantity'] == pytest.approx(4.0)
    assert pd.isna(out.loc[('2008', 'h_qzero', 'Arroz', 'pound', 'purchased'), 'Quantity'])
    assert out.loc[('2008', 'h_qzero', 'Arroz', 'pound', 'purchased'), 'Expenditure'] == pytest.approx(10.0)
    assert out.loc[('2008', 'h_cancel', 'Arroz', 'pound', 'purchased'), 'Quantity'] == pytest.approx(0.0)


def test_value_only_rows_yield_price_one(panama_2008):
    """u='Value' rows (single and multi-row collapsed) satisfy Quantity==Expenditure and Price==1.0."""
    rows = pd.DataFrame({
        't': ['2008', '2008', '2008'],
        'i': ['h1', 'h2', 'h2'],
        'j': ['Otros', 'Otros', 'Otros'],
        'u': [pd.NA, pd.NA, pd.NA],
        's': ['purchased', 'purchased', 'purchased'],
        'Quantity': [np.nan, np.nan, 0.0],
        'Expenditure': [7.5, 4.0, 6.0],
    })
    out = panama_2008.aggregate_food_acquired(rows)
    assert set(out.index.get_level_values('u')) == {'Value'}
    r1 = out.loc[('2008', 'h1', 'Otros', 'Value', 'purchased')]
    assert r1['Quantity'] == pytest.approx(7.5)
    assert r1['Expenditure'] == pytest.approx(7.5)
    assert r1['Price'] == pytest.approx(1.0, rel=0, abs=1e-12)

    r2 = out.loc[('2008', 'h2', 'Otros', 'Value', 'purchased')]
    assert r2['Quantity'] == pytest.approx(10.0)
    assert r2['Expenditure'] == pytest.approx(10.0)
    assert r2['Price'] == pytest.approx(1.0, rel=0, abs=1e-12)


def test_empty_frame_preserves_schema_and_float64_price(panama_2008):
    empty = pd.DataFrame({
        't': pd.Series(dtype='object'),
        'i': pd.Series(dtype='object'),
        'j': pd.Series(dtype='object'),
        'u': pd.Series(dtype='string'),
        's': pd.Series(dtype='object'),
        'Quantity': pd.Series(dtype='float64'),
        'Expenditure': pd.Series(dtype='float64'),
    })
    out = panama_2008.aggregate_food_acquired(empty)
    assert len(out) == 0
    assert out.index.names == ['t', 'i', 'j', 'u', 's']
    assert list(out.columns) == ['Quantity', 'Expenditure', 'Price']
    assert out['Price'].dtype == np.float64


# ---------------------------------------------------------------------------
# Held-data tests on Panama
# ---------------------------------------------------------------------------

@pytest.mark.requires_s3
def test_panama_2008_source_has_no_elicited_unit_price_column():
    """Confirm 2008/Data/05alimentos.dta elicits Q (s11a6a), unit (s11a6b),
    and total paid (s11a6c), with no unit-price variable."""
    raw = get_dataframe(countries_root() / 'Panama' / '2008' / 'Data' / '05alimentos.dta',
                        convert_categoricals=False)
    cols = set(raw.columns)
    assert {'s11a6a', 's11a6b', 's11a6c'} <= cols
    s11_cols = sorted(c for c in cols if c.lower().startswith('s11'))
    assert s11_cols == [
        's11a10a', 's11a10b', 's11a10bp',
        's11a11a', 's11a11b', 's11a11c', 's11a11d',
        's11a3', 's11a4', 's11a5',
        's11a6a', 's11a6b', 's11a6b_p', 's11a6c', 's11a6d',
        's11a7', 's11a8',
        's11a9a', 's11a9b', 's11a9b_p',
    ]
    assert not any('prec' in c.lower() or 'price' in c.lower() for c in cols)


@pytest.mark.requires_s3
def test_panama_2008_food_acquired_price_equals_expenditure_over_quantity():
    """Every purchased 2008 row with positive Q and E satisfies Price == E / Q,
    including all multi-producto-code collapsed keys; non-purchased Price is null."""
    c = Country('Panama')
    fa_2008 = c.food_acquired(waves=['2008'])
    assert len(fa_2008) == 220_334

    s_vals = fa_2008.index.get_level_values('s')
    purch = fa_2008.loc[s_vals == 'purchased']
    nonp = fa_2008.loc[s_vals != 'purchased']

    # Non-purchased rows carry no Price
    assert nonp['Price'].isna().all()

    # Purchased rows with positive finite Q and E satisfy Price == E / Q
    valid = (purch['Quantity'].notna() & (purch['Quantity'] > 0)
             & purch['Expenditure'].notna() & (purch['Expenditure'] > 0))
    assert int(valid.sum()) == 196_295
    expected_price = purch.loc[valid, 'Expenditure'] / purch.loc[valid, 'Quantity']
    actual_price = purch.loc[valid, 'Price']
    assert actual_price.notna().all()
    assert np.allclose(actual_price.to_numpy(dtype=float),
                       expected_price.to_numpy(dtype=float),
                       rtol=0, atol=1e-12)

    # Purchased rows without positive Q & E carry null Price
    assert purch.loc[~valid, 'Price'].isna().all()

    # Specifically verify multi-producto-code collapsed Otros keys exist in 2008
    otros_purch = purch.loc[purch.index.get_level_values('j') == 'Otros']
    assert len(otros_purch) > 0
    otros_valid = (otros_purch['Quantity'].notna() & (otros_purch['Quantity'] > 0)
                   & otros_purch['Expenditure'].notna() & (otros_purch['Expenditure'] > 0))
    assert np.allclose(
        otros_purch.loc[otros_valid, 'Price'].to_numpy(dtype=float),
        (otros_purch.loc[otros_valid, 'Expenditure']
         / otros_purch.loc[otros_valid, 'Quantity']).to_numpy(dtype=float),
        rtol=0, atol=1e-12,
    )


@pytest.mark.requires_s3
def test_panama_full_country_food_acquired_and_kgprice_parity():
    """All three waves of Country('Panama').food_acquired() satisfy Price == E / Q
    on purchased positive rows, and kgprice agrees with kgvalue across Panama."""
    c = Country('Panama')
    fa = c.food_acquired()
    assert len(fa) == 570_942

    s_vals = fa.index.get_level_values('s')
    purch = fa.loc[s_vals == 'purchased']
    nonp = fa.loc[s_vals != 'purchased']
    assert nonp['Price'].isna().all()

    valid = (purch['Quantity'].notna() & (purch['Quantity'] > 0)
             & purch['Expenditure'].notna() & (purch['Expenditure'] > 0))
    assert np.allclose(
        purch.loc[valid, 'Price'].to_numpy(dtype=float),
        (purch.loc[valid, 'Expenditure'] / purch.loc[valid, 'Quantity']).to_numpy(dtype=float),
        rtol=0, atol=1e-12,
    )
    assert purch.loc[~valid, 'Price'].isna().all()

    # Derived kgprice and kgvalue now agree exactly across all waves
    kgval = c.food_prices(units='kgvalue')
    kgprc = c.food_prices(units='kgprice')
    assert kgval.index.equals(kgprc.index)
    assert np.allclose(kgval['Price'].to_numpy(dtype=float),
                       kgprc['Price'].to_numpy(dtype=float),
                       rtol=0, atol=1e-12)
