"""GH #1700: Panama 2008 food prices are total paid over total quantity.

Ruling (@ligon, 2026-12-31): where several purchases combine on one row,
``Price`` is total paid divided by total quantity, labelled as derived.
"""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country
from lsms_library.derivations import derivation_records
from lsms_library.transformations import _purchase_gap_donor_class

KEY = 'Panama::food_acquired::price-total-paid-over-quantity'
INDEX = ['t', 'i', 'j', 'u', 's']


@pytest.fixture(scope='module')
def record():
    return derivation_records('Panama')[KEY]


@pytest.fixture(scope='module')
def script(record):
    """The wave script, imported the way the registry imports it."""
    import sys
    return sys.modules[record.resolve().__module__]


def _rows(*rows):
    return pd.DataFrame(rows, columns=['i', 'j', 'u', 's', 'Quantity', 'Expenditure']).assign(t='2008')


def _one(out, i):
    got = out.xs(i, level='i')
    assert len(got) == 1
    return got.iloc[0]


# ---------------------------------------------------------------------------
# offline
# ---------------------------------------------------------------------------

def test_combined_purchases_are_priced_at_total_paid_over_total_quantity(script):
    out = script.aggregate_food_acquired(_rows(
        ('a', 'Otros', 'pound', 'purchased', 1.0, 2.0),
        ('a', 'Otros', 'pound', 'purchased', 3.0, 12.0),
        ('b', 'Arroz', 'pound', 'purchased', 4.0, 2.0)))
    a, b = _one(out, 'a'), _one(out, 'b')
    assert (a.Quantity, a.Expenditure, a.Price) == (4.0, 14.0, 3.5)     # the mean of ratios is 3.0
    assert (a.Derivation, b.Price, b.Derivation) == (KEY, 0.5, KEY)
    assert out.Price.dtype == np.float64 and out.Derivation.dtype == 'string'


def test_only_a_computed_price_on_a_physical_unit_takes_the_key(script):
    out = script.aggregate_food_acquired(_rows(
        ('money', 'Otros', pd.NA, 'purchased', np.nan, 4.0),
        ('money', 'Otros', pd.NA, 'purchased', 0.0, 6.0),
        ('no-payment', 'Arroz', 'pound', 'purchased', 5.0, np.nan),
        ('no-quantity', 'Arroz', 'pound', 'purchased', 0.0, 10.0),
        ('sums-to-zero', 'Arroz', 'pound', 'purchased', 2.0, 4.0),
        ('sums-to-zero', 'Arroz', 'pound', 'purchased', -2.0, 6.0),
        ('own', 'Arroz', 'pound', 'produced', 4.0, 8.0),
        ('gift', 'Arroz', 'pound', 'inkind', 2.0, np.nan),
        ('no-unit', 'Arroz', pd.NA, 'purchased', 2.0, 3.0)))
    money = _one(out, 'money')
    assert (money.Quantity, money.Expenditure, money.Price) == (10.0, 10.0, 1.0)
    assert pd.isna(money.Derivation)
    for i in ('no-payment', 'no-quantity', 'sums-to-zero', 'own', 'gift'):
        assert pd.isna(_one(out, i).Price) and pd.isna(_one(out, i).Derivation), i
    # A priced purchase with no recorded unit is still a ratio.
    assert _one(out, 'no-unit').Price == 1.5 and _one(out, 'no-unit').Derivation == KEY


def test_a_product_text_shared_by_three_codes_is_combined(script):
    raw = pd.DataFrame({
        'hogar': [101, 101, 101, 102], 'producto': [81, 82, 83, 1],
        's11a6a': [2.0, 6.0, np.nan, 2.0], 's11a6b': [39.0, 39.0, np.nan, 20.0],
        's11a6c': [1.0, 1.0, np.nan, 99999.0],
        's11a10a': [np.nan, np.nan, 5.0, 1.0], 's11a10b': [np.nan, np.nan, 39.0, 20.0],
        's11a11a': [np.nan, np.nan, 1.0, 2.0], 's11a11b': [np.nan, np.nan, 2.0, 1.0],
        's11a11c': 2.0, 's11a11d': 2.0})
    out = script.build_food_acquired(raw, pd.Series(['otros'] * 3 + ['leche']),
                                     {'otros': 'Otros', 'leche': 'Leche'})
    assert out.index.names == INDEX and out.index.is_unique
    bought = out.loc[('2008', '101', 'Otros', 'unit', 'purchased')]
    assert (bought.Quantity, bought.Expenditure, bought.Price) == (8.0, 2.0, 0.25)
    assert out.loc[('2008', '101', 'Otros', 'unit', 'produced'), 'Quantity'] == 5.0
    # 99999 is the missing-payment code, so there is nothing to divide.
    assert pd.isna(out.loc[('2008', '102', 'Leche', 'pound', 'purchased'), 'Price'])
    assert out.Derivation.notna().sum() == 1


def test_an_empty_frame_keeps_its_columns(script):
    out = script.aggregate_food_acquired(_rows())
    assert out.empty and out.index.names == INDEX
    assert list(out.columns) == ['Quantity', 'Expenditure', 'Price', 'Derivation']
    assert out.Price.dtype == np.float64


def test_the_registry_entry_describes_this_script(record, script):
    assert record.resolve() is script.derive_price and script.PRICE_KEY == KEY
    assert list(record.waves) == ['2008'] and list(record.columns) == ['Price']
    # The payment is the household's own, so the row may price another's gap.
    assert _purchase_gap_donor_class(KEY) == 'own-evidence'


# ---------------------------------------------------------------------------
# held data
# ---------------------------------------------------------------------------

@pytest.fixture(scope='module')
def panama():
    return Country('Panama')


@pytest.fixture(scope='module')
def food(panama):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return panama.food_acquired()


@pytest.fixture(scope='module')
def lines(panama):
    return panama.derivation_inputs(KEY)


@pytest.mark.requires_s3
def test_every_2008_price_is_the_ratio_and_the_key_is_on_the_physical_ones(food):
    assert food.groupby('t').size().to_dict() == {'1997': 155_742, '2003': 194_866, '2008': 220_334}
    f08 = food.xs('2008', level='t')
    priced = f08[f08.Price.notna()]
    assert len(priced) == 196_295
    assert set(priced.index.get_level_values('s')) == {'purchased'}
    np.testing.assert_allclose(priced.Price, priced.Expenditure / priced.Quantity, rtol=1e-12)

    by_value = priced.index.get_level_values('u').isin(['Value'])
    assert by_value.sum() == 6_662 and priced.Derivation[by_value].isna().all()
    assert (priced.Derivation[~by_value] == KEY).all()
    assert (food.Derivation == KEY).sum() == 189_633 == food.Derivation.notna().sum()
    assert food.attrs['derivations']['Panama'][KEY] == {
        'rows': 189_633, 'columns': ['Price'], 'in': 'food_acquired'}


@pytest.mark.requires_s3
def test_the_source_lines_rebuild_the_keyed_prices_and_eight_moved(food, lines, record):
    keyed = food[food.Derivation == KEY].droplevel('v').reorder_levels(INDEX)
    grouped = lines.groupby(INDEX)[['s11a6a', 's11a6c']]
    total, n = grouped.sum(), grouped.size()
    assert len(lines) == 189_646 and lines[['s11a6a', 's11a6c']].gt(0).all(axis=None)
    assert len(total) == len(keyed) and total.index.isin(keyed.index).all()
    keyed = keyed.reindex(total.index)
    np.testing.assert_allclose(keyed.Quantity, total.s11a6a, rtol=1e-12)
    np.testing.assert_allclose(keyed.Expenditure, total.s11a6c, rtol=1e-12)
    np.testing.assert_allclose(keyed.Price, record.resolve()(total.s11a6c, total.s11a6a), rtol=1e-12)

    combined = n[n > 1]
    assert len(combined) == 12 and combined.sum() == 25
    old = (lines.s11a6c / lines.s11a6a).groupby(INDEX).mean()     # the rule before GH #1700
    moved = ~np.isclose(old, keyed.Price, rtol=1e-9, atol=0)
    assert moved.sum() == 8 and set(total.index[moved].get_level_values('j')) == {'Otros'}
    assert set(total.index[moved]) <= set(combined.index)


@pytest.mark.requires_s3
def test_the_four_price_modes(panama, food):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        price = {u: panama.food_prices(units=u)
                 for u in ('kgvalue', 'kgprice', 'unitvalue', 'unitprice')}
    assert {u: len(p) for u, p in price.items()} == {
        'kgvalue': 483_661, 'kgprice': 483_661, 'unitvalue': 483_661, 'unitprice': 490_846}
    for reported, computed in (('kgprice', 'kgvalue'), ('unitprice', 'unitvalue')):
        # `unitprice` alone keeps the rows in money (Price 1.0) or no known unit.
        extra = price[reported].index.difference(price[computed].index)
        assert set(extra.get_level_values('u')) <= {'Value', 'Unknown'}
        same = price[reported].Price.reindex(price[computed].index)
        np.testing.assert_allclose(same, price[computed].Price, rtol=1e-9)
        assert 'Derivation' not in price[reported].columns
        assert price[reported].attrs['derivations']['Panama'][KEY]['in'] == 'food_acquired'
    # Per native unit, 2008 serves exactly the prices `food_acquired` carries.
    unit = price['unitprice'].xs('2008', level='t').Price
    served = food.xs('2008', level='t').Price.dropna()
    pd.testing.assert_series_equal(unit.sort_index(),
                                   served.reorder_levels(unit.index.names).sort_index(),
                                   rtol=1e-12)
