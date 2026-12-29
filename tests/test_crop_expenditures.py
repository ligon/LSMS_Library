"""``crop_expenditures`` (GH #2395): what crop inputs cost, and what those used were worth.

The first part runs the calculation on small made-up tables.  The second reads the served tables
of Burkina Faso, Mali and Niger, needs credentials (``requires_s3``), and skips only where a source file is not held.
"""
import json
import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import crop_expenditures as X
from lsms_library import transformations as T
from lsms_library.country import _check_table_kwargs
from lsms_library.derivations import derivation_records, records_for, resolve_callable, union_keys
from tests.served_data import held

W = '2018-19'
PLAIN = X.Rules()
COUNTRY = 'Niger'
KEYED = ('t', 'v', 'i', 'plot_id', 'input', 'crop', 'u')
#: households -> (cluster, District, Region); D1 is a District of both Regions
PLACES = {'v1': ('D1', 'R1'), 'v2': ('D1', 'R1'), 'v3': ('D2', 'R1'), 'v4': ('D1', 'R2')}


def line(i, used=np.nan, paid=np.nan, bought=np.nan, *, v='v1', t=W, input='NPK', crop=X.ANY_CROP, u='Kg',
         bought_u=None, plot=X.FARM, **more):
    """One ``plot_inputs`` row; a purchase is in the unit of use unless *bought_u* says otherwise."""
    return {'t': t, 'v': v, 'i': i, 'plot_id': plot, 'input': input, 'crop': crop, 'u': u, 'Quantity': used,
            'Quantity_purchased': bought, 'Unit_purchased': bought_u or (u if bought == bought else pd.NA),
            'Value_purchased': paid, 'Purchased': bool(paid == paid or bought == bought), **more}


def frame(rows):
    return pd.DataFrame(rows).set_index(list(KEYED))


def geography(rounds=(W,)):
    return pd.DataFrame([{'t': t, 'v': v, 'Region': r, 'District': d} for t in rounds for v, (d, r) in PLACES.items()]
                        ).set_index(['t', 'v'])


def sale(i, crop, sold, value, *, v='v1', t=W, u='Kg', kg=np.nan):
    return {'t': t, 'v': v, 'i': i, 'crop': crop, 'Quantity_sold': sold, 'Unit_sold': u, 'Value_sold': value,
            'Quantity_sold_kg': kg}


def table(rows, sales=(), rules=PLAIN, rounds=(W,), country=COUNTRY, **kw):
    crops = pd.DataFrame(list(sales)).set_index(['t', 'v', 'i', 'crop']) if sales else None
    return X.build(frame(rows), crops, geography(rounds), country, rules=rules, **kw)


def of(out, i, **levels):
    """The one row of household *i*."""
    keep = out.index.get_level_values('i') == i
    for k, x in levels.items():
        keep &= out.index.get_level_values(k) == x
    assert keep.sum() == 1, out[keep]
    return out[keep].iloc[0]


def buyers(n, price, *, v='v1', prefix='b', **kw):
    """*n* households that bought 10 units at *price* and used them."""
    return [line(f'{prefix}{k}', 10, 10 * price, 10, v=v, **kw) for k in range(n)]


def notes(row):
    return [] if pd.isna(row.Price_note) else row.Price_note.split(X.NOTE_SEP)


# --- own purchases ----------------------------------------------------------

def test_the_household_pays_its_own_price_and_the_purchase_is_never_scaled():
    out = table([line('h', 30, 5000, 10)])
    row = of(out, 'h')
    assert (row.Expenditure, row.Quantity_purchased, row.Quantity) == (5000, 10, 30)
    assert (row.Price, row.Value, row.Price_source) == (500, 15000, X.OWN)
    assert pd.isna(row.Price_level) and pd.isna(row.Price_households)
    assert notes(row) == [X.UNCHECKED]                       # nobody else to check it against


def test_a_purchase_in_another_unit_is_a_row_of_its_own_and_prices_through_the_size():
    out = table([line('h', 100, 20000, 1, bought_u='Sac (50 kg)')])
    used, bought = of(out, 'h', u='Kg'), of(out, 'h', u='Sac (50 kg)')
    assert (used.Quantity, used.Price, used.Value, used.Price_source) == (100, 400, 40000, X.OWN_SIZE)
    assert pd.isna(used.Expenditure) and pd.isna(bought.Quantity) and pd.isna(bought.Value)
    assert (bought.Expenditure, bought.Quantity_purchased, notes(bought)) == (20000, 1, [X.NOT_USED, X.UNCHECKED])


def test_two_purchase_lines_add_up_and_stay_apart_in_the_purchase_view():
    rows = [line('h', 10, 1000, 2), line('h', np.nan, 3000, 6)]
    row = of(table(rows), 'h')
    assert (row.Expenditure, row.Quantity_purchased, row.Price) == (4000, 8, 500)
    lines = table(rows, view='purchases')
    assert list(lines.index.names) == X.PURCHASE_LEVELS and lines.index.is_unique
    assert lines.Expenditure.tolist() == [1000, 3000] and list(lines.index.get_level_values('purchase_obs')) == [1, 2]


def test_mali_sack_inference_prices_only_the_buyer_and_keeps_the_original_warning():
    marker = 'Mali::plot_inputs::purchase-sac-as-kilogram'
    composite = union_keys([marker, 'Mali::plot_inputs::tonne-code-reunited'])
    rows = [*buyers(3, 240, Derivation=composite), line('uses-kg', 3),
            *buyers(6, 11500, v='v2', prefix='s', u='Sac'),
            *buyers(3, 500, v='v2', prefix='m', input='Manure', u='Sac'),
            line('uses-manure', 2, input='Manure', u='Sac')]
    out = table(rows, country='Mali')
    assert of(out, 'b0').Price == 240
    assert pd.isna(of(out, 'uses-kg').Price)
    # A Q07 receipt in the original unit has no bearing on these Q09 purchases.
    gifts = [dict(r, Received_as_gift=True, Quantity_received_as_gift=3, Unit_received_as_gift='Sac')
             if 'Derivation' in r else r for r in rows]
    pd.testing.assert_frame_equal(table(gifts, country='Mali'), out, check_exact=True)
    manure = of(out, 'uses-manure')
    assert X.DOUBTFUL in notes(manure) and pd.isna(manure.Value)
    # After holding one buyer out only two original Sac observations remain.
    held_out = table(rows, country='Mali', held_out=['b0'])
    assert of(held_out, 'uses-manure').Value == 1000
    assert X.DOUBTFUL not in notes(of(held_out, 'uses-manure'))


def test_what_pair_says_of_a_purchase():
    rows = [line('a', 1, 100, 1), line('b', 1, 100), line('c', 1, np.nan, 5), line('d', 1, 0, 5),
            line('e', 1, 100, 5, bought_u='Unknown'), line('f', 1, Purchased=True) | {'Purchased': True},
            line('g', 1, 100, 5, bought_u='Autre')]
    got = table(rows, view='purchases').pair.droplevel(['t', 'v', 'input', 'j', 'grade', 'u', 'purchase_obs'])
    assert got.to_dict() == {'a': 'complete', 'b': 'no_quantity', 'c': 'no_payment', 'd': 'zero_payment',
                             'e': 'no_unit', 'f': 'neither', 'g': 'no_unit'}


# --- local medians ----------------------------------------------------------

def test_three_other_households_are_needed_and_the_own_one_never_counts():
    rows = [line('h', 5), *buyers(2, 100)]
    assert notes(of(table(rows), 'h')) == [X.FEW_OTHERS] and pd.isna(of(table(rows), 'h').Value)
    row = of(table([line('h', 5), *buyers(3, 100)]), 'h')
    assert (row.Price, row.Value, row.Price_source, row.Price_level, row.Price_households) == (100, 500, X.LOCAL, 'v', 3)
    # the household's own purchase of the same input, made in a unit without size, is not among "others"
    own = [line('h', 5, 90, 1, bought_u='Tas'), *buyers(2, 100)]
    assert pd.isna(of(table(own), 'h', u='Kg').Price)


def test_the_median_takes_one_price_per_household():
    many = [line('b0', 10, 9000, 10), line('b0', np.nan, 9000, 10), *buyers(3, 100, prefix='c')]
    assert of(table([line('h', 1), *many]), 'h').Price == 100          # 900, 100, 100, 100


def test_the_ladder_widens_and_a_district_is_keyed_with_its_region():
    assert of(table([line('h', 1), *buyers(3, 100, v='v2')]), 'h').Price_level == 'District'
    assert of(table([line('h', 1), *buyers(3, 100, v='v3')]), 'h').Price_level == 'Region'
    # v4's District has the same name as v1's, in another Region
    assert of(table([line('h', 1), *buyers(3, 100, v='v4')]), 'h').Price_level == 'country'


@pytest.mark.parametrize('seed', range(3))
def test_the_ladder_agrees_with_the_one_that_values_food_gaps(seed):
    rng = np.random.default_rng(seed)
    n = 400
    d = pd.DataFrame({'t': W, 'i': [f'h{k}' for k in rng.integers(0, 120, n)], 'j': rng.choice(list('ab'), n),
                      'u': rng.choice(['Tas', 'Kg'], n), 'v': rng.choice(list(PLACES), n),
                      'q': rng.integers(1, 9, n).astype(float), 'paid': rng.integers(1, 9, n) * 100.})
    d = d.drop_duplicates(['i', 'j', 'u'])
    d['v'] = d.groupby('i').v.transform('first')
    recipient = rng.random(len(d)) < .4
    geo = geography()
    food = d.assign(s='purchased').set_index(['t', 'v', 'i', 'j', 'u', 's'])
    price, level, households, _, _ = T._purchase_gap_rung(
        food, d.t.to_numpy(), d.u.to_numpy(), d.paid.to_numpy(), d.q.to_numpy(), ~recipient, recipient, geo=geo)
    place = X._placed(d.assign(input='x', grade='', unit=d.u, own_cluster_only=False), geo, COUNTRY)
    got = X._ladder(place[recipient].reset_index(drop=True), place[~recipient].reset_index(drop=True))
    np.testing.assert_allclose(got.Price, price[recipient])
    named = pd.Series(level[recipient]).replace({'national': 'country'}).fillna('')
    assert got.Price_level.tolist() == named.tolist() and np.isfinite(price[recipient]).sum() > 20
    assert (got.Price_households[got.Price.notna()].to_numpy() == households[recipient][got.Price.notna()]).all()


# --- the ten-times rules ----------------------------------------------------

def test_an_own_price_far_off_gives_way_unless_the_same_wrong_unit_is_on_both_sides():
    other = buyers(5, 100)
    low = of(table([line('h', 100, 100, 100), *other]), 'h')
    assert (low.Price, low.Price_source, low.Value) == (100, X.LOCAL, 10000) and X.REPLACED in notes(low)
    assert low.Price_households == 5                                     # it bought too, and is not one of them
    high = of(table([line('h', 10, 20000, 10), *other]), 'h')            # used what it bought
    assert (high.Price, high.Value, notes(high)) == (2000, 20000, [X.TOO_HIGH])
    more = of(table([line('h', 21, 20000, 10), *other]), 'h')            # used over twice of it
    assert (more.Price, X.REPLACED in notes(more)) == (100, True)
    near = of(table([line('h', 10, 9900, 10), *other]), 'h')             # 9.9 times: kept, no note
    assert near.Price == 990 and notes(near) == []


def test_a_purchase_far_off_the_country_median_prices_nobody_but_a_low_one_its_cluster():
    usual = buyers(6, 100, v='v4')
    high = [line('h', 1), *buyers(3, 5000, prefix='c'), *usual]
    assert of(table(high), 'h').Price == 100
    low = [line('h', 1), *buyers(3, 5, prefix='c'), *usual]
    assert (of(table(low), 'h').Price, of(table(low), 'h').Price_level) == (5, 'v')
    outside = [line('h', 1, v='v2'), *buyers(3, 5, prefix='c'), *usual]
    assert of(table(outside), 'h').Price == 100                          # same District, not the cluster


def test_a_unit_that_a_cluster_uses_for_something_smaller_gives_no_value():
    """Seen from another input: three of the cluster's purchases in Sac are far too low."""
    rows = [*buyers(6, 20000, v='v4', u='Sac'), *buyers(6, 20000, v='v4', u='Sac', input='Urea', prefix='u'),
            *buyers(3, 200, u='Sac', prefix='c'), line('h', 40, u='Sac', input='Urea')]
    row = of(table(rows), 'h')
    assert pd.isna(row.Value) and pd.isna(row.Price) and notes(row) == [X.DOUBTFUL]
    assert (row.Quantity, X.SEED != 'NPK') == (40, True)
    seen = table(rows).attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]['notes']
    assert seen[X.DOUBTFUL]['rows'] == 1
    two = [r for r in rows if r['i'] != 'c2']
    assert of(table(two), 'h').Price == 20000
    def among(n):                                                        # the three low ones among n purchases there
        return of(table([*rows, *buyers(n - 3, 20000, u='Sac', prefix='n')]), 'h')
    assert notes(among(6)) == [X.DOUBTFUL] and among(7).Price == 20000   # half of them is enough


# --- units ------------------------------------------------------------------

@pytest.mark.parametrize('bought_u, used_u, price', [
    ('Kg', 'Gramme', .1), ('Sac (50 kg)', 'Kg', 2), ('Kg', 'Sac (50 kg)', 5000), ('Tonne', 'Kg', .1),
    ('Gramme', 'Kg', None), ('Kg', 'Tonne', None), ('Sac (50 kg)', 'Tonne', None)])
def test_a_price_is_carried_down_a_size_band_and_never_up(bought_u, used_u, price):
    row = of(table([line('h', 1, u=used_u), *buyers(3, 100, u=bought_u)]), 'h')
    if price is None:
        assert pd.isna(row.Price) and notes(row) == [X.SMALLER]
    else:
        assert row.Price == pytest.approx(price) and row.Price_source == X.LOCAL_SIZE


def test_a_use_over_a_hundred_times_the_usual_has_no_value():
    usual = [line(f'b{k}', 10, 1000, 10) for k in range(30)]
    over, under = (of(table([line('h', q), *usual]), 'h') for q in (1001, 999))
    assert pd.isna(over.Value) and X.HUNDRED in notes(over) and over.Quantity == 1001
    assert under.Value == 99900
    # the reference is at least one kilogram, and the cell at least 30 uses
    grams = [line(f'b{k}', 5, 500, 5, u='Gramme') for k in range(30)]
    assert of(table([line('h', 99, 9900, 99), *grams]), 'h').Value == 9900
    assert notes(of(table([line('h', 101, 9900, 99), *grams]), 'h')) == [X.HUNDRED]
    assert of(table([line('h', 1001), *usual[:28]]), 'h').Value == 100100


@pytest.mark.parametrize('unit', ['Unknown', 'Autre', 'Value'])
def test_a_unit_that_names_nothing_prices_nothing(unit):
    row = of(table([line('h', 5, 500, 5, u=unit), *buyers(4, 100, u=unit)]), 'h')
    assert pd.isna(row.Price) and notes(row) == [X.NO_UNIT] and row.Expenditure == 500


def test_two_labels_of_one_code_price_each_other_where_the_country_says_so():
    twin = {'t': W, 'input': 'Manure', 'used': 'Charrettée', 'bought': 'Charrette', 'derivation': 'k'}
    rows = [line('h', 2, input='Manure', u='Charrettée'), *buyers(3, 1000, input='Manure', u='Charrette'),
            line('n', 2, input='Compost', u='Charrettée'), *buyers(3, 900, input='Compost', u='Charrette', prefix='c')]
    yes = table(rows, rules=X.Rules(units_alike=(twin,)))
    assert (of(yes, 'h').Price, of(yes, 'h').name[-1]) == (1000, 'Charrettée')
    assert pd.isna(of(yes, 'n').Price)                                   # another input
    assert pd.isna(of(table(rows), 'h').Price)                           # no rule
    own = table([line('o', 3, 4000, 4, input='Manure', u='Charrettée', bought_u='Charrette')],
                rules=X.Rules(units_alike=(twin,)))
    assert (of(own, 'o', u='Charrettée').Price, of(own, 'o', u='Charrettée').Price_source) == (1000, X.OWN)


# --- seed -------------------------------------------------------------------

def seeds(crop, **kw):
    return line('h', 2, input='Seed', crop=crop, **kw)


def test_labels_that_differ_in_capitals_only_stay_apart():
    """Niger 2021-22: nobody has shown that its two ox carts are one unit (GH #1751)."""
    rows = [line('h', 2, input='Manure', u='Charrette bovine'), *buyers(3, 1000, input='Manure', u='Charrette Bovine')]
    assert notes(of(table(rows), 'h')) == [X.OTHER_UNITS] and not X.rules_for('Niger').units_alike


def test_crop_sales_price_seed_last_and_only_seed():
    sold = [sale(f's{k}', 'Mil', 10, 2000) for k in range(3)]
    row = of(table([seeds('Mil')], sold), 'h')
    assert (row.Price, row.Price_source, row.Price_level) == (200, X.SALES, 'v')
    bought = [seeds('Mil'), *buyers(3, 500, input='Seed', crop='Mil')]
    assert of(table(bought, sold), 'h').Price_source == X.LOCAL
    assert pd.isna(of(table([line('h', 2, crop='Mil')], sold), 'h').Price)
    # the household's own sale is not a price from others
    assert pd.isna(of(table([seeds('Mil')], [sale('h', 'Mil', 10, 2000), *sold[:2]]), 'h').Price)
    weighed = [sale(f's{k}', 'Mil', 2, 2000, u='Tas', kg=10) for k in range(3)]
    assert of(table([seeds('Mil')], weighed), 'h').Price_source == X.SALES_SIZE


@pytest.mark.parametrize('crop, note', [
    ('Coton', X.NOT_SEED), ('Pastèque', X.NOT_SEED), ('Tomate', X.NOT_SEED), ('Carotte', X.NOT_SEED),
    ('Gombo', X.NOT_SEED), ('Melon', X.NOT_SEED), ('Autre crop', X.MIXED)])
def test_sales_that_never_price_their_seed(crop, note):
    row = of(table([seeds(crop)], [sale(f's{k}', crop, 10, 2000) for k in range(6)]), 'h')
    assert pd.isna(row.Price) and notes(row) == [note]
    assert row[['Price_source', 'Price_level', 'Price_households']].isna().all()


def test_a_sale_far_off_its_country_median_prices_nobody():
    usual = [sale(f's{k}', 'Mil', 10, 2000, v='v4') for k in range(6)]
    near = [sale(f'c{k}', 'Mil', 10, 30000) for k in range(3)]
    assert of(table([seeds('Mil')], [*usual, *near]), 'h').Price == 200
    low = [sale(f'c{k}', 'Mil', 100, 1000) for k in range(3)]            # no exception for its cluster
    assert of(table([seeds('Mil')], [*usual, *low]), 'h').Price == 200


def test_a_payment_for_the_seed_used_prices_that_household_only():
    rule = {'t': W, 'input': 'Seed', 'derivation': 'k'}
    rules = X.Rules(use_from_plots=(W,), payment_for_use=(rule,))
    rows = [line(f'p{k}', 10, 3000, input='Seed', crop='Mil', plot='p') for k in range(4)]
    rows += [line('h', 10, input='Seed', crop='Mil', plot='p'),
             line('m', 10, 3000, input='Seed', crop='Riz', plot='p'), line('m', 5, input='Seed', crop='Riz', plot='q')]
    out = table(rows, rules=rules)
    p, m = of(out, 'p0'), of(out, 'm')
    assert (p.Value, p.Price, p.Price_source, notes(p)) == (3000, 300, X.FOR_USE, [])
    assert (p.Expenditure, p.Quantity) == (3000, 10)                     # the payment stands beside the use it is for
    assert pd.isna(of(out, 'h').Price)
    assert (m.Value, m.Quantity, notes(m)) == (3000, 15, [X.PART])       # the other plot has no payment
    m = of(table(rows, [sale(f's{k}', 'Riz', 10, 2000) for k in range(3)], rules=rules), 'm')
    assert (m.Value, notes(m)) == (3000 + 5 * 200, [])                   # and takes the next price where there is one
    assert pd.isna(of(table(rows, rules=X.Rules(use_from_plots=(W,))), 'p0', u='Kg').Price)


# --- mixed categories, corrected payments, site Q -------------------------

def test_others_price_a_mixed_category_only_in_the_rounds_listed():
    rows = [line('h', 1, input='Other organic'), line('o', 4, 60, 2, input='Other organic'),
            *buyers(4, 30, input='Other organic')]
    row = of(table(rows), 'h')
    assert pd.isna(row.Price) and notes(row) == [X.MIXED]
    assert of(table(rows), 'o').Price_source == X.OWN
    listed = {'input': 'Other organic', 'j': X.ANY_CROP, 'scores': {W: {'others': True}, '2021-22': {'others': False}}}
    assert of(table(rows, rules=X.Rules(mixed=(listed,))), 'h').Price == 30
    later = [r | {'t': '2021-22'} for r in rows]
    assert pd.isna(of(table(later, rules=X.Rules(mixed=(listed,)), rounds=('2021-22',)), 'h').Price)


def test_a_corrected_payment_prices_others_only_when_its_key_is_classed(monkeypatch):
    rows = [line('h', 1), *buyers(3, 100, Derivation='Niger::plot_inputs::new-correction')]
    out = table(rows)
    assert pd.isna(of(out, 'h').Price) and of(out, 'b0').Price == 100
    assert of(out, 'b0').Derivation == 'Niger::plot_inputs::new-correction'
    monkeypatch.setitem(X.PAYMENT_CLASSES, 'Niger::plot_inputs::new-correction', 'own')
    assert of(table(rows), 'h').Price == 100


@pytest.mark.parametrize("reason, may_price", [
    ("purchase-in-both-seasons", False),
    ("unit-code-as-quantity-bought", False),
    ("use-in-both-seasons", True),
    ("quantity-used-99-unknown", True),
    ("quantity-used-99-unknown+Niger::plot_inputs::unit-code-as-quantity-bought", False),
])
def test_a_use_correction_is_distinct_from_an_unusable_purchase(reason, may_price):
    key = f"Niger::plot_inputs::{reason}"
    rows = [line("h", 1), *buyers(3, 100, Derivation=key)]
    price = of(table(rows), "h").Price
    assert price == 100 if may_price else pd.isna(price)


def test_a_quantity_site_q_names_neither_prices_nor_is_valued():
    usual = [line(f'b{k}', 10, 1000, 10) for k in range(40)]
    row = of(table([line('h', 10, 5 * 10 ** 8, 10 ** 6), *usual]), 'h')       # 500 a unit, not far off
    assert row.Price == 100 and row.Price_source == X.LOCAL and row.Quantity_purchased == 10 ** 6
    heaps = [r | {'u': 'Tas', 'Unit_purchased': 'Tas'} for r in usual]         # no size, so no other rule sees it
    use = of(table([line('h', 10 ** 6, u='Tas'), *heaps]), 'h')
    assert pd.isna(use.Value) and notes(use) == [X.QUANTITY] and use.Quantity == 10 ** 6


# --- the plot answers -------------------------------------------------------

@pytest.mark.parametrize('total, plots, own, note', [
    (1000, 50, False, X.PLOTS_HIGH), (1000, 50, True, X.PLOTS_PAID), (50, 1000, False, X.PLOTS_LOW),
    (1000, 101, False, None), (50, 499, False, None)])
def test_a_total_far_from_the_households_plot_answers_is_noted(total, plots, own, note):
    paid = (total * 100, total) if own else ()
    rows = [line('h', total, *paid), line('h', plots / 2, plot='a'), line('h', plots / 2, plot='b'), *buyers(4, 100)]
    row = of(table(rows), 'h')
    assert row.Quantity == total and notes(row) == ([note] if note else [])
    assert pd.isna(row.Value) if note == X.PLOTS_HIGH else row.Value == total * 100
    counted = table(rows).attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]['notes']
    assert counted == ({note: {'rows': 1, 'Value': 0. if note == X.PLOTS_HIGH else total * 100.}} if note else {})


def test_a_total_too_high_at_a_neighbours_price_is_not_the_payment():
    """It bought what it used, but its own price gave way to the local one."""
    row = of(table([line('h', 1000, 1000, 1000), line('h', 50, plot='a'), *buyers(5, 100)]), 'h')
    assert pd.isna(row.Value) and notes(row) == [X.PLOTS_HIGH] and row.Expenditure == 1000


def test_a_bare_sack_counts_as_any_size_it_can_have():
    def note(input, kilos):
        rows = [line('h', 10, input=input, u='Sac'), line('h', kilos, input=input, plot='a'),
                *buyers(4, 100, input=input, u='Sac')]
        return notes(of(table(rows), 'h'))
    assert note('NPK', 24) == [X.PLOTS_HIGH] and note('NPK', 26) == []   # 250 to 500 kg
    assert note('NPK', 4900) == [] and note('NPK', 5100) == [X.PLOTS_LOW]
    assert note('Manure', 9000) == []                                    # 250 to 1,000 kg


def test_plot_rows_are_never_added_to_a_total_and_are_counted_where_there_is_none():
    out = table([line('h', 10, 1000, 10), line('h', 10, plot='a'), line('p', 5, plot='a')])
    assert out.Quantity.sum() == 10 and out.attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]['inputs_on_plots_only'] == 1
    plots = table([line('h', np.nan, 1000, 10), line('h', 4, plot='a'), line('h', 6, plot='b')],
                  rules=X.Rules(use_from_plots=(W,)))
    assert of(plots, 'h').Quantity == 10 and of(plots, 'h').Value == 1000


# --- other rounds -----------------------------------------------------------

def rounds_evidence(prices):
    rows = [line(f'{t}{k}', 1, p, 1, t=t, input='Manure') for t, p in prices.items() for k in range(5)]
    flat = X._flat(frame(rows), None, COUNTRY)
    return X._evidence(X._purchase_lines(flat, COUNTRY), PLAIN, X.stated_sizes)


def test_a_price_unlike_the_other_rounds_is_blank_only_where_two_of_them_agree():
    def found(**prices):
        got = X.compare_rounds(rounds_evidence(prices))
        return {(r.t, r.blank) for r in got[got.per.eq('')].itertuples()}
    assert found(a=250, b=10, c=12, d=7) == {('a', True)}
    assert found(a=250, b=10) == {('a', False), ('b', False)}            # which of the two is off?
    assert found(a=250, b=10, c=90) == {('b', True)}
    assert found(a=2500, b=10, c=150) == {('a', False), ('b', False)}    # the others disagree too
    assert found(a=90, b=10, c=12) == set()


def test_the_listed_cells_are_noted_and_the_blank_ones_lose_their_value():
    cell = {'t': W, 'input': 'Manure', 'j': X.ANY_CROP, 'grade': X.AS_REPORTED, 'u': 'Kg'}
    rows = [line('h', 3, input='Manure'), *buyers(4, 250, input='Manure')]
    noted = of(table(rows, rules=X.Rules(unlike_rounds=(cell,))), 'h')
    assert noted.Value == 750 and notes(noted) == [X.ROUNDS]
    out = table(rows, rules=X.Rules(unlike_rounds=({**cell, 'blank': True},)))
    assert pd.isna(of(out, 'h').Value) and notes(of(out, 'h')) == [X.ROUNDS] and of(out, 'h').Quantity == 3
    assert of(out, 'b0').Value == 2500                                   # its own price, not the cell's


# --- Niger seed prices, 2014-15 ---------------------------------------------

@pytest.mark.parametrize('crop', ['Oignon frais', 'Niébé/Haricots secs'])
def test_gram_purchases_price_only_the_buyer_even_in_the_same_cluster(crop):
    t = '2014-15'
    good = dict(t=t, input='Seed', crop=crop, u='Gramme')
    rows = [line('own', 500, 700, 500, **good), line('other', 500, **good), *buyers(4, 15000, **good)]
    assert of(table(rows, rounds=(t,)), 'other').Value == 7500000
    fit = Fit('country', [dict(good=f'Seed: {crop}', u='Gramme', market=COUNTRY,
                               native_price=15000., native_n=9)])
    kw = dict(rounds=(t,), rules=X.rules_for(COUNTRY))
    for price in (X.local_medians, X.FittedPrices([fit], COUNTRY)):
        out = table(rows, price_step=price, **kw)
        buyer, other = of(out, 'own'), of(out, 'other')
        assert (buyer.Price_source, buyer.Value, buyer.Expenditure) == (X.OWN, 700, 700)
        assert pd.isna(other.Price) and pd.isna(other.Value) and notes(other) == [X.PURCHASE_UNIT]
        held_back = of(table(rows, held_out=['own'], price_step=price, **kw), 'own')
        assert pd.isna(held_back.Price) and held_back.Expenditure == 700
    clean = table(rows, view='purchases', rounds=(t,))
    pd.testing.assert_frame_equal(clean, table(rows, view='purchases', **kw))


@pytest.mark.parametrize('reports_attached', [True, False])
def test_niger_fit_preserves_repeated_lines_and_refuses_old_gram_evidence(monkeypatch, reports_attached):
    """A shared price per kg lets a gram purchase affect even a household asking for kg."""
    from bench.research.crop_expenditures.fit import fit_purchases
    from lsms_library import Metrology

    if not reports_attached:
        original = Metrology.from_tables

        def bare(manifest, *, prices, conversions, reports):
            return original(manifest, prices=prices, conversions=conversions)

        monkeypatch.setattr(Metrology, 'from_tables', staticmethod(bare))
    t = '2014-15'
    seed = dict(t=t, input='Seed', crop='Niébé/Haricots secs')
    kg = buyers(12, 500, **seed)
    rows = [line('h', 2, **seed), *kg, kg[0], *buyers(12, 1000, prefix='g', u='Gramme', **seed)]
    view = table(rows, rounds=(t,), view='purchases')
    clean = fit_purchases(view, COUNTRY, 'country')
    assert bool(clean.manifest['reports']) == reports_attached
    if reports_attached:
        reports = clean.measurements(X.TABLE, role='purchase')
        assert reports.index.is_unique and len(reports) == 13
        assert set(reports.index.get_level_values('purchase_obs').astype(str)) == {'1', '2'}
        assert set(reports.native_unit) == {'Kg'}
    rules = X.rules_for(COUNTRY)
    with monkeypatch.context() as m:
        m.setattr(X, 'rules_for', lambda country: PLAIN)
        old = fit_purchases(view, COUNTRY, 'country')
    for step, fit_class in [('price_step', X.FittedPrices), ('size_step', X.FittedSizes)]:
        def apply(fit):
            return table(rows, rounds=(t,), rules=rules, **{step: fit_class([fit], COUNTRY)})
        with pytest.raises(X.CropExpendituresError, match='Refit without the own_only purchases'):
            apply(old)
        assert of(apply(clean), 'h').Value == pytest.approx(1000)


def test_niger_seed_restriction_follows_the_unit_bought_and_allows_kilogram_prices():
    t = '2014-15'
    good = dict(t=t, input='Seed', crop='Niébé/Haricots secs', u='Gramme')
    rows = [line('use', 500, **good), *buyers(4, 1000, **good),
            *buyers(3, 500, bought_u='Kg', prefix='kg', **good)]
    for key, change in [('round', dict(t=W)), ('crop', dict(crop='Mil')), ('grade', dict(Improved=True))]:
        control = {**good, **change}
        rows.extend([line(key, 2, **control), *buyers(3, 900, prefix=key, **control)])
    out = table(rows, rounds=(t, W), rules=X.rules_for(COUNTRY))
    use = of(out, 'use')
    assert (use.Price_source, use.Price, use.Value, use.Price_households) == (X.LOCAL_SIZE, .5, 250, 3)
    assert [of(out, k).Price for k in ('round', 'crop', 'grade')] == [900, 900, 900]


# --- purchases that look like another good ----------------------------------

COMPOST = {'t': W, 'input': 'Compost', 'j': X.ANY_CROP, 'grade': X.AS_REPORTED, 'derivation': 'k'}


def test_compost_bought_at_the_price_of_fertilizer_prices_nobody_else():
    good = dict(input='Compost')
    rows = [line('h', 1000, **good), line('far', 1000, v='v4', **good), line('g', 500, u='Gramme', **good),
            line('low', 50, 100, 10, **good), line('high', 50, 30000, 10, **good), *buyers(4, 220, **good),
            line('cart', 2, u='Charretée', **good), *buyers(3, 500, u='Charretée', prefix='c', **good),
            line('m', 3, input='Manure'), *buyers(3, 200, input='Manure', prefix='m'),
            line('y', 3, t='2021-22', **good), *buyers(3, 200, t='2021-22', prefix='y', **good)]
    before = table(rows, rounds=(W, '2021-22'))
    assert [of(before, i).Price for i in ('h', 'far', 'g', 'low', 'high')] == [220, 220, .22, 220, 220]
    out = table(rows, rules=X.Rules(priced_as_fertilizer=(COMPOST,)), rounds=(W, '2021-22'))
    for i in ('h', 'far', 'g'):                                          # cluster, country and stated size
        row = of(out, i)
        assert pd.isna(row.Price) and pd.isna(row.Value) and pd.isna(row.Price_source), i
        assert row.Quantity > 0 and notes(row) == [X.FERTILIZER_PRICE], i
    for i, price in (('low', 10), ('high', 3000), ('b0', 220)):          # its own, however far off
        row = of(out, i)
        assert (row.Price, row.Price_source, notes(row)) == (price, X.OWN, [X.UNCHECKED]), i
    assert [of(out, i).Value for i in ('cart', 'm', 'y')] == [1000, 600, 600]
    counted = out.attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]['notes']
    assert counted[X.FERTILIZER_PRICE] == {'rows': 3, 'Value': 0.}
    few = table([line('h', 5, **good), *buyers(2, 220, **good)], rules=X.Rules(priced_as_fertilizer=(COMPOST,)))
    assert notes(of(few, 'h')) == [X.FEW_OTHERS]                         # no price to refuse


def test_no_fit_prices_that_compost_either():
    rules, good = X.Rules(priced_as_fertilizer=(COMPOST,)), dict(input='Compost')
    fit = Fit('country', [dict(good='Compost', u=u, market=COUNTRY, native_price=300., native_n=9, price_equivalent=20.,
                               factor_n=99, factor_anchor_n=99) for u in ('Kg', 'Tas')])
    rows = [line('h', 5, **good), line('s', 2, u='Tas', **good), *buyers(3, 220, **good)]
    priced = table(rows, rules=rules, price_step=X.FittedPrices([fit], COUNTRY))
    assert notes(of(priced, 'h')) == [X.FERTILIZER_PRICE] and of(priced, 's').Price == 300
    sized = table(rows, rules=rules, size_step=X.FittedSizes([fit], COUNTRY))
    assert [notes(of(sized, i)) for i in 'hs'] == [[X.FERTILIZER_PRICE]] * 2
    both = table(rows, rules=rules, price_step=X.FittedPrices([fit], COUNTRY), size_step=X.FittedSizes([fit], COUNTRY))
    assert of(both, 's').Price == 300                                    # the price of a Tas, not of kilograms


def test_an_entry_with_a_unit_speaks_of_that_unit_only():
    good = dict(input='Compost')
    fit = Fit('country', [dict(good='Compost', u='Sac', market=COUNTRY, native_price=9000., native_n=9)])
    rows = [line('h', 5, **good), line('s', 2, u='Sac', **good), line('own', 2, 9000, 1, u='Sac', **good),
            line('t', 2, u='Tas', **good), *buyers(3, 220, **good), *buyers(4, 11000, u='Sac', prefix='s', **good),
            *buyers(3, 70, u='Tas', prefix='t', **good)]
    rules = X.Rules(priced_as_fertilizer=({**COMPOST, 'u': 'Sac'},))
    for kw in ({}, {'price_step': X.FittedPrices([fit], COUNTRY)}):
        out = table(rows, rules=rules, **kw)
        assert notes(of(out, 's')) == [X.FERTILIZER_PRICE] and pd.isna(of(out, 's').Value)
        assert (of(out, 'own').Price, notes(of(out, 'own'))) == (9000, [X.UNCHECKED])
    out = table(rows, rules=rules)
    assert [of(out, i).Price for i in 'ht'] == [220, 70]


def test_the_listed_compost_entry_is_counted_under_its_key():
    t, good = '2014-15', dict(input='Compost', t='2014-15')
    rows = [line('h', 5, plot='a', **good), line('z', np.nan, 0, 10, **good), line('m', 5, plot='a', input='Urea', t=t),
            *[line(f'{g}{k}', np.nan, 2200, 10, t=t, input=g) for g in ('Compost', 'Urea') for k in range(3)]]
    out = table(rows, rules=X.rules_for('Mali'), rounds=(t,), country='Mali')
    assert notes(of(out, 'h')) == [X.FERTILIZER_PRICE] and of(out, 'm').Value == 1100
    assert X.derivation_counts(out, 'Mali')['Mali::crop_expenditures::compost-priced-as-fertilizer'] == 1
    both = [{**r, 't': '2017-18'} for r in rows] + [line('s', 2, plot='a', u='Sac', input='Compost', t='2017-18'),
                                                    *buyers(3, 11000, u='Sac', input='Compost', t='2017-18', prefix='s')]
    out = table(rows + both, rules=X.rules_for('Mali'), rounds=(t, '2017-18'), country='Mali')
    # an entry per unit under one key: 1 in the first round, 2 in the second
    assert X.derivation_counts(out, 'Mali')['Mali::crop_expenditures::compost-priced-as-fertilizer'] == 3


# --- holdout, sizes, shape ---------------------------------------------------

def test_a_withheld_household_prices_nothing_and_is_still_served():
    rows = [line('h', 5, 600, 5), *buyers(3, 100), line('w', 5)]
    out = table(rows, held_out={'h'})
    row = of(out, 'h')
    assert (row.Expenditure, row.Price, row.Price_source) == (600, 100, X.LOCAL)
    assert pd.isna(of(table(rows, held_out={'h', 'b0'}), 'w').Price)
    sold = [sale(f's{k}', 'Mil', 10, 2000) for k in range(3)]
    assert pd.isna(of(table([seeds('Mil')], sold, held_out={'s0'}), 'h').Price)


def test_a_withheld_household_judges_no_other_purchase_or_sale():
    """With its lines a price is far off, or a quantity beyond what others buy; without them nothing says so."""
    sold = [sale('w', 'Mil', 10, 2000), sale('x', 'Mil', 10, 50000), *[sale(f's{k}', 'Mil', 10, 2000) for k in range(3)]]
    paid = [line('w', 10, 1000, 10), line('x', np.nan, 10 ** 6, 10 ** 4), *buyers(28, 100)]
    rows = [seeds('Mil'), line('r', 5), *paid]
    whole, out = table(rows, sold), table(rows, sold, held_out={'w'})
    assert [of(whole, i).Price_households for i in 'hr'] == [4, 29]      # x is left out
    assert [of(out, i).Price_households for i in 'hr'] == [4, 29]        # w is left out, and x is back
    gone = table([rows[0], rows[1], line('w', 10), *paid[1:]], sold[1:])
    for i in ('h', 'r', 'x', 'w', 'b0'):
        pd.testing.assert_series_equal(of(out, i).drop(['Expenditure', 'Quantity_purchased']),
                                       of(gone, i).drop(['Expenditure', 'Quantity_purchased']))


def test_a_withheld_seed_use_is_not_priced_at_its_own_payment():
    rules = X.Rules(use_from_plots=(W,), payment_for_use=({'t': W, 'input': 'Seed', 'derivation': 'k'},))
    rows = [line(i, 10, 3000, input='Seed', crop='Mil', plot='p') for i in ('w', 'k')]
    sold = [sale(f's{k}', 'Mil', 10, 2000) for k in range(3)]
    assert of(table(rows, sold, rules=rules), 'w').Price_source == X.FOR_USE
    out = table(rows, sold, rules=rules, held_out={'w'})
    assert (of(out, 'w').Price, of(out, 'w').Price_source, of(out, 'w').Expenditure) == (200, X.SALES, 3000)
    assert (of(out, 'k').Price, of(out, 'k').Price_source) == (300, X.FOR_USE)


def test_units_iu_adds_kilograms_where_the_label_states_them():
    out = table([line('h', 2, u='Sac (50 kg)'), line('k', 2, u='Tas'), line('p', 3, u='Litre')], units='iu')
    got = out[['Quantity_iu', 'iu', 'iu_source']].astype(object).where(out[['Quantity_iu', 'iu', 'iu_source']].notna(), None)
    got = {i: tuple(r) for i, r in zip(out.index.get_level_values('i'), got.to_numpy())}
    assert got == {'h': (100, 'kg', 'exact'), 'k': (None, None, 'unsupported'), 'p': (3, 'L', 'exact')}


def test_every_note_is_counted_and_attrs_can_be_written_to_a_parquet(tmp_path):
    rows = [line('h', 1001, 9900, 99), line('z', 5, u='Unknown'), line('m', 1, input='Other organic'),
            line('q', np.nan, 50, 1, input='Urea', u='Tas'), *[line(f'b{k}', 10, 1000, 10) for k in range(30)]]
    out = table(rows)
    counted = {n: c['rows'] for n, c in out.attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]['notes'].items()}
    seen = out.Price_note.dropna().str.split(X.NOTE_SEP).explode().value_counts().to_dict()
    assert counted == seen and set(seen) == {X.QUANTITY, X.HUNDRED, X.NO_UNIT, X.MIXED, X.NOT_USED, X.UNCHECKED} <= set(X.NOTES)
    assert len(set(X.NOTES)) == len(X.NOTES) and not any(X.NOTE_SEP in n for n in X.NOTES)
    json.dumps(out.attrs)
    out.to_parquet(tmp_path / 'x.parquet')


def test_empty_tables_are_served_empty_with_their_levels():
    empty = frame([line('h', 1)]).iloc[:0]
    for view, levels in (('households', X.HOUSEHOLD_LEVELS), ('purchases', X.PURCHASE_LEVELS)):
        out = X.build(empty, None, None, COUNTRY, rules=PLAIN, view=view)
        assert len(out) == 0 and list(out.index.names) == levels


# --- a fit in the place of a step -------------------------------------------

class Fit:
    """What a Metrology fit answers, from a list of ``{good, u, market, **answer}``."""

    def __init__(self, level, answers, reports=(), fit_id='f' * 64):
        self.manifest = {'domain': {'market': level}, 'reports': [{'table': 'x', 'role': 'y'}] if len(reports) else []}
        self.answers, self.reports, self.fit_id = answers, reports, fit_id

    def conversions(self, rows=None, *, countries=None, waves=None):
        if rows is None:
            # This stub answers lookups only. Real fits with catalogues are exercised above.
            return pd.DataFrame(columns=['period', 'stage', 'good', 'form', 'u', 'native_n'])
        out = rows.copy()
        for c in ('native_price', 'native_n', 'price_equivalent', 'factor_n', 'factor_anchor_n'):
            out[c] = np.nan
        for a in self.answers:
            hit = np.logical_and.reduce([out[k] == a[k] for k in ('good', 'u', 'market')])
            out.loc[hit, list(a)] = list(a.values())
        return out

    def measurements(self, table, role):
        return pd.DataFrame(self.reports, columns=['country', 'i', 'evaluation']).set_index(['country', 'i'])


@pytest.mark.parametrize('state, count, refused', [
    ('in_fit', 0, True), ('unknown', 0, True), ('external', 0, False), ('held_out', 0, False),
    ('held_out', 3, True),  # the reports account for only part of the evidence
])
def test_niger_checks_both_fit_reports_and_catalogue(state, count, refused):
    keys = dict(period='2014-15', stage=X.STAGE, good='Seed: Oignon frais', form=X.AS_REPORTED)

    class Partial(Fit):
        def conversions(self, **filters):
            return pd.DataFrame([dict(**keys, u='Gramme', native_n=count)])

        def measurements(self, table, role, **filters):
            return pd.DataFrame([dict(**keys, native_unit='Gramme', evaluation=state)])

    fit = Partial('country', [], reports=[1])
    step = X.FittedPrices([fit], COUNTRY)
    if refused:
        with pytest.raises(X.CropExpendituresError, match='Refit without the own_only purchases'):
            X._check_fit_purchases(COUNTRY, X.rules_for(COUNTRY), step)
    else:
        X._check_fit_purchases(COUNTRY, X.rules_for(COUNTRY), step)


def test_a_fit_takes_the_place_of_the_local_median_and_of_nothing_else():
    rows = [line('h', 5), line('o', 5, 600, 5), line('u', 2, u='Unknown'), line('n', 1, input='Urea'), *buyers(3, 100),
            line('m', 1, input='Other organic'), line('t', 1, u='Tonne')]
    more = [dict(good=g, u=u, market='R1', native_price=9., native_n=9)
            for g, u in (('Other organic', 'Kg'), ('NPK', 'Tonne'), ('NPK', 'Unknown'))]
    fits = [Fit('v', [dict(good='NPK', u='Kg', market='v1', native_price=70., native_n=2)]),
            Fit('Region', [dict(good='NPK', u='Kg', market='R1', native_price=80., native_n=3), *more])]
    out = table(rows, price_step=X.FittedPrices(fits, COUNTRY))
    row = of(out, 'h')                                                    # the cluster fit has two reports
    assert (row.Price, row.Price_source, row.Price_level) == (80, X.FITTED, 'Region') and pd.isna(row.Price_households)
    assert of(out, 'o').Price_source == X.OWN and notes(of(out, 'u')) == [X.NO_UNIT]
    assert notes(of(out, 'n')) == [X.NO_FIT]
    assert notes(of(out, 'm')) == [X.MIXED] and pd.isna(of(out, 'm').Price)
    assert notes(of(out, 't')) == [X.SMALLER] and pd.isna(of(out, 't').Price)


def test_the_keys_of_the_use_and_of_the_purchase_both_arrive():
    use, buy = 'Mali::plot_inputs::a-use', 'Mali::plot_inputs::a-purchase'
    rows = [line('h', 4, plot='a', Derivation=use), line('h', 6, plot='b'), line('h', np.nan, 1000, 10, Derivation=buy),
            line('n', 4, plot='a'), line('n', np.nan, 1000, 10, Derivation=buy), line('m', 4, plot='a', Derivation=use)]
    out = table(rows, rules=X.Rules(use_from_plots=(W,)))
    assert of(out, 'h').Derivation == union_keys([use, buy]) and of(out, 'h').Quantity == 10
    assert of(out, 'n').Derivation == buy and of(out, 'm').Derivation == use


def test_a_fit_is_asked_for_the_label_purchases_carry():
    twin = {'t': W, 'input': 'Manure', 'used': 'Charrettée', 'bought': 'Charrette', 'derivation': 'k'}
    rows = [line('h', 2, input='Manure', u='Charrettée'), line('n', 2, input='Compost', u='Charrettée')]
    fit = Fit('country', [dict(good=g, u='Charrette', market=COUNTRY, native_price=700., native_n=9, price_equivalent=30.,
                               factor_n=99, factor_anchor_n=99) for g in ('Manure', 'Compost')])
    out = table(rows, rules=X.Rules(units_alike=(twin,)), price_step=X.FittedPrices([fit], COUNTRY),
                size_step=X.FittedSizes([fit], COUNTRY), units='iu')
    assert (of(out, 'h').Price, of(out, 'h').Quantity_iu) == (700, 60) and pd.isna(of(out, 'n').Price)


def test_a_fitted_size_needs_ten_purchases_on_each_side():
    rows = [line('h', 100), *buyers(3, 1000, u='Tas')]
    def price(n, anchor):
        fit = Fit('country', [dict(good='NPK', u='Tas', market=COUNTRY, price_equivalent=20., factor_n=n, factor_anchor_n=anchor)])
        return of(table(rows, size_step=X.FittedSizes([fit], COUNTRY)), 'h')
    ok = price(10, 10)
    assert (ok.Price, ok.Price_source) == (50, 'local_median_fitted_size')
    assert pd.isna(price(9, 10).Price) and pd.isna(price(10, 9).Price) and pd.isna(price(10, np.nan).Price)


def test_the_labels_a_fit_must_use():
    rows = pd.DataFrame({'t': W, 'v': 'v1', 'Region': 'R1', 'District': 'D1', 'input': ['Seed', 'NPK'], 'j': ['Mil', X.ANY_CROP],
                         'grade': X.AS_REPORTED, 'u': ['Tas', 'Litre']})
    got = X.fit_targets(rows, COUNTRY, 'District')
    assert got.good.tolist() == ['Seed: Mil', 'NPK'] and got.unit.tolist() == ['kg', 'L']
    assert set(got.market) == {'R1|D1'} and set(got.stage) == {'farm_input'} and set(got.currency) == {'XOF'}
    assert set(X.fit_targets(rows, COUNTRY, 'country').market) == {COUNTRY}
    with pytest.raises(X.CropExpendituresError, match='market='):
        X.fit_targets(rows, COUNTRY, 'strata')


def test_holdout_refuses_a_fit_that_used_the_household():
    def check(evaluation, reports=True):
        fit = Fit('v', [], [(COUNTRY, 'h', evaluation), (COUNTRY, 'k', 'in_fit'), ('Mali', 'h', 'in_fit')] if reports else [])
        X._refuse_trained({'prices': [fit]}, COUNTRY, frozenset({'h'}))
    check('held_out')
    for bad in ('in_fit', 'unknown'):
        with pytest.raises(X.CropExpendituresError, match='fit it again without them'):
            check(bad)
    with pytest.raises(X.CropExpendituresError, match='carries no reports'):
        check('held_out', reports=False)


class Served:
    """A country whose tables are these made-up ones; with none, reading them is an error."""

    name, data_scheme = COUNTRY, ['crop_production']

    def __init__(self, rows=None):
        self.rows = rows

    def plot_inputs(self, waves=None):
        assert self.rows is not None, 'read before the arguments were checked'
        return frame(self.rows)

    def cluster_features(self, waves=None):
        return geography(('2021-22', W))

    def crop_production(self, waves=None):
        return None

    def _materialization_entry(self, name):
        return None

    def _finalize_result(self, df, *args, **kw):
        return df


@pytest.fixture
def stubs(monkeypatch):
    """``serve`` takes the stub fits above as fits."""
    monkeypatch.setattr(X, 'read_metrology', lambda m: m or {})
    monkeypatch.setattr(X, '_state_derivations', lambda *a: None)


def test_the_call_refuses_a_fit_that_used_a_withheld_household(stubs):
    holdout = _check_table_kwargs(X.TABLE, holdout=['h'])['holdout']
    fit = Fit('v', [], [(COUNTRY, 'h', 'in_fit')])
    for kind in X.KINDS:
        with pytest.raises(X.CropExpendituresError, match='fit it again without them'):
            X.serve(Served(), holdout=holdout, metrology={kind: [fit]})


def test_a_fit_that_prices_nothing_in_a_round_says_so(stubs):
    good = dict(t='2021-22', input='Urea')
    rows = [line('h', 5), *buyers(3, 100), line('m', 5, **good), *buyers(3, 100, prefix='u', **good),
            line('n', 5, input='DAP'), line('o', 5, t='2014-15')]        # nobody bought anything in 2014-15
    def said(country, waves=(W, '2021-22', '2014-15')):
        fit = Fit('country', [dict(good='NPK', u='Kg', market=country, native_price=80., native_n=9)])
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter('always')
            out = X.serve(Served([r for r in rows if r['t'] in waves]), metrology={'prices': [fit]})
        return out, [str(w.message) for w in caught if w.category is X.FitPricesNothingWarning]
    out, one = said(COUNTRY)
    assert of(out, 'h').Price == 80 and notes(of(out, 'n')) == notes(of(out, 'm')) == [X.NO_FIT]
    assert len(one) == 1 and 'prices nothing in 2021-22; uses left without a value there: 1 ' in one[0]
    assert 'prices nothing in 2018-19, 2021-22; uses left without a value there: 3 ' in said('Mali')[1][0]
    assert said(COUNTRY, (W,))[1] == [] and said('Mali', ('2014-15',))[1] == []


@pytest.mark.parametrize('rows, priced', [
    ([line('a', 5, 500, 5), line('n', 5, input='DAP')], 1),                            # the household has its own price
    ([line('h', 50000, plot=X.FARM), *[line(f'b{k}', 5, 500, 5) for k in range(40)], line('n', 5, input='DAP')], 41),
    ([line('z', np.nan, 500, 5), line('n', 5, input='DAP')], 1)])                      # bought and not used
def test_a_fit_whose_prices_are_all_overruled_did_price_something(stubs, rows, priced):
    fit = Fit('country', [dict(good='NPK', u='Kg', market=COUNTRY, native_price=100., native_n=9)])
    with warnings.catch_warnings():
        warnings.simplefilter('error', X.FitPricesNothingWarning)
        out = X.serve(Served(rows), metrology={'prices': [fit]})
    assert not out.Price_source.eq(X.FITTED).any() and notes(of(out, 'n')) == [X.NO_FIT]
    record = out.attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]
    assert record['fit_prices'] == priced and 'fit_prices' not in table(rows).attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]


def test_fit_price_count_precedes_the_mixed_input_veto(stubs):
    rows = [line('h', 1, input='Other organic')]
    fit = Fit('country', [dict(good='Other organic', u='Kg', market=COUNTRY,
                               native_price=100., native_n=9)])
    out = X.serve(Served(rows), metrology={'prices': [fit]})
    row = of(out, 'h')
    assert pd.isna(row.Price) and X.MIXED in notes(row)
    assert out.attrs[X.ATTRS_KEY][COUNTRY]['waves'][W]['fit_prices'] == 1


# --- the call and the declarations ------------------------------------------

@pytest.mark.parametrize('kw, error', [
    (dict(labels='Aggregate'), 'labels='), (dict(units='kgs'), "'iu'"), (dict(view='lines'), 'view='),
    (dict(valuation='sale_price'), 'valuation'), (dict(metrology='fit'), 'Metrology fit'),
    (dict(metrology={'price': None}), 'Metrology fit'), (dict(view='purchases', holdout=['a']), 'household table'),
    (dict(view='purchases', units='iu'), 'household table'), (dict(allow_inferred=False), 'allow_inferred'),
    (dict(holdout='a'), 'collection'), (dict(basis='total'), 'basis')])
def test_what_the_call_refuses(kw, error):
    with pytest.raises((TypeError, ValueError), match=error):
        _check_table_kwargs(X.TABLE, **kw)


def test_view_belongs_to_this_table_only():
    with pytest.raises(TypeError, match="only 'crop_expenditures'"):
        _check_table_kwargs('plot_inputs', view='purchases')
    with pytest.raises(TypeError, match='valuation='):                   # crop_disposition's rule stands
        _check_table_kwargs('crop_disposition', holdout=['h1'])
    assert _check_table_kwargs(X.TABLE, holdout=['h1'])['holdout'].of('Mali') == {'h1'}


def test_only_countries_with_a_rules_file_have_the_table():
    import lsms_library as ll
    assert X.countries() == ['Burkina_Faso', 'Mali', 'Niger'] == ll.Feature(X.TABLE).countries
    uganda = ll.Country('Uganda', preload_panel_ids=False)
    assert not hasattr(uganda, X.TABLE) and X.TABLE not in dir(uganda)
    with pytest.raises(AttributeError, match='Countries that do: Burkina_Faso, Mali, Niger'):
        uganda.crop_expenditures()
    assert X.TABLE not in ll.features(country='Uganda') and X.TABLE in ll.features()
    assert X.TABLE not in uganda.features
    for name in X.countries():
        country = ll.Country(name, preload_panel_ids=False)
        for names in (dir(country), country.data_scheme, country.features, ll.features(name)):
            assert names.count(X.TABLE) == 1
        # A discoverable calculation still has no stored table of its own.
        assert X.TABLE not in country.resources['Data Scheme']


def test_diagnostic_uses_the_public_crop_calculation(monkeypatch):
    from lsms_library import Country

    country = Country("Mali", preload_panel_ids=False)
    calls = []

    def costs(*, waves):
        calls.append(waves)
        return pd.DataFrame()

    monkeypatch.setattr(Country, "data_scheme", property(lambda self: [X.TABLE]))
    monkeypatch.setattr(country, "crop_expenditures", costs)
    assert country.test_all_data_schemes(waves=["2014-15"]) == {}
    assert calls == [["2014-15"]]


def test_the_registry_has_every_key_the_table_names():
    for c in X.countries():
        listed, rules = records_for(c, X.TABLE), X.rules_for(c)
        named = {k for keys in X.DERIVATION_KEYS.values() for k in keys}
        named |= {r['derivation'] for r in (*rules.units_alike, *rules.payment_for_use,
                                            *rules.priced_as_fertilizer, *rules.own_only)}
        named |= {f'::{X.TABLE}::{n}' for n in ('no-value', 'plots-disagree', 'price-unlike-other-rounds')}
        assert named == set(listed)
        for key, r in listed.items():
            assert callable(resolve_callable(r.function)) and callable(resolve_callable(r.inputs)), key


def test_every_registered_correction_of_a_purchase_is_classed():
    """A key registered on plot_inputs' payments or quantities must say whether it may price others."""
    for c in X.countries():
        keys = {k for k in derivation_records(c) if k.startswith(f'{c}::plot_inputs::')}
        assert keys <= set(X.PAYMENT_CLASSES), f'{c}: class these in crop_expenditures.PAYMENT_CLASSES'
    assert set(X.PAYMENT_CLASSES.values()) <= set(X.PRICING_CLASSES) | {'estimated', 'suspect'}


def test_the_rules_files_say_what_the_rules_say():
    for c in X.countries():
        for m in X.rules_for(c).mixed:
            assert pd.Series([m['input'], m['j']]).str.contains(X.MIXED_LABEL).any()
            for t, s in m['scores'].items():
                # others may price it only on 30 or more hidden purchases, half within a factor of 1.5
                assert not s['others'] or (s['priced'] >= 30 and s['error'] <= .405), (c, m['input'], m['j'], t)


def test_an_edit_here_rebuilds_no_table():
    """The table is calculated on every call, so nothing of this module may enter a build fingerprint."""
    from lsms_library import _build_registry as R
    seen = set()
    for _, (fn, _tables) in sorted(R._BUILD_TRANSFORMS.items()):
        R._closure_parts(fn, seen)
    assert len(seen) > 20 and not [q for q in seen if 'crop_expenditures' in q]


# --- the served tables ------------------------------------------------------

#: Million CFA, rows with a use, rows with a value. See ledger 2395 §4.10 and Niger Q42.
SERVED = {
    'Burkina_Faso': {'2018-19': (509.7, 22877, 21810), '2021-22': (293.8, 12218, 11157)},
    'Mali': {'2014-15': (66.0, 9525, 5863), '2017-18': (849.5, 28970, 27423), '2018-19': (561.4, 12504, 10933),
             '2021-22': (544.0, 12401, 11211)},
    'Niger': {'2011-12': (25.7, 9149, 5563), '2014-15': (79.4, 8111, 7863), '2018-19': (110.2, 13401, 13167),
              '2021-22': (63.1, 12408, 10070)},
}


@pytest.fixture(scope='module', params=[pytest.param(c, marks=pytest.mark.requires_s3) for c in SERVED])
def served(request):
    """``(country, plot_inputs, table, purchase view)``."""
    from lsms_library import Country
    c = Country(request.param)
    with held(f'{c.name} crop_expenditures'), warnings.catch_warnings():
        warnings.simplefilter('ignore')
        return c, c.plot_inputs(), c.crop_expenditures(), c.crop_expenditures(view='purchases')


def _reported_sacks(c, plots, out):
    """Undo the three #2451 unit decisions, retaining #2286's distinct products."""
    wave = '2017-18'
    actual = out.xs(wave, level='t', drop_level=False)
    reported = plots.xs(wave, level='t', drop_level=False).copy()
    buy = reported.Derivation.eq('Mali::plot_inputs::purchase-sac-as-kilogram').fillna(False)
    use = reported.Derivation.isin(['Mali::plot_inputs::use-sac-as-kilogram',
                                    'Mali::plot_inputs::use-sac-withheld'])
    assert (buy.sum(), use.sum()) == (98, 303)
    reported.loc[buy, 'Unit_purchased'] = 'Sac'
    reported.loc[use, 'u'] = 'Sac'
    reported.loc[buy | use, 'Derivation'] = pd.NA
    original = X.build(reported, c.crop_production(waves=[wave]), c.cluster_features(waves=[wave]), c.name)
    assert original.Value.sum() == pytest.approx(849456457.51, abs=.01)
    assert actual.Value.sum() == pytest.approx(848816007.51, abs=.01)
    assert original.Expenditure.sum() == actual.Expenditure.sum() == 294277530

    def pairs(df):
        return pd.MultiIndex.from_frame(df.index.to_frame(index=False)[['i', 'input']])

    affected = pairs(reported[buy | use])
    sums = ['Quantity', 'Quantity_purchased', 'Expenditure']
    money = ['Price', 'Value']

    def compare(d):
        # Country presents i before t. The builder orders t, v, i.
        rows = d.reset_index()
        rows[X.HOUSEHOLD_LEVELS] = rows[X.HOUSEHOLD_LEVELS].astype('string')
        indexed = rows.set_index(X.HOUSEHOLD_LEVELS)[sums + money].astype(float).sort_index()
        by_item = indexed.groupby(level=X.HOUSEHOLD_LEVELS[:-1])
        totals = by_item[sums].sum(min_count=1)
        totals['payments'] = by_item.Expenditure.count()
        return indexed.loc[~pairs(indexed).isin(affected), money], totals, by_item.size()

    previous, before, n = compare(original)
    current, after, m = compare(actual)
    pd.testing.assert_frame_equal(previous, current, check_exact=True)
    pd.testing.assert_frame_equal(before, after, check_exact=True)
    # A purchase in a different unit from the use occupies its own row.
    assert (len(original), len(actual)) == (31210, 31212)
    assert ((m - n).eq(1).sum(), (m - n).eq(-1).sum()) == (7, 5)
    assert before.payments.sum() == 7384
    return original[original.Quantity.gt(0)]


def test_served_totals(served):
    c, plots, out, _ = served
    used = out[out.Quantity.gt(0)]
    got = {t: (round(float(d.Value.sum()) / 1e6, 1), len(d), int(d.Value.notna().sum())) for t, d in used.groupby('t')}
    if c.name == 'Mali':
        assert got['2017-18'] == (848.8, 28970, 27415)
        assert out.xs('2014-15', level='t').Value.sum() == pytest.approx(66037650.37, abs=.01)
        before = _reported_sacks(c, plots, out)
        got['2017-18'] = (round(float(before.Value.sum()) / 1e6, 1), len(before), int(before.Value.notna().sum()))
    assert got == SERVED[c.name]


def test_served_rows_are_one_per_key_and_lose_no_household(served):
    c, plots, out, lines = served
    assert out.index.is_unique and lines.index.is_unique
    assert set(out.index.names) == set(X.HOUSEHOLD_LEVELS) and set(lines.index.names) == set(X.PURCHASE_LEVELS)
    assert not out.index.to_frame().isna().any(axis=None)
    recorded = plots[(plots.index.get_level_values('plot_id') == X.FARM)
                     & (plots.Quantity.gt(0) | plots.Quantity_purchased.gt(0) | plots.Value_purchased.gt(0)).fillna(False)]
    ids = lambda d: set(zip(d.index.get_level_values('t'), d.index.get_level_values('i')))  # noqa: E731
    assert ids(recorded) <= ids(out) <= ids(plots)


def _check_niger_departments(c, plots, out):
    """GH #2596. Price the same uses with the former stratum grouping."""
    wave = '2011-12'
    current = out.xs(wave, level='t', drop_level=False).sort_index()
    original = c.cluster_features(waves=[wave]).copy()
    assert original.District.nunique() == 35
    strata = c.sample(waves=[wave]).reset_index().groupby(['t', 'v'], observed=True).strata
    assert strata.nunique(dropna=False).eq(1).all()
    original['District'] = strata.first().reindex(original.index)
    assert original.District.notna().all() and original.District.nunique() == 25
    former = X.build(plots.xs(wave, level='t', drop_level=False), c.crop_production(waves=[wave]),
                     original, c.name).reorder_levels(current.index.names).sort_index()
    assert former.index.is_unique and current.index.is_unique
    pd.testing.assert_index_equal(former.index, current.index, exact=False)
    # Country uses nullable floats. The builder represents the same blanks as NaN.
    for name in ['Quantity', 'Quantity_purchased', 'Expenditure', 'Price_source']:
        dtype = 'string' if name == 'Price_source' else 'Float64'
        pd.testing.assert_series_equal(former[name].isna(), current[name].isna())
        pd.testing.assert_series_equal(former[name].astype(dtype), current[name].astype(dtype),
                                       check_exact=True)
    assert former.Value.sum() == pytest.approx(25_962_303.00, abs=.01)
    assert current.Value.sum() == pytest.approx(25_661_145.75, abs=.01)
    assert former.Value.notna().equals(current.Value.notna())
    assert current.Value.count() == 5_563
    delta = current.Value - former.Value
    assert (delta.gt(0).sum(), delta.lt(0).sum()) == (451, 483)
    changed = delta.dropna().loc[lambda d: d.ne(0)]
    assert changed.index.get_level_values('i').nunique() == 711
    assert set(changed.index.get_level_values('input')) == {'Seed'}


def test_served_payments_are_the_recorded_ones(served):
    c, plots, out, lines = served
    if c.name == 'Mali':
        # 1E.06 gives only the payment. 1E.05a is what was used.
        seed = lines.xs(('2014-15', 'Seed'), level=['t', 'input'])
        assert len(seed) == 3373 and seed.Expenditure.sum() == 17345167
        assert seed.pair.eq('no_quantity').all()
        assert seed.Quantity_purchased.isna().all()
        assert out.xs('2014-15', level='t').Expenditure.sum() == 89915380
    if c.name == 'Niger':
        for wave, paid, total, complete in [('2011-12', 36071855, 3370, 0),
                                            ('2014-15', 28706000, 2872, 2854)]:
            purchases = lines.xs(wave, level='t')
            assert len(purchases) == total and purchases.pair.eq('complete').sum() == complete
            assert purchases.Expenditure.sum() == paid
        early = out.xs('2011-12', level='t')
        _check_niger_departments(c, plots, out)
        assert set(early.Price_source.dropna()) == {X.SALES, X.SALES_SIZE}
        _check_niger_seed_prices(out, lines)
    recorded = plots.Value_purchased.astype(float).where(lambda x: x.gt(0)).groupby('t').sum()
    for frame_ in (out, lines):
        np.testing.assert_allclose(frame_.Expenditure.astype(float).groupby('t').sum(), recorded)


def _check_niger_seed_prices(out, lines):
    """Check the evidence behind both exclusions and the surviving sources of value."""
    later = out.xs('2014-15', level='t')
    assert round(later.Value.sum()) == 79405040
    purchases = lines.xs(('2014-15', 'Seed'), level=('t', 'input'))
    for crop, unit, n, median in [('Oignon frais', 'Gramme', 5, 15000),
                                  ('Niébé/Haricots secs', 'Gramme', 35, 1000),
                                  ('Niébé/Haricots secs', 'Kg', 36, 500)]:
        p = purchases.xs((crop, unit), level=('j', 'u'))
        assert len(p) == n and p.pair.eq('complete').all()
        assert (p.Expenditure / p.Quantity_purchased).median() == median
    grams = later.xs(('Seed', 'Gramme'), level=('input', 'u'))
    onion = grams.xs('Oignon frais', level='j')
    own = onion[onion.Expenditure.notna()]
    assert len(own) == 5 and own.Price_source.eq(X.OWN).all()
    np.testing.assert_allclose(own.Value, own.Expenditure)
    assert own.loc[own.Quantity.eq(500), 'Value'].tolist() == [700]
    blank = onion[onion.Expenditure.isna()]
    assert sorted(blank.Quantity) == [1, 500] and blank.Value.isna().all()
    assert blank.Price_note.eq(X.PURCHASE_UNIT).all()
    cowpea = grams.xs('Niébé/Haricots secs', level='j')
    used = cowpea[cowpea.Quantity.gt(0)]
    assert used.Price_source.value_counts().to_dict() == {X.LOCAL_SIZE: 41, X.OWN: 29}
    assert used.loc[used.Price_source.eq(X.LOCAL_SIZE), 'Value'].sum() == pytest.approx(372.3)
    assert X.derivation_counts(out, 'Niger')['Niger::crop_expenditures::seed-in-grams'] == 77


def test_served_value_is_quantity_times_price_or_blank_with_a_reason(served):
    _, _, out, _ = served
    used = out[out.Quantity.gt(0)]
    ok = used.Value.notna()
    np.testing.assert_allclose(used.Value[ok].astype(float), (used.Quantity * used.Price)[ok].astype(float))
    assert used.Price_source.notna().equals(ok) and used.Price_note[~ok].notna().all()
    assert used.Price_households[used.Price_source.str.startswith(('local', 'crop')).fillna(False)].ge(3).all()
    seen = set(out.Price_note.dropna().str.split(X.NOTE_SEP).explode())
    assert seen <= set(X.NOTES)
    blank = out.Price_note.str.contains('|'.join((X.DOUBTFUL, X.PLOTS_HIGH, X.HUNDRED, X.QUANTITY))).fillna(False)
    assert out.Value[blank].isna().all() and out.Price[blank].isna().all()
    paid = out[out.Price_note.str.contains(X.PLOTS_PAID).fillna(False)]
    assert paid.Value.notna().all() and paid.Price_source.eq(X.OWN).all()


def test_served_counts_are_in_attrs(served):
    c, _, out, lines = served
    waves = out.attrs[X.ATTRS_KEY][c.name]['waves']
    for t, d in out.groupby('t'):
        seen = d.Price_note.dropna().str.split(X.NOTE_SEP).explode().value_counts().to_dict()
        assert {n: k['rows'] for n, k in waves[t]['notes'].items()} == seen
    assert sum(sum(w.values()) for w in lines.attrs[X.ATTRS_KEY][c.name]['waves'].values()) == len(lines)
    stated = {k: v['rows'] for k, v in out.attrs['derivations'][c.name].items() if f'::{X.TABLE}::' in k}
    assert stated == X.derivation_counts(out, c.name) and set(stated) <= set(records_for(c.name, X.TABLE))
    json.dumps(out.attrs)


def test_a_request_for_one_round_is_a_slice_of_the_whole(served):
    c, _, out, _ = served
    for t in list(SERVED[c.name])[-1:]:
        one = c.crop_expenditures(waves=[t])
        pd.testing.assert_frame_equal(one, out[out.index.get_level_values('t') == t])


def test_the_listed_unlike_rounds_are_what_the_purchases_show(served):
    """``unlike_rounds:`` in the country's file, recalculated: cells, figures and which are blank."""
    c, plots, _, _ = served
    flat = X._flat(plots, c.cluster_features(), c.name)
    found = X.compare_rounds(X._evidence(X._purchase_lines(flat, c.name), X.rules_for(c.name), X.stated_sizes))
    key = lambda d: (d['t'], d['input'], d['j'], d['grade'], d.get('u') or '', d.get('per') or '')  # noqa: E731
    got = {key(r): r for r in found.to_dict('records')}
    listed = {key(r): r for r in X.rules_for(c.name).unlike_rounds}
    assert set(got) == set(listed)
    for k, r in listed.items():
        assert got[k]['purchases'] == r['purchases'] and bool(got[k]['blank']) == bool(r.get('blank'))
        assert (r['median'], r['others']) == pytest.approx((got[k]['median'], got[k]['others']), rel=.05)
    assert {k[1] for k, r in listed.items() if r.get('blank')} <= {'Manure'}


def _remaining_mali_inorganic_prices(c, plots):
    """After #2286, check the mixed-category rule on the remaining buyers."""
    rules = X.rules_for(c.name)
    scores = next(r['scores'] for r in rules.mixed if r['input'] == 'Other inorganic')
    flat = X._flat(plots, c.cluster_features(), c.name)
    purchases = X._purchase_lines(flat, c.name)
    evidence = X._evidence(purchases, rules, X.stated_sizes)
    for wave, n, close in [('2014-15', 41, 32), ('2017-18', 62, 52)]:
        rows = evidence[evidence.t.eq(wave) & evidence.input.eq('Other inorganic')].reset_index(drop=True)
        assert len(rows) == n
        estimate = X._ladder(rows, rows[~rows.own_only]).Price
        error = np.log(estimate / (rows.paid / rows.q)).abs()
        assert error.le(np.log(1.5)).sum() == close
        assert scores[wave] == {'priced': error.count(), 'error': round(error.median(), 3), 'others': True}


def test_the_listed_fertilizer_prices_are_what_the_purchases_show(served):
    """``priced_as_fertilizer:`` in the country's file and its registry entry, recalculated."""
    c, plots, out, lines = served
    lines = lines[lines.pair.eq('complete')].reset_index()
    lines['price'] = (lines.Expenditure / lines.Quantity_purchased).astype(float)
    if c.name == 'Mali':
        _remaining_mali_inorganic_prices(c, plots)

        def counts_and_medians():
            products = ['Urea', 'DAP', 'NPK', 'Complexe coton', 'Complexe céréale', 'Other inorganic']
            p = lines[lines.t.eq('2017-18') & lines.input.isin(products)
                      & lines.u.isin(['Sac', 'Kg'])]
            return {(i, u): (len(g), g.price.median()) for (i, u), g in p.groupby(['input', 'u'], observed=True)}
        assert counts_and_medians() == {
            ('Urea', 'Kg'): (196, 240), ('DAP', 'Kg'): (112, 240), ('NPK', 'Kg'): (27, 240),
            ('Complexe coton', 'Kg'): (10, 220), ('Complexe céréale', 'Kg'): (73, 240),
            ('Other inorganic', 'Kg'): (28, 240), ('Urea', 'Sac'): (1321, 11500),
            ('DAP', 'Sac'): (602, 11500), ('NPK', 'Sac'): (276, 11575),
            ('Complexe coton', 'Sac'): (255, 11500), ('Complexe céréale', 'Sac'): (498, 11500),
            ('Other inorganic', 'Sac'): (32, pytest.approx(11480.76923, abs=.00001))}
        inferred = lines.Derivation.eq('Mali::plot_inputs::purchase-sac-as-kilogram').fillna(False)
        assert inferred.sum() == 98 and lines.loc[inferred, 'u'].eq('Kg').all()
        lines.loc[inferred, 'u'] = 'Sac'
        assert counts_and_medians() == {
            ('Urea', 'Kg'): (163, 240), ('DAP', 'Kg'): (92, 240), ('NPK', 'Kg'): (25, 240),
            ('Complexe coton', 'Kg'): (4, 225), ('Complexe céréale', 'Kg'): (52, 250),
            ('Other inorganic', 'Kg'): (12, 240), ('Urea', 'Sac'): (1354, 11500),
            ('DAP', 'Sac'): (622, 11500), ('NPK', 'Sac'): (278, 11500),
            ('Complexe coton', 'Sac'): (261, 11500), ('Complexe céréale', 'Sac'): (519, 11500),
            ('Other inorganic', 'Sac'): (48, 11000)}
    out = out[out.Quantity.gt(0)].reset_index()
    #: (round, unit) -> purchases of a cart, uses at their own price, uses without a value
    uses = {('2014-15', 'Kg'): (16, 10, 21), ('2017-18', 'Kg'): (7, 2, 69), ('2017-18', 'Sac'): (7, 24, 51)}
    for r in X.rules_for(c.name).priced_as_fertilizer:
        def bought(input, u=r.get('u', 'Kg'), r=r):
            return lines[lines.t.eq(r['t']) & lines.input.eq(input) & lines.u.eq(u)]
        mine, urea = bought(r['input']), bought('Urea').price
        assert (len(mine), mine.price.median()) == (r['purchases'], pytest.approx(r['median'], abs=.5))
        assert {i: pytest.approx(bought(i).price.median(), abs=.5) for i in r['fertilizer']} == r['fertilizer']
        carts, own, none = uses.pop((r['t'], r.get('u', 'Kg')))
        cart = bought(r['input'], 'Charretée' if r['t'] == '2014-15' else 'Cart (donkey)').price
        assert (len(cart), cart.median()) == (carts, 500)
        if r['t'] == '2014-15':
            alike = mine[mine.price.between(urea.quantile(.1), urea.quantile(.9))]
            assert len(alike) == 7 and alike.Quantity_purchased.mod(50).eq(0).all() and mine.price.eq(12500).sum() == 2
        used = out[out.t.eq(r['t']) & out.input.eq(r['input']) & out.u.eq(r.get('u', 'Kg'))]
        assert used.Price_source.value_counts().to_dict() == {X.OWN: own}
        assert used.Price_note.value_counts().to_dict() == {X.FERTILIZER_PRICE: none, X.UNCHECKED: own}
    assert not uses or c.name != 'Mali'
    if c.name == 'Mali':                                                 # the industrial product keeps its value
        sold = out[out.t.eq('2017-18') & out.input.eq('Other organic') & out.u.eq('Sac')]
        assert sold.Price_source.eq(X.LOCAL).sum() == 164 and len(lines[lines.t.eq('2017-18') & lines.input.eq('Other organic') & lines.u.eq('Sac')]) == 34


def test_a_withheld_household_is_valued_from_the_others(served):
    c, _, out, _ = served
    t = list(SERVED[c.name])[-1]
    whole = out[out.index.get_level_values('t') == t]
    own = whole[whole.Price_source.eq(X.OWN).fillna(False)]
    ids = sorted(own.index.unique('i'))[::20]
    got = c.crop_expenditures(waves=[t], holdout=ids)
    mine = got[got.index.get_level_values('i').isin(ids)]
    assert not mine.Price_source.fillna('').str.startswith(X.OWN).any() and mine.Value.notna().sum() > 10
    assert len(got) == len(whole) and got.attrs[X.ATTRS_KEY][c.name]['holdout'] == {'households': len(ids), 'found': len(ids)}
    # the hidden prices are predicted: half within a factor of 1.5
    off = np.log((mine.Price.astype(float) / own.Price.astype(float).reindex(mine.index)).dropna())
    assert len(off) > 10 and off.abs().median() < .405


@pytest.mark.requires_s3
def test_feature_serves_both_views_of_every_country():
    import lsms_library as ll
    f = ll.Feature(X.TABLE)
    with held('crop_expenditures'), warnings.catch_warnings():
        warnings.simplefilter('ignore')
        out, lines = f(['Mali', 'Niger'], waves=['2018-19']), f(['Niger'], waves=['2011-12', '2018-19'], view='purchases')
        niger = ll.Country('Niger').crop_expenditures(waves=['2011-12', '2018-19'], view='purchases')
    assert 'purchase_obs' in lines.index.names and lines.index.is_unique and len(lines) == len(niger)
    assert set(out.attrs[X.ATTRS_KEY]) == {'Mali', 'Niger'} and out.index.is_unique
