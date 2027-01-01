"""GH #2847, second rulings of 2026-12-31: ``gross_crop_revenue`` on the served frames.

1. A positive sum of known receipts beside a sale of unknown size stays served, as a
   lower bound, and the household's row carries a registered ``Derivation`` key.
2. A coded amount, a sold quantity with a blank receipt and a harvested crop with no
   sale record are sales of unknown size: a household at 0 beside one is missing.
3. A "No" on an unfinished harvest stays 0; an unanswered gate counts only beside a
   harvest.

Rulings of 2027-01-01 (review G2): a harvested crop with no sale record never makes
a lower bound (it only keeps a zero from being listed), and in Malawi a "No" recorded
under a sibling code of the crop answers it (``test_gh2847_malawi_sibling_code_no.py``),
so fewer households hold such a crop.

Every household is counted once, under the rules its rows take (joined by ``+``).
"""
import warnings

import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import crop_sale_response as R
from lsms_library.transformations import gross_crop_revenue

pytestmark = pytest.mark.requires_s3

YES, BLANK, CODED, QTY, NONE = R.UNKNOWN_RULES[:5]

#: wave: (households listed, of which at 0, lower bounds, sum of the lower bounds)
LISTED = {
    'Mali': {'2014-15': (2284, 1886, 1, 465000), '2017-18': (4937, 4382, 5, 2110000),
             '2018-19': (3101, 1869, 1, 6477000), '2021-22': (2400, 1580, 0, 0)},
    'Malawi': {'2010-11': (10192, 5235, 2, 12640), '2013-14': (3090, 1448, 0, 0),
               '2016-17': (11628, 6352, 0, 0), '2019-20': (11405, 4816, 15, 287700),
               '2024-25': (11628, 5201, 4, 543000)},
}
#: Households at 0 that are now missing, by the rules that hit them.
OMITTED = {
    'Mali': {'2014-15': {QTY: 3, CODED: 2},
             '2017-18': {YES: 784, BLANK: 38, f'{YES}+{BLANK}': 8, QTY: 10},
             '2021-22': {QTY: 1}},
    'Malawi': {'2010-11': {NONE: 62},
               '2013-14': {NONE: 20, QTY: 1, f'{QTY}+{NONE}': 1, YES: 1},
               '2016-17': {NONE: 110, YES: 2},
               '2019-20': {NONE: 89, BLANK: 8, f'{BLANK}+{NONE}': 1},
               '2024-25': {NONE: 39, BLANK: 1}},
}
#: Households with a positive sum beside a sale of unknown size: kept, marked.  A
#: harvest with no sale record marks none (ruling of 2027-01-01).
LOWER = {
    'Mali': {'2014-15': {CODED: 1}, '2017-18': {QTY: 4, BLANK: 1}, '2018-19': {QTY: 1}},
    'Malawi': {'2010-11': {YES: 1, BLANK: 1}, '2019-20': {BLANK: 13, YES: 2},
               '2024-25': {QTY: 1, BLANK: 2, YES: 1}},
}
#: Households listed by the plain sum (no marker read): nothing but zeros leaves it.
PLAIN = {'Mali': {'2014-15': 2289, '2017-18': 5777, '2018-19': 3101, '2021-22': 2401},
         'Malawi': {'2010-11': 10254, '2013-14': 3113, '2016-17': 11740, '2019-20': 11503,
                    '2024-25': 11668}}


@pytest.fixture(scope='module', params=['Mali', 'Malawi'])
def case(request):
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        rows = ll.Country(request.param).crop_production()
        return request.param, rows, gross_crop_revenue(rows)


def test_households_listed_zero_and_lower_bound(case):
    country, _, revenue = case
    value = revenue['Gross_crop_revenue']
    got = {t: (len(w), int(w['Gross_crop_revenue'].eq(0).sum()), int(w['Derivation'].notna().sum()),
               round(float(w.loc[w['Derivation'].notna(), 'Gross_crop_revenue'].sum())))
           for t, w in revenue.groupby(level='t')}
    assert got == LISTED[country]
    assert revenue['Derivation'].dropna().eq(R.LOWER_BOUND_KEY).all()
    assert value[revenue['Derivation'].notna()].gt(0).all()


def test_each_household_is_counted_once_under_its_rules(case):
    country, _, revenue = case
    unknown = revenue.attrs['gross_crop_revenue_unknown']
    assert unknown['rules'] == {'zero_omitted': OMITTED[country], 'positive_lower_bound': LOWER[country]}
    assert unknown['zero_omitted'] == {t: sum(r.values()) for t, r in OMITTED[country].items()}
    assert unknown['positive_lower_bound'] == {t: sum(r.values()) for t, r in LOWER[country].items()}


def test_only_zeros_leave_and_no_sum_moves(case):
    country, rows, revenue = case
    plain = gross_crop_revenue(rows.drop(columns='Sale_response'))['Gross_crop_revenue']
    assert plain.groupby(level='t').size().to_dict() == PLAIN[country]
    gone = plain.index.difference(revenue.index)
    assert plain.loc[gone].eq(0).all()
    assert gone.get_level_values('t').value_counts().to_dict() == {
        t: sum(r.values()) for t, r in OMITTED[country].items()}
    kept = revenue['Gross_crop_revenue']
    pd.testing.assert_series_equal(kept.groupby(level='t').sum(), plain.groupby(level='t').sum())
    assert int(kept.gt(0).sum()) == int(plain.gt(0).sum())


def test_an_unfinished_harvest_no_and_a_blank_without_a_harvest_are_not_unknown(case):
    """Ruling 3: unchanged."""
    _, rows, _ = case
    rule = pd.Series(R.unknown_sale_rules(rows), index=rows.index, dtype=object)
    assert rule[rows['Sale_response'].eq(R.GATE_NO_UNFINISHED).fillna(False)].isna().all()
    blank = rows['Sale_response'].eq(R.BLANK).fillna(False)
    harvested = pd.to_numeric(rows['Quantity'], errors='coerce').fillna(0).gt(0)
    assert rule[blank & ~harvested].isna().all()
    assert rule[blank & harvested & rows['Value_sold'].isna()].eq(BLANK).all()


def test_the_inputs_are_the_sale_rows_behind_each_lower_bound(case):
    country, _, revenue = case
    inputs = ll.Country(country).derivation_inputs(R.LOWER_BOUND_KEY)
    marked = revenue[revenue['Derivation'].notna()]
    households = inputs.reset_index()[['t', 'i']].drop_duplicates()
    assert set(map(tuple, households.to_numpy())) == set(marked.index)
    receipts = pd.to_numeric(inputs['Value_sold'], errors='coerce')
    pd.testing.assert_series_equal(
        receipts.groupby(level=['t', 'i']).sum().sort_index(),
        marked['Gross_crop_revenue'].sort_index().astype(float), check_names=False, check_dtype=False)
    assert inputs.loc[receipts.isna(), R.UNKNOWN_SALE_COLUMN].notna().all()
    assert inputs.loc[receipts.notna(), R.UNKNOWN_SALE_COLUMN].isna().all()
    assert inputs[R.UNKNOWN_SALE_COLUMN].notna().groupby(level=['t', 'i']).any().all()
    # Only a rule that makes a lower bound is named (never a harvest with no sale record).
    assert set(inputs[R.UNKNOWN_SALE_COLUMN].dropna()) <= set(R.LOWER_BOUND_RULES)


def test_mali_cotton_sold_with_no_receipt_is_counted_once():
    """The four 2017-18 households the no-sale-record count named hold a Farm-level
    cotton sale with a quantity and no receipt: they leave under that rule, once."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        rows = ll.Country('Mali').crop_production(waves=['2017-18'])
    four = ['EACI17_338009', 'EACI17_341009', 'EACI17_373003', 'EACI17_415009']
    mine = rows[rows.index.get_level_values('i').isin(four)]
    assert len(gross_crop_revenue(mine)) == 0
    rule = pd.Series(R.unknown_sale_rules(mine), index=mine.index, dtype=object).dropna()
    assert rule.eq(QTY).all() and rule.index.get_level_values('plot_id').unique().tolist() == ['Farm-level']
    assert sorted(rule.index.get_level_values('i')) == four
    plain = gross_crop_revenue(mine.drop(columns='Sale_response'))['Gross_crop_revenue']
    assert plain.tolist() == [0, 0, 0, 0]


def test_the_inputs_of_the_households_left_out(case):
    """Review G3: the deletion's inputs are the sale rows of each household left out."""
    country, rows, revenue = case
    inputs = ll.Country(country).derivation_inputs(R.OMITTED_KEY)
    plain = gross_crop_revenue(rows.drop(columns='Sale_response'))['Gross_crop_revenue']
    gone = plain.index.difference(revenue.index)
    households = inputs.reset_index()[['t', 'i']].drop_duplicates()
    assert set(map(tuple, households.to_numpy())) == set(gone)
    receipts = pd.to_numeric(inputs['Value_sold'], errors='coerce')
    assert receipts.fillna(0).eq(0).all()
    assert inputs.loc[receipts.isna(), R.UNKNOWN_SALE_COLUMN].notna().all()
    assert inputs[R.UNKNOWN_SALE_COLUMN].notna().groupby(level=['t', 'i']).any().all()


#: Review G1: households a pooled call dropped, and gave the key, before the fix.
LEAKED = {'Ethiopia': (8, 28), 'Uganda': (0, 108), 'Nigeria': (0, 9), 'Burkina_Faso': (0, 8),
          'GhanaSPS': (0, 6)}


@pytest.mark.parametrize('other', sorted(LEAKED))
def test_a_country_without_the_marker_is_the_same_pooled_with_mali(other):
    """``Feature`` gives every country the column once one adopter is in the call.  A
    country that serves no marker must get the revenue it gets alone, and no key."""
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        alone = gross_crop_revenue(ll.Country(other).crop_production())
        pooled_rows = ll.Feature('crop_production')(['Mali', other])
        pooled = gross_crop_revenue(pooled_rows)
        mali = gross_crop_revenue(ll.Country('Mali').crop_production())
    assert list(alone.columns) == ['Gross_crop_revenue']
    assert 'Sale_response' in pooled_rows.columns
    theirs = pooled.xs(other, level='country')
    assert theirs['Derivation'].isna().all()
    pd.testing.assert_frame_equal(theirs[['Gross_crop_revenue']].sort_index(), alone.sort_index(),
                                  check_dtype=False)
    ours = pooled.xs('Mali', level='country').sort_index()
    pd.testing.assert_frame_equal(ours, mali.sort_index(), check_dtype=False)
