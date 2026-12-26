"""valuation_support separates sampling-cluster donors from current-area donors (GH #2085).

A median price matched on ``v`` comes from households sharing a sampling
cluster.  In Malawi's retained IHPS panel (2024-25) those households can now
live in other districts (``Malawi/_/CONTENTS.org``, "Sampling area and current
location").  ``current=`` is a read-only diagnostic: it never enters the
ladder, and every valuation, total and default output is unchanged.
"""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library import transformations as tr
from lsms_library.food_audit import valuation_support

NEW = ["donor_households_same_District", "donor_households_unknown_District",
       "current_District_support"]


def _food(*rows):
    return pd.DataFrame(rows, columns=[
        't', 'i', 'v', 'j', 'u', 's', 'Quantity', 'Expenditure'
    ]).set_index(['t', 'i', 'v', 'j', 'u', 's'])


def buy(hh, price, *, v='A', t='1', q=1):
    return (t, hh, v, 'rice', 'kg', 'purchased', q, price)


def own(hh, *, v='A', t='1', q=1):
    return (t, hh, v, 'rice', 'kg', 'produced', q, None)


def _current(**where):
    """{household: (Region, District)} -> a (t, i) table."""
    rows = [('1', hh, *loc) for hh, loc in where.items()]
    return pd.DataFrame(rows, columns=['t', 'i', 'Region', 'District']).set_index(['t', 'i'])


def _acquisitions():
    # Cluster A: donors a (R/X), b (R/Y), c (not located).  Cluster B: donors
    # d, e (R/Y).  Cluster C: donors f, g, h (R/Y); one of them, h, unlocated.
    return _food(buy('a', 2), buy('b', 4), buy('c', 6),
                 buy('d', 10, v='B'), buy('e', 12, v='B'), buy('d', 14, v='B'),
                 buy('f', 20, v='C'), buy('h', 22, v='C'), buy('g', 24, v='C'),
                 own('r1'), own('r2', v='B'), own('r3'), own('r4', v='C'))


LOCATIONS = dict(a=('R', 'X'), b=('R', 'Y'), d=('R', 'Y'), e=('R', 'Y'),
                 f=('R', 'Y'), g=('R', 'Y'),
                 r1=('R', 'X'), r2=('R', 'X'), r3=(None, None), r4=('R', 'X'))


def test_donor_households_are_counted_by_the_recipients_current_area():
    a = _acquisitions()
    audit = valuation_support(a, threshold=3, current=_current(**LOCATIONS))
    rows = audit.rows.loc[audit.rows.ValuationSource.eq('median_price')]
    assert rows.valuation_level.tolist() == ['v'] * 4
    assert rows.donor_households.tolist() == [3, 2, 3, 3]
    # r1: a shares X; b is elsewhere; c is not located.
    # r2: both B donors live in Y, every one located -> elsewhere.
    # r3: the recipient is not located.
    # r4: none of the located C donors is in X, but h is not located.
    assert rows.donor_households_same_District.tolist() == [1, 0, pd.NA, 0]
    assert rows.donor_households_unknown_District.tolist() == [1, 0, 1, 1]
    assert rows.current_District_support.tolist() == ['same', 'elsewhere', 'unknown', 'unknown']
    assert rows.current_Region_support.tolist() == ['same', 'same', 'unknown', 'same']
    assert rows.donor_households_same_Region.tolist() == [2, 2, pd.NA, 2]
    # Rows not valued here carry no support columns.
    other = audit.rows.loc[~audit.rows.ValuationSource.eq('median_price')]
    assert other[NEW].isna().all().all()


def test_the_default_call_and_the_valuation_are_unchanged():
    a = _acquisitions()
    before = a.copy()
    plain = valuation_support(a, threshold=3)
    located = valuation_support(a, threshold=3, current=_current(**LOCATIONS))
    pd.testing.assert_frame_equal(before, a, check_exact=True)
    assert plain.by_current_area is None
    assert not any(c.startswith(('donor_households_same', 'donor_households_unknown', 'current_'))
                   for c in plain.rows.columns)
    pd.testing.assert_frame_equal(plain.rows, located.rows[plain.rows.columns], check_exact=True)
    pd.testing.assert_frame_equal(plain.by_support, located.by_support, check_exact=True)
    pd.testing.assert_frame_equal(plain.sensitivity, located.sensitivity, check_exact=True)
    expected = tr.food_acquired_valued(a, 'median_price', threshold=3)
    pd.testing.assert_frame_equal(expected, located.rows[expected.columns], check_exact=True)


def test_by_current_area_totals_the_imputed_money():
    audit = valuation_support(_acquisitions(), threshold=3, current=_current(**LOCATIONS))
    table = audit.by_current_area
    district = table.loc[table.area.eq('District')].set_index('support')
    assert district.acquisitions.to_dict() == {'elsewhere': 1, 'same': 1, 'unknown': 2}
    assert district.households.to_dict() == {'elsewhere': 1, 'same': 1, 'unknown': 2}
    assert district.imputed.to_dict() == {'elsewhere': 12.0, 'same': 4.0, 'unknown': 26.0}
    assert set(table.valuation_level) == {'v'} and set(table.t) == {'1'}
    region = table.loc[table.area.eq('Region')].set_index('support')
    assert region.imputed.sum() == district.imputed.sum() == 42.0


def test_a_district_code_is_a_place_only_within_its_region():
    # GH #2156: a bare code repeats across Regions.  District '1' of R1 and
    # District '1' of R2 are different places.
    a = _food(buy('a', 2), buy('b', 4), own('r'))
    current = pd.DataFrame({'t': '1', 'i': ['a', 'b', 'r'],
                            'Region': ['R2', 'R2', 'R1'], 'District': ['1', '1', '1']})
    rows = valuation_support(a, threshold=2, current=current.set_index(['t', 'i'])).rows
    assert rows.current_District_support.iloc[-1] == 'elsewhere'
    assert rows.current_Region_support.iloc[-1] == 'elsewhere'
    # Without a Region column the bare code is all there is.
    bare = valuation_support(a, threshold=2, current=current.set_index(['t', 'i'])[['District']]).rows
    assert bare.current_District_support.iloc[-1] == 'same'
    # A District whose Region is missing is not located.
    current.loc[0, 'Region'] = None
    rows = valuation_support(a, threshold=2, current=current.set_index(['t', 'i'])).rows
    assert rows.donor_households_unknown_District.iloc[-1] == 1


@pytest.mark.parametrize('label', [None, '', '   ', np.nan, pd.NA])
def test_missing_and_blank_labels_are_unknown(label):
    a = _food(buy('a', 2), buy('b', 4), own('r'))
    current = pd.DataFrame({'t': '1', 'i': ['a', 'b', 'r'], 'District': ['X', 'X', label]},
                           ).set_index(['t', 'i'])
    rows = valuation_support(a, threshold=2, current=current).rows
    assert rows.current_District_support.iloc[-1] == 'unknown'
    assert pd.isna(rows.donor_households_same_District.iloc[-1])


def test_conflicting_copies_of_a_household_are_unknown():
    a = _food(buy('a', 2), buy('b', 4), own('r'))
    current = pd.DataFrame({'t': '1', 'i': ['a', 'a', 'b', 'r', 'r'],
                            'District': ['X', 'Y', 'X', 'X', 'X']}).set_index(['t', 'i'])
    rows = valuation_support(a, threshold=2, current=current).rows
    # a's copies disagree; r's agree.
    assert rows.donor_households_same_District.iloc[-1] == 1
    assert rows.donor_households_unknown_District.iloc[-1] == 1
    assert rows.current_District_support.iloc[-1] == 'same'


def test_a_household_is_located_in_each_wave_separately():
    # current= is keyed by (t, i), not by i: a panel household can report a
    # different area each wave.  Cluster A, waves 1 and 2: donor a moves from
    # X to Y, b stays in Y, recipient r stays in X.  Cluster B, wave 2 only:
    # donor c is located in wave 1 alone, d is in W, recipient s is in Z.
    rows = []
    for t in ('1', '2'):
        rows += [buy('a', 2, t=t), buy('b', 4, t=t), own('r', t=t)]
    rows += [buy('c', 10, v='B', t='2'), buy('d', 12, v='B', t='2'), own('s', v='B', t='2')]
    located = [('1', 'a', 'X'), ('1', 'b', 'Y'), ('1', 'r', 'X'), ('1', 'c', 'Z'),
               ('2', 'a', 'Y'), ('2', 'b', 'Y'), ('2', 'r', 'X'),
               ('2', 'd', 'W'), ('2', 's', 'Z')]
    current = pd.DataFrame(located, columns=['t', 'i', 'District']).set_index(['t', 'i'])
    audit = valuation_support(_food(*rows), threshold=2, current=current)
    imputed = (audit.rows.loc[audit.rows.ValuationSource.eq('median_price')]
               .reset_index().set_index(['t', 'i']).sort_index())
    assert imputed.index.tolist() == [('1', 'r'), ('2', 'r'), ('2', 's')]
    # Wave 1: a is in r's District.  Wave 2: a has moved away, and c, located
    # only in wave 1, is not located in wave 2.
    assert imputed.donor_households_same_District.tolist() == [1, 0, 0]
    assert imputed.donor_households_unknown_District.tolist() == [0, 0, 1]
    assert imputed.current_District_support.tolist() == ['same', 'elsewhere', 'unknown']


def test_identifiers_must_match_exactly():
    a = _food(buy(1, 2), buy(2, 4), own(3))
    as_text = pd.DataFrame({'t': '1', 'i': ['1', '2', '3'], 'District': 'X'}).set_index(['t', 'i'])
    with pytest.raises(ValueError, match="No acquisition's"):
        valuation_support(a, threshold=2, current=as_text)
    as_float = as_text.rename(index=float, level='i')
    with pytest.raises(ValueError, match="No acquisition's"):
        valuation_support(a, threshold=2, current=as_float)
    as_int = as_text.rename(index=int, level='i')
    rows = valuation_support(a, threshold=2, current=as_int).rows
    assert rows.current_District_support.iloc[-1] == 'same'


def test_bad_current_tables_are_refused():
    a = _food(buy('a', 2), own('r'))
    good = pd.DataFrame({'t': '1', 'i': ['a', 'r'], 'District': 'X'})
    with pytest.raises(ValueError, match=r'\(t, i\)'):
        valuation_support(a, current=good.drop(columns='t').set_index('i'))
    with pytest.raises(ValueError, match=r'\(t, i\)'):
        valuation_support(a, current=good.set_index(['t', 'i']).assign(t='1'))
    with pytest.raises(ValueError, match='no area column'):
        valuation_support(a, current=good.set_index(['t', 'i'])[[]])
    with pytest.raises(ValueError, match='DataFrame'):
        valuation_support(a, current={'a': 'X'})
    with pytest.raises(ValueError, match="identifiers 'i'"):
        valuation_support(a.droplevel('i'), current=good.set_index(['t', 'i']))


def test_country_request_takes_current_beside_its_own_ladder():
    acquired = _food(buy('a', 1), buy('b', 3, v='B'), own('r', v='C'))
    geo = pd.DataFrame({'t': '1', 'v': ['A', 'B', 'C'], 'Region': 'R'}).set_index(['t', 'v'])

    class Survey:
        def food_acquired(self, waves):
            return acquired

        def _valuation_geo(self, waves):
            return geo

    current = pd.DataFrame({'t': '1', 'i': ['a', 'b', 'r'],
                            'Region': ['R', 'S', 'R']}).set_index(['t', 'i'])
    row = valuation_support(Survey(), waves=['1'], threshold=2, current=current).rows.iloc[-1]
    assert row.valuation_level == 'Region'
    assert row.donor_households_same_Region == 1
    assert row.current_Region_support == 'same'


@pytest.mark.requires_s3
def test_malawi_2024_retained_panel_prices_from_other_districts():
    # GH #2085's own table, by the diagnostic.  The issue measured 1,694
    # v-level estimates on retained IHPS households (889 households), 201 with
    # no donor in the recipient's current District (123 households, MWK
    # 351,389.87 at the chosen prices) and 46 with none in its Region (27, MWK
    # 98,682.92) (v0.20.0).  Re-measured on development 9b1978096 (node step
    # mwf-issue2, 2026-12-20).  These are served numbers: a change to Malawi's
    # food_acquired, sample() or the price ladder can move them, and then this
    # pin moves with it, with the reason.  Moved once, 2026-12-24: 1,694 rows
    # and MWK 7,450,487.98 became the two numbers below under GH #2084, because
    # a gifted or produced row whose own quantity Site Q flags is no longer
    # priced (one row, MWK 4,625,000) and flagged purchases no longer donate
    # (MWK +1,247.50).  The 201 and the 46 did not move.
    c = ll.Country('Malawi')
    w = ['2024-25']
    sample = c.sample(waves=w)
    audit = valuation_support(c, waves=w, current=sample[['District', 'Region']])
    rows = audit.rows.reset_index().join(sample[['SampleComponent']], on=['i', 't'])
    local = rows[rows.SampleComponent.eq('IHPS') & rows.valuation_level.eq('v')]
    assert len(local) == 1693
    assert local.i.nunique() == 889
    assert local.Expenditure.sum() == pytest.approx(2826735.48, abs=0.01)
    for area, n, households, mwk in (('District', 201, 123, 351389.87),
                                     ('Region', 46, 27, 98682.92)):
        support = local[f'current_{area}_support']
        # No 2024-25 household lacks a cover label, so nothing is unknown.
        assert support.value_counts().to_dict() == {'same': len(local) - n, 'elsewhere': n}
        away = local[support.eq('elsewhere')]
        assert away.i.nunique() == households
        assert away.Expenditure.sum() == pytest.approx(mwk, abs=0.01)
