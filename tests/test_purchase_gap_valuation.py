"""Purchase-gap valuation -- GH #2147.

``food_expenditures(valuation='purchase_gap_median')`` values PURCHASED
``food_acquired`` rows that record a positive quantity and an identified unit
but no amount (blank or zero), at the median unit price at least three OTHER
households paid for the same ``(t, j, u)``, walking ``v`` -> ``District`` ->
``Region`` -> national with no fallback.  Opt-in, read-time, never stored.

Rulings of 2026-12-17 (R2 and R6(ii) the maintainer's; the rest, and the
R9 amendment, the scrum master's), each pinned below:

- R1 D1: donors are the served frame only.
- R2 "Keep national, disclosed": >= 3 distinct other households at every
  rung, national included; no fallback; the serving rung per row.
- R3 (a): the ladder is ``Country._valuation_geo``'s, unchanged.
- R6: zero amounts are gaps; recipients and fills are counted by the
  ``Derivation`` keys they carry (Niger's two categories fall out of that).
- R7: a classification map of donor keys, with a drift test.
- R9 (a) + (d1): a framework registry entry; the per-row rung at acquisition
  grain.  Amendment (scrum master, implementing the disclosure condition of
  R2): ``food_expenditures`` carries ``Filled_<rung>``.
- R10: the rung is ``valuation='purchase_gap_median'``, under either basis.

Synthetic throughout; the real-data checks live in the cache-gated class at
the bottom.
"""

import sys
import warnings

import numpy as np
import pandas as pd
import pytest
import yaml

import lsms_library.country  # noqa: F401  (bind the submodule)
from lsms_library.paths import countries_root
from lsms_library.quantity_audit import (audit_near_zero, audit_quantities,
                                         implausible_quantities)
from lsms_library.transformations import (
    ALL_VALUATION_SOURCES,
    PURCHASE_GAP_DONOR_CLASSES,
    PURCHASE_GAP_MIN_HOUSEHOLDS,
    PURCHASE_GAP_WITHHELD,
    VALUATION_SOURCES,
    ValuationLadderWarning,
    _purchase_gap_donor_class,
    food_acquired_valued,
    food_expenditures_from_acquired,
)

C = sys.modules["lsms_library.country"]
T = sys.modules["lsms_library.transformations"]
FC = sys.modules["lsms_library._food_expenditure_coverage"]

GAP = 'purchase_gap_median'
KEY = '::food_expenditures::purchase-gap-median'
LOCAL_MEDIAN = 'Niger::food_acquired::flagged-purchase-local-median'
COMPUTED = 'Niger::food_acquired::computed-last-purchase-quantity'
SEVEN_DAY = 'Niger::food_acquired::7day-purchase-at-last-purchase-unit-value'


def _fa(rows, names=('t', 'v', 'i', 'j', 'u', 's'), derivation=None):
    """A food_acquired frame from (index..., Quantity, Expenditure) tuples."""
    n = len(names)
    idx = pd.MultiIndex.from_tuples([r[:n] for r in rows], names=list(names))
    df = pd.DataFrame({'Quantity': [r[n] for r in rows],
                       'Expenditure': [r[n + 1] for r in rows]}, index=idx)
    if derivation is not None:
        df['Derivation'] = pd.array(derivation, dtype='string')
    return df


def _buyers(v, prices, j='maize', u='kg', t='20', prefix=None):
    """One paid purchase per household, quantity 1, at each price."""
    prefix = prefix or f'{v}b'
    return [(t, v, f'{prefix}{k}', j, u, 'purchased', 1.0, float(p))
            for k, p in enumerate(prices)]


def _geo(rows):
    """(t, v) -> District, Region."""
    idx = pd.MultiIndex.from_tuples([(t, v) for t, v, _, _ in rows], names=['t', 'v'])
    return pd.DataFrame({'District': [d for _, _, d, _ in rows],
                         'Region': [r for _, _, _, r in rows]}, index=idx)


def _row(out, i, s='purchased', j='maize'):
    hit = out.xs((i, j, s), level=('i', 'j', 's'), drop_level=False)
    assert len(hit) == 1, hit
    return hit.iloc[0]


# ---------------------------------------------------------------------------
# The gap set
# ---------------------------------------------------------------------------

class TestGapSet:
    def _frame(self):
        rows = _buyers('v1', [10, 11, 12, 13])
        rows += [
            ('20', 'v1', 'blank', 'maize', 'kg', 'purchased', 2.0, np.nan),
            ('20', 'v1', 'zero', 'maize', 'kg', 'purchased', 2.0, 0.0),
            ('20', 'v1', 'value', 'maize', 'Value', 'purchased', 2.0, np.nan),
            ('20', 'v1', 'unknown', 'maize', 'Unknown', 'purchased', 2.0, np.nan),
            ('20', 'v1', 'empty', 'maize', '', 'purchased', 2.0, np.nan),
            ('20', 'v1', 'dashes', 'maize', '---', 'purchased', 2.0, np.nan),
            ('20', 'v1', 'noqty', 'maize', 'kg', 'purchased', np.nan, np.nan),
            ('20', 'v1', 'negqty', 'maize', 'kg', 'purchased', -1.0, np.nan),
            ('20', 'v1', 'zeroqty', 'maize', 'kg', 'purchased', 0.0, np.nan),
            ('20', 'v1', 'grown', 'maize', 'kg', 'produced', 2.0, np.nan),
        ]
        return _fa(rows)

    def test_blank_and_zero_amounts_are_filled(self):
        out = food_acquired_valued(self._frame(), GAP)
        for i in ('blank', 'zero'):
            r = _row(out, i)
            assert r['ValuationSource'] == GAP
            assert r['Expenditure'] == pytest.approx(2 * 11.5)
            assert r['valuation_level'] == 'v'
            assert r['valuation_households'] == 4

    def test_unidentified_units_are_not_filled_and_are_counted(self):
        out = food_acquired_valued(self._frame(), GAP)
        for i, u in (('value', 'Value'), ('unknown', 'Unknown'),
                     ('empty', ''), ('dashes', '---')):
            r = out.xs((i, u), level=('i', 'u')).iloc[0]
            assert r['ValuationSource'] == 'none' and np.isnan(r['Expenditure'])
        counts = out.attrs['valuation_sources']
        assert counts['purchase_gaps'] == 6
        assert counts['purchase_gaps_without_unit'] == 4
        assert counts['purchase_gaps_from_zero'] == 1
        assert counts[GAP] == 2

    def test_no_positive_quantity_is_not_a_gap(self):
        out = food_acquired_valued(self._frame(), GAP)
        for i in ('noqty', 'negqty', 'zeroqty'):
            assert _row(out, i)['ValuationSource'] == 'none'

    def test_a_non_purchase_row_is_never_touched_by_this_rung(self):
        out = food_acquired_valued(self._frame(), GAP)
        r = _row(out, 'grown', s='produced')
        assert r['ValuationSource'] == 'none' and np.isnan(r['Expenditure'])
        assert out.attrs['valuation_sources']['candidates'] == 1


# ---------------------------------------------------------------------------
# Support: >= 3 distinct OTHER households, at every rung, no fallback (R2)
# ---------------------------------------------------------------------------

class TestSupport:
    def test_two_households_fall_through_and_three_serve(self):
        rows = (_buyers('v1', [10, 10]) + _buyers('v2', [30])
                + [('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan)])
        out = food_acquired_valued(_fa(rows), GAP)
        r = _row(out, 'g')
        # v1 holds 2 other households: falls through to national (3).
        assert r['valuation_level'] == 'national'
        assert r['valuation_households'] == 3
        assert r['valuation_price'] == pytest.approx(10.0)

    def test_a_national_cell_with_two_households_stays_unvalued(self):
        rows = (_buyers('v1', [10]) + _buyers('v2', [30])
                + [('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan)])
        out = food_acquired_valued(_fa(rows), GAP)
        r = _row(out, 'g')
        assert r['ValuationSource'] == 'none' and np.isnan(r['Expenditure'])
        assert pd.isna(r['valuation_level'])
        assert out.attrs['valuation_sources']['none'] == 1

    def test_one_household_with_two_rows_counts_once(self):
        names = ('t', 'v', 'i', 'j', 'u', 's', 'visit')
        rows = [('20', 'v1', 'b1', 'maize', 'kg', 'purchased', 1, 1.0, 10.0),
                ('20', 'v1', 'b1', 'maize', 'kg', 'purchased', 2, 1.0, 30.0),
                ('20', 'v1', 'b2', 'maize', 'kg', 'purchased', 1, 1.0, 12.0),
                ('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1, 1.0, np.nan)]
        out = food_acquired_valued(_fa(rows, names=names), GAP)
        assert out.attrs['valuation_sources'][GAP] == 0
        rows.append(('20', 'v1', 'b3', 'maize', 'kg', 'purchased', 1, 1.0, 14.0))
        out = food_acquired_valued(_fa(rows, names=names), GAP)
        r = out.xs('g', level='i').iloc[0]
        # b1's price is (10 + 30) / 2 = 20; the median of 20, 12, 14 is 14.
        assert r['valuation_households'] == 3
        assert r['valuation_price'] == pytest.approx(14.0)

    def test_the_recipients_own_household_is_left_out(self):
        """On a frame with a visit level a household can donate to the cell
        of its own gap; it then needs three OTHER households (section 4.11)."""
        names = ('t', 'v', 'i', 'j', 'u', 's', 'visit')
        rows = [('20', 'v1', 'h', 'maize', 'kg', 'purchased', 1, 1.0, 100.0),
                ('20', 'v1', 'h', 'maize', 'kg', 'purchased', 2, 1.0, np.nan),
                ('20', 'v1', 'b1', 'maize', 'kg', 'purchased', 1, 1.0, 10.0),
                ('20', 'v1', 'b2', 'maize', 'kg', 'purchased', 1, 1.0, 12.0)]
        out = food_acquired_valued(_fa(rows, names=names), GAP)
        assert out.attrs['valuation_sources'][GAP] == 0
        rows.append(('20', 'v1', 'b3', 'maize', 'kg', 'purchased', 1, 1.0, 14.0))
        out = food_acquired_valued(_fa(rows, names=names), GAP)
        r = out.xs(('h', 2), level=('i', 'visit')).iloc[0]
        assert r['valuation_price'] == pytest.approx(12.0)   # not 13 (with h's 100)
        assert r['valuation_households'] == 3
        assert out.attrs['valuation_purchase_gaps']['self_excluded'] == 1

    def test_unidentified_households_never_count(self):
        rows = [('20', 'v1', 'b1', 'maize', 'kg', 'purchased', 1.0, 10.0),
                ('20', 'v1', 'b2', 'maize', 'kg', 'purchased', 1.0, 12.0),
                ('20', 'v1', '', 'maize', 'kg', 'purchased', 1.0, 14.0),
                ('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan)]
        out = food_acquired_valued(_fa(rows), GAP)
        assert out.attrs['valuation_sources'][GAP] == 0

    def test_the_floor_is_three(self):
        assert PURCHASE_GAP_MIN_HOUSEHOLDS == 3


class TestWaves:
    def test_donors_in_another_wave_are_never_used(self):
        rows = (_buyers('v1', [10, 11, 12], t='19')
                + [('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan)])
        out = food_acquired_valued(_fa(rows), GAP)
        assert _row(out, 'g')['ValuationSource'] == 'none'

    def test_a_wave_subset_is_a_slice_of_the_all_waves_call(self):
        rows = (_buyers('v1', [10, 11, 12], t='19') + _buyers('v1', [20, 21, 22], t='20')
                + [('19', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan),
                   ('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, 0.0)])
        df = _fa(rows)
        full = food_acquired_valued(df, GAP)
        for w in ('19', '20'):
            mask = df.index.get_level_values('t') == w
            part = food_acquired_valued(df[mask], GAP)
            pd.testing.assert_frame_equal(part, full[mask])


# ---------------------------------------------------------------------------
# The cell: (t, j, u) plus the step's geography, purchases only
# ---------------------------------------------------------------------------

class TestCellKeys:
    """Each rule here changes no served number on the six EHCVM rounds
    (PR #2154 review, finding 6), so only a synthetic frame pins it."""

    def test_only_purchases_donate(self):
        """A value recorded for a harvest or a gift is not a price paid:
        v1 holds two paying households and three that valued their own
        maize, so it cannot serve, and the whole country (4 payers) does."""
        rows = _buyers('v1', [10, 10]) + _buyers('v2', [50, 50])
        rows += [('20', 'v1', f'own{k}', 'maize', 'kg', s, 1.0, 1000.0)
                 for k, s in enumerate(('produced', 'inkind', 'produced'))]
        rows.append(('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan))
        out = food_acquired_valued(_fa(rows), GAP)
        r = _row(out, 'g')
        assert r['valuation_level'] == 'national'
        assert r['valuation_households'] == 4
        assert r['valuation_price'] == pytest.approx(30.0)
        assert out.attrs['valuation_purchase_gaps']['donors'] == 4

    def test_the_cell_is_keyed_on_the_unit(self):
        """A kilogram price never values a sack: v1's three kilogram buyers
        do not serve a sack bought in v1; v2's three sack buyers do."""
        rows = (_buyers('v1', [10, 10, 10]) + _buyers('v2', [500, 500, 500], u='sack')
                + [('20', 'v1', 'g', 'maize', 'sack', 'purchased', 2.0, np.nan)])
        out = food_acquired_valued(_fa(rows), GAP)
        r = out.xs('g', level='i').iloc[0]
        assert r['valuation_level'] == 'national'
        assert r['valuation_price'] == pytest.approx(500.0)
        assert r['Expenditure'] == pytest.approx(1000.0)

    def test_a_null_cluster_never_pools(self):
        """Rows with no cluster id share no cluster: the gap and three
        donors with a null v meet only at the national step."""
        rows = (_buyers(None, [10, 10, 10], prefix='nv') + _buyers('v2', [50, 50, 50])
                + [('20', None, 'g', 'maize', 'kg', 'purchased', 1.0, np.nan)])
        out = food_acquired_valued(_fa(rows), GAP)
        r = _row(out, 'g')
        assert r['valuation_level'] == 'national'
        assert r['valuation_households'] == 6
        assert r['valuation_price'] == pytest.approx(30.0)

    def test_a_null_item_never_pools(self):
        """Rows with no item share no item, at any step: a gap with a null
        j is left blank although three households paid for null-j food."""
        rows = (_buyers('v1', [10, 10, 10], j=None)
                + [('20', 'v1', 'g', None, 'kg', 'purchased', 1.0, np.nan)])
        out = food_acquired_valued(_fa(rows), GAP)
        r = out.xs('g', level='i').iloc[0]
        assert r['ValuationSource'] == 'none' and np.isnan(r['Expenditure'])
        assert out.attrs['valuation_sources'][GAP] == 0


# ---------------------------------------------------------------------------
# Ruling R11: a gap whose quantity Site Q names is left blank, counted
# ---------------------------------------------------------------------------

def _site_q_cell(t='20', n=40):
    """*n* paid rice purchases in one (t, u, j) cell, at 10 a kg: Site Q
    judges the cell (at least 30 positive rows), its p90 is 3 kg, so a
    quantity above 300 kg is named."""
    return [(t, f'v{k % 4}', f'h{k}', 'rice', 'kg', 'purchased',
             float(1 + k % 3), float(10 * (1 + k % 3))) for k in range(n)]


HIGH_COUNT = 'purchase_gaps_quantity_implausibly_high'
LOW_COUNT = 'purchase_gaps_quantity_implausibly_low'
BIG = ('20', 'v0', 'big', 'rice', 'kg', 'purchased', 10_000.0, np.nan)
TINY = ('20', 'v0', 'tiny', 'rice', 'kg', 'purchased', 0.001, np.nan)
SMALL = ('20', 'v0', 'small', 'rice', 'kg', 'purchased', 2.0, np.nan)


class TestQuantityRule:
    def _out(self, rows):
        df = _fa(rows)
        return df, food_acquired_valued(df, GAP)

    @pytest.mark.parametrize('tail,audit,name', [('high', audit_quantities, 'big'),
                                                 ('low', audit_near_zero, 'tiny')])
    def test_the_verdict_is_site_qs_own(self, tail, audit, name):
        df = _fa(_site_q_cell() + [BIG, TINY, SMALL])
        named = [o['i'] for r in audit(df, 'Quantity', country='X', table='food_acquired')
                 for o in r['offenders']]
        mask = implausible_quantities(df, 'Quantity', table='food_acquired', tail=tail)
        assert named == [name]
        assert list(df.index.get_level_values('i')[mask]) == named

    def test_a_column_site_q_does_not_screen_is_refused(self):
        df = _fa(_site_q_cell())
        with pytest.raises(ValueError, match='does not screen'):
            implausible_quantities(df, 'Expenditure', table='food_acquired')
        with pytest.raises(ValueError, match='does not screen'):
            implausible_quantities(df, 'Quantity', table='livestock', tail='low')

    def test_a_low_offender_is_left_blank_and_counted_apart(self):
        df, out = self._out(_site_q_cell() + [BIG, TINY, SMALL])
        tiny = _row(out, 'tiny', j='rice')
        assert tiny['ValuationSource'] == 'none' and pd.isna(tiny['Expenditure'])
        assert tiny['valuation_withheld'] == PURCHASE_GAP_WITHHELD['low']
        counts = out.attrs['valuation_sources']
        assert counts[HIGH_COUNT] == 1 and counts[LOW_COUNT] == 1
        detail = out.attrs['valuation_purchase_gaps'][PURCHASE_GAP_WITHHELD['low']]
        assert detail['rows'] == detail['priceable'] == 1
        assert detail['amount'] == pytest.approx(0.01)
        assert _row(out, 'small', j='rice')['ValuationSource'] == GAP

    def test_an_offender_is_left_blank_and_counted(self):
        df, out = self._out(_site_q_cell() + [BIG, SMALL])
        big = _row(out, 'big', j='rice')
        assert big['ValuationSource'] == 'none' and pd.isna(big['Expenditure'])
        assert big['valuation_withheld'] == PURCHASE_GAP_WITHHELD['high']
        assert pd.isna(big['valuation_level'])
        assert out.attrs['valuation_sources'][HIGH_COUNT] == 1
        detail = out.attrs['valuation_purchase_gaps'][PURCHASE_GAP_WITHHELD['high']]
        # The ladder would have priced it at the cluster's 10 a kg.
        assert detail['rows'] == detail['priceable'] == 1
        assert detail['amount'] == pytest.approx(100_000.0)
        assert detail['levels']['v'] == 1

    def test_a_non_offender_in_the_same_cell_is_filled(self):
        df, out = self._out(_site_q_cell() + [BIG, SMALL])
        small = _row(out, 'small', j='rice')
        assert small['ValuationSource'] == GAP and small['Expenditure'] == pytest.approx(20.0)
        assert pd.isna(small['valuation_withheld'])
        assert out.attrs['valuation_sources'][GAP] == 1

    @pytest.mark.parametrize('q,amount', [(10_000.0, 1_000.0), (0.001, 5.0)])
    def test_a_flagged_purchase_never_donates(self, q, amount):
        """Its price is wrong by the factor its quantity is (scrum master, 2026-12-18)."""
        flagged = ('20', 'v9', 'paidodd', 'rice', 'kg', 'purchased', q, amount)
        v9 = [('20', 'v9', f'v9b{k}', 'rice', 'kg', 'purchased', 1.0, 10.0 + k)
              for k in range(2)]
        recipient = ('20', 'v9', 'want', 'rice', 'kg', 'purchased', 1.0, np.nan)
        df = _fa(_site_q_cell() + v9 + [flagged, recipient])
        assert sum(implausible_quantities(df, 'Quantity', table='food_acquired', tail=t).sum()
                   for t in ('high', 'low')) == 1
        out = food_acquired_valued(df, GAP)
        detail = out.attrs['valuation_purchase_gaps']
        assert detail['donors'] == 42 and detail['donors_excluded_implausible_quantity'] == 1
        # v9 has two other households once the flagged one is out, so the
        # cluster cannot serve; the whole country does, at 10 a kg.
        want = _row(out, 'want', j='rice')
        assert want['valuation_level'] == 'national'
        assert want['Expenditure'] == pytest.approx(10.0)
        # The flagged row is not a gap and keeps its own amount.
        assert _row(out, 'paidodd', j='rice')['ValuationSource'] == 'reported'

    def test_a_cell_site_q_cannot_judge_is_filled(self):
        """No threshold of the rung's own: fewer than 30 positive rows, no verdict."""
        df, out = self._out(_site_q_cell(n=20) + [BIG])
        assert _row(out, 'big', j='rice')['ValuationSource'] == GAP
        assert out.attrs['valuation_sources'][HIGH_COUNT] == 0

    def test_the_unit_rule_comes_first(self):
        no_unit = ('20', 'v0', 'nounit', 'rice', '', 'purchased', 10_000.0, np.nan)
        df, out = self._out(_site_q_cell() + [no_unit])
        counts = out.attrs['valuation_sources']
        assert counts['purchase_gaps_without_unit'] == 1
        assert counts[HIGH_COUNT] == 0

    def test_food_expenditures_leaves_it_out(self):
        df = _fa(_site_q_cell() + [BIG, SMALL])
        out = food_expenditures_from_acquired(df, valuation=GAP)
        assert 'big' not in out.index.get_level_values('i')
        small = out.xs('small', level='i')
        assert small['Expenditure'].sum() == pytest.approx(20.0)
        assert small.filter(like='Filled_').sum(axis=1).sum() == pytest.approx(20.0)

    def test_a_wave_subset_is_a_slice_with_an_offender(self):
        rows = (_site_q_cell(t='19') + _site_q_cell(t='20') + [BIG, SMALL]
                + [('19', 'v1', 'big19', 'rice', 'kg', 'purchased', 5_000.0, 0.0)])
        df = _fa(rows)
        full = food_acquired_valued(df, GAP)
        assert full.attrs['valuation_sources'][HIGH_COUNT] == 2
        for w in ('19', '20'):
            mask = df.index.get_level_values('t') == w
            pd.testing.assert_frame_equal(food_acquired_valued(df[mask], GAP), full[mask])

    def test_after_valuation_counts_it_per_wave(self):
        df = _fa(_site_q_cell() + [BIG, SMALL])
        out = food_acquired_valued(df, GAP)
        block = FC._purchase_counts(df, out)['20']['after_valuation']
        assert block['withheld_quantity_implausibly_high'] == 1
        assert block['withheld_quantity_implausibly_low'] == 0
        assert block['filled'] == 1 and block['remaining_gaps'] == 1

    def test_existing_rungs_do_not_judge_a_gap(self):
        # Ruling Q-2084r gives the non-purchase rungs the column, for their
        # own candidates; a purchase gap is the gap rung's alone.
        df = _fa(_site_q_cell() + [BIG])
        out = food_acquired_valued(df, ('own_price', 'median_price'))
        assert out['valuation_withheld'].isna().all()
        assert HIGH_COUNT not in out.attrs['valuation_sources']
        assert LOW_COUNT not in out.attrs['valuation_sources']


# ---------------------------------------------------------------------------
# The ladder (R3 (a))
# ---------------------------------------------------------------------------

class TestLadder:
    def _frame(self):
        rows = (_buyers('v1', [10, 10, 10]) + _buyers('v2', [20, 20]) + _buyers('v3', [20])
                + _buyers('v4', [40, 40]) + _buyers('v5', [40]))
        rows += [('20', 'v1', 'gv', 'maize', 'kg', 'purchased', 1.0, np.nan),
                 ('20', 'v2', 'gd', 'maize', 'kg', 'purchased', 1.0, np.nan),
                 ('20', 'v4', 'gr', 'maize', 'kg', 'purchased', 1.0, np.nan),
                 ('20', 'v6', 'gn', 'maize', 'kg', 'purchased', 1.0, np.nan)]
        geo = _geo([('20', 'v1', 'D1', 'R1'), ('20', 'v2', 'D2', 'R1'),
                    ('20', 'v3', 'D2', 'R1'), ('20', 'v4', 'D4', 'R2'),
                    ('20', 'v5', 'D5', 'R2'), ('20', 'v6', 'D6', 'R3')])
        return _fa(rows), geo

    def test_finest_cell_with_three_other_households_serves(self):
        df, geo = self._frame()
        out = food_acquired_valued(df, GAP, geo=geo)
        got = {i: _row(out, i)['valuation_level'] for i in ('gv', 'gd', 'gr', 'gn')}
        assert got == {'gv': 'v', 'gd': 'District', 'gr': 'Region', 'gn': 'national'}
        assert _row(out, 'gd')['valuation_price'] == pytest.approx(20.0)
        assert _row(out, 'gr')['valuation_price'] == pytest.approx(40.0)
        assert _row(out, 'gn')['valuation_price'] == pytest.approx(20.0)
        levels = out.attrs['valuation_purchase_gaps']['levels']
        assert list(levels) == ['v', 'District', 'Region', 'national']
        assert out.attrs['valuation_geo_levels'] == ['v', 'District', 'Region']

    def test_a_null_geography_falls_through(self):
        df, geo = self._frame()
        geo.loc[('20', 'v2'), 'District'] = None
        geo.loc[('20', 'v3'), 'District'] = None
        with pytest.warns(ValuationLadderWarning, match='purchase-gap'):
            out = food_acquired_valued(df, GAP, geo=geo)
        assert _row(out, 'gd')['valuation_level'] == 'Region'

    def test_without_geo_the_ladder_is_v_then_national(self):
        df, _ = self._frame()
        out = food_acquired_valued(df, GAP)
        assert list(out.attrs['valuation_purchase_gaps']['levels']) == ['v', 'national']

    def test_a_district_label_shared_across_regions_does_not_pool(self):
        """The District step is keyed on (Region, District) (scrum master,
        2026-12-18; PR #2154 review, finding 1): Ethiopia's District is a
        1-2 digit code reused across Regions.  The gap's District 'D1' in R1
        holds no donor; 'D1' in R2 holds three, which a bare label would pool
        at 50.  R1 itself holds three at 10."""
        rows = (_buyers('v2', [50, 50]) + _buyers('v3', [50]) + _buyers('v4', [10, 10, 10])
                + [('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan)])
        geo = _geo([('20', 'v1', 'D1', 'R1'), ('20', 'v2', 'D1', 'R2'),
                    ('20', 'v3', 'D1', 'R2'), ('20', 'v4', 'D9', 'R1')])
        out = food_acquired_valued(_fa(rows), GAP, geo=geo)
        r = _row(out, 'g')
        assert r['valuation_level'] == 'Region'
        assert r['valuation_price'] == pytest.approx(10.0)

    def test_a_null_region_leaves_the_district_step_to_fall_through(self):
        """Two clusters, v2 and v3, share District D2 and both lose their
        Region.  Between them they hold three other households, so a ladder
        that pooled Region-less clusters on their bare District label would
        serve the gap at 'District' (issue 2162, item C: with one null
        Region, as this test had it, that variant passed)."""
        df, geo = self._frame()
        geo.loc[('20', 'v2'), 'Region'] = None
        geo.loc[('20', 'v3'), 'Region'] = None
        with pytest.warns(ValuationLadderWarning, match=r"null 'Region', which qualifies it"):
            out = food_acquired_valued(df, GAP, geo=geo)
        assert _row(out, 'gd')['valuation_level'] == 'national'

    def test_without_a_region_column_the_district_label_is_the_key(self):
        rows = (_buyers('v2', [50, 50]) + _buyers('v3', [50])
                + [('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan)])
        geo = _geo([('20', 'v1', 'D1', 'R1'), ('20', 'v2', 'D1', 'R2'),
                    ('20', 'v3', 'D1', 'R2')])[['District']]
        out = food_acquired_valued(_fa(rows), GAP, geo=geo)
        assert _row(out, 'g')['valuation_level'] == 'District'

    def test_median_price_keeps_its_own_district_key(self):
        """Only the purchase-gap ladder qualifies District; median_price is
        unchanged by this PR (its own issue)."""
        # The bare label D1 pools v1 (Region R1) with v2 and v3 (R2): three
        # rows at 50.  Keyed with the Region, v1's District cell would be
        # empty and v4's three rows in R1 would price it at 10.
        rows = (_buyers('v2', [50, 50]) + _buyers('v3', [50]) + _buyers('v4', [10, 10, 10])
                + [('20', 'v1', 'g', 'maize', 'kg', 'produced', 1.0, np.nan)])
        geo = _geo([('20', 'v1', 'D1', 'R1'), ('20', 'v2', 'D1', 'R2'),
                    ('20', 'v3', 'D1', 'R2'), ('20', 'v4', 'D2', 'R1')])
        out = food_acquired_valued(_fa(rows), 'median_price', geo=geo, threshold=3)
        r = out.xs('g', level='i').iloc[0]
        assert r['valuation_price'] == pytest.approx(50.0)  # not 10

    def test_a_blank_geography_does_not_pool(self):
        """GH #2038: '' is no place, so two clusters with a blank District
        do not pool at the District step."""
        df, geo = self._frame()
        geo.loc[('20', 'v2'), 'District'] = ''
        geo.loc[('20', 'v3'), 'District'] = ''
        with pytest.warns(ValuationLadderWarning, match="'District' rung resolved to nothing"):
            out = food_acquired_valued(df, GAP, geo=geo)
        assert _row(out, 'gd')['valuation_level'] != 'District'

    def test_a_blank_region_leaves_the_district_step_to_fall_through(self):
        """GH #2038: a blank qualifier is treated as a null one."""
        df, geo = self._frame()
        geo.loc[('20', 'v2'), 'Region'] = ''
        geo.loc[('20', 'v3'), 'Region'] = '  '
        with pytest.warns(ValuationLadderWarning, match=r"null 'Region', which qualifies it"):
            out = food_acquired_valued(df, GAP, geo=geo)
        assert _row(out, 'gd')['valuation_level'] == 'national'


# ---------------------------------------------------------------------------
# Donors (R7)
# ---------------------------------------------------------------------------

class TestDonors:
    def _frame(self, keys):
        rows = _buyers('v1', [10, 10, 10, 1000])
        rows.append(('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan))
        return _fa(rows, derivation=keys + [SEVEN_DAY])

    def test_an_amount_estimated_from_others_never_donates(self):
        for key in (LOCAL_MEDIAN, f'{SEVEN_DAY}+{LOCAL_MEDIAN}', COMPUTED):
            out = food_acquired_valued(
                self._frame([SEVEN_DAY] * 3 + [key]), GAP)
            assert _row(out, 'g')['valuation_price'] == pytest.approx(10.0), key
            excluded = out.attrs['valuation_purchase_gaps']['donors_excluded']
            assert sum(excluded.values()) >= 1 and SEVEN_DAY not in excluded

    @pytest.mark.parametrize('key', sorted(
        k for k, c in PURCHASE_GAP_DONOR_CLASSES.items() if c == 'withheld'))
    def test_a_withheld_purchase_with_both_values_never_donates(self, key):
        """A purchase whose key is in the 'withheld' class, served with a
        positive quantity AND a positive amount, still never donates (issue
        2162, item G).  Three such purchases at 1000 against three at 10: as
        donors they would move the median to 505."""
        rows = _buyers('v1', [10, 10, 10, 1000, 1000, 1000])
        rows.append(('20', 'v1', 'g', 'maize', 'kg', 'purchased', 1.0, np.nan))
        df = _fa(rows, derivation=[SEVEN_DAY] * 3 + [key] * 3 + [SEVEN_DAY])
        assert (df['Quantity'].iloc[3:6] > 0).all() and (df['Expenditure'].iloc[3:6] > 0).all()
        out = food_acquired_valued(df, GAP)
        g = _row(out, 'g')
        assert g['valuation_price'] == pytest.approx(10.0)
        assert g['valuation_households'] == 3
        assert out.attrs['valuation_purchase_gaps']['donors_excluded'] == {key: 3}

    def test_the_own_last_purchase_key_donates(self):
        out = food_acquired_valued(self._frame([SEVEN_DAY] * 4), GAP)
        assert _row(out, 'g')['valuation_price'] == pytest.approx(10.0)
        assert _row(out, 'g')['valuation_households'] == 4
        assert out.attrs['valuation_purchase_gaps']['donors_excluded'] == {}

    def test_mali_coded_passage_preserves_an_observed_purchase(self):
        key = 'Mali::food_acquired::coded-acquisition'
        # A missing contribution can share a pooled key with a real
        # purchase from the other passage. A missing-only row cannot price
        # the gap, even though the key is the same.
        rows = _buyers('v1', [10, 20, 30])
        rows += [('20', 'v1', 'coded', 'maize', 'kg', 'purchased', np.nan, np.nan),
                 ('20', 'v1', 'gap', 'maize', 'kg', 'purchased', 1.0, np.nan)]
        out = food_acquired_valued(_fa(rows, derivation=[key] * 5), GAP)
        assert _row(out, 'gap')['valuation_price'] == pytest.approx(20.0)
        detail = out.attrs['valuation_purchase_gaps']
        assert detail['donors'] == 3 and not detail['donors_unclassified']
        assert not detail['donors_excluded']
        assert pd.isna(_row(out, 'coded')['Expenditure'])

    def test_an_unclassified_key_donates_and_is_counted(self):
        other = 'Someland::food_acquired::something-new'
        out = food_acquired_valued(self._frame([SEVEN_DAY] * 3 + [other]), GAP)
        assert _row(out, 'g')['valuation_households'] == 4
        assert out.attrs['valuation_purchase_gaps']['donors_unclassified'] == {other: 1}

    def test_recipients_and_fills_are_counted_by_key(self):
        """R6(ii): Niger's two categories fall out of the generic count."""
        rows = _buyers('v1', [10, 10, 10])
        rows += [('20', 'v1', 'never', 'maize', 'kg', 'purchased', 1.0, np.nan),
                 ('20', 'v1', 'failed', 'maize', 'kg', 'purchased', 1.0, np.nan)]
        keys = [SEVEN_DAY] * 3 + [f'{SEVEN_DAY}+{COMPUTED}',
                                  f'{SEVEN_DAY}+{COMPUTED}+{LOCAL_MEDIAN}']
        out = food_acquired_valued(_fa(rows, derivation=keys), GAP)
        detail = out.attrs['valuation_purchase_gaps']
        assert detail['gaps_by_key'] == {SEVEN_DAY: 2, COMPUTED: 2, LOCAL_MEDIAN: 1}
        assert detail['filled_by_key'] == detail['gaps_by_key']

    def test_every_registered_expenditure_key_is_classified(self):
        """The drift test: a food_acquired key that touches Expenditure and
        is not in PURCHASE_GAP_DONOR_CLASSES fails here."""
        missing = []
        for path in sorted(countries_root().glob('*/_/derivations.yml')):
            entries = yaml.safe_load(path.read_text()) or {}
            for key, entry in entries.items():
                if ('::food_acquired::' in str(key)
                        and 'Expenditure' in (entry.get('columns') or [])
                        and _purchase_gap_donor_class(str(key)) is None):
                    missing.append(str(key))
        assert not missing, missing

    def test_the_classes_are_the_four_named(self):
        assert set(PURCHASE_GAP_DONOR_CLASSES.values()) <= {
            'own-evidence', 'estimated-from-others', 'suspect-lot', 'withheld'}


# ---------------------------------------------------------------------------
# No recursion; order invariance; mixed equals solo (sections 4.1, 4.3-4.5)
# ---------------------------------------------------------------------------

def _mixed_corpus():
    rows = (_buyers('v1', [10, 11, 12, 13]) + _buyers('v2', [20, 30, 40])
            + _buyers('v1', [5, 6, 7], j='beans', prefix='bb'))
    rows += [('20', 'v1', 'v1b0', 'maize', 'kg', 'produced', 4.0, np.nan),
             ('20', 'v2', 'p2', 'maize', 'kg', 'produced', 4.0, np.nan),
             ('20', 'v1', 'g1', 'maize', 'kg', 'purchased', 2.0, np.nan),
             ('20', 'v2', 'g2', 'beans', 'kg', 'purchased', 2.0, 0.0),
             ('20', 'v1', 'g3', 'beans', 'kg', 'inkind', 2.0, np.nan)]
    geo = _geo([('20', 'v1', 'D1', 'R1'), ('20', 'v2', 'D1', 'R1')])
    return _fa(rows), geo


class TestComposition:
    def test_the_gap_rungs_position_changes_nothing(self):
        """The order WITHIN the non-purchase class is precedence (own_price
        first is EPAR's); the order BETWEEN classes changes nothing."""
        df, geo = _mixed_corpus()
        base = ['own_price', 'median_price']
        orders = [tuple(base[:k] + [GAP] + base[k:]) for k in range(3)]
        frames = [food_acquired_valued(df, order, geo=geo, threshold=1)
                  for order in orders]
        for other in frames[1:]:
            pd.testing.assert_frame_equal(frames[0], other, check_flags=False)
            for k in ('valuation_sources', 'valuation_purchase_gaps',
                      'valuation_geo_levels'):
                assert frames[0].attrs[k] == other.attrs[k]

    def test_a_filled_amount_never_donates(self):
        """The donor pool is fixed from the input, so a gap filled at one
        step is not a price at the next.  Gap A is filled in v1 at 12, the
        median of v1's 10, 12 and 14.  Gap B in v2 has two other households
        (100, 100) and goes to District D1, which holds five donor
        households, median 14.  Were A's fill a donor, D1 would hold six
        prices and give 13."""
        rows = (_buyers('v1', [10, 12, 14]) + _buyers('v2', [100, 100])
                + [('20', 'v1', 'A', 'maize', 'kg', 'purchased', 1.0, np.nan),
                   ('20', 'v2', 'B', 'maize', 'kg', 'purchased', 1.0, np.nan)])
        geo = _geo([('20', 'v1', 'D1', 'R1'), ('20', 'v2', 'D1', 'R1')])
        out = food_acquired_valued(_fa(rows), GAP, geo=geo)
        a, b = _row(out, 'A'), _row(out, 'B')
        assert (a['valuation_level'], a['valuation_price']) == ('v', pytest.approx(12.0))
        assert b['valuation_level'] == 'District'
        assert b['valuation_households'] == 5
        assert b['valuation_price'] == pytest.approx(14.0)

    def test_mixed_equals_solo_for_each_class(self):
        df, geo = _mixed_corpus()
        mixed = food_acquired_valued(df, ('median_price', GAP), geo=geo, threshold=1)
        solo_m = food_acquired_valued(df, 'median_price', geo=geo, threshold=1)
        solo_g = food_acquired_valued(df, GAP, geo=geo)
        purchased = (df.index.get_level_values('s') == 'purchased')
        cols = ['Expenditure', 'ValuationSource', 'valuation_price']
        pd.testing.assert_frame_equal(mixed.loc[~purchased, cols], solo_m.loc[~purchased, cols])
        pd.testing.assert_frame_equal(mixed[purchased], solo_g[purchased])
        assert mixed.attrs['valuation_geo_levels'] == solo_m.attrs['valuation_geo_levels']
        assert mixed.attrs['valuation_purchase_gaps'] == solo_g.attrs['valuation_purchase_gaps']


class TestExistingRungsUnchanged:
    """Section 4.1: a call that names no purchase-gap rung returns what it
    returned before -- no new column, no new attrs key, no new count.  (GH
    #2084 adds its withheld-donor report, ``valuation_prior_donors``, to
    every median_price / own_price call; rulings Q-2084 withhold those
    donors, which moves a value only where a purchase carries a non-donor
    ``Derivation`` key or a quantity Site Q flags, and this corpus has
    neither.  Ruling Q-2084r adds the R11 accounting for a candidate whose
    own quantity Site Q flags: the ``valuation_withheld`` column,
    ``attrs['valuation_withheld_candidates']`` and two counts, all zero
    here.)"""

    @pytest.mark.parametrize('rungs', ['own_price', 'median_price',
                                       ('own_price', 'median_price')])
    def test_no_new_columns_or_counts(self, rungs):
        df, geo = _mixed_corpus()
        out = food_acquired_valued(df, rungs, geo=geo, threshold=1)
        assert list(out.columns) == ['Expenditure', 'ValuationSource', 'valuation_price',
                                     'valuation_withheld']
        assert out['valuation_withheld'].isna().all()
        assert set(out.attrs) == {'valuation_sources', 'valuation', 'valuation_geo_levels',
                                  'valuation_prior_donors', 'valuation_withheld_candidates'}
        assert {k: v['rows'] for k, v in out.attrs['valuation_withheld_candidates'].items()} \
            == {'quantity_implausibly_high': 0, 'quantity_implausibly_low': 0}
        assert set(VALUATION_SOURCES) <= set(out.attrs['valuation_sources'])
        assert GAP not in out.attrs['valuation_sources']
        assert not any(k.startswith('purchase_gap') for k in out.attrs['valuation_sources'])
        assert out.attrs['valuation_sources']['candidates_quantity_implausibly_high'] == 0
        assert out.attrs['valuation_sources']['candidates_quantity_implausibly_low'] == 0
        # A purchased row with no amount stays as it was.
        assert _row(out, 'g1')['ValuationSource'] == 'none'

    def test_the_partition_holds_with_the_gap_rung(self):
        df, geo = _mixed_corpus()
        out = food_acquired_valued(df, ('own_price', 'median_price', GAP), geo=geo)
        counts = out.attrs['valuation_sources']
        assert sum(counts[s] for s in ALL_VALUATION_SOURCES) == len(df)
        assert set(out['ValuationSource']) <= set(ALL_VALUATION_SOURCES)

    def test_reported_rows_are_untouched(self):
        df, geo = _mixed_corpus()
        out = food_acquired_valued(df, ('own_price', 'median_price', GAP), geo=geo)
        reported = (pd.to_numeric(df['Expenditure']).fillna(0) != 0).to_numpy()
        np.testing.assert_array_equal(out['Expenditure'].to_numpy()[reported],
                                      df['Expenditure'].to_numpy()[reported])
        assert (out['ValuationSource'].to_numpy()[reported] == 'reported').all()


# ---------------------------------------------------------------------------
# food_expenditures: the basis rule and the Filled_* columns (R9 amendment)
# ---------------------------------------------------------------------------

class TestFoodExpenditures:
    def _frame(self):
        rows = (_buyers('v1', [10, 10, 10]) + _buyers('v2', [30])
                + _buyers('v3', [50], j='beans') + _buyers('v4', [60, 70], j='beans'))
        rows += [('20', 'v1', 'g', 'maize', 'kg', 'purchased', 2.0, np.nan),   # v
                 ('20', 'v1', 'g', 'maize', 'sack', 'purchased', 1.0, 7.0),    # reported
                 ('20', 'v1', 'g', 'beans', 'kg', 'purchased', 1.0, np.nan),   # national
                 ('20', 'v2', 'h', 'maize', 'kg', 'purchased', 1.0, 0.0),      # national
                 ('20', 'v1', 'p', 'maize', 'kg', 'produced', 1.0, np.nan)]
        return _fa(rows)

    @pytest.mark.parametrize('basis', ['purchased', 'total'])
    def test_runs_under_either_basis(self, basis):
        out = food_expenditures_from_acquired(self._frame(), basis=basis, valuation=GAP)
        assert out.loc[('20', 'g', 'maize', 'purchased'), 'Expenditure'] == pytest.approx(27.0)
        assert list(out.columns) == ['Expenditure', 'Filled_v', 'Filled_national']

    def test_a_mixed_tuple_under_purchased_names_the_non_purchase_rung(self):
        with pytest.raises(ValueError, match=r"\['median_price'\].*basis='total'"):
            food_expenditures_from_acquired(self._frame(), valuation=(GAP, 'median_price'))

    def test_a_non_purchase_rung_alone_keeps_its_message(self):
        with pytest.raises(ValueError, match="Valuing own-production rows is pointless"):
            food_expenditures_from_acquired(self._frame(), valuation='own_price')

    def test_fills_plus_the_unfilled_part_reconcile_to_expenditure(self):
        df = self._frame()
        out = food_expenditures_from_acquired(df, valuation=GAP)
        default = food_expenditures_from_acquired(df).reindex(out.index)
        fills = out.filter(like='Filled_').sum(axis=1)
        np.testing.assert_allclose(
            default['Expenditure'].fillna(0).to_numpy() + fills.to_numpy(),
            out['Expenditure'].to_numpy(), rtol=1e-12)
        assert out.loc[('20', 'g', 'maize', 'purchased'), 'Filled_v'] == pytest.approx(20.0)
        assert out.loc[('20', 'g', 'beans', 'purchased'), 'Filled_national'] == pytest.approx(60.0)
        amounts = out.attrs['valuation_purchase_gaps']['level_amounts']
        assert amounts == {'v': pytest.approx(20.0), 'national': pytest.approx(60.0 + 10.0)}
        for col, lvl in (('Filled_v', 'v'), ('Filled_national', 'national')):
            assert out[col].sum() == pytest.approx(amounts[lvl])

    def test_dropping_national_equals_a_region_stopped_ladder(self, monkeypatch):
        df = self._frame()
        out = food_expenditures_from_acquired(df, valuation=GAP)
        ladder = T._purchase_gap_ladder
        monkeypatch.setattr(T, '_purchase_gap_ladder', lambda *a, **k: [
            step for step in ladder(*a, **k) if step[0] != 'national'])
        stopped = food_expenditures_from_acquired(df, valuation=GAP)
        assert 'Filled_national' not in stopped.columns
        dropped = (out['Expenditure'] - out['Filled_national'])
        dropped = dropped[dropped != 0]
        pd.testing.assert_series_equal(
            dropped, stopped['Expenditure'].reindex(dropped.index), check_names=False)
        assert out['Expenditure'].sum() - out['Filled_national'].sum() == \
            pytest.approx(stopped['Expenditure'].sum())

    @pytest.mark.parametrize('basis', ['purchased', 'total'])
    @pytest.mark.parametrize('rungs', [None, 'own_price', 'median_price'])
    def test_other_calls_carry_no_new_columns(self, basis, rungs):
        if rungs is not None and basis != 'total':
            pytest.skip('a non-purchase rung needs basis=total')
        out = food_expenditures_from_acquired(self._frame(), basis=basis, valuation=rungs)
        assert list(out.columns) == ['Expenditure']
        assert 'valuation_purchase_gaps' not in out.attrs


# ---------------------------------------------------------------------------
# Coverage disclosure (after_valuation)
# ---------------------------------------------------------------------------

class TestAfterValuation:
    def test_counts_reconcile_with_valuation_sources(self):
        df, geo = _mixed_corpus()
        df = pd.concat([df, _fa([
            ('20', 'v1', 'gx', 'maize', 'Value', 'purchased', 2.0, np.nan),
            ('20', 'v1', 'gy', 'maize', 'Unknown', 'purchased', 2.0, np.nan),
            ('20', 'v9', 'gz', 'yam', 'kg', 'purchased', 2.0, np.nan)])])
        valued = food_acquired_valued(df, GAP, geo=geo)
        before = FC._purchase_counts(df)['20']
        after = FC._purchase_counts(df, valued)['20']
        assert {k: v for k, v in after.items() if k != 'after_valuation'} == before
        block = after['after_valuation']
        counts = valued.attrs['valuation_sources']
        detail = valued.attrs['valuation_purchase_gaps']
        assert block['filled'] == counts[GAP]
        assert block['filled_by_level'] == detail['levels']
        assert block['filled_amount'] == pytest.approx(detail['filled_amount'])
        assert block['filled_from_zero'] == detail['filled_from_zero'] == 1
        # The coverage gap excludes the currency marker; the rung's count
        # keeps it under purchase_gaps_without_unit.
        gaps = before['positive_quantity_blank'] + before['positive_quantity_zero']
        assert gaps == counts['purchase_gaps'] - 1
        assert block['remaining_gaps'] == gaps - block['filled']
        assert block['households_completed'] + block['households_with_payment_and_gap'] \
            == before['households_with_payment_and_gap']

    def test_no_block_without_the_rung(self):
        df, geo = _mixed_corpus()
        valued = food_acquired_valued(df, 'median_price', geo=geo)
        assert 'after_valuation' not in FC._purchase_counts(df, valued)['20']


# ---------------------------------------------------------------------------
# The Country path: gate, columns, attrs, registry
# ---------------------------------------------------------------------------

#: The derivations summary a served food_acquired carries into the derived
#: tables; the purchase-gap entry must never displace it.
PRIOR = {'Someland::food_acquired::x': {'rows': 3, 'columns': ['Quantity'], 'in': 'food_acquired'}}


@pytest.fixture
def someland(monkeypatch):
    """A real Country subclass serving a synthetic food_acquired frame."""
    df, geo = _mixed_corpus()
    df.attrs['derivations'] = {'Someland': dict(PRIOR)}

    class Someland(C.Country):
        @property
        def data_scheme(self):
            return {'food_acquired': {}}

    def finalize(self, frame, scheme_entry, method_name, **kwargs):
        C._attach_table_derivations(frame, self.name, method_name)
        return frame

    monkeypatch.setattr(C.Country, '_aggregate_wave_data',
                        lambda self, waves, table, *a, **k: df.copy())
    monkeypatch.setattr(C.Country, '_valuation_geo', lambda self, waves=None, rungs=None: geo)
    monkeypatch.setattr(C.Country, '_finalize_result', finalize)
    monkeypatch.setattr(C.Country, '_relabel_j',
                        lambda self, frame, labels, reaggregate: frame)
    monkeypatch.setattr(C, '_recover_food_expenditure_clusters', lambda d, fa: d)
    monkeypatch.setattr(FC, '_reviewed_sources', lambda *a, **k: {})
    c = object.__new__(Someland)
    c.name = 'Someland'
    return c


@pytest.fixture
def someland_no_district(monkeypatch):
    """Someland with the real ``Country._valuation_geo``: its
    ``cluster_features`` carries a Region and no District, so the ladder
    degrades and says so in a :class:`ValuationLadderWarning`."""
    df, geo = _mixed_corpus()

    class Someland(C.Country):
        @property
        def data_scheme(self):
            return {'food_acquired': {}, 'cluster_features': {}}

        def cluster_features(self, waves=None):
            return geo[['Region']].copy()

    def finalize(self, frame, scheme_entry, method_name, **kwargs):
        C._attach_table_derivations(frame, self.name, method_name)
        return frame

    monkeypatch.setattr(C.Country, '_aggregate_wave_data',
                        lambda self, waves, table, *a, **k: df.copy())
    monkeypatch.setattr(C.Country, '_finalize_result', finalize)
    monkeypatch.setattr(C.Country, '_relabel_j',
                        lambda self, frame, labels, reaggregate: frame)
    monkeypatch.setattr(C, '_recover_food_expenditure_clusters', lambda d, fa: d)
    monkeypatch.setattr(FC, '_reviewed_sources', lambda *a, **k: {})
    c = object.__new__(Someland)
    c.name = 'Someland'
    return c


class TestCountryPathLadderWording:
    """``Country.food_expenditures`` hands the call's ``valuation=`` to
    ``_valuation_geo`` (``rungs=valuation``), which words the degraded-ladder
    warning for it (issue 2162, item B: no test went through that call)."""

    def _messages(self, c, **kw):
        with warnings.catch_warnings(record=True) as w:
            warnings.simplefilter('always')
            c.food_expenditures(**kw)
        return [str(x.message) for x in w
                if issubclass(x.category, ValuationLadderWarning)
                and 'degraded' in str(x.message)]

    def test_a_gap_call_is_told_there_is_no_unconditional_fallback(
            self, someland_no_district):
        msgs = self._messages(someland_no_district, valuation=GAP)
        assert msgs, 'no degraded-ladder warning'
        assert all('purchase_gap_median has no unconditional fallback' in m
                   for m in msgs), msgs
        assert not any('the national rung is an unconditional fallback' in m
                       for m in msgs), msgs

    def test_a_median_price_call_keeps_its_wording(self, someland_no_district):
        msgs = self._messages(someland_no_district, basis='total',
                              valuation='median_price')
        assert msgs, 'no degraded-ladder warning'
        assert all('the national rung is an unconditional fallback' in m
                   for m in msgs), msgs
        assert not any('purchase_gap_median' in m for m in msgs), msgs


class TestCountryPath:
    @pytest.mark.parametrize('basis', [None, 'purchased', 'total'])
    def test_the_gate_admits_the_rung_under_either_basis(self, basis):
        C._check_table_kwargs('food_expenditures', basis=basis, valuation=GAP)

    @pytest.mark.parametrize('basis', [None, 'purchased'])
    def test_the_gate_refuses_a_mixed_tuple_without_total(self, basis):
        with pytest.raises(ValueError, match=r"\['own_price'\]"):
            C._check_table_kwargs('food_expenditures', basis=basis,
                                  valuation=('own_price', GAP))

    def test_the_gate_refuses_another_table(self):
        with pytest.raises(TypeError):
            C._check_table_kwargs('food_prices', valuation=GAP)

    def test_the_gate_refuses_an_unknown_rung(self):
        with pytest.raises(ValueError, match='unknown'):
            C._check_table_kwargs('food_expenditures', valuation='gap_median')

    def test_a_default_call_carries_no_record(self, someland):
        out = someland.food_expenditures()
        assert list(out.columns) == ['Expenditure']
        assert out.attrs['derivations'] == {'Someland': PRIOR}
        assert not any(k.startswith('valuation') for k in out.attrs)

    def test_an_existing_rung_call_carries_no_record(self, someland):
        out = someland.food_expenditures(basis='total', valuation='median_price')
        assert list(out.columns) == ['Expenditure']
        assert out.attrs['derivations'] == {'Someland': PRIOR}

    def test_a_gap_call_carries_columns_record_and_coverage(self, someland):
        out = someland.food_expenditures(valuation=GAP)
        assert [c for c in out.columns if c.startswith('Filled_')] == [
            'Filled_v', 'Filled_District', 'Filled_Region', 'Filled_national']
        summary = out.attrs['derivations']['Someland']
        assert {k: v for k, v in summary.items() if k != KEY} == PRIOR
        record = summary[KEY]
        filled = out.attrs['valuation_sources'][GAP]
        assert record['rows'] == filled > 0
        block = out.attrs['food_purchase_coverage']['Someland']['20']['roles'][
            'purchased']['after_valuation']
        assert block['filled'] == filled

    def test_a_failure_inside_the_rung_propagates(self, someland, monkeypatch):
        """Failure is not absence (GH #1546): an explicit valuation= call
        never falls through to the legacy path, which would serve the
        table unvalued."""
        def boom(*a, **k):
            raise RuntimeError('rung failed')
        monkeypatch.setattr(T, '_purchase_gap_rung', boom)
        with pytest.raises(RuntimeError, match='rung failed'):
            someland.food_expenditures(valuation=GAP)

    def test_inputs_list_the_fills(self, someland):
        out = someland.food_expenditures(valuation=GAP)
        frame = FC.purchase_gap_inputs()
        mine = frame[frame['country'] == 'Someland']
        assert len(mine) == out.attrs['valuation_sources'][GAP]
        assert set(mine['valuation_level']) <= {'v', 'District', 'Region', 'national'}
        assert frame.attrs['id_converted'] is True
        assert not isinstance(frame.index, pd.MultiIndex)

    def test_period_rescales_the_fills_with_expenditure(self, someland, monkeypatch):
        """``recall.to_period`` scales ``Expenditure`` only; the ``Filled_*``
        parts take its factor (PR #2154 review, finding 6)."""
        R = sys.modules['lsms_library.recall']

        def fake(df, country, period, *, table, visits=None):
            out = df.copy()
            out['Expenditure'] = df['Expenditure'].to_numpy() * 2.5
            out.attrs = dict(df.attrs)
            out.attrs['period'] = {country: {'waves': {'20': {'factor': 2.5}}}}
            return out

        monkeypatch.setattr(R, 'to_period', fake)
        base = someland.food_expenditures(valuation=GAP)
        out = someland.food_expenditures(valuation=GAP, period='week')
        fills = [c for c in out.columns if c.startswith('Filled_')]
        assert base[fills].to_numpy().sum() > 0
        np.testing.assert_allclose(out[fills].to_numpy(), 2.5 * base[fills].to_numpy())
        np.testing.assert_allclose(out['Expenditure'].to_numpy(),
                                   2.5 * base['Expenditure'].to_numpy())

    def test_a_call_without_the_rung_does_not_list_the_entry(self, someland):
        """The unlisting runs in ``_finalize_result``'s derivations step, so a
        route that never reaches the settle (the proven-empty and legacy
        routes, PR #2154 review, finding 3) still carries no listing."""
        frame = pd.DataFrame({'Expenditure': pd.Series([], dtype=float)},
                             index=pd.MultiIndex.from_tuples([], names=['t', 'i', 'j', 's']))
        C._attach_table_derivations(frame, 'Someland', 'food_expenditures')
        assert 'derivations' not in frame.attrs
        frame.attrs['derivations'] = {'Someland': dict(PRIOR)}
        C._attach_table_derivations(frame, 'Someland', 'food_expenditures')
        assert frame.attrs['derivations'] == {'Someland': PRIOR}

    def test_finalize_result_uses_the_derivations_step(self):
        import inspect
        src = inspect.getsource(C.Country._finalize_result)
        assert '_attach_table_derivations(df, self.name, method_name)' in src
        assert 'attach_derivations(' not in src.replace('_attach_table_derivations(', '')


class TestUnlisting:
    """``_unlist_purchase_gap_entry`` gives back the attach's result as it was
    before the framework entry existed."""

    def _frame(self, summary, prior):
        df = pd.DataFrame({'Expenditure': [1.0]})
        if summary is not None:
            df.attrs['derivations'] = summary
        return FC._unlist_purchase_gap_entry(df, 'Someland', prior)

    def test_an_entry_alone_restores_the_prior_record(self):
        out = self._frame({'Someland': {KEY: {'rows': 0}}}, {'Someland': PRIOR})
        assert out.attrs['derivations'] == {'Someland': PRIOR}

    def test_an_entry_alone_with_no_prior_leaves_no_record(self):
        out = self._frame({'Someland': {KEY: {'rows': 0}}}, None)
        assert 'derivations' not in out.attrs

    def test_other_entries_stay(self):
        other = {'Someland::food_expenditures::y': {'rows': 2}}
        out = self._frame({'Someland': dict(other, **{KEY: {'rows': 0}}),
                           'Elsewhere': {'k': 1}}, None)
        assert out.attrs['derivations'] == {'Someland': other, 'Elsewhere': {'k': 1}}

    def test_a_record_without_the_entry_is_untouched(self):
        out = self._frame({'Someland': PRIOR}, None)
        assert out.attrs['derivations'] == {'Someland': PRIOR}


class TestRegistry:
    def test_the_framework_entry_loads_and_resolves(self):
        from lsms_library.derivations import framework_records
        rec = framework_records()[KEY]
        assert rec.country is None and rec.table == 'food_expenditures'
        assert callable(rec.resolve('function')) and callable(rec.resolve('inputs'))
        assert 'modelling-choice' in rec.bases

    def test_inputs_do_not_walk_a_chained_id(self, monkeypatch):
        """Section 4.16: Burkina 2021-22 maps 4065 -> 4026 and 4021 -> 4065.
        A served (already walked) 4065 must come back as 4065."""
        bf = C.Country('Burkina_Faso')
        chain = bf.updated_ids['2021-22']
        assert chain.get('4065') == '4026' and chain.get('4021') == '4065'
        frame = pd.DataFrame({'country': ['Burkina_Faso'], 't': ['2021-22'], 'v': ['1'],
                              'i': ['4065'], 'j': ['maize'], 'u': ['kg'],
                              's': ['purchased'], 'Quantity': [1.0], 'Expenditure': [5.0],
                              'valuation_price': [5.0], 'valuation_level': ['v'],
                              'valuation_households': [3], 'Derivation': [pd.NA]})
        monkeypatch.setattr(FC, '_PURCHASE_GAP_FILLS', {('Burkina_Faso', '2021-22'): frame})
        got = bf.derivation_inputs(KEY)
        assert got['i'].tolist() == ['4065']

    def test_inputs_filter_by_wave(self, monkeypatch):
        """``derivation_inputs(KEY, wave=...)`` keeps that wave's fills only
        (PR #2154 review, finding 7); without ``wave=``, every wave."""
        def fills(w, i):
            return pd.DataFrame({'country': ['Niger'], 't': [w], 'v': ['1'], 'i': [i],
                                 'j': ['maize'], 'u': ['kg'], 's': ['purchased'],
                                 'Quantity': [1.0], 'Expenditure': [5.0],
                                 'valuation_price': [5.0], 'valuation_level': ['v'],
                                 'valuation_households': [3], 'Derivation': [pd.NA]})
        monkeypatch.setattr(FC, '_PURCHASE_GAP_FILLS', {
            ('Niger', '2018-19'): fills('2018-19', 'a'),
            ('Niger', '2021-22'): fills('2021-22', 'b')})
        assert FC.purchase_gap_inputs(wave='2021-22')['i'].tolist() == ['b']
        assert FC.purchase_gap_inputs()['i'].tolist() == ['a', 'b']
        assert len(FC.purchase_gap_inputs(wave='2014-15')) == 0
        from lsms_library.derivations import call_inputs, framework_records
        rec = framework_records()[KEY]
        assert call_inputs(rec, wave='2018-19')['i'].tolist() == ['a']
        assert call_inputs(rec)['i'].tolist() == ['a', 'b']


# ---------------------------------------------------------------------------
# Real data (cache-gated)
# ---------------------------------------------------------------------------

EHCVM = [('Burkina_Faso', '2018-19'), ('Burkina_Faso', '2021-22'),
         ('Mali', '2018-19'), ('Mali', '2021-22'),
         ('Niger', '2018-19'), ('Niger', '2021-22')]


class _ByCountry(dict):
    """``make(country)``, run when a test first asks for that country and kept.

    A cold build counts against the time limit of the test that asks for it.
    One fixture that builds every country puts them all in the first test's.
    """

    def __init__(self, make):
        super().__init__()
        self._make = make

    def __missing__(self, country):
        self[country] = made = self._make(country)
        return made


@pytest.fixture(scope='module')
def served():
    """``served[country]()``: its food and geography, loaded once for the file."""
    import lsms_library as ll

    def load(country):
        try:
            with warnings.catch_warnings():
                warnings.simplefilter('ignore')
                c = ll.Country(country)
                pair = c.food_acquired(), c._valuation_geo()
        except FileNotFoundError as exc:                 # pragma: no cover
            why = f'{country} food_acquired unavailable: {exc!r}'
            return lambda: pytest.skip(why)
        return lambda: pair
    return _ByCountry(load)


@pytest.mark.requires_s3
@pytest.mark.slow
class TestDelivered:
    @pytest.fixture(scope='class')
    def frames(self, served):
        def value(country):
            fa, geo = served[country]()
            return fa, food_acquired_valued(fa, GAP, geo=geo)
        return _ByCountry(value)

    @pytest.mark.parametrize('country,wave', EHCVM)
    def test_each_round_fills_and_changes_no_reported_amount(self, frames, country, wave):
        fa, valued = frames[country]
        w = (fa.index.get_level_values('t') == wave)
        assert ((valued['ValuationSource'] == GAP).to_numpy() & w).sum() > 0
        e = pd.to_numeric(fa['Expenditure']).to_numpy()
        reported = np.isfinite(e) & (e != 0)
        np.testing.assert_array_equal(valued['Expenditure'].to_numpy()[reported], e[reported])

    def test_niger_local_median_amounts_never_donate(self, frames):
        fa, valued = frames['Niger']
        donor, detail = T._purchase_gap_donors(
            fa, np.ones(len(fa), dtype=bool))
        flagged = fa['Derivation'].astype('string').str.contains(
            LOCAL_MEDIAN, regex=False).fillna(False).to_numpy()
        assert flagged.sum() > 0 and not (donor & flagged).any()
        assert detail['donors_excluded'].get(LOCAL_MEDIAN, 0) == int(flagged.sum())

    def test_niger_categories_are_counted_and_left_na_by_default(self, frames):
        fa, valued = frames['Niger']
        gaps = valued.attrs['valuation_purchase_gaps']['gaps_by_key']
        filled = valued.attrs['valuation_purchase_gaps']['filled_by_key']
        assert gaps.get(LOCAL_MEDIAN, 0) > 0 and gaps.get(COMPUTED, 0) > gaps[LOCAL_MEDIAN]
        assert 0 < filled.get(COMPUTED, 0) <= gaps[COMPUTED]
        default = fa['Expenditure']
        keys = fa['Derivation'].astype('string').fillna('')
        mask = (keys.str.contains(COMPUTED, regex=False)
                & (fa.index.get_level_values('s') == 'purchased')).to_numpy()
        blank = default.isna().to_numpy() & mask
        assert blank.sum() > 0
        assert (valued['ValuationSource'].to_numpy()[blank] != 'reported').all()


class TestFeaturePeriodDegrade:
    """``Feature``'s ``period=`` degrade (GH #851) converts a SLICE with
    ``recall.to_period``, which scales ``Expenditure`` only: the ``Filled_*``
    parts take the same factor, and the record describes the slice."""

    FACTORS = {'19': 2.0, '20': 3.0}

    @pytest.fixture(autouse=True)
    def _to_period(self, monkeypatch):
        F = sys.modules['lsms_library.feature']

        def fake(df, country, period, *, table):
            out = df.copy()
            t = df.index.get_level_values('t').astype(str)
            out['Expenditure'] = df['Expenditure'].to_numpy() * t.map(self.FACTORS).to_numpy()
            out.attrs = dict(df.attrs)
            out.attrs['period'] = {country: {'waves': {
                w: {'factor': f} for w, f in self.FACTORS.items() if w in set(t)}}}
            return out

        monkeypatch.setattr(F, '_to_period', fake)
        return F

    def _frame(self, ran):
        idx = pd.MultiIndex.from_tuples(
            [('19', 'a', 'maize', 'purchased'), ('20', 'a', 'maize', 'purchased')],
            names=['t', 'i', 'j', 's'])
        df = pd.DataFrame({'Expenditure': [10.0, 20.0], 'Filled_v': [4.0, 0.0],
                           'Filled_national': [0.0, 5.0]}, index=idx)
        df.attrs['derivations'] = {'Someland': dict(PRIOR, **({KEY: {'rows': 3}} if ran else {}))}
        return df

    def test_fills_take_expenditures_factor(self, _to_period, monkeypatch):
        monkeypatch.setattr(FC, '_PURCHASE_GAP_FILLS', {
            ('Someland', '19'): pd.DataFrame({'t': ['19']}),
            ('Someland', '20'): pd.DataFrame({'t': ['20', '20']})})
        out = _to_period._convert_convertible_waves(
            self._frame(True), 'Someland', 'food_expenditures', 'week', ['20'])
        assert out['Expenditure'].tolist() == [60.0]
        assert out['Filled_national'].tolist() == [15.0]
        assert out['Filled_v'].tolist() == [0.0]
        assert out.attrs['derivations']['Someland'][KEY]['rows'] == 2
        assert {k: v for k, v in out.attrs['derivations']['Someland'].items() if k != KEY} == PRIOR

    def test_a_call_without_the_rung_carries_no_record(self, _to_period):
        df = self._frame(False).drop(columns=['Filled_v', 'Filled_national'])
        out = _to_period._convert_convertible_waves(
            df, 'Someland', 'food_expenditures', 'week', ['19', '20'])
        assert list(out.columns) == ['Expenditure']
        assert out.attrs['derivations'] == {'Someland': PRIOR}


# Rows filled and amount, per round, at the merge of development 256224438
# (ledger Phase 3, "R11 in both tails"): V2's figures except Burkina Faso
# 2021-22.  There R11's lower tail leaves 2 gaps blank (FCFA 7); and since
# issue 1965 (#2148), 7 fewer rows are gaps and 15 more gaps are served at
# the national rung (measured in aggregate only).  The flagged-donor
# exclusion moves none of the six.
EHCVM_FILLS = {
    ('Burkina_Faso', '2018-19'): (13_595, 8_936_723),
    ('Burkina_Faso', '2021-22'): (22_555, 20_704_006),
    ('Mali', '2018-19'): (21_862, 22_467_251),
    ('Mali', '2021-22'): (13_019, 14_361_141),
    ('Niger', '2018-19'): (23_039, 24_678_122),
    ('Niger', '2021-22'): (18_191, 20_330_972),
}


def _recipients_only(real):
    """Site Q's verdict on the rows with no positive amount only: R11 as it
    stood at cf13ccfb5, before flagged rows stopped donating."""
    def mask(df, *a, **k):
        e = pd.to_numeric(df['Expenditure'], errors='coerce').to_numpy(
            dtype=float, na_value=np.nan)
        return real(df, *a, **k) & ~(np.isfinite(e) & (e > 0))
    return mask


@pytest.mark.requires_s3
@pytest.mark.slow
# nightly: ruling R11 on served data: three full valuation passes for each of five countries
# (about 200 s). Per pull request the rule is pinned on invented rows in TestQuantityRule, and the
# rung itself on served data by the other delivered tests of this file.
@pytest.mark.nightly
class TestQuantityRuleDelivered:
    """Ruling R11 on served data.  Three runs per country: the rule as built,
    the rule on recipients only, and no rule.  Recipients-only against no
    rule isolates the gaps withheld; as built against recipients-only
    isolates the flagged donors."""

    @pytest.fixture(scope='class')
    def runs(self, served):
        import lsms_library.quantity_audit as QA

        def value(country):
            fa, geo = served[country]()
            real = QA.implausible_quantities
            frames = {'ruled': food_acquired_valued(fa, GAP, geo=geo)}
            for name, mask in (('recipients', _recipients_only(real)),
                               ('unruled', lambda df, *a, **k: np.zeros(len(df), dtype=bool))):
                QA.implausible_quantities = mask
                try:
                    frames[name] = food_acquired_valued(fa, GAP, geo=geo)
                finally:
                    QA.implausible_quantities = real
            return fa, frames
        return _ByCountry(value)

    @pytest.mark.parametrize('country,wave', EHCVM)
    def test_the_ehcvm_rounds(self, runs, country, wave):
        fa, frames = runs[country]
        ruled = frames['ruled']
        w = (fa.index.get_level_values('t') == wave)
        filled = (ruled['ValuationSource'] == GAP).to_numpy() & w
        rows, amount = EHCVM_FILLS[(country, wave)]
        assert int(filled.sum()) == rows
        assert float(ruled['Expenditure'].to_numpy()[filled].sum()) == pytest.approx(amount, abs=1)

    @pytest.mark.parametrize('country', ['Burkina_Faso', 'Mali', 'Niger', 'Uganda', 'Malawi'])
    def test_the_gaps_withheld_are_the_fills_lost(self, runs, country):
        _, frames = runs[country]
        ruled, recipients, unruled = frames['ruled'], frames['recipients'], frames['unruled']
        withheld = recipients['valuation_withheld'].notna().to_numpy()
        np.testing.assert_array_equal(withheld, ruled['valuation_withheld'].notna().to_numpy())
        was = (unruled['ValuationSource'] == GAP).to_numpy()
        now = (recipients['ValuationSource'] == GAP).to_numpy()
        assert not (now & ~was).any()
        np.testing.assert_array_equal(was & ~now, withheld & was)
        np.testing.assert_array_equal(recipients['Expenditure'].to_numpy()[now],
                                      unruled['Expenditure'].to_numpy()[now])
        for tail, reason in PURCHASE_GAP_WITHHELD.items():
            rows = (recipients['valuation_withheld'] == reason).fillna(False).to_numpy()
            detail = recipients.attrs['valuation_purchase_gaps'][reason]
            assert detail['priceable'] == int((rows & was).sum())
            assert detail['amount'] == pytest.approx(
                float(unruled['Expenditure'].to_numpy()[rows & was].sum()))

    @pytest.mark.parametrize('country', ['Burkina_Faso', 'Mali', 'Niger', 'Uganda', 'Malawi'])
    def test_no_flagged_row_donates(self, runs, country):
        _, frames = runs[country]
        ruled = frames['ruled'].attrs['valuation_purchase_gaps']
        before = frames['recipients'].attrs['valuation_purchase_gaps']
        assert ruled['donors'] == before['donors'] - ruled['donors_excluded_implausible_quantity']
        assert 'donors_excluded_implausible_quantity' in before
        assert before['donors_excluded_implausible_quantity'] == 0

    @pytest.mark.parametrize('country,rows,amount', [
        ('Uganda', 2, 107_000_000), ('Malawi', 7, 26_067_083)])
    def test_uganda_and_malawi_lose_the_flagged_fills(self, runs, country, rows, amount):
        _, frames = runs[country]
        detail = frames['recipients'].attrs['valuation_purchase_gaps']['quantity_implausibly_high']
        assert detail['priceable'] == rows
        assert detail['amount'] == pytest.approx(amount, abs=1)
        before = (frames['unruled']['ValuationSource'] == GAP).sum()
        assert (frames['recipients']['ValuationSource'] == GAP).sum() == before - rows


@pytest.mark.requires_s3
@pytest.mark.slow
# nightly: two named Burkina Faso bills, on one more whole-country valuation pass. Per pull
# request: a blank bill on a positive quantity is a gap (TestGapSet), the rung fills Burkina Faso
# 2021-22 on served data (TestDelivered), and the two bills are served NA
# (test_gh2054_burkina_panel_amount.py).
@pytest.mark.nightly
def test_bf_2054_bills_are_gaps_the_rung_fills():
    """R6(iii): Burkina 2021-22's two panel last bills coded 9999 (GH #2054)
    are served NA, carry only the #876 key, and the rung fills both (V2:
    both at the District rung)."""
    import lsms_library as ll
    key = 'Burkina_Faso::food_acquired::7day-purchase-at-last-purchase-unit-value'
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        bf = ll.Country('Burkina_Faso')
        try:
            fa = bf.food_acquired(waves=['2021-22'])
            raw = bf.derivation_inputs(key, wave='2021-22').reset_index()
        except FileNotFoundError as exc:                 # pragma: no cover
            pytest.skip(f'Burkina_Faso 2021-22 unavailable: {exc!r}')
        valued = food_acquired_valued(fa, GAP, geo=bf._valuation_geo(waves=['2021-22']))
    hit = raw[pd.to_numeric(raw['s07bq08'], errors='coerce').eq(9999)]
    assert len(hit) == 2
    for _, h in hit.iterrows():
        at = (str(h['t']), str(h['i']), str(h['j']), 'purchased')
        served = fa.xs(at, level=('t', 'i', 'j', 's'))
        assert served['Expenditure'].isna().all()
        assert (served['Derivation'].astype(str) == key).all()
        assert (valued.xs(at, level=('t', 'i', 'j', 's'))['ValuationSource'] == GAP).all()


def _listed(frame):
    """Every country summary in *frame*'s derivations record that lists the
    purchase-gap entry."""
    record = frame.attrs.get('derivations') or {}
    return [c for c, summary in record.items() if KEY in (summary or {})]


@pytest.mark.requires_s3
@pytest.mark.slow
@pytest.mark.parametrize('country,wave', [('Mali', '2017-18'), ('EthiopiaRHS', '2009')])
def test_a_wave_with_no_rows_does_not_list_the_entry(country, wave):
    """Mali 2017-18 and EthiopiaRHS 2009 build no food rows; their 0-row
    frames are served by the proven-empty route, which never reached the
    settle, so the entry used to be listed at rows 0 on a call that did not
    run the rung (PR #2154 review, finding 3).  Default, total-basis and
    assume_cache_fresh calls."""
    import lsms_library as ll
    c = ll.Country(country)
    with warnings.catch_warnings():
        warnings.simplefilter('ignore')
        try:
            frames = [c.food_expenditures(waves=[wave])]
        except FileNotFoundError as exc:                 # pragma: no cover
            pytest.skip(f'{country} {wave} unavailable: {exc!r}')
        frames.append(c.food_expenditures(waves=[wave], basis='total'))
        fresh = ll.Country(country, assume_cache_fresh=True)
        frames.append(fresh.food_expenditures(waves=[wave]))
    for frame in frames:
        assert len(frame) == 0
        assert _listed(frame) == []
