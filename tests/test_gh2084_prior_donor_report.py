"""GH #2084, rulings Q-2084 (maintainer, 2026-12-20): the non-purchase rungs
(``median_price``, ``own_price``) withhold as donors the purchases the
purchase-gap rung withholds, both halves of its donor rule: (b) an amount
estimated from other households, a suspect lot or a withheld value
(``_purchase_gap_donors``), and the full rule, a purchase whose quantity Site
Q flags in either tail (R11's donor exclusion).
``attrs['valuation_prior_donors']`` counts what was withheld."""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as tr
from lsms_library.food_audit import valuation_support

PRIOR = "Niger::food_acquired::flagged-purchase-local-median"
OWN = "::food_acquired::7day-purchase-at-last-purchase-unit-value"
SUSPECT = "Niger::food_acquired::computed-last-purchase-quantity"


def _food(rows):
    cols = ["t", "i", "v", "j", "u", "s", "Quantity", "Expenditure", "Derivation"]
    return pd.DataFrame(rows, columns=cols).set_index(cols[:6])


def buy(hh, v, price, key=None):
    return ("1", hh, v, "rice", "kg", "purchased", 1.0, price, key)


def own(hh, v, q=2.0):
    return ("1", hh, v, "rice", "kg", "produced", q, np.nan, None)


# Cluster A: three purchases, two of them a prior estimate; cluster B: three,
# all prior (the repeated estimate is what let B's cell reach the threshold);
# cluster C: one purchase whose key is the household's own evidence.  Of the
# seven purchases, a3 (16) and c1 (40) donate; the national median is 28.
ROWS = [buy("a1", "A", 10., PRIOR), buy("a2", "A", 10., PRIOR), buy("a3", "A", 16.),
        buy("b1", "B", 20., PRIOR), buy("b2", "B", 20., PRIOR),
        buy("b3", "B", 20., PRIOR + "+" + OWN),
        buy("c1", "C", 40., OWN),
        own("ra", "A"), own("rb", "B"), own("rc", "C")]


def _valued(frame, rung="median_price", **kw):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", tr.ValuationLadderWarning)
        return tr.food_acquired_valued(frame, rung, threshold=3, **kw)


def _recipients(out):
    return out.valuation_price.iloc[-3:].tolist()


def test_median_price_withholds_estimated_purchases():
    out = _valued(_food(ROWS))
    # Without the five estimates no cluster reaches 3 donors, and the
    # national fallback is the median of the two that donate.
    assert _recipients(out) == [28., 28., 28.]
    rec = out.attrs["valuation_prior_donors"]
    assert rec["provenance"] == "Derivation"
    assert rec["donor_rows"] == 2 and rec["withheld_rows"] == 5
    assert rec["withheld_by_key"] == {PRIOR: 5}
    assert rec["donors_excluded_implausible_quantity"] == 0
    assert rec["median_price"] == {
        "valued": 3, "from_cell_with_withheld": 3,
        "amount_from_cell_with_withheld": pytest.approx(3 * 2 * 28.)}


def test_withholding_is_dropping_the_estimates_from_the_pool():
    frame = _food(ROWS)
    kept = frame[~frame.Derivation.fillna("").str.contains(PRIOR, regex=False).to_numpy()]
    full, dropped = _valued(frame), _valued(kept)
    assert _recipients(full) == _recipients(dropped)
    assert full.Expenditure.iloc[-3:].tolist() == dropped.Expenditure.iloc[-3:].tolist()


def test_the_predicate_is_the_purchase_gap_rungs():
    # A suspect lot is withheld too; the household's own evidence and a key
    # the map does not list donate (as in the purchase-gap rung).
    rows = [buy("a1", "A", 10., SUSPECT), buy("a2", "A", 12., OWN),
            buy("a3", "A", 14., "Niger::food_acquired::not-a-listed-key"),
            buy("a4", "A", 16.), own("r", "A")]
    frame = _food(rows)
    pool = np.ones(len(frame), dtype=bool)
    pool[-1] = False
    donors, _ = tr._purchase_gap_donors(frame, pool)
    assert donors.tolist() == [False, True, True, True, False]
    out = _valued(frame)
    assert out.valuation_price.iloc[-1] == 14.
    assert out.attrs["valuation_prior_donors"]["withheld_by_key"] == {SUSPECT: 1}


def test_a_prior_purchase_that_prices_nothing_is_not_counted_in_its_cell():
    # a4 is a prior estimate with no usable unit value (zero quantity): it is
    # outside the price pool, so it is neither a donor nor withheld.
    a4 = ("1", "a4", "A", "rice", "kg", "purchased", 0.0, 10., PRIOR)
    rec = _valued(_food(ROWS + [a4])).attrs["valuation_prior_donors"]
    assert rec["withheld_rows"] == 5
    assert rec["median_price"]["from_cell_with_withheld"] == 3


def test_own_price_withholds_the_households_estimated_purchase():
    rows = [buy("h", "A", 30., PRIOR), buy("h", "A", 10.), own("h", "A"),
            buy("k", "A", 12., PRIOR), own("k", "A"), own("z", "A"),
            buy("m", "A", 15.), own("m", "A")]
    out = _valued(_food(rows), "own_price")
    # h is priced from its own reported purchase alone (10, not the pooled
    # (30 + 10) / 2 = 20); k's only purchase is an estimate, so own_price
    # leaves k unvalued; m, which withholds nothing, is priced as before.
    recipients = [2, 4, 5, 7]
    assert out.valuation_price.iloc[[2, 7]].tolist() == [10., 15.]
    assert out.valuation_price.iloc[[4, 5]].isna().all()
    assert out.ValuationSource.iloc[recipients].tolist() == [
        "own_price", "none", "none", "own_price"]
    rec = out.attrs["valuation_prior_donors"]
    assert rec["donor_rows"] == 2 and rec["withheld_rows"] == 2
    assert rec["own_price"] == {"valued": 2, "from_cell_with_withheld": 1,
                                "amount_from_cell_with_withheld": pytest.approx(2 * 10.)}
    assert "median_price" not in rec


def test_without_derivation_the_derivation_half_withholds_nothing():
    unknown = _valued(_food(ROWS).drop(columns="Derivation"))
    # Every purchase donates (Site Q cannot judge a cell this small): A's
    # cell (10, 10, 16), B's (20, 20, 20), and C falls to the national
    # median of all seven.
    assert _recipients(unknown) == [10., 20., 20.]
    rec = unknown.attrs["valuation_prior_donors"]
    assert rec["provenance"] == "unknown" and rec["donor_rows"] == 7
    assert rec["withheld_rows"] == 0 and rec["withheld_by_key"] is None
    assert rec["donors_excluded_implausible_quantity"] == 0
    assert rec["median_price"] == {"valued": 3, "from_cell_with_withheld": 0,
                                   "amount_from_cell_with_withheld": 0.0}


def test_a_purchase_gap_call_alone_carries_no_record():
    out = tr.food_acquired_valued(_food(ROWS), "purchase_gap_median")
    assert "valuation_prior_donors" not in out.attrs


def test_valuation_support_names_the_withheld_rows_of_each_cell():
    rows = valuation_support(_food(ROWS), threshold=3).rows
    chosen = rows.loc[rows.ValuationSource.eq("median_price")]
    assert chosen.donor_prior_assignments.tolist() == [5, 5, 5]
    assert chosen.donor_prices.tolist() == [2, 2, 2]
    assert rows.loc[~rows.ValuationSource.eq("median_price"),
                    "donor_prior_assignments"].isna().all()
    blind = valuation_support(_food(ROWS).drop(columns="Derivation"), threshold=3).rows
    chosen = blind.ValuationSource.eq("median_price")
    assert blind.loc[chosen, "donor_prior_assignments"].tolist() == [0, 0, 0]
    assert blind.loc[~chosen, "donor_prior_assignments"].isna().all()


def test_food_expenditures_carries_the_record():
    out = tr.food_expenditures_from_acquired(_food(ROWS), basis="total",
                                             valuation="median_price", threshold=3)
    rec = out.attrs["valuation_prior_donors"]
    assert rec["withheld_rows"] == 5 and rec["median_price"]["valued"] == 3


# ---------------------------------------------------------------------------
# The full donor rule (ruling Q-2084, 2026-12-20): a purchase whose quantity
# Site Q flags does not donate to median_price or own_price either.
# ---------------------------------------------------------------------------

def _site_q_cell(n=40):
    """*n* rice purchases at 10 a kg in clusters c0-c3: Site Q judges the
    (t, u, j) cell (at least 30 positive rows) and names a quantity above
    300 kg (100 x its p90 of 3 kg) or below 0.01 kg (100 x below its p10)."""
    return [("1", f"q{k}", f"c{k % 4}", "rice", "kg", "purchased",
             float(1 + k % 3), float(10 * (1 + k % 3)), None) for k in range(n)]


def _flagged(q, amount, key=None):
    # Cluster V: two ordinary purchases (20 and 22 a kg), one whose quantity
    # Site Q flags, and a produced row to value.
    return [("1", "vb1", "V", "rice", "kg", "purchased", 1.0, 20., None),
            ("1", "vb2", "V", "rice", "kg", "purchased", 1.0, 22., None),
            ("1", "odd", "V", "rice", "kg", "purchased", q, amount, key),
            own("want", "V")]


@pytest.mark.parametrize("tail,q,amount,with_it", [("high", 10_000., 1_000., 20.),
                                                    ("low", 0.001, 5., 22.)])
def test_a_purchase_site_q_flags_does_not_donate(tail, q, amount, with_it):
    frame = _food(_site_q_cell() + _flagged(q, amount))
    from lsms_library.quantity_audit import implausible_quantities
    named = {t: frame.index.get_level_values("i")[
        implausible_quantities(frame, "Quantity", table="food_acquired", tail=t)].tolist()
        for t in ("high", "low")}
    assert named[tail] == ["odd"] and sum(map(len, named.values())) == 1
    out = _valued(frame)
    # With "odd", V's cell has three donors and its median is ``with_it``;
    # without it V has two, and the national median of the rest is 10.
    want = out.xs("want", level="i")
    assert want.valuation_price.iloc[0] == 10. != with_it
    rec = out.attrs["valuation_prior_donors"]
    assert rec["provenance"] == "Derivation" and rec["withheld_by_key"] == {}
    assert rec["withheld_rows"] == 1 and rec["donors_excluded_implausible_quantity"] == 1
    assert rec["donor_rows"] == 42
    assert rec["median_price"]["from_cell_with_withheld"] == 1
    # The flagged purchase keeps its own amount.
    assert out.xs("odd", level="i").ValuationSource.iloc[0] == "reported"


def test_the_site_q_half_holds_without_a_derivation_column():
    frame = _food(_site_q_cell() + _flagged(10_000., 1_000.)).drop(columns="Derivation")
    out = _valued(frame)
    assert out.xs("want", level="i").valuation_price.iloc[0] == 10.
    rec = out.attrs["valuation_prior_donors"]
    assert rec["provenance"] == "unknown" and rec["withheld_by_key"] is None
    assert rec["withheld_rows"] == rec["donors_excluded_implausible_quantity"] == 1


def test_a_purchase_withheld_on_both_counts_is_counted_once():
    # An estimate whose quantity Site Q also flags is withheld by the
    # Derivation half and counted there, as the purchase-gap rung counts it.
    frame = _food(_site_q_cell() + _flagged(10_000., 1_000., PRIOR))
    rec = _valued(frame).attrs["valuation_prior_donors"]
    assert rec["withheld_rows"] == 1 and rec["withheld_by_key"] == {PRIOR: 1}
    assert rec["donors_excluded_implausible_quantity"] == 0


def test_own_price_withholds_a_purchase_site_q_flags():
    rows = _site_q_cell() + [("1", "h", "V", "rice", "kg", "purchased", 10_000., 1_000., None),
                             own("h", "V"),
                             ("1", "m", "V", "rice", "kg", "purchased", 1.0, 15., None),
                             own("m", "V")]
    out = _valued(_food(rows), "own_price")
    # h's only purchase is withheld, so own_price leaves h unvalued; m is
    # priced from its own purchase.
    produced = out.xs("produced", level="s")
    assert produced.xs("m", level="i").valuation_price.iloc[0] == 15.
    assert produced.xs("h", level="i").ValuationSource.iloc[0] == "none"
    rec = out.attrs["valuation_prior_donors"]
    assert rec["donors_excluded_implausible_quantity"] == 1
    assert rec["own_price"] == {"valued": 1, "from_cell_with_withheld": 0,
                                "amount_from_cell_with_withheld": 0.0}


def test_the_count_is_the_purchase_gap_rungs():
    # Same predicate, same accounting: with a purchase gap in the frame, the
    # two records count the same flagged donor.
    gap = ("1", "g", "V", "rice", "kg", "purchased", 1.0, np.nan, None)
    frame = _food(_site_q_cell() + _flagged(10_000., 1_000.) + [gap])
    out = _valued(frame, ("purchase_gap_median", "median_price"))
    assert (out.attrs["valuation_purchase_gaps"]["donors_excluded_implausible_quantity"]
            == out.attrs["valuation_prior_donors"]["donors_excluded_implausible_quantity"]
            == 1)


def test_valuation_support_counts_a_site_q_withheld_purchase():
    frame = _food(_site_q_cell() + _flagged(10_000., 1_000.))
    rows = valuation_support(frame, threshold=3).rows
    want = rows.xs("want", level="i")
    assert want.ValuationSource.iloc[0] == "median_price"
    assert want.donor_prior_assignments.iloc[0] == 1
