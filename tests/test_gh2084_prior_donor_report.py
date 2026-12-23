"""GH #2084, ruling Q-2084 (b) (maintainer, 2026-12-20): the non-purchase
rungs (``median_price``, ``own_price``) withhold as donors the purchases the
purchase-gap rung withholds (``_purchase_gap_donors``), so no non-purchase is
priced from an amount estimated from other households, a suspect lot or a
withheld value; ``attrs['valuation_prior_donors']`` counts what was withheld."""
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


def test_without_derivation_the_provenance_is_unknown_and_nothing_is_withheld():
    unknown = _valued(_food(ROWS).drop(columns="Derivation"))
    # Every purchase donates: A's cell (10, 10, 16), B's (20, 20, 20), and C
    # falls to the national median of all seven.
    assert _recipients(unknown) == [10., 20., 20.]
    rec = unknown.attrs["valuation_prior_donors"]
    assert rec["provenance"] == "unknown" and rec["donor_rows"] == 7
    assert rec["withheld_rows"] is None and rec["withheld_by_key"] is None
    assert rec["median_price"] == {"valued": 3, "from_cell_with_withheld": None,
                                   "amount_from_cell_with_withheld": None}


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
    assert blind.donor_prior_assignments.isna().all()


def test_food_expenditures_carries_the_record():
    out = tr.food_expenditures_from_acquired(_food(ROWS), basis="total",
                                             valuation="median_price", threshold=3)
    rec = out.attrs["valuation_prior_donors"]
    assert rec["withheld_rows"] == 5 and rec["median_price"]["valued"] == 3
