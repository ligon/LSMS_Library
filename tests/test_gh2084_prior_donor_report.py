"""GH #2084: report when a non-purchase is priced from purchases whose amount
is itself an estimate from other households (report only; nothing moves)."""
from __future__ import annotations

import warnings

import numpy as np
import pandas as pd
import pytest

from lsms_library import transformations as tr
from lsms_library.food_audit import valuation_support

PRIOR = "Niger::food_acquired::flagged-purchase-local-median"
OWN = "::food_acquired::7day-purchase-at-last-purchase-unit-value"


def _food(rows):
    cols = ["t", "i", "v", "j", "u", "s", "Quantity", "Expenditure", "Derivation"]
    return pd.DataFrame(rows, columns=cols).set_index(cols[:6])


def buy(hh, v, price, key=None):
    return ("1", hh, v, "rice", "kg", "purchased", 1.0, price, key)


def own(hh, v, q=2.0):
    return ("1", hh, v, "rice", "kg", "produced", q, np.nan, None)


# Cluster A: three purchases, two of them a prior estimate; cluster B: three,
# all prior (the repeated estimate is what lets B's cell reach the threshold);
# cluster C: one ordinary purchase, so its recipient falls to the national cell.
ROWS = [buy("a1", "A", 10., PRIOR), buy("a2", "A", 10., PRIOR), buy("a3", "A", 16.),
        buy("b1", "B", 20., PRIOR), buy("b2", "B", 20., PRIOR),
        buy("b3", "B", 20., PRIOR + "+" + OWN),
        buy("c1", "C", 40., OWN),
        own("ra", "A"), own("rb", "B"), own("rc", "C")]


def _valued(frame, rung="median_price", **kw):
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", tr.ValuationLadderWarning)
        return tr.food_acquired_valued(frame, rung, threshold=3, **kw)


def test_median_cells_holding_prior_estimates_are_counted():
    out = _valued(_food(ROWS))
    rec = out.attrs["valuation_prior_donors"]
    assert rec["provenance"] == "Derivation"
    assert rec["donor_rows"] == 7 and rec["prior_rows"] == 5
    assert rec["prior_by_key"] == {PRIOR: 5}
    med = rec["median_price"]
    assert med["valued"] == 3
    assert med["from_cell_with_prior"] == 3      # A (2 of 3), B (3 of 3), national (5 of 7)
    assert med["all_prior"] == 1                 # B
    assert med["amount_from_cell_with_prior"] == pytest.approx(
        out.Expenditure.iloc[-3:].sum())
    assert out.valuation_price.iloc[-3:].tolist() == [10., 20., 20.]


def test_a_prior_purchase_that_prices_nothing_is_not_counted_in_its_cell():
    # a4 is a prior estimate with no usable unit value (zero quantity): it is
    # outside the price pool, so no donor, and cell A stays 2 prior of 3
    # donors, not 3 of 3.
    a4 = ("1", "a4", "A", "rice", "kg", "purchased", 0.0, 10., PRIOR)
    med = _valued(_food(ROWS + [a4])).attrs["valuation_prior_donors"]["median_price"]
    assert med["from_cell_with_prior"] == 3 and med["all_prior"] == 1


def test_own_price_cells_are_counted():
    rows = [buy("h", "A", 30., PRIOR), buy("h", "A", 10.), own("h", "A"),
            buy("k", "A", 12., PRIOR), own("k", "A"), own("z", "A")]
    rec = _valued(_food(rows), "own_price").attrs["valuation_prior_donors"]
    assert rec["own_price"] == {"valued": 2, "from_cell_with_prior": 2, "all_prior": 1,
                                "amount_from_cell_with_prior": pytest.approx(2 * 20. + 2 * 12.)}
    assert "median_price" not in rec


def test_without_derivation_the_provenance_is_unknown_and_nothing_moves():
    frame = _food(ROWS)
    known = _valued(frame)
    unknown = _valued(frame.drop(columns="Derivation"))
    pd.testing.assert_series_equal(known.Expenditure, unknown.Expenditure)
    rec = unknown.attrs["valuation_prior_donors"]
    assert rec["provenance"] == "unknown"
    assert rec["prior_rows"] is None and rec["prior_by_key"] is None
    assert rec["median_price"] == {"valued": 3, "from_cell_with_prior": None,
                                   "all_prior": None, "amount_from_cell_with_prior": None}


def test_a_purchase_gap_call_alone_carries_no_record():
    out = tr.food_acquired_valued(_food(ROWS), "purchase_gap_median")
    assert "valuation_prior_donors" not in out.attrs


def test_valuation_support_names_the_prior_rows_of_each_cell():
    rows = valuation_support(_food(ROWS), threshold=3).rows
    chosen = rows.loc[rows.ValuationSource.eq("median_price")]
    assert chosen.donor_prior_assignments.tolist() == [2, 3, 5]
    assert chosen.donor_prices.tolist() == [3, 3, 7]
    assert rows.loc[~rows.ValuationSource.eq("median_price"),
                    "donor_prior_assignments"].isna().all()
    blind = valuation_support(_food(ROWS).drop(columns="Derivation"), threshold=3).rows
    assert blind.donor_prior_assignments.isna().all()


def test_food_expenditures_carries_the_record():
    out = tr.food_expenditures_from_acquired(_food(ROWS), basis="total",
                                             valuation="median_price", threshold=3)
    assert out.attrs["valuation_prior_donors"]["median_price"]["all_prior"] == 1
