"""GH #1999. Declared exposure and the sources of food-row visit evidence."""
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.recall import ask_shortfall, recall_records


def test_purchase_period_uses_full_acquisition_frame_for_visit_evidence(monkeypatch):
    # A's fourth visit has two nonpurchase values. It counts just once.
    # B's fourth visit has a zero. It supplies no expenditure evidence.
    food = pd.DataFrame(
        [(hh, visit, "purchased", amount)
         for hh, amount in [("A", 40.), ("B", 20.)] for visit in [1, 2, 3]]
        + [("A", 4, "produced", 30.), ("A", 4, "inkind", 10.),
           ("B", 4, "inkind", 0.)],
        columns=["i", "visit", "s", "Expenditure"],
    ).assign(t="2014", v="cluster", j="Rice", u="Kg", Quantity=1.)
    food = food.set_index(["t", "v", "visit", "i", "j", "u", "s"])
    country = ll.Country("Burkina_Faso")

    def aggregate(waves, table, **kwargs):
        assert table == "food_acquired"
        return food.copy()

    monkeypatch.setattr(country, "_aggregate_wave_data", aggregate)
    monkeypatch.setattr(country, "_finalize_result", lambda df, *a, **kw: df)
    monkeypatch.setattr(country, "_relabel_j", lambda df, *a, **kw: df)
    records = recall_records(country.name)
    purchases = food.xs("purchased", level="s", drop_level=False)
    paid, _ = ask_shortfall(purchases, "Expenditure", records)
    assert paid["2014"]["households_short"] == 2
    assert paid["2014"]["understatement"] == pytest.approx(-.25)

    weekly = country.food_expenditures(waves=["2014"], period="week")
    assert weekly.Expenditure.groupby(level="i").sum().to_dict() == {"A": 30., "B": 15.}
    period = weekly.attrs["period"][country.name]
    assert period["shortfall_source"] == "visit"
    meta = period["waves"]["2014"]
    assert meta["n_asks"] == 4 and meta["exposure_days"] == 28
    assert meta["shortfall"] == {
        "households": 2, "households_short": 1, "share_short": .5,
        "understatement": pytest.approx((220 / 4) / (160 / 4 + 60 / 3) - 1),
    }
