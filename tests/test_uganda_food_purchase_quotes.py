"""Uganda Section 15B purchase prices, independent of the in-kind quote (#2014)."""
import importlib.util
from pathlib import Path
import runpy
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools
from lsms_library.transformations import food_prices_from_acquired


UGANDA = Path(__file__).resolve().parents[1] / "lsms_library/countries/Uganda"


def _wave(monkeypatch, wave, raw):
    """Run the released field mapping and both reader stages on a small fixture."""
    spec = importlib.util.spec_from_file_location("uganda", UGANDA / "_/uganda.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(sys.modules, "uganda", module)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.setattr(module, "get_dataframe", lambda *a, **kw: raw.copy())
    monkeypatch.setattr(module, "harmonized_food_labels", lambda: {101: "Rice"})
    monkeypatch.setattr(module, "harmonized_unit_labels", lambda: {1: "Kg"})
    monkeypatch.setattr(local_tools, "to_parquet", lambda *a, **kw: None)
    monkeypatch.chdir(UGANDA / wave / "_")
    scope = runpy.run_path("food_acquired.py")
    return scope["d"], scope["df"]


@pytest.mark.parametrize("wave", ["2018-19", "2019-20"])
def test_split_quotes_only_use_purchases(monkeypatch, wave):
    raw = pd.DataFrame({
        "hhid": ["home", "away", "both", "neither"],
        "CEB01": 101, "CEB03C": 1,
        "CEB06": [1, np.nan, 1, 1], "CEB07": [10, np.nan, 10, 10],
        "CEB08": [np.nan, 2, 2, np.nan], "CEB09": [np.nan, 40, 40, np.nan],
        "CEB10": 2, "CEB11": 16, "CEB012": 1, "CEB013": 90,
        "CEB14a": [10, np.nan, 10, np.nan],
        "CEB14b": [np.nan, 20, 20, np.nan],
        "CEB14c": 90, "CEB15": 8,
    })
    wide, food = _wave(monkeypatch, wave, raw)
    assert wide["market_own"].eq(90).all()  # historical alias remains accessible
    paid = food.xs("purchased", level="s").reset_index().set_index("i")
    assert paid["Expenditure"].to_dict() == {"home": 10, "away": 40, "both": 50, "neither": 10}
    assert paid["Quantity"].to_dict() == {"home": 1, "away": 2, "both": 3, "neither": 1}
    assert paid["Price"].dropna().to_dict() == {"home": 10, "away": 20, "both": 15}
    assert pd.isna(paid.loc["neither", "Price"])
    assert food.xs("produced", level="s")["Price"].eq(8).all()
    gifts = food.xs("inkind", level="s")
    assert gifts["Expenditure"].eq(90).all() and gifts["Price"].isna().all()
    quotes = food_prices_from_acquired(food, units="unitprice")
    assert "neither" not in quotes.xs("purchased", level="s").index.get_level_values("i")


def test_single_market_field_is_authoritative(monkeypatch):
    raw = pd.DataFrame([{
        "HHID": "single", "itmcd": 101, "untcd": 1,
        "h15bq4": 1, "h15bq5": 10, "h15bq6": 2, "h15bq7": 40,
        "h15bq8": 2, "h15bq9": 16, "h15bq10": 1, "h15bq11": 90,
        "h15bq12": 19, "h15bq13": 8,
    }])
    _, food = _wave(monkeypatch, "2015-16", raw)
    assert food.xs("purchased", level="s")["Price"].item() == 19
    assert food.xs("produced", level="s")["Price"].item() == 8
