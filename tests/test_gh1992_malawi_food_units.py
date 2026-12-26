"""IHPS 2013–14 records G05 independently of a usable G04b (#1992)."""
import importlib.util
import runpy
import sys
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from lsms_library import local_tools as lt
from lsms_library import transformations as food
from lsms_library.paths import countries_root


@pytest.fixture
def acquisitions(monkeypatch):
    """Run the actual wave producer with synthetic Module G and cover records."""
    rows = pd.DataFrame({
        "y2_hhid": ["paid", "zero", "missing", "free", "known", "code", "skip", "dup", "dup"],
        "hh_g02": ["Rice"] * 8 + ["Second rice"],
        "hh_g04a": [2., 0., np.nan, 1., 3., 1., 0., np.nan, np.nan],
        "hh_g04b": ["", None, "  ", "", "01", "23", "", "", ""],
        "hh_g05": [10., 20., 30., 0., 12., 4., 0., 7., 9.],
        "hh_g03a": 6., "hh_g03b": "01",
        "hh_g06a": [1.] + [0.] * 8, "hh_g06b": "",
        "hh_g07a": [3.] + [0.] * 8, "hh_g07b": " ",
    })
    cover = rows[["y2_hhid"]].drop_duplicates().assign(region="North")
    inputs = {"HH_MOD_G1_13.dta": rows, "HH_MOD_A_FILT_13.dta": cover}
    mapping = lt.get_categorical_mapping
    # A null join key cannot authorize a factor, even if both sides have one.
    # The household file pads its codes and the published table does not (GH #2398).
    conversions = pd.DataFrame({
        "item_name": ["Rice", "Rice"], "region": ["North", "North"],
        "unit_code": ["1", None], "factor": [1., 99.],
    })
    # The wave's written list (GH #2398): both foods, one with a factor.
    listed = pd.DataFrame({"item": ["Rice", "Second rice"], "factor_item": ["Rice", None],
                           "units": [None, None]}, dtype="string")
    monkeypatch.setattr(pd, "read_csv", lambda path, **kw: (
        listed if str(path).endswith("kg_factor_items.csv") else conversions).copy())

    def labels(tablename, **kwargs):
        # The two food names collide only after the shared reducer runs.
        if tablename == "harmonize_food":
            return {"Rice": "Rice", "Second rice": "Rice"}
        return mapping(tablename=tablename, **kwargs)

    written = {}
    directory = countries_root() / "Malawi" / "2013-14" / "_"
    monkeypatch.chdir(directory)
    monkeypatch.setattr(sys, "path", list(sys.path))
    module = importlib.util.spec_from_file_location("malawi", directory.parents[1] / "_" / "malawi.py")
    malawi = importlib.util.module_from_spec(module)
    monkeypatch.setitem(sys.modules, "malawi", malawi)
    module.loader.exec_module(malawi)
    monkeypatch.setattr(lt, "get_dataframe", lambda path, **kw: inputs[Path(path).name].copy())
    monkeypatch.setattr(lt, "get_categorical_mapping", labels)
    monkeypatch.setattr(lt, "to_parquet", lambda frame, name: written.update({name: frame}))
    runpy.run_path(str(directory / "food_acquired.py"))
    return written["food_acquired.parquet"]


def test_blank_units_keep_source_quantities_and_payments(acquisitions):
    assert acquisitions.index.is_unique
    assert acquisitions.index.names == ["t", "i", "j", "u", "s"]
    assert len(acquisitions) == 9
    assert acquisitions.index.get_level_values("u").notna().all()
    unknown = acquisitions.xs(food.U_UNKNOWN, level="u")
    assert unknown.Quantity_kg.isna().all()
    assert acquisitions.xs("known", level="i").Quantity_kg.tolist() == [3.]
    purchases = unknown.xs("purchased", level="s").droplevel(["t", "j"]).sort_index()
    assert purchases.index.tolist() == ["code", "dup", "free", "missing", "paid", "zero"]
    np.testing.assert_allclose(purchases.Quantity, [1., np.nan, 1., np.nan, 2., 0.])
    np.testing.assert_allclose(purchases.Expenditure, [4., 16., 0., 30., 10., 20.])
    other = unknown.drop("purchased", level="s")
    assert other.Expenditure.isna().all()
    assert other.Quantity.droplevel(["t", "i", "j"]).to_dict() == {"produced": 1., "inkind": 3.}
    bills = food.food_expenditures_from_acquired(acquisitions)
    assert bills.Expenditure.sum() == 92.0


def test_missing_unit_cannot_supply_a_conversion_or_price(acquisitions):
    sources = food.food_kg_factors(acquisitions).KgFactorSource
    assert sources.xs(food.U_UNKNOWN, level="u").eq("none").all()
    for units in ("unitvalue", "kgvalue"):
        with pytest.warns(food.UnpriceableRowsWarning):
            prices = food.food_prices_from_acquired(acquisitions, units=units)
        assert prices.index.get_level_values("i").tolist() == ["known"]
        assert prices.Price.tolist() == [4.0]
