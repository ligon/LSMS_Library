"""Run the Uganda food wave scripts on invented CEB answers (GH #1990)."""

import importlib.util
from pathlib import Path
import runpy
import sys

import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, local_tools
from lsms_library.transformations import (
    U_UNKNOWN,
    food_expenditures_from_acquired,
    food_kg_factors,
    food_prices_from_acquired,
    food_quantities_from_acquired,
)

UGANDA = Path(__file__).resolve().parents[1] / "lsms_library/countries/Uganda"


def _read(monkeypatch, wave, rows):
    """Use the real unit catalog and source bindings without any survey IO."""
    path = UGANDA / "_" / "uganda.py"
    spec = importlib.util.spec_from_file_location("uganda", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setitem(sys.modules, "uganda", module)
    monkeypatch.setattr(sys, "path", sys.path.copy())
    monkeypatch.chdir(UGANDA / wave / "_")
    columns = [
        "CEB06", "CEB07", "CEB08", "CEB09", "CEB10", "CEB11", "CEB012",
        "CEB013", "CEB14a", "CEB14b", "CEB14c", "CEB15",
    ]
    raw = pd.DataFrame(rows).reindex(columns=["hhid", "CEB01", "CEB03C", *columns])
    monkeypatch.setattr(module, "get_dataframe", lambda *args, **kwargs: raw.copy())
    writes = []
    monkeypatch.setattr(local_tools, "to_parquet", lambda df, name: writes.append(df))
    runpy.run_path("food_acquired.py")
    assert len(writes) == 1
    return writes[0]


@pytest.mark.parametrize("wave", ["2018-19", "2019-20"])
def test_chicken_sizes_keep_away_only_and_combined_purchases(monkeypatch, wave):
    rows = [
        dict(hhid="a", CEB01=1211, CEB03C=996, CEB08=1, CEB09=15, CEB14b=15),
        dict(hhid="b", CEB01=1212, CEB03C=997.0, CEB06=1, CEB07=8,
             CEB08=2, CEB09=16, CEB14a=8, CEB14b=8),
        dict(hhid="c", CEB01=1214, CEB03C="998.0", CEB10=1, CEB11=4,
             CEB012=2, CEB013=12, CEB15=4),
    ]
    got = _read(monkeypatch, wave, rows)
    assert len(got) == 4
    assert set(got.index.get_level_values("u")) == {
        "Chicken Whole (Big)", "Chicken Whole (Medium)", "Chicken Whole (Small)"
    }
    for unit, source, q, amount, price in [
        ("Chicken Whole (Big)", "purchased", 1, 15, 15),
        ("Chicken Whole (Medium)", "purchased", 3, 24, 8),
        ("Chicken Whole (Small)", "produced", 1, 4, 4),
        ("Chicken Whole (Small)", "inkind", 2, 12, np.nan),
    ]:
        row = got.xs((unit, source), level=("u", "s"))
        assert row.Quantity.item() == q and row.Expenditure.item() == amount
        np.testing.assert_equal(row.Price.item(), price)
    assert food_expenditures_from_acquired(got).Expenditure.sum() == 39
    assert food_expenditures_from_acquired(got, basis="total").Expenditure.sum() == 55
    assert food_kg_factors(got).kg_per_unit.isna().all()


def test_oil_sachets_keep_distinct_volumes(monkeypatch):
    rows = [dict(hhid=str(k), CEB01=1271, CEB03C=code, CEB06=2, CEB07=10)
            for k, code in enumerate([800, "801", 802.0])]
    got = _read(monkeypatch, "2019-20", rows)
    assert got.Quantity.tolist() == [2, 2, 2]
    factors = food_kg_factors(got)
    for ml in (25, 50, 100):
        row = factors.xs(f"Sachet ({ml} ml)", level="u")
        assert row.KgFactorSource.item() == "metric"
        assert row.kg_per_unit.item() == ml / 1000
    assert food_kg_factors(got, volume_as_mass=False).kg_per_unit.isna().all()


def test_only_whole_birds_decline_inferred_kg(monkeypatch):
    # Enough priced reports and a real kg control to exercise inference.
    rows = [
        dict(hhid=f"{code}-{k}", CEB01=item, CEB03C=code, CEB06=1, CEB07=price)
        for item in (1211, 1212, 1213, 1214)
        for k in range(8)
        for code, price in [(1, 100), (85, 200), (996, 350), (997, 500), (998, 250)]
    ]
    got = _read(monkeypatch, "2019-20", rows)
    cells = Country("Uganda", preload_panel_ids=False)._no_kg_factor_cells()
    units = got.index.get_level_values("u")
    birds = units.str.startswith("Chicken Whole")
    assert birds.sum() == 96
    assert len(cells) == 12
    assert set(cells) == set(zip(got.index.get_level_values("j")[birds], units[birds]))
    control = food_kg_factors(got)
    assert control.loc[birds, "kg_per_unit"].notna().all()
    guarded = food_kg_factors(got, no_kg=cells)
    assert guarded.loc[birds, "kg_per_unit"].isna().all()
    assert guarded.loc[birds, "KgFactorSource"].eq("none").all()
    assert guarded.attrs["kg_factor_declared_none"]["rows_refused"] == 96
    pd.testing.assert_series_equal(guarded.loc[~birds, "kg_per_unit"],
                                   control.loc[~birds, "kg_per_unit"])
    qty = food_quantities_from_acquired(got, no_kg=cells)
    native = qty.index.get_level_values("u").str.startswith("Chicken Whole")
    assert native.sum() == 96 and qty.loc[native, "Quantity"].eq(1).all()

    # A direct survey weight would still take precedence over the declaration.
    measured = got.assign(Quantity_kg=np.where(birds, 1.7, np.nan))
    direct = food_kg_factors(measured, no_kg=cells)
    assert direct.loc[birds, "KgFactorSource"].eq("survey_kg").all()
    assert direct.loc[birds, "kg_per_unit"].eq(1.7).all()


@pytest.mark.parametrize("wave", ["2018-19", "2019-20"])
def test_unresolved_999_and_missing_units_keep_each_source_separate(monkeypatch, wave):
    rows = [dict(hhid=str(k), CEB01=129, CEB03C=code, CEB06=2, CEB07=40,
                 CEB14a=20, CEB10=0, CEB11=7, CEB15=90, CEB013=8)
            for k, code in enumerate([999.0, "999", None, 0])]
    got = _read(monkeypatch, wave, rows)
    assert len(got) == 12
    paid = got.xs(U_UNKNOWN, level="u")
    assert len(paid) == 4 and set(paid.index.get_level_values("s")) == {"purchased"}
    assert paid.Quantity.eq(2).all() and paid.Expenditure.eq(40).all()
    assert paid.Price.eq(20).all()
    value = got.xs("Value", level="u")
    assert value.Quantity.equals(value.Expenditure) and value.Price.isna().all()
    assert value.xs("produced", level="s").Expenditure.eq(7).all()
    assert value.xs("inkind", level="s").Expenditure.eq(8).all()


def test_unresolved_999_cannot_acquire_a_price_ratio_kg_factor(monkeypatch):
    rows = [dict(hhid=f"{code}-{k}", CEB01=129, CEB03C=code, CEB06=2, CEB07=amount)
            for k in range(20) for code, amount in [(1, 200), (85, 600), (999, 400)]]
    got = _read(monkeypatch, "2019-20", rows)
    factors = food_kg_factors(got)
    unknown = factors.xs(U_UNKNOWN, level="u")
    assert len(unknown) == 20 and unknown.kg_per_unit.isna().all()
    assert unknown.KgFactorSource.eq("none").all()
    assert factors.xs("Number of Units (General)", level="u").kg_per_unit.eq(3).all()
    native = food_prices_from_acquired(got, units="unitvalue")
    assert U_UNKNOWN not in native.index.get_level_values("u")
    assert food_expenditures_from_acquired(got).Expenditure.sum() == 20 * 1200
