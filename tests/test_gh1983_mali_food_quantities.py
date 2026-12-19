"""Mali EACI section 13 records, invented at the two-passage grain."""
from pathlib import Path
import runpy

import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library._food_iu import annotate_food
from lsms_library.country import _normalize_dataframe_index
from lsms_library.transformations import (
    food_expenditures_from_acquired, food_kg_factors, food_prices_from_acquired,
    food_quantities_from_acquired,
)


_SOURCE = {"QuantityPurchased": "s13q03a", "ExpenditurePurchased": "s13q03c",
           "QuantityProduced": "s13q04a", "QuantityInkind": "s13q05a"}


def read_as_served(wide):
    """The wide frame as get_dataframe hands it to the hook: the exact codes
    of Mali/_/missing_codes.yml decoded at the read (GH #1983)."""
    from lsms_library import missing_codes
    out, _, _ = missing_codes.decode(wide.rename(columns=_SOURCE), "Mali",
                                     "2014-15/Data/EACIALI_p1.dta")
    return out.rename(columns={v: k for k, v in _SOURCE.items()})


@pytest.fixture(scope="module")
def melt():
    path = Path(ll.__file__).parent / "countries/Mali/2014-15/_/mapping.py"
    hook = runpy.run_path(str(path))["food_acquired"]
    return lambda raw: hook(read_as_served(raw))


def visits(q, cash, own=0., gifts=0., unit="Kg"):
    return pd.DataFrame({
        "t": "2014-15", "v": "cluster", "visit": range(1, len(q) + 1),
        "i": "holding", "j": "Rice",
        "QuantityPurchased": q, "UnitPurchased": unit, "ExpenditurePurchased": cash,
        "QuantityProduced": own, "UnitProduced": unit,
        "QuantityInkind": gifts, "UnitInkind": unit,
    }).set_index(["t", "v", "visit", "i", "j"])


def collapse(lines):
    return _normalize_dataframe_index(
        lines, {"index": "(t, v, i, j, u, s)"}, "2014-15",
        table_name="food_acquired", country="Mali")


@pytest.mark.parametrize("dtype", ["float32", "float64", "Float64", "object"])
@pytest.mark.parametrize("unit", ["Kg", 1])
def test_exact_codes_all_sources_keep_cash_and_raw_input(melt, dtype, unit):
    q = pd.array([9999., 9999.9], dtype=dtype)
    raw = visits(q, [9999., 9999.9], q, q, unit)
    before = raw.copy(deep=True)
    lines = melt(raw)
    pd.testing.assert_frame_equal(raw, before)
    # GH #1983: the codes are missing at the read, so a coded own-production
    # or gift line with no amount is no longer eligible.  The paid lines stay.
    assert len(lines) == 2
    assert lines.Quantity.isna().all()
    assert lines.xs("purchased", level="s").Expenditure.tolist() == [9999., 9999.9]
    out = collapse(lines)
    assert len(out) == 1 and out.Quantity.isna().all()
    assert out.Expenditure.dropna().tolist() == [19998.9]


@pytest.mark.parametrize("dtype", [np.float32, np.float64])
def test_no_tolerance_around_decimal_or_storage_codes(melt, dtype):
    for value in [9999., 9999.9, 9999.900390625]:
        q = np.nextafter(dtype(value), np.array([-np.inf, np.inf], dtype=dtype))
        lines = melt(visits(q, [1., 1.], q, q))
        np.testing.assert_array_equal(lines.Quantity, np.tile(q, 3))
    lines = melt(visits([0., 999.9], [1., 0.]))
    assert lines.Quantity.tolist() == [0., 999.9]
    assert lines.Expenditure.tolist() == [1., 0.]


def test_zeros_missing_amounts_and_absent_units(melt):
    # GH #2020 ruling (2026-12-18): a coded quantity paid 0 on a recorded unit
    # is kept, as Value with 0, though the code is decoded at the read (GH
    # #1983).  A coded quantity with a coded bill carries nothing and is no
    # longer a line (it was kept, empty, as Kg before the decode).
    lines = melt(visits([9999., 9999.900390625], [0., 99_999_999.]))
    assert len(lines) == 1 and lines.Quantity.isna().all()
    assert lines.Expenditure.tolist() == [0.]
    assert lines.index.get_level_values("u").tolist() == ["Value"]
    # The rule needs the unit: a blank quantity paid 0 with no unit is no line.
    assert melt(visits([np.nan], [0.], unit=np.nan)).empty
    unknown = melt(visits([np.nan], [750.], unit=np.nan))
    assert unknown.index.get_level_values("u").isna().all()
    assert unknown.Expenditure.tolist() == [750.]


@pytest.mark.parametrize("unmeasured", [9999., 9999.9, 9999.900390625, np.nan])
def test_mixed_visits_preserve_only_the_paired_price(melt, unmeasured):
    # Paid visit with no quantity plus a measured visit at 30 per kg.
    raw = visits([unmeasured, 2.], [500., 60.], [9999., 1.], [4., 9999.9])
    out = collapse(melt(raw))
    assert len(out) == 4
    money = out.xs("Value", level="u")
    assert money.Quantity.isna().all() and money.Expenditure.tolist() == [500.]
    kg = out.xs("Kg", level="u").reset_index().set_index("s")
    assert kg.Quantity.to_dict() == {"purchased": 2., "produced": 1., "inkind": 4.}
    assert kg.at["purchased", "Expenditure"] == 60.
    assert food_expenditures_from_acquired(out).Expenditure.tolist() == [560.]
    for valuation in ("own_price", "median_price"):
        amounts = food_expenditures_from_acquired(out, basis="total", valuation=valuation)
        assert amounts.Expenditure.sum() == pytest.approx(710.)
    for units in ("unitvalue", "kgvalue"):
        assert food_prices_from_acquired(out, units=units).Price.tolist() == [30.]
    for units in ("units", "kgs"):
        assert sorted(food_quantities_from_acquired(out, units=units).Quantity) == [1., 2., 4.]


def test_currency_cannot_supply_a_missing_price_or_mass(melt):
    out = collapse(melt(visits([9999., 2.], [500., 99_999_999.], [1., 9999.])))
    for valuation in ("own_price", "median_price"):
        amounts = food_expenditures_from_acquired(out, basis="total", valuation=valuation)
        assert amounts.Expenditure.tolist() == [500.]
    for units in ("unitvalue", "kgvalue"):
        assert food_prices_from_acquired(out, units=units).empty
    assert food_kg_factors(out).xs("Value", level="u").kg_per_unit.isna().all()
    assert annotate_food(out).xs("Value", level="u").Quantity_iu.isna().all()
    out.attrs["country"] = "Mali"
    fit = ll.Metrology.capeau_dercon(out, unit="kg")
    assert fit.manifest["options"]["observations"] == 0
    # The measured Kg row has an explicit unsupported price.
    assert fit.prices().price_status.tolist() == ["unsupported"]
    assert fit.prices().price.isna().all()
    assert "Value" not in fit.conversions().u.tolist()


def test_quantity_rule_invalidates_wave_and_country_food_cache(monkeypatch):
    from lsms_library import country

    def hashes():
        mali = ll.Country("Mali")
        return (mali["2014-15"]._input_hash("food_acquired"),
                mali._table_cache_hash("food_acquired", mali.waves),
                mali["2018-19"]._input_hash("food_acquired"))

    before = hashes()
    original = country.cached_file_hash

    def changed(path):
        if Path(path).parts[-4:] == ("Mali", "2014-15", "_", "mapping.py"):
            return "changed-EACI-quantity-rule"
        return original(path)

    monkeypatch.setattr(country, "cached_file_hash", changed)
    after = hashes()
    assert all(before) and all(after)
    assert before[0] != after[0] and before[1] != after[1]
    assert before[2] == after[2]
