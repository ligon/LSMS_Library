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
           "QuantityProduced": "s13q04a", "QuantityInkind": "s13q05a",
           "UnitPurchased": "s13q03b"}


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
    module = runpy.run_path(str(path))

    def serve(raw):
        marks = module["derive_coded_acquisitions"](raw.rename(columns=_SOURCE), 1)
        return module["_food_streams"](read_as_served(raw).reset_index(),
                                       {k: s.to_numpy() for k, s in marks.items()})
    return serve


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
    raw = visits(q, [9998., 10000.], q, q, unit)
    before = raw.copy(deep=True)
    lines = melt(raw)
    pd.testing.assert_frame_equal(raw, before)
    # All three streams survive, including gifts and production for
    # which the quantity code was the only answer (GH #2482).
    assert len(lines) == 6 and lines.Quantity.isna().all()
    assert lines.xs("purchased", level="s").Expenditure.tolist() == [9998., 10000.]
    assert lines.Derivation.notna().sum() == 4
    out = collapse(lines)
    assert len(out) == 3 and out.Quantity.isna().all()
    assert out.Expenditure.dropna().tolist() == [19998.]
    assert out.Derivation.notna().sum() == 2


@pytest.mark.parametrize("dtype", [np.float32, np.float64])
def test_no_tolerance_around_decimal_or_storage_codes(melt, dtype):
    for value in [999.8, 999.9, 999.9000244140625, 9999., 9999.8, 9999.9, 9999.900390625]:
        q = np.nextafter(dtype(value), np.array([-np.inf, np.inf], dtype=dtype))
        lines = melt(visits(q, [1., 1.], q, q))
        np.testing.assert_array_equal(lines.Quantity, np.tile(q, 3))
    lines = melt(visits([0., 999.9], [1., 0.]))
    assert lines.Quantity.iloc[0] == 0. and pd.isna(lines.Quantity.iloc[1])
    assert lines.Expenditure.tolist() == [1., 0.]


def test_zeros_missing_amounts_and_absent_units(melt):
    # GH #2020 ruling (2026-12-18): a coded quantity paid 0 on a recorded unit
    # is kept, as Value with 0, though the code is decoded at the read (GH
    # #1983). GH #2482 retains the double-code line on its original unit.
    lines = melt(visits([9999., 9999.900390625], [0., 99_999_999.]))
    assert len(lines) == 2 and lines.Quantity.isna().all()
    assert lines.Expenditure.iloc[0] == 0. and pd.isna(lines.Expenditure.iloc[1])
    assert lines.index.get_level_values("u").tolist() == ["Value", "Kg"]
    assert lines.Derivation.notna().tolist() == [False, True]
    # The rule needs the unit: a blank quantity paid 0 with no unit is no line.
    assert melt(visits([np.nan], [0.], unit=np.nan)).empty
    unknown = melt(visits([np.nan], [750.], unit=np.nan))
    assert unknown.index.get_level_values("u").isna().all()
    assert unknown.Expenditure.tolist() == [750.]


@pytest.mark.parametrize("unmeasured", [999.9, 999.9000244140625, 9999., 9999.9, 9999.900390625, np.nan])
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


@pytest.mark.parametrize("passage", [1, 2])
@pytest.mark.parametrize("value", [999.8, 999.9, 9999., 9999.8, 9999.9, 99999., 999998., 999999.])
def test_eaci_food_exact_codes_cover_all_amounts_and_payments(passage, value):
    from lsms_library import missing_codes
    file = f"2014-15/Data/EACIALI_p{passage}.dta"
    for code in {value, float(np.float32(value))}:
        neighbors = np.nextafter(code, [-np.inf, np.inf])
        raw = pd.DataFrame({c: [*neighbors, code, np.nan, 0., 99., 999.]
                            for c in ("s13q03a", "s13q03c", "s13q04a", "s13q05a")})
        clean, mask, _ = missing_codes.decode(raw, "Mali", file)
        assert mask.all(axis=1).tolist() == [False, False, True, False, False, False, False]
        expected = raw.copy()
        expected.iloc[2] = np.nan
        pd.testing.assert_frame_equal(clean, expected, check_exact=True)


def test_codes_follow_the_source_item_in_shuffled_passages(monkeypatch):
    """Two raw foods share the same served name. Only one has a coded answer."""
    from lsms_library import local_tools, missing_codes
    path = Path(ll.__file__).parent / "countries/Mali/2014-15/_/mapping.py"
    module = runpy.run_path(str(path))
    data = {}
    wide = []
    for p in (1, 2):
        raw = pd.DataFrame({
            "grappe": [4, 4], "menage": [7, 7], "passage": p,
            "s13q01": ["Arachides décortiquées", "Arachides en coques"], "s13q02": "Oui",
            "s13q03a": [999.9 if p == 1 else 2., np.nan],
            "s13q03b": ["Kg", "Litre"], "s13q03c": [500. if p == 1 else 60., np.nan],
            "s13q04a": [9999. if p == 1 else 1., np.nan], "s13q04b": ["Kg", "Litre"],
            "s13q05a": [np.nan, 999.8 if p == 2 else np.nan], "s13q05b": ["Kg", "Litre"],
        })
        name = f"EACIALI_p{p}.dta"
        data[name] = raw
        df, _, _ = missing_codes.decode(raw, "Mali", f"2014-15/Data/{name}")
        rename = {v: k for k, v in _SOURCE.items()}
        rename.update({"s13q04b": "UnitProduced", "s13q05b": "UnitInkind", "s13q01": "RawFood"})
        keyed = df.rename(columns=rename).assign(
            t="2014-15", v="4", i=module["i"](pd.Series([4, 7])), visit=str(p), j="Arachide")
        wide.append(keyed.set_index(["t", "v", "visit", "i", "j"]))

    def reread(file, *, missing_codes, columns, convert_categoricals):
        assert not missing_codes
        return data[Path(file).name].loc[:, columns].copy()

    monkeypatch.setattr(local_tools, "get_dataframe", reread)
    inputs = module["inputs_coded_acquisitions"]()
    assert len(inputs) == 2 and inputs.index.is_unique
    assert inputs.index.unique("j").tolist() == ["Arachide"]
    assert set(inputs.index.unique("u")) == {"Kg", "Litre"}
    assert inputs.s13q04a.max() == 9999. and inputs.s13q05a.max() == 999.8
    with pytest.raises(ValueError, match="2014-15"):
        module["inputs_coded_acquisitions"]("2017-18")
    shuffled = pd.concat(wide).iloc[::-1]
    lines = module["food_acquired"](shuffled)
    assert len(lines) == 5
    assert lines.Derivation.notna().sum() == 2
    out = collapse(lines)
    assert len(out) == 4
    gift = out.xs("inkind", level="s")
    assert gift.index.unique("u").tolist() == ["Litre"]
    assert gift.Quantity.isna().all() and gift.Expenditure.isna().all()
    assert gift.Derivation.eq(module["_FOOD_CODE_KEY"]).all()
    own = out.xs("produced", level="s")
    assert own.Quantity.tolist() == [1.]
    assert own.Derivation.eq(module["_FOOD_CODE_KEY"]).all()
    assert out.xs("Value", level="u").Expenditure.tolist() == [500.]
    assert food_prices_from_acquired(out, units="unitvalue").Price.tolist() == [30.]
    with pytest.raises(ValueError, match="no matching"):
        module["food_acquired"](shuffled.iloc[1:])
    with pytest.raises(ValueError):
        module["food_acquired"](pd.concat([shuffled, shuffled.iloc[[0]]]))
