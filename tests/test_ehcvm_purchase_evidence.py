"""Which Section 7B lines can explain a served amount or price? GH #2087, #2088.

Synthetic controls for the current rules. No survey reads or proposed price
adjustments. Amount coverage starts at the acquisitions passed to the transform.
"""

import numpy as np
import pandas as pd
import pytest

from lsms_library import ehcvm, feature, food_audit
from lsms_library._food_expenditure_coverage import _purchase_counts
from lsms_library.build_transforms import add_visit_level
from lsms_library.country import _normalize_dataframe_index
from lsms_library.transformations import (
    food_acquired_valued,
    food_expenditures_from_acquired,
    food_kg_factors,
    food_prices_from_acquired,
)


WAVE = "2021-22"
COUNTRY = "Burkina_Faso"
KEY = ehcvm.derivation_key(COUNTRY)


def _section(lines):
    # A pair of source codes already mapped to one food. The raw timing
    # question is available to the screen but is not an operand of #876.
    raw = pd.DataFrame(lines, columns=[
        "menage", "s07bq01", "s07bq06", "s07bq03a", "s07bq04", "s07bq05",
        "s07bq07a", "s07bq07c", "s07bq08",
    ]).assign(grappe=1, vague=2, s07bq03b=129, s07bq03c=1, s07bq07b=129)
    labels = raw.assign(s07bq03b="Paquet", s07bq03c="Petit", s07bq07b="Paquet",
                        s07bq07c=raw.s07bq07c.map({1: "Petit", 2: "Moyen"}))
    fields = dict(ehcvm.MYVARS, Quantity="s07bq03a", Produced="s07bq04")
    wide = labels[list(fields.values())].rename(columns={v: k for k, v in fields.items()})
    wide.index = raw.assign(t=WAVE, v="V", i=raw.menage, j="Food", u="Paquet",
                            visit=raw.vague).set_index(["t", "v", "i", "j", "u", "visit"]).index
    return raw, labels, wide


def test_positive_last_bill_recency_and_seven_day_value_are_separate():
    raw, labels, wide = _section([
        ("A", 1, 4, 6., 1., 2., 2., 1, 60.),        # older, comparable
        ("B", 1, 5, 3., 1., 2., 2., 1, 60.),        # never, no net purchase
        ("C", 1, 4, 3., 0., 0., np.nan, 1, 60.),    # no last count
        ("D", 1, 3, 3., 0., 0., 2., 2, 60.),        # recent, wrong size
        ("E", 1, np.nan, 3., 0., 0., 2., 1, 60.),   # unanswered timing
        ("F", 1, 4, 3., 0., 0., 2., 1, np.nan),     # older, blank bill
        ("G", 1, 5, 3., 0., 0., 2., 1, 60.),        # hypothetical never, positive net
    ])
    screen = food_audit.screen_last_purchases(raw, labels).rows
    conflict = raw.s07bq08.gt(0) & raw.s07bq06.isin([4, 5])
    assert conflict.tolist() == [True, True, True, False, False, False, True]
    assert screen.recent.tolist() == [False, False, False, True, False, False, False]
    assert screen.paid.tolist() == [True, True, False, True, True, False, True]
    assert screen.valued_876.tolist() == [True, False, False, False, True, False, True]

    wave = ehcvm.food_acquired_ehcvm(wide, KEY)
    bought = wave.xs("purchased", level="s")
    assert list(bought.index.get_level_values("i")) == ["A", "C", "D", "E", "F", "G"]
    np.testing.assert_array_equal(bought.Quantity, [3.] * 6)
    np.testing.assert_array_equal(bought.Expenditure, [90., np.nan, np.nan, 90., np.nan, 90.])
    assert bought.Derivation.eq(KEY).all()
    assert wave.xs("inkind", level="s").Quantity.sum() == 4.
    assert wave.xs("produced", level="s").Quantity.sum() == 2.


def _country(wave):
    return _normalize_dataframe_index(
        wave, {"index": "(t, v, i, j, u, s, visit)"}, WAVE, "food_acquired", COUNTRY)


def test_distinct_sizes_do_not_hide_a_gap_in_the_same_food():
    _, _, wide = _section([
        ("A", 1, 2, 1., 0., 0., 1., 1, 30.),
        ("A", 2, 2, 2., 0., 0., 1., 1, 60.),
    ])
    wide["ConsumptionUnitSize"] = ["Petit", "Moyen"]
    served = _country(add_visit_level(ehcvm.food_acquired_ehcvm(wide, KEY)))
    assert served.index.get_level_values("u").nunique() == 2
    assert _purchase_counts(served)[WAVE]["households_with_payment_and_gap"] == 1
    assert food_prices_from_acquired(served, units="unitvalue").Price.item() == 30.
    # Only the later expenditure total loses the unit dimension.
    assert food_expenditures_from_acquired(served).Expenditure.item() == 30.


def test_changing_the_median_of_line_prices_does_not_establish_a_gap():
    _, _, wide = _section([
        ("A", 1, 2, 1., 0., 0., 1., 1, 30.),
        ("A", 2, 2, 3., 0., 0., 3., 1, 30.),
        ("A", 3, 4, 2., 0., 0., np.nan, 1, np.nan),
    ])
    wave = add_visit_level(ehcvm.food_acquired_ehcvm(wide, KEY))
    paid = wave[wave.Expenditure.gt(0)]
    # Two priced lines have median 20 and a quantity-weighted mean of 15.
    # The third line lowers the served ratio again, with no money added.
    for lines, combined_price, gap in [(paid, 15., 0), (wave, 10., 1)]:
        assert food_prices_from_acquired(lines, units="unitvalue").Price.item() == 20.
        assert _purchase_counts(lines)[WAVE]["positive_quantity_blank"] == gap
        served = _country(lines)
        assert served.Expenditure.item() == 60.
        assert food_prices_from_acquired(served, units="unitvalue").Price.item() == combined_price


def test_mixed_volume_uses_the_requested_mass_convention():
    _, _, wide = _section([
        ("A", 1, 2, 1., 0., 0., 1., 1, 30.),
        ("A", 2, 4, 2., 0., 0., np.nan, 1, np.nan),
    ])
    wide = wide.rename(index={"Paquet": "Litre"}, level="u")
    wide["ConsumptionUnitCode"] = wide["LastPurchaseUnitCode"] = "Litre"
    wide["ConsumptionUnitSize"] = wide["LastPurchaseUnitSize"] = "Taille unique"
    served = _country(add_visit_level(ehcvm.food_acquired_ehcvm(wide, KEY)))
    assert food_kg_factors(served).kg_per_unit.item() == 1.
    assert food_prices_from_acquired(served, units="kgvalue").Price.item() == 10.
    assert food_kg_factors(served, volume_as_mass=False).kg_per_unit.isna().all()
    assert served.Quantity.item() == 3. and served.Expenditure.item() == 30.


@pytest.mark.parametrize("bills, expected, blanks, zeros", [
    ([30., 30.], 60., 0, 0),             # fully priced, even with two codes
    ([np.nan, np.nan], np.nan, 2, 0),    # min_count=1
    ([np.nan, 0.], 0., 1, 1),
    ([30., np.nan], 30., 1, 0),
    ([30., 0.], 30., 0, 1),
    ([30., np.nan, 0.], 30., 1, 1),      # several gaps in a single key
])
def test_sums_and_coverage_at_each_boundary(monkeypatch, bills, expected, blanks, zeros):
    raw, _, wide = _section([
        ("A", k, 2, float(k), 0., 0., float(k), 1, bill)
        for k, bill in enumerate(bills, 1)])
    assert raw.s07bq01.is_unique
    # Even with a factor, #1452 withholds survey kg on duplicate keys.
    monkeypatch.setattr(ehcvm, "_nsu_factor", lambda frame, *a, **kw: np.ones(len(frame)))
    wave = add_visit_level(ehcvm.food_acquired_with_unit_weights(wide, KEY, wave=WAVE))
    assert len(wave) == len(bills) and wave.index.duplicated(keep=False).all()
    assert wave.Quantity_kg.isna().all()
    before = _purchase_counts(wave)[WAVE]
    assert before["positive_quantity_blank"] == blanks
    assert before["positive_quantity_zero"] == zeros
    mixed = bool(blanks + zeros and before["positive_payments"])
    assert before["households_with_payment_and_gap"] == int(mixed)

    country = _country(wave)
    with pytest.warns(UserWarning, match="dropping extra index level.*visit"):
        common = feature._harmonize_country_frame(
            country, feature._canonical_index_levels("food_acquired"), COUNTRY, "food_acquired",
            required_columns=("Quantity", "Expenditure", "Quantity_kg"))
    assert feature.PAIRING_ATTR not in common.attrs  # nothing left to sum under #2032
    for result in (country, common):
        assert result.Quantity.item() == wave.Quantity.sum()
        np.testing.assert_equal(result.Expenditure.item(), expected)
        assert result.Derivation.item() == KEY
        after = _purchase_counts(result)[WAVE]
        assert after["households_with_payment_and_gap"] == 0
        assert after["positive_quantity_blank"] == int(np.isnan(expected))
        assert after["positive_quantity_zero"] == int(expected == 0)
        assert after["positive_payments"] == int(expected > 0)


@pytest.mark.parametrize("method", ["median_price", "own_price"])
def test_a_hidden_gap_changes_the_price_but_preserves_spending(method):
    _, _, wide = _section([
        ("A", 1, 4, 3., 2., 0., 1., 1, 30.),
        ("A", 2, 3, 2., 0., 0., 1., 2, 90.),  # mismatched size
    ])
    wave = add_visit_level(ehcvm.food_acquired_ehcvm(wide, KEY))
    with pytest.raises(ValueError, match="requires basis='total'"):
        food_expenditures_from_acquired(wave, basis="purchased", valuation=method)
    for frame, price in [(wave, 30.), (_country(wave), 10.)]:
        assert food_expenditures_from_acquired(frame).Expenditure.item() == 30.
        assert food_prices_from_acquired(frame, units="unitvalue").Price.item() == price
        valued = food_acquired_valued(frame, method)
        assert valued.xs("produced", level="s").Expenditure.item() == 2 * price
        assert valued.xs("purchased", level="s").Expenditure.sum() == 30.


def test_purchase_gap_median_can_use_a_mixed_key_but_cannot_fill_its_hidden_gap():
    _, _, wide = _section([
        ("A", 1, 2, 1., 0., 0., 1., 1, 30.),
        ("A", 2, 4, 2., 0., 0., np.nan, 1, np.nan),
        ("B", 1, 2, 1., 0., 0., 1., 1, 5.),
        ("C", 1, 2, 1., 0., 0., 1., 1, 40.),
        ("D", 1, 4, 2., 0., 0., np.nan, 1, np.nan),
    ])
    wave = add_visit_level(ehcvm.food_acquired_ehcvm(wide, KEY))
    served = _country(wave)
    valued = food_acquired_valued(served, "purchase_gap_median")
    assert valued.xs("A", level="i").Expenditure.item() == 30.
    assert valued.xs("A", level="i").ValuationSource.item() == "reported"
    gap = valued.xs("D", level="i")
    assert gap.valuation_households.item() == 3
    assert gap.Expenditure.item() == 2 * 10.
    assert _purchase_counts(served, valued)[WAVE]["after_valuation"]["filled"] == 1
