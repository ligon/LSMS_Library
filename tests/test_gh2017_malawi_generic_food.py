"""Module G's unspecified food has no common inferred weight (GH #2017)."""

import pandas as pd
import pytest

from lsms_library import Country, transformations as tr
from lsms_library.paths import data_root


def _generic_rules(malawi):
    # The unit-specific rules for solid foods apply to other items.
    return [cell for cell in malawi._no_kg_factor_cells() if cell[0] == "Other"]


def test_other_food_keeps_direct_measurements_but_neither_price_fallback():
    # Enough observations to support both a price ratio and a unit fallback.
    rows = []
    for i in range(40):
        for item, bill in [("Rice", 5.0), ("Other", 2.0)]:
            rows.append((i, item, "Kg", "purchased", 10.0, None))
            rows.append((i, item, "Piece", "purchased", bill, None))
    rows.extend([
        (1, "Other", "Piece", "inkind", None, None),
        (1, "Other", "Basket", "produced", None, 3.0),
        (1, "Other Cereals", "Piece", "inkind", None, None),
    ])
    food = pd.DataFrame(rows, columns=["i", "j", "u", "s", "Expenditure", "Quantity_kg"])
    food = food.assign(t="2019-20", Quantity=1.0).set_index(["t", "i", "j", "u", "s"])
    malawi = Country("Malawi", preload_panel_ids=False)
    before = tr.food_kg_factors(food)
    after = tr.food_kg_factors(food, no_kg=_generic_rules(malawi))
    other = food.index.get_level_values("j") == "Other"
    pieces = other & (food.index.get_level_values("u") == "Piece")
    assert before.kg_per_unit[pieces].gt(0).all()
    assert after.kg_per_unit[pieces].isna().all()
    assert after.kg_per_unit.xs(("Other", "Kg"), level=("j", "u")).eq(1).all()
    assert after.kg_per_unit.xs(("Other", "Basket"), level=("j", "u")).item() == 3
    pd.testing.assert_series_equal(before.kg_per_unit[~other], after.kg_per_unit[~other])
    assert after.kg_per_unit.xs("Other Cereals", level="j").item() > 0


def test_generic_food_coverage_by_wave():
    if not (data_root("Malawi") / "var" / "food_acquired.parquet").exists():
        pytest.skip("Malawi food is not built here")
    malawi = Country("Malawi", preload_panel_ids=False)
    food = malawi.food_acquired().xs("Other", level="j", drop_level=False)
    factors = tr.food_kg_factors(food, unit_kg=malawi._unit_kg_factors(),
                                 no_kg=_generic_rules(malawi))
    assert factors.KgFactorSource.value_counts().loc[["metric", "survey_kg", "none"]].tolist() == [
        556, 9, 2532]
    mass = tr._apply_kg_conversion(food, factors.kg_per_unit)["Quantity_kg"]
    paid = food.Expenditure.gt(0) & (food.index.get_level_values("s") == "purchased")
    expected = {
        # Number of answers, positive masses, purchases with mass, kg and total bills in MWK.
        "2010-11": (213, 69, 49, 207.532, 22_915),
        "2013-14": (161, 68, 57, 125.434, 58_445),
        "2016-17": (439, 63, 35, 146.822, 85_039),
        "2019-20": (1357, 192, 143, 400.134, 406_735),
        "2024-25": (927, 173, 117, 206.142, 609_500),
    }
    assert set(food.index.unique("t")) == set(expected)
    for wave, (rows, positive, priced, kg, bills) in expected.items():
        use = food.index.get_level_values("t") == wave
        assert use.sum() == rows
        assert mass[use].gt(0).sum() == positive
        assert mass[use & paid].gt(0).sum() == priced
        assert mass[use].sum() == pytest.approx(kg)
        assert food.Expenditure[use].sum() == pytest.approx(bills)
