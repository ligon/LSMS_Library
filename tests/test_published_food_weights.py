"""The #2484 comparison can be checked without survey files."""
import numpy as np
import pandas as pd
import pytest

from bench.research import published_food_weights as trial


def test_overlap_counts_each_gap_once_and_distinguishes_same_round_evidence():
    rows = pd.DataFrame([
        ("a", "onion", "Bunch", False),  # Two other rounds, one gap.
        ("b", "onion", "Bunch", True),
        ("c", "onion", "Bunch", True),
        ("b", "rape", "Bunch", True),
        ("c", "rape", "Bunch", False),
        ("a", "mint", "Bunch", True),
        ("a", "mint", "Bunch", False),   # Same round only.
        ("c", "banana", "Bunch", True),
        ("a", "banana", "Piece", False),  # Different unit.
    ], columns=["t", "j", "u", "applied"])
    rows["gap"] = ~rows.applied
    assert trial._overlap(rows).same.to_dict() == {0: False, 4: False}
    # A weight in the target round changes only the strict count.
    extra = rows.iloc[[0]].assign(applied=True, gap=False)
    result = trial._overlap(pd.concat([rows, extra], ignore_index=True))
    assert result.same.to_dict() == {0: True, 4: False}
    assert trial._overlap(rows.assign(applied=False)).empty


def test_only_published_schedule_keys_count_including_within_unions():
    x = pd.DataFrame(dict(
        t=["2011Q1", "2012Q3", "2013Q1", "2016Q1", "2018Q3", "2024Q1"],
        Derivation=["Nigeria::food_acquired::" + k for k in
                    ["w1-card-weight", "w2-pp-food-conversion", "w2-cl-class-read-as-grams",
                     "w3-food-conversion", "w4-last-purchase-30d", "unused"]]
    )).set_index("t")
    assert trial._applications("Nigeria", x).tolist() == [False, True, True, True, False, False]
    key = "Niger::food_acquired::nsu-national-unit-weight"
    x["Derivation"] = ["other+" + key, "other", key + "-later", None, None, None]
    assert trial._applications("Niger", x).tolist() == [True, False, False, False, False, False]


def test_matching_excludes_colliding_codes_mismatched_sizes_and_flags_reuse():
    early = pd.DataFrame(dict(
        j=["a", "a", "b", "b", "c", "d"], u="Piece",
        unit=["09", "09", "09A", "09B", "09", "09"], region=["N", "S"] + ["N"] * 4,
        kg_per_unit=[.1, .2, .4, .7, .8, .3]))
    late = early.drop(index=3).reset_index(drop=True)
    late.loc[0, "kg_per_unit"] = .101
    late.loc[1, "kg_per_unit"] = .3
    late.loc[3, "unit"] = "09C"
    late.loc[4, "kg_per_unit"] = .4
    result = trial._malawi_pairs(early, late)
    assert result.j.tolist() == ["a", "a", "d"]
    assert result.reused.tolist() == [True, True, False]
    assert trial._malawi_pairs(late, early).j.tolist() == ["a", "a", "d"]


def test_mask_hides_every_application_but_preserves_bills_counts_and_other_waves(monkeypatch):
    raw = pd.DataFrame(dict(t=["early", "copy", "later"], i=["a", "a", "a"],
                            j="food", u="Bunch", Quantity=3., Quantity_kg=[1., 1., 2.],
                            Expenditure=[8., 10., 16.])).set_index(["t", "i", "j", "u"])
    original = raw.copy()

    class Survey:
        def _unit_kg_factors(self):
            return {}

        def _no_kg_factor_cells(self):
            return ()

    def inspect(reports, use_prices, no_kg):
        assert use_prices
        evidence = reports.evidence(True)
        np.testing.assert_allclose(evidence.Quantity_kg, [np.nan, np.nan, 2.])
        np.testing.assert_allclose(evidence.Expenditure, raw.Expenditure)
        np.testing.assert_allclose(evidence.Quantity, raw.Quantity)
        return pd.DataFrame(dict(kg_per_unit=[.5] * 3, KgFactorSource="unit"))

    monkeypatch.setattr(trial._Reports, "ladder_factors", inspect)
    assert trial._holdout(Survey(), raw, ["early", "copy"]).price.eq(.5).all()
    pd.testing.assert_frame_equal(raw, original)


def test_reference_is_one_per_region_with_no_averaging_of_conflicts():
    x = pd.DataFrame(dict(j="millet", u="cup", region=["N", "N", "S"],
                          kg=[.3, .3, .5], price=.4, rung="unit"))
    assert trial._reference(x).kg.tolist() == [.3, .5]
    with pytest.raises(ValueError, match="Conflicting reference"):
        trial._reference(x.assign(kg=[.3, .4, .5]))
    with pytest.raises(ValueError, match="multiple price"):
        trial._reference(x.assign(price=[.3, .4, .5]))
