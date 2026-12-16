"""High bills can reflect volume, unit price, both, or neither (#2002)."""
import numpy as np
import pandas as pd
import pytest

from lsms_library.food_audit import purchase_influence


def _frame(*pairs):
    rows = [(1, "grain", "sack", "purchased", *pair) for pair in pairs]
    return pd.DataFrame(rows, columns=["t", "j", "u", "s", "Quantity", "Expenditure"])


def test_one_bill_is_counted_once_even_if_it_triggers_three_screens():
    a = _frame(*([(1, 4)] * 20), (1, 400), (100, 400), (100, 40000), (50, 200))
    a["Price"] = 7
    a["Derivation"] = "test::food::rule"
    a = a.set_index(["t", "j", "u", "s"])
    original = a.copy()
    audit = purchase_influence(a)
    rows = audit.rows
    pd.testing.assert_frame_equal(a, original, check_exact=True)
    pd.testing.assert_frame_equal(rows[a.columns], original, check_exact=True)
    assert rows.high_amount.tail(4).tolist() == [True, True, True, False]
    assert rows.high_unit_value.tail(4).tolist() == [True, False, True, False]
    assert rows.high_quantity.tail(4).tolist() == [False, True, True, False]
    assert rows.peer_pairs.eq(24).all()
    assert rows.median_quantity.eq(1).all() and rows.median_unit_value.eq(4).all()
    for df in [audit.by_food, audit.by_wave]:
        entry = df.iloc[0]
        assert entry.flagged == 3 and entry.flagged_amount == 40800
        assert entry.payments == entry.assessed == 24
        assert entry.amount == 41080
        assert entry.flagged_share == pytest.approx(40800/41080)
    assert purchase_influence(a, multiple=101).by_wave.flagged.item() == 1
    assert purchase_influence(a, min_pairs=25).by_wave.assessed.item() == 0


def test_missing_unusable_or_sparse_evidence_is_not_a_clean_comparison():
    a = _frame((1, 4), (1, 4), (None, 20), (0, 20), (1, 25), (1, 20),
               (1, 15), (1, 11), (1, None), (1, 0), (1, np.inf))
    a.loc[4:7, "u"] = [" value ", "Unknown", None, "other sack"]
    a["Quantity"] = a.Quantity.astype("Float64")
    a["Expenditure"] = a.Expenditure.astype("Float64")
    audit = purchase_influence(a, min_pairs=2)
    cell = audit.by_wave.iloc[0]
    assert cell.amount == 119 and cell.payments == 8
    assert cell.assessed_amount == 8 and cell.assessed == 2
    assert cell.unassessed == 6 and cell.flagged == 0
    assert cell.assessed_share == pytest.approx(8/119)
    assert audit.rows.unit_value.iloc[2:7].isna().all()
    assert audit.rows.assessment.tolist() == [
        "compared", "compared", "quantity", "quantity", "unit", "unit",
        "unit", "support", "payment", "payment", "payment",
    ]
    assert audit.rows.flagged.iloc[2:].isna().all()


@pytest.mark.parametrize("key", ["visit", "size", "UnitSize", "currency", "recall_days", "j", "u", "t"])
def test_matching_keys_are_not_pooled_and_visits_are_not_collapsed(key):
    a = _frame((1, 1), (1, 1), (1, 1), (1, 10000))
    a[key] = ["A", "A", "A", "B"]
    out = purchase_influence(a, min_pairs=3)
    assert out.rows.peer_pairs.tolist() == [3, 3, 3, 1]
    assert pd.isna(out.rows.flagged.iloc[-1])
    assert out.by_wave.amount.sum() == 10003
    if key == "visit":
        assert len(out.by_wave) == 1
        assert out.by_wave.payments.item() == 4
        assert out.rows.visit.tolist() == ["A", "A", "A", "B"]


def test_food_share_round_share_and_missing_key():
    a = _frame((1, 1), (1, 1), (1, 100), (1, 98), (1, 50), (None, 500))
    a.loc[3, "j"] = "chicken"
    a.loc[4, "j"] = None
    a.loc[5, "s"] = "produced"
    report = purchase_influence(a, min_pairs=3)
    assert len(report.rows) == 5
    assert report.rows.assessment.iloc[-1] == "key"
    assert report.by_wave.amount.item() == 250
    assert report.by_wave.flagged_share.item() == pytest.approx(.4)
    assert report.by_food.amount.sum() == 250
    grain = report.by_food.loc[report.by_food.j.eq("grain")].iloc[0]
    assert grain.flagged_share == pytest.approx(100/102)
    assert grain.flagged_share_of_wave == pytest.approx(.4)
    assert report.rows.wave_share.iloc[2] == pytest.approx(.4)


def test_select_wave_on_country_and_preserve_missing_strata():
    a = _frame((1, 2), (1, 2), (1, 2), (1, 500)).assign(currency="X")
    a.loc[3, "currency"] = None

    class Survey:
        def food_acquired(self, waves):
            assert waves == ["round"]
            return a.copy()

    report = purchase_influence(Survey(), waves=["round"], min_pairs=3)
    assert report.rows.assessment.iloc[-1] == "key"
    assert report.by_wave.amount.to_list() == [6, 500]
    assert pd.isna(report.by_wave.currency.iloc[-1])
    with pytest.raises(ValueError, match="waves"):
        purchase_influence(a, waves=["round"])
    with pytest.raises(ValueError, match="unit_value"):
        purchase_influence(a.assign(unit_value=123))


def test_absent_purchases_and_no_positive_amounts():
    a = _frame((1, None), (1, 0))
    out = purchase_influence(a)
    assert out.by_wave.payments.item() == 0 and out.by_wave.flagged_share.isna().all()
    none = purchase_influence(a.assign(s="produced"))
    assert none.rows.empty and none.by_food.empty and none.by_wave.empty


@pytest.mark.parametrize("kw", [
    {"multiple": True}, {"multiple": 1}, {"multiple": np.inf},
    {"min_pairs": 1.2}, {"min_pairs": 0}, {"min_pairs": False}
])
def test_invalid_screen_parameters(kw):
    with pytest.raises(ValueError):
        purchase_influence(_frame((1, 2)), **kw)
