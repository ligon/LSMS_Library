"""GH #2016: Metrology.capeau_dercon applies the #2147 donor rule by default.

Ruling (maintainer, 2026-12-21): a purchase whose amount was estimated from
other households -- any ``Derivation`` key of a class in
``transformations.PURCHASE_GAP_NON_DONOR_CLASSES`` -- neither trains the fit
nor receives a validation ratio, by default.  ``eligible=`` overrides; the
manifest counts the exclusions.  Synthetic reports only; no survey data.
"""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.transformations import (PURCHASE_GAP_DONOR_CLASSES,
                                          PURCHASE_GAP_NON_DONOR_CLASSES)

MEDIAN = 'Niger::food_acquired::flagged-purchase-local-median'
SUSPECT = 'Niger::food_acquired::computed-last-purchase-quantity'
WITHHELD = 'Togo::food_acquired::s07bq03a-floored-count-withheld'
OWN = '::food_acquired::7day-purchase-at-last-purchase-unit-value'


def test_the_keys_used_here_are_the_registry_s():
    assert PURCHASE_GAP_DONOR_CLASSES[MEDIAN] == 'estimated-from-others'
    assert PURCHASE_GAP_DONOR_CLASSES[SUSPECT] == 'suspect-lot'
    assert PURCHASE_GAP_DONOR_CLASSES[WITHHELD] == 'withheld'
    assert PURCHASE_GAP_DONOR_CLASSES[OWN] == 'own-evidence'
    assert {PURCHASE_GAP_DONOR_CLASSES[k] for k in (MEDIAN, SUSPECT, WITHHELD)} \
        <= PURCHASE_GAP_NON_DONOR_CLASSES


def reports(extra=()):
    """Kilogram purchases at 80 and 125 per kg (geometric mean 100), one
    held-out household (h), plus any *extra* (i, Expenditure, Derivation)."""
    records = [("a", 1., 80., None, 1), ("b", 2., 250., OWN, 1), ("h", 1., 1000., None, 1)]
    records += [(i, 1., e, d, 2) for i, e, d in extra]
    rows = pd.DataFrame(records, columns=["i", "Quantity", "Expenditure", "Derivation", "visit"])
    rows = rows.assign(t="2018-19", v="A", j="millet", u="Kg", s="purchased")
    rows = rows.set_index(["i", "t", "v", "j", "u", "s", "visit"])
    rows["Derivation"] = rows["Derivation"].astype("string")
    rows.attrs["country"] = "Niger"
    return rows.astype({"Quantity": "Float64", "Expenditure": "Float64"})


def fit(rows, **kw):
    holdout = pd.Series(rows.index.get_level_values("i") == "h", index=rows.index)
    return ll.Metrology.capeau_dercon(rows, unit="kg", currency="XOF", holdout=holdout, **kw)


def price(f):
    return f.prices().price.item()


def test_a_frame_with_no_such_purchase_is_fit_as_before():
    f = fit(reports())
    assert f.manifest["options"]["observations"] == 2
    assert price(f) == pytest.approx(100.)
    assert "provenance" not in f.manifest["options"]
    # The Derivation column alone (no non-donor key) changes nothing either.
    g = fit(reports().drop(columns="Derivation"))
    assert "provenance" not in g.manifest["options"]
    assert price(g) == pytest.approx(price(f))


def test_adding_one_median_valued_purchase_moves_neither_the_fit_nor_validation():
    before = fit(reports())
    after = fit(reports(extra=[("m", 1e4, MEDIAN), ("h", 7., MEDIAN)]))
    assert after.manifest["options"]["observations"] == 2
    assert price(after) == pytest.approx(price(before))
    pd.testing.assert_frame_equal(before.conversions().drop(columns=["fit_id"]),
                                  after.conversions().drop(columns=["fit_id"]))
    checks = after.measurements("food_acquired", role="acquisition")
    ids = checks.index.get_level_values("i")
    assert checks.evaluation[ids == "m"].tolist() == ["unknown"]
    # h's own purchase is still checked; h's estimated one is not.
    flagged = checks.Derivation.eq(MEDIAN).fillna(False).to_numpy()
    assert checks.evaluation[(ids == "h") & ~flagged].tolist() == ["held_out"]
    assert checks.evaluation[(ids == "h") & flagged].tolist() == ["unknown"]
    assert checks.check_ratio.notna().sum() == \
        before.measurements("food_acquired", role="acquisition").check_ratio.notna().sum() == 1
    record = after.manifest["options"]["provenance"]
    assert record["applied"] is True
    assert record["purchases"] == 2
    assert record["excluded_from_eligible"] == 1
    assert record["excluded_from_eligible_by_key"] == {MEDIAN: 1}
    assert record["excluded_from_validation"] == 1
    assert record["excluded_from_validation_by_key"] == {MEDIAN: 1}
    assert record["classes"] == sorted(PURCHASE_GAP_NON_DONOR_CLASSES)
    # The excluded rows stay in the attached reports.
    assert len(checks) == 5


@pytest.mark.parametrize("key", [SUSPECT, WITHHELD, f"{OWN}+{MEDIAN}"])
def test_every_non_donor_class_and_a_multi_key_row_are_excluded(key):
    f = fit(reports(extra=[("m", 1e4, key)]))
    assert f.manifest["options"]["observations"] == 2
    assert price(f) == pytest.approx(100.)
    by_key = f.manifest["options"]["provenance"]["excluded_from_eligible_by_key"]
    assert set(by_key) == {k for k in key.split("+") if k != OWN}


def test_an_unregistered_or_own_evidence_key_still_trains():
    f = fit(reports(extra=[("m", 1e4, "Niger::food_acquired::not-registered")]))
    assert f.manifest["options"]["observations"] == 3
    assert "provenance" not in f.manifest["options"]


def test_eligible_overrides_the_default_and_is_counted():
    rows = reports(extra=[("m", 1e4, MEDIAN), ("h", 7., MEDIAN)])
    everyone = pd.Series(True, index=rows.index)
    f = fit(rows, eligible=everyone)
    unflagged = fit(reports(extra=[("m", 1e4, None)]))
    assert f.manifest["options"]["observations"] == 3
    assert price(f) == pytest.approx(price(unflagged))
    record = f.manifest["options"]["provenance"]
    assert record["applied"] is False
    assert record["admitted_by_eligible"] == 1
    assert record["admitted_by_eligible_by_key"] == {MEDIAN: 1}
    assert record["validation_targets"] == 1
    checks = f.measurements("food_acquired", role="acquisition")
    assert checks.evaluation.eq("held_out").sum() == 2
    # A narrowing mask that drops the flagged row admits none of them.
    narrow = everyone & ~rows.Derivation.eq(MEDIAN).fillna(False)
    g = fit(rows, eligible=narrow)
    assert g.manifest["options"]["provenance"]["admitted_by_eligible"] == 0
    assert g.manifest["options"]["observations"] == 2


def test_the_rule_reads_the_registry_not_a_copy(monkeypatch):
    import lsms_library.transformations as tr
    rows = reports(extra=[("m", 1e4, MEDIAN)])
    monkeypatch.setitem(tr.PURCHASE_GAP_DONOR_CLASSES, MEDIAN, "own-evidence")
    f = fit(rows)
    assert f.manifest["options"]["observations"] == 3
    assert "provenance" not in f.manifest["options"]


def test_saved_fit_round_trips_with_the_record(tmp_path):
    f = fit(reports(extra=[("m", 1e4, MEDIAN)]))
    f.save(tmp_path / "fit.json")
    g = ll.Metrology.open(tmp_path / "fit.json", expected_id=f.fit_id)
    assert g.manifest["options"]["provenance"] == f.manifest["options"]["provenance"]
