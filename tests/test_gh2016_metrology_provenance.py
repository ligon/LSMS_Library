"""GH #2016: Metrology.capeau_dercon applies the #2147 donor rule by default.

Rulings (maintainer, 2026-12-21): a purchase whose ``Derivation`` carries a
key of a class in ``transformations.PURCHASE_GAP_NON_DONOR_CLASSES`` (an
amount estimated from other households, a suspect lot, a withheld value)
neither trains the fit nor receives a validation ratio, by default; the
manifest counts the exclusions.  On review of PR #2235: the Site Q half of
the rule is carried too (a purchase whose ``Quantity``
``quantity_audit.implausible_quantities`` flags in either tail, the predicate
the #2147 rung calls), and the two sides are separate -- ``eligible=``
governs training only, as at base, and ``validate_non_donors=True`` admits
the flagged purchases as validation targets.  Synthetic reports only; no
survey data.
"""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.quantity_audit import implausible_quantities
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


@pytest.mark.parametrize("validate", [False, True])
def test_hcd_keeps_training_overrides_separate_from_tuning_and_holdout(validate):
    rows = reports([("a", 1e4, MEDIAN), ("h", 7., MEDIAN)])
    held = pd.Series(rows.index.get_level_values("i") == "h", index=rows.index)
    fitted = ll.Metrology.hierarchical_capeau_dercon(
        rows, unit="kg", currency="XOF", holdout=held,
        eligible=pd.Series(True, index=rows.index), validate_non_donors=validate,
        penalties=[(None, None), (1., 1.)], folds=2)
    opts = fitted.manifest["options"]
    assert opts["observations"] == 3
    selection, = opts["selection"]
    assert selection["reports"] == (3 if validate else 2)
    if not validate:
        # Predict a from b alone. Both reports of a train the prediction of b.
        expected = (np.log(125 / 80) + np.log(np.sqrt(80 * 1e4) / 125)) / 2
        assert selection["scores"][0]["mae"] == pytest.approx(expected)
    checks = fitted.measurements("food_acquired", role="acquisition")
    assert checks.evaluation.eq("held_out").sum() == (2 if validate else 1)
    assert checks.check_ratio.notna().sum() == (2 if validate else 1)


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
    assert record["applied_to_training"] is True
    assert record["applied_to_validation"] is True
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


def checks_of(f):
    m = f.measurements("food_acquired", role="acquisition")
    flagged = m.Derivation.eq(MEDIAN).fillna(False).to_numpy()
    return m.reset_index().assign(flagged=flagged).set_index(["i", "flagged"])


def test_eligible_governs_training_only():
    """eligible= replaces the rule for training; validation keeps it (base's
    division of labour: eligible= never reached validation)."""
    rows = reports(extra=[("m", 1e4, MEDIAN), ("h", 7., MEDIAN)])
    everyone = pd.Series(True, index=rows.index)
    f = fit(rows, eligible=everyone)
    unflagged = fit(reports(extra=[("m", 1e4, None)]))
    assert f.manifest["options"]["observations"] == 3
    assert price(f) == pytest.approx(price(unflagged))
    record = f.manifest["options"]["provenance"]
    assert record["applied_to_training"] is False
    assert record["applied_to_validation"] is True
    assert record["admitted_by_eligible"] == 1
    assert record["admitted_by_eligible_by_key"] == {MEDIAN: 1}
    assert record["excluded_from_validation"] == 1
    assert "excluded_from_eligible" not in record and "validation_targets" not in record
    checks = checks_of(f)
    assert checks.loc[("h", True), "evaluation"] == "unknown"
    assert pd.isna(checks.loc[("h", True), "check_ratio"])
    assert checks.loc[("h", False), "evaluation"] == "held_out"
    assert checks.evaluation.eq("held_out").sum() == 1


def test_a_narrowing_mask_keeps_the_rule_for_validation():
    """The review's narrow.py case: a mask that drops the flagged rows trains
    as the default does, and the flagged held-out row is still not checked."""
    rows = reports(extra=[("m", 1e4, MEDIAN), ("h", 7., MEDIAN)])
    narrow = pd.Series(True, index=rows.index) & ~rows.Derivation.eq(MEDIAN).fillna(False)
    g = fit(rows, eligible=narrow)
    record = g.manifest["options"]["provenance"]
    assert g.manifest["options"]["observations"] == 2
    assert record["admitted_by_eligible"] == 0
    assert record["excluded_from_validation"] == 1
    checks = checks_of(g)
    assert checks.loc[("h", True), "evaluation"] == "unknown"
    assert pd.isna(checks.loc[("h", True), "check_ratio"])
    default = checks_of(fit(rows))
    pd.testing.assert_series_equal(checks.check_ratio, default.check_ratio)
    pd.testing.assert_series_equal(checks.evaluation, default.evaluation)


def test_validate_non_donors_admits_them_as_validation_targets_only():
    rows = reports(extra=[("m", 1e4, MEDIAN), ("h", 7., MEDIAN)])
    f = fit(rows, validate_non_donors=True)
    assert f.manifest["options"]["observations"] == 2   # training keeps the rule
    assert price(f) == pytest.approx(price(fit(reports())))
    record = f.manifest["options"]["provenance"]
    assert record["applied_to_training"] is True
    assert record["applied_to_validation"] is False
    assert record["excluded_from_eligible"] == 1
    assert record["validation_targets"] == 1
    assert record["validation_targets_by_key"] == {MEDIAN: 1}
    assert "excluded_from_validation" not in record
    checks = checks_of(f)
    assert checks.loc[("h", True), "evaluation"] == "held_out"
    assert checks.loc[("h", True), "check_ratio"] == pytest.approx(0.07)
    assert checks.loc[("m", True), "evaluation"] == "unknown"


def test_both_switches_fit_and_check_as_before_the_rule():
    rows = reports(extra=[("m", 1e4, MEDIAN), ("h", 7., MEDIAN)])
    f = fit(rows, eligible=pd.Series(True, index=rows.index), validate_non_donors=True)
    before = fit(rows.assign(Derivation=pd.NA).astype({"Derivation": "string"}))
    assert "provenance" not in before.manifest["options"]
    assert f.manifest["options"]["observations"] == before.manifest["options"]["observations"] == 3
    for table in ("prices", "conversions"):
        pd.testing.assert_frame_equal(getattr(f, table)().drop(columns=["fit_id"]),
                                      getattr(before, table)().drop(columns=["fit_id"]))
    a = f.measurements("food_acquired", role="acquisition")
    b = before.measurements("food_acquired", role="acquisition")
    pd.testing.assert_series_equal(a.evaluation, b.evaluation)
    pd.testing.assert_series_equal(a.check_ratio, b.check_ratio)
    assert f.fit_id != before.fit_id


@pytest.mark.parametrize("value", [1, "yes", None, np.bool_(True)])
def test_validate_non_donors_must_be_a_bool(value):
    with pytest.raises(TypeError, match="validate_non_donors"):
        fit(reports(), validate_non_donors=value)


def test_flagged_purchases_do_not_vote_on_a_native_unit_dimension():
    """unit=None: a local unit takes the dimension of the eligible metric
    purchases of its good only when they agree.  A flagged litre purchase must
    not make the kilogram purchases disagree (review finding 4, M2016-r1)."""
    rows = pd.DataFrame(dict(
        i=["a", "b", "m", "c"], t="2018-19", v="A", s="purchased", j="millet",
        u=["Bag (50 kg)", "Kg", "Cup (0.5lt)", "basket"],
        Quantity=[2., 3., 4., 1.], Expenditure=[10000., 300., 150., 300.],
        Derivation=[None, None, MEDIAN, None], visit=1,
    )).set_index(["i", "t", "v", "j", "u", "s", "visit"]).astype(
        {"Derivation": "string", "Quantity": "Float64", "Expenditure": "Float64"})
    rows.attrs["country"] = "Niger"
    default = ll.Metrology.capeau_dercon(rows, currency="XOF")
    unit = default.measurements("food_acquired", role="acquisition").unit
    assert unit.tolist()[:2] == ["kg", "kg"] and unit.iloc[3] == "kg"
    assert default.manifest["options"]["dimensions"] == "unique purchase dimension"
    # Admitting the flagged litre purchase makes the dimensions disagree.
    admitted = ll.Metrology.capeau_dercon(rows, currency="XOF",
                                          eligible=pd.Series(True, index=rows.index))
    assert pd.isna(admitted.measurements("food_acquired", role="acquisition").unit.iloc[3])


def kilograms(country="Niger", n=40, scale=1., extra=()):
    """*n* kilogram purchases near *scale* kg at 100 per kg, plus *extra*
    (i, s, Quantity, Expenditure) rows: enough for a Site Q cell (30)."""
    q = scale * (1 + np.arange(n) / n)
    records = [(f"p{k:02d}", "purchased", q[k], 100 * q[k]) for k in range(n)]
    records += list(extra)
    rows = pd.DataFrame(records, columns=["i", "s", "Quantity", "Expenditure"])
    rows = rows.assign(t="2018-19", v="A", j="millet", u="Kg", visit=1, country=country)
    return rows.set_index(["country", "i", "t", "v", "j", "u", "s", "visit"]).astype(
        {"Quantity": "Float64", "Expenditure": "Float64"})


def site_q(frame):
    return {tail: implausible_quantities(frame, "Quantity", table="food_acquired", tail=tail)
            for tail in ("high", "low")}


def test_a_quantity_site_q_flags_is_kept_out_of_training_and_validation():
    rows = kilograms(extra=[("x", "purchased", 1e4, 1e4),       # high tail, held out
                            ("y", "purchased", 1e-4, 0.05),     # low tail
                            ("z", "produced", 1e5, np.nan)])    # flagged, not a purchase
    held = pd.Series(rows.index.get_level_values("i").isin(["x", "p00"]), index=rows.index)
    f = ll.Metrology.capeau_dercon(rows, currency="XOF", unit="kg", holdout=held)
    flags = site_q(rows)
    purchased = rows.index.get_level_values("s") == "purchased"
    assert {t: int((v & purchased).sum()) for t, v in flags.items()} == {"high": 1, "low": 1}
    assert flags["high"][rows.index.get_level_values("i") == "z"].all()
    record = f.manifest["options"]["provenance"]
    assert record["purchases"] == 2
    assert record["purchases_by_key"] == {}
    assert record["purchases_by_quantity_tail"] == {"high": 1, "low": 1}
    assert record["excluded_from_eligible"] == 1
    assert record["excluded_from_eligible_by_quantity_tail"] == {"high": 0, "low": 1}
    assert record["excluded_from_validation"] == 1
    assert record["excluded_from_validation_by_quantity_tail"] == {"high": 1, "low": 0}
    assert f.manifest["options"]["observations"] == 39   # 40 less the held-out p00
    clean = kilograms()
    clean_held = pd.Series(clean.index.get_level_values("i") == "p00", index=clean.index)
    assert price(f) == pytest.approx(price(ll.Metrology.capeau_dercon(
        clean, currency="XOF", unit="kg", holdout=clean_held)))
    m = f.measurements("food_acquired", role="acquisition")
    ev = m.evaluation.groupby(level="i").first()
    assert ev["x"] == ev["y"] == "unknown"
    assert ev["p00"] == "held_out"
    # The switches restore each side.
    g = ll.Metrology.capeau_dercon(rows, currency="XOF", unit="kg", holdout=held,
                                   eligible=pd.Series(True, index=rows.index),
                                   validate_non_donors=True)
    assert g.manifest["options"]["observations"] == 40
    ev = g.measurements("food_acquired", role="acquisition").evaluation.groupby(level="i").first()
    assert ev["x"] == "held_out" and ev["y"] == "in_fit"
    assert g.manifest["options"]["provenance"]["validation_targets_by_quantity_tail"] == \
        {"high": 1, "low": 0}


def test_without_a_derivation_column_the_site_q_half_still_applies():
    rows = kilograms(extra=[("x", "purchased", 1e4, 1e4)])
    assert "Derivation" not in rows
    f = ll.Metrology.capeau_dercon(rows, currency="XOF", unit="kg")
    assert f.manifest["options"]["observations"] == 40
    assert f.manifest["options"]["provenance"]["purchases_by_quantity_tail"] == \
        {"high": 1, "low": 0}


def test_site_q_judges_each_country_on_its_own():
    """The food cells (t, u, j) have no country axis.  Pooled with a country
    whose purchases run near 1,000 kg, Niger's 500 kg purchase looks ordinary;
    within Niger it is more than 100 times the 90th percentile."""
    niger = kilograms("Niger", extra=[("x", "purchased", 500., 5e4)])
    mali = kilograms("Mali", scale=1000.)
    rows = pd.concat([niger, mali])
    assert not site_q(rows.droplevel("country"))["high"].any()     # pooled: silent
    assert site_q(niger)["high"].sum() == 1
    f = ll.Metrology.capeau_dercon(rows, currency="XOF", unit="kg")
    record = f.manifest["options"]["provenance"]
    assert record["purchases_by_quantity_tail"] == {"high": 1, "low": 0}
    assert f.manifest["options"]["observations"] == 80


def test_produced_and_held_out_reports_set_the_site_q_reference():
    """Site Q's reference is every report passed, whatever its source ``s``,
    held-out reports included (the guide's promise; review 731fa738, mutants
    N1 and N5).  The cell holds 11 ordinary purchases and x (500 kg), 12
    produced reports and 12 held-out purchases, all near 1 kg: 36 positive
    quantities, so it reaches Site Q's floor of 30.  Without the produced
    reports, or without the held-out ones, it holds 24, judges nothing, and
    x would train the fit."""
    produced = [(f"o{k:02d}", "produced", 1 + k / 12, np.nan) for k in range(12)]
    held_out = [(f"h{k:02d}", "purchased", 1 + k / 12, 100 * (1 + k / 12)) for k in range(12)]
    rows = kilograms(n=11, extra=produced + held_out + [("x", "purchased", 500., 5e4)])
    ids = rows.index.get_level_values("i")
    held = pd.Series(ids.str.startswith("h"), index=rows.index)
    purchased = rows.index.get_level_values("s") == "purchased"
    assert site_q(rows)["high"].tolist() == (ids == "x").tolist()
    assert not site_q(rows[purchased])["high"].any()       # purchases only: 24
    assert not site_q(rows[~held.to_numpy()])["high"].any()  # no held-out: 24
    f = ll.Metrology.capeau_dercon(rows, currency="XOF", unit="kg", holdout=held)
    record = f.manifest["options"]["provenance"]
    assert record["purchases"] == 1
    assert record["purchases_by_quantity_tail"] == {"high": 1, "low": 0}
    assert record["excluded_from_eligible"] == 1
    assert f.manifest["options"]["observations"] == 11
    ev = f.measurements("food_acquired", role="acquisition").evaluation.groupby(level="i").first()
    assert ev["x"] == "unknown"
    assert (ev[[f"h{k:02d}" for k in range(12)]] == "held_out").all()


def test_excluded_from_eligible_counts_only_purchases_the_estimator_could_take():
    """``excluded_from_eligible`` counts the flagged purchases the rule
    removes from the candidates, not every flagged purchase that is not held
    out (review 731fa738, mutant N3, which on Cote d'Ivoire would record
    12,644 where the code records 0).  n carries a non-donor key and no
    quantity, so it is a purchase the rule names but never a candidate."""
    rows = reports(extra=[("n", 50., MEDIAN)])
    rows.loc[rows.index.get_level_values("i") == "n", "Quantity"] = pd.NA
    f = fit(rows)
    record = f.manifest["options"]["provenance"]
    assert record["purchases"] == 1
    assert record["purchases_by_key"] == {MEDIAN: 1}
    assert record["excluded_from_eligible"] == 0
    assert record["excluded_from_eligible_by_key"] == {}
    assert record["excluded_from_validation"] == 0
    assert f.manifest["options"]["observations"] == 2
    assert price(f) == pytest.approx(100.)


def test_a_purchase_flagged_by_both_halves_counts_once_in_each_total():
    """A purchase with a non-donor key and a quantity Site Q flags counts once
    in each total and once in each breakdown (``_provenance``'s docstring;
    review 731fa738, mutant N4)."""
    rows = kilograms(extra=[("x", "purchased", 1e4, 1e4)])
    ids = rows.index.get_level_values("i")
    rows["Derivation"] = pd.Series(pd.NA, index=rows.index, dtype="string")
    rows.loc[ids == "x", "Derivation"] = MEDIAN
    held = pd.Series(ids == "x", index=rows.index)
    for kw, side in [({}, "excluded_from_eligible"),
                     (dict(holdout=held), "excluded_from_validation")]:
        f = ll.Metrology.capeau_dercon(rows, currency="XOF", unit="kg", **kw)
        record = f.manifest["options"]["provenance"]
        for name in ("purchases", side):
            assert record[name] == 1, (kw, name)
            assert record[f"{name}_by_key"] == {MEDIAN: 1}, (kw, name)
            assert record[f"{name}_by_quantity_tail"] == {"high": 1, "low": 0}, (kw, name)
        assert f.manifest["options"]["observations"] == 40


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
