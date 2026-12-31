"""#2033. Direct food mass and evidence for *another* unit are distinct.

These are observations about the shipped #850 vocabulary. No test extends
the dictionary or assigns a physical weight to a survey package.
"""
import numpy as np
import pandas as pd
import pytest

from lsms_library import Country, transformations as T
from lsms_library._food_iu import annotate_food


def _food(gram, *, bill=250., n_kg=17, n_gram=52):
    # One unit per household prevents the household-based fallback.
    rows = ([("Kg", 2., 55.)] * n_kg + [(gram, 80., bill)] * n_gram
            + [("Unité", 2., 50.)] * 15 + [("Sachet", 5., 1250.)] * 16)
    df = pd.DataFrame(rows, columns=["u", "Quantity", "Expenditure"])
    df = df.assign(t="B", i=df.index.astype(str), j="Synthetic", s="purchased")
    return df.set_index(["t", "i", "j", "u", "s"])


def _units(df, *units):
    return df.index.get_level_values("u").isin(units)


@pytest.mark.parametrize("bill,conflict", [(250., True), (2.20, False)])
def test_equivalent_direct_grams_and_the_other_units_reference(bill, conflict):
    long = _food("Gramme", bill=bill)
    short = _food("g", bill=bill)
    for df, spelling in [(long, "Gramme"), (short, "g")]:
        before = df.copy()
        factors = T.food_kg_factors(df)
        assert factors.index.equals(df.index)
        direct = factors.loc[_units(df, spelling)]
        assert direct.KgFactorSource.eq("metric").all()
        assert direct.kg_per_unit.eq(.001).all()
        assert factors.loc[_units(df, "Kg"), "kg_per_unit"].eq(1.).all()
        refused = conflict and spelling == "g"
        for unit, price in [("Unité", 25.), ("Sachet", 250.)]:
            cell = factors.loc[_units(df, unit)]
            assert cell.baseline_refused_spread.eq(refused).all()
            assert cell.kg_unit.isna().all()
            if refused:
                assert cell.KgFactorSource.eq("none").all()
                assert cell.kg_per_unit.isna().all()
            else:
                assert cell.KgFactorSource.eq("item_unit").all()
                np.testing.assert_allclose(cell.kg_per_unit, price / 27.5)
        assert factors.attrs["kg_factor_baseline_gate"]["rows_refused"] == (31 if refused else 0)
        q = T.food_quantities_from_acquired(df)
        assert _units(q, "Unité", "Sachet").sum() == (31 if refused else 0)
        if refused:
            with pytest.warns(T.UnpriceableRowsWarning):
                p = T.food_prices_from_acquired(df)
        else:
            p = T.food_prices_from_acquired(df)
        assert _units(p, "Unité", "Sachet").sum() == (0 if refused else 31)
        native = T.food_prices_from_acquired(df, units="unitvalue")
        for unit, price in [("Unité", 25.), ("Sachet", 250.)]:
            assert native.loc[_units(native, unit), "Price"].eq(price).all()
        pd.testing.assert_frame_equal(df, before)


def test_deciles_do_not_guarantee_a_refusal_for_conflicting_prices():
    # With fewer than 10% of reports at the low price, both deciles are
    # 3125. Agreement of the deciles does not establish a weight.
    f = T.food_kg_factors(_food("g", n_kg=5, n_gram=60))
    packages = f.loc[_units(f, "Unité", "Sachet")]
    assert packages.KgFactorSource.eq("item_unit").all()
    assert not packages.baseline_refused_spread.any()
    np.testing.assert_allclose(f.loc[_units(f, "Unité"), "kg_per_unit"], 25. / 3125.)


def test_failure_of_the_item_gate_can_leave_a_unit_fallback_in_an_earlier_wave():
    df = _food("g").reset_index()
    # Independent priced purchases of another item give a household ratio.
    old = pd.DataFrame([("A", "a", "Other food", u, "purchased", 1., bill)
                        for u, bill in [("Kg", 100.), ("Unité", 10.)]]
                       + [("A", "b", "Synthetic", "Unité", "purchased", 3., 60.)],
                       columns=df.columns)
    df = pd.concat([df, old], ignore_index=True).set_index(["t", "i", "j", "u", "s"])
    f = T.food_kg_factors(df)
    unit = f.loc[_units(f, "Unité") & (f.index.get_level_values("j") == "Synthetic")]
    assert unit.baseline_refused_spread.all()
    assert unit.KgFactorSource.eq("unit").all()
    np.testing.assert_allclose(unit.kg_per_unit, .1)
    early = T.food_kg_factors(df, serve_waves=["A"])
    pd.testing.assert_frame_equal(early, f.loc[f.index.get_level_values("t") == "A"])


@pytest.mark.parametrize("gram,refused", [("Gramme", 36), ("g", 0)])
def test_holds_and_catch_all_do_not_depend_on_the_spelling(gram, refused):
    # The current declaration follows the rename. Match the real units
    # while varying whether a usable inference exists behind the veto.
    guard = Country("Niger")._no_kg_factor_cells()
    item = "Cube alimentaire (Maggi, Jumbo, )"
    assert set(guard) == {(item, "Unité"), (item, "Sachet")}
    df = _food(gram).reset_index()
    extra = df[df.u.eq("Unité")].iloc[:5].assign(u="Autre")
    df = pd.concat([df, extra], ignore_index=True).assign(j=item)
    # Unpriced, independently weighed packages cannot affect the reference.
    measured = df[df.u.isin(["Unité", "Sachet", "Autre"])].drop_duplicates("u")
    measured = measured.assign(Quantity_kg=.05, Expenditure=np.nan, s="produced")
    df = pd.concat([df, measured], ignore_index=True).set_index(["t", "i", "j", "u", "s"])
    df.attrs["country"] = "Niger"
    f = T.food_kg_factors(df, no_kg=guard)
    mask = _units(f, "Unité", "Sachet", "Autre")
    own = df.Quantity_kg.notna().to_numpy()
    assert f.loc[own, "KgFactorSource"].eq("survey_kg").all()
    assert f.loc[mask & ~own, "KgFactorSource"].eq("none").all()
    assert not f.loc[mask, "baseline_refused_spread"].any()
    declared = f.attrs["kg_factor_declared_none"]
    other = f.attrs[T.KG_CATCH_ALL_ATTR]
    assert (declared["rows_matched"], other["rows_matched"]) == (33, 6)
    assert declared["rows_refused"] + other["rows_refused"] == refused
    q = T.food_quantities_from_acquired(df, no_kg=guard)
    assert _units(q, "Unité", "Sachet", "Autre").sum() == 36
    assert q.xs("produced", level="s").Quantity.sum() == pytest.approx(.15)


def test_volume_parser_and_declaration_are_not_new_reference_units():
    df = _food("g").iloc[:6].reset_index()
    df["u"] = ["Litre", "Sachet (25 ml)", "Bag (2 kg)", "Local", "Value", "Unknown"]
    df = df.set_index(["t", "i", "j", "u", "s"])
    opts = dict(unit_kg={"Local": 7.})
    f = T.food_kg_factors(df, **opts)
    np.testing.assert_allclose(f.kg_per_unit.iloc[:4], [1., .025, 2., 7.])
    refs = T._kg_inference_frame(df, "Quantity", "u")
    assert len(refs) == 5 and not _units(refs, "Value").any()
    assert refs.Kgs.isna().all()
    off = T.food_kg_factors(df, volume_as_mass=False, **opts)
    assert off.kg_per_unit.iloc[:2].isna().all()
    np.testing.assert_allclose(off.kg_per_unit.iloc[2:4], [2., 7.])
    iu = annotate_food(df, **opts)
    assert iu.iu.iloc[:2].eq("L").all()
    np.testing.assert_allclose(iu.Quantity_iu.iloc[:2], [2., .05])


def test_existing_report_and_label_can_disagree_as_price_references():
    # In the ladder the survey wins for both spellings. In the price fit
    # Kgs uses a recognized label first, an important experimental control.
    df = _food("g").iloc[:2].reset_index()
    df["u"] = ["Gramme", "g"]
    df = df.assign(Quantity=100., Quantity_kg=.2).set_index(["t", "i", "j", "u", "s"])
    f = T.food_kg_factors(df)
    assert f.KgFactorSource.eq("survey_kg").all()
    np.testing.assert_allclose(f.kg_per_unit, .002)
    np.testing.assert_allclose(T._kg_inference_frame(df, "Quantity", "u").Kgs, [.2, .1])
    np.testing.assert_allclose(T.food_quantities_from_acquired(df).Quantity, .2)


def test_volume_opt_out_can_still_infer_but_never_anchors_a_gram():
    # #2090. A price-equivalent estimate under the opt-out has no bearing
    # on the litres recorded by the instrument.
    df = _food("Gramme", bill=2.20).reset_index()
    oil = "Sachet (25 ml)"
    df.loc[df.u.eq("Unité"), "u"] = oil
    df = df.set_index(["t", "i", "j", "u", "s"])
    mask = _units(df, oil)
    default = T.food_kg_factors(df)
    off = T.food_kg_factors(df, volume_as_mass=False)
    assert default.loc[mask, "KgFactorSource"].eq("metric").all()
    np.testing.assert_allclose(default.loc[mask, "kg_per_unit"], .025)
    assert off.loc[mask, "KgFactorSource"].eq("item_unit").all()
    np.testing.assert_allclose(off.loc[mask, "kg_per_unit"], 25. / 27.5)
    iu = annotate_food(df)
    assert iu.loc[mask, "iu"].eq("L").all()
    np.testing.assert_allclose(iu.loc[mask, "Quantity_iu"], .05)
    # #2444. A metric restatement must not become an independent weight.
    tagged = df.assign(Quantity_kg=np.where(mask, .05, np.nan),
                       Derivation=np.where(mask, "Nigeria::food_acquired::w2-metric-unit", ""))
    prepared = T._kg_inference_frame(tagged, "Quantity", "u")
    assert prepared.loc[mask, "Kgs"].isna().all()
    pd.testing.assert_frame_equal(off, T.food_kg_factors(tagged, volume_as_mass=False))


def test_rounded_evidence_and_withheld_counts_stay_distinct():
    # #1725. No earlier-wave donor in this example. The withheld count
    # has a different key and must never produce a quantity.
    key = "Guinea-Bissau::food_acquired::"
    df = _food("Gramme").reset_index()
    df.loc[df.u.eq("Sachet"), "Quantity"] = 4.
    df["Derivation"] = key + "s07b-quantities-rounded-to-even"
    gap = df.loc[df.u.eq("Unité")].iloc[:1].assign(
        i="gap", Quantity=np.nan, Expenditure=np.nan,
        Derivation=key + "s07bq03a-rounded-to-zero-withheld")
    df = pd.concat([df, gap]).set_index(["t", "i", "j", "u", "s"])
    f = T.food_kg_factors(df)
    direct = _units(df, "Kg", "Gramme")
    assert f.loc[direct, "KgFactorSource"].eq("metric").all()
    assert f.loc[~direct, "KgFactorSource"].eq("none").all()
    assert f.loc[~direct, "kg_per_unit"].isna().all()
    record = f.attrs["kg_factor_evidence"]["rounded"]
    assert record["rows_excluded"] == record["positive_reports"] == 100
    assert record["direct"] == 69
    assert record["inferred"] == 0
    assert record["without_factor"] == 31
    assert not record["borrowed_from"]
    assert "gap" not in T.food_quantities_from_acquired(df).index.get_level_values("i")

    # Change only the evidence key. The same quantities now support the
    # original price ratio, even for the unreported count's unit.
    control = df.copy()
    control.loc[control.Derivation.eq(key + "s07b-quantities-rounded-to-even"), "Derivation"] = ""
    f = T.food_kg_factors(control)
    assert "rounded" not in f.attrs["kg_factor_evidence"]
    assert f.loc[_units(control, "Unité"), "KgFactorSource"].eq("item_unit").all()
    assert f.kg_per_unit.iloc[-1] == pytest.approx(25. / 27.5)
    assert "gap" not in T.food_quantities_from_acquired(control).index.get_level_values("i")
