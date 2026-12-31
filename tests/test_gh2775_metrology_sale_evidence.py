"""GH #2775. Synthetic sales in both price fits and crop price pools."""
from importlib.resources import files

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import Metrology, quantity_audit as audit
from lsms_library.transformations import harvest_kg_factors, median_price_valuation

FLAGS = ["Sale_gate", "Sale_coverage"]
SUSPECT = "Malawi::crop_production::sale-basis-from-price-overrule"


def _line(name, quantity=4., receipt=2500., gate="yes", coverage="complete",
          unit="kg", derivation=None):
    return dict(i=name, Quantity_sold=quantity, Value_sold=receipt, Sale_gate=gate,
                Sale_coverage=coverage, Unit_sold=unit, Derivation=derivation)


def _crop(*lines):
    frame = pd.DataFrame(lines).astype({k: "string" for k in FLAGS + ["Derivation"]})
    return frame.assign(t="T", v="A", crop="paddy", u="basket", Condition_sold="as_reported",
                        plot_id=np.arange(len(lines))).set_index(["t", "i", "v", "crop", "u", "plot_id"])


def _fit(sales, joint, *, held=(), override=False, validate=False, country="Malawi"):
    pooled = "country" in sales.index.names
    kwargs = dict(currency="MWK", validate_non_donors=validate)
    if not pooled:
        kwargs["country"] = country
    holdout = (held if isinstance(held, pd.Series) else
               pd.Series(sales.index.get_level_values("i").isin(held), index=sales.index))
    train = {"eligible": pd.Series(True, index=sales.index)} if override else {}
    if not joint:
        return Metrology.capeau_dercon_sales(sales, holdout=holdout, **train, **kwargs)
    food = pd.DataFrame({"i": ["buyer", "other"], "t": "T", "v": "A", "j": "rice",
                         "s": "purchased", "u": "kg", "Quantity": 1., "Expenditure": 800.
                         }).set_index(["t", "i", "v", "j", "u", "s"])
    if pooled:
        countries = sales.index.get_level_values("country").unique()
        food = pd.concat({country: food for country in countries}, names=["country"])
    targets = pd.DataFrame(dict(good="rice", form="as_reported", u=sales.Unit_sold,
                                holdout=holdout, **train), index=sales.index)
    return Metrology.hierarchical_capeau_dercon(
        food, penalties=[(None, None)], sales=sales, sale_targets=targets, **kwargs)


def _report(fit):
    return fit.measurements("crop_production", role="sale")


def test_sale_diagnostics_are_optional_and_never_summed():
    spec = yaml.safe_load((files("lsms_library") / "data_info.yml").read_text(encoding="utf-8"))
    for name in FLAGS:
        field = spec["Columns"]["crop_production"][name]
        assert field["type"] == "str" and field["optional"] is True
        assert not field.get("additive") and not field.get("required")


@pytest.mark.parametrize("joint", [False, True])
@pytest.mark.parametrize("override", [False, True])
@pytest.mark.parametrize("validate", [False, True])
def test_line_support_precedes_both_provenance_switches(joint, override, validate):
    unsupported = [
        _line("missing receipt", 4., np.nan, coverage="quantity_only"),
        _line("missing count", np.nan, 2500., coverage="value_only"),
        _line("reported zero", 4., 0.),
        _line("zero count", 0., 2500.),
        _line("negative count", -1., 2500.),
        _line("negative receipt", 4., -2.),
        _line("partial", 10., 2500., coverage="partial"),
        _line("disjoint", coverage="disjoint", derivation=SUSPECT),
        _line("negative", gate="no"),
        _line("mixed", gate="mixed"),
        _line("unknown", gate="unknown"),
        _line("missing gate", gate=pd.NA),
        _line("missing coverage", coverage=pd.NA),
        _line("unsupported code", coverage="unrecognized"),
        _line("missing markers", gate=pd.NA, coverage=pd.NA),
    ]
    # Duplicate every unsupported pair in a separate held-out household.
    held = [dict(row, i="held " + row["i"]) for row in unsupported]
    crop = _crop(
        _line("ordinary"), _line("two complete lines", 10., 6250.),
        _line("suspect", derivation=SUSPECT), _line("checked", receipt=3000.),
        _line("checked suspect", derivation=SUSPECT),
        _line("non-sale", 0., 0., "no", "blank"), *unsupported, *held,
    )
    fit = _fit(crop, joint, held=["checked", "checked suspect", *(r["i"] for r in held)],
               override=override, validate=validate)
    report = _report(fit)
    columns = ["Quantity_sold", "Value_sold", *FLAGS]
    wanted = crop[crop.index.get_level_values("i") != "non-sale"][columns]
    pd.testing.assert_frame_equal(report.droplevel("country")[columns], wanted)
    by_id = report.reset_index().set_index("i")
    assert set(by_id.index[by_id.evaluation == "in_fit"]) == (
        {"ordinary", "two complete lines"} | ({"suspect"} if override else set()))
    checked = {"checked"} | ({"checked suspect"} if validate else set())
    assert set(by_id.index[by_id.evaluation == "held_out"]) == checked
    assert set(by_id.index[by_id.check_ratio.notna()]) == checked
    assert by_id.loc["checked", "check_ratio"] == pytest.approx(1.2)
    opts = fit.manifest["options"]
    prov = (opts["sale_reports"] if joint else opts)["provenance"]
    assert prov["admitted_by_eligible" if override else "excluded_from_eligible"] == 1
    assert prov["validation_targets" if validate else "excluded_from_validation"] == 1


@pytest.mark.parametrize("joint", [False, True])
def test_unsupported_sales_cannot_vote_or_shift_prices_without_derivations(joint, tmp_path):
    crop = _crop(_line("anchor"), _line("container", unit="basket", receipt=5000.),
                 _line("partial", 10., 2500., coverage="partial"),
                 _line("first litre", unit="L", gate="unknown"),
                 _line("second litre", unit="L", coverage="disjoint")).drop(columns="Derivation")
    fit = _fit(crop, joint)
    changed = crop.copy()
    changed.loc[changed.index[2:], "Value_sold"] *= 1000
    other = _fit(changed, joint)
    assert fit.manifest["evidence_id"] == other.manifest["evidence_id"]
    for name in ("prices", "conversions"):
        pd.testing.assert_frame_equal(getattr(fit, name)().drop(columns="fit_id"),
                                      getattr(other, name)().drop(columns="fit_id"))
    rows = _report(fit)
    assert rows.evaluation.tolist() == ["in_fit", "in_fit", "unknown", "unknown", "unknown"]
    assert rows.xs("container", level="i").unit.item() == "kg"
    assert rows.xs("anchor", level="i").native_price.item() == pytest.approx(625.)
    path = tmp_path / "model"
    fit.save(path)
    pd.testing.assert_frame_equal(rows, _report(Metrology.open(path, expected_id=fit.fit_id)))


@pytest.mark.parametrize("joint", [False, True])
@pytest.mark.parametrize("first", [False, True])
def test_pooled_union_blanks_keep_other_providers_eligible(joint, first):
    marked = _crop(_line("ordinary"), _line("gap", coverage="partial"))
    legacy = marked.drop(columns=FLAGS)
    providers = [("Malawi", marked), ("Plain", legacy)]
    pooled = pd.concat(dict(providers if first else providers[::-1]), names=["country"])
    pooled = pooled.rename_axis(index={"crop": "j"})
    report = _report(_fit(pooled, joint))
    assert report.xs("Plain", level="country").evaluation.eq("in_fit").all()
    assert report.xs("Malawi", level="country").evaluation.tolist() == ["in_fit", "unknown"]


@pytest.mark.parametrize("joint", [False, True])
def test_unmarked_legacy_frame_and_partial_projection_are_distinct(joint):
    marked = _crop(_line("ordinary"), _line("gap", coverage="partial"))
    legacy = marked.drop(columns=FLAGS)
    report = _report(_fit(legacy, joint, country="Plain"))
    assert report.evaluation.eq("in_fit").all()
    assert not set(FLAGS).intersection(report)
    # Stale or manually narrowed Malawi frames cannot establish support.
    for missing in [*FLAGS, FLAGS]:
        narrowed = marked.drop(columns=missing)
        result = _report(_fit(narrowed, joint, held=["gap"], override=True, validate=True))
        assert result.evaluation.eq("unknown").all()
        assert result.check_ratio.isna().all()


@pytest.mark.parametrize("joint", [False, True])
def test_a_held_incomplete_report_still_withholds_its_household(joint):
    crop = _crop(_line("anchor"), _line("buyer"), _line("buyer", coverage="partial"))
    fit = _fit(crop, joint, held=crop.Sale_coverage.eq("partial"), override=True, validate=True)
    sales = _report(fit)
    assert sales.evaluation.tolist() == ["in_fit", "held_out", "unknown"]
    assert sales.check_ratio.notna().tolist() == [False, True, False]
    if joint:
        purchases = fit.measurements("food_acquired", role="acquisition")
        assert purchases.evaluation.tolist() == ["held_out", "in_fit"]


@pytest.mark.parametrize("joint", [False, True])
def test_reported_country_requires_both_markers_even_with_empty_union_columns(joint):
    sales = _crop(_line("anchor"), _line("withheld"))
    empty = sales.assign(Sale_gate=pd.NA, Sale_coverage=pd.NA)
    mixed = pd.concat({"Malawi": empty, "Plain": empty}, names=["country"])
    report = _report(_fit(mixed, joint, held=["withheld"], override=True, validate=True))
    assert report.xs("Malawi", level="country").evaluation.eq("unknown").all()
    assert report.xs("Plain", level="country").evaluation.tolist() == ["in_fit", "held_out"]
    narrowed = mixed.drop(columns=FLAGS)
    bare = _report(_fit(narrowed, joint, held=["withheld"], override=True, validate=True))
    assert bare.evaluation.equals(report.evaluation)


@pytest.mark.parametrize("label", ["Malawi", "malawi", "MWI", "MW"])
def test_explicit_single_country_attribute_cannot_bypass_unknown_evidence(label):
    crop = _crop(_line("unknown")).drop(columns=FLAGS)
    crop.attrs["country"] = label
    fit = Metrology.capeau_dercon_sales(crop, currency="MWK")
    assert _report(fit).evaluation.tolist() == ["unknown"]


def test_a_provider_using_the_markers_must_supply_both_on_each_sale():
    sales = _crop(_line("valid"), _line("unknown", gate=pd.NA, coverage=pd.NA))
    fitted = _report(_fit(sales, False, country="Another"))
    assert fitted.evaluation.tolist() == ["in_fit", "unknown"]


@pytest.mark.parametrize("joint", [False, True])
def test_empty_union_columns_do_not_change_an_unrelated_fit_id(joint):
    sales = _crop(_line("anchor"), _line("one")).drop(columns=FLAGS)
    empty = sales.assign(Sale_gate=pd.NA, Sale_coverage=pd.NA)
    assert (_fit(sales, joint, country="Plain").fit_id
            == _fit(empty, joint, country="Plain").fit_id)


def _market():
    # Exactly enough on both sides to price a basket at 500 / 200 = 2.5 kg.
    kg = [_line(f"kg{k}", 1., 200.) for k in range(5)]
    baskets = [_line(f"basket{k}", 1., 500., unit="basket") for k in range(5)]
    crop = _crop(*kg, *baskets, _line("target", 0., 0., "no", "blank"))
    return crop.assign(Quantity=10., Quantity_kg=np.nan, KgFactor=np.nan)


def _target(frame):
    return frame.xs("target", level="i").iloc[0]


@pytest.mark.parametrize("donor, marker, invalid", [
    ("kg0", "Sale_gate", "mixed"),
    ("basket0", "Sale_coverage", "disjoint"),
    ("kg0", "Sale_coverage", "partial"),
    ("basket0", "Sale_gate", pd.NA),
])
def test_a_suspect_fifth_sale_cannot_support_either_side_of_a_price_check(donor, marker, invalid):
    crop = _market()
    crop.attrs["country"] = "Malawi"
    measured = crop.assign(KgFactor=2.5, Quantity_kg=25.)
    screens = [audit.survey_kg_price_factors, audit.reported_kg_factor_price_factors]
    for screen in screens:
        assert _target(screen(measured)).kg_price_implied == pytest.approx(2.5)
    # A household without sales can receive a weight based on eligible donors.
    target = _target(harvest_kg_factors(crop, price_implied=True))
    assert target.KgFactorSource == "price_implied"
    assert (target.kg_price_n_kg, target.kg_price_n_unit) == (5, 5)
    for df in (crop, measured):
        df.loc[df.index.get_level_values("i") == donor, marker] = invalid
    for screen in screens:
        assert pd.isna(_target(screen(measured)).kg_price_implied)
    assert _target(harvest_kg_factors(crop, price_implied=True)).KgFactorSource == "none"


@pytest.mark.parametrize("explicit_kg", [False, True])
@pytest.mark.parametrize("weighted", [False, True])
def test_median_uses_matched_prices_only_but_values_every_recipient(explicit_kg, weighted):
    crop = _crop(
        _line("anchor"), _line("partial", 10., coverage="partial"),
        _line("disjoint", 10., coverage="disjoint"), _line("no", 10., gate="no"),
        _line("observed zero", 0., 2500.), _line("inferred zero", 0., 0., "no", "blank"),
    ).assign(Quantity=3., weight=1., condition="as_reported", country="Malawi")
    # Supplying even a positive denominator cannot repair an unqualified pair.
    kg = crop.Quantity_sold.where(crop.Quantity_sold > 0, 10.) if explicit_kg else None
    valued = median_price_valuation(
        crop, ["v"], item_keys=("crop", "condition"), kg_qty=kg,
        weight_col="weight" if weighted else None, donor_keys={"condition": "Condition_sold"})
    assert valued.index.equals(crop.index)
    assert valued._unit_price.eq(625.).all()
    assert valued.Value.eq(1875.).all()


@pytest.mark.parametrize("drop", [*FLAGS, FLAGS])
def test_stale_malawi_prices_are_refused_even_in_a_mixed_market(drop):
    sales = _market().drop(columns=drop)
    legacy = _market().drop(columns=FLAGS)
    pooled = pd.concat({"Malawi": sales, "Plain": legacy}, names=["country"])
    # Even an entirely blank union column must leave the other country alone.
    for frame in (pooled, pooled.assign(Sale_gate=pd.NA, Sale_coverage=pd.NA)):
        factors = harvest_kg_factors(frame, price_implied=True)
        prices = median_price_valuation(frame, [], item_keys=("crop",), kg_qty=frame.Quantity_sold)
        for provider, source in [("Malawi", "none"), ("Plain", "price_implied")]:
            assert _target(factors.xs(provider, level="country")).KgFactorSource == source
        assert prices.xs("Malawi", level="country")._unit_price.isna().all()
        assert prices.xs("Plain", level="country")._unit_price.eq(350.).all()


def test_a_custom_value_pool_and_an_unmarked_generic_market_keep_their_rules():
    legacy = _market().drop(columns=FLAGS)
    assert _target(harvest_kg_factors(legacy, price_implied=True)).KgFactorSource == "price_implied"
    sales = legacy.assign(custom_value=legacy.Value_sold)
    sales.attrs["country"] = "Malawi"
    assert _target(harvest_kg_factors(sales, price_implied=True)).KgFactorSource == "none"
    valued = median_price_valuation(sales, [], item_keys=("crop",), kg_qty=sales.Quantity_sold)
    assert valued._unit_price.isna().all()
    custom = median_price_valuation(sales, [], item_keys=("crop",), kg_qty=sales.Quantity_sold,
                                    value_col="custom_value")
    assert custom._unit_price.eq(350.).all()
