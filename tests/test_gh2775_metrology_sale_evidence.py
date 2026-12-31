"""GH #2775. Synthetic crop sales and buyers in the two sale-price fits."""
from importlib.resources import files

import numpy as np
import pandas as pd
import pytest
import yaml

from lsms_library import Metrology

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
