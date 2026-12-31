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
        _line("unmatched", 10., 2500., coverage="unmatched"),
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


@pytest.mark.parametrize("joint", [False, True])
@pytest.mark.parametrize("incomplete", [False, True])
@pytest.mark.parametrize("override", [False, True])
@pytest.mark.parametrize("validate", [False, True])
def test_the_only_marker_can_be_outside_the_sale_report(joint, incomplete, override, validate):
    unmarked = _crop(_line("train"), _line("check")).drop(columns=FLAGS)
    if incomplete:
        witness = _crop(_line("no key")).reset_index()
        witness["v"] = pd.NA
        witness = witness.set_index(unmarked.index.names)
    else:
        witness = _crop(_line("no sale", 0., 0., "no", "blank"))
    sparse = pd.concat([unmarked, witness])
    pooled = pd.concat({"Sparse": sparse, "Plain": unmarked}, names=["country"])
    report = _report(_fit(pooled, joint, held=["check"], override=override, validate=validate))
    assert set(FLAGS) <= set(report)
    unseen = report.xs("Sparse", level="country")
    assert len(unseen) == 2 and unseen.evaluation.eq("unknown").all()
    assert unseen.check_ratio.isna().all()
    other = report.xs("Plain", level="country")
    assert other.evaluation.tolist() == ["in_fit", "held_out"]
    assert other.check_ratio.notna().tolist() == [False, True]


@pytest.mark.parametrize("joint", [False, True])
@pytest.mark.parametrize("source", ["column", "attribute"])
def test_callers_cannot_hide_malawi_behind_a_country_argument(joint, source):
    crop = _crop(_line("train"), _line("check")).drop(columns=FLAGS)
    if source == "column":
        crop["country"] = "MWI"
    else:
        crop.attrs["country"] = "MW"
    with pytest.raises(ValueError, match="consistent country"):
        _fit(crop, joint, held=["check"], country="Plain", override=True, validate=True)
    same = _report(_fit(crop, joint, held=["check"], country="Malawi"))
    assert same.evaluation.eq("unknown").all() and same.check_ratio.isna().all()


def _supplier(rows, quantity, value, state):
    """Supply a quoted price and independent bills without either fit adapter."""
    terms = dict(period="T", market="A", good="grain", form="dry", stage="producer",
                 unit="kg", currency="XTS")
    cells = rows.index.to_frame(index=False)[["country", "t"]].drop_duplicates()
    keys = [dict(**c, **terms) for c in cells.to_dict("records")]
    prices = pd.DataFrame([dict(**key, lot=1, price=625., price_status="quoted",
                                price_se_log=None, price_n=1, price_places=("A",),
                                price_periods=("T",)) for key in keys])
    conversions = pd.DataFrame([dict(
        **key, u="kg", factor=1., factor_status="exact", factor_se_log=0.,
        factor_n=None, factor_places=(), factor_periods=(), price_equivalent=None,
        equivalent_se_log=None, price_equivalent_cov_log=None, native_price=625.,
        native_status="quoted", native_price_se_log=None, native_n=1,
        native_places=("A",), native_periods=("T",)) for key in keys])
    manifest = dict(method="quotes", version="1", evidence_id="test", options={},
                    domain={"terms": "test"}, lot_rule="constant", native_rule="constant",
                    uncertainty="unavailable", validation="independent")
    targets = pd.DataFrame(dict(**terms, lot=1, u="kg", evaluation=state,
                                group=[f"group-{n}" for n in range(len(rows))]), index=rows.index)
    view = dict(rows=rows, targets=targets, quantity=quantity, value=value, source_id="test")
    return Metrology.from_tables(manifest, prices=prices, conversions=conversions,
                                 reports={("crop_production", "sale"): view})


@pytest.mark.parametrize("state", ["external", "held_out"])
@pytest.mark.parametrize("names", ["native", "aliases", "conflict"])
def test_supplied_sale_checks_observe_coverage_even_after_reopening(state, names, tmp_path):
    quantity, value = "Quantity_sold", "Value_sold"
    marked = _crop(_line("eligible"), _line("no", gate="no"), _line("mixed", gate="mixed"),
                   _line("unknown", gate="unknown"), _line("partial", coverage="partial"),
                   _line("disjoint", coverage="disjoint"), _line("unmatched", coverage="unmatched"),
                   _line("missing", gate=pd.NA, coverage=pd.NA))
    legacy = marked.iloc[:1].drop(columns=FLAGS)
    rows = pd.concat({"Malawi": marked, "mWi": legacy, "MW": legacy, "Plain": legacy},
                     names=["country"])
    if names == "aliases":
        rows = rows.rename(columns={quantity: "count", value: "bill"})
        quantity, value = "count", "bill"
    elif names == "conflict":
        rows["bill"] = rows[value] * 2
        value = "bill"
    fit = _supplier(rows, quantity, value, state)
    report = _report(fit)
    expected = [names != "conflict"] + [False] * 9 + [True]
    assert report.check_ratio.notna().tolist() == expected
    assert report.check_status.tolist() == ["compared" if ok else "unknown" for ok in expected]
    assert report.evaluation.eq(state).all()
    assert report.native_value.eq(rows[value]).all()
    assert report.native_quantity.eq(rows[quantity]).all()
    path = tmp_path / "model"
    fit.save(path)
    pd.testing.assert_frame_equal(report, _report(Metrology.open(path, expected_id=fit.fit_id)))


@pytest.mark.parametrize("state", ["external", "held_out"])
@pytest.mark.parametrize("field,quantity,value", [
    ("Quantity_sold", "alternate", "Value_sold"),
    ("Value_sold", "Quantity_sold", "alternate"),
])
def test_redundant_supplier_amounts_must_agree_exactly(field, quantity, value, state, tmp_path):
    large = 2**60
    # A float comparison alone accepts the first two pairs.
    pairs = [(large, large + 1), (large + 1, float(large)),
             (str(large + 1), large), ("2.5000000000000001", 2.5),
             (large + 1, large + 1), (large, float(large)),
             (str(large), float(large)), (4, 4.), ("2.50", 2.5), ("0.1", 0.1)]
    crop = _crop(*[_line(f"sale-{n}") for n in range(len(pairs))])
    rows = pd.concat({"Malawi": crop}, names=["country"])
    rows[field] = pd.Series([a for a, _ in pairs], dtype=object, index=rows.index)
    rows["alternate"] = pd.Series([b for _, b in pairs], dtype=object, index=rows.index)
    fit = _supplier(rows, quantity, value, state)
    report = _report(fit)
    assert report.check_status.tolist() == ["unknown"] * 4 + ["compared"] * 6
    assert report.check_ratio.notna().tolist() == [False] * 4 + [True] * 6
    pd.testing.assert_frame_equal(report[[field, "alternate"]], rows[[field, "alternate"]])
    path = tmp_path / "model"
    fit.save(path)
    pd.testing.assert_frame_equal(report, _report(Metrology.open(path, expected_id=fit.fit_id)))


def test_querying_one_wave_keeps_supplier_evidence_from_the_rest():
    marked = _crop(_line("complete"))
    thin = marked.drop(columns=FLAGS).reset_index().assign(t="other").set_index(marked.index.names)
    rows = pd.concat({"Sparse": pd.concat([marked, thin]), "Plain": thin}, names=["country"])
    fit = _supplier(rows, "Quantity_sold", "Value_sold", "external")
    direct = fit.measurements("crop_production", role="sale", waves=["other"])
    assert direct.check_ratio.notna().tolist() == [False, True]
    pd.testing.assert_frame_equal(direct, _report(fit).xs("other", level="t", drop_level=False))


def _market():
    # Exactly enough on both sides to price a basket at 500 / 200 = 2.5 kg.
    kg = [_line(f"kg{k}", 1., 200.) for k in range(5)]
    baskets = [_line(f"basket{k}", 1., 500., unit="basket") for k in range(5)]
    crop = _crop(*kg, *baskets, _line("target", 0., 0., "no", "blank"))
    return crop.assign(Quantity=10., Quantity_kg=np.nan, KgFactor=np.nan)


def _target(frame):
    return frame.xs("target", level="i").iloc[0]


@pytest.mark.parametrize("screen", [audit.audit_survey_kg_prices,
                                    audit.audit_reported_kg_factor_prices])
def test_explicit_audit_country_requires_coverage_even_without_frame_metadata(screen):
    marked = _market().assign(Quantity_kg=1200., KgFactor=120.)
    plain = marked.drop(columns=FLAGS)
    assert screen(marked, country="Malawi")
    assert screen(plain, country="Plain")
    assert not screen(plain, country="MWI")
    assert "country" not in plain.attrs
    plain.attrs["country"] = "MW"
    assert not screen(plain, country="Plain")


@pytest.mark.parametrize("field", ["Quantity_sold", "Value_sold"])
@pytest.mark.parametrize("invalid", [True, 2 + 1j, pd.Timestamp("2000-01-01"),
                                     pd.Timedelta(days=2)])
def test_malformed_amounts_cannot_back_a_price_with_an_explicit_kg_total(field, invalid):
    crop = _market()
    crop[field] = invalid
    priced = median_price_valuation(crop, [], item_keys=("crop",), kg_qty=np.ones(len(crop)))
    assert priced._unit_price.isna().all()
    # Keep the remaining numeric answers in a mixed object column.
    crop = _market().assign(Quantity_kg=1200.)
    crop[field] = crop[field].astype(object)
    crop.iloc[0, crop.columns.get_loc(field)] = invalid
    assert pd.isna(_target(audit.survey_kg_price_factors(crop)).kg_price_implied)


@pytest.mark.parametrize("donor, marker, invalid", [
    ("kg0", "Sale_gate", "mixed"),
    ("basket0", "Sale_coverage", "disjoint"),
    ("basket0", "Sale_coverage", "unmatched"),
    ("kg0", "Sale_coverage", "unmatched"),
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
        _line("unmatched", 10., coverage="unmatched"),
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
