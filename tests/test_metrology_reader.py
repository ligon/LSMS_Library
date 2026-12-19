"""Version 1 Metrology results supplied entirely from synthetic tables."""
import hashlib
import json
import os

import numpy as np
import pandas as pd
from pandas.testing import assert_frame_equal
import pytest

import lsms_library as ll
from lsms_library.metrology import PRICE_KEY, UNIT_KEY, Metrology


TERMS = dict(period="p1", market="town", good="grain", form="dry",
             stage="retail", unit="kg", currency="XTS")
CELL = dict(country="A", t="t1", **TERMS)
ROLE = ("food_acquired", "acquisition")


def catalogues(*, weighed=False):
    """Two methods agree on the native price and disagree on the kg answer."""
    manifest = dict(
        method="scale" if weighed else "bills", version="1", evidence_id="sample",
        domain={"terms": "Dry grain in XTS at retail"},
        options={"pool": {"periods": ["p0", "p1"]}},
        lot_rule="exact" if weighed else "constant",
        native_rule="one" if weighed else "constant",
        uncertainty="Log standard errors when available", validation="By household",
    )
    price = dict(
        **CELL, lot=1, price=25. if weighed else 20.,
        price_status="quoted" if weighed else "estimated",
        price_se_log=None if weighed else .3, price_n=2,
        price_places=("town",), price_periods=("p0", "p1"),
    )
    sack = dict(
        **CELL, u="sack", factor=4. if weighed else None,
        factor_status="weighed" if weighed else "price_equivalent_only",
        factor_se_log=None, price_equivalent=None if weighed else 5.,
        equivalent_se_log=None if weighed else .4,
        price_equivalent_cov_log=None if weighed else 0.,
        factor_n=1, factor_places=("town",), factor_periods=("p0", "p1"),
        native_price=100., native_status=price["price_status"],
        native_price_se_log=None if weighed else .5, native_n=1,
        native_places=("town",), native_periods=("p1",),
    )
    gram = dict(
        sack, u="g", factor=.001, factor_status="exact", factor_se_log=0.,
        factor_n=None, factor_places=(), factor_periods=(),
        price_equivalent=None, equivalent_se_log=None, price_equivalent_cov_log=None,
        native_price=price["price"] / 1000, native_price_se_log=price["price_se_log"],
    )
    other = dict(price, country="B", t="t0", period="p0")
    return manifest, pd.DataFrame([other, price]), pd.DataFrame([sack, gram])


def report():
    index = pd.MultiIndex.from_arrays(
        [["A"] * 5, ["t1"] * 5, ["a", "a", "b", "c", "d"], [2, 1, 1, 1, 1]],
        names=["country", "t", "i", "visit"],
    )
    rows = pd.DataFrame({
        "Quantity": pd.array([1, 2, 500, 0, None], dtype="Int32"),
        "Expenditure": np.array([200, 200, 10, 0, np.nan], dtype="float32"),
        "Price": pd.array([7, None, None, None, None], dtype="Float64"),
    }, index=index)
    mapping = pd.DataFrame(dict(
        **TERMS, u=["sack", "sack", "g", "sack", "sack"], lot=1,
        evaluation=["held_out", "external", "in_fit", "external", "unknown"],
        group=["a", "a", "b", "c", "d"],
    ), index=index)
    return dict(rows=rows, targets=mapping, quantity="Quantity", value="Expenditure",
                source_id="purchases")


def supply(*, weighed=False, views=None):
    manifest, prices, conversions = catalogues(weighed=weighed)
    return ll.Metrology.from_tables(manifest, prices=prices, conversions=conversions,
                                    reports=views)


def test_saved_result_is_pinned_private_immutable_and_discoverable(tmp_path):
    assert ll.Metrology is Metrology
    source = report()
    first = supply(views={ROLE: source})
    second = supply(weighed=True)
    assert first.fit_id != supply().fit_id
    assert first.manifest["schema"] == "lsms-metrology/1"
    assert first.manifest["reports"][0]["keys"] == list(source["rows"].index.names)
    source["rows"]["Quantity"] = -1
    first.manifest["options"]["pool"].clear()
    returned = first.prices()
    returned.loc[:, "price"] = -1
    assert first.manifest["options"]["pool"]["periods"] == ["p0", "p1"]
    assert first.measurements(ROLE[0], role=ROLE[1]).Quantity.iloc[0] == 1
    assert first.prices().price.eq(20).all()

    assert Metrology.catalog(tmp_path).empty
    path = tmp_path / "b.json"
    first.save(path)
    second.save(tmp_path / "a.json")
    first.save(tmp_path / "extra.data")
    if os.name == "posix":
        assert path.stat().st_mode & 0o077 == 0
    with pytest.raises(FileExistsError):
        first.save(path)
    catalog = Metrology.catalog(tmp_path)
    assert catalog.fit_id.tolist() == [second.fit_id, first.fit_id]
    assert catalog.domain_id.nunique() == 1
    assert Metrology.open(path, expected_id=first.fit_id) == first
    with pytest.raises(ValueError, match="ID"):
        Metrology.open(path, expected_id=second.fit_id)
    envelope = json.loads(path.read_text())
    envelope["content"]["manifest"]["method"] = "different"
    path.write_text(json.dumps(envelope))
    with pytest.raises(ValueError, match="ID"):
        Metrology.catalog(tmp_path)


def test_open_revalidates_a_rehashed_invalid_result(tmp_path):
    path = tmp_path / "invalid.json"
    supply().save(path)
    envelope = json.loads(path.read_text())
    body = envelope["content"]
    prices = body["prices"]
    prices["data"][0][prices["columns"].index("price")] = -1
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":")).encode()
    envelope["fit_id"] = hashlib.sha256(canonical).hexdigest()
    path.write_text(json.dumps(envelope))
    with pytest.raises(ValueError, match="price"):
        Metrology.open(path)


@pytest.mark.parametrize("name,key", [("prices", PRICE_KEY), ("conversions", UNIT_KEY)])
def test_feature_is_a_slice_of_one_fit_including_support_and_uncertainty(name, key):
    fit = supply()
    view = fit.feature(name=name)
    other = ll.Feature(name, provider=fit)
    full = getattr(fit, name)().set_index(key)
    assert view.countries == sorted(set(full.index.get_level_values("country")))
    assert view.columns == list(full)
    assert fit.fit_id in repr(view) and fit.fit_id in view.__doc__
    assert_frame_equal(view(), full)
    assert_frame_equal(other(currency="column"), full.reset_index("currency"), check_like=True)
    selected = full.index.get_level_values("country") == "A"
    assert_frame_equal(view(["A"], waves=["t1"]), full[selected], check_exact=True)
    for empty in (view([]), view(waves=[]), view(waves=["absent"])):
        assert_frame_equal(empty, full.iloc[:0])
        assert empty.attrs["fit_id"] == fit.fit_id
    with pytest.raises(TypeError):
        view(role="unused")
    with pytest.raises(ValueError):
        view(currency=None)
    with pytest.raises(TypeError):
        view(countries="A")
    with pytest.raises(ValueError):
        view(waves=[" t1"])


def test_currency_cannot_be_removed_from_a_distinguishing_key():
    m, p, k = catalogues()
    more = pd.concat([p, p.iloc[[0]].assign(currency="ALT")])
    view = Metrology.from_tables(m, prices=more, conversions=k).feature("prices")
    assert view().index.is_unique
    with pytest.raises(ValueError, match="Duplicate"):
        view(currency="column")


def test_compare_preserves_requests_and_distinguishes_missing_keys_and_zero_support():
    bills, scale = supply(), supply(weighed=True)
    index = pd.MultiIndex.from_tuples([(1, n) for n in [3, 1, 2, 5, 4]], names=["i", "request"])
    targets = pd.DataFrame(dict(**CELL, lot=[1, 1, 50, 1, None]), index=index)
    targets.loc[(1, 5), "good"] = "unknown"
    result = Metrology.compare([bills, scale], "prices", targets)
    assert result.index.names == ["fit_id", "i", "request"]
    for fit in (bills, scale):
        part = result.loc[fit.fit_id]
        assert_frame_equal(part[PRICE_KEY], targets)
        assert part.method.eq(fit.manifest["method"]).all()
        assert part.price_status.iloc[-2:].tolist() == ["unsupported", "missing_key"]
        assert part.price_n.iloc[-2] == 0 and pd.isna(part.price_n.iloc[-1])
        assert part.price_periods.iloc[-2:].tolist() == [(), ()]
    assert result.loc[bills.fit_id].price.iloc[:3].tolist() == [20., 20., 20.]
    assert pd.isna(result.loc[scale.fit_id].price.iloc[2])
    units = pd.DataFrame([dict(**CELL, u="sack")])
    pair = Metrology.compare([bills, scale], "conversions", units)
    assert pair.native_price.tolist() == [100., 100.]
    assert pair.price_equivalent.iloc[0] == 5 and pd.isna(pair.factor.iloc[0])
    assert pair.factor.iloc[1] == 4 and pd.isna(pair.price_equivalent.iloc[1])
    with pytest.raises(ValueError, match="distinct"):
        Metrology.compare([bills, bills], "prices", targets)
    m, p, k = catalogues()
    m["domain"]["terms"] = "Different population"
    different = Metrology.from_tables(m, prices=p, conversions=k)
    with pytest.raises(ValueError, match="domain"):
        Metrology.compare([bills, different], "prices", targets)


def test_invalid_requests_are_errors_even_when_no_catalogue_cell_matches():
    fit = supply()
    request = pd.DataFrame([dict(**CELL, lot=1)])
    for bad in (request.drop(columns="period"), request.assign(extra=True),
                pd.concat([request] * 2), request.rename_axis("fit_id"),
                request.set_axis([None]), request.assign(good=" "),
                request.assign(unit="lb"), request.assign(lot=True),
                request.assign(lot=-1), request.assign(lot=np.inf), request.assign(lot="1")):
        with pytest.raises(ValueError):
            fit.prices(bad)
    with pytest.raises(TypeError):
        fit.prices(request, countries=["A"])
    with pytest.raises(ValueError, match="dimensions"):
        fit.conversions(pd.DataFrame([dict(**CELL, u="ml")]))


def test_report_quantities_validation_and_native_grain():
    source = report()
    fit = supply(views={ROLE: source})
    amounts = fit.measurements(ROLE[0], role=ROLE[1])
    original = source["rows"]
    assert_frame_equal(amounts[original.columns], original, check_exact=True)
    assert amounts.index.droplevel("visit").has_duplicates
    assert amounts.check_status.tolist() == ["compared", "compared", "in_fit", "no_pair", "unknown"]
    assert amounts.check_ratio.iloc[:2].tolist() == [2, 1]
    assert amounts.check_ratio.iloc[2:].isna().all()
    assert amounts.quantity_as_coded.dropna().tolist() == [.5]
    assert amounts.physical_quantity.isna().all()
    assert amounts.equivalent_quantity.dropna().tolist() == [5, 10, 0]

    view = fit.feature("measurements")
    kw = dict(table=ROLE[0], role=ROLE[1])
    assert view.countries == ["A"]
    assert set(view.columns) <= set(amounts)
    assert_frame_equal(view(currency="column", **kw), amounts)
    assert_frame_equal(view(**kw), amounts.set_index("currency", append=True))
    assert_frame_equal(view(waves=[], currency="column", **kw), amounts.iloc[:0])
    with pytest.raises(TypeError):
        view(table=ROLE[0])
    with pytest.raises(KeyError):
        view(table=ROLE[0], role="other")

    measured = supply(weighed=True, views={ROLE: source}).measurements(**kw)
    assert measured.physical_quantity.dropna().tolist() == [4, 8, 0]
    assert measured.equivalent_quantity.isna().all()
    assert measured.check_status.iloc[1] == "unsupported_count"
    assert pd.isna(measured.check_ratio.iloc[1])


def test_report_decodes_the_result_only_once_per_query(monkeypatch):
    fit = supply(views={ROLE: report()})
    payloads = []
    loads = json.loads

    def record_load(data, *args, **kwargs):
        if data == fit._payload:
            payloads.append(data)
        return loads(data, *args, **kwargs)

    monkeypatch.setattr(json, "loads", record_load)
    result = fit.measurements(ROLE[0], role=ROLE[1])
    assert len(payloads) == 1
    assert result.attrs["fit_id"] == fit.fit_id


def test_role_specific_volume_preserves_original_unit_bill_and_mixed_source_ids(tmp_path):
    m, p, k = catalogues(weighed=True)
    liquid = dict(TERMS, good="oil", form="liquid", unit="L")
    m["domain"] = {"terms": "Oil by litre at retail"}
    p = p.assign(**liquid)
    k = k.iloc[[1]].assign(**liquid, u="ml")
    index = pd.MultiIndex.from_arrays(
        [["A", "A"], ["t1", "t1"], pd.Index([2**53 + 1, 1.5], dtype=object), ["kg", "kg"]],
        names=["country", "t", "plot", "u"],
    )
    rows = pd.DataFrame(dict(Applied=[250, 500], Purchase_bill=[10, 20]), index=index)
    targets = pd.DataFrame(dict(liquid, lot=1, u="ml", evaluation="external", group=None),
                           index=index)
    view = dict(rows=rows, targets=targets, quantity="Applied", value=None, source_id="inputs")
    fit = Metrology.from_tables(m, prices=p, conversions=k,
                                reports={("plot_inputs", "application"): view})
    path = tmp_path / "inputs.json"
    fit.save(path)
    result = Metrology.open(path, expected_id=fit.fit_id).measurements(
        "plot_inputs", role="application")
    assert_frame_equal(result[rows.columns], rows, check_exact=True)
    assert result.native_unit.eq("ml").all() and result.unit.eq("L").all()
    assert result.quantity_as_coded.tolist() == [.25, .5]
    assert result.native_value.isna().all() and result.check_status.eq("no_pair").all()


@pytest.mark.parametrize("same_bill", [False, True])
def test_training_cannot_be_validation_across_roles(same_bill):
    trained, held = report(), report()
    trained["targets"]["evaluation"] = "in_fit"
    held["targets"]["evaluation"] = "held_out"
    if same_bill:
        held["targets"]["group"] = "different"
    else:
        held["value"] = "Price"
    with pytest.raises(ValueError, match="group or bill"):
        supply(views={ROLE: trained, (ROLE[0], "sale"): held})


def test_report_keys_fields_and_dependencies_must_be_explicit():
    source = report()
    rows, mapping = source["rows"], source["targets"]
    for bad in (dict(rows=rows.assign(native_quantity=3)),
                dict(targets=mapping.iloc[::-1]), dict(targets=mapping.assign(group=None)),
                dict(rows=pd.concat([rows, rows])), dict(value="Quantity"),
                dict(rows=rows.assign(item=pd.Categorical(["a"] * len(rows))))):
        with pytest.raises(ValueError):
            supply(views={ROLE: dict(source, **bad)})
    with pytest.raises(ValueError, match="report"):
        supply(views={"ab": source})


def test_report_and_nullable_support_round_trip_without_float_coercion(tmp_path):
    m, p, k = catalogues()
    large = 2**53 + 1
    k["factor_n"] = pd.array([large, None], dtype="Int64")
    source = report()
    rows = source["rows"]
    rows["code"] = pd.array([large, 2, None, 4, 5], dtype="UInt64")
    rows["entry"] = np.array([np.int64(large), np.float32(.2), None, "a", np.bool_(1)],
                             dtype=object)
    rows["flag"] = pd.array([True, False, None, True, False], dtype="boolean")
    rows["small"] = np.arange(len(rows), dtype="int16")
    fit = Metrology.from_tables(m, prices=p, conversions=k, reports={ROLE: source})
    path = tmp_path / "fit.json"
    fit.save(path)
    restored = Metrology.open(path, expected_id=fit.fit_id)
    assert restored.conversions().factor_n.iloc[0] == large
    assert pd.isna(restored.conversions().factor_n.iloc[1])
    result = restored.measurements(ROLE[0], role=ROLE[1])
    assert_frame_equal(result[rows.columns], rows, check_exact=True)


def test_bulk_price_cannot_change_the_one_unit_equivalent():
    m, p, k = catalogues()
    m.update(lot_rule="exact", native_rule="one")
    p = pd.concat([p, p.iloc[[1]].assign(lot=50, price=15.)])
    source = report()
    source["targets"]["lot"] = 50
    fit = Metrology.from_tables(m, prices=p, conversions=k, reports={ROLE: source})
    first, second = fit.measurements(ROLE[0], role=ROLE[1]).iloc[:2].itertuples()
    assert first.reference_price == 15 and first.anchor_price == 20
    assert first.equivalent_quantity == 5
    assert pd.isna(second.equivalent_quantity)


@pytest.mark.parametrize("field,bad", [
    ("price_equivalent", 10.), ("native_price", 200.), ("equivalent_se_log", None),
    ("price_equivalent_cov_log", -.13), ("price_equivalent_cov_log", .1),
    ("native_price_se_log", 1.), ("factor", 1.), ("native_n", -1),
    ("factor_n", .5), ("factor_places", ()), ("factor_periods", ("p1", "p1")),
])
def test_reject_inconsistent_factors_uncertainty_and_support(field, bad):
    m, p, k = catalogues()
    k.at[0, field] = bad
    with pytest.raises(ValueError):
        Metrology.from_tables(m, prices=p, conversions=k)


def test_reject_inconsistent_metric_schedules_and_manifest():
    m, p, k = catalogues()
    for bad in (p.assign(price=21.), p.assign(price_se_log=.4),
                pd.concat([p, p.iloc[[0]]]), p.assign(price_n=2**63)):
        with pytest.raises(ValueError):
            Metrology.from_tables(m, prices=bad, conversions=k)
    for changes in (dict(domain_id="wrong"), dict(options={"bad": [{1: "a"}]}),
                    dict(options={"bad": (1, 2)}), dict(options={"bad": np.inf})):
        with pytest.raises(ValueError):
            Metrology.from_tables(dict(m, **changes), prices=p, conversions=k)


def acquisition(raw, mapped="sack", mass=None, *, unit="kg", quantity="Quantity"):
    index = pd.MultiIndex.from_tuples(
        [("A", "t1", "1", "grain", raw, "purchased")],
        names=["country", "t", "i", "j", "u", "s"])
    rows = pd.DataFrame(dict(Quantity=2., Count=3., Expenditure=200., Quantity_kg=mass),
                        index=index)
    targets = pd.DataFrame([dict(TERMS, u=mapped, unit=unit, lot=1.,
                                 evaluation="external", group="a")], index=index)
    return dict(rows=rows, targets=targets, quantity=quantity, value="Expenditure",
                source_id="supply")


@pytest.mark.parametrize("args", [
    dict(raw="g", mapped="kg"), dict(raw="kg", mapped="L", unit="L"),
    dict(raw="Bag (50 kg)", mapped="kg"), dict(raw="sack", quantity="Count"),
])
def test_acquisition_cannot_redefine_a_reported_size_or_count(args):
    with pytest.raises(ValueError, match="stated unit|acquisition count"):
        supply(views={ROLE: acquisition(**args)})


@pytest.mark.parametrize("weighed", [False, True])
def test_supplied_factors_obey_the_same_food_exclusions_and_priority(weighed):
    for raw, mass in [("sack", 0.), ("sack", -2.), (" Value ", None),
                      ("L or kg", None), ("Unknown", None)]:
        fit = supply(weighed=weighed, views={ROLE: acquisition(raw, mass=mass)})
        checked = fit.measurements(ROLE[0], role=ROLE[1])
        assert checked[["equivalent_quantity", "physical_quantity", "check_ratio"]].isna().all().all()
        assert fit.feature("food_quantities")(units="iu").empty
        assert fit.feature("food_acquired")(units="iu").iu_source.item() == "unsupported"
    fit = supply(weighed=weighed, views={ROLE: acquisition("local", "g", 9.)})
    annotated = fit.feature("food_acquired")(units="iu")
    assert annotated.Quantity_kg.item() == 9.
    assert annotated.Quantity_iu.item() == .002
    assert annotated.iu_rung.item() == "metric_vs_survey_kg"
    assert fit.feature("food_quantities")(units="iu").Quantity.item() == .002


@pytest.mark.parametrize("price", [1e-200, 1e200])
def test_extreme_bills_can_have_a_representable_validation_ratio(price):
    manifest, prices, conversions = catalogues(weighed=True)
    conversions.loc[0, "native_price"] = price
    view = acquisition("sack")
    view["rows"]["Quantity"] = 1 / price
    view["rows"]["Expenditure"] = price
    fit = Metrology.from_tables(dict(manifest, native_rule="constant"), prices=prices,
                                conversions=conversions, reports={ROLE: view})
    result = fit.measurements(ROLE[0], role=ROLE[1])
    assert result.check_ratio.item() == pytest.approx(price, abs=0)


@pytest.mark.parametrize("spelling", ["1 kg", "500 g", "2 L"])
@pytest.mark.parametrize("weighed", [True, False])
def test_suppliers_cannot_change_defined_sizes_into_fitted_or_weighed_factors(spelling, weighed):
    manifest, prices, conversions = catalogues(weighed=weighed)
    conversions.loc[0, "u"] = spelling
    with pytest.raises(ValueError, match="dimensions|Defined units"):
        Metrology.from_tables(manifest, prices=prices, conversions=conversions)


def test_anchor_counts_are_optional_and_a_result_without_them_keeps_its_id(tmp_path):
    # Issue 2136. A supplier that omits the counts stores nothing new, so a
    # result saved before they existed reopens with the same fit ID.
    m, p, k = catalogues()
    fit = Metrology.from_tables(m, prices=p, conversions=k, reports={ROLE: report()})
    body = json.loads(fit._payload)
    assert "price_anchor_n" not in body["prices"]["columns"]
    assert "factor_anchor_n" not in body["conversions"]["columns"]
    path = tmp_path / "fit.json"
    fit.save(path)
    restored = Metrology.open(path, expected_id=fit.fit_id)
    assert restored.prices().price_anchor_n.isna().all()
    assert restored.conversions().factor_anchor_n.isna().all()
    checks = restored.measurements(ROLE[0], role=ROLE[1])
    assert checks[["price_anchor_n", "factor_anchor_n"]].isna().all().all()
    missing = restored.prices(pd.DataFrame([dict(CELL, lot=1, market="elsewhere")]))
    assert missing.price_anchor_n.item() == 0


def test_supplied_anchor_counts_are_served_and_validated():
    m, p, k = catalogues()
    p = p.assign(price_anchor_n=[2, 3])
    k = k.assign(factor_anchor_n=pd.array([3, None], dtype="Int64"))
    fit = Metrology.from_tables(m, prices=p, conversions=k)
    assert fit.prices().price_anchor_n.tolist() == [2, 3]
    assert fit.conversions().factor_anchor_n.iloc[0] == 3
    assert pd.isna(fit.conversions().factor_anchor_n.iloc[1])
    unanchored = p.copy()
    unanchored.loc[0, ["price", "price_se_log", "price_status"]] = [None, None, "unanchored"]
    for bad_p, bad_k in (
            (p.assign(price_anchor_n=[2, 0]), k),       # an estimated price needs one
            (unanchored, k),                            # an unanchored price has none
            (p.assign(price_anchor_n=[2, -1]), k),
            (p.assign(price_anchor_n=[2, .5]), k),
            (p, k.assign(factor_anchor_n=[3, 1])),      # a definition has no anchor
            (p, k.assign(factor_anchor_n=pd.array([0, None], dtype="Int64")))):
        with pytest.raises(ValueError):
            Metrology.from_tables(m, prices=bad_p, conversions=bad_k)
    # A supplied column counts every estimate: omit the column, not a cell.
    for bad_p, bad_k in (
            (p.assign(price_anchor_n=pd.array([2, None], dtype="Int64")), k),
            (unanchored.assign(price_anchor_n=pd.array([None, 3], dtype="Int64")), k),
            (p, k.assign(factor_anchor_n=pd.array([None, None], dtype="Int64")))):
        with pytest.raises(ValueError, match="omit the column"):
            Metrology.from_tables(m, prices=bad_p, conversions=bad_k)
    assert Metrology.from_tables(m, prices=unanchored.assign(price_anchor_n=[0, 3]),
                                 conversions=k).prices().price_anchor_n.tolist() == [0, 3]


def test_unsupported_is_a_zero_status_and_quotes_and_weighings_take_any_count():
    # PR 2171 round-2 review, finding 3: nothing pinned these.  An
    # unsupported estimate, like an unanchored one, has no anchored component,
    # so its supplied count is zero and a positive one is refused.
    m, p, k = catalogues()
    unsupported = p.copy()
    unsupported.loc[0, ["price", "price_se_log", "price_status"]] = [None, None, "unsupported"]
    fit = Metrology.from_tables(m, prices=unsupported.assign(price_anchor_n=[0, 3]), conversions=k)
    assert fit.prices().price_anchor_n.tolist() == [0, 3]
    with pytest.raises(ValueError, match="is zero"):
        Metrology.from_tables(m, prices=unsupported.assign(price_anchor_n=[5, 3]), conversions=k)
    # The same rule on a conversion (PR 2174 review, finding 4): the
    # conversions side applies it separately, so it is pinned separately.
    unsupported_k = k.copy()
    unsupported_k.loc[0, ["price_equivalent", "equivalent_se_log", "price_equivalent_cov_log",
                          "factor_status"]] = [None, None, None, "unsupported"]
    fit = Metrology.from_tables(
        m, prices=p, conversions=unsupported_k.assign(
            factor_anchor_n=pd.array([0, None], dtype="Int64")))
    assert fit.conversions().factor_anchor_n.iloc[0] == 0
    with pytest.raises(ValueError, match="is zero"):
        Metrology.from_tables(m, prices=p, conversions=unsupported_k.assign(
            factor_anchor_n=pd.array([5, None], dtype="Int64")))
    # A quoted price and a weighed factor are not estimates: the count may be
    # missing or set, and neither is refused.
    m, p, k = catalogues(weighed=True)
    assert set(p.price_status) == {"quoted"} and "weighed" in set(k.factor_status)
    for n_price, n_factor in ((pd.array([None, None], dtype="Int64"),
                               pd.array([None, None], dtype="Int64")),
                              ([4, 0], pd.array([2, None], dtype="Int64"))):
        fit = Metrology.from_tables(m, prices=p.assign(price_anchor_n=n_price),
                                    conversions=k.assign(factor_anchor_n=n_factor))
        assert fit.prices().price_anchor_n.tolist() == list(pd.array(n_price, dtype="Int64"))
