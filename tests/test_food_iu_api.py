"""Production calls for international units. Synthetic food at the report grain."""
import numpy as np
import pandas as pd
import pytest

import lsms_library as ll
from lsms_library.metrology._food import ladder_quantities
from lsms_library.transformations import food_quantities_from_acquired


def food():
    # Prices per kg 80, 125 and per basket 400, 625. Their geometric
    # means are 100 and 500. Two bills from one household are held out.
    records = [
        ("a", "Kg", 1, 1., 80.),
        ("b", "Gram", 1, 500., 62.5),
        ("c", "basket", 1, 1., 400.),
        ("d", "basket", 1, 2., 1250.),
        ("h", "basket", 1, 2., 1000.),
        ("h", "basket", 2, 1., 5000.),
        ("x", "Value", 1, 20., 20.),
        ("y", "Unknown", 1, 5., 30.),
        ("z", "basket", 1, 0., np.nan),
        ("n", "basket", 1, np.nan, 1.),
        ("r", "basket", 1, 2., 100000.),
    ]
    rows = pd.DataFrame(records, columns=["i", "u", "visit", "Quantity", "Expenditure"])
    rows = rows.assign(t="2019-20", v="A", j="millet", s="purchased", Price=18.)
    rows.loc[rows.i == "r", "s"] = "produced"
    rows = rows.set_index(["i", "t", "v", "j", "u", "s", "visit"])
    rows.attrs["country"] = "Uganda"
    return rows.astype({"Quantity": "Float64", "Expenditure": "Float64"})


def fit_food(rows):
    holdout = pd.Series(False, index=rows.index)
    holdout.iloc[4] = True
    return ll.Metrology.capeau_dercon(rows, unit="kg", holdout=holdout)


def test_fit_keeps_every_report_and_excludes_related_bills(tmp_path):
    rows = food()
    original = rows.copy()
    fit = fit_food(rows)
    pd.testing.assert_frame_equal(rows, original)
    assert fit.manifest["options"]["observations"] == 4
    assert fit.prices().price.iloc[0] == pytest.approx(100)
    assert fit.prices().currency.iloc[0] == "UGX"
    table = fit.conversions().set_index("u")
    assert table.loc["basket", "price_equivalent"] == pytest.approx(5)
    assert pd.isna(table.loc["basket", "factor"])
    assert table.loc["basket", "factor_status"] == "price_equivalent_only"
    assert {"Value", "Unknown"}.isdisjoint(table.index)
    checks = fit.measurements("food_acquired", role="acquisition")
    assert checks.evaluation.tolist()[:6] == ["in_fit"] * 4 + ["held_out"] * 2
    assert checks.check_ratio.dropna().tolist() == pytest.approx([1., 10.])
    assert checks.evaluation.iloc[-1] == "unknown"

    path = tmp_path / "fit.json"
    fit.save(path)
    pinned = ll.Metrology.open(path, expected_id=fit.fit_id)
    assert pinned.fit_id == fit.fit_id
    result = pinned.feature("food_acquired")(units="iu", currency=None)
    assert result.attrs["fit_id"] == fit.fit_id
    assert len(result) == len(rows)
    assert result.index.names[:2] == ["country", "t"]
    pd.testing.assert_frame_equal(
        result.droplevel("country").reorder_levels(rows.index.names)[list(rows)], rows)
    assert result.iu_source.iloc[:4].tolist() == ["exact"] * 2 + ["price_equivalent"] * 2
    assert result.Quantity_iu.iloc[:6].tolist() == pytest.approx([1, .5, 5, 10, 10, 5])
    assert result.Quantity_iu_se.iloc[0] == 0.
    assert result.Quantity_iu_se.iloc[4] == pytest.approx(
        10 * table.loc["basket", "equivalent_se_log"])
    assert result.Quantity_iu.iloc[6:8].isna().all()
    assert result.Quantity_iu.iloc[8] == 0.
    assert pd.isna(result.Quantity_iu.iloc[9])
    assert result.Quantity_iu.iloc[-1] == pytest.approx(10.)


def test_country_and_feature_use_the_pinned_reports_without_any_live_read(monkeypatch):
    rows = food()
    fit = fit_food(rows)
    c = ll.Country("Uganda", preload_panel_ids=False)

    def no_read(*args, **kwargs):
        pytest.fail("a pinned food view consulted the live country")

    monkeypatch.setattr(c, "_aggregate_wave_data", no_read)
    acquired = c.food_acquired(units="iu", metrology=fit)
    pd.testing.assert_frame_equal(acquired[list(rows)], rows)
    assert acquired.attrs["country"] == "Uganda"
    q = c.food_quantities(units="iu", metrology=fit)
    assert q.xs("h", level="i").Quantity.item() == pytest.approx(15.)
    assert "visit" not in q.index.names and set(q.index.get_level_values("u")) == {"kg"}
    assert q.attrs["iu_coverage"]["unresolved"] == 3
    for name, one in [("food_quantities", q), ("food_acquired", acquired)]:
        f = ll.Feature(name, provider=fit)
        assert f.countries == ["Uganda"]
        assert "Quantity" in f.columns
        result = f(["Uganda"], units="iu", waves=["2019-20"])
        assert result.index.names[0] == "country"
        if name == "food_acquired":
            assert set(result.index.get_level_values("currency")) == {"UGX"}
            result = result.droplevel("currency")
        pd.testing.assert_frame_equal(
            result.droplevel("country").reorder_levels(one.index.names), one)
        physical = f(units="iu", allow_inferred=False)
        amount = physical["Quantity" if name == "food_quantities" else "Quantity_iu"]
        assert amount.sum() == 1.5
        assert f(units="iu", waves=[]).empty
        with pytest.raises(ValueError, match="iu"):
            f(units="kgs")

    with pytest.raises(TypeError):
        c.food_quantities(metrology=fit)
    with pytest.raises(TypeError):
        c.food_acquired(units="iu", metrology=fit, market="District")
    with pytest.raises(TypeError):
        c.food_quantities(units="iu", metrology=fit, period="week")


def test_fit_can_split_markets_stages_and_dimensions():
    rows = food().iloc[:4].copy()
    second = rows.rename(index={"millet": "oil"}, level="j")
    second = second.rename(index={"Kg": "Litre", "Gram": "ml"}, level="u")
    combined = pd.concat([rows, second])
    units = combined.index.to_frame().j.map({"millet": "kg", "oil": "L"})
    fit = ll.Metrology.capeau_dercon(combined, unit=units)
    result = fit.feature("food_quantities")(units="iu")
    assert set(result.index.get_level_values("u")) == {"kg", "L"}
    assert result.groupby(level="u").Quantity.sum().tolist() == pytest.approx([16.5, 16.5])
    stage = rows.index.to_frame().i.map({"a": "retail", "b": "wholesale",
                                         "c": "retail", "d": "wholesale"})
    split = ll.Metrology.capeau_dercon(rows, unit="kg", stage=stage)
    assert split.prices().set_index("stage").price.to_dict() == pytest.approx(
        {"retail": 80, "wholesale": 125})
    by_country = ll.Metrology.capeau_dercon(rows, unit="kg", market="country")
    assert by_country.prices().market.tolist() == ["Uganda"]


def test_fitted_food_accepts_a_feature_and_keeps_currencies_separate():
    rows = food()
    pooled = pd.concat({"Uganda": rows, "Elsewhere": rows}, names=["country"])
    pooled["currency"] = pooled.index.get_level_values("country").map(
        {"Uganda": "UGX", "Elsewhere": "XTS"})
    pooled = pooled.set_index("currency", append=True)
    fit = fit_food(pooled)
    assert fit.prices().shape[0] == 2
    assert fit.feature("food_acquired").countries == ["Elsewhere", "Uganda"]
    view = fit.feature("food_acquired")(["Uganda"], units="iu", currency="column")
    assert len(view) == len(rows)
    assert set(view.currency) == {"UGX"}
    with pytest.raises(ValueError, match="currency"):
        ll.Metrology.capeau_dercon(pooled, unit="kg", currency="XTS")


def test_invalid_fitting_inputs_fail_before_publishing_answers():
    rows = food()
    with pytest.raises(ValueError, match="unique"):
        fit_food(pd.concat([rows, rows.iloc[:1]]))
    with pytest.raises(ValueError, match="index and order"):
        ll.Metrology.capeau_dercon(rows, unit="kg", holdout=pd.Series([True] * len(rows)))
    with pytest.raises(ValueError, match="bool"):
        ll.Metrology.capeau_dercon(rows, unit="kg", eligible=rows.Quantity)
    with pytest.raises(ValueError, match="market"):
        ll.Metrology.capeau_dercon(rows, unit="kg", market="not_there")
    with pytest.raises(ValueError, match="dimensions"):
        ll.Metrology.capeau_dercon(rows, unit="L")


def test_totals_include_zero_and_separate_dimensions_and_sources():
    df = pd.DataFrame(dict(
        t="t", i="1", j="j", u=["Kg", "Gram", "ml", "kg", "Value", "Unknown"],
        s=["purchased"] * 3 + ["produced"] * 3, Quantity=[2, 250, 500, 0, 90, 3],
    )).set_index(["t", "i", "j", "u", "s"])
    q = ladder_quantities(df)
    assert q.xs("L", level="u").Quantity.item() == .5
    assert q.xs("kg", level="u").xs("purchased", level="s").Quantity.item() == 2.25
    assert q.xs("produced", level="s").Quantity.item() == 0.
    assert q.attrs["iu_coverage"]["unresolved"] == 2
    assert list(q) == ["Quantity"]
    assert ladder_quantities(df.iloc[:0]).empty
    assert ladder_quantities(df.iloc[-2:]).empty
    assert "Value" in food_quantities_from_acquired(df, units="kgs").index.get_level_values("u")


@pytest.mark.parametrize("table,kwargs", [
    ("shocks", {"units": "iu"}),
    ("food_prices", {"units": "iu"}),
    ("food_quantities", {"metrology": object(), "units": "iu"}),
    ("food_acquired", {"allow_inferred": False}),
    ("food_quantities", {"allow_inferred": 1, "units": "iu"}),
    ("food_acquired", {"labels": {"u": "Other"}, "units": "iu"}),
])
def test_refuse_invalid_selectors_once_on_both_interfaces(table, kwargs):
    c = ll.Country("Uganda", preload_panel_ids=False)
    with pytest.raises((TypeError, ValueError)) as error:
        getattr(c, table)(**kwargs)
    with pytest.raises(type(error.value)) as other:
        ll.Feature(table)(["Uganda"], **kwargs)
    assert str(other.value) == str(error.value)


@pytest.fixture
def live(monkeypatch):
    # A price-only package in the first wave can only be inferred from the second.
    df = pd.DataFrame([
        ("2018-19", "h", "basket", 1, 2., None),
        ("2018-19", "h", "basket", 2, 1., None),
        ("2018-19", "z", "Value", 1, 10., 10.),
        ("2019-20", "b", "Kg", 1, 1., 100.),
        # The unit-level rung compares prices within household.
        ("2019-20", "b", "basket", 1, 1., 500.),
        ("2019-20", "d", "ml", 1, 500., 1.),
        ("2019-20", "e", "ml", 1, 0., None),
    ], columns=["t", "i", "u", "visit", "Quantity", "Expenditure"])
    df = df.assign(j="millet", s="purchased", v="A")
    df = df.set_index(["i", "t", "v", "j", "u", "s", "visit"])
    c = ll.Country("Uganda", preload_panel_ids=False)
    c._updated_ids_cache = {}
    c._panel_ids_attempted = True
    c._categorical_mapping_cache = {}
    reads = []

    def native(waves, name, **kwargs):
        assert name == "food_acquired"
        reads.append(waves)
        if waves is None:
            return df
        return df.loc[df.index.get_level_values("t").isin(waves)]

    monkeypatch.setattr(c, "_aggregate_wave_data", native)
    monkeypatch.setattr(c, "_join_v_from_sample",
                        lambda frame: frame.assign(v="A").set_index("v", append=True))
    monkeypatch.setattr(ll, "Country", lambda name, **kwargs: c)
    return c, df, reads


@pytest.mark.filterwarnings("ignore:.*cluster_id_continuity.*")
def test_live_wave_is_a_slice_for_both_country_views(live):
    c, df, reads = live
    reports = c.food_acquired(units="iu")
    pd.testing.assert_frame_equal(reports[list(df)], df)
    assert reports.Quantity_iu.iloc[:2].tolist() == pytest.approx([10, 5])
    assert pd.isna(reports.Quantity_iu.iloc[2])
    assert reports.iu.iloc[-1] == "L"
    q = c.food_quantities(units="iu")
    assert q.xs("h", level="i").Quantity.item() == 15
    assert q.xs("e", level="i").Quantity.item() == 0
    assert q.xs("L", level="u").Quantity.sum() == .5
    assert q.attrs["iu_coverage"]["unresolved"] == 1
    for name, whole in [("food_acquired", reports), ("food_quantities", q)]:
        method = getattr(c, name)
        got = method(units="iu", waves=["2018-19"], metrology=ll.Metrology.ladder())
        pd.testing.assert_frame_equal(got, whole[whole.index.get_level_values("t") == "2018-19"])
        assert reads[-1] is None
    physical = c.food_quantities(units="iu", allow_inferred=False)
    assert physical.Quantity.sum() == 1.5
    assert physical.attrs["iu_coverage"]["unresolved"] == 4


@pytest.mark.filterwarnings("ignore:.*cluster_id_continuity.*")
def test_live_feature_keeps_visits_and_wholly_missing_uncertainty(live):
    c, df, _ = live
    got = ll.Feature("food_acquired")(["Uganda"], units="iu", waves=["2018-19"], currency=None)
    assert len(got) == 3
    assert got.visit.tolist() == [1, 2, 1]
    assert got.Quantity_iu_se.isna().all()
    assert got.Quantity_iu.iloc[:2].tolist() == pytest.approx([10., 5.])
    assert got.iu_source.tolist() == ["price_equivalent"] * 2 + ["unsupported"]
    live_provider = ll.Metrology.ladder().feature("food_quantities")
    assert "live" in repr(live_provider)
    totals = live_provider(["Uganda"], units="iu")
    assert totals.attrs["iu_coverage"]["Uganda"]["rows"] == len(df)
    assert totals.Quantity.sum() == 21.5
    with pytest.raises(TypeError, match="provider="):
        ll.Feature("food_acquired")(["Uganda"], units="iu", metrology=ll.Metrology.ladder())


def test_missing_unit_view_keeps_the_counts_for_money_only_countries(live):
    c, df, _ = live
    df["Quantity"] = np.nan
    q = ll.Feature("food_quantities")(["Uganda"], units="iu")
    assert q.empty and list(q) == ["Quantity"]
    assert q.attrs["iu_coverage"]["Uganda"]["unresolved"] == len(df)


def test_iu_does_not_translate_a_standard_litre_with_a_native_unit_table(live):
    c, _, _ = live
    c._categorical_mapping_cache = {"u": pd.DataFrame({
        "Original Label": ["L", "kg"], "Preferred Label": ["Litre", "Kgs"]})}
    assert set(c.food_quantities(units="iu").index.get_level_values("u")) == {"kg", "L"}


def test_auto_target_keeps_named_package_magnitudes_and_requires_one_dimension(tmp_path):
    rows = pd.DataFrame(dict(
        i=["a", "b", "c"], t="2019-20", v="A", s="purchased", j="beans",
        u=["Bag (50 kg)", "Cup (0.5lt)", "basket"],
        Quantity=[2, 4, 1], Expenditure=[10000., 150., 300.],
    )).set_index(["i", "t", "v", "j", "u", "s"])
    fit = ll.Metrology.capeau_dercon(rows, country="Uganda")
    assert fit.prices().set_index("unit").price.to_dict() == pytest.approx({"kg": 100, "L": 75})
    measured = fit.measurements("food_acquired", role="acquisition")
    assert measured.quantity_as_coded.iloc[:2].tolist() == [100., 2.]
    assert measured.unit.isna().tolist() == [False, False, True]
    assert measured.equivalent_quantity.isna().all()
    observed = fit.feature("food_acquired")(units="iu")
    assert observed.Quantity_iu.iloc[:2].tolist() == [100., 2.]
    assert pd.isna(observed.Quantity_iu.iloc[2])
    assert fit.manifest["options"]["observations"] == 2
    fit.save(tmp_path / "metric.json")
    assert ll.Metrology.open(tmp_path / "metric.json") == fit

    # Held-out reports cannot determine the dimension of a training row.
    held = pd.Series([False, True, False], index=rows.index)
    mass = ll.Metrology.capeau_dercon(rows, country="Uganda", holdout=held)
    result = mass.feature("food_acquired")(units="iu")
    assert result.Quantity_iu.iloc[2] == pytest.approx(3.)
    assert result.iu.tolist() == ["kg", "L", "kg"]
    with pytest.raises(ValueError, match="dimensions"):
        ll.Metrology.capeau_dercon(rows, country="Uganda", unit="kg")


def test_no_automatic_dimension_without_an_anchor():
    rows = food().iloc[2:5]
    fit = ll.Metrology.capeau_dercon(rows)
    assert fit.prices().empty and fit.conversions().empty
    assert fit.feature("food_acquired")(units="iu").Quantity_iu.isna().all()
    labelled = ll.Metrology.capeau_dercon(rows, unit="kg")
    assert labelled.prices().price_status.tolist() == ["unanchored"]
    assert labelled.feature("food_quantities")(units="iu").empty


@pytest.mark.parametrize("name", ["v", "i", "u"])
def test_distinct_native_codes_do_not_collapse_to_one_label(name):
    rows = food().iloc[:2].reset_index()
    rows[name] = pd.Series([1, "1"], dtype=object)
    rows = rows.set_index(food().index.names)
    with pytest.raises(ValueError, match=f"Distinct {name} IDs|native unit u"):
        ll.Metrology.capeau_dercon(rows, country="Uganda")


def test_numeric_ids_object_scalars_and_boolean_categories_round_trip(tmp_path):
    rows = food().iloc[:4].reset_index()
    rows["i"] = [1, 2, 3, 4]
    rows["v"] = 1
    rows["detail"] = np.array([np.int64(9007199254740993), np.float32(.1),
                               np.bool_(True), None], dtype=object)
    rows = rows.set_index(food().index.names)
    keep = pd.Series([True, True, True, False], dtype="category", index=rows.index)
    fit = ll.Metrology.capeau_dercon(rows, country="Uganda", eligible=keep)
    assert fit.manifest["options"]["observations"] == 3
    assert fit.prices().market.tolist() == ["1"]
    fit.save(tmp_path / "fit.json")
    result = ll.Metrology.open(tmp_path / "fit.json").feature("food_acquired")(units="iu")
    assert result.detail.iloc[0] == 9007199254740993
    assert result.detail.iloc[1] == np.float32(.1)
    assert result.index.get_level_values("i").tolist() == [1, 2, 3, 4]


def test_an_invalid_survey_total_or_ambiguous_size_cannot_train_or_receive_a_factor():
    rows = food().iloc[:6].reset_index()
    rows["u"] = ["kg", "basket", "basket", "basket", "L or 1 kg", "1/0 kg"]
    rows["Quantity_kg"] = [1., None, 0., -2., None, None]
    rows["Quantity"] = [1., 2., 1., 1., 1., 1.]
    rows["Expenditure"] = [100., 1000., 5000., 1200., 500., 30.]
    rows = rows.set_index(food().index.names)
    fit = ll.Metrology.capeau_dercon(rows, country="Uganda", unit="kg")
    assert fit.manifest["options"]["observations"] == 2
    actual = fit.feature("food_acquired")(units="iu")
    assert actual.Quantity_iu.iloc[:2].tolist() == pytest.approx([1, 10])
    assert actual.Quantity_iu.iloc[2:].isna().all()
    assert fit.feature("food_quantities")(units="iu").Quantity.sum() == pytest.approx(11.)
    with pytest.raises(ValueError, match="Quantity_kg"):
        ll.Metrology.capeau_dercon(rows.assign(Quantity_kg=True), country="Uganda")


def test_missing_target_or_ineligible_control_cannot_choose_the_dimension():
    rows = food().iloc[[0, 2]]
    periods = pd.Series([None, "t1"], index=rows.index)
    fit = ll.Metrology.capeau_dercon(rows, period=periods)
    assert fit.manifest["options"]["observations"] == 0
    assert fit.feature("food_acquired")(units="iu").iu_source.tolist() == ["exact", "unsupported"]
