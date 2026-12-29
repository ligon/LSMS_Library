"""HCD can share its support without changing any version 1 answers (#2574)."""
from functools import partial
import hashlib
import json

import numpy as np
import pandas as pd
import pytest

from lsms_library import Metrology
from lsms_library.metrology import UNIT_KEY, _snapshot


def _reports(n):
    data = []
    for i in range(n):
        market = f'Marché "{i}"'
        for j, unit, bill in (("grain", "Kg", 10.), ("grain", "basket", 50.), ("oil", "L", 12.)):
            data.append((i, "2019-20", market, j, unit, "purchased", 1., bill))
    data.append((n, "2019-20", data[0][2], "grain", "crate", "purchased", 1., 70.))
    keys = ["i", "t", "v", "j", "u", "s"]
    frame = pd.DataFrame(data, columns=keys + ["Quantity", "Expenditure"]).set_index(keys)
    frame.attrs["country"] = "Uganda"
    return frame


def _hcd(**options):
    return partial(Metrology.hierarchical_capeau_dercon, market="v", penalties=[(1., 4.)],
                   price_penalties=(8.,), **options)


def test_shared_market_support_round_trips_as_the_same_version_one_json(tmp_path):
    n = 96
    food = _reports(n)
    fit = _hcd()(food)
    prices = fit.prices()
    markets = tuple(sorted(food.index.unique("v")))
    assert len(prices) == 2 * n
    assert all(value == markets for value in prices.price_places)
    assert len({id(value) for value in prices.price_places}) == 1
    prices.at[0, "price_places"] = ()
    assert fit.prices().price_places.iloc[0] == markets

    # An ordinary JSON reader still sees the complete list on every row.
    path = tmp_path / "result.json"
    fit.save(path)
    archive = json.loads(path.read_bytes())
    body = archive["content"]
    assert set(body) == {"schema", "manifest", "prices", "conversions", "reports"}
    c = body["prices"]["columns"].index("price_places")
    assert all(row[c] == list(markets) for row in body["prices"]["data"])
    canonical = json.dumps(body, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    assert hashlib.sha256(canonical).hexdigest() == archive["fit_id"] == fit.fit_id
    assert path.read_bytes() == json.dumps(
        archive, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    assert len(fit._payload) < len(canonical) / 2
    restored = Metrology.open(path, expected_id=fit.fit_id)
    pd.testing.assert_frame_equal(restored.conversions(), fit.conversions())
    pd.testing.assert_frame_equal(restored.measurements("food_acquired", role="acquisition"),
                                  fit.measurements("food_acquired", role="acquisition"))

    # A supplier may send mutable lists. Changing one after validation
    # cannot change a row or another row that shares its support.
    supplied = pd.DataFrame(**body["prices"])
    copy = Metrology.from_tables(body["manifest"], prices=supplied,
                                  conversions=pd.DataFrame(**body["conversions"]))
    supplied.price_places.iloc[0].clear()
    assert all(value == markets for value in copy.prices().price_places)


def test_live_market_recipe_keeps_litres_and_uses_no_archive(monkeypatch):
    food = _reports(12)
    with pytest.raises(ValueError, match="Incompatible dimensions"):
        _hcd(unit="kg")(food)
    original = _hcd()(food).measurements("food_acquired", role="acquisition")
    expected = original.price_equivalent.iloc[-1]
    assert np.isfinite(expected)

    def no_archive(*args, **kwargs):
        pytest.fail("A live ladder has no saved fit ID")

    monkeypatch.setattr(_snapshot, "archive", no_archive)
    policy = Metrology.ladder(inference=["item_unit", _hcd(), "median_price_ratio"])
    assert policy.bind("food_acquired").fit_id is None
    with policy.as_default():
        result = policy.apply(food)
    forced = Metrology.ladder(inference=["item_unit", _hcd(unit="kg"), "median_price_ratio"])
    pd.testing.assert_frame_equal(forced.apply(food), result, check_exact=True)
    pd.testing.assert_frame_equal(result[food.columns], food)
    assert result.iu_rung.iloc[-1] == "inference/hierarchical_capeau_dercon"
    assert result.Quantity_iu.iloc[-1] == pytest.approx(expected)
    oil = result.xs("oil", level="j")
    assert len(oil) == 12 and oil.iu.eq("L").all()
    assert oil.Quantity_iu.eq(1.).all() and oil.iu_source.eq("exact").all()
    assert "fit_id" not in result and "fit_id" not in result.attrs


def test_custom_fit_keeps_its_reader_and_method():
    class Custom(Metrology):
        @property
        def manifest(self):
            return {"method": "custom"}

        def measurements(self, table, *, role):
            measured = super().measurements(table, role=role)
            measured.loc[measured.price_equivalent.notna(), "price_equivalent"] = 3.
            return measured

    def custom(frame):
        return Custom(_hcd()(frame)._payload)

    result = Metrology.ladder(inference=custom).apply(_reports(3))
    assert result.iu_rung.iloc[-1] == "inference/custom"
    assert result.Quantity_iu.iloc[-1] == 3.


@pytest.mark.parametrize("hierarchical", [False, True])
def test_only_the_live_builtin_limits_units_to_report_targets(hierarchical, monkeypatch, tmp_path):
    # The second market has a held-out purchase, an estimated bill and
    # an unpriced basket. None trains the basket effect.
    data = [
        ("A", "Kg", 1., 10.), ("A", "1000 g", 1., 12.),
        ("A", "basket", 1., 50.), ("A", "basket", 2., 104.), ("A", "sack", 1., 85.),
        ("B", "g", 1000., 11.), ("B", "Kg", 1., 13.),
        ("B", "basket", 1., 55.), ("B", "basket", 1., 65.), ("B", "basket", 2., None),
        ("C", "Kg", 1., 13.), ("C", "crate", 1., None), ("C", "loose", 1., 7.),
    ]
    rows = pd.DataFrame(data, columns=["v", "u", "Quantity", "Expenditure"])
    rows.insert(0, "Derivation", pd.Series(pd.NA, index=rows.index, dtype="string"))
    rows.loc[8, "Derivation"] = "Niger::food_acquired::flagged-purchase-local-median"
    rows = rows.assign(i=rows.index, t="2018-19", j="grain", s="purchased")
    rows = rows.set_index(["i", "t", "v", "j", "u", "s"])
    rows.attrs["country"] = "Niger"
    period = pd.Series("p", index=rows.index, dtype="string")
    period.iloc[-1] = pd.NA
    held = pd.Series(rows.index.get_level_values("i") == 7, index=rows.index)
    controls = dict(period=period, holdout=held, currency="XOF")
    if hierarchical:
        step = _hcd(**controls)
    else:
        step = partial(Metrology.capeau_dercon, market="v",
                       scopes={"basket": "country", "sack": "country"}, **controls)
    full = step(rows)
    path = tmp_path / "callback.json"

    class SavingPartial(partial):
        def __call__(self, reports):
            assert isinstance(reports, pd.DataFrame)
            fit = super().__call__(reports)
            fit.save(path)
            return fit

    callback = SavingPartial(step.func, **step.keywords)
    expected = Metrology.ladder(inference=callback).apply(rows)
    assert Metrology.open(path, expected_id=full.fit_id) == full

    captured = []
    build = Metrology.from_tables

    def capture(*args, **kwargs):
        captured.append(build(*args, **kwargs))
        return captured[-1]

    monkeypatch.setattr(Metrology, "from_tables", capture)
    actual = Metrology.ladder(inference=step).apply(rows)
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    live, = captured
    assert len(live._payload) < len(full._payload)
    assert live.manifest["options"] == full.manifest["options"]
    assert live.manifest["options"]["provenance"]["excluded_from_eligible"] == 1
    units = live.conversions()
    assert len(units) == 8  # kg and 1000 g name one target. The last period is missing.
    keys = pd.MultiIndex.from_frame(units[UNIT_KEY])
    catalogue = full.conversions()
    retained = pd.MultiIndex.from_frame(catalogue[UNIT_KEY]).isin(keys)
    assert retained.sum() < len(catalogue)
    role = dict(table="food_acquired", role="acquisition")
    measured = live.measurements(**role)
    assert measured.evaluation.iloc[7:10].tolist() == ["held_out", "unknown", "unknown"]
    assert measured.price_equivalent.iloc[7:10].notna().all()
    assert measured.factor_status.iloc[-1] == "missing_key"
    if not hierarchical:
        assert measured.price_equivalent_cov_log.notna().any()
    for left, right in ((live.prices(), full.prices()),
                        (units, catalogue.loc[retained].reset_index(drop=True)),
                        (measured, full.measurements(**role))):
        pd.testing.assert_frame_equal(left.drop(columns="fit_id"), right.drop(columns="fit_id"),
                                      check_exact=True)


def test_unrequested_tonne_still_gets_the_overflow_check():
    frame = _reports(1).iloc[[0, -1]].copy()
    frame.iloc[0, frame.columns.get_loc("Expenditure")] = 1e307
    with pytest.raises(ArithmeticError, match="Native price"):
        Metrology.ladder(inference=Metrology.capeau_dercon).apply(frame)


@pytest.mark.parametrize("bills, message", [
    ([1., 1., 1e-319], "Inconsistent prices for the same metric lot"),
    ([1., 1e-12, 1e-308], "Economic equivalent disagrees"),
])
def test_unrequested_prices_still_get_consistency_checks(bills, message):
    # Only kg in the second market. Its price for g or for a basket is
    # positive but loses precision in the subnormal range.
    frame = _reports(2).iloc[[0, 1, 3]].copy()
    frame["Expenditure"] = bills
    step = partial(Metrology.capeau_dercon, market="v", scopes={"basket": "country"})
    with pytest.raises(ValueError, match=message):
        step(frame)
    with pytest.raises(ValueError, match=message):
        Metrology.ladder(inference=step).apply(frame)


def test_bare_builtin_and_callback_preserve_declared_weights_and_litres():
    food = _reports(4)
    fit = Metrology.capeau_dercon
    controls = dict(unit_kg={"basket": 4., "L": 3.})
    actual = Metrology.ladder(inference=fit).apply(food, **controls)
    expected = Metrology.ladder(inference=lambda frame: fit(frame)).apply(food, **controls)
    pd.testing.assert_frame_equal(actual, expected, check_exact=True)
    baskets = actual.xs("basket", level="u")
    assert baskets.Quantity_iu.eq(4.).all() and baskets.iu_source.eq("declared").all()
    assert actual.xs("L", level="u").iu.eq("L").all()
