"""HCD can share its support without changing any version 1 answers (#2574)."""
from functools import partial
import hashlib
import json

import numpy as np
import pandas as pd
import pytest

from lsms_library import Metrology
from lsms_library.metrology import _snapshot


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
