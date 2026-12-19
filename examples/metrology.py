"""Two approaches to a basket and one suspect tonne, using fictional reports.

From the repository root, run PYTHONPATH=. python examples/metrology.py.
No survey data or network access is needed.
"""

from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd

import lsms_library as ll
from lsms_library.metrology import PRICE_KEY, UNIT_KEY


def purchases():
    """One town. In the second round only baskets inform the fit."""
    rows = pd.DataFrame(
        [
            ("first", "a", "kg", 1, 80),
            ("first", "b", "g", 500, 62.5),
            ("first", "c", "basket", 1, 400),
            ("first", "d", "basket", 2, 1250),
            ("second", "e", "basket", 1, 800),
            ("second", "f", "basket", 2, 2500),
            ("second", "h", "tonne", 100, 20000),
        ],
        columns=["t", "i", "u", "Quantity", "Expenditure"],
    )
    return rows.assign(v="town", s="purchased", j="millet").set_index(
        ["t", "v", "i", "j", "u", "s"])


def direct_evidence(domain):
    """A second supplier with the same target definitions and different evidence."""
    manifest = dict(
        method="direct", version="1", evidence_id="illustrative-scale-and-quotes",
        domain=domain, options={}, lot_rule="exact", native_rule="one",
        uncertainty="No replicates", validation="Independent of household reports",
    )
    cell = dict(country="Example", t="first", period="first", market="town",
                good="millet", form="as_reported", stage="retail", unit="kg",
                currency="XTS")
    price = dict(
        **cell, lot=1, price=125., price_status="quoted", price_se_log=None,
        price_n=1, price_places=("town",), price_periods=("first",),
    )
    basket = dict(
        **cell, u="basket", factor=4., factor_status="weighed", factor_se_log=None,
        factor_n=1, factor_places=("town",), factor_periods=("first",),
        native_price=500., native_status="quoted", native_price_se_log=None,
        native_n=1, native_places=("town",), native_periods=("first",),
        price_equivalent=None, equivalent_se_log=None, price_equivalent_cov_log=None,
    )
    return ll.Metrology.from_tables(
        manifest, prices=pd.DataFrame([price]), conversions=pd.DataFrame([basket]))


def main():
    food = purchases()
    holdout = food.index.to_frame()["i"].eq("h")
    settings = dict(country="Example", currency="XTS", holdout=holdout)
    local = ll.Metrology.capeau_dercon(food, **settings)
    shared = ll.Metrology.capeau_dercon(food, scopes={"basket": "market"}, **settings)

    price_keys = shared.prices()[PRICE_KEY]
    prices = ll.Metrology.compare([local, shared], "prices", price_keys)
    print("Reference prices with local and then time-stable baskets")
    print(prices[["period", "price", "price_status", "price_se_log"]].to_string(index=False))
    assert "unanchored" in local.prices().price_status.to_list()
    np.testing.assert_allclose(shared.prices().price, [100., 200.])

    direct = direct_evidence(shared.manifest["domain"])
    keys = direct.conversions()[UNIT_KEY]
    pair = ll.Metrology.compare([shared, direct], "conversions", keys)
    print("\nTwo methods quote the same price per basket")
    print(pair[["method", "native_price", "factor", "price_equivalent",
                "equivalent_se_log"]].to_string(index=False))
    np.testing.assert_allclose(pair.native_price, [500., 500.])
    np.testing.assert_allclose(pair.price_equivalent, [5., np.nan])
    np.testing.assert_allclose(pair.factor, [np.nan, 4.])

    with TemporaryDirectory() as directory:
        path = Path(directory) / "shared.json"
        shared.save(path)
        pinned = ll.Metrology.open(path, expected_id=shared.fit_id)

    reports = pinned.feature("food_acquired")(units="iu")
    amounts = ll.Feature("food_quantities", provider=pinned)(units="iu")
    checks = pinned.measurements("food_acquired", role="acquisition")
    print("\nOriginal counts and conversions")
    print(reports[["Quantity", "Quantity_iu", "iu", "Quantity_iu_se", "iu_source"]])
    print("\nHeld-out bill divided by predicted bill")
    print(checks.check_ratio.dropna())
    np.testing.assert_allclose(checks.check_ratio.dropna(), [.001])
    assert reports.xs("h", level="i").Quantity.item() == 100
    assert amounts.xs("h", level="i").Quantity.item() == 100_000
    assert amounts.attrs["iu_coverage"]["Example"]["converted"] == len(food)


if __name__ == "__main__":
    main()
