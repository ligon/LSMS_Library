"""Fit Metrology on the purchase view and hand the fit back to crop_expenditures (GH #2395).

    python fit.py [COUNTRY [ROUND]]

``fit_purchases`` is the recipe: it reads ``crop_expenditures(view='purchases')`` as it stands, uses
the shared solver and the public ``Metrology.from_tables``, as ``_fit_sales.fit_sales`` does.
Nothing is renamed to look like food.  Run as a script it compares the table with and without the
fits, and tests both on hidden purchases.
"""
import sys
import time
import warnings
from hashlib import sha256

import numpy as np
import pandas as pd

import lsms_library as ll
from lsms_library import crop_expenditures as X
from lsms_library._food_iu import explicit_unit
from lsms_library.metrology._capeau_dercon import estimate
from lsms_library.metrology._contract import UNIT_KEY, _raw_table
from lsms_library.metrology._frames import _canonical

ROLE = ("crop_expenditures", "purchase")


def fit_purchases(view, country, level, scopes=None, without=()):
    """One fit per kilogram (or litre) of every input, with *level* as its market.

    *view* is ``Country(country).crop_expenditures(view='purchases')``; households in *without* are
    left out.  *scopes* ``{unit: 'country'}`` shares a unit's size over the whole country.
    """
    d = view.reset_index()
    d = d[d.pair.eq("complete") & ~d.i.isin(without)]
    d[["Region", "District"]] = d[["Region", "District"]].fillna("")
    # Exclude units that only price the buyer before training any price or size.
    d = d[~X._own_only(d, X.rules_for(country))]
    low, high = X._far_from_country(d.assign(paid=d.Expenditure, q=d.Quantity_purchased, unit=d.u), ["t", *X.GOOD, "unit"])
    d = d[~(low | high) & (d[level].ne("") if level in d else True)].assign(country=country)
    # Two lines of the same purchase key must remain distinct in the fit reports.
    keys = ["country", *X.PURCHASE_LEVELS]
    d = d[[*keys, "Region", "District", "Expenditure", "Quantity_purchased"]]
    d = d.astype({c: "string" for c in d.columns if c not in ("Expenditure", "Quantity_purchased")})
    want = X.fit_targets(d, country, level)
    d, want = d.set_index(keys), want.set_axis(pd.MultiIndex.from_frame(d[keys]))
    records = want[UNIT_KEY].assign(Quantity=d.Quantity_purchased.astype(float), Expenditure=d.Expenditure.astype(float), eligible=True)
    prices, conversions, admitted = estimate(records, scopes=scopes)
    raw = pd.concat([d.index.to_frame(index=False), d.reset_index(drop=True)], axis=1)
    group = pd.array(d.index.get_level_values("country") + ":" + d.index.get_level_values("i"), dtype="string")
    target = want.drop(columns=["country", "t"]).assign(lot=1, group=group, evaluation=np.where(admitted, "in_fit", "unknown"))
    manifest = dict(
        method="capeau_dercon", version="1", lot_rule="constant", native_rule="constant",
        evidence_id=sha256(_canonical(_raw_table(records.reset_index(drop=True)))).hexdigest(),
        domain=dict(good="crop input, by crop for seed", market=level, period="t", unit="kg or L",
                    currency="currency per report", lot="standard units", form="grade", stage="input purchase"),
        options=dict(role="crop_expenditures purchase", scopes=dict(scopes or {}), observations=int(admitted.sum())),
        uncertainty="Classical log standard errors", validation="none held out")
    report = dict(rows=d, targets=target, quantity="Quantity_purchased", value="Expenditure",
                  source_id=sha256(_canonical(_raw_table(raw))).hexdigest())
    return ll.Metrology.from_tables(manifest, prices=prices, conversions=conversions, reports={ROLE: report})


def without_size(view):
    """``{unit: 'country'}`` for the units with a complete purchase that state no size."""
    return {u: "country" for u in view[view.pair.eq("complete")].index.unique("u") if explicit_unit(u) is None}


def hidden(call, view, ids):
    """Log error of the price given to each purchase of *ids* when the household is withheld."""
    p = view[view.pair.eq("complete") & view.index.get_level_values("i").isin(ids)]
    p = p.groupby([k for k in view.index.names if k != "purchase_obs"])[["Expenditure", "Quantity_purchased"]].sum()
    got = call(ids).Price.reindex(p.index).astype(float)
    return np.log(got / (p.Expenditure / p.Quantity_purchased).astype(float)).abs()


if __name__ == "__main__":
    warnings.simplefilter("ignore")
    name = sys.argv[1] if len(sys.argv) > 1 else "Burkina_Faso"
    c = ll.Country(name)
    w = sys.argv[2] if len(sys.argv) > 2 else c.crop_expenditures().index.unique("t")[-1]
    view, plain = c.crop_expenditures(waves=[w], view="purchases"), c.crop_expenditures(waves=[w])
    t0 = time.time()
    fits = [fit_purchases(view, name, level) for level, _ in X.LEVELS]
    sizes = fit_purchases(view, name, "v", scopes=without_size(view))
    print(name, w, "purchases", len(view), "; five fits in", round(time.time() - t0), "s")
    print("cells with a price, by place:", {f.manifest["domain"]["market"]: int(f.prices().price.notna().sum()) for f in fits})
    runs = {"local medians": {}, "fitted prices": {"metrology": fits}, "fitted sizes": {"metrology": {"sizes": sizes}},
            "both": {"metrology": {"prices": fits, "sizes": sizes}}}
    for label, kw in runs.items():
        d = c.crop_expenditures(waves=[w], **kw)
        used = d[d.Quantity.gt(0)]
        print(f"{label:14s} valued {used.Value.notna().sum():6d} of {len(used)}  million {float(used.Value.sum()) / 1e6:8.1f}",
              used.Price_source.value_counts().to_dict())
        assert d.Expenditure.equals(plain.Expenditure), "a fit may not touch what was recorded"
    ids = np.random.default_rng(2395).permutation(view.index.unique("i").to_numpy())
    kept = ids[len(ids) // 5:]
    ids = list(ids[: len(ids) // 5])
    try:
        c.crop_expenditures(waves=[w], metrology=fits, holdout=ids)
        raise SystemExit("a fit that used the withheld households was not refused")
    except X.CropExpendituresError as exc:
        print("refused, as it must be:", exc)
    honest = [fit_purchases(view, name, level, without=ids) for level, _ in X.LEVELS]
    for label, kw in {"local medians": {}, "fitted prices": {"metrology": honest}}.items():
        err = hidden(lambda h, kw=kw: c.crop_expenditures(waves=[w], holdout=h, **kw), view, ids)
        print(f"hidden purchases, {label:14s} priced {err.notna().sum()} of {len(err)}; median error {err.median():.3f}; "
              f"90th percentile {err.quantile(.9):.3f}")
