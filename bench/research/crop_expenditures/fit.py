"""One small Metrology fit on the purchase view of Burkina Faso (GH #2395).   python fit.py DIR

The fit takes the purchase view as it stands, under a role of its own.  It uses the shared solver
(``_capeau_dercon.estimate``) and the public ``Metrology.from_tables``, as ``_fit_sales.fit_sales``
does; nothing is renamed to look like food.  The same purchases passed through
``Metrology.capeau_dercon`` in the trial's food costume are the check: the prices must agree.
"""
import sys
from hashlib import sha256

import numpy as np
import pandas as pd

import lsms_library as ll
import prototype as pt
from lsms_library._food_iu import explicit_unit
from lsms_library.metrology._capeau_dercon import estimate
from lsms_library.metrology._contract import PRICE_KEY, UNIT_KEY, _raw_table
from lsms_library.metrology._frames import _canonical

pd.set_option("display.width", 200, "display.max_rows", 200, "display.max_columns", 30)
COUNTRY, CURRENCY, STAGE = "Burkina_Faso", "XOF", "farm_input"
ROLE = ("crop_expenditures", "purchase")


def good(d):
    """One label per input, and per crop for seed."""
    return np.where(d.input.eq("Seed"), d.input + ": " + d.crop, d.input)


def request(d, level, dimension):
    """UNIT_KEY for each line of a purchase view (or of a table to be priced)."""
    size = [explicit_unit(u) for u in d.u]
    return pd.DataFrame({
        "country": COUNTRY, "t": d.t.to_numpy(), "period": d.t.to_numpy(), "market": d[level].to_numpy(),
        "good": good(d), "form": np.where(d.grade.eq(""), "as_reported", d.grade), "stage": STAGE,
        "unit": [s[0] if s else dimension for s in size], "currency": CURRENCY, "u": d.u.to_numpy()},
        index=d.index).astype("string")


def fit_purchases(view, level, dimension="kg", scopes=None):
    """What a public ``capeau_dercon_purchases(view)`` would do."""
    d = view[view[level].ne("")]
    keys = ["country", "t", "i", "input", "crop", "u"]
    d = d.assign(country=COUNTRY).set_index(keys)[["v", "District", "Region", "grade", "Quantity_purchased", "Value_purchased"]]
    flat = d.reset_index()
    flat.index = d.index
    if level == "country":
        flat = flat.assign(country="all")
    want = request(flat, level, dimension)
    records = want[UNIT_KEY].assign(Quantity=d.Quantity_purchased, Expenditure=d.Value_purchased, eligible=True)
    prices, conversions, admitted = estimate(records, scopes=scopes)
    raw = pd.concat([d.index.to_frame(index=False), d.reset_index(drop=True)], axis=1)
    group = (d.index.get_level_values("country") + ":" + d.index.get_level_values("i")).astype("string")
    target = want.drop(columns=["country", "t"]).assign(
        lot=1, group=pd.array(group, dtype="string"), evaluation=np.where(admitted, "in_fit", "unknown"))
    manifest = dict(
        method="capeau_dercon", version="1", lot_rule="constant", native_rule="constant",
        evidence_id=sha256(_canonical(_raw_table(records.reset_index(drop=True)))).hexdigest(),
        domain=dict(good="crop input, by crop for seed", market=level, period="t", unit="kg or L",
                    currency="currency per report", lot="standard units", form="grade", stage="input purchase"),
        options=dict(role="crop_expenditures purchase", scopes=dict(scopes or {}), observations=int(admitted.sum())),
        uncertainty="Classical log standard errors", validation="none held out")
    report = dict(rows=d, targets=target, quantity="Quantity_purchased", value="Value_purchased",
                  source_id=sha256(_canonical(_raw_table(raw))).hexdigest())
    return ll.Metrology.from_tables(manifest, prices=prices, conversions=conversions, reports={ROLE: report})


def as_food(view, level, dimension, scopes=None):
    """The trial's costume, for the check."""
    d = view[view[level].ne("")]
    f = d.assign(t=d.t, s="purchased", j=good(d), Quantity=d.Quantity_purchased, Expenditure=d.Value_purchased,
                 line=[str(k) for k in range(len(d))])
    f = f.rename(columns={level: "place"}).set_index(["t", "i", "place", "j", "u", "s", "line"])[["Quantity", "Expenditure"]]
    unit = pd.Series([(explicit_unit(u) or (dimension,))[0] for u in d.u], index=f.index, dtype="string")
    return ll.Metrology.capeau_dercon(f, country=COUNTRY, currency=CURRENCY, market="place", unit=unit, scopes=scopes,
                                      eligible=pd.Series(True, index=f.index))


class FitPrices:
    """The adapter: answers the internal price step from fits, narrowest place first."""

    def __init__(self, fits, dimension="kg", floor=pt.FLOOR):
        self.fits, self.dimension, self.floor = fits, dimension, floor

    def __call__(self, lines):
        out = pd.DataFrame({"Price": np.nan, "Price_source": "", "Price_level": "", "reports": 0,
                            "status": "unsupported"}, index=lines.index).astype(
                                {"Price_source": object, "Price_level": object, "status": object})
        for level, fit in self.fits.items():
            want = request(lines.assign(country="all") if level == "country" else lines, level, self.dimension)
            got = fit.conversions(want[UNIT_KEY])
            take = out.Price.isna() & got.native_price.notna() & got.native_n.ge(self.floor)
            out["Price"] = out.Price.where(~take, got.native_price.astype(float))
            out["reports"] = out.reports.where(~take, got.native_n)
            out["Price_level"] = out.Price_level.where(~take, level)
            out["status"] = out.status.where(~take, got.native_status)
            out["Price_source"] = out.Price_source.where(~take, f"metrology {fit.fit_id[:12]}")
        return out


if __name__ == "__main__":
    flat, place = pt.read(sys.argv[1], COUNTRY)
    view = pt.places(pt.purchases(flat, COUNTRY), place)
    view = view[view.pair.eq("complete") & ~view.buy_flag].drop(columns="u").rename(columns={"bought_u": "u"})
    for wave, name in (("2018-19", "Urea"), ("2021-22", "Urea"), ("2018-19", "Organic manure")):
        d = view[view.t.eq(wave) & view.input.eq(name)].reset_index(drop=True)
        print(f"\n#### {name} {wave}: {len(d)} purchases by {d.i.nunique()} households; units {d.u.value_counts().to_dict()}")
        fits = {level: fit_purchases(d, level) for level in pt.LEVELS}
        for level, fit in fits.items():
            p, food = fit.prices(), as_food(d, level, "kg").prices()
            a = p.set_index("market").price.astype(float).sort_index()
            b = food.set_index("market").price.astype(float).sort_index()
            same = len(a) == len(b) and bool(np.allclose(a, b, rtol=1e-9, equal_nan=True))
            print(f"{level:9s} fit_id {fit.fit_id[:16]}  price cells {len(p)}  {p.price_status.value_counts().to_dict()}  same as food costume: {same}")
        shared = fit_purchases(d, "v", scopes={u: "country" for u in d.u.unique() if explicit_unit(u) is None})
        k = shared.conversions()
        k = k[~k.factor_status.eq("exact")]
        if len(k):
            print("sizes shared over the country, from the cluster fit:")
            print(k.groupby("u").agg(kg_per_unit=("price_equivalent", "median"), status=("factor_status", "first"),
                                     factor_n=("factor_n", "max"), factor_anchor_n=("factor_anchor_n", "max")).to_string())
        # the lookup, on lines the household table must price
        use = pt.places(pt.household(flat, COUNTRY), place)
        use = use[use.t.eq(wave) & use.input.eq(name) & use.Quantity.gt(0)].reset_index(drop=True)
        got = FitPrices(fits)(use)
        same, _ = pt.evidence(pt.purchases(flat, COUNTRY), place)
        med, level, n = pt.ladder(same, use, "u")
        print("lines to price", len(use), "; fit answers", int(got.Price.notna().sum()), "; local medians answer", int(np.isfinite(med).sum()))
        r = pd.Series(got.Price.astype(float).to_numpy() / med).dropna()
        print("fit price / local median, quantiles 5 25 50 75 95:", r.quantile([.05, .25, .5, .75, .95]).round(3).tolist())
        show = use[["v", "u", "Quantity"]].assign(fit=got.Price, fit_level=got.Price_level, reports=got.reports, median=med, median_level=level, households=n)
        print(show.drop_duplicates(["u", "fit_level"]).head(10).to_string())
        target = request(use, "v", "kg")[UNIT_KEY].drop_duplicates()
        answer = fits["v"].conversions(target)
        print("cluster fit asked about every use line's cluster and unit:", answer.native_status.value_counts(dropna=False).to_dict())
        print(answer[answer.native_status.eq("unsupported")][["market", "u", "native_price", "native_status", "native_n"]].head(1).to_string())
        print(fits["v"].measurements(*ROLE[:1], role=ROLE[1]).head(2)[["native_quantity", "native_value", "native_unit", "check_status"]].to_string())
