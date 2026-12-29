"""Three questions the largest rows raise.   python low.py DIR

1. An own price that is too LOW, by input: is the payment or the local median nearer the plot answers?
   Fertilizer in kg (a sack as 50 kg), sprays in litres; the reference price is the country's median.
2. Crop sales more than ten times off their country median.  3. Manure bought by the kilogram.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible
from lsms_library._food_iu import explicit_unit
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_columns", 40, "display.max_rows", 200)
out, low, sums = sys.argv[1], [], []
SPRAY = ["Herbicide", "Pesticide", "Fungicide"]
for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
    e, stated = pt.evidence(p, place)
    std = (stated.paid / stated.q).groupby([stated.t, stated.input, stated.key]).median()
    f = flat[~flat.farm & flat.Quantity.gt(0) & flat.input.isin(["Urea", "NPK", "DAP", *SPRAY]) & flat.t.isin(["2018-19", "2021-22"])]
    unit = [("kg", 50.) if u == "Sac" else explicit_unit(u) or (("L", 1.) if u == "Litres" else None) for u in f.u]
    want = np.where(f.input.isin(SPRAY), "L", "kg")
    size = [x[1] if x and x[0] == w else np.nan for x, w in zip(unit, want)]
    plots = (f.Quantity * size).groupby([f.t, f.i, f.input]).agg(lambda q: q.sum(skipna=False))
    final = dict(FINAL, own_only=own_only(country))
    x = pt.value(h, p, place, sale, country, **final)
    x["Value"] = x.Value.mask(implausible(x[x.Quantity.gt(0)]).reindex(x.index, fill_value=False))
    w = x[x.wild & (x.own < x.local) & x.t.isin(["2018-19", "2021-22"])].copy()
    w["spray"] = w.input.isin(SPRAY)
    key = np.where(w.spray, "L", "kg")
    w["ref"] = plots.reindex(pd.MultiIndex.from_frame(w[["t", "i", "input"]])).to_numpy() * std.reindex(pd.MultiIndex.from_arrays([w.t, w.input, key])).to_numpy()
    w["own_v"], w["loc_v"] = w.own * w.Quantity, w.local * w.Quantity
    w["same"] = w.Quantity <= 2 * w.Quantity_purchased
    low.append(w.assign(country=country))
    y = pt.value(h, p, place, sale, country, **final, sale_screen=True)
    y["Value"] = y.Value.mask(implausible(y[y.Quantity.gt(0)]).reindex(y.index, fill_value=False))
    s = sale[1]; drop = pt.screened(s)
    seed = x.input.eq("Seed")
    g = pd.DataFrame({"sales": s.groupby("t").size(), "screened": pd.Series(drop, index=s.index).groupby(s.t).sum(), "before": x.groupby("t").Value.sum() / 1e6, "after": y.groupby("t").Value.sum() / 1e6,
                      "rows changed": (x.Value.fillna(-1).sub(y.Value.fillna(-1)).abs() > 1).groupby(x.t).sum(), "rows lost": (x.Value.notna() & y.Value.isna()).groupby(x.t).sum()})
    print("\n##", country, "crop sales screened"); print(g.round(1).to_string())
    if country == "Mali":
        m = e[e.input.isin(["Manure", "Compost"]) & e.u.isin(["Kg", "Sac", "Cart (donkey)", "Charretée"])]
        print(m.groupby(["t", "input", "u"]).price.describe()[["count", "25%", "50%", "75%"]].round(0).to_string())
        k = x[x.input.eq("Manure") & x.u.eq("Kg") & x.Value.notna()]
        print("Manure used in Kg: rows, million, of the round's", k.groupby("t").Value.agg(["size", "sum"]).assign(all=x.groupby("t").Value.sum()).to_string())
        print(e[e.input.eq("Manure") & e.u.eq("Kg") & e.t.eq("2014-15")][["i", "v", "q", "paid", "price"]].sort_values("price").to_string(index=False))
a = pd.concat(low)
a["kind"] = np.where(a.spray, "spray", np.where(a.input.isin(["Urea", "NPK", "DAP"]), "fertilizer", "other"))
print("\nown price too low, all rows:"); print(a.groupby(["kind", "same"]).agg(n=("i", "size"), payment_value=("own_v", "sum"), local_value=("loc_v", "sum")).round(0).to_string())
r = a[a.ref.gt(0)].copy()
r["eo"], r["el"] = np.abs(np.log(r.own_v / r.ref)), np.abs(np.log(r.loc_v / r.ref))
r["closer"] = r.eo < r.el
print("with a reference:"); print(r.groupby(["kind", "same"]).agg(n=("i", "size"), payment_closer=("closer", "sum"), err_payment=("eo", "median"), err_local=("el", "median"), payment_value=("own_v", "sum"), local_value=("loc_v", "sum"), reference=("ref", "sum")).round(2).to_string())
s = r[r.same]
q = s.assign(ratio=s.loc_v / s.ref)
print("bought about what it used; local value over reference:", q.groupby(["kind", pd.cut(q.ratio, [0, .1, .5, 2, 10, 1e9])], observed=True).agg(n=("i", "size"), payment_closer=("closer", "sum"), local_m=("loc_v", lambda v: v.sum() / 1e6), payment_m=("own_v", lambda v: v.sum() / 1e6), ref_m=("ref", lambda v: v.sum() / 1e6)).round(2).to_string())
