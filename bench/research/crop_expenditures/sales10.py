"""Crop sales as a price for seed: a ten-times screen, or one pool per kilogram.   python sales10.py DIR

As designed, seed in Kg looks first at sales labelled Kg, then at every sale the survey gives in kilograms.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 100)
out = sys.argv[1]
for country, rounds in (("Mali", ["2014-15", "2017-18"]), ("Niger", ["2011-12", "2014-15"])):
    flat, place = pt.read(out, country)
    p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
    sale = [s.reset_index(drop=True) for s in sale]
    y = np.log(sale[1].paid / sale[1].q)
    g = y.groupby([sale[1].t, sale[1].crop, sale[1].key])
    off = (y - g.transform("median")).abs().gt(np.log(10)) & g.transform("size").ge(5)
    a = {}
    n0 = len(sale[0])       # the first n0 rows of sale[1] are sale[0], per kilogram
    assert (sale[0].i.to_numpy() == sale[1].i.to_numpy()[:n0]).all()
    metric = sale[0].key.isin(["kg", "L"])
    print("\n##", country, "crop sales in all / labelled Kg", sale[1].groupby("t").size().to_dict(), metric.groupby(sale[0].t).sum().to_dict())
    for name, s in (("all sales", sale), ("screen", [sale[0][~off.to_numpy()[:n0]], sale[1][~off]]), ("one pool", [sale[0][~metric], sale[1]]),
                    ("both", [sale[0][~metric & ~off.to_numpy()[:n0]], sale[1][~off]])):
        x = pt.value(h, p, place, s, country, **dict(FINAL, own_only=own_only(country)))
        a[name] = x.assign(Value=x.Value.mask(implausible(x[x.Quantity.gt(0)]).reindex(x.index, fill_value=False)))
    o = a["all sales"]
    k = o.t.isin(rounds)
    print("sales dropped", off.groupby(sale[1].t).sum().to_dict())
    for name, n in a.items():
        print(name, "million", (n[k].groupby("t").Value.sum() / 1e6).round(1).to_dict(), "; rows valued", n[k].groupby("t").Value.count().to_dict(), "; rows changed", ((o.Value - n.Value).abs() > 1)[k].groupby(o.t).sum().to_dict())
    d = pd.DataFrame({"t": o.t, "crop": o.crop, **{q: v.Value for q, v in a.items()}})[k & o.input.eq("Seed")]
    c = d.groupby(["t", "crop"]).sum().div(1e6)
    print(c[c.max(axis=1).gt(.5)].round(1).to_string())
    m = pd.DataFrame({q: v.Price.where(v.Price_source.fillna("").str.startswith("crop") & v.u.eq("Kg")) for q, v in a.items()}).groupby([o.t, o.crop]).median()
    print("median price per kg used:"); print(m[m.index.get_level_values("crop").isin(["Arachide", "Coton", "Riz", "Mil", "Maïs", "Sorgho"])].dropna().round(0).to_string())
    if country == "Mali":
        q = sale[1][sale[1].t.eq("2014-15") & sale[1].crop.eq("Arachide") & sale[1].key.eq("kg")]
        print("groundnut sales 2014-15 per kg, by region:", (q.paid / q.q).groupby(q.Region).describe()[["count", "25%", "50%", "75%"]].round(0).to_string())
        z = o[k & o.crop.eq("Arachide") & o.t.eq("2014-15") & o.Value.notna()]
        print(z.groupby(["Region", "level", "u"]).agg(rows=("i", "size"), price=("Price", "median"), million=("Value", lambda q: q.sum() / 1e6), n=("Price_households", "median")).query("million > .3").round(1).to_string())
