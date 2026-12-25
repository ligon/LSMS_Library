"""Fertilizer bought "per Kg": how many of those prices are the price of a sack?   python slips.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt

pd.set_option("display.width", 220, "display.max_rows", 200)
out = sys.argv[1]
for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    e = pt.evidence(pt.purchases(flat, country), place)[0]
    if not len(e):
        continue
    k = e[e.u.eq("Kg") & ~e.input.eq("Seed")]
    drop = pt.screened(e)
    k = k.assign(drop=drop[np.flatnonzero((e.u.eq("Kg") & ~e.input.eq("Seed")).to_numpy())])
    g = k.groupby(["t", "input"])
    a = g.price.describe(percentiles=[.1, .25, .5, .75, .9])[["count", "10%", "25%", "50%", "75%", "90%"]]
    a["over 3000"] = g.price.apply(lambda s: s.gt(3000).sum())
    a["dropped low"] = k[k["drop"] & k.price.lt(g.price.transform("median"))].groupby(["t", "input"]).size()
    a["dropped high"] = k[k["drop"] & k.price.gt(g.price.transform("median"))].groupby(["t", "input"]).size()
    print("\n##", country); print(a[a["count"].ge(30) & a["50%"].lt(20000)].fillna(0).round(0).astype(int).to_string())
    s = e[e.input.isin(["Urea", "NPK", "DAP"]) & e.u.str.startswith("Sac")]
    if len(s):
        print(s.groupby(["t", "input", "u"]).price.describe()[["count", "25%", "50%", "75%"]].query("count >= 10").round(0).astype(int).to_string())
    n = k[k.input.isin(["Urea", "NPK", "DAP"])]
    v = n.assign(high=n.price.gt(3000)).groupby(["t", "v"]).high.agg(["mean", "size"])
    v = v[v["size"].ge(3)]
    print("clusters with 3+ fertilizer purchases in Kg:", v.groupby("t").size().to_dict(), "; at least half of them over 3,000 per Kg:", v["mean"].ge(.5).groupby("t").sum().to_dict())
