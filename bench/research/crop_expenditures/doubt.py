"""Can the rows whose unit is wrong be found without naming clusters?   python doubt.py DIR

Mark: a row priced by others from outside its cluster, where the cluster has 3 or more purchases by other households
in the same unit (any input but seed) and at least half of them are more than ten times BELOW their country median.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from final import carts, doubtful, seed_paid
from jump import implausible
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 200)
out = sys.argv[1]
for country in ("Burkina_Faso", "Mali", "Niger"):
    raw, place = pt.read(out, country)
    flat, sale = carts(raw, country), sales_kg(out, country, place)
    p, h = pt.purchases(flat, country), pt.household(flat, country)
    x = seed_paid(pt.value(h, p, place, sale, country, **dict(FINAL, own_only=own_only(country))), flat, country)
    x = x[x.Quantity.gt(0)].reset_index(drop=True)
    x["Value"] = x.Value.mask(implausible(x))
    mark = doubtful(x, pt.evidence(p, place)[0])
    usual = x.groupby(["t", "input", "u"]).Quantity.transform("median")
    m = x[mark].assign(times=(x.Quantity / usual)[mark])
    print("\n##", country, "marked:", m.groupby("t").agg(rows=("i", "size"), clusters=("v", "nunique"), million=("Value", lambda q: q.sum() / 1e6), times_usual=("times", "median")).round(1).to_string() if len(m) else "none")
    if len(m):
        print(m.groupby(["t", "v", "u"]).agg(rows=("i", "size"), million=("Value", lambda q: q.sum() / 1e6), times_usual=("times", "median")).round(1).to_string())
        big = x[x.t.eq("2017-18") & x.u.eq("Sac") & x.v.isin(["297", "399", "402", "403", "635", "636", "637", "819", "341", "342"]) & x.level.isin(["Region", "country"]) & x.input.ne("Seed")]
        print("rows in the ten Mali clusters priced from outside:", len(big), round(big.Value.sum() / 1e6, 1), "; not marked:")
        print(big[~big.index.isin(m.index)][["i", "input", "Quantity", "Price", "level", "Value"]].sort_values("Value", ascending=False).head(12).to_string(index=False))
        print(m[["i", "input", "Quantity", "Price", "level", "Value"]].sort_values("Value", ascending=False).to_string(index=False))
