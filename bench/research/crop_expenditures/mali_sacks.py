"""Mali 2017-18: fertilizer in "Sac" that is really in kilograms, by cluster.   python mali_sacks.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 200)
out, FERT = sys.argv[1], ["Urea", "NPK", "DAP", "Other inorganic"]
flat, place = pt.read(out, "Mali")
flat = flat[flat.t.eq("2017-18")]
p, h, sale = pt.purchases(flat, "Mali"), pt.household(flat, "Mali"), sales_kg(out, "Mali", place)
e = pt.evidence(p, place)[0]
e = e[e.input.isin(FERT)]
print("fertilizer purchases by unit", e.u.value_counts().to_dict())
s = e[e.u.eq("Sac")]
print("price of a Sac, quantiles", s.price.quantile([.05, .1, .25, .5, .75, .95]).tolist(), "; between 1,150 and 5,000:", int(s.price.between(1150, 5000).sum()), "; under 1,150:", int(s.price.lt(1150).sum()), "of", len(s))
h = h[h.input.isin(FERT) & h.Quantity.gt(0)]
v = s.assign(low=s.price.lt(1150)).groupby("v").agg(purchases=("low", "size"), low=("low", "sum"), households=("i", "nunique"), median_price=("price", "median"), median_bought=("q", "median"))
v["Region"] = v.index.map(dict(zip(place.v, place.Region)))
v["used_sac_rows"], v["median_used_sac"] = h[h.u.eq("Sac")].groupby("v").size(), h[h.u.eq("Sac")].groupby("v").Quantity.median()
v["used_kg_rows"] = h[h.u.eq("Kg")].groupby("v").size()
print(v[v.low.gt(0)].sort_values(["low", "purchases"], ascending=False).fillna(0).to_string())
print("low purchases: price quantiles", s[s.price.lt(1150)].price.quantile([.1, .25, .5, .75, .9]).tolist(), "; exactly 220:", int(s.price.eq(220).sum()), "; quantity", s[s.price.lt(1150)].q.describe().round(1).to_dict())
print("other purchases: quantity", s[s.price.ge(1150)].q.describe().round(1).to_dict())
g = h[h.u.eq("Sac")]
print("used in Sac by size: over 50:", int(g.Quantity.gt(50).sum()), "over 100:", int(g.Quantity.gt(100).sum()), "of", len(g))
allv = v.index[v.low.eq(v.purchases) & v.low.ge(3)]
print("clusters with 3+ purchases, all low:", list(allv), "; rows used in Sac there", int(h[h.v.isin(allv) & h.u.eq("Sac")].shape[0]))
x = pt.value(h, p, place, sale, "Mali", guard="up", screen=True, keep_high=True, near="low")
x = x[x.v.isin(v.index[v.low.gt(v.purchases / 2) & v.low.ge(3)]) & x.u.eq("Sac")]
print("rows in clusters mostly low, by price taken:", x.assign(cheap=np.where(x.Price.lt(1150), "about 220", "about 11,500")).groupby(["cheap", "Price_source", "level"], dropna=False).agg(n=("i", "size"), million=("Value", lambda q: q.sum() / 1e6), median_q=("Quantity", "median")).round(2).to_string())
print(x[x.Price.ge(1150)].nlargest(12, "Value")[["i", "input", "Quantity", "Quantity_purchased", "Expenditure", "Price", "Price_source", "level", "Price_households", "Value"]].to_string(index=False))
