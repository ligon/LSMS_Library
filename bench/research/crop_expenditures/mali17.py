"""Mali 2017-18: the rows the donor screen moves most.   python mali17.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_columns", 40)
out = sys.argv[1]
flat, place = pt.read(out, "Mali")
p, h, sale = pt.purchases(flat, "Mali"), pt.household(flat, "Mali"), sales_kg(out, "Mali", place)
got = {}
for s in (False, True):
    x = pt.value(h, p, place, sale, "Mali", guard="up", screen=s, keep_high=True)
    got[s] = x.assign(Value=x.Value.mask(implausible(x[x.Quantity.gt(0)]).reindex(x.index, fill_value=False)))
a = pd.read_parquet(f"{out}/Mali__plot_features.parquet").reset_index()
ha = pd.to_numeric(a.Area, errors="coerce").groupby([a.t.astype(str), a.i.astype(str)]).sum()
d = got[True][["t", "i", "input", "u", "Quantity", "Quantity_purchased", "Expenditure", "own"]].assign(
    before=got[False].Price, src=got[False].Price_source, after=got[True].Price, src2=got[True].Price_source, move=(got[True].Value - got[False].Value) / 1e6)
d = d[d.t.eq("2017-18") & d.move.abs().gt(.001)]
d["ha"] = ha.reindex(pd.MultiIndex.from_frame(d[["t", "i"]])).to_numpy()
d["sacks_ha"] = d.Quantity / d.ha
print("rows", len(d), "sum m", round(d.move.sum(), 1)); print(d.groupby(["input", "u", "src", "src2"]).agg(n=("i", "size"), move=("move", "sum")).query("abs(move) > 1").round(1).to_string())
print(d.nlargest(14, "move").drop(columns="t").round(2).to_string(index=False))
w = d[d.src.eq("own") & d.src2.str.startswith("local") & d.u.eq("Sac") & d.own.lt(d.after / 10)]
fert = w[w.ha.gt(0)]
print("own price kept before and set aside after, in Sac:", len(w), "move", round(w.move.sum(), 1), "; median units per ha", round(fert.sacks_ha.median(), 1), "; used equals bought", int(np.isclose(w.Quantity, w.Quantity_purchased).sum()),
      "; payment", round(w.Expenditure.sum() / 1e6, 2), "m; own price quantiles", w.own.quantile([.1, .5, .9]).round(0).tolist())
g = got[True][got[True].t.eq("2017-18") & got[True].u.eq("Sac") & got[True].input.isin(["Urea", "NPK", "DAP", "Other inorganic"]) & got[True].Quantity.gt(0) & ~got[True].index.isin(w.index)]
print("all other fertilizer rows in Sac: median units per ha", round((g.Quantity / ha.reindex(pd.MultiIndex.from_frame(g[["t", "i"]])).to_numpy()).replace(np.inf, np.nan).median(), 2))
