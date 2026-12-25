"""When a household's own price is more than ten times off its neighbours', which is right?   python wild.py DIR

EHCVM rounds only.  The same household also reported the input plot by plot, on another form.  For urea,
NPK and DAP those answers (kg; a sack as 50 kg) times the country's median price per kilogram give a
reference value that uses neither the household's payment nor its total.  Two ways to value the total:
the own price (value = payment x used / bought) and the local median.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from lsms_library._food_iu import explicit_unit
from saleskg import sales_kg

pd.set_option("display.width", 220)
out, every = sys.argv[1], []
for country, waves in (("Burkina_Faso", ["2018-19", "2021-22"]), ("Mali", ["2018-19", "2021-22"]), ("Niger", ["2018-19", "2021-22"])):
    flat, place = pt.read(out, country)
    p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
    e = pt.evidence(p, place)[0]
    kg = e[e.u.eq("Kg")].groupby(["t", "input"]).price.median()
    f = flat[~flat.farm & flat.Quantity.gt(0) & flat.input.isin(["Urea", "NPK", "DAP"]) & flat.t.isin(waves)]
    size = [50. if u == "Sac" else (s[1] if (s := explicit_unit(u)) and s[0] == "kg" else np.nan) for u in f.u]
    plots = (f.Quantity * size).groupby([f.t, f.i, f.input]).agg(lambda q: q.sum(skipna=False))
    for name, screen in (("as designed", False), ("donors screened", True)):
        x = pt.value(h, p, place, sale, country, guard="up", screen=screen)
        w = x[x.wild & x.t.isin(waves)].copy()
        w["ref"] = plots.reindex(pd.MultiIndex.from_frame(w[["t", "i", "input"]])).to_numpy() * kg.reindex(pd.MultiIndex.from_frame(w[["t", "input"]])).to_numpy()
        w["Own"], w["Local"] = w.own * w.Quantity, w.local * w.Quantity
        print(country, name, "own prices set aside", w.groupby("t").size().to_dict(), "; value m, own price", (w.groupby("t").Own.sum() / 1e6).round(1).to_dict(),
              "local median", (w.groupby("t").Local.sum() / 1e6).round(1).to_dict(), "; payments", (w.groupby("t").Expenditure.sum() / 1e6).round(1).to_dict())
        every.append(w[w.ref.gt(0)].assign(country=country, rule=name))
a = pd.concat(every)
a["err_own"], a["err_local"] = np.abs(np.log(a.Own / a.ref)), np.abs(np.log(a.Local / a.ref))
a["closer"] = a.err_own < a.err_local
print("\nurea, NPK and DAP rows with plot answers in kg or sacks: error of the value against the reference")
t = a.groupby(["rule", "country", "t"]).agg(rows=("i", "size"), own_closer=("closer", "sum"), median_err_own=("err_own", "median"), median_err_local=("err_local", "median"),
                                          own_within_2x=("err_own", lambda s: s.lt(np.log(2)).sum()), local_within_2x=("err_local", lambda s: s.lt(np.log(2)).sum()))
print(t.round(2).to_string())
b = a[a.rule.eq("donors screened")]
print("\ndonors screened, by the side the own price is on")
b = b.assign(side=np.where(b.own > b.local, "own price high", "own price low"),
             used=np.where(b.Quantity <= 2 * b.Quantity_purchased, "used at most twice what it bought", "used more, or bought in another unit"))
print(b.groupby(["side", "used"]).agg(rows=("i", "size"), own_closer=("closer", "sum"), err_own=("err_own", "median"), err_local=("err_local", "median")).round(2).to_string())
