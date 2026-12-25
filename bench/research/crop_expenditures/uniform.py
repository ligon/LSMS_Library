"""One rule for every round: whose price wins, and whom may a screened purchase price?   python uniform.py DIR

Reference: urea, NPK and DAP in the EHCVM rounds, the household's separate plot answers (kg; a sack as 50 kg)
times the country's median price per kilogram.  It uses neither the payment nor the household's total.
Mali 2017-18 has no second answer (its use IS the plot sum), so there the payments and the usual quantity speak.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible, top
from lsms_library._food_iu import explicit_unit
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_columns", 40, "display.max_rows", 200)
RULES = {"no screen": dict(), "screen": dict(screen=True),
         "R0 high kept": dict(screen=True, keep_high=True),
         "R1 + low kept if backed": dict(screen=True, keep_high=True, keep_low=True),
         "R2 R1 + screened price own cluster": dict(screen=True, keep_high=True, keep_low=True, near="all"),
         "R3 R1 + low screened price own cluster": dict(screen=True, keep_high=True, keep_low=True, near="low"),
         "R4 R0 + low screened price own cluster": dict(screen=True, keep_high=True, near="low")}
EHCVM = ["2018-19", "2021-22"]

if __name__ == "__main__":
    out, scored, totals, mali, keep = sys.argv[1], [], [], [], {}
    for country in ("Burkina_Faso", "Mali", "Niger"):
        flat, place = pt.read(out, country)
        p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
        e = pt.evidence(p, place)[0]
        kg = e[e.u.eq("Kg")].groupby(["t", "input"]).price.median()
        f = flat[~flat.farm & flat.Quantity.gt(0) & flat.input.isin(["Urea", "NPK", "DAP"]) & flat.t.isin(EHCVM)]
        size = [50. if u == "Sac" else (s[1] if (s := explicit_unit(u)) and s[0] == "kg" else np.nan) for u in f.u]
        plots = (f.Quantity * size).groupby([f.t, f.i, f.input]).agg(lambda q: q.sum(skipna=False))
        for name, kw in RULES.items():
            x = pt.value(h, p, place, sale, country, guard="up", **kw)
            x = x[x.Quantity.gt(0)].copy()
            x["Value"] = x.Value.mask(implausible(x))
            keep[country, name] = x
            totals.append(pd.DataFrame({"million": (x.groupby("t").Value.sum() / 1e6).round(1), "ten": (100 * top(x.Value, x.t)).round(0),
                                        "valued": x.groupby("t").Value.count()}).assign(country=country, rule=name))
            r = x[x.t.isin(EHCVM) & x.input.isin(["Urea", "NPK", "DAP"])].copy()
            # one served unit only, or the plot answers cannot be set against one row
            r = r[~r.duplicated(["t", "i", "input"], keep=False)]
            ix = pd.MultiIndex.from_frame(r[["t", "i", "input"]])
            r["ref"] = plots.reindex(ix).to_numpy() * kg.reindex(pd.MultiIndex.from_frame(r[["t", "input"]])).to_numpy()
            r["ref_own"] = r.Quantity * r.own
            scored.append(r[r.ref.gt(0)].assign(country=country, rule=name))
        if country == "Mali":
            a, b = keep["Mali", "no screen"], keep["Mali", "screen"]
            w = a.index[a.t.eq("2017-18") & a.u.eq("Sac") & a.Price_source.eq("own") & b.Price_source.fillna("").str.startswith("local") & a.own.lt(b.Price / 10)]
            fert = a.t.eq("2017-18") & a.input.isin(["Urea", "NPK", "DAP", "Other inorganic"]) & a.u.eq("Sac")
            odd = a.index[fert & a.v.isin(["399", "402", "403", "635"])]
            print("Mali 2017-18, fertilizer used in Sac: median quantity; the 66 rows", a.loc[w].Quantity.median(), "; clusters 399 402 403 635", a.loc[odd].Quantity.median(), "of", len(odd),
                  "rows; all others", a[fert & ~a.index.isin(w.union(odd))].Quantity.median())
            fe = e[e.t.eq("2017-18") & e.input.isin(["Urea", "NPK", "DAP", "Other inorganic"]) & e.u.eq("Sac")]
            v = fe.assign(low=fe.price.lt(1150)).groupby("v").low.agg(["sum", "size"])
            print("clusters by purchases in Sac under 1,150 CFA:", v[v["sum"].ge(1)].sort_values("sum", ascending=False).T.to_string())
            for name in RULES:
                x = keep["Mali", name]
                no = [k for k in odd if k not in w and not a.Quantity_purchased.loc[k] > 0]
                mali.append(dict(rule=name, n=len(w), million=x.loc[w].Value.sum() / 1e6, paid=x.loc[w].Expenditure.sum() / 1e6, own_kept=int(x.loc[w].Price_source.eq("own").sum()),
                                 price_under_1000=int(x.loc[w].Price.lt(1000).sum()), no_purchase_rows=len(no), no_purchase_million=x.loc[no].Value.sum() / 1e6))
    print(pd.DataFrame(mali).round(2).to_string(index=False))
    a = pd.concat(scored)
    a["err"] = np.abs(np.log(a.Value / a.ref))
    base = a[a.rule.eq("screen")]
    band = np.where(~base.wild, "", np.where(base.own > base.local, "own too high", "own too low"))
    group = pd.Series(np.where(base.wild, band, np.where(base.own.notna(), "own price, not wild", "no purchase in this unit")), index=pd.MultiIndex.from_frame(base[["country", "t", "i", "input"]]))
    a["group"] = group.reindex(pd.MultiIndex.from_frame(a[["country", "t", "i", "input"]])).to_numpy()
    s = a.groupby(["group", "rule"], sort=False).err.agg(rows="count", median="median", within2x=lambda s: s.lt(np.log(2)).sum(), over10x=lambda s: s.gt(np.log(10)).sum())
    print("\nall fertilizer rows with a reference, grouped by the state under the screen alone"); print(s.round(3).to_string())
    print("\nover 10x, by round"); print(a[a.err.gt(np.log(10))].groupby(["rule", "country", "t"], sort=False).size().unstack([1, 2], fill_value=0).to_string())
    g = a[a.group.eq("no purchase in this unit")]
    print("\nno-purchase rows, value million against reference"); print(g.groupby(["rule"], sort=False).agg(value=("Value", "sum"), ref=("ref", "sum")).div(1e6).round(1).to_string())
    t = pd.concat(totals).reset_index().set_index(["country", "t", "rule"]).unstack("rule")
    for k in ("million", "ten", "valued"):
        print("\n", k); print(t[k][list(RULES)].rename(columns=lambda c: c.split(" ")[0] if c[0] == "R" else c).to_string())
