"""Do a few use quantities carry the value totals, and does Site Q's rule in kilograms catch them?   python tonnes.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt

out = sys.argv[1]
for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    x = pt.value(pt.household(flat, country), pt.purchases(flat, country), place, pt.sales(out, country, place), country)
    u = x[x.Quantity.gt(0)].copy()
    u["key"], scale = pt.sized(u.u)
    u["std"] = (u.Quantity * scale).where(u.key.isin(["kg", "L"]))
    print(f"\n######## {country}")
    ref = pd.Series(np.nan, index=u.index)
    for by in (["t", "key", "input", "crop"], ["t", "key", "input"], ["t", "key"]):
        g = u.groupby(by)["std"]
        ref = ref.fillna(g.transform(lambda s: s.quantile(.9)).where(g.transform("count").ge(30)))
    for k in (100, 10):
        hit = u["std"] > k * ref.clip(lower=1)
        v = u.Value.fillna(0)
        print(f"over {k}x the 90th percentile in kg or L: rows", hit.groupby(u.t).sum().to_dict(), "; units", u.u[hit].value_counts().head(4).to_dict(),
              "; value m, all and without", {t: (round(v[u.t.eq(t)].sum() / 1e6), round(v[u.t.eq(t) & ~hit].sum() / 1e6)) for t in sorted(u.t.unique())})
        if k == 100:
            rest = u[~hit]
            top = rest.sort_values("Value", ascending=False).groupby("t").head(10).groupby("t").Value.sum() / rest.groupby("t").Value.sum()
            print("   share of value in the ten largest rows left:", top.round(2).to_dict())
            bought = u[hit & u.Expenditure.notna()]
            print("   of them, with a payment in the same unit:", len(bought), "paying", bought.Expenditure.sum())
    print("   largest rows left in each round:")
    print(rest.sort_values("Value", ascending=False).groupby("t").head(3)[["t", "i", "input", "crop", "u", "Quantity", "Price", "Price_source", "Value"]].sort_values(["t", "Value"]).round(0).to_string(index=False))
