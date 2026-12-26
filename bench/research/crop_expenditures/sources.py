"""Rows and value by price step, with the largest-value slips set aside.   python sources.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from saleskg import sales_kg

out = sys.argv[1]
pd.set_option("display.width", 200)
for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    x = pt.value(pt.household(flat, country), pt.purchases(flat, country), place, sales_kg(out, country, place), country)
    u = x[x.Quantity.gt(0)]
    src = u.Price_source.fillna("blank")
    print("\n##", country)
    print((u.groupby(["t", src]).agg(rows=("Quantity", "size"), value_m=("Value", lambda s: round(s.sum() / 1e6, 1))).unstack(0).fillna(0)).to_string())
    print("blank reasons", u[u.Price.isna()].groupby(["t", "reason"]).size().unstack(0).fillna(0).astype(int).to_dict())
    print("rows", len(x), "use rows", len(u), "priced", round(float(u.Price.notna().mean()), 3), "by round", u.Price.notna().groupby(u.t).mean().round(3).to_dict())
