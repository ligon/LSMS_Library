"""Crop sales as a price for seed: how far apart are the prices, and does fresh or dry matter?   python fresh.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 300, "display.max_columns", 40)
out = sys.argv[1]
for country in ("Burkina_Faso", "Mali", "Niger"):
    c = pd.read_parquet(f"{out}/{country}__crop_production.parquet").reset_index()
    print("\n##", country, "condition columns:", [k for k in c if "ondition" in k])
    flat, place = pt.read(out, country)
    p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
    x = pt.value(h, p, place, sale, country, **dict(FINAL, own_only=own_only(country)))
    s = x[x.input.eq("Seed") & x.Value.notna()]
    v = s.assign(src=np.where(s.Price_source.str.startswith("crop"), "crop sales", "purchases")).groupby(["t", "src"]).Value.agg(["size", "sum"]).unstack().fillna(0)
    v["round"] = x.groupby("t").Value.sum()
    print("seed by price source: rows, value"); print(v.round(0).to_string())
    k = sale[1][sale[1].key.eq("kg")]
    k = k.assign(price=k.paid / k.q)
    y = np.log(k.price)
    g = [k.t, k.crop]
    off = (y - y.groupby(g).transform("median")).where(y.groupby(g).transform("size").ge(5))
    print("sales per kg: rows, share 2x / 10x off the crop's country median, by round")
    print(pd.DataFrame({"n": off.groupby(k.t).count(), "2x": off.abs().gt(np.log(2)).groupby(k.t).mean(), "10x low": off.lt(-np.log(10)).groupby(k.t).mean(), "10x high": off.gt(np.log(10)).groupby(k.t).mean()}).round(3).to_string())
    stated = pt.evidence(p, place)[1]
    b = stated[stated.input.eq("Seed") & stated.key.eq("kg")]
    m = pd.DataFrame({"sale": k.groupby(["t", "crop"]).price.median(), "sales": k.groupby(["t", "crop"]).size(), "bought": (b.paid / b.q).groupby([b.t, b.crop]).median(), "purchases": b.groupby(["t", "crop"]).size()}).dropna()
    m = m[m.sales.ge(10) & m.purchases.ge(10)]
    print("seed bought against the crop sold, per kg:"); print(m.assign(ratio=m.bought / m.sale).round(2).to_string())
    for cond in [q for q in c if q in ("Condition_sold", "condition", "Condition")]:
        d = pd.DataFrame({q: pt._text(c, q) for q in ("t", "crop", "Unit_sold")}).assign(cond=c[cond].astype("string").fillna("").to_numpy())
        kg = pt._num(c, "Quantity_sold_kg")
        key, scale = pt.sized(d.Unit_sold)
        kg = kg.where(kg.gt(0), pt._num(c, "Quantity_sold") * np.where(np.array(key) == "kg", scale, np.nan))
        d["price"] = (pt._num(c, "Value_sold") / kg).to_numpy()
        d = d[d.price.gt(0) & np.isfinite(d.price)]
        print(cond, "of priced sales:", d.groupby(["t", "cond"]).size().unstack(fill_value=0).to_dict("index"))
        q = d[d.cond.ne("")].groupby(["t", "crop", "cond"]).price.agg(["size", "median"]).query("size >= 10").unstack()
        if len(q):
            print(q["median"].join(q["size"].add_suffix(" n")).dropna(thresh=4).round(0).to_string())
