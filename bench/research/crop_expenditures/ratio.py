"""Does the crop sold stand for the seed?  Seed price over crop price, by crop and round.   python ratio.py DIR

Seed: median price of 10 or more purchases (Mali 2017-18: payments over the seed used).  Crop: median of 10 or more sales.
Per kilogram, or per the same container where both were recorded in it.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from final import KEY
from fruit import GRAIN
from jump import implausible
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 300, "display.max_columns", 40)
out, ratios, used, thin = sys.argv[1], [], [], []
for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
    _, stated = pt.evidence(p, place)
    b = stated[stated.input.eq("Seed")][["t", "crop", "key", "paid", "q"]]
    if country == "Mali":
        x = flat[flat.t.eq("2017-18") & ~flat.farm & flat.input.eq("Seed") & flat.Quantity.gt(0) & flat.Value_purchased.gt(0)]
        key, scale = pt.sized(x.u)
        b = pd.concat([b, pd.DataFrame({"t": x.t, "crop": x.crop, "key": key, "paid": x.Value_purchased, "q": x.Quantity * scale})])
    s = sale[1]
    s = pd.concat([s, sale[0][~sale[0].key.isin(["kg", "L"])]]) if country == "Niger" else s
    s = s[~s.duplicated()]
    med = lambda d: (d.paid / d.q).groupby([d.t, d.crop, d.key]).agg(["median", "size"])
    m = med(b).join(med(s), lsuffix="_seed", rsuffix="_crop", how="inner")
    m = m[m.size_seed.ge(10) & m.size_crop.ge(10)]
    m["ratio"] = m.median_seed / m.median_crop
    ratios.append(m.reset_index().assign(country=country))
    few = med(b).join(med(s), lsuffix="_seed", rsuffix="_crop", how="inner").reset_index()
    few = few[~few.crop.str.contains(GRAIN, regex=True)].assign(ratio=lambda q: (q.median_seed / q.median_crop).round(1))
    thin.append(few.assign(country=country))
    v = pt.value(h, p, place, sale, country, **dict(FINAL, own_only=own_only(country)))
    v["Value"] = v.Value.mask(implausible(v[v.Quantity.gt(0)]).reindex(v.index, fill_value=False))
    v = v[v.input.eq("Seed") & v.Price_source.fillna("").str.startswith("crop") & v.Value.notna()]
    if country == "Mali":
        paid = pd.MultiIndex.from_frame(x[KEY].drop_duplicates())
        v = v[~pd.MultiIndex.from_frame(v[KEY]).isin(paid)]
    used.append(v.groupby(["t", "crop"]).Value.agg(["size", "sum"]).reset_index().assign(country=country))
r = pd.concat(ratios)
r["ratio"] = r.ratio.round(2)
print(r.sort_values(["country", "crop", "t"])[["country", "crop", "t", "key", "median_seed", "size_seed", "median_crop", "size_crop", "ratio"]].round(1).assign(ratio=r.sort_values(["country", "crop", "t"]).ratio).to_string(index=False))
by = r.groupby(["country", "crop"]).ratio.agg(["median", "min", "max", "size"])
print(by.to_string())
u = pd.concat(used).merge(by.reset_index(), on=["country", "crop"], how="left", suffixes=("", "_n"))
u["state"] = np.where(u["median"].isna(), "not tested", np.where(u["median"].between(1 / 3, 3), "within 3x", "outside 3x"))
print("\nseed priced at crop sales, by round (paid rows of Mali 2017-18 left out)")
print(u.groupby(["country", "t", "state"]).agg(crops=("crop", "nunique"), rows=("size", "sum"), million=("sum", lambda q: q.sum() / 1e6)).round(1).to_string())
print(u[u.state.ne("within 3x")].sort_values("sum", ascending=False).head(25)[["country", "t", "crop", "size", "sum", "median", "state"]].round(1).to_string(index=False))
print("\ncrops that are not grain, pulse, oilseed or cotton, whatever the number of purchases and sales")
print(pd.concat(thin).sort_values(["crop", "country", "t"])[["crop", "country", "t", "key", "median_seed", "size_seed", "median_crop", "size_crop", "ratio"]].round(1).to_string(index=False))
