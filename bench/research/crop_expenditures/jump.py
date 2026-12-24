"""What if a price is never carried between grams, kilograms and tonnes?   python jump.py DIR

The conversion steps price about one row in a hundred.  This counts the rows and the value they
carry, with every stated size pooled and with sizes pooled only inside a band
(under 50 g or ml; up to 200 kg or L; above), so that a gram never prices a kilogram, nor a kilogram a tonne.
"""
import sys

import numpy as np

import prototype as pt
from saleskg import sales_kg

out = sys.argv[1]
free = pt.sized


def banded(units):
    key, scale = free(units)
    band = np.select([scale < .05, scale <= 200], ["small", "mid"], "large")
    return [k if k not in ("kg", "L") else k if b == "mid" else f"{k} {b}" for k, b in zip(key, band)], scale


for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    p, h = pt.purchases(flat, country), pt.household(flat, country)
    sale = sales_kg(out, country, place)
    print("\n##", country)
    kept = {}
    for name, f in (("any stated size", free), ("inside a band", banded)):
        pt.sized = f
        s = sale if f is free else tuple(x.assign(key=np.where(x.key.isin(["kg", "L"]) & (f(x.u)[1] > 200), x.key + " large",
                                                              np.where(x.key.isin(["kg", "L"]) & (f(x.u)[1] < .05), x.key + " small", x.key))) for x in sale)
        x = pt.value(h, p, place, s, country)
        u = x[x.Quantity.gt(0)]
        kept[name] = u.Price
        conv = u.Price_source.fillna("").str.endswith("stated_size")
        by = u.groupby("t")
        top = u.sort_values("Value", ascending=False).groupby("t").head(10).groupby("t").Value.sum() / by.Value.sum()
        print(f"{name:16s} converted rows", conv.groupby(u.t).sum().to_dict(), "carry m", (u.Value.where(conv).groupby(u.t).sum() / 1e6).round(1).to_dict(),
              "of", (by.Value.sum() / 1e6).round(1).to_dict(), "; ten largest rows", top.round(2).to_dict(), "; priced", by.Price.count().to_dict())
        if f is banded:
            lost = u[u.Price.isna() & kept["any stated size"].notna()]
            print("   rows losing a value, by round, input and unit:", lost.groupby(["t", "input", "u"]).size().sort_values(ascending=False).head(8).to_dict())
        if f is banded:     # and Site Q's own rule (100 times the 90th percentile), read in kg or L within the input
            key, scale = free(u.u)
            std = (u.Quantity * scale).where(np.isin(key, ["kg", "L"]))
            cell = [u.t, u.input, key]
            ref = std.groupby(cell).transform(lambda q: q.quantile(.9)).where(std.groupby(cell).transform("count").ge(30))
            hit = std > 100 * ref.clip(lower=1)
            v = u.Value.mask(hit)
            top = v.groupby(u.t).apply(lambda q: q.nlargest(10).sum() / q.sum())
            print("   and implausible in kg blank: rows", hit.groupby(u.t).sum().to_dict(), "of which priced", (hit & u.Price.notna()).groupby(u.t).sum().to_dict(),
                  "; value left", (v.groupby(u.t).sum() / 1e6).round(1).to_dict(), "; ten largest rows", top.round(2).to_dict())
    pt.sized = free
