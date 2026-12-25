"""How far may a price be carried between units of stated size?   python jump.py DIR

A price per kilogram can value a 50 kg sack, but a slip between grams, kilograms and tonnes is then
multiplied by a thousand.  Ten rounds, four rules: every stated size pooled; prices kept inside a size
band (under 50 g or ml; up to 200 kg or L; above); prices never carried UP to a larger band; and that last
one with Site Q's rule in kg or L (a use over 100 times the 90th percentile of the input gets no value).
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_columns", 40)


def implausible(u):
    key, scale = pt.sized(u.u)
    std = (u.Quantity * scale).where(np.isin(key, ["kg", "L"]))
    g = std.groupby([u.t, u.input, key])
    return std > 100 * g.transform(lambda q: q.quantile(.9)).where(g.transform("count").ge(30)).clip(lower=1)


def top(v, t, n=10):
    return v.groupby(t).apply(lambda q: q.nlargest(n).sum() / q.sum())


if __name__ == "__main__":
    out, rows = sys.argv[1], []
    for country in ("Burkina_Faso", "Mali", "Niger"):
        flat, place = pt.read(out, country)
        p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
        got = {}
        for name, kw in (("pooled", {}), ("both", dict(guard="both")), ("up", dict(guard="up")), ("plan", dict(guard="up", screen=True, own_only=pt.other))):
            x = pt.value(h, p, place, sale, country, **kw)
            got[name] = x[x.Quantity.gt(0)]
        hit = implausible(got["pooled"])
        got["both+Q"], got["up+Q"] = got["both"].assign(Value=got["both"].Value.mask(hit)), got["up"].assign(Value=got["up"].Value.mask(hit))
        got["plan+Q"] = got.pop("plan")
        got["plan+Q"] = got["plan+Q"].assign(Value=got["plan+Q"].Value.mask(hit))
        base = got["pooled"]
        for name, u in got.items():
            lost = base.Value.notna() & u.Value.isna()
            rows.append(pd.DataFrame({"million": (u.groupby("t").Value.sum() / 1e6).round(1), "ten": (100 * top(u.Value, u.t)).round(0),
                                      "valued": u.groupby("t").Value.count(), "lost": lost.groupby(u.t).sum()}).assign(country=country, rule=name))
            if name in ("up", "up+Q", "plan+Q"):
                print(country, name, "rows losing a value:", base[lost].groupby(["t", "input", "u"]).size().sort_values(ascending=False).head(8).to_dict())
    a = pd.concat(rows).reset_index().set_index(["country", "t", "rule"]).unstack("rule")
    order = ["pooled", "both", "both+Q", "up", "up+Q", "plan+Q"]
    for k in ("million", "ten", "valued", "lost"):
        print("\n", k)
        print(a[k][order].to_string())
