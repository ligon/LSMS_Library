"""Where the household's total and its plot answers for the same input differ more than ten times.   python disagree.py DIR

The six EHCVM rounds have both answers.  They can be compared when every unit on both sides states a size in the
same dimension (kg or L), or is the same label.  A bare sack states no size: mineral fertilizer is taken as
anything from 25 to 50 kg (2,056 of the 2,066 fertilizer purchases in a sack of stated size), anything else as 25 to
100, and the row is marked only if no size in that range brings the two within ten times.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from final import carts, seed_paid
from jump import implausible, top
from lsms_library._food_iu import explicit_unit
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 260, "display.max_rows", 300, "display.max_columns", 40)
SACKS, SACK, WILD = {"Sac"}, {True: (25., 50.), False: (25., 100.)}, 10
MINERAL = "Urea|NPK|DAP|hosphate|inorgani"
KEY = ["t", "i", "input", "crop"]


def spans(d, sack=SACK):
    """dimension (kg, L or the label itself) and the smallest and largest size of one unit."""
    r = [(z[0], z[1], z[1]) if (z := explicit_unit(x)) else ("kg", *sack[bool(m)]) if x in SACKS and sack else (x, 1., 1.) for x, m in zip(d.u, d.input.str.contains(MINERAL, regex=True))]
    return pd.DataFrame(r, columns=["dim", "lo", "hi"], index=d.index)


def total(d, sack=SACK):
    s = spans(d, sack)
    d = d.assign(dim=s.dim, lo=d.Quantity * s.lo, hi=d.Quantity * s.hi)
    return d.groupby(KEY).agg(dim=("dim", "first"), dims=("dim", "nunique"), lo=("lo", "sum"), hi=("hi", "sum"), units=("u", lambda u: "+".join(sorted(set(u)))), q=("Quantity", "sum"))


def compare(x, flat, country, sack=SACK, wild=WILD):
    """Per row of x: has plot answers; comparable; marked (and by how much at least)."""
    farm = flat[flat.farm & flat.Quantity.gt(0)]
    plots = flat[~flat.farm & flat.Quantity.gt(0) & flat.t.isin(["2018-19", "2021-22"])]
    a, b = total(farm[farm.t.isin(["2018-19", "2021-22"])], sack), total(plots, sack)
    j = a.join(b, how="inner", lsuffix="_f", rsuffix="_p")
    j["ok"] = j.dims_f.eq(1) & j.dims_p.eq(1) & j.dim_f.eq(j.dim_p) & ~j.dim_f.isin(["Unknown", "Autre", ""])
    j["times"] = np.where(j.lo_f > j.hi_p, j.lo_f / j.hi_p, np.where(j.lo_p > j.hi_f, -j.lo_p / j.hi_f, 1.)) * 1.
    j["mark"] = j.ok & j.times.abs().gt(wild)
    r = j.reindex(pd.MultiIndex.from_frame(x[KEY]))
    return pd.DataFrame({"both": r.dim_f.notna().to_numpy(), "ok": r.ok.fillna(False).to_numpy(dtype=bool), "mark": r.mark.fillna(False).to_numpy(dtype=bool), "times": r.times.to_numpy(), "plots": (r.q_p.map("{:g}".format) + " " + r.units_p.astype(str)).to_numpy()}, index=x.index)


if __name__ == "__main__":
    out, rows, listing = sys.argv[1], [], []
    for country in ("Burkina_Faso", "Mali", "Niger"):
        raw, place = pt.read(out, country)
        flat, sale = carts(raw, country), [s[~s.crop.eq("Coton")] for s in sales_kg(out, country, place)]
        p = pt.purchases(flat, country)
        x = seed_paid(pt.value(pt.household(flat, country), p, place, sale, country, **dict(FINAL, own_only=own_only(country))), flat, country)
        x = x[x.Quantity.gt(0)].copy()
        x["Value"] = x.Value.mask(implausible(x))
        for label, sack in (("with bare sacks", SACK), ("sack up to 100 kg", {True: (25., 100.), False: (25., 100.)}), ("stated sizes only", None)):
            c = compare(x, flat, country, sack)
            y = x.join(c)
            y["rank"] = y.groupby("t").Value.rank(ascending=False)
            m = y[y["mark"] & y.Value.notna()]
            # where the value is simply what the household paid, the wrong unit cancels
            backed = m.Price_source.eq("own") & (m.Quantity <= 2 * m.Quantity_purchased)
            g = y.groupby("t")
            rows.append(pd.DataFrame({"rows": g.size(), "with plot answers": g.both.sum(), "comparable": g.ok.sum(), "marked": g["mark"].sum(), "marked with value": m.groupby("t").size(),
                                      "total too high": m.times.gt(0).groupby(m.t).sum(), "million": g.Value.sum() / 1e6, "marked million": m.groupby("t").Value.sum() / 1e6,
                                      "value is the payment: rows": backed.groupby(m.t).sum(), "and million": m[backed].groupby("t").Value.sum() / 1e6,
                                      "total too high, other": (m.times.gt(0) & ~backed).groupby(m.t).sum(), "its million": m[m.times.gt(0) & ~backed].groupby("t").Value.sum() / 1e6,
                                      "of the ten largest": m[m["rank"].le(10)].groupby("t").size(), "of the 100 largest": m[m["rank"].le(100)].groupby("t").size()}).assign(country=country, sizes=label))
            if sack is SACK:
                listing.append(m.assign(country=country, backed=backed).sort_values("Value", ascending=False).groupby("t").head(12))
                print("\n##", country, "marked, by input:", m.groupby(["t", "input"]).Value.agg(["size", "sum"]).assign(sum=lambda d: (d["sum"] / 1e6).round(1)).sort_values("sum", ascending=False).groupby("t").head(6).to_string())
                r = y[y.ok & y.Value.notna()]
                print("comparable rows, how far apart:", pd.cut(r.times.abs(), [0, 1.0001, 2, 3, 5, 10, 30, 100, 1e9]).groupby(r.t).value_counts().unstack(0).to_string())
                print("bare units on the plot side that cannot be compared:", y[y.both & ~y.ok].plots.str.split(" ", n=1).str[1].value_counts().head(8).to_dict())
    a = pd.concat(rows).reset_index()
    a = a[a.t.isin(["2018-19", "2021-22"])].fillna(0)
    a["without marked"] = a.million - a["marked million"]
    print("\n", a.set_index(["sizes", "country", "t"]).round(1).to_string())
    l = pd.concat(listing)
    print("\nmarked among the ten largest of each round:"); print(l[l["rank"].le(10)][["country", "t", "i", "input", "Quantity", "u", "plots", "times", "Expenditure", "Value", "backed"]].round(1).to_string(index=False))
    print(l[["country", "t", "i", "input", "crop", "Quantity", "u", "plots", "times", "Quantity_purchased", "Expenditure", "Price", "Price_source", "Value", "backed"]].round(1).to_string(index=False))
