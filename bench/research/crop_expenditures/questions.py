"""Sizes of the open questions in the plan of GH #2395.   python questions.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from lsms_library._food_iu import explicit_unit

pd.set_option("display.width", 200, "display.max_rows", 300)
out = sys.argv[1]
#: One cart, spelled two ways by two questions of the same file (codes 5; 2021-22 case only).
FOLD = {"Burkina_Faso": {"2018-19": {"Charrette": "Charrettée"}},
        "Niger": {"2021-22": {"Charrette Bovine": "Charrette bovine", "Charrette Asine": "Charrette asine"}}}


def priced(flat, place, country):
    p = pt.purchases(flat, country)
    return pt.value(pt.household(flat, country), p, place, pt.sales(out, country, place), country)


for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    x = priced(flat, place, country)
    u = x[x.Quantity.gt(0)]
    print(f"\n######## {country}")
    print("use rows", len(u), "priced", int(u.Price.notna().sum()), "value", f"{u.Value.sum() / 1e6:,.0f}m",
          "by round", (u.groupby("t").Value.sum() / 1e6).round(0).to_dict())
    # 1. the same number in two units of very different size
    b = flat[flat.Quantity_purchased.gt(0) & flat.Quantity.gt(0) & flat.u.ne(flat.bought_u)]
    s = [explicit_unit(k) for k in b.u]
    z = [explicit_unit(k) for k in b.bought_u]
    far = np.array([bool(i and j and i[0] == j[0] and max(i[1] / j[1], j[1] / i[1]) >= 10) for i, j in zip(s, z)], dtype=bool)
    same = b.Quantity.eq(b.Quantity_purchased).to_numpy()
    c = b[same & far]
    key = ["t", "i", "input", "crop", "u"]
    hit = pd.MultiIndex.from_frame(u[key]).isin(pd.MultiIndex.from_frame(c[key]))
    print("same number used and bought, units at least 10x apart: rows", c.groupby("t").size().to_dict(),
          "; their value", (u[hit].groupby("t").Value.sum() / 1e6).round(1).to_dict(), "; amounts", c.Value_purchased.groupby(c.t).sum().to_dict())
    print("   units", c.groupby(["u", "bought_u"]).size().to_dict())
    # 2. tonnes used
    ton = u[u.u.eq("Tonne")]
    print("used in Tonne: rows", ton.groupby("t").size().to_dict(), "; value", (ton.groupby("t").Value.sum() / 1e6).round(1).to_dict())
    big = u.sort_values("Value", ascending=False).groupby("t").head(10)
    print("share of a round's value in its ten largest rows:", (big.groupby("t").Value.sum() / u.groupby("t").Value.sum()).round(2).to_dict())
    # 3. inputs and crops named "other"
    other = u[u.input.str.contains(r"\b[Oo]ther\b|\b[Aa]utres?\b") | u.crop.str.contains(r"\b[Aa]utres?\b|\b[Oo]ther\b")]
    med = other[~other.Price_source.fillna("").str.startswith("own")]
    print("named other: rows", other.groupby("t").size().to_dict(), "; priced from other households", med[med.Price.notna()].groupby("t").size().to_dict(),
          "; value", (med.groupby("t").Value.sum() / 1e6).round(1).to_dict())
    # 4. carts
    if country in FOLD:
        g = flat.copy()
        for wave, names in FOLD[country].items():
            at = g.t.eq(wave)
            g.loc[at, "bought_u"] = g.loc[at, "bought_u"].replace(names)
        y = priced(g, place, country)
        for label, f in (("as served", x), ("one spelling", y)):
            f = f[f.Quantity.gt(0) & f.input.isin(["Organic manure", "Organic compost"])]
            print("organic,", label, f.assign(ok=f.Price.notna()).groupby("t").ok.agg(["size", "sum"]).to_dict("index"),
                  "value", (f.groupby("t").Value.sum() / 1e6).round(1).to_dict())
    # 5. a price more than 10x off its country median may still donate; does it matter?
    p = pt.purchases(flat, country)
    ok = p[p.pair.eq("complete")]
    y = np.log(ok.price)
    gr = y.groupby([ok[k] for k in ("t", "input", "crop", "grade", "bought_u")])
    off = (y - gr.transform("median")).abs().gt(np.log(pt.WILD)) & gr.transform("size").ge(5)
    q = p.copy()
    q.loc[off[off].index, "pair"] = "screened"
    w = pt.value(pt.household(flat, country), q, place, pt.sales(out, country, place), country)
    m = x.Price_source.eq("local_median") & w.Price_source.eq("local_median")
    r = (w.Price / x.Price)[m]
    print("wild prices kept or dropped as donors: local medians equal", round(float(np.isclose(r, 1).mean()), 3), "; within 5%",
          round(float(r.between(.95, 1.05).mean()), 3), "; quantiles 1 99", r.quantile([.01, .99]).round(2).tolist())
    # 6. crop labels: seed against sales
    sale = pt.sales(out, country, place)[0]
    seed = u[u.input.eq("Seed")]
    sold = pd.MultiIndex.from_frame(sale[["t", "crop"]].drop_duplicates())
    never = ~pd.MultiIndex.from_frame(seed[["t", "crop"]]).isin(sold)
    print("seed rows whose crop label no sale of the round carries:", seed[never].groupby("t").size().to_dict(), "of", seed.groupby("t").size().to_dict())
    blank = seed[seed.Price.isna()]
    print("   blank seed rows, by unit:", blank.groupby(["t", "u"]).size().sort_values(ascending=False).head(6).to_dict())
    print("   sale units:", {t: s.value_counts().head(4).to_dict() for t, s in sale.groupby("t").u})
    # 7. Mali 2017-18: the seed payment has no quantity bought
    if country == "Mali":
        s = flat[flat.t.eq("2017-18") & flat.input.eq("Seed") & flat.Value_purchased.gt(0)]
        print("seed payments 2017-18:", len(s), "with a quantity used", int(s.Quantity.gt(0).sum()), "in", s.u.value_counts().head(5).to_dict())
        s = s[s.Quantity.gt(0)].assign(p=s.Value_purchased / s.Quantity)
        kg = s[s.u.eq("Kg")]
        sell = sale[sale.t.eq("2017-18") & sale.key.eq("kg")]
        med = (sell.paid / sell.q / 1).groupby(sell.crop).median()
        a = kg.groupby("crop").p.agg(["median", "size"]).join(med.rename("sale"))
        print("   payment / quantity used, francs per kg, against the median sale:"); print(a[a["size"].ge(20)].round(0).to_string())
    # 8. more bought than used, in one unit
    s = u[u.Quantity_purchased.gt(0)]
    print("bought more than used, one unit:", (s.Quantity_purchased > s.Quantity * 1.0001).groupby(s.t).agg(["sum", "size"]).to_dict("index"))
