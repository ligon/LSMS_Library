"""The plan's totals, rule by rule, and where the prices come from.   python final.py DIR

design: the design as first approved.  +carts, list, seed: Burkina's carts as one unit (2018-19), mixed categories by the
list, Mali 2017-18 seed at its own payment.  +unit slips: no price up a size band; the 100-times rule.  +cotton: no crop
sale prices cotton seed.  +own price: the refined ten-times rules.  All approved on 2026-12-24.  "less doubtful"
leaves out the rows whose unit is doubtful (doubt.py).  "sales screened" is +own price with the ten-times screen on
crop sales too; "no vegetables" leaves out sales of vegetables and melons; "all proposed" is Sue's three proposals (doubtful units, sales screened,
watermelon sales left out); "and vegetables" adds all vegetables and melons.  The last five are proposals.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible, top
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_columns", 60, "display.max_rows", 300)
KEY = ["t", "i", *pt.GOOD, "u"]
VEGETABLE = "Pastèque|Melon|Gombo|Tomate|Oignon|Piment|Poivron|Courge|Carotte|Chou|Salade|Aubergine|Jaxatu|Oseille|Betterave"
ORDER = ["design", "+carts, list, seed", "+unit slips", "+cotton", "+own price", "less doubtful", "sales screened", "no vegetables", "all proposed", "and vegetables"]


def carts(flat, country):
    if country != "Burkina_Faso":
        return flat
    return flat.assign(bought_u=flat.bought_u.mask(flat.t.eq("2018-19") & flat.bought_u.eq("Charrette"), "Charrettée"))


def seed_paid(x, flat, country):
    """Mali 2017-18: the payment is for the seed used, on that line; other lines keep the next price."""
    if country != "Mali":
        return x
    line = flat[flat.t.eq("2017-18") & ~flat.farm & flat.input.eq("Seed") & flat.Quantity.gt(0) & flat.Value_purchased.gt(0)]
    g = line.groupby(KEY).agg(paid=("Value_purchased", "sum"), paid_q=("Quantity", "sum"))
    x = x.merge(g.reset_index(), on=KEY, how="left")
    pay = x.paid.notna()
    rest = (x.Price * (x.Quantity - x.paid_q)).where(x.Quantity > x.paid_q, 0).fillna(0)
    return x.assign(Value=x.Value.where(~pay, x.paid + rest), Price_source=x.Price_source.mask(pay, "payment_for_use"), level=x.level.mask(pay))


def dry(sale, crops=None):
    """Crop sales without vegetables and melons: what is sold is the fruit, root or leaf, what is sown is another good."""
    return [s[~s.crop.str.contains(crops or VEGETABLE, regex=True)] for s in sale]


def screened_sales(sale):
    """Crop sales without those more than ten times off the crop's country median per kilogram (or container)."""
    a, b = (s.reset_index(drop=True) for s in sale)     # b starts with the rows of a, per kilogram
    assert (a.i.to_numpy() == b.i.to_numpy()[:len(a)]).all()
    y = np.log(b.paid / b.q)
    g = y.groupby([b.t, b.crop, b.key])
    keep = ~((y - g.transform("median")).abs().gt(np.log(pt.WILD)) & g.transform("size").ge(5)).to_numpy()
    return [a[keep[:len(a)]], b[keep]]


def doubtful(x, e):
    """Rows valued from OUTSIDE their cluster, in a unit the cluster seems to use for something smaller.

    The cluster has 3 or more purchases by other households in that unit (any input but seed), at least half of
    them more than ten times BELOW their country median.  Found from the data; no cluster is named.
    """
    e = e.assign(low=pt.screened(e, low=True))
    e = e[e.input.ne("Seed")]
    by = ["t", "v", "u"]
    c, own = e.groupby(by).low.agg(["sum", "size"]), e.groupby([*by, "i"]).low.agg(["sum", "size"])
    k, ki = pd.MultiIndex.from_frame(x[by]), pd.MultiIndex.from_frame(x[[*by, "i"]])
    low, n = (c[q].reindex(k).fillna(0).to_numpy() - own[q].reindex(ki).fillna(0).to_numpy() for q in ("sum", "size"))
    return x.input.ne("Seed") & x.Value.notna() & ~x.Price_source.fillna("").str.startswith("own") & x.level.ne("v") & (n >= 3) & (low >= n / 2)


if __name__ == "__main__":
    out, rows, steps = sys.argv[1], [], []
    for country in ("Burkina_Faso", "Mali", "Niger"):
        raw, place = pt.read(out, country)
        new = carts(raw, country)
        sale = sales_kg(out, country, place)
        grain = [s[~s.crop.eq("Coton")] for s in sale]
        settled = dict(own_only=own_only(country))
        slips, price = dict(settled, guard="up"), dict(settled, **FINAL)
        for name, flat, sold, kw in (("design", raw, sale, {}), ("+carts, list, seed", new, sale, settled), ("+unit slips", new, sale, slips),
                                     ("+cotton", new, grain, slips), ("+own price", new, grain, price), ("less doubtful", new, grain, price),
                                     ("sales screened", new, screened_sales(grain), price),
                                     ("no vegetables", new, dry(grain), price), ("all proposed", new, dry(screened_sales(grain), "Pastèque"), price),
                                     ("and vegetables", new, dry(screened_sales(grain)), price)):
            x = pt.value(pt.household(flat, country), pt.purchases(flat, country), place, sold, country, **kw)
            if name != "design":
                x = seed_paid(x, flat, country)
            x = x[x.Quantity.gt(0)].copy()
            hit = implausible(x)
            if name in ("less doubtful", "all proposed", "and vegetables"):
                x["Value"] = x.Value.mask(doubtful(x, pt.evidence(pt.purchases(flat, country), place)[0]))
            if "guard" in kw:
                blanked = x.Value.notna() & hit
                x["Value"] = x.Value.mask(hit)
            if name == "+own price":
                final = x, hit
            rows.append(pd.DataFrame({"million": (x.groupby("t").Value.sum() / 1e6).round(1), "ten": (100 * top(x.Value, x.t)).round(0),
                                      "valued": x.groupby("t").Value.count(), "share": (100 * x.Value.notna().groupby(x.t).mean()).round(1), "set aside": x.wild.groupby(x.t).sum(), "by 100-times": (blanked if "guard" in kw else hit & False).groupby(x.t).sum()}).assign(country=country, rule=name))
        x, hit = final
        x["step"] = np.where(x.Value.isna(), "blank", x.Price_source.fillna("").str.replace("_stated_size", "") + np.where(x.level.isna(), "", " " + x.level.fillna("").astype(str)))
        steps.append(x.groupby(["t", "step"]).Value.agg(["size", "sum"]).assign(country=country))
        x["why"] = np.where(x.Value.isna(), np.where(hit & x.reason.eq(""), "100-times rule", np.where(own_only(country)(x), "mixed category", x.reason)), "")
        print(country, "blank, why:", x[x.why.ne("")].groupby(["t", "why"]).size().unstack(0).fillna(0).astype(int).to_string())
        if country == "Mali":
            print("cotton seed, price per kg without the rule:", pt.value(pt.household(new, country), pt.purchases(new, country), place, sale, country, **price).query("crop == 'Coton' and input == 'Seed' and Quantity > 0 and u == 'Kg'").groupby(["t", "Price_source"]).Price.describe().round(0).to_string())
        if country == "Burkina_Faso":
            c = x[x.t.eq("2018-19") & x.u.eq("Charrettée")]
            print(c.assign(n=c.Price_households).groupby(["input", "step"]).agg(rows=("i", "size"), low=("n", "min"), high=("n", "max"), million=("Value", lambda v: v.sum() / 1e6), price=("Price", "median")).round(1).to_string())
    a = pd.concat(rows).reset_index().set_index(["country", "t", "rule"]).unstack("rule")
    for k in ("million", "ten", "valued", "share", "set aside", "by 100-times"):
        print("\n", k); print(a[k][ORDER].to_string())
    s = pd.concat(steps).reset_index().set_index(["country", "t", "step"])
    print("\nrows by step"); print(s["size"].unstack("step").fillna(0).astype(int).to_string())
    print("\nmillion by step"); print((s["sum"].unstack("step").fillna(0) / 1e6).round(1).to_string())
