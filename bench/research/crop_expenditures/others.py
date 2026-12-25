"""The rule on "other" inputs and the donor screen, one at a time.   python others.py DIR

1. Rows and value each rule blanks or changes, by input.  2. The hidden-purchase error of every
input, each purchase priced from the other households by the same-unit ladder.  3. The spread of
prices per unit inside a region.  Guard: no price carried up a size band; uses Site Q's rule names are blank.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 400, "display.max_columns", 40)
out = sys.argv[1]
errors = []
for country in ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
    got = {}
    for name, kw in (("base", {}), ("other", dict(own_only=pt.other)), ("screen", dict(screen=True))):
        x = pt.value(h, p, place, sale, country, guard="up", **kw)
        x = x[x.Quantity.gt(0)]
        got[name] = x.assign(Value=x.Value.mask(implausible(x)))
    base = got["base"]
    total = base.groupby("t").Value.sum() / 1e6
    print(f"\n######## {country}; value before, million", total.round(1).to_dict())
    for name in ("other", "screen"):
        u = got[name]
        lost, moved = base.Value.notna() & u.Value.isna(), base.Value.notna() & u.Value.notna() & ~np.isclose(base.Value, u.Value)
        label = np.where(base.input.eq("Seed"), "Seed: " + base.crop if name == "other" else "Seed", base.input)
        g = pd.DataFrame({"t": base.t, "good": label, "rows lost": lost, "value lost, m": base.Value.where(lost, 0) / 1e6, "rows changed": moved,
                          "change, m": (u.Value - base.Value).where(moved, 0) / 1e6, "own set aside before": base.wild, "own set aside after": u.wild}).groupby(["t", "good"]).sum()
        g = g[(g["rows lost"] > 0) | (g["change, m"].abs() > .05)].round(2)
        print(f"\n-- {name} alone; value after, million", (u.groupby("t").Value.sum() / 1e6).round(1).to_dict(), "; rows lost", lost.groupby(u.t).sum().to_dict(),
              "; rows changed", moved.groupby(u.t).sum().to_dict(), "; own price set aside", base.wild.groupby(u.t).sum().to_dict(), "->", u.wild.groupby(u.t).sum().to_dict())
        print(g.to_string())
    same = pt.evidence(p, place)[0].reset_index(drop=True)
    if not len(same):
        continue
    same["good"] = np.where(same.input.eq("Seed"), "Seed: " + same.crop, same.input)
    same["other"], drop = pt.other(same), pt.screened(same)
    y = np.log(same.price)
    cell = [same.t, same.input, same.crop, same.grade, same.u, same.Region]
    n = y.groupby(cell).transform("size")
    dev = (y - y.groupby(cell).transform("median")).abs().where(n.ge(5))
    for name, ev in (("error", same), ("error, screened donors", same[~drop])):
        m, _, _ = pt.ladder(ev, same, "u")
        same[name] = np.abs(np.log(m / same.price))
    a = same.groupby(["t", "good"]).agg(other=("other", "first"), n=("error", "size"), priced=("error", "count"), err=("error", "median"), err_screen=("error, screened donors", "median"))
    a["over 2x"] = same.error.gt(np.log(2)).where(same.error.notna()).groupby([same.t, same.good]).mean()
    a["spread in region"] = dev.groupby([same.t, same.good]).median()
    a["p90/p10 in region"] = np.exp((y - y.groupby(cell).transform("median")).where(n.ge(5)).groupby([same.t, same.good]).quantile(.9)
                                    - (y - y.groupby(cell).transform("median")).where(n.ge(5)).groupby([same.t, same.good]).quantile(.1))
    print("\n-- hidden purchases, same-unit ladder (30 or more priced)")
    print(a[a.priced.ge(30)].sort_values(["t", "err"]).round(3).to_string())
