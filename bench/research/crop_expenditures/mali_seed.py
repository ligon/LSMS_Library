"""Mali's seed: 2017-18 payments for the seed used, and cotton seed priced as the cotton sold.   python mali_seed.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible, top
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 220)
out = sys.argv[1]
flat, place = pt.read(out, "Mali")
p, h, sale = pt.purchases(flat, "Mali"), pt.household(flat, "Mali"), sales_kg(out, "Mali", place)
x = pt.value(h, p, place, sale, "Mali", **dict(FINAL, own_only=own_only("Mali")))
x = x[x.Quantity.gt(0)].copy()
x["Value"] = x.Value.mask(implausible(x))
KEY = ["t", "i", *pt.GOOD, "u"]
line = flat[flat.t.eq("2017-18") & ~flat.farm & flat.input.eq("Seed") & flat.Quantity.gt(0)].copy()
line["paid"] = line.Value_purchased.where(line.Value_purchased.gt(0))
line["paid_q"] = line.Quantity.where(line.paid.notna())
g = line.groupby(KEY)[["paid", "paid_q"]].sum(min_count=1)
g["n_lines"], g["paid_lines"] = line.groupby(KEY).size(), line.groupby(KEY).paid.count()
x = x.merge(g.reset_index(), on=KEY, how="left")
pay = x.paid.notna()
print("payment lines", int(line.paid.notna().sum()), "; table rows", int(pay.sum()), "; paid on only some lines", int((x.paid_lines[pay] < x.n_lines[pay]).sum()), "; paid", round(x.paid.sum() / 1e6, 1), "million")
cotton = x.crop.eq("Coton") & x.Price_source.fillna("").str.startswith("crop")
rest = x.Price * (x.Quantity - x.paid_q.fillna(0))
new = {"as in proposed.py": x.Value, "payments for seed used": x.Value.where(~pay, x.paid + rest.where(x.Quantity > x.paid_q, 0).fillna(0))}
base = new["payments for seed used"]
new["and no crop sale prices cotton seed"] = base.where(~cotton, x.paid)
for name, v in new.items():
    print(name, (v.groupby(x.t).sum() / 1e6).round(1).to_dict(), "; rows valued", v.groupby(x.t).count().to_dict(), "; ten largest %", (100 * top(v, x.t)).round(0).to_dict(),
          "; seed 2017-18, million", round(v[x.t.eq("2017-18") & x.input.eq("Seed")].sum() / 1e6, 1))
print("rows with a payment: payment over value at crop sales", (x.paid[pay] / (x.Price * x.paid_q)[pay]).groupby(x.crop[pay]).describe(percentiles=[.5])[["count", "50%"]].query("count >= 20").round(2).to_string())
print("cotton rows at crop sales", cotton.groupby(x.t).sum().to_dict(), "; with a payment", (cotton & pay).groupby(x.t).sum().to_dict())
print("payments per kg more than ten times off the crop's median:", int((np.abs(np.log((x.paid / x.paid_q)[pay & x.u.eq("Kg")] / (x.paid / x.paid_q)[pay & x.u.eq("Kg")].groupby(x.crop).transform("median"))) > np.log(10)).sum()))
