"""Counts quoted in the plan, each sale line once.   python sale_lines.py DIR

Lines the ten-times screen drops in either form: per kilogram (or litre) where the survey gives it, or per container.
As in final.screened_sales each form is judged on its own, so a sack sale dropped per kilogram can still price a use in Sac.
"both forms" is the stricter reading: a line dropped in one form is dropped in the other.
Then: who prices Mali's `Autre tubercule`, and the cotton seed payments of Mali 2017-18.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from final import screened_sales
from jump import implausible
from proposed import FINAL, own_only
from saleskg import sales_kg

out = sys.argv[1]
for country in ("Mali", "Niger"):
    flat, place = pt.read(out, country)
    c = pd.read_parquet(f"{out}/{country}__crop_production.parquet").reset_index()
    kg = pt._num(c, "Quantity_sold_kg")
    kg = kg.where(kg.gt(0), pt._num(c, "Quantity_sold") * pt._num(c, "KgFactor_sold"))
    s = pd.DataFrame({k: pt._text(c, k) for k in ("t", "v", "i", "crop")})
    s["u"], s["q"], s["paid"], s["kg"] = pt._text(c, "Unit_sold"), pt._num(c, "Quantity_sold"), pt._num(c, "Value_sold"), kg
    s = s[s.q.gt(0) & s.paid.gt(0) & pt.usable(s.u, country)]
    s["key"], scale = pt.sized(s.u)
    s["q"] = s.q * scale
    metric = s.key.isin(["kg", "L"])

    def off(price, key):
        y = np.log(price)
        g = y.groupby([s.t, s.crop, key])
        return (y - g.transform("median")).abs().gt(np.log(pt.WILD)) & g.transform("size").ge(5)

    by_kg = off((s.paid / s.q).where(metric, s.paid / s.kg), s.key.where(metric, "kg"))
    by_u = off(s.paid / s.q, s.key) & ~metric
    print("\n##", country); print(pd.DataFrame({"sale lines": s.groupby("t").size(), "dropped in either form": (by_kg | by_u).groupby(s.t).sum(), "container, per kg only": (by_kg & ~by_u & ~metric).groupby(s.t).sum(), "container, per container only": (by_u & ~by_kg).groupby(s.t).sum()}).to_string())
    # the stricter reading: match lines on (t, i, crop, u, paid)
    p, h, both = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
    both = [x[~x.crop.eq("Coton")] for x in both]
    bad = pd.MultiIndex.from_frame(s[by_kg | by_u][["t", "i", "crop", "u", "paid"]])
    for name, sale in (("each form on its own", screened_sales(both)), ("both forms", [x[~pd.MultiIndex.from_frame(x[["t", "i", "crop", "u", "paid"]]).isin(bad)] for x in screened_sales(both)])):
        x = pt.value(h, p, place, sale, country, **dict(FINAL, own_only=own_only(country)))
        x["Value"] = x.Value.mask(implausible(x[x.Quantity.gt(0)]).reindex(x.index, fill_value=False))
        print(name, "million", (x.groupby("t").Value.sum() / 1e6).round(1).to_dict(), "; valued", x[x.Quantity.gt(0)].groupby("t").Value.count().to_dict())
    if country == "Mali":
        k = x.crop.eq("Autre tubercule") & x.Quantity.gt(0)
        print("\nAutre tubercule"); print(x[k].groupby(["t", x.Price_source.fillna("blank")]).Value.agg(["size", "sum"]).round(0).to_string())
        k = flat.t.eq("2017-18") & flat.input.eq("Seed") & flat.crop.eq("Coton")
        z, b = flat[k & ~flat.farm & flat.Quantity.gt(0) & flat.Value_purchased.gt(0)], flat[k & flat.Value_purchased.gt(0) & flat.Quantity_purchased.gt(0)]
        key, scale = pt.sized(z.u)
        key = np.asarray(key, dtype=object)
        q = z.Value_purchased / (z.Quantity * scale)
        print("\ncotton seed 2017-18: rows paid with a use", len(z), z.u.value_counts().to_dict(), "; with a quantity bought", len(b), "; in kg", int((key == "kg").sum()), "median", round(q[key == "kg"].median(), 2))
