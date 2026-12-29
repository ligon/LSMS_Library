"""Does the library module give the prototype's rows, rule by rule?   python parity.py DIR

The prototype (``final.py``, all approved rules) and ``lsms_library.crop_expenditures`` on the same served
tables, row by row, in ten rounds.  The prototype pools Burkina's cart labels for every input; the approved
rule names manure and compost only, so the module is run both ways.
It was run on the module at 3105369cc.  Later commits hold the last five approved points (ledger, 4.10), which the
prototype lacks, so they differ from it by those.
"""
import sys
from dataclasses import replace

import numpy as np
import pandas as pd

import prototype as pt
from final import carts, seed_paid
from jump import implausible
from lsms_library import crop_expenditures as ce
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 200, "display.max_columns", 40)
KEY = ["t", "i", "input", "crop", "grade", "u"]


def prototype(out, country):
    raw, place = pt.read(out, country)
    flat, sale = carts(raw, country), [s[~s.crop.eq("Coton")] for s in sales_kg(out, country, place)]
    x = pt.value(pt.household(flat, country), pt.purchases(flat, country), place, sale, country, **dict(FINAL, own_only=own_only(country)))
    x = seed_paid(x, flat, country)
    x = x[x.Quantity.gt(0)].copy()
    hit = implausible(x)
    x["Value"], x["Price_source"] = x.Value.mask(hit), x.Price_source.mask(hit)
    return x.assign(grade=x.grade.replace("", "as_reported"), u=x.u.replace("", "Unknown")).set_index(KEY)


def served(out, country, rules=None, **kw):
    plots, crops, geo = (pd.read_parquet(f"{out}/{country}__{t}.parquet") for t in ("plot_inputs", "crop_production", "cluster_features"))
    return ce.build(plots, crops, geo, country, rules=rules, **kw)


if __name__ == "__main__":
    out = sys.argv[1]
    for country in ("Burkina_Faso", "Mali", "Niger"):
        rules = ce.rules_for(country)
        old = prototype(out, country)
        wide = replace(rules, units_alike=tuple(dict(t="2018-19", input=k, used="Charrettée", bought="Charrette") for k in old.index.unique("input"))) if rules.units_alike else rules
        for name, r in (("as the prototype", wide), ("as approved", rules))[(0 if rules.units_alike else 1):]:
            got = served(out, country, r)
            x = got.reset_index().rename(columns={"j": "crop"})
            x = x[x.Quantity.gt(0)].set_index(KEY)
            print(f"\n## {country}, {name}: rows", len(old), len(x), "; only one side", len(old.index.symmetric_difference(x.index)))
            a, b = old.Value.reindex(x.index), x.Value.astype(float)
            far = ~(np.isclose(a, b, rtol=1e-9) | (a.isna() & b.isna()))
            src = old.Price_source.reindex(x.index).fillna("") != x.Price_source.astype(object).fillna("").to_numpy()
            print("rows with another value", int(far.sum()), "; with another source", int((src & ~far).sum()))
            print(x[far].assign(was=a[far], was_source=old.Price_source.reindex(x.index)[far])[["Quantity", "Value", "was", "Price_source", "was_source", "Price_note"]].head(12).to_string())
            print((pd.DataFrame({"prototype": old.groupby("t").Value.sum(), "module": x.groupby("t").Value.sum()}) / 1e6).round(1).T.to_string())
