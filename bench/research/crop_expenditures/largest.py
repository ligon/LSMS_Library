"""The ten largest values of each round under the approved rules, with the household's other answers.   python largest.py DIR"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from final import carts, doubtful, seed_paid
from jump import implausible
from proposed import FINAL, described, own_only
from saleskg import sales_kg

pd.set_option("display.width", 330, "display.max_columns", 40, "display.max_rows", 200, "display.max_colwidth", 60)
out = sys.argv[1]
for country in ("Burkina_Faso", "Mali", "Niger"):
    raw, place = pt.read(out, country)
    flat, sale = carts(raw, country), [s[~s.crop.eq("Coton")] for s in sales_kg(out, country, place)]
    p = pt.purchases(flat, country)
    x = seed_paid(pt.value(pt.household(flat, country), p, place, sale, country, **dict(FINAL, own_only=own_only(country))), flat, country)
    x = x[x.Quantity.gt(0)].copy()
    x["Value"] = x.Value.mask(implausible(x))
    x["doubt"] = doubtful(x, pt.evidence(p, place)[0])
    x["typical"] = x.groupby(["t", "input", "crop", "u"]).Quantity.transform("median")
    try:
        a = pd.read_parquet(f"{out}/{country}__plot_features.parquet").reset_index()
        ha = pd.to_numeric(a.Area, errors="coerce").groupby([a.t.astype(str), a.i.astype(str)]).sum()
    except FileNotFoundError:
        ha = pd.Series(dtype=float)
    d = x.sort_values("Value", ascending=False).groupby("t").head(10).sort_values(["t", "Value"], ascending=[True, False])
    print("\n##", country); print(described(d, flat, ha).assign(doubt=d.doubt.to_numpy()).to_string(index=False))
