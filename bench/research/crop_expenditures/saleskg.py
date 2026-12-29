"""Seed priced at crop sales: what the survey's own kilograms for a sale would add.   python saleskg.py DIR"""
import sys
from pathlib import Path

import numpy as np
import pandas as pd

import prototype as pt

out = sys.argv[1]
real = pt.sales


def sales_kg(out, country, place):
    """As prototype.sales, but a sale in a container is per kilogram where the survey gives its kilograms."""
    c = pd.read_parquet(Path(out) / f"{country}__crop_production.parquet").reset_index()
    kg = pt._num(c, "Quantity_sold_kg")
    kg = kg.where(kg.gt(0), pt._num(c, "Quantity_sold") * pt._num(c, "KgFactor_sold"))
    s = pd.DataFrame({k: pt._text(c, k) for k in ("t", "v", "i", "crop")})
    s["u"], s["q"], s["paid"] = pt._text(c, "Unit_sold"), kg, pt._num(c, "Value_sold")
    s = s[kg.gt(0) & s.paid.gt(0) & pt.usable(s.u, country)].assign(input="Seed", grade="")
    s = pt.places(s, place)
    s["key"], scale = pt.sized(s.u)
    told = real(out, country, place)[1]
    extra = s[~s.key.isin(["kg", "L"])].assign(key="kg")
    return real(out, country, place)[0], pd.concat([told, extra[told.columns]], ignore_index=True)


for country in ("Burkina_Faso", "Mali", "Niger") if __name__ == "__main__" else ():
    flat, place = pt.read(out, country)
    p, h = pt.purchases(flat, country), pt.household(flat, country)
    for name, f in (("stated sizes", real), ("with survey kilograms", sales_kg)):
        x = pt.value(h, p, place, f(out, country, place), country)
        s = x[x.input.eq("Seed") & x.Quantity.gt(0)]
        by = s.assign(src=np.where(s.Price.isna(), "blank", np.where(s.Price_source.fillna("").str.startswith("crop"), "crop sales", "purchases")))
        print(country, name, by.groupby(["t", "src"]).size().unstack(fill_value=0).to_dict("index"))
