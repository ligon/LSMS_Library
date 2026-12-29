"""Is a price out of line with the same country's other rounds?   python rounds.py DIR

Cell: input, crop, grade and unit bought (or, for stated sizes, kg or L) in one round, 5 or more purchases.
Marked: its median is more than ten times off the median of the other rounds' medians.  With two rounds the
rule marks both or neither, and cannot say which is off.  Crop sales are tested the same way, per crop.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from final import carts, seed_paid
from jump import implausible
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 300, "display.max_columns", 40)


def cells(e, unit):
    price = (e.paid / e.q).rename("price")
    m = price.groupby([e.input, e.crop, e.grade, e[unit], e.t]).agg(["median", "size"]).reset_index().rename(columns={unit: "unit"})
    m = m[m["size"].ge(5)]
    g = m.groupby(["input", "crop", "grade", "unit"])
    m["rounds"] = g.t.transform("size")
    m["others"] = [m[(m.index != k) & m.input.eq(r.input) & m.crop.eq(r.crop) & m.grade.eq(r.grade) & m.unit.eq(r.unit)]["median"].median() for k, r in m.iterrows()]
    m["times"] = m["median"] / m.others
    return m


if __name__ == "__main__":
    out = sys.argv[1]
    for country in ("Burkina_Faso", "Mali", "Niger"):
        raw, place = pt.read(out, country)
        flat, sale = carts(raw, country), [s[~s.crop.eq("Coton")] for s in sales_kg(out, country, place)]
        p = pt.purchases(flat, country)
        same, stated = pt.evidence(p, place)
        x = seed_paid(pt.value(pt.household(flat, country), p, place, sale, country, **dict(FINAL, own_only=own_only(country))), flat, country)
        x = x[x.Quantity.gt(0)].copy()
        x["Value"] = x.Value.mask(implausible(x))
        x["key"] = pt.sized(x.u)[0]
        print("\n##", country)
        for name, e, unit in (("purchases, unit as recorded", same, "u"), ("purchases, stated sizes per kg or L", stated[np.isin(stated.key, ["kg", "L"])], "key"),
                              ("crop sales, unit as recorded", sale[0], "u"), ("crop sales, per kg", sale[1][sale[1].key.eq("kg")], "key")):
            m = cells(e, unit)
            two = m.rounds.ge(2)
            hit = m[two & (np.abs(np.log(m.times)) > np.log(10))].copy()
            step = x.Price_source.fillna("").str.startswith("crop" if "sales" in name else "local") & x.Value.notna()
            col = "u" if unit == "u" else "key"
            g = x[step].groupby(["t", "input", "crop", *([] if "sales" in name else ["grade"]), col]).Value.agg(["size", "sum"])
            keys = ["t", "input", "crop", *([] if "sales" in name else ["grade"]), "unit"]
            got = [(int(g["size"].get(tuple(r), 0)), g["sum"].get(tuple(r), 0) / 1e6) for r in hit[keys].itertuples(index=False)]
            hit["rows priced from it"], hit["million"] = [k for k, _ in got], [v for _, v in got]
            print(name, "- cells of 5+:", len(m), "; comparable with another round:", int(two.sum()), "; marked:", len(hit), "; marked at 5 times:", int((two & (np.abs(np.log(m.times)) > np.log(5))).sum()))
            if len(hit):
                print(hit[["input", "crop", "grade", "unit", "t", "median", "size", "rounds", "others", "times", "rows priced from it", "million"]].round(2).to_string(index=False))
            near = m[two & (np.abs(np.log(m.times)) > np.log(3)) & (np.abs(np.log(m.times)) <= np.log(10))]
            if len(near) and "purchases" in name:
                print("  between 3 and 10 times:", "; ".join(f"{r.input}{'/' + r.crop if r.input == 'Seed' else ''} {r.unit} {r.t} {r.median:.0f} (n={r.size_}) x{r.times:.1f}" for r in near.rename(columns={"size": "size_"}).itertuples()))
