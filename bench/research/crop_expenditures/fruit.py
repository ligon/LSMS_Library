"""Crops sold as fruit, root or leaf and sown as something else: what rests on their sales?   python fruit.py DIR

Every crop priced by crop sales that is not a grain, pulse or oilseed.  Approved rules, all ten rounds.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from final import carts, seed_paid
from jump import implausible
from proposed import FINAL, own_only
from saleskg import sales_kg

pd.set_option("display.width", 250, "display.max_rows", 200, "display.max_columns", 40)
GRAIN = "Mil|Sorgho|Riz|Maïs|Fonio|Blé|Niébé|Haricot|Arachide|Voandzou|Sésame|Soja|Souchet|Coton|Orge"
if __name__ == "__main__":
    out = sys.argv[1]
    for country in ("Burkina_Faso", "Mali", "Niger"):
        raw, place = pt.read(out, country)
        flat, sale = carts(raw, country), [s[~s.crop.eq("Coton")] for s in sales_kg(out, country, place)]
        x = seed_paid(pt.value(pt.household(flat, country), pt.purchases(flat, country), place, sale, country, **dict(FINAL, own_only=own_only(country))), flat, country)
        x = x[x.Quantity.gt(0) & x.input.eq("Seed")].copy()
        x["Value"] = x.Value.mask(implausible(x))
        s = x[x.Price_source.fillna("").str.startswith("crop") & x.Value.notna()]
        print("\n##", country, "rounds with seed priced by sales:", s.groupby("t").size().to_dict())
        f = s[~s.crop.str.contains(GRAIN, regex=True)]
        if not len(f):
            print("no such crop is priced by sales")
            continue
        b = sale[1]
        n = b.groupby(["t", "crop"]).agg(sales=("i", "size"), sellers=("i", "nunique"))
        g = f.groupby(["crop", "t"]).agg(rows=("i", "size"), value=("Value", "sum"), units=("u", lambda u: ", ".join(u.value_counts().index[:3])), median_price=("Price", "median"), fewest_sellers=("Price_households", "min")).reset_index().merge(n.reset_index(), on=["t", "crop"], how="left")
        paid = flat[flat.input.eq("Seed") & flat.Value_purchased.gt(0) & (flat.Quantity.gt(0) | flat.Quantity_purchased.gt(0))].groupby(["t", "crop"]).size().rename("lines paid")
        g = g.merge(paid.reset_index(), on=["t", "crop"], how="left")
        alive = x[x.Price_source.eq("payment_for_use")].groupby(["t", "crop"]).size().rename("rows at own payment")
        g = g.merge(alive.reset_index(), on=["t", "crop"], how="left").fillna({"lines paid": 0, "rows at own payment": 0})
        g["share of round %"] = 100 * g.value / g.t.map(s.groupby("t").Value.sum())
        print(g.sort_values(["t", "value"], ascending=[True, False]).round(1).to_string(index=False))
        # what the rows show without these sales: is there any other price?
        rest = seed_paid(pt.value(pt.household(flat, country), pt.purchases(flat, country), place, [q[~q.crop.isin(f.crop.unique())] for q in sale], country, **dict(FINAL, own_only=own_only(country))), flat, country)
        k = pd.MultiIndex.from_frame(f[["t", "i", "input", "crop", "grade", "u"]])
        r = rest.set_index(["t", "i", "input", "crop", "grade", "u"]).reindex(k)
        print("those rows without these sales: still valued", int(r.Value.notna().sum()), "of", len(r), "; reasons", r.reason.value_counts().to_dict())
        print("total by round, all / only watermelon:", (f.groupby("t").Value.agg(["size", "sum"])).round(0).to_dict("index"), f[f.crop.str.contains("Past")].groupby("t").Value.agg(["size", "sum"]).round(0).to_dict("index"))
