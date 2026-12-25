"""Niger 2021-22 and Burkina Faso 2018-19: manure and compost by the cart used.   python carts.py DIR"""
import sys

import numpy as np

import prototype as pt

out = sys.argv[1]
for country, wave, fold in (("Niger", "2021-22", {"Charrette Bovine": "Charrette bovine", "Charrette Asine": "Charrette asine"}),
                            ("Burkina_Faso", "2018-19", {"Charrette": "Charrettée"})):
    flat, place = pt.read(out, country)
    got = {}
    for name, names in (("served", {}), ("folded", fold)):
        f = flat.copy()
        f.loc[f.t.eq(wave), "bought_u"] = f.bought_u.replace(names)
        x = pt.value(pt.household(f, country), pt.purchases(f, country), place, pt.sales(out, country, place), country)
        got[name] = x[x.t.eq(wave) & x.Quantity.gt(0) & x.input.isin(["Organic manure", "Organic compost"])]
    a = got["served"].groupby(["input", "u"]).Price.agg(["size", "count"])
    b = got["folded"].groupby(["input", "u"]).agg(priced=("Price", "count"), million=("Value", lambda v: round(v.sum() / 1e6, 1)))
    j = a.join(b).rename(columns={"size": "rows", "count": "priced as served", "priced": "priced if folded", "million": "million if folded"})
    j["gain"] = j["priced if folded"] - j["priced as served"]
    print("\n##", country, wave, "gain", int(j.gain.sum())); print(j[j.rows.ge(5)].to_string())
    b = flat[flat.t.eq(wave) & flat.farm & flat.input.isin(["Organic manure", "Organic compost"]) & flat.Quantity_purchased.gt(0)]
    b = b.assign(price=b.Value_purchased / b.Quantity_purchased, same=b.Quantity.eq(b.Quantity_purchased))
    print(b.groupby(["input", "u", "bought_u"]).agg(n=("i", "size"), same_number=("same", "sum"), median=("price", "median")).query("n >= 3").to_string())
