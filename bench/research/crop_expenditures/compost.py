"""Mali's EAC-I rounds: what compost was bought at, beside fertilizer, and what is valued from it (GH #2395)."""
import warnings

import pandas as pd

import lsms_library as ll

ORGANIC, MINERAL = ["Compost", "Other organic", "Manure"], ["Urea", "DAP", "NPK"]

if __name__ == "__main__":
    warnings.simplefilter("ignore")
    pd.set_option("display.width", 200, "display.max_rows", 200)
    mali, waves = ll.Country("Mali"), ["2014-15", "2017-18"]
    p = mali.crop_expenditures(view="purchases", waves=waves)
    p = p[p.pair.eq("complete") & p.index.get_level_values("input").isin(ORGANIC + MINERAL)].reset_index()
    p["price"] = (p.Expenditure / p.Quantity_purchased).astype(float)
    print("purchases, CFA per unit\n", p.groupby(["t", "input", "u"]).price.agg(["size", "median"]).query("size > 4").to_string())
    kg = p[p.t.eq("2014-15") & p.u.eq("Kg")]
    low, high = kg.price[kg.input.eq("Urea")].quantile([.1, .9])
    mine = kg[kg.input.eq("Compost")].sort_values("price")
    print(f"\ncompost in Kg, 2014-15; four in five urea purchases cost {low:.0f} to {high:.0f}\n",
          mine.assign(as_urea=mine.price.between(low, high))[["i", "Quantity_purchased", "Expenditure", "price", "as_urea"]].to_string())
    d = mali.crop_expenditures(waves=waves).reset_index()
    d = d[d.input.isin(ORGANIC) & d.Quantity.gt(0)]
    d = d.assign(source=d.Price_source.astype(object).fillna("no value"), note=d.Price_note.astype(object).fillna(""))
    print("\nuses\n", d.groupby(["t", "input", "u", "source", "note"]).agg(
        uses=("i", "size"), price=("Price", "median"), million=("Value", lambda s: s.sum() / 1e6)).round(2).to_string())
