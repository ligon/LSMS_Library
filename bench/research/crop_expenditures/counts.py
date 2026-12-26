"""Counts for the plan of GH #2395.   python counts.py DIR   (DIR holds build.py's parquets)."""
import sys

import numpy as np
import pandas as pd

import prototype as pt

pd.set_option("display.width", 200, "display.max_rows", 500, "display.max_columns", 40)
GROUPS = {"Seed": "seed", "Organic manure": "organic", "Organic compost": "organic", "Compost": "organic",
          "Manure": "organic", "Other organic": "organic", "Herbicide": "chemical", "Pesticide": "chemical",
          "Fungicide": "chemical", "Other phytosanitary": "chemical"}

out = sys.argv[1]
for country in sys.argv[2:] or ("Burkina_Faso", "Mali", "Niger"):
    flat, place = pt.read(out, country)
    print(f"\n######## {country}: {len(flat):,} plot_inputs rows; places {[c for c in place if c not in 'tv']}")
    p = pt.purchases(flat, country)
    print("\n-- purchase view, rows by pair")
    print(p.groupby(["t", "pair"]).size().unstack(fill_value=0).assign(all=lambda x: x.sum(axis=1)))
    print("not bought but paid:", (p.Value_purchased.gt(0) & ~p.Purchased).groupby(p.t).sum().to_dict())
    print("rows on plots, not Farm-level:", (~p.farm).groupby(p.t).sum().to_dict(), " also a gift:",
          p.Received_as_gift.groupby(p.t).sum().to_dict())
    key = ["t", "i", "plot_id", "input", "crop", "grade", "bought_u"]
    print("rows sharing a key without the used unit or an observation number:",
          p.duplicated(key, keep=False).groupby(p.t).sum().to_dict())
    print("Site Q: bought", flat.buy_flag.groupby(flat.t).sum().to_dict(),
          " used", (flat.use_flag & flat.farm).groupby(flat.t).sum().to_dict(), "Farm-level,",
          (flat.use_flag & ~flat.farm).groupby(flat.t).sum().to_dict(), "plot")
    c = p[p.pair.eq("complete")]
    y = np.log(c.price)
    g = y.groupby([c[k] for k in ("t", "input", "crop", "grade", "bought_u")])
    off = (y - g.transform("median")).abs().gt(np.log(pt.WILD)) & g.transform("size").ge(5)
    print("complete pairs more than 10x off their country median (cells of 5+):", off.groupby(c.t).agg(["sum", "size"]).to_dict("index"))

    h = pt.household(flat, country)
    both, only_use = h.Quantity.gt(0) & h.bought_lines.gt(0), h.Quantity.gt(0) & ~h.bought_lines.gt(0)
    print("\n-- household table, rows")
    print(pd.DataFrame({"rows": h.groupby("t").size(), "use only": only_use.groupby(h.t).sum(),
                        "use and purchase, one unit": both.groupby(h.t).sum(),
                        "purchase in another unit": (~h.Quantity.gt(0)).groupby(h.t).sum(),
                        "use rows summing 2+ lines": h.lines.gt(1).groupby(h.t).sum()}))
    a, b = h.groupby("t").Expenditure.sum(), flat.groupby("t").Value_purchased.sum()
    print("payments, table and plot_inputs:", {k: (float(a[k]), float(b[k])) for k in b.index})
    if country in ("Burkina_Faso", "Mali", "Niger"):
        f = flat[~flat.t.isin(pt.USE_FROM_PLOTS.get(country, ()))]
        farm = pd.MultiIndex.from_frame(f[f.farm][["t", "i", "input"]].drop_duplicates())
        plot = f[~f.farm & f.Quantity.gt(0)][["t", "i", "input"]].drop_duplicates()
        plot["no_total"] = ~pd.MultiIndex.from_frame(plot).isin(farm)
        print("household x input used on plots; with no household line:", plot.groupby("t").no_total.agg(["size", "sum"]).to_dict("index"))

    x = pt.value(h, p, place, pt.sales(out, country, place), country)
    x["group"] = x.input.map(GROUPS).fillna("inorganic")
    u = x[x.Quantity.gt(0)]
    u = u.assign(step=u.Price_source.fillna("blank: " + u.reason), where=u.Price_source.fillna("-") + "/" + u.level.fillna("-"))
    print("\n-- use rows by step and group, % of rows")
    tab = u.groupby(["step", "t", "group"]).size().unstack(["t", "group"], fill_value=0)
    print((100 * tab / tab.sum()).round(1).sort_index(axis=1).T)
    print("\n-- by step, rows"); print(u.groupby(["step", "t"]).size().unstack(fill_value=0))
    print("\n-- level of the medians, rows")
    m = u[u.level.notna()]
    print(m.groupby(["Price_source", "level", "t"]).size().unstack(fill_value=0))
    print("own price more than 10x off the local median:", u.wild.groupby(u.t).sum().to_dict(),
          " own price with no local median to check it:", (u.Price_source.isin(["own", "own_stated_size"]) & u.local.isna()).groupby(u.t).sum().to_dict())
    print("\n-- value by source, million francs")
    print((u.groupby(["Price_source", "t"]).Value.sum().unstack(fill_value=0) / 1e6).round(1))
    top = u.nlargest(6, "Value")[["t", "i", "input", "crop", "u", "Quantity", "Price", "Price_source", "Value", "Expenditure"]]
    print(top.to_string())
