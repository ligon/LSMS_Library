"""The rules as proposed, ten rounds: scores of the mixed categories, totals, largest rows.   python proposed.py DIR

Donors: the ten-times screen; a purchase it removes for being too LOW still prices its own cluster.  Own price:
kept when too high and the household used at most twice what it bought; otherwise local median.  No price carried
up a size band; the 100-times rule.  A mixed "other" category is priced by other households only where MIXED says so.
"""
import sys

import numpy as np
import pandas as pd

import prototype as pt
from jump import implausible, top
from saleskg import sales_kg

pd.set_option("display.width", 330, "display.max_columns", 40, "display.max_rows", 200, "display.max_colwidth", 60)
BAR, SEEN = np.log(1.5), 30
FINAL = dict(guard="up", screen=True, keep_high=True, near="low")
ANY = "(not crop-specific)"
#: Rounds in which others may price a mixed category: 30+ hidden purchases, half within a factor of 1.5, and
#: no failed round in the country.  Written down, never worked out at read time; scores: errors().
MIXED = {("Burkina_Faso", "DAP et autres engrais inorganiques", ANY): ["2021-22"],
         ("Mali", "Other inorganic", ANY): ["2014-15", "2017-18"], ("Mali", "Other organic", ANY): ["2017-18"],
         ("Mali", "DAP et autres engrais inorganiques", ANY): ["2018-19", "2021-22"], ("Mali", "Seed", "Autre tubercule"): ["2018-19"],
         ("Niger", "Seed", "Autre crop"): ["2018-19", "2021-22"], ("Niger", "Other phytosanitary", ANY): ["2018-19"]}


def own_only(country):
    ok = pd.MultiIndex.from_tuples([(t, i, c) for (k, i, c), ts in MIXED.items() if k == country for t in ts])
    return lambda d: pt.other(d) & ~pd.MultiIndex.from_frame(d[["t", "input", "crop"]]).isin(ok)


def errors(same):
    """Hidden purchases of the mixed categories, priced as the table would price them."""
    low = pt.screened(same, low=True)
    kept = ~pt.screened(same)
    m, _, _ = pt.ladder(same[kept], same, "u", same[kept | low])
    e = pd.Series(np.abs(np.log(m / same.price)), index=same.index)
    g = e.groupby([same.t, same.input, same.crop]).agg(hidden="size", priced="count", median="median", over2x=lambda q: q.gt(np.log(2)).sum())
    return g[pt.other(g.reset_index())]


def described(d, flat, ha):
    show = []
    for r in d.itertuples():
        f = flat[flat.t.eq(r.t) & flat.i.eq(r.i) & flat.input.eq(r.input) & flat.crop.eq(r.crop)]
        b = f[f.farm & f.Quantity_purchased.gt(0)]
        plots = flat[flat.t.eq(r.t) & flat.i.eq(r.i) & flat.input.eq(r.input) & ~flat.farm & flat.Quantity.gt(0)].groupby("u").Quantity.sum()
        show.append(dict(t=r.t, i=r.i, input=r.input[:22], crop=r.crop[:12] if r.input == "Seed" else "", used=f"{r.Quantity:g} {r.u}", typical=r.typical, price=round(r.Price), source=r.Price_source,
                         level=r.level, hh=r.Price_households, value_m=round(r.Value / 1e6, 2), wild=r.wild,
                         bought="; ".join(f"{q:g} {n} for {v:,.0f}" for q, n, v in zip(b.Quantity_purchased, b.bought_u, b.Value_purchased)),
                         plots="; ".join(f"{q:g} {n}" for n, q in plots.items()), ha=round(ha.get((r.t, r.i), np.nan), 1)))
    return pd.DataFrame(show)


if __name__ == "__main__":
    out, rows = sys.argv[1], []
    for country in ("Burkina_Faso", "Mali", "Niger"):
        flat, place = pt.read(out, country)
        p, h, sale = pt.purchases(flat, country), pt.household(flat, country), sales_kg(out, country, place)
        same = pt.evidence(p, place)[0].reset_index(drop=True)
        e = errors(same)
        e["within 1.5"] = e.priced.ge(SEEN) & e["median"].le(BAR)
        e["listed"] = ~own_only(country)(e.reset_index())
        print("\n##", country); print(e.round(3).to_string())
        try:
            a = pd.read_parquet(f"{out}/{country}__plot_features.parquet").reset_index()
            ha = pd.to_numeric(a.Area, errors="coerce").groupby([a.t.astype(str), a.i.astype(str)]).sum()
        except FileNotFoundError:
            ha = pd.Series(dtype=float)
        for name, kw in {"first plan": dict(guard=None), "without the other rule": FINAL, "proposed": dict(FINAL, own_only=own_only(country))}.items():
            x = pt.value(h, p, place, sale, country, **kw)
            u = x[x.Quantity.gt(0)]
            hit = implausible(u)
            u = u.assign(Value=u.Value if name == "first plan" else u.Value.mask(hit), typical=u.groupby(["t", "input", "crop", "u"]).Quantity.transform("median"))
            rows.append(pd.DataFrame({"million": (u.groupby("t").Value.sum() / 1e6).round(1), "ten": (100 * top(u.Value, u.t)).round(0),
                                      "valued": u.groupby("t").Value.count(), "share": (100 * u.Value.notna().groupby(u.t).mean()).round(1),
                                      "100-times": hit.groupby(u.t).sum()}).assign(country=country, rule=name))
        d = u.sort_values("Value", ascending=False).groupby("t").head(10).sort_values(["t", "Value"], ascending=[True, False])
        print(described(d, flat, ha).to_string(index=False))
    a = pd.concat(rows).reset_index().set_index(["country", "t", "rule"]).unstack("rule")
    for k in ("million", "ten", "valued", "share", "100-times"):
        print("\n", k); print(a[k][["first plan", "without the other rule", "proposed"]].to_string())
