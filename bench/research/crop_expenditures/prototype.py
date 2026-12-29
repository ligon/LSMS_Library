"""Prototype of the two crop_expenditures views, for the plan of GH #2395.  Not library code.

Reads the served tables that ``build.py`` saved and turns ``plot_inputs`` into

* :func:`purchases` -- one row per served purchase line, in the unit bought, with a mark
  (``pair``) saying whether its payment and its quantity can be divided;
* :func:`household` -- one row per household, input, crop, grade and unit, with the use, the
  payment and (:func:`value`) a price from the ladder of the design.

The counts in ``.coder/ledger/2395-crop-expenditures.md`` come from ``counts.py``, which calls these.
"""
from pathlib import Path

import numpy as np
import pandas as pd

from lsms_library import quantity_audit as qa
from lsms_library._food_iu import explicit_unit
from lsms_library.crop_valuation import _catch_all_units

#: Rounds whose use quantities are plot answers and whose Farm-level rows hold only purchases.
USE_FROM_PLOTS = {"Mali": ("2014-15", "2017-18")}
LEVELS = ("v", "District", "Region", "country")
GOOD = ["input", "crop", "grade"]
FLOOR, WILD = 3, 10
#: Labels that pool several products ("other ..."): priced from the household's own purchase only.
OTHER = r"\b[Oo]ther\b|\b[Aa]utres?\b"


def _num(frame, name):
    if name not in frame:
        return pd.Series(np.nan, index=frame.index, dtype=float)
    return pd.Series(pd.to_numeric(frame[name], errors="coerce").to_numpy(dtype=float, na_value=np.nan),
                     index=frame.index)


def _text(frame, name, missing=""):
    if name not in frame:
        return pd.Series(missing, index=frame.index, dtype=object)
    s = frame[name]
    return s.astype(str).astype(object).where(s.notna(), missing)


def read(out, country):
    """The served tables, flat, with place columns joined on (t, v)."""
    out = Path(out)
    raw = pd.read_parquet(out / f"{country}__plot_inputs.parquet")
    d = raw.reset_index()
    flat = pd.DataFrame({k: _text(d, k) for k in ("t", "v", "i", "plot_id", "input", "crop", "u")})
    flat["bought_u"] = _text(d, "Unit_purchased")
    flat["grade"] = _text(d, "Improved").map({"True": "improved", "False": "not improved"}).fillna("")
    for k in ("Quantity", "Quantity_purchased", "Value_purchased"):
        flat[k] = _num(d, k)
    for k in ("Purchased", "Received_as_gift", "Applied"):
        flat[k] = _text(d, k).eq("True")
    flat["farm"] = flat.plot_id.eq("Farm-level")
    flat["use_flag"] = np.asarray(qa.implausible_quantities(raw, "Quantity", table="plot_inputs"), dtype=bool)
    flat["buy_flag"] = _purchase_flags(raw, flat, country)
    place = pd.read_parquet(out / f"{country}__cluster_features.parquet").reset_index()
    place = place.drop_duplicates(["t", "v"])
    place = pd.DataFrame({k: _text(place, k) for k in ("t", "v", "Region", "District") if k in place})
    return flat, place


def _purchase_flags(raw, flat, country):
    """Site Q's upper-tail verdict on Quantity_purchased, back on the rows (there is no mask function)."""
    hit = np.zeros(len(flat), dtype=bool)
    for report in qa._audit_plot_purchases(raw, country=country, tails=("high",)):
        for o in report["offenders"]:
            hit |= (flat.i.eq(str(o["i"])) & flat.input.eq(str(o["input"])) & flat.t.eq(str(report["wave"]))
                    & flat.bought_u.eq(str(o["Unit_purchased"])) & flat.Quantity_purchased.eq(float(o["value"]))).to_numpy()
    return hit


def usable(units, country):
    """A unit that names something: not missing, not a sentinel, not money, not a catch-all."""
    units = pd.Series(units, dtype=object)
    catch, _ = _catch_all_units(country)
    return np.asarray(qa._usable_units(units), dtype=bool) & ~units.isin(set(catch)).to_numpy()


def purchases(flat, country):
    """One row per served line that records a purchase, never summed and never converted."""
    q, paid = flat.Quantity_purchased, flat.Value_purchased
    p = flat[flat.Purchased | q.gt(0) | paid.gt(0)].copy()
    q, paid = p.Quantity_purchased, p.Value_purchased
    ok = usable(p.bought_u, country)
    p["pair"] = np.select(
        [~q.gt(0) & ~paid.gt(0), ~q.gt(0), paid.isna(), ~paid.gt(0), ~ok],
        ["neither", "no_quantity", "no_payment", "zero_payment", "no_unit"], "complete")
    p["price"] = (paid / q).where(p.pair.eq("complete"))
    return p


def use(flat, country):
    """Use by household, input, crop, grade and unit: totals, or plot sums in the declared rounds."""
    plots = flat.t.isin(USE_FROM_PLOTS.get(country, ()))
    d = flat[(flat.farm != plots) & flat.Quantity.notna() & flat.Quantity.gt(0)]
    return (d.groupby(["t", "v", "i", *GOOD, "u"], sort=False)
            .agg(Quantity=("Quantity", "sum"), use_flag=("use_flag", "any"), lines=("Quantity", "size")).reset_index())


def household(flat, country):
    """Use and purchase on one grain; a purchase in another unit is a row of its own."""
    p = purchases(flat, country)
    p = p[p.Quantity_purchased.gt(0) | p.Value_purchased.gt(0)]
    p = p.assign(u=p.bought_u.replace("", "Unknown"))
    b = (p.groupby(["t", "v", "i", *GOOD, "u"], sort=False)
         .agg(Quantity_purchased=("Quantity_purchased", lambda x: x.sum(min_count=1)),
              Expenditure=("Value_purchased", lambda x: x.sum(min_count=1)), bought_lines=("i", "size")).reset_index())
    return use(flat, country).merge(b, on=["t", "v", "i", *GOOD, "u"], how="outer")


def _others_median(ev, tg, by):
    """Median price of the OTHER households in the cell `by`, and how many they are."""
    hh = ev.groupby([*by, "i"], sort=False)[["paid", "q"]].sum()
    price = (hh.paid / hh.q).rename("p").reset_index().sort_values([*by, "p"], kind="stable")
    g = price.groupby(by, sort=False)
    price["rank"], price["n"] = g.cumcount(), g.p.transform("size")
    price["start"] = np.arange(len(price)) - price["rank"]
    s = price.p.to_numpy()
    cells = price.drop_duplicates(by)[[*by, "start", "n"]]
    x = tg[[*by, "i"]].merge(cells, on=by, how="left").merge(price[[*by, "i", "rank"]], on=[*by, "i"], how="left")
    own = x["rank"].notna().to_numpy()
    m = x.n.fillna(0).to_numpy(dtype=int) - own
    start, rank = x.start.fillna(0).to_numpy(dtype=int), x["rank"].fillna(0).to_numpy(dtype=int)

    def at(j):
        j = np.maximum(j, 0)
        k = start + j + (own & (j >= rank))
        return s[np.minimum(k, len(s) - 1)] if len(s) else np.full(len(k), np.nan)
    med = (at((m - 1) // 2) + at(m // 2)) / 2
    return np.where(m >= FLOOR, med, np.nan), m


def ladder(ev, tg, unit, near=None):
    """(price, level, households) from the narrowest place with enough other households.

    ``near``: evidence for the cluster step only, where it differs from the wider steps'.
    """
    n = len(tg)
    price, level, count = np.full(n, np.nan), np.full(n, None, dtype=object), np.zeros(n, dtype=int)
    if not len(ev) or not n:
        return price, level, count
    for name in LEVELS:
        if name not in ev:
            continue
        by = ["t", *GOOD, unit, name]
        e = ev if near is None or name != "v" else near
        e = e[e[name].ne("")]
        got, m = _others_median(e, tg, by)
        take = np.isnan(price) & np.isfinite(got) & tg[name].ne("").to_numpy()
        price[take], level[take], count[take] = got[take], name, m[take]
    return price, level, count


def places(frame, place):
    f = frame.merge(place, on=["t", "v"], how="left").fillna({k: "" for k in place})
    if "District" in f:
        f["District"] = np.where(f.District.ne("") & f.Region.ne(""), f.Region + "|" + f.District, "")
    return f.assign(country="all")


def sized(units):
    """(kg or L, or the unit's own name; scale) for each unit label."""
    s = [explicit_unit(u) for u in units]
    return [x[0] if x else u for x, u in zip(s, units)], np.array([x[1] if x else 1. for x in s])


def band(units):
    """0 for a stated size under 50 g or ml, 2 above 200 kg or L, 1 for every other unit."""
    s = [explicit_unit(u) for u in units]
    size = np.array([x[1] if x else 1. for x in s])
    return np.select([size < .05, size <= 200], [0, 1], 2)


def other(d):
    return (d.input.str.contains(OTHER) | d.crop.str.contains(OTHER)).to_numpy()


def screened(e, low=False):
    """Donors more than ten times off their country median, in cells of five or more (the trial's screen).

    ``low``: only those BELOW the median.
    """
    y = np.log(e.paid / e.q)
    g = y.groupby([e[k] for k in ("t", *GOOD, "u")])
    off = y - g.transform("median")
    return ((-off if low else off.abs()).gt(np.log(WILD)) & g.transform("size").ge(5)).to_numpy()


def backed(same, t, own):
    """How many OTHER households of the cluster paid within ten times of ``own`` for this good and unit."""
    by = ["t", "v", *GOOD, "u"]
    hh = same.groupby([*by, "i"], sort=False)[["paid", "q"]].sum()
    hh = (hh.paid / hh.q).rename("p").reset_index()
    x = t[[*by, "i"]].assign(own=own, row=np.arange(len(t)))
    x = x[x.own.gt(0)].merge(hh, on=by, suffixes=("", "_other"))
    x = x[x.i.ne(x.i_other) & np.abs(np.log(x.p / x.own)).le(np.log(WILD))]
    return x.groupby("row").size().reindex(np.arange(len(t)), fill_value=0).to_numpy()


def evidence(p, place):
    e = places(p[p.pair.eq("complete") & ~p.buy_flag], place)
    e = e.drop(columns="u").rename(columns={"bought_u": "u"})
    e["paid"], e["q"] = e.Value_purchased, e.Quantity_purchased
    e["key"], scale = sized(e.u)
    return e, e.assign(q=e.q * scale)


def sales(out, country, place):
    c = pd.read_parquet(Path(out) / f"{country}__crop_production.parquet").reset_index()
    s = pd.DataFrame({k: _text(c, k) for k in ("t", "v", "i", "crop")})
    s["u"], s["q"], s["paid"] = _text(c, "Unit_sold"), _num(c, "Quantity_sold"), _num(c, "Value_sold")
    s = s[s.q.gt(0) & s.paid.gt(0) & usable(s.u, country)].assign(input="Seed", grade="")
    s = places(s, place)
    s["key"], scale = sized(s.u)
    return s, s.assign(q=s.q * scale)


def value(h, p, place, sale, country, guard=None, screen=False, own_only=None, keep_high=False,
          keep_low=False, near=None,
          sale_screen=False):
    """Add Price, Value, Price_source, level, households and the reason a row has no value.

    ``guard`` limits the prices carried between stated sizes: ``"both"`` keeps them inside a
    :func:`band`, ``"up"`` stops only a price going from a smaller band to a larger one.
    ``screen`` drops donors more than ten times off their country median.  ``own_only`` is a
    function of a frame, True on goods neither priced by nor pricing another household.
    ``keep_high`` keeps an own price that is too HIGH where the household used at most twice what
    it bought: the same wrong unit on both cancels, and the value is the payment (see ``wild.py``).
    ``keep_low`` keeps a too-low own price on the same condition where 3 other households of the
    cluster paid within ten times of it.  ``near`` lets purchases the screen removed price rows of
    their OWN cluster: ``"all"`` of them, or only the ``"low"`` ones (see ``uniform.py``).
    ``sale_screen`` drops crop sales more than ten times off their country median, likewise.
    """
    same, stated = evidence(p, place)
    keep = np.ones(len(same), dtype=bool)
    if screen:
        keep &= ~screened(same)
    if own_only is not None:
        keep &= ~own_only(same)
    donor, donor_stated = same[keep], stated[keep]
    at_home = at_home_stated = None
    if near is not None:
        back = keep | screened(same, low=near == "low")
        if own_only is not None:
            back &= ~own_only(same)
        at_home, at_home_stated = same[back], stated[back]
    t = places(h, place).reset_index(drop=True)
    t["key"], scale = sized(t.u)
    good = usable(t.u, country)
    has_size = np.array([explicit_unit(u) is not None for u in t.u])
    ask = t.Quantity.gt(0).to_numpy() & good
    n = len(t)

    def own(ev, unit):
        s = ev.groupby(["t", "i", *GOOD, unit])[["paid", "q"]].sum()
        got = (s.paid / s.q).reindex(pd.MultiIndex.from_frame(t[["t", "i", *GOOD, unit]]))
        return got.to_numpy(dtype=float)
    to = band(t.u)

    def by_size(find, ev, *home):
        """``find(evidence, rows)`` on the evidence each size band of rows may use."""
        home = [x for x in home if x is not None]
        if guard is None:
            return find(ev, t, *home)
        parts = []
        for b in range(3):
            parts.append(find(*(x[band(x.u) == b if guard == "both" else band(x.u) >= b] if k != 1 else x
                                for k, x in enumerate([ev, t, *home]))))
        pick = [np.choose(to, [np.asarray(x[k], dtype=object) for x in parts]) for k in range(3)]
        return pick[0].astype(float), pick[1], pick[2].astype(int)

    def own3(ev, _):
        return own(ev, "key"), np.full(n, None, dtype=object), np.zeros(n, dtype=int)

    o1, o2 = own(same, "u"), np.where(has_size, by_size(own3, stated)[0] * scale, np.nan)
    m1, l1, c1 = ladder(donor, t, "u", at_home)
    m2, l2, c2 = by_size(lambda ev, x, home=None: ladder(ev, x, "key", home), donor_stated, at_home_stated)
    m2 = np.where(has_size, m2 * scale, np.nan)
    local = np.where(np.isfinite(m1), m1, m2)
    ownp = np.where(np.isfinite(o1), o1, o2)
    with np.errstate(divide="ignore", invalid="ignore"):
        off = np.log(ownp / local)
        wild = np.isfinite(ownp) & np.isfinite(local) & (np.abs(off) > np.log(WILD))
        if keep_high:
            wild &= ~((off > 0) & (t.Quantity <= 2 * t.Quantity_purchased).to_numpy(dtype=bool))
        if keep_low:
            wild &= ~((off < 0) & (t.Quantity <= 2 * t.Quantity_purchased).to_numpy(dtype=bool) & (backed(same, t, o1) >= FLOOR))
    seed = t.input.eq("Seed").to_numpy(dtype=bool)
    if own_only is not None:
        seed = seed & ~own_only(t)
    if sale_screen:
        sale = [x[~screened(x)] for x in sale]
    bare = t.assign(grade="")
    s1, k1, d1 = ladder(sale[0], bare, "u")
    s2, k2, d2 = by_size(lambda ev, x: ladder(ev, x.assign(grade=""), "key"), sale[1])
    s2 = np.where(has_size, s2 * scale, np.nan)
    price, source = np.full(n, np.nan), np.full(n, None, dtype=object)
    level, count = np.full(n, None, dtype=object), np.zeros(n, dtype=int)
    for got, name, lv, cn, ok in (
            (o1, "own", None, None, ~wild), (o2, "own_stated_size", None, None, ~wild),
            (m1, "local_median", l1, c1, True), (m2, "local_median_stated_size", l2, c2, True),
            (s1, "crop_sales", k1, d1, seed), (s2, "crop_sales_stated_size", k2, d2, seed)):
        hit = ask & ok & np.isnan(price) & np.isfinite(got)
        price[hit], source[hit] = got[hit], name
        if lv is not None:
            level[hit], count[hit] = lv[hit], cn[hit]
    if own_only is not None:
        borrowed = own_only(t) & np.isfinite(price) & ~np.char.startswith(source.astype(str), "own")
        price[borrowed], source[borrowed] = np.nan, None
    flagged = ask & t.use_flag.fillna(False).to_numpy(dtype=bool)
    price[flagged], source[flagged] = np.nan, None
    unit_seen = pd.MultiIndex.from_frame(same[["t", *GOOD, "u"]].drop_duplicates())
    good_seen = pd.MultiIndex.from_frame(same[["t", *GOOD]].drop_duplicates())
    unit_hit = pd.MultiIndex.from_frame(t[["t", *GOOD, "u"]]).isin(unit_seen)
    good_hit = pd.MultiIndex.from_frame(t[["t", *GOOD]]).isin(good_seen)
    t["reason"] = np.select(
        [~t.Quantity.gt(0).to_numpy(), np.isfinite(price), flagged, ~good, unit_hit, good_hit],
        ["no use in this unit", "", "quantity implausible", "unit names nothing",
         "fewer than 3 other buyers", "bought only in other units"], "nobody bought it")
    return t.assign(Price=price, Value=price * t.Quantity, Price_source=source, level=level,
                    Price_households=count, wild=wild & ask, local=local, own=ownp)
