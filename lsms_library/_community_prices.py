"""Source and linked-market checks for diagnostics.suspect_community_prices."""

import numpy as np
import pandas as pd

from .crop_valuation import _other_sellers
from .local_tools import get_categorical_mapping, get_dataframe
from .paths import countries_root
from .transformations import KNOWN_METRIC


_SECTION_10B = {"2018-19": "sect10b_com_w4.dta", "2021-22": "sect10b_com_w5.dta"}

# #2652's comparison population, expressed in the existing Preferred Labels.
# Each wave has its own list. These are neither aliases nor a food classification.
_LINKED_FOODS = {
    ("Ethiopia", "2021-22"): (
        "Salt", "Onion", "Sugar", "Potato", "Coffee", "Maize", "Teff", "Wheat",
        "Horsebeans", "Tomato", "Lentils", "Banana", "Field Pea", "Sorghum",
        "Chick Pea", "Barley",
    ),
    ("Malawi", "2019-20"): (
        "Sugar", "Tea", "Rice", "Salt", "Beef", "Maize Ufa Mgaiwa (Normal Flour)",
        "Bread", "Maize Grain (Not As Ufa)", "Chicken",
    ),
    ("Tanzania", "2020-21"): (
        "Salt", "Rice (husked)", "Sugar", "Tea (dry)", "Maize (flour)", "Beef",
        "Irish Potatoes", "Maize (grain)", "Groundnuts", "Ripe Bananas", "Bread",
        "Plantains", "Goat Meat", "Sweet Potatoes",
    ),
}


def _read(path, columns):
    return get_dataframe(
        path, columns=columns, convert_categoricals=False, missing_codes=False
    ).reset_index(drop=True)


def _ethiopia(data, wave):
    from .countries.Ethiopia._.ethiopia import _strip_code_prefix

    file = _SECTION_10B[wave]
    raw = _read(data / file, ["ea_id", "cs10bq00", "cs10bq02", "cs10bq03", "cs10bq04", "cs10bq05"])
    d = raw.loc[raw.cs10bq00.eq(1) & raw.cs10bq03.isin([1, 2])]
    # Use the survey code for comparisons even when the public food-only
    # table omits the product or merges it with another code.
    labels = get_dataframe(data / file, categories_only=True)["cs10bq02"]
    item = _strip_code_prefix(d.cs10bq02.map(labels))
    names = get_categorical_mapping(
        tablename="harmonize_community_price", idxvars="Original Label",
        dirs=[str(data.parents[1] / "_")], **{"Preferred Label": "Preferred Label"},
    )
    return pd.DataFrame({
        "source_file": file, "v": d.ea_id.astype("string").str.strip(),
        "item_code": d.cs10bq02, "unit_code": d.cs10bq03,
        "j": item.replace(names), "u": d.cs10bq03.map({1: "Kg", 2: "Gram"}),
        "reported_amount": d.cs10bq04, "payment": d.cs10bq05,
    })


def _malawi(data, wave):
    from .countries.Malawi._.malawi import _CK_PRICE_SOURCES, _price_block

    pieces = []
    for file, fields, strip_ck in _CK_PRICE_SOURCES[wave]:
        raw = _read(data / file, ["ea_id", "com_ck00a", "cka", "ckb", "ckc", "ckd"])
        # The existing uncollapsed block owns the sample prefix, CK codes
        # and availability. Its index is the source row, including after drops.
        block = _price_block(raw, t=wave, strip_ck=strip_ck, **fields)
        d = block.loc[block.Available.eq(True) & raw.loc[block.index, "ckd"].isin([1, 18])]
        pieces.append(pd.DataFrame({
            "source_file": file, "v": d.v, "item_code": d._item_code,
            "unit_code": raw.loc[d.index, "ckd"], "j": d.j, "u": d.u,
            "reported_amount": raw.loc[d.index, "ckc"], "payment": d.Price,
        }))
    return pd.concat(pieces, ignore_index=True)


def _tanzania(data):
    file = "cm_sec_f_id.dta"
    # Only the village triple. The served Price has already been divided
    # by cm_f062. A positive basis and bill signal a priced village item.
    raw = _read(data / file, ["interview__key", "item_id", "cm_f061", "cm_f062", "cm_f063"])
    d = raw.loc[raw.cm_f061.isin([1, 2])]
    variety = d.item_id.astype("Int64").astype("string")
    names = get_categorical_mapping(
        tablename="harmonize_community_price", dirs=[str(data.parents[1] / "_")],
        **{"Preferred Label": "Preferred Label"},
    )
    return pd.DataFrame({
        "source_file": file, "v": d.interview__key.astype("string").str.strip(),
        "item_code": d.item_id, "unit_code": d.cm_f061,
        "j": variety.map(names), "u": d.cm_f061.map({1: "Kg", 2: "Gram"}),
        "variety": variety, "reported_amount": d.cm_f062, "payment": d.cm_f063,
    })


def _readings(country, wave):
    data = countries_root() / country / wave / "Data"
    if country == "Ethiopia":
        rows = _ethiopia(data, wave)
    elif country == "Malawi":
        rows = _malawi(data, wave)
    else:
        rows = _tanzania(data)

    rows["country"] = country
    rows["t"] = wave
    rows["amount"] = pd.to_numeric(rows.reported_amount, errors="coerce").astype(float)
    rows["payment"] = rows.payment.astype(float)
    rows = rows.loc[
        rows.v.notna() & rows.v.ne("") & rows.item_code.notna()
        & rows.amount.gt(0) & np.isfinite(rows.amount)
        & rows.payment.gt(0) & np.isfinite(rows.payment)
    ].copy()
    rows["mass_kg"] = rows.amount * rows.u.str.lower().map(KNOWN_METRIC)
    rows["rate_per_kg"] = rows.payment / rows.mass_kg
    return rows


def _linked(rows, country, wave):
    """Join exact cluster matches with complete geography in this round."""
    from . import Country

    survey = Country(country)
    rows = rows.loc[rows.j.isin(_LINKED_FOODS[country, wave])].copy()
    if country == "Tanzania":
        walk = survey.community_cluster_xwalk(waves=[wave]).reset_index()
        matches = walk.loc[walk.match.eq("cluster"), ["t", "v", "cluster"]].dropna()
        rows = rows.merge(matches, on=["t", "v"], validate="many_to_one")
    else:
        rows["cluster"] = rows.v
    geo = survey.cluster_features(waves=[wave]).reset_index()
    known = geo[["Region", "Rural"]].replace(r"^\s*$", pd.NA, regex=True).notna().all(axis=1)
    complete = geo.loc[known & geo.v.notna(), ["t", "v"]]
    return rows.merge(complete.rename(columns={"v": "cluster"}),
                      on=["t", "cluster"], validate="many_to_one")


def _compare(rows, screen):
    """Compute one vote per market, then attach it to every contributing row."""
    source = screen == "source"
    item, market = ("item_code", "v") if source else ("j", "cluster")
    group = ["country", "t", item]
    keys = [*group, market]
    if not source and "variety" in rows:
        prices = rows.groupby([*keys, "variety"], sort=False).rate_per_kg.median()
        medians = prices.groupby(level=keys, sort=False).median()
    else:
        medians = rows.groupby(keys, sort=False).rate_per_kg.median()
    votes = medians.reset_index(name="comparison_rate")

    # Each market is one voter with its median rate and denominator one.
    # This uses only the exclusion statistic, never the sale valuation rules.
    n = len(votes)
    votes["peer_median"], votes["peer_count"] = _other_sellers(
        votes[group], votes[market].to_numpy(), np.ones(n, dtype=bool),
        votes.comparison_rate.to_numpy(dtype=float), np.ones(n),
    )
    out = rows.merge(votes.loc[votes.peer_count.ge(10)], on=keys, validate="many_to_one")
    if source:
        # A raw quote is judged individually, even if its EA has other quotes.
        out["comparison_rate"] = out.rate_per_kg
    out["ratio"] = out.comparison_rate / out.peer_median
    low = out.ratio.le(.01)
    if source:
        out["reason"] = "large_kg_low_rate"
        keep = low & out.amount.ge(100) & out.payment.ne(1)
    else:
        out["reason"] = np.where(low, "low_cell_rate", "high_cell_rate")
        keep = low | out.ratio.ge(100)
    out["screen"] = screen
    return out.loc[keep].reset_index(drop=True)


def review(country, wave, screen):
    """Restrict source access to the requested and reviewed survey round."""
    if screen == "source":
        if country != "Ethiopia" or wave not in _SECTION_10B:
            raise ValueError("The source screen covers Ethiopia 2018-19 and 2021-22")
        rows = _readings(country, wave)
        rows = rows.loc[rows.unit_code.eq(1)]
    elif screen == "linked":
        if (country, wave) not in _LINKED_FOODS:
            raise ValueError("The linked screen covers Ethiopia 2021-22, Malawi 2019-20 "
                             "and Tanzania 2020-21")
        rows = _linked(_readings(country, wave), country, wave)
    else:
        raise ValueError("screen must be 'source' or 'linked'")
    return _compare(rows, screen)
