"""Household food purchases as clean unit values, for the price map.

    households.py COUNTRY [COUNTRY...]      # writes one part per country, then assembles
    households.py --assemble                # assemble and describe the parts already written

Outputs (scratch only, never committed; $PRICE_MAP_OUT, default the current directory):
    parts/{COUNTRY}.parquet, parts/{COUNTRY}_waterfall.csv
    household_lines.parquet   one row per retained purchase line
    cells.parquet             one row per (country, t, Region, food)
    waterfall.csv, spread.csv, gradients.csv

The rules are in PROTOCOL.md and the evidence for every kilogram verdict is in
KILOGRAMS.md.  No market or community price is read here.
"""
from __future__ import annotations

import os
import sys
import warnings
from pathlib import Path

import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
OUT = Path(os.environ.get("PRICE_MAP_OUT", "."))
KEYS = ["country", "t", "Region", "food"]

# ---------------------------------------------------------------------------
# Verdicts on producer and declared kilograms.  A (country, wave) that is not
# listed has not been reviewed, and its rows are NOT admitted.  KILOGRAMS.md
# gives the evidence, path:line, for each.
# ---------------------------------------------------------------------------
_EHCVM = ("weighed: the survey's own market weighing of local units", True)
_IHS3 = ("weighed: IHS3 market survey 2011, regional means", True)
_NGA = ("weighed: market survey in 12 states before wave 3, by zone", True)
_NGA2 = ("producer conversion: World Bank wave 2 table, method not stated", True)
_LABEL = ("stated: the unit's own label, read in LABEL_UNITS below", True)
VERDICTS = {
    "survey_kg": {
        ("Mali", "2018-19"): _EHCVM, ("Mali", "2021-22"): _EHCVM,
        ("Niger", "2018-19"): _EHCVM, ("Niger", "2021-22"): _EHCVM,
        ("Malawi", "2010-11"): _IHS3,
        ("Malawi", "2013-14"): _IHS3,
        ("Malawi", "2016-17"): _IHS3,
        ("Malawi", "2019-20"): ("weighed: IHS5 market survey, regional", True),
        ("Malawi", "2024-25"): ("weighed in IHS5, borrowed", True),
        ("Burkina_Faso", "2018-19"): _EHCVM, ("Burkina_Faso", "2021-22"): _EHCVM,
        ("Senegal", "2018-19"): _EHCVM, ("Senegal", "2021-22"): _EHCVM,
        ("Nigeria", "2011Q1"): ("unknown: the meaning of the unit code is inferred", False),
        ("Nigeria", "2012Q3"): _NGA2, ("Nigeria", "2013Q1"): _NGA2,
        **{("Nigeria", t): _NGA for t in
           ("2015Q3", "2016Q1", "2018Q3", "2019Q1", "2023Q3", "2024Q1")},
        ("Guatemala", "2000"): ("producer conversion: INE equivalents, method not stated", True),
    },
    "declared": {
        **{k: _LABEL for k in (
            ("Serbia", "2007"), ("Guinea-Bissau", "2018-19"), ("Guinea-Bissau", "2021-22"),
            ("Benin", "2018-19"), ("Benin", "2021-22"), ("CotedIvoire", "2018-19"),
            ("CotedIvoire", "2021-22"), ("Togo", "2018"), ("Togo", "2021-22"),
            ("Panama", "1997"), ("Panama", "2003"), ("Panama", "2008"))},
        ("Ethiopia", "2015-16"): ("definition: quintal = 100 kg", True),
    },
}

#: kg per litre, used only for foods that pour, in either direction.
DENSITY = {
    "Cooking oil, refined": 0.92, "Groundnut oil": 0.92, "Cottonseed oil": 0.92,
    "Milk, fresh": 1.03, "Soured milk": 1.03, "Yogurt": 1.03,
    "Soft drink": 1.04, "Fruit juice": 1.04, "Bottled water": 1.00,
    "Palm oil, red": 0.92, "Palm kernel oil": 0.92, "Coconut oil": 0.92,
    "Malt drink": 1.04, "Spirits, local": 0.95,
    "Beer, commercial": 1.01, "Beer, traditional": 1.01, "Honey": 1.42,
}

# ---------------------------------------------------------------------------
# Rules added with the other sixteen food countries.  Every one is keyed on the
# country, so the first four are built exactly as before.
# ---------------------------------------------------------------------------
#: Unit labels that state a quantity the library's parser does not read.
#: Panama's gallon is the US gallon (Panama/_/units.py:23).
_MEAT = {"Avec os au Kg": (1.0, "kg"), "Sans os au Kg": (1.0, "kg"), "Filet au Kg": (1.0, "kg")}
LABEL_UNITS = {
    "Serbia": {"litar": (1.0, "L")},
    "Guinea-Bissau": {"Litro": (1.0, "L"), "Com osso em Kg": (1.0, "kg"),
                      "Sem Osso em kg": (1.0, "kg")},
    "Benin": _MEAT, "CotedIvoire": _MEAT, "Togo": _MEAT,
    "Panama": {"ounce": (0.028349523125, "kg"), "gallon": (3.785411784, "L"),
               "1/2 gallon": (1.892705892, "L")},
}

#: Waves whose recorded quantities are not what the household said.
#: Guinea-Bissau 2021-22: every quantity was rounded to an even number, the
#: last purchase included (Guinea-Bissau/_/derivations.yml:198).
DISTORTED = {("Guinea-Bissau", "2021-22")}

#: Kilograms that are really litres (1 L served as 1 kg), for these foods.
#: Tanzania collapses kg, g, L and ml into "Kg" (Tanzania/_/tanzania.py:751);
#: in the raw files at least 96% of paid lines of these foods are in L or ml.
_POUR = [f for f in DENSITY if f != "Honey"]
LITRES_AS_KG = {
    "Tanzania": ("exact", ["Cooking oil, refined", "Milk, fresh", "Soft drink",
                           "Beer, commercial", "Beer, traditional"]),
    "Nigeria": ("survey_kg", list(DENSITY)),
    "Guatemala": ("survey_kg", _POUR),
}
#: Tanzania honey: 86% litres, the rest kilograms, and the row does not say which.
LITRE_OR_KG = {("Tanzania", "Honey")}

#: Plain units, the reference for the label check.
PLAIN = ["Kg", "Litre", "litre", "l", "Liter", "liter", "Pound", "pound"]
CHECKED = {"Benin", "Burkina_Faso", "Cambodia", "CotedIvoire", "EthiopiaRHS", "GhanaLSS",
           "GhanaSPS", "Guatemala", "Guinea-Bissau", "Nigeria", "Panama", "Senegal",
           "Serbia", "Tanzania", "Togo", "Uganda"}

#: Waves whose interview_date does not date the food questions.
#: Ethiopia 2021-22: Ethiopia/_/CONTENTS.org:4177 (post-harvest visit).
NO_MONTH = {("Ethiopia", "2021-22")}

#: EHCVM: Expenditure = 7-day purchased consumption x last-purchase unit value.
LAST_PURCHASE = "food_acquired::7day-purchase-at-last-purchase-unit-value"

STEPS = ["no_quantity", "price_equivalent", "kg_not_admitted", "kg_pooled_other_unit",
         "kg_repair_ambiguous", "donor_class", "implausible_high", "implausible_low",
         "litre_kg_mismatch", "quantity_distorted", "unit_contradicted"]


# ---------------------------------------------------------------------------
# Malawi: two defects of the producer factors as the library applies them
# ---------------------------------------------------------------------------
def _malawi_factor_rows(conv, wave, name, code, region, factor):
    """The conversion table keyed on the SERVED food label and unit label."""
    from lsms_library.local_tools import all_dfs_from_orgfile
    from lsms_library.paths import countries_root
    from lsms_library.countries.Malawi._ import malawi

    org = all_dfs_from_orgfile(countries_root() / "Malawi/_/categorical_mapping.org")
    foods = org["harmonize_food"][["Preferred Label", wave]].dropna()
    foods = foods[foods[wave].astype(str).str.strip().ne("")]
    raw = foods[wave].map(malawi._normalize_label_key)
    _, names = malawi.conversion_table_matching(pd.DataFrame({"i": raw}), conv, name)
    served = dict(zip(raw, foods["Preferred Label"]))
    units = dict(zip(org["u"]["Code"].astype(str).str.upper().str.lstrip("0"),
                     org["u"]["Preferred Label"]))
    out = pd.DataFrame({
        "j": conv[name].map(names).map(served), "code": conv[code].astype(str).str.upper(),
        "Region": conv[region].astype(str).replace({"South": "Southern"}),
        "factor": conv[factor].astype(float)})
    out["ulab"] = out["code"].str.lstrip("0").map(units)
    return out.dropna(subset=["j"])


def repair_malawi(df, hh_region):
    """Undo a transposed column and refuse a pooled factor.

    1. ``2010-11/_/ihs3_conversions.csv`` carries the producer's CENTRAL
       column under ``Southern`` and its SOUTH column under ``Central``
       (Malawi_IHS3_Food_Item_Conversion_Factors.pdf, Appendix D; all 199
       cells where the two differ).  2010-11, 2013-14 and 2016-17 read it.
       The served factor is looked up in the table and replaced by the other
       region's.  A factor that fits two units with different answers is
       marked ambiguous and dropped.  Where the library's file already has
       the columns right (GH #2369), nothing is exchanged.
    2. ``2019-20/_/food_acquired.py:67`` averages the IHS5 factors over
       (region, item, unit_code), so every OTHER (SPECIFY) unit of an item
       (code 23: a sachet, a basin, a spoon) shares one factor.  Refused.
    """
    from lsms_library.local_tools import get_dataframe
    from lsms_library.paths import countries_root
    root = countries_root() / "Malawi"

    df["Quantity_kg_served"] = df["Quantity_kg"]
    df["kg_repair"] = pd.Series(pd.NA, index=df.index, dtype="string")
    has = df["Quantity_kg"].notna() & (df["Quantity"] > 0)
    df["_f"] = (df["Quantity_kg"] / df["Quantity"]).astype(float).where(has)
    df["_r"] = hh_region

    csv = pd.read_csv(root / "2010-11/_/ihs3_conversions.csv")
    # In Appendix D, unit 4 of this flour weighs 5.13 in the CENTRAL region and 5.15 in the SOUTH.
    cell = csv[csv["item_name"].eq("Maize ufa mgaiwa normal flour") & csv["unit_code"].astype(str).eq("4")]
    where = set(cell.loc[(cell["factor"] - 5.13).abs() < 1e-9, "region"]) & {"Central", "Southern"}
    if len(where) != 1:
        raise RuntimeError(f"ihs3_conversions.csv: cannot tell whether Central and Southern are exchanged ({where})")
    exchanged = where == {"Southern"}
    for wave in ("2010-11", "2013-14", "2016-17"):
        rows = has & df["t"].eq(wave) & df["_r"].isin(["Central", "Southern"])
        if not rows.any():
            continue
        tab = _malawi_factor_rows(csv, wave, "item_name", "unit_code", "region", "factor")
        wide = tab.pivot_table(index=["j", "code", "ulab"], columns="Region",
                               values="factor", dropna=False).reset_index()
        wide = wide.dropna(subset=["Central", "Southern"])
        other = {"Central": "Southern", "Southern": "Central"} if exchanged else {"Central": "Central", "Southern": "Southern"}
        look = pd.concat([
            wide.assign(_r="Central", f0=wide["Central"], f1=wide[other["Central"]]),
            wide.assign(_r="Southern", f0=wide["Southern"], f1=wide[other["Southern"]])])
        u = df.loc[rows, ["j", "u", "_r", "_f"]].drop_duplicates()
        c = u.merge(look[["j", "_r", "ulab", "f0", "f1"]], on=["j", "_r"])
        c = c[(c["_f"] - c["f0"]).abs() < 1e-6 * c["f0"].clip(lower=1)]
        c["same_unit"] = c["ulab"].eq(c["u"]).fillna(False)
        g = c.groupby(["j", "u", "_r", "_f"])
        c = c[c["same_unit"] | ~g["same_unit"].transform("any")]
        g = c.groupby(["j", "u", "_r", "_f"])["f1"].agg(["min", "max"]).reset_index()
        m = df.loc[rows, ["j", "u", "_r", "_f"]].merge(g, how="left", on=["j", "u", "_r", "_f"])
        m.index = df.index[rows]
        one = m["max"].notna() & (m["max"] - m["min"] < 1e-9)
        two = m["max"].notna() & ~one
        moved = one & ((m["max"] - m["_f"]).abs() > 1e-9)
        idx = m.index[one]
        df.loc[idx, "Quantity_kg"] = (df.loc[idx, "Quantity"].astype(float) * m.loc[idx, "max"])
        df.loc[idx, "kg_repair"] = "same"
        df.loc[m.index[moved], "kg_repair"] = "swapped"
        df.loc[m.index[two], "kg_repair"] = "ambiguous"
        df.loc[m.index[m["max"].isna()], "kg_repair"] = "unmatched"

    wave = "2019-20"
    rows = has & df["t"].eq(wave)
    if rows.any():
        f5 = get_dataframe(str(root / wave / "Data/Cross_Sectional/ihs_foodconversion_factor_2020.dta"))
        tab = _malawi_factor_rows(f5, wave, "item_name", "unit_code", "region", "factor")
        tab = tab.groupby(["j", "Region", "code", "ulab"], dropna=False)["factor"].mean().reset_index()
        u = df.loc[rows, ["j", "u", "_r", "_f"]].drop_duplicates()
        c = u.merge(tab, left_on=["j", "_r"], right_on=["j", "Region"])
        c = c[(c["_f"] - c["factor"]).abs() < 1e-6 * c["factor"].clip(lower=1)]
        c["own"] = c["code"].ne("23") & c["ulab"].eq(c["u"]).fillna(False)
        c["other"] = c["code"].eq("23")
        g = c.groupby(["j", "u", "_r", "_f"])[["own", "other"]].any().reset_index()
        g["pooled"] = g["other"] & ~g["own"]
        m = df.loc[rows, ["j", "u", "_r", "_f"]].merge(
            g[["j", "u", "_r", "_f", "pooled"]], how="left", on=["j", "u", "_r", "_f"])
        m.index = df.index[rows]
        df.loc[m.index[m["pooled"].eq(True)], "kg_repair"] = "pooled_other_unit"

    is_kg = df["iu_source"].eq("survey_kg")
    df.loc[is_kg, "Quantity_iu"] = df.loc[is_kg, "Quantity_kg"].astype(float)
    return df.drop(columns=["_f", "_r"])


def split_guatemala(df, hh_region):
    """Tell the stated pounds from the pounds INE computed.

    The wave script serves every line in pounds: reported quantity x INE's
    "equivalencia" x a factor to pounds (Guatemala/2000/_/food_acquired.py:28).
    A line reported in a unit of mass, or a pourable food reported in litres,
    is stated when the two factors agree with the unit's definition.  Any
    other line (a piece, a dozen, a bottle) rests on INE's equivalent.
    """
    from lsms_library.local_tools import df_from_orgfile, get_dataframe
    from lsms_library.paths import countries_root
    root = countries_root() / "Guatemala"
    raw = get_dataframe(str(root / "2000/Data/ECV13G12.DTA"), convert_categoricals=True)
    names = df_from_orgfile(str(root / "_/categorical_mapping.org"), name="harmonize_food")
    names = names[["Preferred Label", "2000"]].dropna()
    names = dict(zip(names["2000"].str.strip(), names["Preferred Label"].str.strip()))
    num = {c: pd.to_numeric(raw[c], errors="coerce").astype(float)
           for c in ("p12a06a", "p12a06c", "cnlib")}
    raw = pd.DataFrame({"i": raw["hogar"].astype(int).astype(str),
                        "j": raw["item"].astype(str).str.strip().replace(names),
                        "_unit": raw["p12a06b"].astype(str).str.strip(),
                        "_f": num["p12a06c"] * num["cnlib"]})[num["p12a06a"] > 0]
    pounds = raw["_unit"].map({"libra": 1, "onza": 1 / 16, "quintal": 100, "arroba": 25,
                               "gramos": 1 / 453.59237, "kilogramo": 2.20462})
    raw["_mass"] = (raw["_f"] / pounds - 1).abs() < 0.02
    raw["_litre"] = raw["_unit"].eq("litro") & ((raw["_f"] / 2.2 - 1).abs() < 0.02)
    # Several items can share one served label; the served line is stated only if all are.
    df = _merge(df, raw.groupby(["i", "j"])[["_mass", "_litre"]].all().reset_index(), ["i", "j"])
    unmatched = df["_mass"].isna().mean()
    stated = df["_mass"].eq(True).fillna(False)
    litre = df["_litre"].eq(True).fillna(False) & df["food"].isin(_POUR)
    exact = df["iu_source"].eq("exact").fillna(False)
    kg = df["Quantity_iu"].astype(float)
    made = exact & ~stated & ~litre
    df["iu_source"] = df["iu_source"].astype(object).mask(made, "survey_kg")
    df["iu_rung"] = df["iu_rung"].astype(object).mask(made, "ine_equivalent")
    df["Quantity_kg"] = kg.where(made)
    df["Quantity_iu"] = kg.mask(exact & litre, kg / (2.2 * 0.45359237))
    df["iu"] = df["iu"].astype(object).mask(exact & litre, "L")
    df["Quantity_kg_served"], df["kg_repair"] = kg, pd.NA
    print("  Guatemala, share of spending: stated mass", round(df.loc[exact & stated, "exp"].sum()
          / df["exp"].sum(), 3), " stated litres", round(df.loc[exact & litre, "exp"].sum()
          / df["exp"].sum(), 3), " unmatched", round(unmatched, 4))
    return df.drop(columns=["_mass", "_litre"])


REPAIR = {"Malawi": repair_malawi, "Guatemala": split_guatemala}


def ghana_panel_regions(C):
    """GhanaSPS: (t, i) -> Region, through the enumeration area.

    The 2017-18 strata are the ten administrative regions and an area keeps
    its code in all three waves (GhanaSPS/_/CONTENTS.org:408), so each area
    takes the region most of its 2017-18 households have.
    """
    sa = C.sample().reset_index().astype({"t": str, "i": str})
    last = sa[sa["t"].eq("2017-18")].dropna(subset=["v", "strata"])
    n = last.groupby(["v", "strata"], observed=True).size().rename("n").reset_index()
    n = n.sort_values("n", ascending=False)
    top = n.drop_duplicates("v").set_index("v")
    agree = top["n"].sum() / n["n"].sum()
    out = sa.assign(Region_ea=sa["v"].map(top["strata"].astype(str)))
    print(f"  Region from the 2017-18 region of the area; {agree:.1%} of its households agree; "
          "missing by wave", out.groupby("t")["Region_ea"].apply(lambda z: round(z.isna().mean(), 3)).to_dict())
    return out[["t", "i", "Region_ea"]].drop_duplicates(["t", "i"])


REGION = {"GhanaSPS": ghana_panel_regions}


def contradicted(df, country, ok):
    """Lines whose unit label cannot mean what it says.

    A label ("Nice cup (60g)", "Tonne") is compared with the plain Kg, Litre or
    pound lines of the same food and wave.  If its median price per kilogram is
    more than twice or less than half of theirs in any wave with ten matched
    lines, the label is refused in every wave; a plain metric unit (Gram, ml)
    is refused only in the wave concerned.  Household prices are used here to
    REFUSE a unit, never to size one.  Only stated units are checked: a producer's
    weight differs by food, so one label says nothing about it.
    """
    x = pd.DataFrame({"t": df["t"], "j": df["j"], "u": df["u"].astype(str),
                      "iu": df["iu"].astype(str), "exp": df["exp"],
                      "p": np.log(df["exp"]) - np.log(df["Quantity_iu"].astype(float).where(
                          df["Quantity_iu"].astype(float) > 0))})[np.asarray(ok, bool)]
    ref = x[x["u"].isin(PLAIN)].groupby(["t", "j", "iu"])["p"].agg(["median", "size"])
    ref = ref[ref["size"] >= 5]["median"].rename("ref")
    x = x.join(ref, on=["t", "j", "iu"])
    g = x.assign(gap=x["p"] - x["ref"]).dropna(subset=["gap"]).groupby(["u", "t"])["gap"].agg(
        ["median", "size"]).reset_index()
    g = g[~g["u"].isin(PLAIN) & (g["size"] >= 10) & (g["median"].abs() > np.log(2) + 1e-9)]
    metric = g["u"].isin(["g", "ml", "cl", "gr", "Gram", "Gramme", "Milliliter", "Centilitre"])
    g["scope"] = np.where(metric, "wave", "all waves")
    g.insert(0, "country", country)
    (OUT / "parts").mkdir(parents=True, exist_ok=True)
    g.to_csv(OUT / "parts" / f"{country}_labels.csv", index=False)
    pairs = set(zip(g.loc[metric, "u"], g.loc[metric, "t"]))
    return (df["u"].isin(g.loc[~metric, "u"]).to_numpy()
            | np.array([k in pairs for k in zip(df["u"], df["t"])]))


# ---------------------------------------------------------------------------
# Joins
# ---------------------------------------------------------------------------
def _merge(left, right, on):
    n = len(left)
    out = left.merge(right, on=on, how="left")
    if len(out) != n:
        raise ValueError(f"merge on {on} changed the row count {n} -> {len(out)}")
    return out


def interview_months(C, country):
    """(t, i, visit) -> month, one row per key; an impossible year is dropped."""
    try:
        d = C.interview_date().reset_index()
    except Exception as e:                       # a country with no such table
        print(f"  {country}: no interview_date ({type(e).__name__})")
        return None
    cols = [c for c in d.columns if pd.api.types.is_datetime64_any_dtype(d[c])]
    if not cols:
        return None
    date = d[cols].bfill(axis=1).iloc[:, 0]
    start = pd.to_numeric(d["t"].astype(str).str[:4], errors="coerce")
    ok = date.dt.year.between(start, start + 2)
    ok &= ~pd.Series([(country, t) in NO_MONTH for t in d["t"]], index=d.index)
    d["Month"] = date.dt.month.where(ok).astype("Int64")
    d["Year"] = date.dt.year.where(ok).astype("Int64")
    if "visit" not in d:
        d["visit"] = 1
    d["visit"] = pd.to_numeric(d["visit"], errors="coerce").astype("Int64")
    d["t"], d["i"] = d["t"].astype(str), d["i"].astype(str)
    d = d.dropna(subset=["Month"]).sort_values(["t", "i", "visit"])
    return d[["t", "i", "visit", "Month", "Year"]].drop_duplicates(["t", "i", "visit"])


def malawi_food_visit(C):
    """(t, i) -> the visit at which Module G (food) was asked.

    IHS3 records it.  In the IHPS, Panel A answers the household
    questionnaire at visit 1 and Panel B at visit 2
    (ihps_2016_bid_updated_final.pdf, the text on qx_type; the food file's own
    date agrees for 94% and 99.8% of households in 2016-17).
    """
    from lsms_library.local_tools import format_id, get_dataframe
    from lsms_library.paths import countries_root
    files = {"2010-11": ("Full_Sample/Household/hh_mod_g1.dta", "case_id", "visit"),
             "2013-14": ("HH_MOD_G1_13.dta", "y2_hhid", "qx_type"),
             "2016-17": ("Panel/hh_mod_g1_16.dta", "y3_hhid", "qx_type"),
             "2019-20": ("Panel/hh_mod_g1_19.dta", "y4_hhid", "qx_type")}
    out = []
    for t, (f, hh, q) in files.items():
        d = get_dataframe(str(countries_root() / "Malawi" / t / "Data" / f))
        d = d[[hh, q]].drop_duplicates(hh)
        walked = C.updated_ids.get(t, {})
        i = d[hh].map(format_id).map(lambda x: walked.get(x, x))
        v = d[q].astype(str).str.strip().replace({"PANEL A": "1", "PANEL B": "2"})
        out.append(pd.DataFrame({"t": t, "i": i.astype(str),
                                 "visit": pd.to_numeric(v, errors="coerce")}))
    return pd.concat(out).dropna().drop_duplicates(["t", "i"]).astype({"visit": "Int64"})


#: Where the interview table has several visits and the food table no visit.
FOOD_VISIT = {"Malawi": malawi_food_visit}


def last_lot(C, country, lines):
    """EHCVM: the size of the last purchase, in the line's own kg or L."""
    key = f"{country}::{LAST_PURCHASE}"
    lines["lot_qty"] = np.nan
    if "Derivation" not in lines or not lines["Derivation"].astype("string").str.contains(
            key, regex=False, na=False).any():
        return lines
    raw = C.derivation_inputs(key).reset_index()
    raw = raw[["t", "i", "j", "s07bq07a"]].astype({"t": str, "i": str, "j": str})
    raw = raw[~raw.duplicated(["t", "i", "j"], keep=False)]
    raw["s07bq07a"] = pd.to_numeric(raw["s07bq07a"], errors="coerce").astype(float)
    alone = ~lines.duplicated(["t", "i", "j"], keep=False)
    m = _merge(lines[["t", "i", "j"]].astype(str), raw, ["t", "i", "j"])["s07bq07a"].to_numpy()
    lot = m * (lines["qty"] / lines["Quantity"].astype(float)).to_numpy()
    lines["lot_qty"] = np.where(alone & (lot > 0), lot, np.nan)
    return lines


# ---------------------------------------------------------------------------
# One country
# ---------------------------------------------------------------------------
def build(country):
    import lsms_library as ll
    from lsms_library.quantity_audit import implausible_quantities
    from lsms_library.transformations import _purchase_gap_donors

    C = ll.Country(country)
    fa = C.food_acquired(units="iu")
    n_all = len(fa)
    # Both screens read every source and every wave, as the library's own rung does.
    high = implausible_quantities(fa, "Quantity", table="food_acquired", tail="high")
    low = implausible_quantities(fa, "Quantity", table="food_acquired", tail="low")
    s = fa.index.get_level_values("s").astype(str)
    paid = (s == "purchased") & (fa["Expenditure"].astype(float) > 0).fillna(False).to_numpy()
    pool = paid & (fa["Quantity"].astype(float) > 0).fillna(False).to_numpy()
    donor, disclosed = _purchase_gap_donors(fa, pool)
    if disclosed["donors_unclassified"]:
        print("  unclassified derivation keys (they donate):", disclosed["donors_unclassified"])

    visits = (fa.reset_index().groupby(["t", "i"])["visit"].nunique()
              if "visit" in fa.index.names else None)
    df = fa.assign(_high=high, _low=low, _donor=donor)[paid].reset_index()
    for c in ("t", "i", "v", "j", "u"):
        df[c] = df[c].astype("string").astype(object)
    df["exp"] = df["Expenditure"].astype(float)
    print(f"  food_acquired {n_all:,} rows, paid purchases {len(df):,}")

    # -- place ------------------------------------------------------------
    try:
        cf = C.cluster_features().reset_index()
    except AttributeError:                       # GhanaSPS and Panama declare no such table
        print(f"  {country}: no cluster_features")
        cf = pd.DataFrame(columns=["t", "v"])
    for c in ("Region", "District", "Rural"):
        if c not in cf:
            cf[c] = pd.NA
    cf = cf[["t", "v", "Region", "District", "Rural"]].astype({"t": str, "v": str})
    cf = cf.drop_duplicates(["t", "v"])
    sa = C.sample().reset_index().astype({"t": str, "i": str})
    keep = [c for c in ("weight", "Rural", "Region", "SampleComponent") if c in sa]
    sa = sa[["t", "i", *keep]].drop_duplicates(["t", "i"]).rename(
        columns={"Rural": "Rural_hh", "Region": "Region_hh"})
    df = _merge(_merge(df, cf, ["t", "v"]), sa, ["t", "i"])
    if "Region_hh" not in df:
        df["Region_hh"] = pd.NA
    if country in REGION:
        df = _merge(df, REGION[country](C), ["t", "i"])
        df["Region_hh"] = df.pop("Region_ea")
    df["region_source"] = np.where(df["Region"].notna(), "cluster_features",
                                   np.where(df["Region_hh"].notna(), "sample", "none"))
    df["Region"] = df["Region"].astype(object).where(df["Region"].notna(), df["Region_hh"])
    df["Rural"] = df["Rural"].astype(object).where(df["Rural"].notna(), df.get("Rural_hh"))

    # -- household ----------------------------------------------------------
    hc = C.household_characteristics().reset_index()
    if "log HSize" not in hc:                    # Panama declares no roster
        print(f"  {country}: no household size")
        hc = pd.DataFrame({"t": pd.Series(dtype=str), "i": pd.Series(dtype=str), "log HSize": []})
    hc = hc.astype({"t": str, "i": str})
    hc["hh_size"] = np.exp(pd.to_numeric(hc["log HSize"], errors="coerce").astype(float))
    hc = hc[["t", "i", "hh_size"]].drop_duplicates(["t", "i"])
    df = _merge(df, hc, ["t", "i"])
    spend = df.groupby(["t", "i"])["exp"].sum().rename("hh_spend").reset_index()
    if visits is not None:                      # one recall period, not the sum of two
        spend = spend.merge(visits.rename("n_visits").reset_index().astype(
            {"t": str, "i": str}), on=["t", "i"], how="left")
        spend["hh_spend"] /= spend["n_visits"].clip(lower=1)
    df = _merge(df, spend, ["t", "i"])
    df["hh_spend_pc"] = df["hh_spend"] / df["hh_size"]

    dates = interview_months(C, country)
    if dates is not None:
        if "visit" in df:
            df["visit"] = pd.to_numeric(df["visit"], errors="coerce").astype("Int64")
            df = _merge(df, dates, ["t", "i", "visit"])
        else:
            if country in FOOD_VISIT:           # the food visit first, then any other
                want = dates.merge(FOOD_VISIT[country](C), on=["t", "i"], how="left",
                                   suffixes=("", "_food"))
                off = want["visit"].ne(want["visit_food"]).fillna(False)
                dates = want.assign(_off=off).sort_values(["t", "i", "_off", "visit"])
            dates = dates[["t", "i", "Month", "Year"]].drop_duplicates(["t", "i"])
            df = _merge(df, dates, ["t", "i"])
    else:
        df["Month"] = df["Year"] = pd.NA

    # -- food ---------------------------------------------------------------
    fmap = pd.read_csv(HERE / "food_map.csv")
    fmap = fmap[fmap["country"].eq(country)][["label", "food", "match"]].drop_duplicates("label")
    foods = pd.read_csv(HERE / "foods.csv").set_index("food")["unit"]
    df = _merge(df, fmap.rename(columns={"label": "j"}), ["j"])
    missing = ~df["j"].isin(fmap["label"])
    if missing.any():
        print("  labels absent from food_map.csv:", df.loc[missing, "j"].value_counts().head(8).to_dict())
    df["food_unit"] = df["food"].map(foods)

    # -- kilograms ------------------------------------------------------------
    if "Quantity_kg" not in df:
        df["Quantity_kg"] = np.nan
    if country in REPAIR:
        hh_region = df["Region_hh"].where(df["Region_hh"].notna(), df["Region"])
        df = REPAIR[country](df, hh_region)
    else:
        df["Quantity_kg_served"], df["kg_repair"] = df["Quantity_kg"], pd.NA

    for lab, (size, unit) in LABEL_UNITS.get(country, {}).items():
        m = df["u"].eq(lab).fillna(False) & ~df["iu_source"].eq("exact").fillna(False)
        for c, value in (("Quantity_iu", df["Quantity"].astype(float) * size), ("iu", unit),
                         ("iu_source", "declared"), ("iu_rung", "label read in households.py")):
            df[c] = df[c].astype(object).mask(m, value)
    poured = pd.Series(False, index=df.index)
    if country in LITRES_AS_KG:
        kind, names = LITRES_AS_KG[country]
        poured = (df["iu_source"].eq(kind) & df["iu"].eq("kg") & df["food"].isin(names)).fillna(False)
        df["iu"] = df["iu"].astype(object).mask(poured, "L")

    src = df["iu_source"].astype("string").fillna("none")
    q = df["Quantity_iu"].astype(float)
    pair = list(zip([country] * len(df), df["t"]))
    refused = np.zeros(len(df), bool)
    for kind, table in VERDICTS.items():
        k = src.eq(kind).to_numpy()
        unreviewed = sorted({p[1] for p, on in zip(pair, k) if on and p not in table})
        if unreviewed:
            print(f"  NOT REVIEWED, so not admitted: {kind} in {unreviewed}; add a verdict")
        refused |= k & np.array([not table.get(p, ("", False))[1] for p in pair])
    rep = df["kg_repair"].astype("string").fillna("")

    step = pd.Series("kept", index=df.index)
    def mark(mask, name):
        step[(step == "kept") & np.asarray(mask, bool)] = name
    mark(~(q > 0) & ~src.eq("price_equivalent"), "no_quantity")
    mark(src.eq("price_equivalent"), "price_equivalent")
    mark(refused | ~src.isin(["exact", "survey_kg", "declared", "weighed"]), "kg_not_admitted")
    mark(src.eq("survey_kg") & rep.eq("pooled_other_unit"), "kg_pooled_other_unit")
    mark(src.eq("survey_kg") & rep.eq("ambiguous"), "kg_repair_ambiguous")
    mark(~df["_donor"], "donor_class")
    mark(df["_high"], "implausible_high")
    mark(df["_low"], "implausible_low")
    if country == "Cambodia":
        # Where a household both bought and obtained a food, the bought amount is
        # the total split by value (Cambodia/_/CONTENTS.org:330), not an answer.
        keys = ["t", "i", "j", "u"]
        both = fa[s == "produced"].reset_index()[keys].astype(str).agg("|".join, axis=1)
        mark(df[keys].astype(str).agg("|".join, axis=1).isin(set(both)), "quantity_distorted")
    mark([p in DISTORTED for p in pair], "quantity_distorted")
    if country in CHECKED:
        stated = src.isin(["exact", "declared"])
        mark(stated & contradicted(df, country, step.eq("kept") & stated), "unit_contradicted")

    # -- litres and kilograms ---------------------------------------------------
    iu = df["iu"].astype("string").fillna("")
    dens = df["food"].map(DENSITY)
    unit, qty = iu.astype(object).copy(), q.copy()
    how = pd.Series("as stated", index=df.index)
    kg_ok = (df["Quantity_kg"].astype(float) > 0).fillna(False) & ~rep.isin(
        ["pooled_other_unit", "ambiguous"]) & np.array(
        [VERDICTS["survey_kg"].get(p, ("", False))[1] for p in pair])
    if country in LITRES_AS_KG:                  # these producer "kg" may be litres
        kg_ok &= False
    mark([(country, f) in LITRE_OR_KG for f in df["food"]], "litre_kg_mismatch")
    a = iu.eq("L") & df["food_unit"].eq("kg")
    m = a & kg_ok
    qty[m], unit[m], how[m] = df.loc[m, "Quantity_kg"].astype(float), "kg", "producer kg on the row"
    m = a & ~kg_ok & dens.notna()
    qty[m], unit[m], how[m] = q[m] * dens[m], "kg", "density"
    b = iu.eq("kg") & df["food_unit"].eq("L")
    m = b & dens.notna()
    qty[m], unit[m], how[m] = q[m] / dens[m], "L", "density"
    mark(df["food_unit"].notna() & (unit != df["food_unit"]), "litre_kg_mismatch")

    how = how.mask(poured & how.eq("as stated"), "litres served as kg")
    df["country"], df["label"], df["unit"], df["qty"] = country, df["j"], unit, qty
    df["unit_step"], df["step"] = how, step
    df["log_uv"] = np.log(df["exp"]) - np.log(df["qty"].where(df["qty"] > 0))
    df["kg_conflict"] = df["iu_rung"].astype("string").eq("metric_vs_survey_kg").fillna(False)
    df = last_lot(C, country, df)

    # -- what each step removes ----------------------------------------------------
    df["_mapped"] = df["food"].notna()
    total = df.groupby("t").agg(rows=("exp", "size"), exp=("exp", "sum"))
    w = df.groupby(["t", "step"]).agg(rows=("exp", "size"), exp=("exp", "sum")).reset_index()
    k = df[df["step"].eq("kept") & df["_mapped"]].groupby("t").agg(
        rows=("exp", "size"), exp=("exp", "sum")).reset_index().assign(step="kept_mapped")
    allm = df[df["_mapped"]].groupby("t").agg(
        rows=("exp", "size"), exp=("exp", "sum")).reset_index().assign(step="all_mapped")
    w = pd.concat([w, k, allm], ignore_index=True)
    w["row_share"] = w["rows"] / w["t"].map(total["rows"])
    w["spend_share"] = w["exp"] / w["t"].map(total["exp"])
    w.insert(0, "country", country)

    for k in ("quantity_distorted", "unit_contradicted"):
        if step.eq(k).any():
            print(f"  {k}:", df.loc[step.eq(k)].groupby(["t", "u"]).size().sort_values(
                ascending=False).head(12).to_dict())
    for name, g in (("region_source", "region_source"), ("month missing", None)):
        x = (df.groupby("t")[g].value_counts(normalize=True).unstack() if g
             else df.groupby("t")["Month"].apply(lambda z: z.isna().mean()))
        print(f"  {name}\n{x.round(3).to_string()}")
    print("  no hh_size:", round(df["hh_size"].isna().mean(), 4),
          " no weight:", round(df["weight"].isna().mean(), 4) if "weight" in df else "all")
    if rep.ne("").any():
        x = df[src.eq("survey_kg")].assign(kg_repair=rep)
        print("  repair of producer kilograms, share of survey_kg spending\n",
              (x.pivot_table(index="t", columns="kg_repair", values="exp", aggfunc="sum")
               .pipe(lambda z: z.div(z.sum(axis=1), axis=0))).round(3).to_string())
    print("  unit step, kept rows:", df.loc[step.eq("kept"), "unit_step"].value_counts().to_dict())
    print("  litre/kg dropped:", df.loc[df["step"].eq("litre_kg_mismatch")].groupby(["food", "u"])
          .size().sort_values(ascending=False).head(8).to_dict())

    cols = ["country", "t", "i", "v", "Region", "District", "Rural", "Month", "Year", "food",
            "label", "match", "u", "unit", "qty", "exp", "log_uv", "lot_qty", "weight",
            "iu_source", "iu_rung", "kg_conflict", "kg_repair", "unit_step", "hh_size",
            "hh_spend_pc", "visit", "Region_hh", "SampleComponent", "region_source",
            "Quantity", "Quantity_kg_served"]
    for c in cols:
        if c not in df:
            df[c] = pd.NA
    out = df[df["step"].eq("kept")][cols].copy()
    for c in ("t", "i", "v", "Region", "District", "Rural", "food", "label", "match", "u",
              "unit", "iu_source", "iu_rung", "kg_repair", "unit_step", "Region_hh",
              "SampleComponent", "region_source", "country"):
        out[c] = out[c].astype("string")
    for c in ("weight", "Quantity", "Quantity_kg_served", "lot_qty"):
        out[c] = pd.to_numeric(out[c], errors="coerce").astype(float)
    for c in ("Month", "Year", "visit"):
        out[c] = pd.to_numeric(out[c], errors="coerce").astype("Int64")
    (OUT / "parts").mkdir(parents=True, exist_ok=True)
    out.reset_index(drop=True).to_parquet(OUT / "parts" / f"{country}.parquet")
    w.to_csv(OUT / "parts" / f"{country}_waterfall.csv", index=False)


# ---------------------------------------------------------------------------
# Description, from household purchases alone
# ---------------------------------------------------------------------------
def weighted_median(x, w):
    o = np.argsort(x)
    c = np.cumsum(w[o])
    return x[o][np.searchsorted(c, c[-1] / 2)] if len(x) and c[-1] > 0 else np.nan


def cells(d):
    def one(g):
        x = g["log_uv"].to_numpy(float)
        q = np.quantile(x, [.1, .25, .5, .75, .9])
        w = g["weight"].fillna(0).to_numpy(float)
        return pd.Series({
            "n": len(x), "n_hh": g["i"].nunique(), "n_clusters": g["v"].nunique(),
            "median": q[2], "wmedian": weighted_median(x, w), "mean": x.mean(),
            "sd": x.std(ddof=1) if len(x) > 1 else np.nan, "iqr": q[3] - q[1],
            "p90_p10": q[4] - q[0], "spend": g["exp"].sum(),
            "share_exact": g["iu_source"].eq("exact").mean(),
            "share_conflict": g["kg_conflict"].astype(bool).mean(),
            "hh_spend_pc_median": g["hh_spend_pc"].median(), "qty_median": g["qty"].median()})
    out = d.groupby(KEYS + ["unit"], observed=True).apply(one, include_groups=False).reset_index()
    return out.astype({"n": int, "n_hh": int, "n_clusters": int})


def _slope(d, y, x, absorb):
    """Within-cell slope and its cluster-robust (by v) standard error."""
    d = d[list(dict.fromkeys([y, x, "v", "t", *absorb]))].dropna()
    d = d[np.isfinite(d[y]) & np.isfinite(d[x])]
    g = d.groupby(absorb, observed=True)
    size = g[y].transform("size")
    d = d[size >= 5]
    if len(d) < 100:
        return np.nan, np.nan, len(d)
    g = d.groupby(absorb, observed=True)
    yy, xx = d[y] - g[y].transform("mean"), d[x] - g[x].transform("mean")
    sxx = (xx ** 2).sum()
    if sxx <= 0:
        return np.nan, np.nan, len(d)
    b = (xx * yy).sum() / sxx
    score = (xx * (yy - b * xx)).groupby([d["t"], d["v"]]).sum()
    return b, np.sqrt((score ** 2).sum()) / sxx, len(d)


def gradients(d):
    """How unit value moves with household spending and with purchase size.

    Spending per head leaves out the food's own spending.  Purchase size
    enters the unit value as its denominator, so an error in the quantity
    biases the slope on log quantity down and the slope on log payment up:
    the two are reported as a bracket (`size_q` <= truth <= `size_e`).
    `size_lot` uses the recorded size of the last purchase (EHCVM only),
    whose error enters the unit value the same way.
    """
    d = d.copy()
    own = d.groupby(["country", "t", "i", "food"])["exp"].transform("sum")
    if d["visit"].notna().any():
        n = d.groupby(["country", "t", "i"])["visit"].transform("nunique").clip(lower=1)
        own = own / n
    rest = d["hh_spend_pc"] - own / d["hh_size"]
    d["log_pc"] = np.log(rest.where(rest > 0))
    d["log_q"], d["log_e"] = np.log(d["qty"]), np.log(d["exp"])
    d["log_lot"] = np.log(d["lot_qty"].where(d["lot_qty"] > 0))
    absorb = ["t", "Region", "food"]
    rows = []
    for (c, f), g in d.groupby(["country", "food"], observed=True):
        r = {"country": c, "food": f, "n": len(g)}
        r["spend"], r["spend_se"], r["spend_n"] = _slope(g, "log_uv", "log_pc", absorb)
        r["spend_cluster"], r["spend_cluster_se"], _ = _slope(g, "log_uv", "log_pc", ["t", "v", "food"])
        r["size_q"], r["size_q_se"], _ = _slope(g, "log_uv", "log_q", absorb)
        gam, _, _ = _slope(g, "log_uv", "log_e", absorb)
        r["size_e"] = gam / (1 - gam) if np.isfinite(gam) and gam < 1 else np.nan
        r["size_lot"], r["size_lot_se"], _ = _slope(g, "log_uv", "log_lot", absorb)
        rows.append(r)
    return pd.DataFrame(rows)


def assemble():
    parts = sorted((OUT / "parts").glob("*.parquet"))
    d = pd.concat([pd.read_parquet(p) for p in parts], ignore_index=True)
    d.to_parquet(OUT / "household_lines.parquet")
    w = pd.concat([pd.read_csv(p) for p in sorted((OUT / "parts").glob("*_waterfall.csv"))])
    w.to_csv(OUT / "waterfall.csv", index=False)
    m = d[d["food"].notna() & d["Region"].notna()]
    c = cells(m)
    c.to_parquet(OUT / "cells.parquet")
    n_wave = c.groupby(["country", "t"])
    spread = pd.DataFrame({
        "cells": n_wave.size(), "ge5": n_wave["n"].apply(lambda x: (x >= 5).sum()),
        "ge10": n_wave["n"].apply(lambda x: (x >= 10).sum()),
        "ge30": n_wave["n"].apply(lambda x: (x >= 30).sum())})
    big = c[c["n"] >= 10].groupby(["country", "t"])
    for k in ("sd", "iqr", "p90_p10"):
        spread[f"median_{k}"] = big[k].median()
    spread.reset_index().to_csv(OUT / "spread.csv", index=False)
    g = gradients(m)
    g.to_csv(OUT / "gradients.csv", index=False)
    print(w.pivot_table(index=["country", "t"], columns="step", values="spend_share")
          .reindex(columns=[*STEPS, "kept", "kept_mapped", "all_mapped"]).fillna(0).round(3).to_string())
    print(spread.round(2).to_string())
    print(f"{len(d):,} lines, {len(m):,} with a food and a region, {len(c):,} cells")


if __name__ == "__main__":
    warnings.filterwarnings("ignore")
    names = [a for a in sys.argv[1:] if not a.startswith("-")]
    if not names and "--assemble" not in sys.argv:
        sys.exit(__doc__)
    for name in names:
        print(f"== {name}")
        build(name)
    assemble()
