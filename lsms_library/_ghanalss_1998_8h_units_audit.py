"""Opt-in read-only diagnostic audit for GH #1048: GhanaLSS 1998-99 (GLSS4) Section 8H unit codes.

Investigates the two conflicting unit-code lists printed in the GLSS4
(``1998-99``) Household Questionnaire Section 8H (home production consumed,
``1998-99/Data/SEC8H.DTA``, variable ``s8hq9``):

* **Printed p. 8.15** (PDF p. 72; referenced by Q9 on crop pages 8.11–8.14,
  ``homagrcd`` 1–48): ``Pounds 1 ... Tree 10, Stick 11 ... Bunch 17 ... Box 21,
  Margarine Tin 22, Tubers 23, Fingers 24`` — with two typographical misprints
  (``Minibag 5`` duplicating ``Maxibag 5``, omitting ``4``; ``Gallon 16``
  duplicating ``Beer bottle 16``, omitting ``15``) and omitting ``0`` and ``25``.
* **Printed p. 8.17** (PDF p. 74; referenced by Q9 on meat/poultry/fish/eggs
  page 8.16 and milk/drinks page 8.17, ``homagrcd`` 60–91): ``Pounds 1 ...
  Minibag 4, Maxibag 5 ... Crate 10, Single/Whole 11 ... Gallon 15,
  Beer Bottle 16, Box 17`` — reassigning codes ``10``, ``11``, and ``17`` and
  omitting ``0`` and ``18..25``.

Neither printed Section 8H list includes ``0`` (``None``) or ``25`` (``All``).
Four other documents give ``10=Tree``, ``11=Stick``, ``17=Bunch`` and
``21=Box``, as p. 8.15 does: the GLSS4 Data User's Guide
(``GHA_1998_GLSS_Data_User_Guide_EN.pdf``, PDF pp. 147–148, ``FILE SEC8H.SSD``,
``S8HQ9``), codes ``0..25``; Sections 8C1/8C2/8D (printed pp. 8.5–8.8) and GLSS3
Section 8H (``1991-92/Documentation/pdf/G3QPartB.pdf``, printed pp. 8.11–8.12),
codes ``1..25`` with ``25=All``; and Section 8G (printed p. 8.10), codes
``1..23`` with its own tail, ``23=All``.  The GLSS4 Interviewer's Instruction
Manual (printed p. 48 / PDF p. 49) directs enumerators to use ``ALL`` for
single-counted items.

What the numbers here are:

* Counts by code, page and item are of **raw** ``SEC8H.DTA`` records and of
  positive visit quantities in them.  The builder
  (``1998-99/_/food_acquired.py``) then drops rows without a unit, merges items
  that share a label, and renames; only ``rows_moved`` in a scenario counts
  served ``food_acquired`` rows.
* Kilogram, ``kgvalue``/``kgprice`` and nutrition figures in the scenarios are
  **proxies** (see :func:`simulate_counterfactual_scenarios`), not what
  ``food_quantities``, ``food_prices`` or ``nutrition`` would serve.  Only the
  ``unitvalue`` and ``unitprice`` row counts come from the library's transform.
* A remap that moves no rows shows the two readings cannot be told apart in
  this file.  It does not show which list an enumerator had in hand.

This module is read-only and is NOT imported by any ``lsms_library`` production
module, ``_BUILD_TRANSFORMS`` transform, or country/wave builder.

Ledger: ``.coder/ledger/1048-ghanalss-1998-8h-units.md``.
"""
from __future__ import annotations

import importlib.util
import struct
import warnings
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from . import local_tools, transformations as T
from .paths import countries_root

COUNTRY: str = "GhanaLSS"
WAVE: str = "1998-99"
#: ``homagrcd`` item codes printed on pp. 8.11–8.14 and on pp. 8.16–8.17.
CROP_PAGE_CODES: frozenset[int] = frozenset(range(1, 49))
ANIMAL_DRINK_PAGE_CODES: frozenset[int] = frozenset({*range(60, 72), 90, 91})

#: Codes whose printed meaning directly conflicts between GLSS4 p. 8.15 and p. 8.17.
CONFLICTING_CODES: tuple[int, ...] = (10, 11, 17)

#: Codes affected by the two typographical misprints on GLSS4 p. 8.15
#: (``Minibag 5`` / ``Maxibag 5`` omitting ``4``; ``Gallon 16`` / ``Beer bottle 16``
#: omitting ``15``).
P815_MISPRINT_CODES: tuple[int, ...] = (4, 5, 15, 16)

#: Country-axis ``j`` labels corresponding to Section 8H pp. 8.16–8.17
#: (``homagrcd`` 60–71, 90–91: Meat, Poultry, Fish, Eggs, Milk, Drinks).
P816_817_COUNTRY_ITEMS: frozenset[str] = frozenset({
    "Chicken",
    "Other Poultry",
    "Other Meat",
    "Beef",
    "Mutton",
    "Goat",
    "Pork",
    "Fish (fresh and frozen)",
    "Egg",
    "Milk (fresh)",
    "Other Alcoholic Beverages",
    "Other Beverages",
})

#: Verbatim unit code table printed on GLSS4 Household Questionnaire p. 8.15
#: (PDF p. 72; referenced by pp. 8.11–8.14).  Codes 5 and 16 are each printed
#: twice as misprints; codes 0, 4, 15, and 25 are absent.
GLSS4_P815_UNITS: dict[int, str] = {
    1: "Pounds",
    2: "Kilogram",
    3: "Ton",
    5: "Minibag / Maxibag (misprint: both 5)",
    6: "Sheet",
    7: "Basket",
    8: "Bowl",
    9: "American tin",
    10: "Tree",
    11: "Stick",
    12: "Bundle",
    13: "Barrel",
    14: "Liter",
    16: "Gallon / Beer bottle (misprint: both 16)",
    17: "Bunch",
    18: "Nut",
    19: "Fruit",
    20: "Log",
    21: "Box",
    22: "Margarine Tin",
    23: "Tubers",
    24: "Fingers",
}

#: Verbatim unit code table printed on GLSS4 Household Questionnaire p. 8.17
#: (PDF p. 74; referenced by pp. 8.16–8.17).  Codes 0 and 18–25 are absent.
GLSS4_P817_UNITS: dict[int, str] = {
    1: "Pounds",
    2: "Kilogram",
    3: "Ton",
    4: "Minibag",
    5: "Maxibag",
    6: "Sheet",
    7: "Basket",
    8: "Bowl",
    9: "American tin",
    10: "Crate",
    11: "Single/Whole",
    12: "Bundle",
    13: "Barrel",
    14: "Litre",
    15: "Gallon",
    16: "Beer Bottle",
    17: "Box",
}

#: Verbatim unit code table printed in GLSS4 Data User's Guide
#: (``GHA_1998_GLSS_Data_User_Guide_EN.pdf``, PDF pp. 147–148, ``FILE SEC8H.SSD``,
#: ``S8HQ9``).  Matches Sections 8C1/8C2/8D (1–25) plus ``00 None``.
GLSS4_DUG_8H_UNITS: dict[int, str] = {
    0: "None",
    1: "Pounds",
    2: "Kilogram",
    3: "Ton",
    4: "Mini bag",
    5: "Maxi bag",
    6: "Sheet",
    7: "Basket",
    8: "Bowl",
    9: "American tin",
    10: "Tree",
    11: "Stick",
    12: "Bundle",
    13: "Barrel",
    14: "Litter",
    15: "Gallon",
    16: "Beer bottle",
    17: "Bunch",
    18: "Nut",
    19: "Fruits",
    20: "Log",
    21: "Box",
    22: "Margarine tin",
    23: "Tubers",
    24: "Fingers",
    25: "All",
}

#: Verbatim unit code table printed on GLSS4 Household Questionnaire Section 8G
#: p. 8.10 (PDF p. 67): matches 1–22, drops Tubers/Fingers, assigns 23=All.
GLSS4_8G_UNITS: dict[int, str] = {
    1: "Pounds",
    2: "Kilogram",
    3: "Ton",
    4: "Minibag",
    5: "Maxibag",
    6: "Sheet",
    7: "Basket",
    8: "Bowl",
    9: "American Tin",
    10: "Tree",
    11: "Stick",
    12: "Bundle",
    13: "Barrel",
    14: "Liter",
    15: "Gallon",
    16: "Beer Bottle",
    17: "Bunch",
    18: "Nut",
    19: "Fruit",
    20: "Log",
    21: "Box",
    22: "Margarine Tin",
    23: "All",
}

#: Verbatim unit code table printed on GLSS3 (1991-92) Household Questionnaire
#: Part B Section 8H pp. 8.11–8.12 (``G3QPartB.pdf`` PDF pp. 11–12; identical
#: across crops and meat/poultry/fish/drinks).
GLSS3_8H_UNITS: dict[int, str] = {
    1: "Pounds",
    2: "Kilogram",
    3: "Ton",
    4: "Minibag",
    5: "Maxibag",
    6: "Sheet",
    7: "Basket",
    8: "Bowl",
    9: "American tin",
    10: "Tree",
    11: "Stick",
    12: "Bundle",
    13: "Barrel",
    14: "Liter",
    15: "Gallon",
    16: "Beer bottle",
    17: "Bunch",
    18: "Nut",
    19: "Fruit",
    20: "Log",
    21: "Box",
    22: "Margarine Tin",
    23: "Tubers",
    24: "Fingers",
    25: "All",
}

#: Default counterfactual scenarios for GH #1048 impact simulation.
#: Each entry is ``(scenario_name, u_remap_dict, only_items_set_or_None)``.
DEFAULT_COUNTERFACTUAL_SCENARIOS: tuple[tuple[str, dict[str, str], frozenset[str] | None], ...] = (
    ("baseline", {}, None),
    ("p817_page_scoped", {"Tree": "Crate", "Stick": "Single", "Bunch": "Box"}, P816_817_COUNTRY_ITEMS),
    ("code_11_only_single", {"Stick": "Single"}, None),
    ("code_17_only_box", {"Bunch": "Box"}, None),
    ("p817_all_8h", {"Tree": "Crate", "Stick": "Single", "Bunch": "Box"}, None),
)


def _page_group(item_code: float) -> str:
    """The pages an item code is printed on; ``not_printed`` if on neither set."""
    if item_code in CROP_PAGE_CODES:
        return "p8.11-8.15"
    if item_code in ANIMAL_DRINK_PAGE_CODES:
        return "p8.16-8.17"
    return "not_printed"


def _norm_unit_text(text: str | None) -> str:
    """Normalize a unit label for documentary-equivalence comparison."""
    if not text:
        return ""
    s = str(text).strip().lower()
    # Collapse trivial spelling/plural variants so semantic conflicts stand out.
    aliases = {
        "pounds": "pound",
        "pound": "pound",
        "kilogram": "kilogram",
        "kg": "kilogram",
        "ton": "ton",
        "tonne": "ton",
        "minibag": "mini bag",
        "mini bag": "mini bag",
        "maxibag": "maxi bag",
        "maxi bag": "maxi bag",
        "liter": "liter",
        "litre": "liter",
        "litter": "liter",
        "fruit": "fruit",
        "fruits": "fruit",
        "tubers": "tuber",
        "tuber": "tuber",
        "fingers": "finger",
        "finger": "finger",
        "margarin tin": "margarine tin",
        "margarine tin": "margarine tin",
        "single/whole": "single",
        "single": "single",
        "singles": "single",
    }
    return aliases.get(s, s)


def load_ghanalss_unit_maps() -> dict[str, dict[Any, str]]:
    """Load the wave and country unit-mapping tables via sanctioned org readers."""
    gh = countries_root() / COUNTRY
    u_country = local_tools.df_from_orgfile(
        str(gh / "_" / "unit_labels.org"), name="unit_label"
    ).dropna()
    country_unit_labels = {
        str(u).strip(): str(lbl).strip()
        for u, lbl in zip(u_country["u"], u_country["Preferred Label"])
    }

    u91 = local_tools.df_from_orgfile(
        str(gh / "1991-92" / "_" / "categorical_mapping.org"),
        name="units",
        encoding="ISO-8859-1",
    )
    glss3_units = {
        int(c): str(lbl).strip()
        for c, lbl in zip(pd.to_numeric(u91["Code"], errors="coerce"), u91["Label"])
        if pd.notna(c)
    }

    u98 = local_tools.df_from_orgfile(
        str(gh / "1998-99" / "_" / "categorical_mapping.org"),
        name="s8hq9",
        encoding="ISO-8859-1",
    )
    glss4_units = {
        int(c): str(lbl).strip()
        for c, lbl in zip(pd.to_numeric(u98["Code"], errors="coerce"), u98["Label"])
        if pd.notna(c)
    }

    hm98 = local_tools.df_from_orgfile(
        str(gh / "1998-99" / "_" / "categorical_mapping.org"),
        name="homagrcd",
        encoding="ISO-8859-1",
    )
    glss4_items = {
        int(c): str(lbl).strip()
        for c, lbl in zip(pd.to_numeric(hm98["Code"], errors="coerce"), hm98["Label"])
        if pd.notna(c)
    }

    # Global u.org API-time relabel (e.g. Kilogram -> Kg), resolved via
    # country._categorical_key_column (never positional column guessing).
    from . import country as country_mod

    global_u_path = countries_root().parent / "categorical_mapping" / "u.org"
    global_u: dict[str, str] = {}
    if global_u_path.exists():
        gu = local_tools.df_from_orgfile(str(global_u_path), name="u")
        key_col = country_mod._categorical_key_column(gu)
        if key_col and "Preferred Label" in gu.columns:
            global_u = {
                str(u).strip(): str(lbl).strip()
                for u, lbl in zip(gu[key_col], gu["Preferred Label"])
                if pd.notna(u) and pd.notna(lbl)
            }

    return {
        "country_unit_labels": country_unit_labels,
        "glss3_units": glss3_units,
        "glss4_units": glss4_units,
        "glss4_items": glss4_items,
        "global_u": global_u,
    }


def parse_stata_105_header(raw_bytes: bytes) -> dict[str, Any]:
    """Pure-Python parser for Stata 5 (format 105) binary header and value-label tail.

    Uses pure-Python ``struct`` decoding (no external Stata readers)
    while verifying variable labels, value-label names (``lbllist``), and the
    remaining byte length of the value-label section after the observation block.
    """
    if len(raw_bytes) < 60:
        raise ValueError(f"Stata buffer too short ({len(raw_bytes)} bytes)")
    ds_format = raw_bytes[0]
    bo = ">" if raw_bytes[1] == 1 else "<"
    nvar = struct.unpack(bo + "H", raw_bytes[4:6])[0]
    nobs = struct.unpack(bo + "I", raw_bytes[6:10])[0]
    if ds_format != 105:
        return {
            "ds_format": int(ds_format),
            "byteorder": bo,
            "nvar": int(nvar),
            "nobs": int(nobs),
            "varlist": [],
            "nonempty_lbllist": [],
            "varlabels": {},
            "value_label_tail_bytes": None,
        }

    pos = 60
    typlist = raw_bytes[pos : pos + nvar]
    pos += nvar
    varlist = [
        raw_bytes[pos + i * 9 : pos + (i + 1) * 9].split(b"\x00")[0].decode("latin1")
        for i in range(nvar)
    ]
    pos += nvar * 9
    pos += 2 * (nvar + 1)  # srtlist
    pos += nvar * 12       # fmtlist
    lbllist = [
        raw_bytes[pos + i * 9 : pos + (i + 1) * 9].split(b"\x00")[0].decode("latin1")
        for i in range(nvar)
    ]
    pos += nvar * 9
    varlabels = [
        raw_bytes[pos + i * 32 : pos + (i + 1) * 32].split(b"\x00")[0].decode("latin1")
        for i in range(nvar)
    ]
    pos += nvar * 32

    while pos < len(raw_bytes) and raw_bytes[pos] != 0:
        explen = struct.unpack(bo + "H", raw_bytes[pos + 1 : pos + 3])[0]
        pos += 3 + explen
    pos += 3  # expansion-field terminator

    def _type_size(t: int) -> int:
        if t == 98:
            return 1
        if t == 105:
            return 2
        if t in (108, 102):
            return 4
        if t == 100:
            return 8
        return t - 127

    row_width = sum(_type_size(t) for t in typlist)
    pos += nobs * row_width
    tail_bytes = len(raw_bytes) - pos
    if tail_bytes < 0:
        raise ValueError(f"Stata buffer ends {-tail_bytes} bytes before its last observation")
    return {
        "ds_format": int(ds_format),
        "byteorder": bo,
        "nvar": int(nvar),
        "nobs": int(nobs),
        "varlist": varlist,
        "nonempty_lbllist": [lbl for lbl in lbllist if lbl],
        "varlabels": dict(zip(varlist, varlabels)),
        "value_label_tail_bytes": int(tail_bytes),
    }


def inspect_stata_value_labels(rel_path: str) -> dict[str, Any]:
    """Inspect a DVC-tracked Stata file's header via sanctioned L1 cache resolution."""
    target = countries_root() / rel_path
    local_tools._ensure_dvc_pulled(target)
    blob = local_tools._dvc_cache_path(target)
    if blob is None or not blob.exists():
        raise FileNotFoundError(f"L1 blob not available for {rel_path}")
    info = parse_stata_105_header(blob.read_bytes())
    info["rel_path"] = rel_path
    return info


def extract_dta_unit_labels_via_get_dataframe(
    rel_path: str,
    unit_col: str,
) -> dict[int, str]:
    """Recover embedded Stata value labels using ``get_dataframe`` only.

    A numeric code carries an embedded value label iff its
    ``convert_categoricals=True`` string differs from its numeric code.  A label
    that itself reads as a number is ignored; the binary header check
    (:func:`inspect_stata_value_labels`) does not have that gap.
    """
    target = str(countries_root() / rel_path)
    raw = local_tools.get_dataframe(target, convert_categoricals=False)
    cat = local_tools.get_dataframe(target, convert_categoricals=True)
    codes = pd.to_numeric(raw[unit_col], errors="coerce")
    labels = cat[unit_col].astype("string")
    valid = codes.notna() & labels.notna()
    out: dict[int, str] = {}
    for c, lbl in zip(codes[valid], labels[valid]):
        c_int = int(c)
        if c_int in out:
            continue
        s = str(lbl).strip()
        try:
            float(s)
        except ValueError:
            out[c_int] = s
    return dict(sorted(out.items()))


def build_code_list_crosswalk(
    *,
    dta_labels_1998: Mapping[int, str] | None = None,
    glss3_org_units: Mapping[int, str] | None = None,
    glss4_org_units: Mapping[int, str] | None = None,
    country_unit_labels: Mapping[str, str] | None = None,
    global_u_map: Mapping[str, str] | None = None,
    glss5_dta_labels: Mapping[int, str] | None = None,
    max_code: int | None = None,
) -> pd.DataFrame:
    """Build the complete code-by-code crosswalk across GLSS4 lists, .dta, and org tables.

    Compares codes ``0..max_code`` across:
    (a) GLSS4 questionnaire p. 8.15 (crops),
    (b) GLSS4 questionnaire p. 8.17 (meat/poultry/fish/eggs/milk/drinks),
    (c) GLSS4 Data User's Guide ``FILE SEC8H.SSD`` (``S8HQ9``),
    (d) embedded Stata ``SEC8H.DTA`` value labels,
    (e) GLSS3 (``1991-92``) ``units`` org table,
    (f) GLSS4 (``1998-99``) ``s8hq9`` org table and the canonical ``u`` it maps to
        after ``GhanaLSS/_/unit_labels.org`` (plus global ``u.org``), and
    (g) GLSS5 (``2005-06``) embedded ``sec8h.dta`` value labels at the same numeric code.
    """
    if (
        glss3_org_units is None
        or glss4_org_units is None
        or country_unit_labels is None
        or global_u_map is None
    ):
        maps = load_ghanalss_unit_maps()
        glss3_org_units = maps["glss3_units"] if glss3_org_units is None else glss3_org_units
        glss4_org_units = maps["glss4_units"] if glss4_org_units is None else glss4_org_units
        country_unit_labels = (
            maps["country_unit_labels"] if country_unit_labels is None else country_unit_labels
        )
        global_u_map = maps["global_u"] if global_u_map is None else global_u_map

    dta98 = dict(dta_labels_1998) if dta_labels_1998 is not None else {}
    dta05 = dict(glss5_dta_labels) if glss5_dta_labels is not None else {}

    all_codes = (
        set(GLSS4_P815_UNITS)
        | set(GLSS4_P817_UNITS)
        | set(GLSS4_DUG_8H_UNITS)
        | set(dta98)
        | set(glss3_org_units)
        | set(glss4_org_units)
    )
    hi = max(all_codes) if max_code is None else max(max_code, max(all_codes))

    rows = []
    for code in range(0, hi + 1):
        p815 = GLSS4_P815_UNITS.get(code, "")
        p817 = GLSS4_P817_UNITS.get(code, "")
        dug = GLSS4_DUG_8H_UNITS.get(code, "")
        dta_lbl = dta98.get(code, "")
        g3_lbl = glss3_org_units.get(code, "")
        g4_lbl = glss4_org_units.get(code, "")
        pref = country_unit_labels.get(g4_lbl, g4_lbl) if g4_lbl else ""
        served = global_u_map.get(pref, pref) if pref else ""
        g5_lbl = dta05.get(code, "")

        is_misprint = code in P815_MISPRINT_CODES
        is_conflict = bool(
            p815
            and p817
            and not is_misprint
            and _norm_unit_text(p815) != _norm_unit_text(p817)
        )
        if is_conflict:
            kind = "code_meaning_conflict"
        elif is_misprint:
            kind = "p815_misprint"
        elif not p815 and not p817:
            kind = "omitted_on_both_8h_lists"
        elif p815 and not p817:
            kind = "omitted_on_p817"
        elif not p815 and p817:
            kind = "omitted_on_p815"
        elif p815 != p817 or _norm_unit_text(p815) != _norm_unit_text(dug):
            kind = "spelling_only"
        else:
            kind = "agree"

        any_div = kind not in ("agree", "spelling_only")
        rows.append({
            "code": code,
            "p815_label": p815,
            "p817_label": p817,
            "dug_8h_label": dug,
            "dta_1998_value_label": dta_lbl,
            "glss3_1991_org_label": g3_lbl,
            "glss4_1998_org_label": g4_lbl,
            "unit_labels_preferred": pref,
            "served_canonical_u": served,
            "glss5_2005_dta_label_at_code": g5_lbl,
            "p815_vs_p817_conflict": is_conflict,
            "p815_misprint": is_misprint,
            "divergence_kind": kind,
            "any_divergence": any_div,
        })
    return pd.DataFrame(rows)


def _prepare_sec8h(raw_sec8h: pd.DataFrame) -> pd.DataFrame:
    """Validate and annotate a raw Section 8H frame without mutating or retaining HH IDs."""
    required = {"homagrcd", "s8hq1", "s8hq9", "s8hq10", *(f"s8hq{v}" for v in range(3, 9))}
    missing = required - set(raw_sec8h.columns)
    if missing:
        raise ValueError(f"SEC8H frame missing required columns: {sorted(missing)}")

    work = pd.DataFrame(index=raw_sec8h.index)
    work["homagrcd"] = pd.to_numeric(raw_sec8h["homagrcd"], errors="coerce")
    work["s8hq1"] = pd.to_numeric(raw_sec8h["s8hq1"], errors="coerce")
    work["s8hq9"] = pd.to_numeric(raw_sec8h["s8hq9"], errors="coerce")
    work["price"] = pd.to_numeric(raw_sec8h["s8hq10"], errors="coerce")
    work["price"] = work["price"].where(work["price"] > 0.0, np.nan)

    vmat = np.column_stack([
        pd.to_numeric(raw_sec8h[f"s8hq{v}"], errors="coerce").to_numpy(dtype=float)
        for v in range(3, 9)
    ])
    pos = np.isfinite(vmat) & (vmat > 0.0)
    work["pos_visits"] = pos.sum(axis=1).astype(int)
    work["tot_qty"] = np.where(pos, vmat, 0.0).sum(axis=1)
    work["tot_val"] = np.where(work["price"].notna(), work["tot_qty"] * work["price"], 0.0)
    work["is_consumer_pos"] = (work["s8hq1"] == 1) & (work["pos_visits"] > 0)
    work["page_group"] = work["homagrcd"].map(_page_group)
    return work


def summarize_sec8h_by_page_and_unit(
    raw_sec8h: pd.DataFrame,
    *,
    glss4_org_units: Mapping[int, str] | None = None,
) -> pd.DataFrame:
    """Cross-tabulate raw Section 8H counts by (s8hq9, page_group).

    ``positive_visits_*`` counts positive visit quantities of consuming
    households in the raw file, before the builder's reductions.  They are not
    served row counts.
    """
    work = _prepare_sec8h(raw_sec8h)
    u_map = dict(glss4_org_units) if glss4_org_units is not None else GLSS4_DUG_8H_UNITS

    codes = sorted(int(c) for c in work["s8hq9"].dropna().unique())
    code_keys: list[int | Any] = [*codes, pd.NA] if work["s8hq9"].isna().any() else list(codes)

    rows = []
    for ck in code_keys:
        m = work["s8hq9"].isna() if pd.isna(ck) else (work["s8hq9"] == ck)
        sub = work.loc[m]
        c_sub = sub.loc[sub["is_consumer_pos"]]
        p15 = sub["page_group"] == "p8.11-8.15"
        p17 = sub["page_group"] == "p8.16-8.17"
        cp15 = c_sub["page_group"] == "p8.11-8.15"
        cp17 = c_sub["page_group"] == "p8.16-8.17"
        c_int = None if pd.isna(ck) else int(ck)
        rows.append({
            "unit_code": pd.NA if c_int is None else c_int,
            "current_org_label": "" if c_int is None else u_map.get(c_int, ""),
            "p815_label": "" if c_int is None else GLSS4_P815_UNITS.get(c_int, ""),
            "p817_label": "" if c_int is None else GLSS4_P817_UNITS.get(c_int, ""),
            "raw_total": int(len(sub)),
            "raw_p811_815": int(p15.sum()),
            "raw_p816_817": int(p17.sum()),
            "consumer_recs_total": int(len(c_sub)),
            "consumer_recs_p811_815": int(cp15.sum()),
            "consumer_recs_p816_817": int(cp17.sum()),
            "positive_visits_total": int(c_sub["pos_visits"].sum()),
            "positive_visits_p811_815": int(c_sub.loc[cp15, "pos_visits"].sum()),
            "positive_visits_p816_817": int(c_sub.loc[cp17, "pos_visits"].sum()),
        })
    out = pd.DataFrame(rows)
    out["unit_code"] = pd.array(out["unit_code"], dtype="Int64")
    return out


def discriminate_unit_value_candidate(
    target_median_price: float,
    peer_unit_medians: Mapping[str, float],
    *,
    single_unit_keys: Sequence[str] = ("Single", "All", "Fruits", "Fingers", "Log"),
    crate_multiplier_band: tuple[float, float] = (15.0, 45.0),
    single_multiplier_band: tuple[float, float] = (0.5, 2.0),
) -> dict[str, Any]:
    """Compare an observed unit median price against same-item peer unit medians.

    Discriminates whether a target unit prices like a single item (ratio ~1x to
    count peers), a crate (~30x a single item, band [15x, 45x]), or a multi-unit
    bundle/bunch relative to finger/single peers.  The bands are rules of thumb;
    a ratio between two of them is ``indeterminate``.  The peer is the first of
    ``single_unit_keys`` with a price, and ``All`` or ``Log`` need not be one item.
    """
    if not np.isfinite(target_median_price) or target_median_price <= 0.0:
        return {
            "count_peer_unit": "",
            "count_peer_median": np.nan,
            "ratio_to_count_peer": np.nan,
            "price_regime": "unpriced",
        }

    chosen_peer = ""
    chosen_med = np.nan
    for key in single_unit_keys:
        val = peer_unit_medians.get(key)
        if val is not None and np.isfinite(val) and val > 0.0:
            chosen_peer = key
            chosen_med = float(val)
            break

    if not chosen_peer:
        return {
            "count_peer_unit": "",
            "count_peer_median": np.nan,
            "ratio_to_count_peer": np.nan,
            "price_regime": "no_count_peer",
        }

    ratio = float(target_median_price) / chosen_med
    if single_multiplier_band[0] <= ratio <= single_multiplier_band[1]:
        regime = "single_item_scale"
    elif crate_multiplier_band[0] <= ratio <= crate_multiplier_band[1]:
        regime = "crate_or_bunch_scale"
    elif ratio > crate_multiplier_band[1]:
        regime = "bulk_container_scale"
    elif ratio < single_multiplier_band[0]:
        regime = "sub_unit_scale"
    else:
        regime = "indeterminate"

    return {
        "count_peer_unit": chosen_peer,
        "count_peer_median": chosen_med,
        "ratio_to_count_peer": ratio,
        "price_regime": regime,
    }


def audit_conflicting_codes_unit_values(
    raw_sec8h: pd.DataFrame,
    *,
    codes: Sequence[int] = (10, 11, 17, 4, 5, 15, 16, 21),
    item_labels: Mapping[int, str] | None = None,
    unit_labels: Mapping[int, str] | None = None,
) -> pd.DataFrame:
    """Per-(unit_code, item) record counts, quantities, farmgate values, and peer price ratios.

    Raw-file figures: includes records with no positive visit (e.g. the lone
    code-10 record and the 2 code-17 Chicken records).  ``positive_visits`` is not
    a served row count.  ``median_price`` falls back to all records where no
    consuming household has a price; ``n_priced_consumer`` is 0 there.
    """
    work = _prepare_sec8h(raw_sec8h)
    imap = dict(item_labels) if item_labels is not None else {}
    umap = dict(unit_labels) if unit_labels is not None else GLSS4_DUG_8H_UNITS

    # Precompute same-wave per-(item, unit_code) consumer positive-visit medians
    cons = work.loc[work["is_consumer_pos"]]
    peer_medians: dict[int, dict[str, float]] = {}
    for (ic, uc), grp in cons.groupby(["homagrcd", "s8hq9"]):
        if pd.isna(ic) or pd.isna(uc):
            continue
        priced = grp["price"].dropna()
        if priced.empty:
            continue
        u_lbl = umap.get(int(uc), str(int(uc)))
        peer_medians.setdefault(int(ic), {})[u_lbl] = float(priced.median())

    rows = []
    for code in codes:
        sub_all = work.loc[work["s8hq9"] == code]
        if sub_all.empty:
            continue
        for ic, grp_all in sub_all.groupby("homagrcd"):
            if pd.isna(ic):
                continue
            ic_int = int(ic)
            grp_c = grp_all.loc[grp_all["is_consumer_pos"]]
            priced_c = grp_c["price"].dropna()
            priced_all = grp_all["price"].dropna()
            med_p = float(priced_c.median()) if len(priced_c) else (
                float(priced_all.median()) if len(priced_all) else np.nan
            )
            p25_p = float(priced_c.quantile(0.25)) if len(priced_c) else np.nan
            p75_p = float(priced_c.quantile(0.75)) if len(priced_c) else np.nan

            cur_u = umap.get(code, str(code))
            peers = {k: v for k, v in peer_medians.get(ic_int, {}).items() if k != cur_u}
            disc = discriminate_unit_value_candidate(med_p, peers)

            # Also compute direct comparison ratios for misprint/conflict pairs
            # using case-insensitive label keys (e.g. 'Beer bottle' vs 'Beer Bottle').
            peers_low = {k.strip().lower(): v for k, v in peers.items()}
            finger_med = peers_low.get("fingers", np.nan)
            ratio_to_fingers = (
                med_p / finger_med
                if (np.isfinite(med_p) and np.isfinite(finger_med) and finger_med > 0)
                else np.nan
            )
            beer_med = peers_low.get("beer bottle", np.nan)
            ratio_to_beer_bottle = (
                med_p / beer_med
                if (np.isfinite(med_p) and np.isfinite(beer_med) and beer_med > 0)
                else np.nan
            )
            minibag_med = peers_low.get("mini bag", peers_low.get("minibag", np.nan))
            ratio_to_minibag = (
                med_p / minibag_med
                if (np.isfinite(med_p) and np.isfinite(minibag_med) and minibag_med > 0)
                else np.nan
            )

            rows.append({
                "unit_code": int(code),
                "current_org_label": cur_u,
                "p815_label": GLSS4_P815_UNITS.get(code, ""),
                "p817_label": GLSS4_P817_UNITS.get(code, ""),
                "page_group": _page_group(ic_int),
                "item_code": ic_int,
                "item_name": imap.get(ic_int, str(ic_int)),
                "raw_records": int(len(grp_all)),
                "consumer_records": int(len(grp_c)),
                "positive_visits": int(grp_c["pos_visits"].sum()),
                "total_quantity": float(grp_c["tot_qty"].sum()),
                "total_farmgate_value": float(grp_c["tot_val"].sum()),
                "n_priced_consumer": int(len(priced_c)),
                "median_price": med_p,
                "p25_price": p25_p,
                "p75_price": p75_p,
                "count_peer_unit": disc["count_peer_unit"],
                "count_peer_median": disc["count_peer_median"],
                "ratio_to_count_peer": disc["ratio_to_count_peer"],
                "ratio_to_fingers": ratio_to_fingers,
                "ratio_to_beer_bottle": ratio_to_beer_bottle,
                "ratio_to_minibag": ratio_to_minibag,
                "price_regime": disc["price_regime"],
            })

    cols = [
        "unit_code", "current_org_label", "p815_label", "p817_label",
        "page_group", "item_code", "item_name", "raw_records",
        "consumer_records", "positive_visits", "total_quantity",
        "total_farmgate_value", "n_priced_consumer", "median_price",
        "p25_price", "p75_price", "count_peer_unit", "count_peer_median",
        "ratio_to_count_peer", "ratio_to_fingers", "ratio_to_beer_bottle",
        "ratio_to_minibag", "price_regime",
    ]
    if not rows:
        return pd.DataFrame(columns=cols)
    out = pd.DataFrame(rows, columns=cols)
    return out.sort_values(
        ["unit_code", "page_group", "positive_visits", "raw_records"],
        ascending=[True, True, False, False],
    ).reset_index(drop=True)


def apply_1998_unit_remap(
    food_acquired: pd.DataFrame,
    unit_remap: Mapping[str, str],
    *,
    wave: str = WAVE,
    only_items: frozenset[str] | set[str] | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """In-memory counterfactual relabel of ``1998-99`` ``s='produced'`` ``u`` values.

    Never mutates ``food_acquired``.  Checks Trap 9 uniqueness on the index and
    verifies ``Expenditure`` invariance.
    """
    idx_df = food_acquired.index.to_frame(index=False)
    for req in ("t", "j", "u", "s"):
        if req not in idx_df.columns:
            raise ValueError(f"food_acquired index missing required level {req!r}")

    t_mask = idx_df["t"].astype(str) == str(wave)
    exp_col = pd.to_numeric(food_acquired["Expenditure"], errors="coerce")
    exp_before = float(exp_col.loc[t_mask.to_numpy()].sum())
    rows_wave_before = int(t_mask.sum())
    dup_before = int(food_acquired.index.duplicated(keep=False).sum())

    if not unit_remap:
        out = food_acquired.copy()
        out.attrs = dict(food_acquired.attrs)
        return out, {
            "rows_moved": 0,
            "duplicate_index_rows": dup_before,
            "rows_total_before": int(len(food_acquired)),
            "rows_total_after": int(len(out)),
            "rows_wave_before": rows_wave_before,
            "rows_wave_after": rows_wave_before,
            "exp_wave_before": exp_before,
            "exp_wave_after": exp_before,
        }

    mask = t_mask & (idx_df["s"].astype(str) == "produced") & idx_df["u"].astype(str).isin(unit_remap)
    if only_items is not None:
        mask = mask & idx_df["j"].astype(str).isin(only_items)

    rows_moved = int(mask.sum())
    out = food_acquired.copy()
    if rows_moved > 0:
        idx_df.loc[mask, "u"] = idx_df.loc[mask, "u"].astype(str).map(
            lambda x: unit_remap.get(x, x)
        )
        out.index = pd.MultiIndex.from_frame(idx_df)

    dup_rows = int(out.index.duplicated(keep=False).sum())
    out.attrs = dict(food_acquired.attrs)
    exp_after = float(
        pd.to_numeric(out["Expenditure"], errors="coerce").loc[t_mask.to_numpy()].sum()
    )
    return out, {
        "rows_moved": rows_moved,
        "duplicate_index_rows": dup_rows,
        "rows_total_before": int(len(food_acquired)),
        "rows_total_after": int(len(out)),
        "rows_wave_before": rows_wave_before,
        "rows_wave_after": int((out.index.get_level_values("t").astype(str) == str(wave)).sum()),
        "exp_wave_before": exp_before,
        "exp_wave_after": exp_after,
    }


def _load_ghanalss_nutrition_tables() -> tuple[pd.DataFrame, pd.DataFrame, dict[str, str], frozenset[str]]:
    """Load WAFCT + food-code lookup from ``GhanaLSS/_/nutrition.py`` without building."""
    nut_path = countries_root() / COUNTRY / "_" / "nutrition.py"
    spec = importlib.util.spec_from_file_location("_gh1048_gh_nut_readonly", nut_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    root = countries_root()
    fct = mod._load_fct(root)
    by_wave, by_label = mod._load_food_codes(root)
    non_phys = frozenset(mod.NON_PHYSICAL_UNITS)
    return fct, by_wave, by_label, non_phys


def _apply_no_kg_mask_to_kgf(
    kgf_raw: pd.DataFrame,
    no_kg: Sequence[tuple[str, str | None]] | None,
) -> pd.DataFrame:
    """Apply ``no_kg`` cell refusals to an unmasked ``food_kg_factors`` frame.

    Matches ``transformations.food_kg_factors(no_kg=...)`` semantics: declared
    cells still enter the estimators as evidence, and only inferred rungs
    (anything outside ``{'survey_kg', 'metric', 'none'}``) are refused to
    ``'none'`` / ``NaN``.
    """
    if not no_kg:
        return kgf_raw
    j_low = kgf_raw.index.get_level_values("j").astype(str).str.strip().str.lower()
    u_low = kgf_raw.index.get_level_values("u").astype(str).str.strip().str.lower()
    mask = np.zeros(len(kgf_raw), dtype=bool)
    for item, unit in no_kg:
        m = j_low == str(item).strip().lower()
        if unit is not None:
            m = m & (u_low == str(unit).strip().lower())
        mask |= np.asarray(m, dtype=bool)
    inferred = ~np.asarray(
        kgf_raw["KgFactorSource"].isin(["survey_kg", "metric", "none"]),
        dtype=bool,
    )
    refused = mask & inferred
    out = kgf_raw.copy()
    out.loc[refused, "kg_per_unit"] = np.nan
    out.loc[refused, "KgFactorSource"] = "none"
    counts = out["KgFactorSource"].value_counts().to_dict()
    out.attrs = dict(kgf_raw.attrs)
    out.attrs["kg_factor_sources"] = {
        k: int(counts.get(k, 0)) for k in kgf_raw.attrs["kg_factor_sources"]
    }
    out.attrs["kg_factor_declared_none"] = {
        "rows_matched": int(mask.sum()),
        "rows_refused": int(refused.sum()),
    }
    return out


def _derive_metrics_from_kgf(
    fa_s: pd.DataFrame,
    kgf_raw: pd.DataFrame,
    kgf_nk: pd.DataFrame,
    *,
    include_nutrition: bool,
    nutrition_tables: tuple[pd.DataFrame, pd.DataFrame, Mapping[str, str], frozenset[str]] | None,
) -> dict[str, Any]:
    """Proxy kilograms, price group counts and nutrition from one ``kgf`` pass.

    Kilograms are ``Quantity * kg_per_unit`` where positive, summed; the
    library's survey-kg precedence, native-unit carry, dropped-price rules and
    metadata are not reproduced.  ``kgvalue``/``kgprice`` count groups with a
    positive value.  ``unitvalue``/``unitprice`` call the real transform, on a
    frame without its ``Value`` rows.

    The nutrition figures fit the kg factors before removing non-physical units;
    ``GhanaLSS/_/nutrition.py`` removes them first.  ``nut_*`` also ignores
    ``no_kg_factor.yml``, as that builder did before GH #1072; ``nut_nk_*``
    applies it, as the builder does now.
    """
    qty = pd.to_numeric(fa_s["Quantity"], errors="coerce").to_numpy(dtype=float)
    exp = pd.to_numeric(fa_s["Expenditure"], errors="coerce").to_numpy(dtype=float)
    prc = (
        pd.to_numeric(fa_s["Price"], errors="coerce").to_numpy(dtype=float)
        if "Price" in fa_s.columns
        else np.full(len(fa_s), np.nan, dtype=float)
    )
    t_arr = fa_s.index.get_level_values("t").astype(str).to_numpy()
    i_arr = fa_s.index.get_level_values("i").astype(str).to_numpy()
    j_arr = fa_s.index.get_level_values("j").astype(str).to_numpy()
    u_arr = fa_s.index.get_level_values("u").astype(str).to_numpy()
    s_arr = (
        fa_s.index.get_level_values("s").astype(str).to_numpy()
        if "s" in fa_s.index.names
        else np.full(len(fa_s), "", dtype=object)
    )

    kpu_nk = pd.to_numeric(kgf_nk["kg_per_unit"], errors="coerce").to_numpy(dtype=float)
    kpu_raw = pd.to_numeric(kgf_raw["kg_per_unit"], errors="coerce").to_numpy(dtype=float)

    def _kg_frame(kpu_arr: np.ndarray, extra_mask: np.ndarray | None = None) -> pd.DataFrame:
        qkg = qty * kpu_arr
        ok = np.isfinite(qkg) & (qkg > 0.0)
        if extra_mask is not None:
            ok = ok & extra_mask
        return pd.DataFrame({
            "t": t_arr[ok],
            "i": i_arr[ok],
            "j": j_arr[ok],
            "Quantity": qkg[ok],
        })

    df_kg = _kg_frame(kpu_nk)
    total_kg = float(df_kg["Quantity"].sum()) if not df_kg.empty else 0.0
    wave_kg = (
        {str(k): float(v) for k, v in df_kg.groupby("t")["Quantity"].sum().items()}
        if not df_kg.empty
        else {}
    )
    tj_kg = (
        df_kg.groupby(["t", "j"])["Quantity"].sum()
        if not df_kg.empty
        else pd.Series(dtype="float64", name="Quantity")
    )

    def _n_price_groups(valid_mask: np.ndarray) -> int:
        if not valid_mask.any():
            return 0
        g_df = pd.DataFrame({
            "t": t_arr[valid_mask],
            "i": i_arr[valid_mask],
            "j": j_arr[valid_mask],
            "u": u_arr[valid_mask],
            "s": s_arr[valid_mask],
        })
        return int(len(g_df.drop_duplicates()))

    qkg_nk = qty * kpu_nk
    with np.errstate(divide="ignore", invalid="ignore"):
        kv_val = np.where((qkg_nk > 0.0) & np.isfinite(qkg_nk), exp / qkg_nk, np.nan)
        kp_val = np.where((kpu_nk > 0.0) & np.isfinite(kpu_nk), prc / kpu_nk, np.nan)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fp_uv = T.food_prices_from_acquired(fa_s, units="unitvalue")
        if "Price" in fa_s.columns:
            fp_up = T.food_prices_from_acquired(fa_s, units="unitprice")
            n_up = int(len(fp_up))
        else:
            n_up = 0

    food_prices_rows = {
        "kgvalue": _n_price_groups(np.isfinite(kv_val) & (kv_val > 0.0)),
        "kgprice": _n_price_groups(np.isfinite(kp_val) & (kp_val > 0.0)),
        "unitvalue": int(len(fp_uv)),
        "unitprice": n_up,
    }

    nut_info: dict[str, Any] = {}
    if include_nutrition and nutrition_tables is not None:
        fct, by_wave, by_label, non_phys = nutrition_tables
        phys_mask = ~pd.Series(u_arr).str.strip().str.lower().isin(non_phys).to_numpy()

        def _nut_summary(kpu_use: np.ndarray) -> tuple[int, float, dict[str, float], float, dict[str, float]]:
            df_n = _kg_frame(kpu_use, extra_mask=phys_mask)
            if df_n.empty:
                return 0, 0.0, {}, 0.0, {}
            q_itj = df_n.groupby(["i", "t", "j"])["Quantity"].sum()
            d = q_itj.rename("Quantity").reset_index()
            d = d.merge(by_wave[["t", "j", "FCT Code"]], on=["t", "j"], how="left")
            fallback = d["j"].map(by_label)
            d["FCT Code"] = d["FCT Code"].where(d["FCT Code"].notna(), fallback).fillna("")
            mapped = d[d["FCT Code"].isin(fct.index)]
            if mapped.empty:
                return (
                    int(len(q_itj)),
                    float(q_itj.sum()),
                    {str(k): float(v) for k, v in q_itj.groupby(level="t").sum().items()},
                    0.0,
                    {},
                )
            m = mapped.groupby(["i", "t", "FCT Code"])["Quantity"].sum().unstack("FCT Code")
            m = m.reindex(columns=fct.index).fillna(0.0)
            n = (m @ fct).astype("float64")
            e_tot = float(n["Energy"].sum()) if "Energy" in n.columns else 0.0
            e_wave = (
                {str(k): float(v) for k, v in n["Energy"].groupby(level="t").sum().items()}
                if "Energy" in n.columns
                else {}
            )
            return (
                int(len(q_itj)),
                float(q_itj.sum()),
                {str(k): float(v) for k, v in q_itj.groupby(level="t").sum().items()},
                e_tot,
                e_wave,
            )

        c0, k0, wk0, e0, we0 = _nut_summary(kpu_raw)
        c1, k1, wk1, e1, we1 = _nut_summary(kpu_nk)
        nut_info = {
            "nut_cells": c0,
            "nut_total_kg": k0,
            "nut_wave_kg": wk0,
            "nut_total_kcal": e0,
            "nut_wave_kcal": we0,
            "nut_nk_cells": c1,
            "nut_nk_total_kg": k1,
            "nut_nk_wave_kg": wk1,
            "nut_nk_total_kcal": e1,
            "nut_nk_wave_kcal": we1,
        }

    return {
        "total_kg": total_kg,
        "wave_kg": wave_kg,
        "tj_kg": tj_kg,
        "food_prices_rows": food_prices_rows,
        "nutrition": nut_info,
    }


def simulate_counterfactual_scenarios(
    food_acquired: pd.DataFrame,
    *,
    scenarios: Sequence[tuple[str, Mapping[str, str], frozenset[str] | set[str] | None]] = (
        DEFAULT_COUNTERFACTUAL_SCENARIOS
    ),
    no_kg: Sequence[tuple[str, str | None]] | None = None,
    unit_kg: Mapping[str, float] | None = None,
    include_nutrition: bool = False,
    nutrition_tables: tuple[pd.DataFrame, pd.DataFrame, Mapping[str, str], frozenset[str]] | None = None,
    skip_value_rows_for_kg: bool = True,
) -> dict[str, Any]:
    """Run in-memory counterfactual scenarios across all waves without mutating inputs.

    Calls ``transformations.food_kg_factors`` once per scenario that moves a row and derives the
    proxies of :func:`_derive_metrics_from_kgf` from it.  They size a remap; they
    are not served values, and have not been reconciled with them.  Kilograms are
    summed over units and sources, so an item's change is not the change of one
    code's rows.

    The first scenario is the baseline and must remap nothing.  A later scenario
    that moves no rows repeats the baseline's figures: its zero deltas are by
    construction.
    """
    if not scenarios or scenarios[0][1]:
        raise ValueError("the first scenario must be a baseline with an empty remap")
    u_all = food_acquired.index.get_level_values("u").astype(str)
    is_val = u_all.str.strip().str.lower() == "value"
    n_val = int(is_val.sum())
    work_base = (
        food_acquired.loc[~is_val].copy()
        if (skip_value_rows_for_kg and n_val > 0)
        else food_acquired.copy()
    )
    work_base.attrs = dict(food_acquired.attrs)
    # ``Value`` rows are set aside before the remap; add them back to its accounts.
    in_wave = food_acquired.index.get_level_values("t").astype(str) == WAVE
    aside = in_wave & is_val & skip_value_rows_for_kg
    n_aside_all = n_val if skip_value_rows_for_kg else 0
    n_aside_wave = int(aside.sum())
    exp_aside_wave = float(
        pd.to_numeric(food_acquired["Expenditure"], errors="coerce").loc[aside].sum()
    )

    if include_nutrition and nutrition_tables is None:
        nutrition_tables = _load_ghanalss_nutrition_tables()

    summary_rows: list[dict[str, Any]] = []
    wave_kg_rows: list[dict[str, Any]] = []
    item_wave_kg: dict[str, pd.Series] = {}
    scenario_details: dict[str, dict[str, Any]] = {}

    base_detail: dict[str, Any] | None = None

    for scen_name, u_remap, only_items in scenarios:
        fa_s, remap_meta = apply_1998_unit_remap(work_base, u_remap, only_items=only_items)
        for when in ("before", "after"):
            remap_meta[f"rows_total_{when}"] += n_aside_all
            remap_meta[f"rows_wave_{when}"] += n_aside_wave
            remap_meta[f"exp_wave_{when}"] += exp_aside_wave

        if base_detail is not None and remap_meta["rows_moved"] == 0:
            detail = dict(base_detail)
            detail["scenario"] = scen_name
            detail["remap"] = remap_meta
            scenario_details[scen_name] = detail
            item_wave_kg[scen_name] = item_wave_kg[base_detail["scenario"]]
            row = dict(summary_rows[0])
            row["scenario"] = scen_name
            row["rows_moved"] = 0
            row["duplicate_index_rows"] = remap_meta["duplicate_index_rows"]
            row["rows_wave_after"] = remap_meta["rows_wave_after"]
            row["exp_wave_delta"] = remap_meta["exp_wave_after"] - remap_meta["exp_wave_before"]
            summary_rows.append(row)
            for w, v in sorted(detail["wave_kg"].items()):
                wave_kg_rows.append({
                    "scenario": scen_name,
                    "wave": str(w),
                    "total_kg": float(v),
                    "delta_kg": 0.0,
                })
            continue

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            kgf_raw = T.food_kg_factors(fa_s, no_kg=None, unit_kg=unit_kg)
        kgf_nk = _apply_no_kg_mask_to_kgf(kgf_raw, no_kg)

        sources = dict(kgf_nk.attrs["kg_factor_sources"])
        if skip_value_rows_for_kg and n_val > 0:
            sources["none"] = int(sources.get("none", 0)) + n_val

        derived = _derive_metrics_from_kgf(
            fa_s,
            kgf_raw,
            kgf_nk,
            include_nutrition=include_nutrition,
            nutrition_tables=nutrition_tables,
        )
        total_kg = derived["total_kg"]
        wave_kg = derived["wave_kg"]
        item_wave_kg[scen_name] = derived["tj_kg"]

        nut_info = derived["nutrition"]
        detail = {
            "scenario": scen_name,
            "remap": remap_meta,
            "kg_factor_sources": sources,
            "kg_factor_declared_none": dict(kgf_nk.attrs["kg_factor_declared_none"]),
            "kg_factor_baseline_gate": dict(kgf_raw.attrs["kg_factor_baseline_gate"]),
            "total_kg": total_kg,
            "wave_kg": wave_kg,
            "food_prices_rows": derived["food_prices_rows"],
            "nutrition": nut_info,
        }
        scenario_details[scen_name] = detail
        if base_detail is None:
            base_detail = detail

        b_total = base_detail["total_kg"]
        b_nut = base_detail["nutrition"]
        summary_rows.append({
            "scenario": scen_name,
            "rows_moved": remap_meta["rows_moved"],
            "duplicate_index_rows": remap_meta["duplicate_index_rows"],
            "rows_wave_after": remap_meta["rows_wave_after"],
            "exp_wave_delta": remap_meta["exp_wave_after"] - remap_meta["exp_wave_before"],
            "total_kg": total_kg,
            "delta_total_kg": total_kg - b_total,
            "fp_kgvalue_rows": detail["food_prices_rows"]["kgvalue"],
            "fp_kgprice_rows": detail["food_prices_rows"]["kgprice"],
            "fp_unitvalue_rows": detail["food_prices_rows"]["unitvalue"],
            "fp_unitprice_rows": detail["food_prices_rows"]["unitprice"],
            "declared_none_refused": int(detail["kg_factor_declared_none"].get("rows_refused", 0)),
            "nut_total_kg": nut_info.get("nut_total_kg", np.nan),
            "nut_delta_kg": (
                nut_info["nut_total_kg"] - b_nut["nut_total_kg"]
                if (nut_info and b_nut)
                else np.nan
            ),
            "nut_total_kcal": nut_info.get("nut_total_kcal", np.nan),
            "nut_delta_kcal": (
                nut_info["nut_total_kcal"] - b_nut["nut_total_kcal"]
                if (nut_info and b_nut)
                else np.nan
            ),
            "nut_nk_total_kg": nut_info.get("nut_nk_total_kg", np.nan),
            "nut_nk_delta_kg": (
                nut_info["nut_nk_total_kg"] - b_nut["nut_nk_total_kg"]
                if (nut_info and b_nut)
                else np.nan
            ),
            "nut_nk_delta_kcal": (
                nut_info["nut_nk_total_kcal"] - b_nut["nut_nk_total_kcal"]
                if (nut_info and b_nut)
                else np.nan
            ),
        })
        all_waves = sorted(set(base_detail["wave_kg"]) | set(wave_kg))
        for w in all_waves:
            v = wave_kg.get(w, 0.0)
            bv = base_detail["wave_kg"].get(w, 0.0)
            wave_kg_rows.append({
                "scenario": scen_name,
                "wave": str(w),
                "total_kg": float(v),
                "delta_kg": float(v - bv),
            })

    return {
        "summary": pd.DataFrame(summary_rows),
        "wave_kg": pd.DataFrame(wave_kg_rows),
        "item_wave_kg": item_wave_kg,
        "details": scenario_details,
    }


def run_ghanalss_1998_8h_audit(
    *,
    run_counterfactual: bool = True,
    include_nutrition: bool = True,
    scenarios: Sequence[tuple[str, Mapping[str, str], frozenset[str] | set[str] | None]] = (
        DEFAULT_COUNTERFACTUAL_SCENARIOS
    ),
) -> dict[str, Any]:
    """Run the full read-only GH #1048 audit on held ``GhanaLSS`` L1/L2 sources.

    Returns crosswalk, Stata binary header verification, Section 8H page-by-unit
    counts, per-(code, item) unit-value discrimination, and optional cross-wave
    scenario proxies.
    """
    import lsms_library as ll

    maps = load_ghanalss_unit_maps()
    dta_header_8h = inspect_stata_value_labels("GhanaLSS/1998-99/Data/SEC8H.DTA")
    dta_header_price = inspect_stata_value_labels("GhanaLSS/1998-99/Data/Prices/G4PRICE.DTA")

    dta98_labels = extract_dta_unit_labels_via_get_dataframe(
        "GhanaLSS/1998-99/Data/SEC8H.DTA", "s8hq9"
    )
    dta05_labels = extract_dta_unit_labels_via_get_dataframe(
        "GhanaLSS/2005-06/Data/partb/sec8h.dta", "s8hq13"
    )

    crosswalk = build_code_list_crosswalk(
        dta_labels_1998=dta98_labels,
        glss3_org_units=maps["glss3_units"],
        glss4_org_units=maps["glss4_units"],
        country_unit_labels=maps["country_unit_labels"],
        global_u_map=maps["global_u"],
        glss5_dta_labels=dta05_labels,
    )

    raw_8h = local_tools.get_dataframe(
        str(countries_root() / COUNTRY / WAVE / "Data" / "SEC8H.DTA"),
        convert_categoricals=False,
    )
    page_unit_summary = summarize_sec8h_by_page_and_unit(
        raw_8h, glss4_org_units=maps["glss4_units"]
    )
    unit_value_audit = audit_conflicting_codes_unit_values(
        raw_8h,
        codes=(10, 11, 17, 4, 5, 15, 16, 21, 24, 25, 0),
        item_labels=maps["glss4_items"],
        unit_labels=maps["glss4_units"],
    )

    out: dict[str, Any] = {
        "dta_header_8h": dta_header_8h,
        "dta_header_price": dta_header_price,
        "dta_1998_embedded_labels": dta98_labels,
        "dta_2005_embedded_labels": dta05_labels,
        "crosswalk": crosswalk,
        "page_unit_summary": page_unit_summary,
        "unit_value_audit": unit_value_audit,
    }

    if run_counterfactual:
        c = ll.Country(COUNTRY)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fa = c.food_acquired()
        no_kg = c._no_kg_factor_cells()
        out["counterfactual"] = simulate_counterfactual_scenarios(
            fa,
            scenarios=scenarios,
            no_kg=no_kg,
            unit_kg=c._unit_kg_factors(),
            include_nutrition=include_nutrition,
            skip_value_rows_for_kg=True,
        )

    return out
