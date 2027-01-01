"""Read-only empirical audit and counterfactual simulation for GH #1145:
GhanaLSS Section 8H blank-screener rows across GLSS4 (1998-99), GLSS5
(2005-06), and GLSS6 (2012-13), with GLSS7 (2016-17) as the GH #1140
reference control.

Why this module exists
----------------------
GH #1140 ruled (@ligon, 2026-10-19) that GLSS7 (2016-17) Section 8H drops only
explicit ``"No"`` (``s8hq1 != 2``), keeping blank-screener rows that carry real
own-production answers (39 rows / 11 households / 109 quantity cells).  The
three earlier valued Section 8H waves (1998-99, 2005-06, 2012-13) still filter
positively (``s8hq1 == 1`` in 1998-99; ``s8hq1 == 'yes'`` in 2005-06 and
2012-13).

PR #2678 aligned ``ghanalss.inputs_produced_farmgate`` with each wave's current
screener (GH #1141 / #1145 step 4).  Before a maintainer ruling on whether to
align 1998-99, 2005-06, and 2012-13 to ``!= 'no'``, this module provides:

1. **Step 1 — Raw Section 8H screener × payload partition**
   (:func:`classify_8h_screener_rows`, :func:`summarize_8h_screener_partition`,
   :func:`audit_wave_8h_screener_held`):
   Partitions every raw Section 8H row by screener value (``yes``, ``no``,
   ``blank``, ``other``) × payload presence (positive quantity, price-only,
   unit/months-only, no positive payload), reporting exact raw row counts,
   distinct households, affected food items, visit cells, wave-scaled
   ``sum_Q`` and ``sum_E`` (``Quantity * Price``), and completeness to yield a
   non-null served row — separately for blank-screener rows and explicit-``No``
   rows.

2. **Step 3 — Before vs after counterfactual downstream impact**
   (:func:`simulate_wave_produced_counterfactual`,
   :func:`compare_downstream_counterfactual`,
   :func:`audit_ghanalss_8h_blank_screeners_held`):
   Reproduces each wave's Section 8H produced-row pipeline in memory under
   ``eq_yes`` (``== 1`` / ``== 'yes'``) vs ``ne_no`` (``!= 2`` / ``!= 'no'``)
   and evaluates downstream ``food_acquired``, ``food_expenditures``
   (``basis='purchased'`` and ``basis='total'``),
   ``food_quantities_from_acquired(..., units='kgs')``, and ``nutrition``
   (West African Food Composition Table 2019, matching ``GhanaLSS/_/nutrition.py``).

Design guardrails
-----------------
* **Read-only & uncoupled**: lives at package top level (outside
  ``lsms_library/countries/GhanaLSS/_/``) and is never imported by builders,
  country hooks, or ``@build_transform`` closures, so ``0`` GhanaLSS cache
  hashes move and no producer or served table is mutated.
* **Privacy**: returned row-level classification frames may carry local
  household keys (``i``) for verification; share aggregate counts and item
  summaries only.
"""
from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from pathlib import Path
from types import MappingProxyType
from typing import Any

import numpy as np
import pandas as pd
import yaml

from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import (
    U_UNKNOWN,
    food_expenditures_from_acquired,
    food_quantities_from_acquired,
)

AUDIT_WAVES: tuple[str, ...] = ("1998-99", "2005-06", "2012-13", "2016-17")
PRE_GLSS7_WAVES: tuple[str, ...] = ("1998-99", "2005-06", "2012-13")
REFERENCE_CONTROL_WAVE: str = "2016-17"

DERIVATION_8H: str = "GhanaLSS::food_acquired::8h-farmgate"
NON_PHYSICAL_UNITS: frozenset[str] = frozenset({"value", "all", "none"})
HECTOGRAMS_PER_KG: int = 10
COUNT_UNIT: str = "Single"
UNRECORDED_UNIT_IS_COUNT: Mapping[str, tuple[str, ...]] = MappingProxyType({
    "2005-06": ("Chicken", "Egg", "Coconut (fresh)"),
    "2012-13": ("Chicken", "Egg", "Coconut (fresh)"),
})
# GH #2793: mirrors ``ghanalss.GALLON_OF_LIQUID`` / ``LIQUID_ITEMS`` (a liquid
# by the gallon states its volume in the label).  Pinned equal by
# ``tests/test_gh2793_ghanalss_gallon_volume.py``.
GALLON: str = "Gallon"
GALLON_OF_LIQUID: str = "Gallon (4.54609 litres)"
GALLON_DERIVATION: str = "GhanaLSS::food_acquired::gallon-stated-litres"
LIQUID_ITEMS: tuple[str, ...] = (
    "Other Alcoholic Beverages", "Oil (palm)", "Milk (fresh)",
    "Other Beverages", "Other Oils",
    "Akpeteshie", "Beer", "Bitters", "Gin", "Juice", "Malt Drinks (bottle)",
    "Malt Drinks (canned)", "Milk (evaporated)", "Oil (coconut)",
    "Oil (groundnut)", "Oil (palm kernel)", "Oil (vegetable)", "Other Drinks",
    "Other Spirits", "Pito", "Soft Drinks", "Vinegar", "Water", "Wine",
)

SCREENER_ORDER: tuple[str, ...] = ("yes", "no", "blank", "other")
PAYLOAD_ORDER: tuple[str, ...] = (
    "qty_positive",
    "price_only",
    "unit_or_months_only",
    "no_positive_payload",
)

WAVE_SPECS: Mapping[str, Mapping[str, Any]] = MappingProxyType({
    "1998-99": MappingProxyType({
        "rel_path": "Data/SEC8H.DTA",
        "item_col": "homagrcd",
        "screener_col": "s8hq1",
        "months_col": "s8hq2",
        "qty_cols": tuple(f"s8hq{v}" for v in range(3, 9)),
        "calendar_visits": tuple(range(2, 8)),
        "unit_cols": ("s8hq9",),
        "price_cols": ("s8hq10",),
        "price_per_visit": False,
        "labelled_screener": False,
        "current_rule": "eq_yes",
        "currency": "GHC",
    }),
    "2005-06": MappingProxyType({
        "rel_path": "Data/partb/sec8h.dta",
        "item_col": "foodcd",
        "screener_col": "s8hq1",
        "months_col": "s8hq2",
        "qty_cols": tuple(f"s8hq{v}" for v in range(3, 13)),
        "calendar_visits": tuple(range(2, 12)),
        "unit_cols": ("s8hq13",),
        "price_cols": ("s8hq14",),
        "price_per_visit": False,
        "labelled_screener": True,
        "current_rule": "eq_yes",
        "currency": "GHC",
    }),
    "2012-13": MappingProxyType({
        "rel_path": "Data/PARTB/sec8h.dta",
        "item_col": "foodcd",
        "screener_col": "s8hq1",
        "months_col": "s8hq2",
        "qty_cols": tuple(f"s8hq{v}" for v in range(3, 9)),
        "calendar_visits": tuple(range(2, 8)),
        "unit_cols": ("s8hq9",),
        "price_cols": ("s8hq10",),
        "price_per_visit": False,
        "labelled_screener": True,
        "current_rule": "eq_yes",
        "currency": "GHS",
    }),
    "2016-17": MappingProxyType({
        "rel_path": "Data/g7sec8h.dta",
        "item_col": "foodcd",
        "screener_col": "s8hq1",
        "months_col": "s8hq2",
        "qty_cols": tuple(f"s8hq{v}q" for v in range(3, 9)),
        "calendar_visits": tuple(range(2, 8)),
        "unit_cols": tuple(f"s8hq{v}u" for v in range(3, 9)),
        "price_cols": tuple(f"s8hq{v}p" for v in range(3, 9)),
        "price_per_visit": True,
        "labelled_screener": False,
        "current_rule": "ne_no",
        "currency": "GHS",
    }),
})


def _validate_wave(wave: str) -> Mapping[str, Any]:
    if wave not in WAVE_SPECS:
        raise ValueError(
            f"GhanaLSS 8H screener audit supports {AUDIT_WAVES}, not {wave!r}"
        )
    return WAVE_SPECS[wave]


def _build_hhid(wave: str, df: pd.DataFrame) -> pd.Series:
    """Rebuild each wave's canonical household id ``i`` without row-wise apply."""
    if wave == "1998-99":
        clust = [format_id(c, zeropadding=0) or "" for c in df["clust"]]
        nh = [format_id(n, zeropadding=2) or "" for n in df["nh"]]
        return pd.Series([c + n for c, n in zip(clust, nh)], index=df.index, dtype="object")
    if wave == "2005-06":
        return pd.Series([format_id(v) for v in df["hhid"]], index=df.index, dtype="object")
    if wave == "2012-13":
        return df["hid"].copy()
    if wave == "2016-17":
        vals = []
        for c, n in zip(df["clust"], df["nh"]):
            cf, nf = format_id(c), format_id(n, zeropadding=2)
            vals.append(pd.NA if (cf is None or nf is None) else f"{cf}/{nf}")
        return pd.Series(vals, index=df.index, dtype="object")
    raise ValueError(f"Unsupported wave {wave!r}")


def _decode_unit_2016(label: Any, unit_map: Mapping[str, str]) -> Any:
    """Strip leading 'N. ' prefix and map through GhanaLSS unit_labels.org."""
    if pd.isna(label):
        return pd.NA
    cleaned = re.sub(r"^\s*\d+\.\s*", "", str(label)).strip()
    if not cleaned:
        return pd.NA
    return unit_map.get(cleaned, pd.NA)


def _blank_code_mask(raw: pd.Series) -> np.ndarray:
    """True where a raw unit code/label is blank (missing or empty string)."""
    s = pd.Series(raw).reset_index(drop=True)
    blank = s.isna()
    if not pd.api.types.is_numeric_dtype(s.dtype):
        blank = blank | s.astype("string").str.strip().eq("").fillna(False)
    return blank.to_numpy(dtype=bool)


def _load_wave_maps(wave: str, root: Path | None = None) -> dict[str, Any]:
    """Load read-only food and unit lookup tables for *wave*."""
    base = (Path(root) if root is not None else countries_root()) / "GhanaLSS"
    ul = df_from_orgfile(base / "_" / "unit_labels.org", name="unit_label").dropna()
    unit_map = dict(
        zip(
            ul["u"].astype(str).str.strip(),
            ul["Preferred Label"].astype(str).str.strip(),
        )
    )

    ctbl = df_from_orgfile(
        str(base / "_" / "categorical_mapping.org"), name="harmonize_food"
    )
    ctbl.columns = [str(c).strip() for c in ctbl.columns]
    native = ctbl[wave].astype(str).str.strip()
    canon = ctbl["Preferred Label"].astype(str).str.strip()
    wave_to_country = {n: c for n, c in zip(native, canon) if n and n != "nan"}

    wave_dir = base / wave / "_"
    if wave == "1998-99":
        wlab = df_from_orgfile(
            wave_dir / "categorical_mapping.org",
            name="harmonize_food",
            encoding="ISO-8859-1",
        )
        f8h = (
            wlab[["Preferred Label", "Code_8h"]]
            .dropna(subset=["Code_8h"])
            .set_index("Code_8h")["Preferred Label"]
            .to_dict()
        )
        utbl = df_from_orgfile(
            wave_dir / "categorical_mapping.org",
            name="s8hq9",
            encoding="ISO-8859-1",
        )
        s8hq9_map = utbl.set_index("Code")["Label"].to_dict()
        return {
            "food_8h": f8h,
            "wave_to_country": wave_to_country,
            "unit_map": unit_map,
            "s8hq9_map": s8hq9_map,
        }
    if wave == "2005-06":
        wlab = df_from_orgfile(
            wave_dir / "categorical_mapping.org",
            name="harmonize_food",
            encoding="ISO-8859-1",
        )
        f8h = (
            wlab[["Preferred Label", "Code_8h"]]
            .dropna(subset=["Code_8h"])
            .astype({"Code_8h": int})
            .set_index("Code_8h")["Preferred Label"]
            .to_dict()
        )
        return {
            "food_8h": f8h,
            "wave_to_country": wave_to_country,
            "unit_map": unit_map,
        }
    if wave == "2012-13":
        wlab = df_from_orgfile(
            wave_dir / "categorical_mapping.org", name="harmonize_food"
        )
        f8h = (
            wlab[["Preferred Label", "Code_8h"]]
            .dropna(subset=["Code_8h"])
            .set_index("Code_8h", verify_integrity=True)["Preferred Label"]
            .to_dict()
        )
        return {
            "food_8h": f8h,
            "wave_to_country": wave_to_country,
            "unit_map": unit_map,
        }
    if wave == "2016-17":
        wlab = df_from_orgfile(
            wave_dir / "categorical_mapping.org", name="harmonize_food"
        )
        f8h = (
            wlab[["Preferred Label", "Code_8h"]]
            .dropna(subset=["Code_8h"])
            .assign(_k=lambda d: d["Code_8h"].apply(format_id))
            .set_index("_k")["Preferred Label"]
            .to_dict()
        )
        return {
            "food_8h": f8h,
            "wave_to_country": wave_to_country,
            "unit_map": unit_map,
        }
    raise ValueError(f"Unsupported wave {wave!r}")


def _load_no_kg_cells(root: Path | None = None) -> tuple[tuple[str, str], ...]:
    """Read ``GhanaLSS/_/no_kg_factor.yml`` without instantiating Country."""
    base = Path(root) if root is not None else countries_root()
    yml_path = base / "GhanaLSS" / "_" / "no_kg_factor.yml"
    if not yml_path.exists():
        return ()
    with open(yml_path, encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    cells: list[tuple[str, str]] = []
    for entry in data.get("no_kg_factor", ()) or ():
        item = str(entry["item"]).strip()
        for unit in entry.get("units", ()) or ():
            cells.append((item, str(unit).strip()))
    return tuple(cells)


def _load_unit_kg(root: Path | None = None) -> dict[str, float]:
    """Read the unit weights GhanaLSS's ladder is handed, without Country.

    ``nutrition.py`` hands ``Country._unit_kg_factors()`` to the kilogram
    ladder, so this replica must too.  That is the cross-country ``u_kg``
    table (``lsms_library/categorical_mapping/*.org``; ``Quintal`` today)
    with the country's own rows over it.  GhanaLSS has no ``u_kg`` table and
    no ``u`` table, so today the result is the global rows alone.
    """
    base = Path(root) if root is not None else countries_root()
    here = Path(__file__).resolve().parent / "categorical_mapping"
    files = sorted(here.glob("*.org")) + [base / "GhanaLSS" / "_" / "categorical_mapping.org"]
    out: dict[str, float] = {}
    for org in files:
        if not org.exists() or not re.search(
            r"^#\+name:\s*u_kg\s*$", org.read_text(encoding="utf-8"), flags=re.M
        ):
            continue
        table = df_from_orgfile(str(org), name="u_kg")
        for unit, kg in zip(table["Unit"], table["Kg"]):
            out[str(unit).strip().lower()] = float(kg)
    return out


def _load_nutrition_tables(
    root: Path | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, str]]:
    """Load WAFCT (per kg) and GhanaLSS FCT crosswalk matching ``nutrition.py``."""
    base = Path(root) if root is not None else countries_root()
    fct = df_from_orgfile(
        base / "GhanaLSS" / "_" / "fct_west_africa.org", name="fct_west_africa"
    )
    n_labels = df_from_orgfile(base / "Ethiopia" / "_" / "nutrient_labels.org")
    canon = [str(s).strip() for s in n_labels["Preferred Label"]]
    nutrients = [c for c in fct.columns if c in canon]
    fct_kg = (
        fct.set_index("FCT Code")[nutrients]
        .apply(lambda s: pd.to_numeric(s, errors="coerce"))
        .mul(HECTOGRAMS_PER_KG)
        .fillna(0.0)
    )
    fct_kg.index.name = "FCT Code"
    fct_kg.columns.name = "Nutrient"

    lab = df_from_orgfile(
        base / "GhanaLSS" / "_" / "categorical_mapping.org", name="harmonize_food"
    )
    lab["Preferred Label"] = lab["Preferred Label"].astype(str).str.strip()
    lab["FCT Code"] = lab["FCT Code"].astype(str).str.strip()
    waves = [c for c in lab.columns if re.fullmatch(r"[0-9]{4}-[0-9]{2}", str(c))]
    rows = []
    for w in waves:
        native = lab[w].astype(str).str.strip()
        for nat, pl, code in zip(native, lab["Preferred Label"], lab["FCT Code"]):
            if nat and nat != "nan":
                rows.append((w, nat, pl, code))
    by_wave = pd.DataFrame(rows, columns=["t", "j", "Preferred Label", "FCT Code"])
    by_label = dict(zip(lab["Preferred Label"], lab["FCT Code"]))
    return fct_kg, by_wave, by_label


def _classify_screener_series(
    df_num: pd.DataFrame, wave: str, df_cat: pd.DataFrame | None = None
) -> pd.Series:
    """Classify ``s8hq1`` into ``{'yes', 'no', 'blank', 'other'}``."""
    spec = _validate_wave(wave)
    col = spec["screener_col"]
    if df_cat is not None and not df_cat.index.equals(df_num.index):
        raise ValueError(f"GhanaLSS {wave}: df_num and df_cat row indexes are misaligned")

    if spec["labelled_screener"] and df_cat is not None:
        raw = df_cat[col]
        is_na = raw.isna()
        cleaned = raw.astype("string").str.strip().str.lower()
        is_blank = is_na | cleaned.eq("").fillna(False)
        status = pd.Series("other", index=df_num.index, dtype="string")
        status = status.mask(cleaned.eq("yes").fillna(False), "yes")
        status = status.mask(cleaned.eq("no").fillna(False), "no")
        status = status.mask(is_blank, "blank")
        return status

    raw_num = pd.to_numeric(df_num[col], errors="coerce")
    is_blank = df_num[col].isna()
    if not pd.api.types.is_numeric_dtype(df_num[col]):
        is_blank = is_blank | df_num[col].astype("string").str.strip().eq("").fillna(False)
    status = pd.Series("other", index=df_num.index, dtype="string")
    status = status.mask(raw_num.eq(1).fillna(False), "yes")
    status = status.mask(raw_num.eq(2).fillna(False), "no")
    status = status.mask(is_blank, "blank")
    return status


def _decode_item_labels(
    df_num: pd.DataFrame,
    wave: str,
    df_cat: pd.DataFrame | None,
    maps: Mapping[str, Any] | None,
) -> pd.Series:
    """Resolve raw item codes/labels to canonical country ``j`` where possible."""
    spec = _validate_wave(wave)
    item_col = spec["item_col"]
    if maps is None:
        src = df_cat[item_col] if (wave == "2012-13" and df_cat is not None) else df_num[item_col]
        s = src.astype("string").str.strip()
        return s.mask(s.eq("").fillna(False), pd.NA)

    f8h = maps["food_8h"]
    w2c = maps.get("wave_to_country", {})
    if wave == "1998-99":
        known = {float(k): v for k, v in f8h.items()}
        wj = pd.to_numeric(df_num[item_col], errors="coerce").astype(float).map(known)
    elif wave in ("2005-06", "2012-13"):
        wj = pd.to_numeric(df_num[item_col], errors="coerce").map(f8h)
    else:  # 2016-17
        wj = df_num[item_col].apply(lambda x: f8h.get(format_id(x), pd.NA))

    wj = wj.astype("string").str.strip()
    wj = wj.mask(wj.eq("").fillna(False), pd.NA)
    if w2c:
        cj = wj.map(lambda x: w2c.get(x, x) if pd.notna(x) else pd.NA).astype("string")
        return cj
    return wj


def classify_8h_screener_rows(
    df_num: pd.DataFrame,
    wave: str,
    *,
    df_cat: pd.DataFrame | None = None,
    hh_ids: pd.Series | None = None,
    item_labels: pd.Series | None = None,
    unit_decoded: pd.Series | None = None,
    maps: Mapping[str, Any] | None = None,
) -> pd.DataFrame:
    """Classify every raw Section 8H row by screener × payload completeness.

    Pure and offline-testable: accepts raw frames directly and performs no
    filesystem I/O unless the caller explicitly passes *maps* loaded elsewhere.
    """
    spec = _validate_wave(wave)
    if df_cat is not None and not df_cat.index.equals(df_num.index):
        raise ValueError(f"GhanaLSS {wave}: df_num and df_cat row indexes are misaligned")

    status = _classify_screener_series(df_num, wave, df_cat=df_cat)
    hh = (
        hh_ids.reindex(df_num.index)
        if hh_ids is not None
        else _build_hhid(wave, df_num)
    )
    items = (
        item_labels.reindex(df_num.index).astype("string")
        if item_labels is not None
        else _decode_item_labels(df_num, wave, df_cat, maps)
    )
    item_mapped = items.notna() & items.str.strip().ne("").fillna(False)

    qcols = list(spec["qty_cols"])
    pcols = list(spec["price_cols"])
    ucols = list(spec["unit_cols"])
    mcol = spec["months_col"]

    qmat = df_num[qcols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=float)
    pmat = df_num[pcols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=float)
    umat_num = df_num[ucols].apply(pd.to_numeric, errors="coerce").to_numpy(dtype=float)
    months = pd.to_numeric(df_num[mcol], errors="coerce").to_numpy(dtype=float)

    q_pos_mask = np.isfinite(qmat) & (qmat > 0.0)
    q_zero_mask = np.isfinite(qmat) & (qmat == 0.0)
    q_nn_mask = np.isfinite(qmat)

    p_pos_mask = np.isfinite(pmat) & (pmat > 0.0)
    p_nn_mask = np.isfinite(pmat)

    u_pos_mask = np.isfinite(umat_num) & (umat_num > 0.0)
    u_nn_mask = np.isfinite(umat_num)

    if spec["price_per_visit"]:
        priced_qty_mask = q_pos_mask & p_pos_mask
        price_only_mask = (~q_pos_mask) & p_pos_mask
        q_pos_vals = np.where(q_pos_mask, qmat, 0.0)
        e_vals = np.where(priced_qty_mask, qmat * pmat, 0.0)
        u_on_qty_nn = q_pos_mask & u_nn_mask
    else:
        p_col = pmat[:, 0:1]
        p_col_pos = p_pos_mask[:, 0:1]
        priced_qty_mask = q_pos_mask & p_col_pos
        price_only_mask = (~q_pos_mask.any(axis=1)) & p_pos_mask[:, 0]
        q_pos_vals = np.where(q_pos_mask, qmat, 0.0)
        e_vals = np.where(priced_qty_mask, qmat * p_col, 0.0)
        u_on_qty_nn = q_pos_mask & u_nn_mask[:, 0:1]

    n_qty_pos_cells = q_pos_mask.sum(axis=1).astype("int64")
    n_qty_zero_cells = q_zero_mask.sum(axis=1).astype("int64")
    n_qty_nonnull_cells = q_nn_mask.sum(axis=1).astype("int64")
    n_priced_qty_cells = priced_qty_mask.sum(axis=1).astype("int64")
    if spec["price_per_visit"]:
        n_price_only_cells = price_only_mask.sum(axis=1).astype("int64")
    else:
        n_price_only_cells = price_only_mask.astype("int64")

    has_qty_pos = n_qty_pos_cells > 0
    has_price_pos = p_pos_mask.any(axis=1)
    has_price_nonnull = p_nn_mask.any(axis=1)
    has_unit_pos = u_pos_mask.any(axis=1)
    has_unit_nonnull = u_nn_mask.any(axis=1)
    has_months_pos = np.isfinite(months) & (months > 0.0)
    has_months_nonnull = np.isfinite(months)

    has_any_pos_payload = has_qty_pos | has_price_pos | has_unit_pos | has_months_pos
    has_any_nonnull_payload = (
        (n_qty_nonnull_cells > 0) | has_price_nonnull | has_unit_nonnull | has_months_nonnull
    )

    payload_class = np.where(
        has_qty_pos,
        "qty_positive",
        np.where(
            has_price_pos,
            "price_only",
            np.where(has_unit_pos | has_months_pos, "unit_or_months_only", "no_positive_payload"),
        ),
    )

    # Unit completeness for yielding a served row under each wave's food_acquired.py
    if unit_decoded is not None:
        u_ok = unit_decoded.reindex(df_num.index).notna().to_numpy(dtype=bool)
    elif wave == "1998-99":
        if maps is not None and "s8hq9_map" in maps:
            u_ok = df_num["s8hq9"].map(maps["s8hq9_map"]).notna().to_numpy(dtype=bool)
        else:
            u_ok = u_nn_mask[:, 0]
    elif wave in ("2005-06", "2012-13"):
        # Wave scripts cast s8hq13 / s8hq9 to str; code 0 decodes to 'none' -> 'Unknown'.
        u_ok = u_nn_mask[:, 0]
    else:
        # 2016-17: blank raw unit becomes U_UNKNOWN; a present raw unit must decode.
        if df_cat is not None and maps is not None and "unit_map" in maps:
            umap = maps["unit_map"]
            dec_ok = np.ones(len(df_num), dtype=bool)
            for uc, qc in zip(ucols, qcols):
                q_c = pd.to_numeric(df_num[qc], errors="coerce").to_numpy(dtype=float)
                q_p = np.isfinite(q_c) & (q_c > 0.0)
                if not q_p.any():
                    continue
                raw_u = df_cat[uc]
                blank_u = _blank_code_mask(raw_u)
                dec_u = raw_u.apply(lambda v: _decode_unit_2016(v, umap)).notna().to_numpy(dtype=bool)
                dec_ok &= (~q_p) | blank_u | dec_u
            u_ok = dec_ok
        else:
            u_ok = np.ones(len(df_num), dtype=bool)

    item_ok = item_mapped.to_numpy(dtype=bool)
    if wave == "1998-99":
        would_yield_served = has_qty_pos & item_ok & u_ok
    elif wave == "2005-06":
        # 2005-06 groups by (i, j, u, Price) with dropna=True after replacing 0 -> NaN.
        would_yield_served = has_qty_pos & item_ok & has_price_pos
    elif wave == "2012-13":
        would_yield_served = has_qty_pos & item_ok
    else:
        # 2016-17 keeps both quantity cells and price-only cells (on u='Unknown').
        would_yield_served = (has_qty_pos | has_price_pos) & item_ok

    price_complete = n_priced_qty_cells > 0
    all_qty_priced = has_qty_pos & (n_priced_qty_cells == n_qty_pos_cells)
    complete_pum = has_qty_pos & price_complete & u_ok & has_months_pos

    out = pd.DataFrame(
        {
            "t": wave,
            "i": hh.astype("string"),
            "j": items,
            "item_mapped": item_ok,
            "screener_status": status,
            "payload_class": pd.Series(payload_class, index=df_num.index, dtype="string"),
            "n_qty_pos_cells": n_qty_pos_cells,
            "n_qty_zero_cells": n_qty_zero_cells,
            "n_qty_nonnull_cells": n_qty_nonnull_cells,
            "n_priced_qty_cells": n_priced_qty_cells,
            "n_price_only_cells": n_price_only_cells,
            "n_qty_cells_with_unit": u_on_qty_nn.sum(axis=1).astype("int64"),
            "has_qty_pos": has_qty_pos,
            "has_price_pos": has_price_pos,
            "has_price_nonnull": has_price_nonnull,
            "has_unit_pos": has_unit_pos,
            "has_unit_nonnull": has_unit_nonnull,
            "has_months_pos": has_months_pos,
            "has_months_nonnull": has_months_nonnull,
            "has_any_pos_payload": has_any_pos_payload,
            "has_any_nonnull_payload": has_any_nonnull_payload,
            "unit_complete_for_served": u_ok,
            "price_complete_for_served": price_complete,
            "all_qty_cells_priced": all_qty_priced,
            "complete_price_unit_months": complete_pum,
            "would_yield_served_row": would_yield_served,
            "row_sum_Q": q_pos_vals.sum(axis=1).astype("float64"),
            "row_sum_E": e_vals.sum(axis=1).astype("float64"),
            "kept_by_eq_yes": status.eq("yes").to_numpy(dtype=bool),
            "kept_by_ne_no": status.ne("no").to_numpy(dtype=bool),
        },
        index=df_num.index,
    )
    return out


def _summarize_subset(sub: pd.DataFrame) -> dict[str, Any]:
    """Aggregate exact counts, sums, and item breakdown for a classified slice."""
    qty_sub = sub[sub["has_qty_pos"]]
    item_rows = []
    if len(sub):
        work = sub.assign(_item=sub["j"].fillna("<UNMAPPED>"))
        grp = (
            work.groupby("_item", sort=True)
            .agg(
                rows=("has_qty_pos", "size"),
                households=("i", "nunique"),
                qty_pos_rows=("has_qty_pos", "sum"),
                price_only_rows=("payload_class", lambda s: int((s == "price_only").sum())),
                qty_cells=("n_qty_pos_cells", "sum"),
                priced_qty_cells=("n_priced_qty_cells", "sum"),
                served_eligible_rows=("would_yield_served_row", "sum"),
                complete_pum_rows=("complete_price_unit_months", "sum"),
                sum_Q=("row_sum_Q", "sum"),
                sum_E=("row_sum_E", "sum"),
            )
            .sort_values(["rows", "sum_E", "sum_Q"], ascending=[False, False, False])
        )
        grp.index.name = "j"
        by_item = grp
    else:
        by_item = pd.DataFrame(
            columns=[
                "rows",
                "households",
                "qty_pos_rows",
                "price_only_rows",
                "qty_cells",
                "priced_qty_cells",
                "served_eligible_rows",
                "complete_pum_rows",
                "sum_Q",
                "sum_E",
            ]
        )
        by_item.index.name = "j"

    return {
        "rows": int(len(sub)),
        "households": int(sub["i"].nunique(dropna=True)),
        "distinct_items": int(sub["j"].nunique(dropna=True)),
        "unmapped_item_rows": int((~sub["item_mapped"]).sum()),
        "qty_pos_rows": int(sub["has_qty_pos"].sum()),
        "qty_pos_households": int(qty_sub["i"].nunique(dropna=True)),
        "qty_pos_items": int(qty_sub["j"].nunique(dropna=True)),
        "price_only_rows": int((sub["payload_class"] == "price_only").sum()),
        "unit_or_months_only_rows": int((sub["payload_class"] == "unit_or_months_only").sum()),
        "qty_cells": int(sub["n_qty_pos_cells"].sum()),
        "priced_qty_cells": int(sub["n_priced_qty_cells"].sum()),
        "price_only_cells": int(sub["n_price_only_cells"].sum()),
        "served_eligible_rows": int(sub["would_yield_served_row"].sum()),
        "complete_price_unit_months_rows": int(sub["complete_price_unit_months"].sum()),
        "sum_Q": float(sub["row_sum_Q"].sum()),
        "sum_E": float(sub["row_sum_E"].sum()),
        "by_item": by_item,
    }


def summarize_8h_screener_partition(
    classified: pd.DataFrame, wave: str
) -> dict[str, Any]:
    """Produce structured Step-1 summaries from :func:`classify_8h_screener_rows`."""
    spec = _validate_wave(wave)

    part_records = []
    for scr in SCREENER_ORDER:
        for pay in PAYLOAD_ORDER:
            sub = classified[
                (classified["screener_status"] == scr)
                & (classified["payload_class"] == pay)
            ]
            part_records.append(
                {
                    "screener_status": scr,
                    "payload_class": pay,
                    "rows": int(len(sub)),
                    "households": int(sub["i"].nunique(dropna=True)),
                    "distinct_items": int(sub["j"].nunique(dropna=True)),
                    "qty_cells": int(sub["n_qty_pos_cells"].sum()),
                    "priced_qty_cells": int(sub["n_priced_qty_cells"].sum()),
                    "price_only_cells": int(sub["n_price_only_cells"].sum()),
                    "served_eligible_rows": int(sub["would_yield_served_row"].sum()),
                    "sum_Q": float(sub["row_sum_Q"].sum()),
                    "sum_E": float(sub["row_sum_E"].sum()),
                }
            )
    partition_table = pd.DataFrame(part_records).set_index(
        ["screener_status", "payload_class"]
    )

    scr_records = []
    for scr in SCREENER_ORDER:
        sub = classified[classified["screener_status"] == scr]
        qty_sub = sub[sub["has_qty_pos"]]
        scr_records.append(
            {
                "screener_status": scr,
                "rows": int(len(sub)),
                "households": int(sub["i"].nunique(dropna=True)),
                "any_pos_payload_rows": int(sub["has_any_pos_payload"].sum()),
                "any_nonnull_payload_rows": int(sub["has_any_nonnull_payload"].sum()),
                "qty_pos_rows": int(sub["has_qty_pos"].sum()),
                "qty_pos_households": int(qty_sub["i"].nunique(dropna=True)),
                "qty_pos_items": int(qty_sub["j"].nunique(dropna=True)),
                "price_only_rows": int((sub["payload_class"] == "price_only").sum()),
                "unit_or_months_only_rows": int(
                    (sub["payload_class"] == "unit_or_months_only").sum()
                ),
                "no_pos_payload_rows": int(
                    (sub["payload_class"] == "no_positive_payload").sum()
                ),
                "qty_cells": int(sub["n_qty_pos_cells"].sum()),
                "priced_qty_cells": int(sub["n_priced_qty_cells"].sum()),
                "price_only_cells": int(sub["n_price_only_cells"].sum()),
                "served_eligible_rows": int(sub["would_yield_served_row"].sum()),
                "sum_Q": float(sub["row_sum_Q"].sum()),
                "sum_E": float(sub["row_sum_E"].sum()),
            }
        )
    screener_summary = pd.DataFrame(scr_records).set_index("screener_status")

    blank_all_df = classified[classified["screener_status"] == "blank"]
    blank_pos_df = blank_all_df[blank_all_df["has_any_pos_payload"]]
    no_pos_df = classified[
        (classified["screener_status"] == "no") & classified["has_any_pos_payload"]
    ]

    return {
        "wave": wave,
        "currency": spec["currency"],
        "current_rule": spec["current_rule"],
        "total_rows": int(len(classified)),
        "distinct_households": int(classified["i"].nunique(dropna=True)),
        "raw_inputs_eq_yes": int(classified["kept_by_eq_yes"].sum()),
        "raw_inputs_ne_no": int(classified["kept_by_ne_no"].sum()),
        "raw_inputs_delta_ne_no_minus_eq_yes": int(
            classified["kept_by_ne_no"].sum() - classified["kept_by_eq_yes"].sum()
        ),
        "partition_table": partition_table,
        "screener_summary": screener_summary,
        "blank_all": {
            "rows": int(len(blank_all_df)),
            "households": int(blank_all_df["i"].nunique(dropna=True)),
            "item_mapped_rows": int(blank_all_df["item_mapped"].sum()),
            "any_nonnull_payload_rows": int(blank_all_df["has_any_nonnull_payload"].sum()),
            "any_pos_payload_rows": int(blank_all_df["has_any_pos_payload"].sum()),
        },
        "blank_with_payload": _summarize_subset(blank_pos_df),
        "explicit_no_with_payload": _summarize_subset(no_pos_df),
    }


def _reduce_duplicate_food_rows_fast(
    df: pd.DataFrame, keys: list[str]
) -> pd.DataFrame:
    """Vectorized equivalent of ``ghanalss.reduce_duplicate_food_rows``."""
    if df.empty:
        return df.copy()
    d = df.copy()
    q = pd.to_numeric(d["Quantity"], errors="coerce")
    p = pd.to_numeric(d["Price"], errors="coerce")
    d["Quantity"] = q
    d["Price"] = p
    d["_qp"] = q * p

    grp = d.groupby(keys, sort=False, dropna=False)
    q_sum = grp["Quantity"].sum(min_count=1)
    qp_sum = grp["_qp"].sum(min_count=1)
    p_first = grp["Price"].first()

    out = pd.DataFrame(
        {
            "Quantity": q_sum,
            "Price": (qp_sum / q_sum).where(q_sum.notna() & (q_sum != 0), p_first),
        }
    )
    carried = [c for c in d.columns if c not in keys and c not in ("Quantity", "Price", "_qp")]
    for col in carried:
        if col == "Expenditure":
            out[col] = grp[col].sum(min_count=1)
        else:
            out[col] = grp[col].first()
    return out.reset_index()


def _apply_country_food_and_count_units(
    fa: pd.DataFrame,
    wave: str,
    wave_to_country: Mapping[str, str] | None,
) -> pd.DataFrame:
    """Apply country food crosswalk, 1998-99 reconcile, and #1042 count relabel."""
    if fa.empty:
        return fa
    out = fa
    if wave_to_country:
        seen = set(out.index.get_level_values("j").dropna().astype(str))
        missing = sorted(seen - set(wave_to_country))
        if missing:
            raise KeyError(
                f"GhanaLSS {wave}: unmapped wave food label(s): {missing[:12]}"
            )
        out = out.rename(index=wave_to_country, level="j")

    if wave == "1998-99" and out.index.duplicated().any():
        names = list(out.index.names)
        cols = list(out.columns)
        out = _reduce_duplicate_food_rows_fast(out.reset_index(), names)
        out = out.set_index(names)[cols]

    items = UNRECORDED_UNIT_IS_COUNT.get(wave, ())
    if items:
        idx = out.index.to_frame(index=False)
        hit = (
            idx["u"].eq(U_UNKNOWN)
            & idx["s"].eq("produced")
            & idx["j"].isin(items)
        ).to_numpy(dtype=bool)
        if hit.any():
            idx.loc[hit, "u"] = COUNT_UNIT
            out = out.copy()
            out.index = pd.MultiIndex.from_frame(idx)

    idx = out.index.to_frame(index=False)
    hit = (
        idx["u"].astype("string").eq(GALLON) & idx["j"].isin(LIQUID_ITEMS)
    ).fillna(False).to_numpy(dtype=bool)
    if hit.any():
        idx["u"] = idx["u"].astype(object)
        idx.loc[hit, "u"] = GALLON_OF_LIQUID
        out = out.copy()
        out.index = pd.MultiIndex.from_frame(idx)
        if "Derivation" in out.columns:
            # The wave scripts add the gallon key to the relabelled rows.
            had = out["Derivation"].astype(object).to_numpy(copy=True)
            had[hit] = [
                GALLON_DERIVATION if pd.isna(v)
                else "+".join(sorted({*str(v).split("+"), GALLON_DERIVATION}))
                for v in had[hit]
            ]
            out["Derivation"] = pd.Series(
                [None if pd.isna(v) else v for v in had],
                index=out.index, dtype="string",
            )
    return out.sort_index()


def _stamp_8h_farmgate(fa: pd.DataFrame) -> pd.DataFrame:
    """Stamp ``Expenditure = Quantity * Price`` and ``Derivation`` on produced rows."""
    out = fa.copy()
    if out.empty:
        out["Expenditure"] = pd.Series(dtype="Float64", index=out.index)
        out["Derivation"] = pd.Series(dtype="string", index=out.index)
        return out[["Quantity", "Expenditure", "Price", "Derivation"]]

    q = pd.to_numeric(out["Quantity"], errors="coerce")
    p = pd.to_numeric(out["Price"], errors="coerce")
    both = (
        (out.index.get_level_values("s") == "produced")
        & q.notna().to_numpy(dtype=bool)
        & p.notna().to_numpy(dtype=bool)
    )
    kept = (
        pd.to_numeric(out["Expenditure"], errors="coerce").to_numpy(dtype=float)
        if "Expenditure" in out.columns
        else np.full(len(out), np.nan, dtype=float)
    )
    qp = q.to_numpy(dtype=float) * p.to_numpy(dtype=float)
    out["Expenditure"] = pd.array(np.where(both, qp, kept), dtype="Float64")
    out["Derivation"] = pd.Series(
        np.where(both, DERIVATION_8H, None), index=out.index, dtype="string"
    )
    return out[["Quantity", "Expenditure", "Price", "Derivation"]]


def simulate_wave_produced_counterfactual(
    df_num: pd.DataFrame,
    wave: str,
    *,
    df_cat: pd.DataFrame | None = None,
    screener_mode: str = "eq_yes",
    root: Path | None = None,
    maps: Mapping[str, Any] | None = None,
) -> pd.DataFrame:
    """Simulate a wave's Section 8H ``s='produced'`` rows under ``eq_yes`` or ``ne_no``.

    Reproduces each wave's ``food_acquired.py`` produced-side transformations
    in memory without writing any files or mutating any caches.
    """
    spec = _validate_wave(wave)
    if screener_mode not in ("eq_yes", "ne_no"):
        raise ValueError(
            f"screener_mode must be 'eq_yes' or 'ne_no', got {screener_mode!r}"
        )
    if df_cat is not None and not df_cat.index.equals(df_num.index):
        raise ValueError(f"GhanaLSS {wave}: df_num and df_cat row indexes are misaligned")

    wave_maps = maps if maps is not None else _load_wave_maps(wave, root=root)
    status = _classify_screener_series(df_num, wave, df_cat=df_cat)
    keep_mask = status.eq("yes") if screener_mode == "eq_yes" else status.ne("no")
    keep_arr = keep_mask.to_numpy(dtype=bool)

    empty_idx = pd.MultiIndex.from_arrays(
        [
            pd.Index([], dtype="object"),
            pd.Index([], dtype="object"),
            pd.Index([], dtype="object"),
            pd.Index([], dtype="object"),
            pd.Index([], dtype="object"),
            pd.Index([], dtype="int64"),
        ],
        names=["t", "i", "j", "u", "s", "visit"],
    )
    if not keep_arr.any():
        return pd.DataFrame(
            {
                "Quantity": pd.Series(dtype="float64", index=empty_idx),
                "Expenditure": pd.Series(dtype="Float64", index=empty_idx),
                "Price": pd.Series(dtype="float64", index=empty_idx),
                "Derivation": pd.Series(dtype="string", index=empty_idx),
            }
        )

    sub_num = df_num.loc[keep_arr].copy()
    sub_cat = df_cat.loc[keep_arr].copy() if df_cat is not None else None
    umap = wave_maps["unit_map"]
    f8h = wave_maps["food_8h"]
    w2c = wave_maps.get("wave_to_country")

    if wave == "1998-99":
        sub_num["i"] = _build_hhid(wave, sub_num)
        known = {float(k): v for k, v in f8h.items()}
        sub_num["j"] = pd.to_numeric(sub_num["homagrcd"], errors="coerce").astype(float).map(known)
        sub_num = sub_num[sub_num["j"].notna()].copy()
        s8hq9_map = wave_maps["s8hq9_map"]
        sub_num["u"] = sub_num["s8hq9"].replace(s8hq9_map)
        sub_num["Price"] = pd.to_numeric(
            sub_num["s8hq10"].replace({"": np.nan, 0: np.nan}), errors="coerce"
        )
        vcols = {f"s8hq{v}": v - 1 for v in range(3, 9)}
        sub_num = sub_num.rename(columns=vcols)
        long = sub_num.melt(
            id_vars=["i", "j", "u", "Price"],
            value_vars=list(vcols.values()),
            var_name="visit",
            value_name="Quantity",
        )
        long["Quantity"] = pd.to_numeric(
            long["Quantity"].replace({"": np.nan, 0: np.nan}), errors="coerce"
        )
        long = long.dropna(subset=["Quantity", "u"])
        if long.empty:
            return pd.DataFrame(
                {
                    "Quantity": pd.Series(dtype="float64", index=empty_idx),
                    "Expenditure": pd.Series(dtype="Float64", index=empty_idx),
                    "Price": pd.Series(dtype="float64", index=empty_idx),
                    "Derivation": pd.Series(dtype="string", index=empty_idx),
                }
            )
        long = _reduce_duplicate_food_rows_fast(long, ["i", "j", "u", "visit"])
        long["t"] = wave
        long["s"] = "produced"
        long["u"] = long["u"].astype(str)
        long["visit"] = long["visit"].astype(int)
        long["Expenditure"] = np.nan
        fa = long.set_index(["t", "i", "j", "u", "s", "visit"])[
            ["Quantity", "Expenditure", "Price"]
        ].sort_index()
        fa = fa.rename(index=lambda x: umap.get(x, x), level="u")
        fa = _stamp_8h_farmgate(fa)
        return _apply_country_food_and_count_units(fa, wave, w2c)

    if wave == "2005-06":
        if sub_cat is None:
            raise ValueError("GhanaLSS 2005-06 simulation requires df_cat for unit labels")
        sub = sub_cat.copy()
        sub["i"] = _build_hhid(wave, sub_num)
        sub["j"] = pd.to_numeric(sub_num["foodcd"], errors="coerce").map(f8h)
        sub = sub[sub["j"].apply(lambda x: isinstance(x, str) and x.strip() != "")].copy()
        sub["u"] = sub["s8hq13"].astype(str)
        sub["Price"] = pd.to_numeric(sub_num.loc[sub.index, "s8hq14"], errors="coerce")
        vcols = {f"s8hq{v}": f"Quantity_v{v - 1}" for v in range(3, 13)}
        for raw_c, new_c in vcols.items():
            sub[new_c] = pd.to_numeric(sub_num.loc[sub.index, raw_c], errors="coerce")
        keep = ["i", "j", "u", "Price"] + list(vcols.values())
        y = sub[keep].replace({"": pd.NA, 0: np.nan})
        y = y.groupby(["i", "j", "u", "Price"]).sum(min_count=1).reset_index()
        if y.empty:
            return pd.DataFrame(
                {
                    "Quantity": pd.Series(dtype="float64", index=empty_idx),
                    "Expenditure": pd.Series(dtype="Float64", index=empty_idx),
                    "Price": pd.Series(dtype="float64", index=empty_idx),
                    "Derivation": pd.Series(dtype="string", index=empty_idx),
                }
            )
        y = pd.wide_to_long(y, ["Quantity"], ["i", "j", "u", "Price"], "visit", sep="_v")
        y = y.dropna(subset=["Quantity"]).reset_index()
        if y.empty:
            return pd.DataFrame(
                {
                    "Quantity": pd.Series(dtype="float64", index=empty_idx),
                    "Expenditure": pd.Series(dtype="Float64", index=empty_idx),
                    "Price": pd.Series(dtype="float64", index=empty_idx),
                    "Derivation": pd.Series(dtype="string", index=empty_idx),
                }
            )
        y = _reduce_duplicate_food_rows_fast(y, ["i", "j", "u", "visit"])
        y["t"] = wave
        y["s"] = "produced"
        y["visit"] = y["visit"].astype(int)
        y["Expenditure"] = np.nan
        fa = y.set_index(["t", "i", "j", "u", "s", "visit"])[
            ["Quantity", "Expenditure", "Price"]
        ].dropna(how="all")
        fa = fa.rename(index=lambda x: umap.get(x, x), level="u")
        fa = _stamp_8h_farmgate(fa)
        return _apply_country_food_and_count_units(fa, wave, w2c)

    if wave == "2012-13":
        if sub_cat is None:
            raise ValueError("GhanaLSS 2012-13 simulation requires df_cat for labels")
        sub = sub_cat.copy()
        sub["j"] = pd.to_numeric(sub_num["foodcd"], errors="coerce").map(f8h)
        known = sub["j"].astype("string").str.strip().fillna("").ne("")
        # Match the GLSS6 producer on affirmative answers in both scenarios.
        # A hypothetical blank-screen addition can still lack an item.
        if (status.loc[keep_arr].eq("yes") & ~known).any():
            raise ValueError("GLSS6 affirmative foodcd missing from Code_8h")
        sub = sub[known].copy()
        sub["i"] = sub_num.loc[sub.index, "hid"]
        sub["u"] = sub["s8hq9"].astype(str)
        sub["Price"] = pd.to_numeric(sub_num.loc[sub.index, "s8hq10"], errors="coerce")
        qty_cols = {f"s8hq{v}": f"Quantity_{v - 1}" for v in range(3, 9)}
        for raw_c, new_c in qty_cols.items():
            sub[new_c] = pd.to_numeric(sub_num.loc[sub.index, raw_c], errors="coerce")
        keep = ["i", "j", "u", "Price"] + list(qty_cols.values())
        prod = sub[keep].replace({"": pd.NA, 0: np.nan})
        prod["u"] = prod["u"].astype(str)
        agg = {c: "sum" for c in qty_cols.values()}
        agg["Price"] = "mean"
        prod = prod.groupby(["i", "j", "u"], as_index=False).agg(agg)
        if prod.empty:
            return pd.DataFrame(
                {
                    "Quantity": pd.Series(dtype="float64", index=empty_idx),
                    "Expenditure": pd.Series(dtype="Float64", index=empty_idx),
                    "Price": pd.Series(dtype="float64", index=empty_idx),
                    "Derivation": pd.Series(dtype="string", index=empty_idx),
                }
            )
        prod = pd.wide_to_long(
            prod, stubnames=["Quantity"], i=["i", "j", "u"], j="visit", sep="_", suffix=r"\d+"
        ).reset_index()
        prod = prod[prod["Quantity"].notna() & (prod["Quantity"] != 0)].copy()
        if prod.empty:
            return pd.DataFrame(
                {
                    "Quantity": pd.Series(dtype="float64", index=empty_idx),
                    "Expenditure": pd.Series(dtype="Float64", index=empty_idx),
                    "Price": pd.Series(dtype="float64", index=empty_idx),
                    "Derivation": pd.Series(dtype="string", index=empty_idx),
                }
            )
        prod["t"] = wave
        prod["s"] = "produced"
        prod["visit"] = prod["visit"].astype(int)
        prod["Expenditure"] = np.nan
        fa = prod.set_index(["t", "i", "j", "u", "s", "visit"])[
            ["Quantity", "Expenditure", "Price"]
        ].replace(0, np.nan).dropna(how="all")
        fa = fa.rename(index=lambda x: umap.get(x, x), level="u")
        fa = _stamp_8h_farmgate(fa)
        return _apply_country_food_and_count_units(fa, wave, w2c)

    if wave == "2016-17":
        if sub_cat is None:
            raise ValueError("GhanaLSS 2016-17 simulation requires df_cat for unit labels")
        i_vals = _build_hhid(wave, sub_num).to_numpy()
        j_vals = sub_num["foodcd"].apply(lambda x: f8h.get(format_id(x), "")).to_numpy()
        frames = []
        for qn, cal_visit in zip(range(3, 9), spec["calendar_visits"]):
            raw_u = sub_cat[f"s8hq{qn}u"]
            u_vals = raw_u.apply(lambda v: _decode_unit_2016(v, umap)).to_numpy(dtype=object)
            u_vals = np.where(_blank_code_mask(raw_u), U_UNKNOWN, u_vals)
            part = pd.DataFrame(
                {
                    "Quantity": pd.to_numeric(sub_num[f"s8hq{qn}q"], errors="coerce").to_numpy(),
                    "Price": pd.to_numeric(sub_num[f"s8hq{qn}p"], errors="coerce").to_numpy(),
                    "u": u_vals,
                    "i": i_vals,
                    "j": j_vals,
                    "visit": cal_visit,
                }
            )
            frames.append(part)
        out = pd.concat(frames, ignore_index=True)
        out = out.replace({"": pd.NA, 0: np.nan})
        out = out[out["j"].notna() & (out["j"] != "")].copy()
        if out.empty:
            return pd.DataFrame(
                {
                    "Quantity": pd.Series(dtype="float64", index=empty_idx),
                    "Expenditure": pd.Series(dtype="Float64", index=empty_idx),
                    "Price": pd.Series(dtype="float64", index=empty_idx),
                    "Derivation": pd.Series(dtype="string", index=empty_idx),
                }
            )
        out["t"] = wave
        out["s"] = "produced"
        out["visit"] = out["visit"].astype(int)
        out["Expenditure"] = np.nan
        idx = ["t", "i", "j", "u", "s", "visit"]
        fa = (
            out.groupby(idx, dropna=False)[["Quantity", "Expenditure", "Price"]]
            .sum(min_count=1)
            .dropna(how="all")
        )
        fa = _stamp_8h_farmgate(fa)
        return _apply_country_food_and_count_units(fa, wave, w2c)

    raise ValueError(f"Unsupported wave {wave!r}")


def compute_nutrition_from_acquired(
    fa: pd.DataFrame,
    *,
    fct: pd.DataFrame,
    by_wave: pd.DataFrame,
    by_label: Mapping[str, str],
    no_kg: Sequence[tuple[str, str]] | None = None,
    unit_kg: Mapping[str, float] | None = None,
) -> tuple[pd.DataFrame, pd.Series]:
    """Reproduce ``GhanaLSS/_/nutrition.py`` in memory on a ``food_acquired`` frame."""
    u = fa.index.get_level_values("u").astype(str).str.strip().str.lower()
    fa_phys = fa[~u.isin(NON_PHYSICAL_UNITS)]
    if fa_phys.empty:
        empty_n = pd.DataFrame(
            columns=fct.columns,
            index=pd.MultiIndex.from_arrays([[], []], names=["i", "t"]),
            dtype="float64",
        )
        empty_q = pd.Series(
            dtype="float64",
            index=pd.MultiIndex.from_arrays([[], [], []], names=["i", "t", "j"]),
            name="Quantity",
        )
        return empty_n, empty_q

    q = food_quantities_from_acquired(
        fa_phys, units="kgs", no_kg=no_kg, unit_kg=unit_kg
    )
    kg = q.index.get_level_values("u").astype(str).str.lower() == "kg"
    q = q[kg]
    q_ser = q["Quantity"] if isinstance(q, pd.DataFrame) else q
    q_grouped = q_ser.groupby(["i", "t", "j"]).sum()

    d = q_grouped.rename("Quantity").reset_index()
    d = d.merge(by_wave[["t", "j", "FCT Code"]], on=["t", "j"], how="left")
    fallback = d["j"].map(by_label)
    d["FCT Code"] = d["FCT Code"].where(d["FCT Code"].notna(), fallback).fillna("")
    mapped = d[d["FCT Code"].isin(fct.index)]
    if mapped.empty:
        empty_n = pd.DataFrame(
            columns=fct.columns,
            index=pd.MultiIndex.from_arrays([[], []], names=["i", "t"]),
            dtype="float64",
        )
        return empty_n, q_grouped

    m = mapped.groupby(["i", "t", "FCT Code"])["Quantity"].sum().unstack("FCT Code")
    m = m.reindex(columns=fct.index).fillna(0.0)
    nut = (m @ fct).astype("float64")
    nut.columns.name = None
    return nut, q_grouped


def _fa_metrics(fa: pd.DataFrame) -> dict[str, Any]:
    s_vals = fa.index.get_level_values("s")
    t_vals = fa.index.get_level_values("t")
    q = pd.to_numeric(fa["Quantity"], errors="coerce")
    e = pd.to_numeric(fa["Expenditure"], errors="coerce")
    prod = s_vals == "produced"
    stamped = (
        fa["Derivation"].astype("string").str.split("+", regex=False)
        .map(lambda ks: isinstance(ks, list) and DERIVATION_8H in ks)
        .to_numpy(dtype=bool)
        if "Derivation" in fa.columns
        else np.zeros(len(fa), dtype=bool)
    )
    per_wave = {}
    for w in sorted(set(t_vals)):
        mw = t_vals == w
        mp = mw & prod
        per_wave[str(w)] = {
            "rows": int(mw.sum()),
            "produced_rows": int(mp.sum()),
            "stamped_8h_rows": int((mw & stamped).sum()),
            "sum_Q": float(q[mw].sum()),
            "sum_Q_produced": float(q[mp].sum()),
            "sum_E": float(e[mw].sum()),
            "sum_E_produced": float(e[mp].sum()),
        }
    return {
        "rows": int(len(fa)),
        "produced_rows": int(prod.sum()),
        "stamped_8h_rows": int(stamped.sum()),
        "sum_Q": float(q.sum()),
        "sum_Q_produced": float(q[prod].sum()),
        "sum_E": float(e.sum()),
        "sum_E_produced": float(e[prod].sum()),
        "by_wave": per_wave,
    }


def _fe_metrics(fe: pd.DataFrame) -> dict[str, Any]:
    t_vals = fe.index.get_level_values("t")
    i_vals = fe.index.get_level_values("i")
    e = pd.to_numeric(fe["Expenditure"], errors="coerce")
    per_wave = {}
    for w in sorted(set(t_vals)):
        mw = t_vals == w
        per_wave[str(w)] = {
            "rows": int(mw.sum()),
            "households": int(pd.Index(i_vals[mw]).nunique()),
            "sum_E": float(e[mw].sum()),
        }
    return {
        "rows": int(len(fe)),
        "households": int(pd.Index(i_vals).nunique()),
        "sum_E": float(e.sum()),
        "by_wave": per_wave,
    }


def _fq_metrics(fq: pd.DataFrame) -> dict[str, Any]:
    t_vals = fq.index.get_level_values("t")
    u_vals = fq.index.get_level_values("u").astype(str).str.lower()
    kg_mask = u_vals == "kg"
    q = pd.to_numeric(fq["Quantity"], errors="coerce")
    per_wave = {}
    for w in sorted(set(t_vals)):
        mw = t_vals == w
        mk = mw & kg_mask
        per_wave[str(w)] = {
            "rows": int(mw.sum()),
            "kg_rows": int(mk.sum()),
            "sum_kg": float(q[mk].sum()),
        }
    return {
        "rows": int(len(fq)),
        "kg_rows": int(kg_mask.sum()),
        "sum_kg": float(q[kg_mask].sum()),
        "kg_factor_sources": dict(fq.attrs.get("kg_factor_sources", {})),
        "by_wave": per_wave,
    }


def _nut_metrics(nut: pd.DataFrame, q_kg: pd.Series) -> dict[str, Any]:
    t_n = nut.index.get_level_values("t") if len(nut) else pd.Index([])
    t_q = q_kg.index.get_level_values("t") if len(q_kg) else pd.Index([])
    waves = sorted(set(t_n) | set(t_q))
    energy_col = "Energy" if "Energy" in nut.columns else (nut.columns[0] if len(nut.columns) else None)
    per_wave = {}
    for w in waves:
        mn = t_n == w if len(nut) else np.zeros(0, dtype=bool)
        mq = t_q == w if len(q_kg) else np.zeros(0, dtype=bool)
        per_wave[str(w)] = {
            "rows": int(mn.sum()),
            "kg_entering_fct": float(q_kg[mq].sum()) if len(q_kg) else 0.0,
            "sum_energy_kcal": float(nut.loc[mn, energy_col].sum()) if (energy_col and len(nut)) else 0.0,
        }
    return {
        "rows": int(len(nut)),
        "kg_entering_fct": float(q_kg.sum()) if len(q_kg) else 0.0,
        "sum_energy_kcal": float(nut[energy_col].sum()) if (energy_col and len(nut)) else 0.0,
        "by_wave": per_wave,
    }


def _delta_dict(before: Mapping[str, Any], after: Mapping[str, Any]) -> dict[str, Any]:
    """Compute scalar ``after - before`` deltas recursively across matching keys."""
    out: dict[str, Any] = {}
    keys = sorted(set(before) | set(after))
    for k in keys:
        bv, av = before.get(k), after.get(k)
        if isinstance(bv, Mapping) and isinstance(av, Mapping):
            out[k] = _delta_dict(bv, av)
        elif isinstance(bv, (int, float)) and isinstance(av, (int, float)):
            diff = av - bv
            out[k] = int(diff) if (isinstance(bv, int) and isinstance(av, int)) else float(diff)
    return out


def _evaluate_downstream(
    fa: pd.DataFrame,
    *,
    no_kg: Sequence[tuple[str, str]] | None = None,
    unit_kg: Mapping[str, float] | None = None,
    fct: pd.DataFrame | None = None,
    by_wave: pd.DataFrame | None = None,
    by_label: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Compute all downstream metrics for a single ``food_acquired`` frame once."""
    fe_pur = food_expenditures_from_acquired(fa, basis="purchased")
    fe_tot = food_expenditures_from_acquired(fa, basis="total")
    fq = food_quantities_from_acquired(fa, units="kgs", no_kg=no_kg, unit_kg=unit_kg)
    out: dict[str, Any] = {
        "food_acquired": _fa_metrics(fa),
        "food_expenditures_purchased": _fe_metrics(fe_pur),
        "food_expenditures_total": _fe_metrics(fe_tot),
        "food_quantities_kgs": _fq_metrics(fq),
        "nutrition_metrics": None,
        "nutrition_frame": None,
    }
    if fct is not None and by_wave is not None and by_label is not None:
        nut, qn = compute_nutrition_from_acquired(
            fa, fct=fct, by_wave=by_wave, by_label=by_label, no_kg=no_kg,
            unit_kg=unit_kg,
        )
        out["nutrition_metrics"] = _nut_metrics(nut, qn)
        out["nutrition_frame"] = nut
    return out


def _compare_evaluated_downstream(
    ev_before: Mapping[str, Any],
    ev_after: Mapping[str, Any],
) -> dict[str, Any]:
    """Build before/after/delta summary from two :func:`_evaluate_downstream` payloads."""
    res: dict[str, Any] = {}
    for key in (
        "food_acquired",
        "food_expenditures_purchased",
        "food_expenditures_total",
        "food_quantities_kgs",
    ):
        res[key] = {
            "before": ev_before[key],
            "after": ev_after[key],
            "delta": _delta_dict(ev_before[key], ev_after[key]),
        }
    if (
        ev_before["nutrition_metrics"] is not None
        and ev_after["nutrition_metrics"] is not None
    ):
        nut_b = ev_before["nutrition_frame"]
        nut_a = ev_after["nutrition_frame"]
        if nut_b is nut_a:
            max_abs = 0.0
        else:
            all_idx = nut_b.index.union(nut_a.index)
            if len(all_idx):
                diff_df = (
                    nut_a.reindex(all_idx).fillna(0.0)
                    - nut_b.reindex(all_idx).fillna(0.0)
                ).abs()
                max_abs = float(diff_df.to_numpy().max())
            else:
                max_abs = 0.0
        res["nutrition"] = {
            "before": ev_before["nutrition_metrics"],
            "after": ev_after["nutrition_metrics"],
            "delta": _delta_dict(
                ev_before["nutrition_metrics"], ev_after["nutrition_metrics"]
            ),
            "max_abs_cell_diff": max_abs,
        }
    return res


def compare_downstream_counterfactual(
    fa_before: pd.DataFrame,
    fa_after: pd.DataFrame,
    *,
    no_kg: Sequence[tuple[str, str]] | None = None,
    unit_kg: Mapping[str, float] | None = None,
    fct: pd.DataFrame | None = None,
    by_wave: pd.DataFrame | None = None,
    by_label: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    """Evaluate before vs after counterfactual impact across all downstream food tables."""
    ev_before = _evaluate_downstream(
        fa_before, no_kg=no_kg, unit_kg=unit_kg, fct=fct, by_wave=by_wave,
            by_label=by_label
    )
    if fa_before is fa_after or fa_before.equals(fa_after):
        ev_after = ev_before
    else:
        ev_after = _evaluate_downstream(
            fa_after, no_kg=no_kg, unit_kg=unit_kg, fct=fct, by_wave=by_wave,
            by_label=by_label
        )
    return _compare_evaluated_downstream(ev_before, ev_after)


def _attach_cluster_v(
    prod_df: pd.DataFrame, sample_v_map: Mapping[tuple[str, str], Any]
) -> pd.DataFrame:
    """Insert ``v`` index level matching ``Country.food_acquired``'s ``(t, v, i, j, u, s, visit)``."""
    if prod_df.empty:
        empty_idx = pd.MultiIndex.from_arrays(
            [
                pd.Index([], dtype="object"),
                pd.Index([], dtype="object"),
                pd.Index([], dtype="object"),
                pd.Index([], dtype="object"),
                pd.Index([], dtype="object"),
                pd.Index([], dtype="object"),
                pd.Index([], dtype="int64"),
            ],
            names=["t", "v", "i", "j", "u", "s", "visit"],
        )
        return pd.DataFrame(columns=prod_df.columns, index=empty_idx)
    reset = prod_df.reset_index()
    reset["v"] = [
        sample_v_map.get((str(t), str(i)), pd.NA)
        for t, i in zip(reset["t"], reset["i"])
    ]
    return reset.set_index(["t", "v", "i", "j", "u", "s", "visit"])[
        list(prod_df.columns)
    ].sort_index()


def _verify_simulation_matches_served(
    sim_prod: pd.DataFrame, served_fa: pd.DataFrame, wave: str
) -> dict[str, Any]:
    """Compare simulated produced rows against served ``Country.food_acquired`` for *wave*."""
    idx_cols = ["t", "i", "j", "u", "s", "visit"]
    served_w = served_fa[
        (served_fa.index.get_level_values("t") == wave)
        & (served_fa.index.get_level_values("s") == "produced")
    ]
    s_cmp = (
        served_w.reset_index()
        .set_index(idx_cols)[["Quantity", "Expenditure", "Price", "Derivation"]]
        .sort_index()
    )
    m_cmp = sim_prod.sort_index()[["Quantity", "Expenditure", "Price", "Derivation"]]
    index_equal = bool(s_cmp.index.equals(m_cmp.index))
    max_q = (
        float(
            (
                pd.to_numeric(s_cmp["Quantity"], errors="coerce")
                - pd.to_numeric(m_cmp["Quantity"], errors="coerce")
            )
            .abs()
            .fillna(0.0)
            .max()
        )
        if index_equal and len(s_cmp)
        else float("nan")
    )
    max_e = (
        float(
            (
                pd.to_numeric(s_cmp["Expenditure"], errors="coerce")
                - pd.to_numeric(m_cmp["Expenditure"], errors="coerce")
            )
            .abs()
            .fillna(0.0)
            .max()
        )
        if index_equal and len(s_cmp)
        else float("nan")
    )
    max_p = (
        float(
            (
                pd.to_numeric(s_cmp["Price"], errors="coerce")
                - pd.to_numeric(m_cmp["Price"], errors="coerce")
            )
            .abs()
            .fillna(0.0)
            .max()
        )
        if index_equal and len(s_cmp)
        else float("nan")
    )
    deriv_equal = (
        bool(s_cmp["Derivation"].fillna("").equals(m_cmp["Derivation"].fillna("")))
        if index_equal
        else False
    )
    return {
        "wave": wave,
        "served_rows": int(len(s_cmp)),
        "simulated_rows": int(len(m_cmp)),
        "index_equal": index_equal,
        "max_abs_Q_diff": max_q,
        "max_abs_E_diff": max_e,
        "max_abs_P_diff": max_p,
        "derivation_equal": deriv_equal,
    }


def audit_wave_8h_screener_held(
    wave: str, *, root: Path | None = None
) -> dict[str, Any]:
    """Run Step-1 raw Section 8H screener × payload audit on held microdata for *wave*."""
    spec = _validate_wave(wave)
    base = Path(root) if root is not None else countries_root()
    path = str(base / "GhanaLSS" / wave / spec["rel_path"])
    df_num = get_dataframe(path, convert_categoricals=False)
    df_cat = (
        get_dataframe(path, convert_categoricals=True)
        if (spec["labelled_screener"] or wave == "2016-17")
        else None
    )
    maps = _load_wave_maps(wave, root=base)
    classified = classify_8h_screener_rows(df_num, wave, df_cat=df_cat, maps=maps)
    summary = summarize_8h_screener_partition(classified, wave)
    return {
        "summary": summary,
        "classified": classified,
        "maps": maps,
    }


def audit_ghanalss_8h_blank_screeners_held(
    waves: Sequence[str] = AUDIT_WAVES,
    *,
    include_counterfactual: bool = True,
    root: Path | None = None,
) -> dict[str, Any]:
    """Run full Step-1 (all waves) and Step-3 counterfactual audits on held microdata."""
    import lsms_library as ll

    base = Path(root) if root is not None else countries_root()
    wave_list = tuple(waves)
    for w in wave_list:
        _validate_wave(w)

    step1: dict[str, dict[str, Any]] = {}
    raw_frames: dict[str, tuple[pd.DataFrame, pd.DataFrame | None, dict[str, Any]]] = {}
    for w in wave_list:
        spec = WAVE_SPECS[w]
        path = str(base / "GhanaLSS" / w / spec["rel_path"])
        df_num = get_dataframe(path, convert_categoricals=False)
        df_cat = (
            get_dataframe(path, convert_categoricals=True)
            if (spec["labelled_screener"] or w == "2016-17")
            else None
        )
        maps = _load_wave_maps(w, root=base)
        classified = classify_8h_screener_rows(df_num, w, df_cat=df_cat, maps=maps)
        step1[w] = summarize_8h_screener_partition(classified, w)
        raw_frames[w] = (df_num, df_cat, maps)

    result: dict[str, Any] = {
        "waves": wave_list,
        "step1": step1,
    }
    if not include_counterfactual:
        return result

    country = ll.Country("GhanaLSS")
    served_wave_frames: list[pd.DataFrame] = []
    sample_v_map: dict[tuple[str, str], Any] = {}
    for w in wave_list:
        s_w = country[w].sample().reset_index()
        t_col = s_w["t"] if "t" in s_w.columns else pd.Series([w] * len(s_w))
        for t_val, i_val, v_val in zip(t_col, s_w["i"], s_w["v"]):
            sample_v_map[(str(t_val), str(i_val))] = v_val
        fa_w = country[w].food_acquired()
        served_wave_frames.append(_attach_cluster_v(fa_w, sample_v_map))
    served_fa = pd.concat(served_wave_frames).sort_index()

    sim_eq_yes: dict[str, pd.DataFrame] = {}
    sim_ne_no: dict[str, pd.DataFrame] = {}
    parity_checks: dict[str, dict[str, Any]] = {}
    for w in wave_list:
        df_num, df_cat, maps = raw_frames[w]
        sim_eq_yes[w] = simulate_wave_produced_counterfactual(
            df_num, w, df_cat=df_cat, screener_mode="eq_yes", root=base, maps=maps
        )
        sim_ne_no[w] = simulate_wave_produced_counterfactual(
            df_num, w, df_cat=df_cat, screener_mode="ne_no", root=base, maps=maps
        )
        current_sim = (
            sim_eq_yes[w] if WAVE_SPECS[w]["current_rule"] == "eq_yes" else sim_ne_no[w]
        )
        parity_checks[w] = _verify_simulation_matches_served(current_sim, served_fa, w)

    no_kg = _load_no_kg_cells(root=base)
    unit_kg = _load_unit_kg(root=base)
    fct, by_wave, by_label = _load_nutrition_tables(root=base)

    # Purchased slice stays identical across screener counterfactuals.
    purchased_slice = served_fa[
        served_fa.index.get_level_values("s") != "produced"
    ]

    def _assemble(mode_by_wave: Mapping[str, str]) -> pd.DataFrame:
        parts = [purchased_slice]
        for w in wave_list:
            sim_w = sim_eq_yes[w] if mode_by_wave[w] == "eq_yes" else sim_ne_no[w]
            parts.append(_attach_cluster_v(sim_w, sample_v_map))
        return pd.concat(parts).sort_index()

    # Counterfactual A: Align GLSS4-6 (1998-99, 2005-06, 2012-13) from eq_yes -> ne_no
    # while holding GLSS7 (2016-17) at its current ne_no rule.
    modes_current = {w: WAVE_SPECS[w]["current_rule"] for w in wave_list}
    modes_all_ne_no = {w: "ne_no" for w in wave_list}
    fa_current = _assemble(modes_current)
    fa_aligned = _assemble(modes_all_ne_no)

    ev_current = _evaluate_downstream(
        fa_current, no_kg=no_kg, unit_kg=unit_kg, fct=fct, by_wave=by_wave,
            by_label=by_label
    )
    ev_aligned = (
        ev_current
        if fa_aligned.equals(fa_current)
        else _evaluate_downstream(
            fa_aligned, no_kg=no_kg, unit_kg=unit_kg, fct=fct, by_wave=by_wave,
            by_label=by_label
        )
    )
    cf_pre_glss7 = _compare_evaluated_downstream(ev_current, ev_aligned)

    # Counterfactual B (reference control): GLSS7 (2016-17) eq_yes -> ne_no
    # while holding GLSS4-6 at eq_yes.
    cf_glss7_control = None
    if REFERENCE_CONTROL_WAVE in wave_list:
        modes_all_eq_yes = {w: "eq_yes" for w in wave_list}
        fa_glss7_eq_yes = _assemble(modes_all_eq_yes)
        ev_glss7_eq_yes = (
            ev_current
            if fa_glss7_eq_yes.equals(fa_current)
            else _evaluate_downstream(
                fa_glss7_eq_yes, no_kg=no_kg, unit_kg=unit_kg, fct=fct, by_wave=by_wave,
            by_label=by_label
            )
        )
        cf_glss7_control = _compare_evaluated_downstream(ev_glss7_eq_yes, ev_current)

    result["parity_checks"] = parity_checks
    result["counterfactual_pre_glss7_alignment"] = cf_pre_glss7
    result["counterfactual_glss7_1140_control"] = cf_glss7_control
    return result
