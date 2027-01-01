"""Out-of-sample & R32 valuation audit for Burkina Faso harvest containers (GH #1976).

Standalone diagnostic module for the Tier-C pre-ruling evidence requested by
GH #1976 on the three unconverted Burkina Faso EHCVM sized harvest containers:
``Sac gros`` (code 6, nominal 100 kg), ``Sac moyen`` (code 5, nominal 50 kg),
and ``Tine`` (code 4, nominal 20 kg).  ``Autres (à préciser)`` (code 7) is out
of scope.

**Zero-mutation / zero-cache-hash contract:** this module is intentionally NOT
imported by ``lsms_library/__init__.py``, ``country.py``, ``transformations.py``,
or any Burkina Faso runtime builder / ``mapping.py``.

**The ruling has since landed** (31 December 2026: ``Sac gros`` 100 kg, ``Tine``
20 kg), so :func:`run_full_audit` no longer reproduces the pre-ruling scenario
table.  :func:`simulate_harvest_and_yield_impact` fills only a missing
``Quantity_kg``, and ``crop_production`` now arrives with both containers filled:
``a_current`` is the ruled result and every scenario keeps the served tins.  To
recover the table, first blank ``Quantity_kg``, on a copy, on the rows keyed
``Burkina_Faso::crop_production::harvest-container-kg``.

All held-data reads go through :func:`lsms_library.local_tools.get_dataframe`
and :func:`lsms_library.local_tools.get_categorical_mapping` (``STANDING.md`` §4).
Pure analytical helpers operate on plain DataFrames so offline unit tests can
verify every metric, filter, and acceptance-bar decision without survey files.
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
from typing import Mapping, Sequence

import numpy as np
import pandas as pd

TARGET_CONTAINERS: tuple[str, ...] = ("Sac gros", "Sac moyen", "Tine")
NOMINAL_KG: dict[str, float] = {
    "Sac gros": 100.0,
    "Sac moyen": 50.0,
    "Tine": 20.0,
}
EMC_UNIT_TO_CANONICAL: dict[str, str] = {
    "Sac gros (100kg)": "Sac gros",
    "Sac moyen (50kg)": "Sac moyen",
    "Tine": "Tine",
}
EHCVM_UNIT_CODE_TO_NAME: dict[int, str] = {
    1: "Kg",
    4: "Tine",
    5: "Sac moyen",
    6: "Sac gros",
}
# Burkina_Faso/_/categorical_mapping.org::harmonize_crop_condition_ehcvm1
CONDITION_CODE_FOLD: dict[int, str] = {
    1: "unshelled",
    2: "shelled",
    3: "shelled",
    4: "unshelled",
    5: "shell_not_applicable",
}
CONDITION_CODE_NATIVE: dict[int, str] = {
    1: "Epis",
    2: "Grain",
    3: "Décortiqué",
    4: "Non-décortiqué",
    5: "Non concerné",
}
S16D_UNKNOWN_CODE: int = 9999
REPORTED_FACTOR_MAX_KG: float = 250.0

#: Pre-stated acceptance bar (.coder/ledger/1976-burkina-harvest-containers.md §5).
PRE_STATED_BAR: dict[str, object] = {
    "oos_max_abs_med_log_ratio": 0.15,
    "oos_min_within_075_133_pct": 70.0,
    "oos_min_within_05_20_pct": 85.0,
    "oos_max_med_abs_log": 0.20,
    "oos_crop_state_ratio_band": (0.75, 1.25),
    "r32_med_ratio_band": (0.80, 1.20),
    "r32_strict_ratio_band": (0.85, 1.15),
    "r32_kg_weighted_band": (0.75, 1.20),
    "r32_min_within_05_20_pct": 75.0,
}


def _positive_finite(series: pd.Series) -> pd.Series:
    vals = pd.to_numeric(series, errors="coerce").astype("float64")
    return vals.where(np.isfinite(vals) & vals.gt(0))


def _ratio_metrics(obs: np.ndarray, pred: np.ndarray) -> dict[str, float]:
    ok = np.isfinite(obs) & (obs > 0) & np.isfinite(pred) & (pred > 0)
    obs, pred = obs[ok], pred[ok]
    if len(obs) == 0:
        return {
            "n": 0,
            "med_obs": np.nan,
            "q25_obs": np.nan,
            "q75_obs": np.nan,
            "mode_obs": np.nan,
            "mode_pct": np.nan,
            "med_ratio": np.nan,
            "med_log_ratio": np.nan,
            "med_abs_log": np.nan,
            "rel_mae": np.nan,
            "in_075_133_pct": np.nan,
            "in_05_20_pct": np.nan,
        }
    ratio = obs / pred
    log_r = np.log(ratio)
    rounded = pd.Series(obs).round(4)
    mode_val = float(rounded.mode().iloc[0])
    mode_pct = 100.0 * float(np.isclose(obs, mode_val, rtol=1e-6, atol=1e-4).mean())
    return {
        "n": int(len(obs)),
        "med_obs": float(np.median(obs)),
        "q25_obs": float(np.percentile(obs, 25)),
        "q75_obs": float(np.percentile(obs, 75)),
        "mode_obs": mode_val,
        "mode_pct": mode_pct,
        "med_ratio": float(np.median(ratio)),
        "med_log_ratio": float(np.median(log_r)),
        "med_abs_log": float(np.median(np.abs(log_r))),
        "rel_mae": float(np.median(np.abs(obs - pred) / obs)),
        "in_075_133_pct": 100.0 * float(((ratio >= 0.75) & (ratio <= 4.0 / 3.0)).mean()),
        "in_05_20_pct": 100.0 * float(((ratio >= 0.5) & (ratio <= 2.0)).mean()),
    }


def audit_emc_y09c(
    emc_df: pd.DataFrame,
    *,
    qty_col: str = "Y09A",
    unit_col: str = "Y09B",
    kg_col: str = "Y09C",
    crop_col: str = "crop",
    nominal_kg: Mapping[str, float] = NOMINAL_KG,
    unit_aliases: Mapping[str, str] = EMC_UNIT_TO_CANONICAL,
    min_crop_n: int = 30,
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, dict[str, float]]]:
    """Audit 2014 EMC ``Y09C`` (kg per one unit) vs ``Y09A`` for target containers.

    Separates genuine per-unit reports from line-total entries (``Y09A != 1``
    with ``Y09C == Y09A * nominal`` or ``Y09C > 1.5 * nominal`` and
    ``Y09C / Y09A`` within ``[0.5, 1.5]`` of nominal) and factors above the
    250 kg reported-factor ceiling.

    Returns ``(unit_summary, crop_summary, clean_crop_medians)``.
    """
    work = pd.DataFrame({
        "qty": _positive_finite(emc_df[qty_col]),
        "kg": _positive_finite(emc_df[kg_col]),
        "unit_raw": emc_df[unit_col].astype("string").str.strip(),
        "crop": emc_df[crop_col].astype("string").str.strip(),
    })
    work["unit"] = work["unit_raw"].map(lambda u: unit_aliases.get(u, u) if pd.notna(u) else pd.NA)
    work = work[work["unit"].isin(list(nominal_kg)) & work["qty"].notna() & work["kg"].notna()].copy()

    unit_rows = []
    crop_rows = []
    clean_crop_medians: dict[str, dict[str, float]] = {}

    for unit, nom in nominal_kg.items():
        sub = work[work["unit"] == unit].copy()
        if sub.empty:
            clean_crop_medians[unit] = {}
            continue
        exact_nom = sub["kg"].eq(nom)
        exact_total = sub["qty"].ne(1.0) & np.isclose(sub["kg"], sub["qty"] * nom, rtol=1e-9, atol=1e-9)
        looks_total = (
            sub["qty"].gt(1.0)
            & sub["kg"].gt(1.5 * nom)
            & (sub["kg"] / sub["qty"]).between(0.5 * nom, 1.5 * nom)
        )
        above_250 = sub["kg"].gt(REPORTED_FACTOR_MAX_KG)
        clean = sub[~looks_total & ~above_250]

        mode_val = float(sub["kg"].mode().iloc[0])
        unit_rows.append({
            "unit": unit,
            "nominal_kg": float(nom),
            "n": int(len(sub)),
            "med_all": float(sub["kg"].median()),
            "q25_all": float(sub["kg"].quantile(0.25)),
            "q75_all": float(sub["kg"].quantile(0.75)),
            "p10_all": float(sub["kg"].quantile(0.10)),
            "p90_all": float(sub["kg"].quantile(0.90)),
            "mode": mode_val,
            "mode_pct": 100.0 * float(sub["kg"].eq(mode_val).mean()),
            "exact_nom_n": int(exact_nom.sum()),
            "exact_nom_pct": 100.0 * float(exact_nom.mean()),
            "exact_line_total_n": int(exact_total.sum()),
            "looks_line_total_n": int(looks_total.sum()),
            "above_250_n": int(above_250.sum()),
            "n_clean": int(len(clean)),
            "med_clean": float(clean["kg"].median()) if len(clean) else np.nan,
            "q25_clean": float(clean["kg"].quantile(0.25)) if len(clean) else np.nan,
            "q75_clean": float(clean["kg"].quantile(0.75)) if len(clean) else np.nan,
            "mean_clean": float(clean["kg"].mean()) if len(clean) else np.nan,
        })

        crop_medians_for_unit: dict[str, float] = {}
        sub = sub.assign(
            _exact_nom=exact_nom,
            _exact_total=exact_total,
            _looks_total=looks_total,
            _above_250=above_250,
            _is_clean=(~looks_total & ~above_250),
        )
        for crop, grp in sub.groupby("crop", dropna=True):
            cln = grp[grp["_is_clean"]]
            med_cln = float(cln["kg"].median()) if len(cln) else np.nan
            if len(cln) >= min_crop_n and np.isfinite(med_cln):
                crop_medians_for_unit[str(crop)] = med_cln
            crop_rows.append({
                "unit": unit,
                "crop": str(crop),
                "n": int(len(grp)),
                "med_all": float(grp["kg"].median()),
                "q25_all": float(grp["kg"].quantile(0.25)),
                "q75_all": float(grp["kg"].quantile(0.75)),
                "exact_nom_pct": 100.0 * float(grp["_exact_nom"].mean()),
                "exact_line_total_n": int(grp["_exact_total"].sum()),
                "looks_line_total_n": int(grp["_looks_total"].sum()),
                "above_250_n": int(grp["_above_250"].sum()),
                "n_clean": int(len(cln)),
                "med_clean": med_cln,
                "q25_clean": float(cln["kg"].quantile(0.25)) if len(cln) else np.nan,
                "q75_clean": float(cln["kg"].quantile(0.75)) if len(cln) else np.nan,
            })
        clean_crop_medians[unit] = crop_medians_for_unit

    unit_df = pd.DataFrame(unit_rows)
    crop_df = pd.DataFrame(crop_rows)
    if not crop_df.empty:
        crop_df = crop_df.sort_values(["unit", "n"], ascending=[True, False]).reset_index(drop=True)
    return unit_df, crop_df, clean_crop_medians


def evaluate_oos_kg_per_unit(
    df: pd.DataFrame,
    *,
    qty_col: str,
    kg_col: str,
    unit_col: str = "unit",
    crop_col: str = "crop",
    condition_col: str = "condition",
    nominal_kg: Mapping[str, float] = NOMINAL_KG,
    crop_rates: Mapping[str, Mapping[str, float]] | None = None,
    exclude_codes: Sequence[float] = (S16D_UNKNOWN_CODE,),
    min_group_n: int = 10,
) -> dict[str, pd.DataFrame]:
    """Evaluate observed ``kg_col / qty_col`` out of sample against candidate weights.

    Also detects rows where ``kg_col`` appears to record a *single* container's
    weight rather than the line total (``qty > 1``, ``kg`` within
    ``[0.75, 4/3]`` of nominal, and ``kg / qty < 0.5 * nominal``), and reports
    both raw and single-unit-excluded accuracy.
    """
    qty_raw = pd.to_numeric(df[qty_col], errors="coerce").astype("float64")
    kg_raw = pd.to_numeric(df[kg_col], errors="coerce").astype("float64")
    if exclude_codes:
        qty_raw = qty_raw.mask(qty_raw.isin(exclude_codes))
        kg_raw = kg_raw.mask(kg_raw.isin(exclude_codes))

    work = pd.DataFrame({
        "qty": qty_raw.where(np.isfinite(qty_raw) & qty_raw.gt(0)),
        "kg_total": kg_raw.where(np.isfinite(kg_raw) & kg_raw.gt(0)),
        "unit": df[unit_col].astype("string").str.strip(),
        "crop": df[crop_col].astype("string").str.strip() if crop_col in df else pd.Series(pd.NA, index=df.index, dtype="string"),
        "condition": df[condition_col].astype("string").str.strip() if condition_col in df else pd.Series("unknown_condition", index=df.index, dtype="string"),
    })
    work = work[work["unit"].isin(list(nominal_kg)) & work["qty"].notna() & work["kg_total"].notna()].copy()
    work["kg_per_unit"] = work["kg_total"] / work["qty"]
    work["nominal_kg"] = work["unit"].map(nominal_kg).astype("float64")

    if crop_rates:
        pred_crop = np.empty(len(work), dtype="float64")
        for idx, (u, c, nom) in enumerate(zip(work["unit"], work["crop"], work["nominal_kg"])):
            u_map = crop_rates.get(str(u), {})
            pred_crop[idx] = float(u_map.get(str(c), nom)) if pd.notna(c) else float(nom)
        work["pred_kg"] = pred_crop
    else:
        work["pred_kg"] = work["nominal_kg"]

    work["looks_single_unit_kg"] = (
        work["qty"].gt(1.0)
        & work["kg_total"].between(0.75 * work["nominal_kg"], (4.0 / 3.0) * work["nominal_kg"])
        & work["kg_per_unit"].lt(0.5 * work["nominal_kg"])
    )
    work["exact_nom_on_qty_gt1"] = work["qty"].gt(1.0) & np.isclose(
        work["kg_total"], work["nominal_kg"], rtol=1e-9, atol=1e-9
    )

    overall_rows = []
    cond_rows = []
    crop_rows = []
    crop_cond_rows = []

    for unit in nominal_kg:
        sub = work[work["unit"] == unit]
        if sub.empty:
            continue
        m = _ratio_metrics(sub["kg_per_unit"].to_numpy(), sub["pred_kg"].to_numpy())
        cln = sub[~sub["looks_single_unit_kg"]]
        m_cln = _ratio_metrics(cln["kg_per_unit"].to_numpy(), cln["pred_kg"].to_numpy())
        m.update({
            "unit": unit,
            "nominal_kg": float(nominal_kg[unit]),
            "pct_unshelled": 100.0 * float(sub["condition"].eq("unshelled").mean()),
            "looks_single_unit_n": int(sub["looks_single_unit_kg"].sum()),
            "exact_nom_on_qty_gt1_n": int(sub["exact_nom_on_qty_gt1"].sum()),
            "excl_single_n": int(m_cln["n"]),
            "excl_single_med_obs": m_cln["med_obs"],
            "excl_single_in_075_133_pct": m_cln["in_075_133_pct"],
            "excl_single_in_05_20_pct": m_cln["in_05_20_pct"],
        })
        overall_rows.append(m)

        for cond, grp in sub.groupby("condition", dropna=False):
            mc = _ratio_metrics(grp["kg_per_unit"].to_numpy(), grp["pred_kg"].to_numpy())
            mc.update({"unit": unit, "condition": str(cond)})
            cond_rows.append(mc)

        for crop, grp in sub.groupby("crop", dropna=True):
            if len(grp) < min_group_n:
                continue
            mg = _ratio_metrics(grp["kg_per_unit"].to_numpy(), grp["pred_kg"].to_numpy())
            mg.update({
                "unit": unit,
                "crop": str(crop),
                "pct_unshelled": 100.0 * float(grp["condition"].eq("unshelled").mean()),
            })
            crop_rows.append(mg)

        for (crop, cond), grp in sub.groupby(["crop", "condition"], dropna=True):
            if len(grp) < min_group_n:
                continue
            mcc = _ratio_metrics(grp["kg_per_unit"].to_numpy(), grp["pred_kg"].to_numpy())
            mcc.update({"unit": unit, "crop": str(crop), "condition": str(cond)})
            crop_cond_rows.append(mcc)

    out = {
        "overall": pd.DataFrame(overall_rows),
        "by_condition": pd.DataFrame(cond_rows),
        "by_crop": pd.DataFrame(crop_rows).sort_values(["unit", "n"], ascending=[True, False]).reset_index(drop=True)
        if crop_rows else pd.DataFrame(),
        "by_crop_condition": pd.DataFrame(crop_cond_rows).sort_values(["unit", "crop", "n"], ascending=[True, True, False]).reset_index(drop=True)
        if crop_cond_rows else pd.DataFrame(),
    }
    return out


def r32_valuation_crosscheck(
    sales_df: pd.DataFrame,
    *,
    qty_col: str = "qty_sold",
    unit_col: str = "unit",
    value_col: str = "val_sold",
    crop_col: str = "crop",
    condition_col: str = "condition",
    kg_unit: str = "Kg",
    nominal_kg: Mapping[str, float] = NOMINAL_KG,
    min_kg_n: int = 5,
    match_condition: bool = False,
    exclude_codes: Sequence[float] = (S16D_UNKNOWN_CODE,),
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Nigeria-R32-style sale valuation cross-check by container and crop.

    For each crop (or ``(crop, condition)`` when ``match_condition=True``) with
    at least ``min_kg_n`` positive ``kg_unit`` sales, computes:

    - ``kg_price_med``: median ``value / qty`` across ``kg_unit`` sales;
    - ``implied_kg_from_price = median(value / qty_container) / kg_price_med``;
    - line-level ratio ``r_i = (value / (qty * nominal_kg)) / kg_price_med``;
    - aggregate kg-weighted ratio
      ``sum(value / kg_price_med) / sum(qty * nominal_kg)``, directly comparable
      to Nigeria R32's ``0.43`` overall / ``0.19`` on 50 kg sacks.

    Returns ``(by_unit, by_unit_crop)``.
    """
    qty = pd.to_numeric(sales_df[qty_col], errors="coerce").astype("float64")
    val = pd.to_numeric(sales_df[value_col], errors="coerce").astype("float64")
    if exclude_codes:
        qty = qty.mask(qty.isin(exclude_codes))

    work = pd.DataFrame({
        "qty": qty.where(np.isfinite(qty) & qty.gt(0)),
        "val": val.where(np.isfinite(val) & val.gt(0)),
        "unit": sales_df[unit_col].astype("string").str.strip(),
        "crop": sales_df[crop_col].astype("string").str.strip(),
        "condition": sales_df[condition_col].astype("string").str.strip()
        if condition_col in sales_df else pd.Series("unknown_condition", index=sales_df.index, dtype="string"),
    })
    work = work[work["qty"].notna() & work["val"].notna() & work["crop"].notna() & work["unit"].notna()].copy()
    work["unit_price"] = work["val"] / work["qty"]

    key_cols = ["crop", "condition"] if match_condition else ["crop"]
    kg_sales = work[work["unit"] == kg_unit]
    kg_ref = kg_sales.groupby(key_cols, dropna=False)["unit_price"].agg(n_kg="size", kg_price_med="median")
    kg_ref = kg_ref[kg_ref["n_kg"] >= min_kg_n].reset_index()

    cont = work[work["unit"].isin(list(nominal_kg))].merge(kg_ref, on=key_cols, how="inner")
    if cont.empty:
        return pd.DataFrame(), pd.DataFrame()

    cont["nominal_kg"] = cont["unit"].map(nominal_kg).astype("float64")
    cont["line_implied_kg"] = cont["unit_price"] / cont["kg_price_med"]
    cont["r32_ratio"] = (cont["val"] / (cont["qty"] * cont["nominal_kg"])) / cont["kg_price_med"]
    cont["cand_kg"] = cont["qty"] * cont["nominal_kg"]
    cont["val_implied_kg"] = cont["val"] / cont["kg_price_med"]

    unit_rows = []
    for unit in nominal_kg:
        g = cont[cont["unit"] == unit]
        if g.empty:
            continue
        r = g["r32_ratio"]
        unit_rows.append({
            "unit": unit,
            "nominal_kg": float(nominal_kg[unit]),
            "n_judged": int(len(g)),
            "n_crops": int(g["crop"].nunique()),
            "med_implied_kg": float(g["line_implied_kg"].median()),
            "r32_med": float(r.median()),
            "r32_q25": float(r.quantile(0.25)),
            "r32_q75": float(r.quantile(0.75)),
            "in_075_133_pct": 100.0 * float(r.between(0.75, 4.0 / 3.0).mean()),
            "in_05_20_pct": 100.0 * float(r.between(0.5, 2.0).mean()),
            "cand_kg_total": float(g["cand_kg"].sum()),
            "val_implied_kg_total": float(g["val_implied_kg"].sum()),
            "kg_weighted_ratio": float(g["val_implied_kg"].sum() / g["cand_kg"].sum()),
        })

    crop_rows = []
    for (unit, crop), g in cont.groupby(["unit", "crop"]):
        kg_p = float(g["kg_price_med"].median())
        cont_p = float(g["unit_price"].median())
        crop_rows.append({
            "unit": str(unit),
            "crop": str(crop),
            "n_kg": int(g["n_kg"].max()),
            "kg_price_med": kg_p,
            "n_cont": int(len(g)),
            "pct_unshelled": 100.0 * float(g["condition"].eq("unshelled").mean()),
            "cont_price_med": cont_p,
            "implied_kg_from_price": float(cont_p / kg_p) if not match_condition else float(g["line_implied_kg"].median()),
            "r32_med": float(g["r32_ratio"].median()),
            "kg_weighted_ratio": float(g["val_implied_kg"].sum() / g["cand_kg"].sum()),
            "in_05_20_pct": 100.0 * float(g["r32_ratio"].between(0.5, 2.0).mean()),
        })

    by_unit = pd.DataFrame(unit_rows)
    by_crop = pd.DataFrame(crop_rows).sort_values(["unit", "n_cont"], ascending=[True, False]).reset_index(drop=True)
    return by_unit, by_crop


def evaluate_against_bar(
    oos_overall: pd.DataFrame,
    r32_2018: pd.DataFrame,
    r32_2021: pd.DataFrame,
    *,
    bar: Mapping[str, object] = PRE_STATED_BAR,
) -> pd.DataFrame:
    """Score each target container on the POOLED checks of the pre-stated GH #1976 bar.

    Checks 1, 2 and 4 only.  Check 3, that no qualifying crop or state falls outside
    ``oos_crop_state_ratio_band``, is not scored here: read it off ``by_crop`` and
    ``by_condition``.  ``Sac gros`` passes all four flags and misses check 3 on
    ``Piment`` (n=21, median ratio 0.50).
    """
    oos = oos_overall.set_index("unit")
    v18 = r32_2018.set_index("unit")
    v21 = r32_2021.set_index("unit")
    lo_r32, hi_r32 = bar["r32_med_ratio_band"]  # type: ignore[misc]
    lo_kw, hi_kw = bar["r32_kg_weighted_band"]  # type: ignore[misc]

    rows = []
    for unit in TARGET_CONTAINERS:
        o = oos.loc[unit]
        a = v18.loc[unit]
        b = v21.loc[unit]
        pass_oos_bias = abs(float(o["med_log_ratio"])) <= float(bar["oos_max_abs_med_log_ratio"])
        pass_oos_prec = (
            float(o["in_075_133_pct"]) >= float(bar["oos_min_within_075_133_pct"])
            and float(o["in_05_20_pct"]) >= float(bar["oos_min_within_05_20_pct"])
            and float(o["med_abs_log"]) <= float(bar["oos_max_med_abs_log"])
        )
        pass_r32_18 = (
            lo_r32 <= float(a["r32_med"]) <= hi_r32
            and lo_kw <= float(a["kg_weighted_ratio"]) <= hi_kw
            and float(a["in_05_20_pct"]) >= float(bar["r32_min_within_05_20_pct"])
        )
        pass_r32_21 = (
            lo_r32 <= float(b["r32_med"]) <= hi_r32
            and lo_kw <= float(b["kg_weighted_ratio"]) <= hi_kw
            and float(b["in_05_20_pct"]) >= float(bar["r32_min_within_05_20_pct"])
        )
        rows.append({
            "unit": unit,
            "pass_oos_bias": bool(pass_oos_bias),
            "pass_oos_precision": bool(pass_oos_prec),
            "pass_r32_2018": bool(pass_r32_18),
            "pass_r32_2021": bool(pass_r32_21),
            "pass_all_universal": bool(pass_oos_bias and pass_oos_prec and pass_r32_18 and pass_r32_21),
        })
    return pd.DataFrame(rows)


def simulate_harvest_and_yield_impact(
    crop_production: pd.DataFrame,
    plot_features: pd.DataFrame,
    *,
    scenarios: Mapping[str, Mapping[str, float | Mapping[str, float]]] | None = None,
    waves: Sequence[str] = ("2018-19", "2021-22"),
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Non-mutating sensitivity simulation of ``harvest_kg`` and ``yield_kg``.

    Each scenario maps container unit names to either a scalar kg/unit rate or a
    ``{'_default': float, '<crop>': float, ...}`` crop-specific dict.  Existing
    positive ``Quantity_kg`` (e.g. 2021-22 ``s16cq16c`` and #1963 ``Plat yorouba``)
    is never overwritten.
    """
    from lsms_library.transformations import harvest_kg, yield_kg

    if scenarios is None:
        scenarios = {
            "a_current": {},
            "b1_nominal_all3": {"Sac gros": 100.0, "Sac moyen": 50.0, "Tine": 20.0},
            "b2_sg_tine_nom": {"Sac gros": 100.0, "Tine": 20.0},
            "b2_sg_tine_emc": {
                "Sac gros": 100.0,
                "Tine": {"_default": 20.0, "Arachide": 16.0, "Voandzou": 21.0, "Riz Paddy": 19.0},
            },
            "b2_sg_only": {"Sac gros": 100.0},
        }

    hk_rows = []
    yk_rows = []
    t_vals = crop_production.index.get_level_values("t")
    u_vals = crop_production.index.get_level_values("u")
    crop_vals = crop_production.index.get_level_values("crop")
    qty_vals = pd.to_numeric(crop_production["Quantity"], errors="coerce").astype("float64")
    base_need = t_vals.isin(list(waves)) & qty_vals.gt(0) & crop_production["Quantity_kg"].isna()

    for name, spec in scenarios.items():
        sim = crop_production.copy()
        if spec:
            rates = pd.Series(np.nan, index=sim.index, dtype="float64")
            for unit, rule in spec.items():
                um = u_vals == unit
                if not um.any():
                    continue
                if isinstance(rule, Mapping):
                    default = float(rule["_default"])
                    c_series = pd.Series(crop_vals, index=sim.index)
                    rates.loc[um] = c_series.loc[um].map(
                        lambda c: float(rule.get(str(c), default)) if pd.notna(c) else default
                    ).astype("float64")
                else:
                    rates.loc[um] = float(rule)
            fill = base_need & rates.notna()
            sim.loc[fill, "Quantity_kg"] = (qty_vals[fill] * rates[fill]).astype("Float64")

        hk = harvest_kg(sim)
        yk = yield_kg(sim, plot_features)
        for w in waves:
            h = hk.xs(w, level="t")["Harvest_kg"].astype("float64") if w in hk.index.get_level_values("t") else pd.Series(dtype="float64")
            y = yk.xs(w, level="t")["Yield_kg"].astype("float64") if w in yk.index.get_level_values("t") else pd.Series(dtype="float64")
            hk_rows.append({
                "wave": w,
                "scenario": name,
                "n_plot_crops": int(len(h)),
                "total_kg": float(h.sum()) if len(h) else 0.0,
                "median_kg": float(h.median()) if len(h) else np.nan,
                "p90_kg": float(h.quantile(0.90)) if len(h) else np.nan,
                "p99_kg": float(h.quantile(0.99)) if len(h) else np.nan,
            })
            yk_rows.append({
                "wave": w,
                "scenario": name,
                "n_parcels": int(len(y)),
                "median_kg_ha": float(y.median()) if len(y) else np.nan,
                "p90_kg_ha": float(y.quantile(0.90)) if len(y) else np.nan,
                "p99_kg_ha": float(y.quantile(0.99)) if len(y) else np.nan,
            })

    return pd.DataFrame(hk_rows), pd.DataFrame(yk_rows)


# ---------------------------------------------------------------------------
# Held-data loaders (sanctioned get_dataframe / get_categorical_mapping only)
# ---------------------------------------------------------------------------

def _burkina_root(countries_dir: Path | str | None = None) -> Path:
    from lsms_library.paths import countries_root
    base = Path(countries_dir) if countries_dir is not None else countries_root()
    return base / "Burkina_Faso"


def _load_2021_mapping_module(root: Path):
    spec = importlib.util.spec_from_file_location("_gh1976_bfa_2021_map", root / "2021-22" / "_" / "mapping.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def load_emc_2014_crop_lines(countries_dir: Path | str | None = None) -> pd.DataFrame:
    """Read 2014 EMC crop lines (``Y01`` present) via ``get_dataframe``."""
    from lsms_library.local_tools import get_categorical_mapping, get_dataframe

    root = _burkina_root(countries_dir)
    path = root / "2014" / "Data" / "emc2014_agri_caracteristiques_cultures.dta"
    lab = get_dataframe(path, convert_categoricals=True)
    num = get_dataframe(path, convert_categoricals=False)
    crop_map = get_categorical_mapping(
        tablename="harmonize_food",
        idxvars="Original Label",
        dirs=[str(root / "_") + "/"],
        **{"Preferred Label": "Preferred Label"},
    )
    line = pd.to_numeric(num["Y01"], errors="coerce").notna()
    crop_raw = lab.loc[line, "Y04B"].astype("string").str.strip()
    return pd.DataFrame({
        "Y09A": pd.to_numeric(num.loc[line, "Y09A"], errors="coerce"),
        "Y09B": lab.loc[line, "Y09B"].astype("string").str.strip(),
        "Y09C": pd.to_numeric(num.loc[line, "Y09C"], errors="coerce"),
        "Y22A": pd.to_numeric(num.loc[line, "Y22A"], errors="coerce"),
        "Y22B": lab.loc[line, "Y22B"].astype("string").str.strip(),
        "Y22C": pd.to_numeric(num.loc[line, "Y22C"], errors="coerce"),
        "Y23": pd.to_numeric(num.loc[line, "Y23"], errors="coerce"),
        "crop": crop_raw.map(lambda x: crop_map.get(x, x) if pd.notna(x) else pd.NA).astype("string"),
    }).reset_index(drop=True)


def load_ehcvm_2018_sales_and_harvest(
    countries_dir: Path | str | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read 2018-19 ``s16c_me_bfa2018.dta`` harvest and sale views."""
    from lsms_library.local_tools import get_categorical_mapping, get_dataframe

    root = _burkina_root(countries_dir)
    path = root / "2018-19" / "Data" / "s16c_me_bfa2018.dta"
    lab = get_dataframe(path, convert_categoricals=True)
    num = get_dataframe(path, convert_categoricals=False)
    crop_map = get_categorical_mapping(
        tablename="harmonize_food",
        idxvars="Original Label",
        dirs=[str(root / "_") + "/"],
        **{"Preferred Label": "Preferred Label"},
    )
    crop = lab["s16cq04"].astype("string").map(lambda x: crop_map.get(x, x) if pd.notna(x) else pd.NA)
    harvest = pd.DataFrame({
        "grappe": num["grappe"],
        "menage": num["menage"],
        "crop": crop,
        "qty": pd.to_numeric(num["s16cq12a"], errors="coerce"),
        "unit": pd.to_numeric(num["s16cq12b"], errors="coerce").map(EHCVM_UNIT_CODE_TO_NAME),
        "condition": pd.to_numeric(num["s16cq12c"], errors="coerce").map(CONDITION_CODE_FOLD).fillna("unknown_condition"),
        "cond_native": pd.to_numeric(num["s16cq12c"], errors="coerce").map(CONDITION_CODE_NATIVE).fillna("blank"),
        "seed_type": lab["s16cq09"].astype("string"),
    })
    sales = pd.DataFrame({
        "grappe": num["grappe"],
        "menage": num["menage"],
        "crop": crop,
        "qty_sold": pd.to_numeric(num["s16cq16a"], errors="coerce"),
        "unit": pd.to_numeric(num["s16cq16b"], errors="coerce").map(EHCVM_UNIT_CODE_TO_NAME),
        "val_sold": pd.to_numeric(num["s16cq17"], errors="coerce"),
        "condition": pd.to_numeric(num["s16cq16c"], errors="coerce").map(CONDITION_CODE_FOLD).fillna("unknown_condition"),
        "cond_native": pd.to_numeric(num["s16cq16c"], errors="coerce").map(CONDITION_CODE_NATIVE).fillna("blank"),
    })
    return harvest, sales


def load_ehcvm_2021_component(
    component: str,
    countries_dir: Path | str | None = None,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Read 2021-22 ``s16c`` and ``s16d`` for ``component`` ('Panel' or 'Cross_Section')."""
    from lsms_library.local_tools import get_dataframe

    if component not in ("Panel", "Cross_Section"):
        raise ValueError(f"component must be 'Panel' or 'Cross_Section', got {component!r}")
    root = _burkina_root(countries_dir)
    map21 = _load_2021_mapping_module(root)
    c_path = root / "2021-22" / "Data" / component / "s16c_me_bfa2021.dta"
    d_path = root / "2021-22" / "Data" / component / "s16d_me_bfa2021.dta"
    c_lab = get_dataframe(c_path, convert_categoricals=True)
    c_num = get_dataframe(c_path, convert_categoricals=False)
    d_lab = get_dataframe(d_path, convert_categoricals=True)
    d_num = get_dataframe(d_path, convert_categoricals=False)
    crop_tbl, _ = map21._crop_tables(c_lab, c_num, d_lab, d_num)

    c_keep = c_num["s16cq04"].notna()
    s16c = pd.DataFrame({
        "component": component,
        "grappe": c_num.loc[c_keep, "grappe"].to_numpy(),
        "menage": c_num.loc[c_keep, "menage"].to_numpy(),
        "crop": pd.to_numeric(c_num.loc[c_keep, "s16cq04"], errors="coerce").map(
            lambda x: crop_tbl.get(int(x)) if pd.notna(x) else pd.NA
        ).astype("string").to_numpy(),
        "seed_type": c_lab.loc[c_keep, "s16cq09"].astype("string").to_numpy(),
        "finished": c_lab.loc[c_keep, "s16cq11"].astype("string").to_numpy(),
        "qty": pd.to_numeric(c_num.loc[c_keep, "s16cq16a"], errors="coerce").to_numpy(),
        "unit": pd.to_numeric(c_num.loc[c_keep, "s16cq16b"], errors="coerce").map(EHCVM_UNIT_CODE_TO_NAME).to_numpy(),
        "kg_total": pd.to_numeric(c_num.loc[c_keep, "s16cq16c"], errors="coerce").to_numpy(),
        "condition": pd.to_numeric(c_num.loc[c_keep, "s16cq16d"], errors="coerce").map(CONDITION_CODE_FOLD).fillna("unknown_condition").to_numpy(),
        "cond_native": pd.to_numeric(c_num.loc[c_keep, "s16cq16d"], errors="coerce").map(CONDITION_CODE_NATIVE).fillna("blank").to_numpy(),
    })

    d_keep = d_num["s16dq01"].notna() & ~d_num.duplicated()
    s16d = pd.DataFrame({
        "component": component,
        "grappe": d_num.loc[d_keep, "grappe"].to_numpy(),
        "menage": d_num.loc[d_keep, "menage"].to_numpy(),
        "crop": pd.to_numeric(d_num.loc[d_keep, "s16dq01"], errors="coerce").map(
            lambda x: crop_tbl.get(int(x)) if pd.notna(x) else pd.NA
        ).astype("string").to_numpy(),
        "qty_sold": pd.to_numeric(d_num.loc[d_keep, "s16dq05a"], errors="coerce").to_numpy(),
        "unit": pd.to_numeric(d_num.loc[d_keep, "s16dq05b"], errors="coerce").map(EHCVM_UNIT_CODE_TO_NAME).to_numpy(),
        "kg_sold": pd.to_numeric(d_num.loc[d_keep, "s16dq05c"], errors="coerce").to_numpy(),
        "val_sold": pd.to_numeric(d_num.loc[d_keep, "s16dq06"], errors="coerce").to_numpy(),
        "condition": pd.to_numeric(d_num.loc[d_keep, "s16dq05d"], errors="coerce").map(CONDITION_CODE_FOLD).fillna("unknown_condition").to_numpy(),
        "cond_native": pd.to_numeric(d_num.loc[d_keep, "s16dq05d"], errors="coerce").map(CONDITION_CODE_NATIVE).fillna("blank").to_numpy(),
    })
    return s16c, s16d


def run_full_audit(countries_dir: Path | str | None = None) -> dict[str, object]:
    """Execute the full GH #1976 empirical audit against held L1 Burkina Faso files."""
    import lsms_library as ll

    emc = load_emc_2014_crop_lines(countries_dir)
    emc_units, emc_crops, emc_crop_medians = audit_emc_y09c(emc)

    harv_18, sales_18 = load_ehcvm_2018_sales_and_harvest(countries_dir)
    c_pan, d_pan = load_ehcvm_2021_component("Panel", countries_dir)
    c_cs, d_cs = load_ehcvm_2021_component("Cross_Section", countries_dir)
    c_all = pd.concat([c_pan, c_cs], ignore_index=True)
    d_all = pd.concat([d_pan, d_cs], ignore_index=True)

    oos_s16d_panel = evaluate_oos_kg_per_unit(d_pan, qty_col="qty_sold", kg_col="kg_sold")
    oos_s16d_cs = evaluate_oos_kg_per_unit(d_cs, qty_col="qty_sold", kg_col="kg_sold")
    oos_s16d_comb = evaluate_oos_kg_per_unit(d_all, qty_col="qty_sold", kg_col="kg_sold")
    oos_s16d_comb_emc = evaluate_oos_kg_per_unit(
        d_all, qty_col="qty_sold", kg_col="kg_sold", crop_rates=emc_crop_medians
    )

    oos_s16c_panel = evaluate_oos_kg_per_unit(c_pan, qty_col="qty", kg_col="kg_total")
    oos_s16c_cs = evaluate_oos_kg_per_unit(c_cs, qty_col="qty", kg_col="kg_total")
    oos_s16c_comb = evaluate_oos_kg_per_unit(c_all, qty_col="qty", kg_col="kg_total")

    r32_18_u, r32_18_c = r32_valuation_crosscheck(sales_18, min_kg_n=5, match_condition=False)
    r32_21_pan_u, r32_21_pan_c = r32_valuation_crosscheck(d_pan, min_kg_n=5, match_condition=False)
    r32_21_cs_u, r32_21_cs_c = r32_valuation_crosscheck(d_cs, min_kg_n=5, match_condition=False)
    r32_21_comb_u, r32_21_comb_c = r32_valuation_crosscheck(d_all, min_kg_n=5, match_condition=False)

    bar_verdict = evaluate_against_bar(oos_s16d_comb["overall"], r32_18_u, r32_21_comb_u)

    bf = ll.Country("Burkina_Faso")
    cp = bf.crop_production()
    pf = bf.plot_features()
    hk_sim, yk_sim = simulate_harvest_and_yield_impact(cp, pf)

    return {
        "emc_units": emc_units,
        "emc_crops": emc_crops,
        "emc_crop_medians": emc_crop_medians,
        "harvest_2018": harv_18,
        "oos_s16d_panel": oos_s16d_panel,
        "oos_s16d_cs": oos_s16d_cs,
        "oos_s16d_combined": oos_s16d_comb,
        "oos_s16d_combined_emc": oos_s16d_comb_emc,
        "oos_s16c_panel": oos_s16c_panel,
        "oos_s16c_cs": oos_s16c_cs,
        "oos_s16c_combined": oos_s16c_comb,
        "r32_2018_unit": r32_18_u,
        "r32_2018_crop": r32_18_c,
        "r32_2021_panel_unit": r32_21_pan_u,
        "r32_2021_panel_crop": r32_21_pan_c,
        "r32_2021_cs_unit": r32_21_cs_u,
        "r32_2021_cs_crop": r32_21_cs_c,
        "r32_2021_combined_unit": r32_21_comb_u,
        "r32_2021_combined_crop": r32_21_comb_c,
        "bar_verdict": bar_verdict,
        "harvest_kg_sim": hk_sim,
        "yield_kg_sim": yk_sim,
    }
