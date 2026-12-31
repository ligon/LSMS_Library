"""Read-only forensic audit of GhanaLSS 2005-06 low-tail ``u='Value'`` food rows (GH #1533).

Investigates the 413 ``u='Value'`` rows in ``GhanaLSS`` ``2005-06`` ``food_acquired``
flagged by Site Q's lower-tail screen (:func:`lsms_library.quantity_audit.audit_near_zero`,
GH #1493; median 3.0 GHC against cell p10 median 2,000.0 GHC).

This module is strictly read-only and is never imported by any wave script,
country builder, or ``_build_registry._BUILD_TRANSFORMS`` entry.  It leaves all
served data and every ``Country._table_cache_hash`` / ``Wave._input_hash``
untouched.

Empirical scope (discriminating three competing hypotheses):

- **H1 (library-side wiring bug)**: checks whether ``Quantity`` and
  ``Expenditure`` ever disagree on ``u='Value'`` rows, whether any non-purchased
  row carries ``u='Value'``, and whether every flagged served row traces
  verbatim to ``Data/partb/sec9b.dta`` (Section 9B, which elicits ``AMOUNT``
  only across visits 2..11).
- **H2 (post-July 2007 10,000:1 GHS redenomination vs. raw trailing-zero
  truncation)**: separates whole-household / whole-visit redenomination from
  isolated trailing-zero truncation (predominantly ``~1,000x``) by comparing
  each flagged cell against (a) other positive visits of the same
  ``(household, freqcd)``, (b) other items of the same household/visit, and
  (c) GSS's official GLSS5 item-level expenditure aggregates
  (``GLSS5-e.zip/e10.dta``, ``GLSS5-exp.zip/exp10.dta``, ``GLSS5-e.zip/e9.dta``,
  and ``GLSS5-agg.zip/agg7.dta``).
- **H3 (count / non-amount code entered in a cedi field)**: isolates boundary-
  visit spikes (``visit=2`` / ``s9bq1`` and ``visit=11`` / ``s9bq10``), single-
  visit-only cells, and repeated-small multi-visit cells where trailing-zero
  truncation cannot be distinguished from count/code entry without paper
  questionnaires.

Returned row-level frames may carry local verification keys (``i``, ``clust``,
``nh``); share aggregate summaries only and never publish individual household
identifiers.
"""
from __future__ import annotations

import tempfile
import zipfile
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from lsms_library.data_access import get_data_file
from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.quantity_audit import audit_near_zero, implausible_quantities


WAVE = "2005-06"
VISIT_COLUMNS: tuple[str, ...] = tuple(f"s9bq{v}" for v in range(1, 11))
GSS_E10_ANNUAL_FACTOR: float = 365.0 / 31.0
GSS_EXP10_DEATON_FACTOR: float = 365.0 / 25.0
GSS_E9_ANNUAL_FACTOR: float = 365.0 / 30.0


def verify_value_unit_parity(food_acquired: pd.DataFrame) -> dict[str, Any]:
    """Check H1 on ``u == 'Value'`` rows of a ``food_acquired`` frame.

    Does not mutate *food_acquired*.  Verifies:
    - row counts total and for ``u == 'Value'``;
    - source ``s`` composition on ``u == 'Value'`` rows;
    - exact numeric equality ``Quantity == Expenditure`` on ``u == 'Value'``;
    - non-null ``Price`` count on ``u == 'Value'`` rows.
    """
    if not isinstance(food_acquired, pd.DataFrame):
        raise TypeError("food_acquired must be a pandas DataFrame")

    df = food_acquired.reset_index()
    required = {"u", "s", "Quantity", "Expenditure"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"food_acquired missing required columns/levels: {sorted(missing)}")

    u_mask = df["u"].astype(str).eq("Value")
    sub = df.loc[u_mask]
    q_num = pd.to_numeric(sub["Quantity"], errors="coerce")
    e_num = pd.to_numeric(sub["Expenditure"], errors="coerce")
    both_finite = np.isfinite(q_num) & np.isfinite(e_num)
    diffs = (q_num - e_num).abs()
    n_disagree = int((both_finite & (diffs > 0)).sum() + (q_num.isna() != e_num.isna()).sum())
    max_diff = float(diffs[both_finite].max()) if both_finite.any() else 0.0
    n_price_nonnull = (
        int(pd.to_numeric(sub["Price"], errors="coerce").notna().sum())
        if "Price" in sub.columns
        else 0
    )
    s_counts = {str(k): int(v) for k, v in sub["s"].astype(str).value_counts().items()}

    return {
        "n_total_rows": int(len(df)),
        "n_value_rows": int(len(sub)),
        "s_counts": s_counts,
        "all_purchased": set(s_counts.keys()).issubset({"purchased"}),
        "n_quantity_expenditure_disagree": n_disagree,
        "max_abs_diff": max_diff,
        "n_price_nonnull": n_price_nonnull,
        "h1_wiring_bug_detected": bool(
            n_disagree > 0 or not set(s_counts.keys()).issubset({"purchased"})
        ),
    }


def extract_near_zero_value_rows(
    food_acquired: pd.DataFrame,
    *,
    country: str = "GhanaLSS",
) -> tuple[pd.DataFrame, list[dict[str, Any]]]:
    """Run Site Q's :func:`audit_near_zero` and return the flagged ``u='Value'`` rows.

    Returns ``(flagged_df, reports)`` without mutating *food_acquired*.
    """
    reports = audit_near_zero(
        food_acquired, "Quantity", country=country, table="food_acquired"
    )
    mask = implausible_quantities(
        food_acquired, "Quantity", table="food_acquired", tail="low"
    )
    flagged = food_acquired.loc[mask].reset_index().copy()
    if "u" in flagged.columns:
        flagged = flagged.loc[flagged["u"].astype(str).eq("Value")].copy()
    if "visit" in flagged.columns:
        flagged["visit"] = pd.to_numeric(flagged["visit"], errors="coerce").astype("Int64")
    return flagged, reports


def _classify_ratio_bucket(n_other: int, ratio: float) -> str:
    if n_other <= 0 or not np.isfinite(ratio):
        return "single_visit_only"
    if ratio <= 2.0:
        return "repeated_small_le_2"
    if 50.0 <= ratio <= 200.0:
        return "hundreds_dropped_50_200"
    if 500.0 <= ratio <= 2000.0:
        return "thousands_dropped_500_2000"
    if 5000.0 <= ratio <= 20000.0:
        return "ten_thousands_5000_20000"
    return "other_ratio"


def classify_multi_visit_trajectories(
    flagged_rows: pd.DataFrame,
    raw_food9b: pd.DataFrame,
    *,
    visit_cols: tuple[str, ...] = VISIT_COLUMNS,
) -> pd.DataFrame:
    """Trace flagged ``(i, j, visit)`` rows to raw ``sec9b`` and classify trajectories.

    Parameters
    ----------
    flagged_rows : pd.DataFrame
        Flagged ``u == 'Value'`` rows containing ``i``, ``j``, ``visit``, and
        ``Quantity``.  Not mutated.
    raw_food9b : pd.DataFrame
        Food-filtered Section 9B frame with columns ``i``, ``j``, ``clust``,
        ``nh``, ``freqcd``, and ``visit_cols`` (``s9bq1..s9bq10`` corresponding
        to calendar visits ``2..11``).  Not mutated.
    visit_cols : tuple of str
        Ordered per-visit columns (index 0 -> calendar visit 2, etc.).

    Returns
    -------
    pd.DataFrame
        One row per matched raw positive ``(i, j, visit, freqcd)`` cell with
        ``raw_val``, ``exact_raw_match``, ``n_other_visits``,
        ``other_visit_median``, ``other_over_flagged``, and
        ``trajectory_class``.
    """
    req_f = {"i", "j", "visit", "Quantity"}
    req_r = {"i", "j", "clust", "nh", "freqcd", *visit_cols}
    if req_f - set(flagged_rows.columns):
        raise ValueError(f"flagged_rows missing columns: {sorted(req_f - set(flagged_rows.columns))}")
    if req_r - set(raw_food9b.columns):
        raise ValueError(f"raw_food9b missing columns: {sorted(req_r - set(raw_food9b.columns))}")

    fl = flagged_rows.copy()
    fl["i"] = fl["i"].astype(str)
    fl["j"] = fl["j"].astype(str)
    fl["visit"] = pd.to_numeric(fl["visit"], errors="coerce").astype(int)
    fl["Quantity"] = pd.to_numeric(fl["Quantity"], errors="coerce").astype(float)

    raw = raw_food9b.copy()
    raw["i"] = raw["i"].astype(str)
    raw["j"] = raw["j"].astype(str)

    col_to_visit = {col: idx + 2 for idx, col in enumerate(visit_cols)}
    visit_to_col = {v: col for col, v in col_to_visit.items()}

    id_cols = ["clust", "nh", "i", "freqcd", "j"]
    extra_id = [c for c in ("region", "ez") if c in raw.columns]
    melted = raw[id_cols + extra_id + list(visit_cols)].melt(
        id_vars=id_cols + extra_id,
        value_vars=list(visit_cols),
        var_name="qcol",
        value_name="raw_val",
    )
    melted["visit"] = melted["qcol"].map(col_to_visit).astype(int)
    melted["raw_val"] = pd.to_numeric(melted["raw_val"], errors="coerce")
    melted = melted.loc[melted["raw_val"].notna() & (melted["raw_val"] > 0)].copy()

    traced = fl.merge(melted, on=["i", "j", "visit"], how="left")
    traced["exact_raw_match"] = (
        traced["raw_val"].notna()
        & np.isclose(traced["raw_val"].astype(float), traced["Quantity"].astype(float), rtol=0.0, atol=1e-9)
    )

    # Index raw rows by (clust, nh, freqcd) for fast within-household-item lookup.
    raw_by_key: dict[tuple[Any, Any, Any], dict[str, float]] = {}
    for row in raw[["clust", "nh", "freqcd", *visit_cols]].itertuples(index=False):
        key = (row[0], row[1], row[2])
        vals = {}
        for idx, col in enumerate(visit_cols):
            v = row[3 + idx]
            if pd.notna(v) and float(v) > 0:
                vals[col] = float(v)
        raw_by_key[key] = vals

    n_others: list[int] = []
    other_meds: list[float] = []
    ratios: list[float] = []
    classes: list[str] = []

    for row in traced[["clust", "nh", "freqcd", "visit", "raw_val"]].itertuples(index=False):
        clust, nh, freqcd, vis, rval = row
        if pd.isna(rval) or pd.isna(clust):
            n_others.append(0)
            other_meds.append(np.nan)
            ratios.append(np.nan)
            classes.append("unmatched_raw")
            continue
        this_col = visit_to_col[int(vis)]
        cell_map = raw_by_key.get((clust, nh, freqcd), {})
        others = [val for col, val in cell_map.items() if col != this_col]
        n_o = len(others)
        n_others.append(n_o)
        if n_o > 0:
            med = float(np.median(others))
            rat = med / float(rval)
            other_meds.append(med)
            ratios.append(rat)
            classes.append(_classify_ratio_bucket(n_o, rat))
        else:
            other_meds.append(np.nan)
            ratios.append(np.nan)
            classes.append("single_visit_only")

    traced["n_other_visits"] = n_others
    traced["other_visit_median"] = other_meds
    traced["other_over_flagged"] = ratios
    traced["trajectory_class"] = classes
    return traced


def summarize_household_scale_context(
    traced_cells: pd.DataFrame,
    raw_food9b: pd.DataFrame,
    *,
    small_threshold: float = 100.0,
    visit_cols: tuple[str, ...] = VISIT_COLUMNS,
) -> dict[str, Any]:
    """Compare flagged cells against whole-household and same-visit expenditure scales.

    Discriminates whole-household GHS redenomination (where an entire household
    or visit sits at ``<= small_threshold``) from isolated cell-level slips inside
    households whose ordinary purchases are in old GHC (thousands of cedis).
    """
    raw = raw_food9b.copy()
    raw["i"] = raw["i"].astype(str)
    col_to_visit = {col: idx + 2 for idx, col in enumerate(visit_cols)}
    melted = raw[["i", *visit_cols]].melt(
        id_vars=["i"], value_vars=list(visit_cols), var_name="qcol", value_name="raw_val"
    )
    melted["visit"] = melted["qcol"].map(col_to_visit).astype(int)
    melted["raw_val"] = pd.to_numeric(melted["raw_val"], errors="coerce")
    melted = melted.loc[melted["raw_val"].notna() & (melted["raw_val"] > 0)]

    hh_stats = melted.groupby("i")["raw_val"].agg(
        hh_total_cells="count",
        hh_all_median="median",
        hh_frac_small=lambda s: float((s <= small_threshold).mean()),
    ).reset_index()

    vis_stats = melted.groupby(["i", "visit"])["raw_val"].agg(
        hh_vis_cells="count",
        hh_vis_median="median",
    ).reset_index()

    tr = traced_cells[["i", "visit"]].copy()
    tr["i"] = tr["i"].astype(str)
    tr["visit"] = pd.to_numeric(tr["visit"], errors="coerce").astype(int)
    tr = tr.merge(hh_stats, on="i", how="left").merge(vis_stats, on=["i", "visit"], how="left")

    hh_unique = tr.drop_duplicates("i")
    return {
        "n_flagged_cells": int(len(tr)),
        "n_flagged_households": int(hh_unique["i"].nunique()),
        "n_cells_whole_hh_small": int((tr["hh_all_median"] <= small_threshold).sum()),
        "n_cells_same_visit_small": int((tr["hh_vis_median"] <= small_threshold).sum()),
        "hh_all_median_min": float(hh_unique["hh_all_median"].min()) if len(hh_unique) else np.nan,
        "hh_all_median_p50": float(hh_unique["hh_all_median"].median()) if len(hh_unique) else np.nan,
        "hh_frac_small_p50": float(hh_unique["hh_frac_small"].median()) if len(hh_unique) else np.nan,
        "hh_frac_small_max": float(hh_unique["hh_frac_small"].max()) if len(hh_unique) else np.nan,
    }


def reconcile_with_gss_aggregates(
    raw_food9b: pd.DataFrame,
    flagged_keys: pd.DataFrame,
    exp10: pd.DataFrame,
    e10: pd.DataFrame,
    *,
    e9: pd.DataFrame | None = None,
    agg7: pd.DataFrame | None = None,
    visit_cols: tuple[str, ...] = VISIT_COLUMNS,
    small_sum_cutoff: float = 100.0,
    rel_tol: float = 1e-4,
) -> dict[str, Any]:
    """Cross-check raw ``sec9b`` sums against GSS's official GLSS5 expenditure aggregates.

    Tests whether GSS multiplied the flagged ``(clust, nh, freqcd)`` sums
    verbatim by its standard annualization factors (``365/31`` in ``e10.foodexp``,
    ``365/25`` over visits 3..11 in ``exp10.foodexp`` / ``e10.foodexpd``, and
    ``365/30`` in ``e9.dayexp`` for tobacco) or rescaled them (e.g. ``1,000x`` /
    ``10,000x``).
    """
    raw = raw_food9b[["clust", "nh", "freqcd", *visit_cols]].copy()
    vmat = raw[list(visit_cols)].replace(0, np.nan)
    raw["sum_all10"] = vmat.sum(axis=1, min_count=1).fillna(0.0)
    raw["sum_v3_11"] = vmat[list(visit_cols[1:])].sum(axis=1, min_count=1).fillna(0.0)

    # Global e10 / exp10 formula check across all matched rows.
    m_all = raw.merge(exp10[["clust", "nh", "freqcd", "foodexp"]], on=["clust", "nh", "freqcd"], how="inner").merge(
        e10[["clust", "nh", "freqcd", "foodexp", "foodexpd"]],
        on=["clust", "nh", "freqcd"],
        how="inner",
        suffixes=("_exp10", "_e10"),
    )
    e10_expected = m_all["sum_all10"] * GSS_E10_ANNUAL_FACTOR
    e10_match = (
        np.isclose(m_all["foodexp_e10"], e10_expected, rtol=rel_tol, atol=1e-4)
        if len(m_all)
        else pd.Series(dtype=bool)
    )
    exp10_expected = m_all["sum_v3_11"] * GSS_EXP10_DEATON_FACTOR
    exp10_match = (
        np.isclose(m_all["foodexp_exp10"], exp10_expected, rtol=rel_tol, atol=1e-4)
        if len(m_all)
        else pd.Series(dtype=bool)
    )

    # Flagged (clust, nh, freqcd) reconciliation.
    fkeys = flagged_keys[["clust", "nh", "freqcd"]].drop_duplicates().copy()
    m_flag = (
        fkeys.merge(raw[["clust", "nh", "freqcd", "sum_all10", "sum_v3_11"]], on=["clust", "nh", "freqcd"], how="left")
        .merge(exp10[["clust", "nh", "freqcd", "foodexp"]], on=["clust", "nh", "freqcd"], how="left")
        .merge(
            e10[["clust", "nh", "freqcd", "foodexp", "foodexpd"]],
            on=["clust", "nh", "freqcd"],
            how="left",
            suffixes=("_exp10", "_e10"),
        )
    )
    in_e10 = m_flag["foodexp_e10"].notna()
    e10_flag_verbatim = in_e10 & np.isclose(
        m_flag["foodexp_e10"], m_flag["sum_all10"] * GSS_E10_ANNUAL_FACTOR, rtol=rel_tol, atol=1e-4
    )
    e10_flag_rescaled_100x_plus = in_e10 & (
        (m_flag["foodexp_e10"] / m_flag["sum_all10"].replace(0, np.nan)) > 100.0 * GSS_E10_ANNUAL_FACTOR
    )

    # Isolated small-sum subset (where flagged visit(s) dominate the item total).
    m_tiny = m_flag.loc[m_flag["sum_all10"] <= small_sum_cutoff].copy()
    tiny_in_e10 = m_tiny["foodexp_e10"].notna()
    tiny_e10_verbatim = tiny_in_e10 & np.isclose(
        m_tiny["foodexp_e10"], m_tiny["sum_all10"] * GSS_E10_ANNUAL_FACTOR, rtol=rel_tol, atol=1e-4
    )
    tiny_exp10_zero = tiny_in_e10 & (m_tiny["foodexp_exp10"] == 0) & (m_tiny["sum_v3_11"] == 0)
    tiny_exp10_14_6 = tiny_in_e10 & (m_tiny["sum_v3_11"] > 0) & np.isclose(
        m_tiny["foodexp_exp10"], m_tiny["sum_v3_11"] * GSS_EXP10_DEATON_FACTOR, rtol=rel_tol, atol=1e-4
    )

    # Optional e9 (frequent non-food, e.g., tobacco codes 163/164/165) reconciliation.
    n_e9_matched = 0
    n_e9_verbatim = 0
    n_e9_rescaled_100x_plus = 0
    if e9 is not None:
        unmatched = m_flag.loc[~in_e10, ["clust", "nh", "freqcd", "sum_all10", "sum_v3_11"]].copy()
        m_e9 = unmatched.merge(e9[["clust", "nh", "freqcd", "dayexp", "dayexpd"]], on=["clust", "nh", "freqcd"], how="inner")
        n_e9_matched = int(len(m_e9))
        if n_e9_matched:
            e9_verb = np.isclose(
                m_e9["dayexp"], m_e9["sum_all10"] * GSS_E9_ANNUAL_FACTOR, rtol=rel_tol, atol=1e-4
            )
            n_e9_verbatim = int(e9_verb.sum())
            n_e9_rescaled_100x_plus = int(
                ((m_e9["dayexp"] / m_e9["sum_all10"].replace(0, np.nan)) > 100.0 * GSS_E9_ANNUAL_FACTOR).sum()
            )

    # Optional agg7 household-level check (expfoodc / expfood uniformity).
    agg7_summary: dict[str, Any] = {}
    if agg7 is not None and len(agg7):
        pos_a7 = agg7.loc[pd.to_numeric(agg7["expfood"], errors="coerce") > 0].copy()
        ratios = pd.to_numeric(pos_a7["expfoodc"], errors="coerce") / pd.to_numeric(pos_a7["expfood"], errors="coerce")
        agg7_summary = {
            "n_households": int(len(agg7)),
            "ratio_min": float(ratios.min()),
            "ratio_median": float(ratios.median()),
            "ratio_max": float(ratios.max()),
            "uniform_scalar_factor": bool((ratios.max() - ratios.min()) < 1e-4),
        }

    return {
        "n_global_matched_e10": int(len(m_all)),
        "n_global_e10_formula_match": int(e10_match.sum()),
        "n_global_exp10_formula_match": int(exp10_match.sum()),
        "n_flagged_item_records": int(len(fkeys)),
        "n_flagged_matched_e10": int(in_e10.sum()),
        "n_flagged_e10_verbatim": int(e10_flag_verbatim.sum()),
        "n_flagged_matched_e9": n_e9_matched,
        "n_flagged_e9_verbatim": n_e9_verbatim,
        "n_flagged_total_reconciled": int(in_e10.sum()) + n_e9_matched,
        "n_flagged_total_verbatim": int(e10_flag_verbatim.sum()) + n_e9_verbatim,
        "n_flagged_rescaled_by_gss": int(e10_flag_rescaled_100x_plus.sum()) + n_e9_rescaled_100x_plus,
        "n_small_sum_records": int(len(m_tiny)),
        "n_small_sum_matched_e10": int(tiny_in_e10.sum()),
        "n_small_sum_e10_verbatim": int(tiny_e10_verbatim.sum()),
        "n_small_sum_exp10_zero_v2_only": int(tiny_exp10_zero.sum()),
        "n_small_sum_exp10_deaton_verbatim": int(tiny_exp10_14_6.sum()),
        "agg7": agg7_summary,
    }


def discriminate_hypotheses(
    parity: dict[str, Any],
    trajectories: pd.DataFrame,
    hh_context: dict[str, Any],
    gss_oracle: dict[str, Any],
) -> dict[str, Any]:
    """Synthesize H1 / H2 / H3 verdicts from the four empirical checks."""
    h1_verdict = (
        "confirmed_library_wiring_bug"
        if parity["h1_wiring_bug_detected"]
        else "refuted"
    )

    # Whole-household GHS redenomination would show flagged households sitting
    # in small scale (<= 100) and/or 10,000x ratios dominating multi-visit cells.
    multi = trajectories.loc[trajectories["n_other_visits"] > 0]
    counts = trajectories["trajectory_class"].value_counts().to_dict()
    n_multi = int(len(multi))
    n_thousands = int(counts.get("thousands_dropped_500_2000", 0))
    n_ten_thousands = int(counts.get("ten_thousands_5000_20000", 0))
    n_repeated_small = int(counts.get("repeated_small_le_2", 0))
    n_single = int(counts.get("single_visit_only", 0))

    if hh_context["n_cells_whole_hh_small"] > 0 and n_ten_thousands >= n_thousands:
        h2_redenom_verdict = "supported"
    else:
        h2_redenom_verdict = "refuted"

    if n_multi > 0 and (n_thousands / n_multi) >= 0.5:
        h2_truncation_verdict = "primary_confirmed_multi_visit"
    elif n_thousands > 0:
        h2_truncation_verdict = "partial_support"
    else:
        h2_truncation_verdict = "not_supported"

    if n_single > 0 or n_repeated_small > 0:
        h3_verdict = "unresolvable_subset_without_paper_forms"
    else:
        h3_verdict = "not_supported"

    gss_rescaled = gss_oracle["n_flagged_rescaled_by_gss"] > 0
    if h1_verdict == "confirmed_library_wiring_bug":
        policy_tier = "tier_b_library_fix"
    else:
        policy_tier = "tier_c_preserve_raw_source"

    return {
        "h1_library_wiring": h1_verdict,
        "h2_post2007_ghs_redenomination": h2_redenom_verdict,
        "h2_raw_thousands_truncation": h2_truncation_verdict,
        "h3_count_or_code_bleed": h3_verdict,
        "gss_oracle_rescaled": gss_rescaled,
        "policy_tier": policy_tier,
        "trajectory_counts": {str(k): int(v) for k, v in counts.items()},
        "n_multi_visit_cells": n_multi,
        "multi_visit_median_ratio": (
            float(multi["other_over_flagged"].median()) if n_multi else np.nan
        ),
    }


def _read_zip_dta_sanctioned(rel_zip_path: str, member: str) -> pd.DataFrame:
    """Read a ``.dta`` member from a DVC-tracked zip archive via ``get_dataframe``."""
    zp = get_data_file(rel_zip_path)
    if zp is None or not Path(zp).exists():
        raise FileNotFoundError(f"Sanctioned archive not available locally: {rel_zip_path}")
    with tempfile.TemporaryDirectory() as tmpdir:
        with zipfile.ZipFile(zp) as zf:
            zf.extract(member, tmpdir)
        return get_dataframe(Path(tmpdir) / member, convert_categoricals=False)


def load_ghanalss_2005_raw_food9b() -> pd.DataFrame:
    """Load GLSS5 raw ``partb/sec9b.dta`` filtered and mapped identically to ``food_acquired.py``."""
    root = countries_root() / "GhanaLSS" / WAVE
    labels = df_from_orgfile(
        str(root / "_" / "categorical_mapping.org"),
        name="harmonize_food",
        encoding="ISO-8859-1",
    )
    code9b = (
        labels[["Preferred Label", "Code_9b"]]
        .dropna(subset=["Code_9b"])
        .astype({"Code_9b": int})
        .set_index("Code_9b")["Preferred Label"]
        .to_dict()
    )
    c_labels = df_from_orgfile(
        str(countries_root() / "GhanaLSS" / "_" / "categorical_mapping.org"),
        name="harmonize_food",
        encoding="ISO-8859-1",
    )
    w2c = dict(
        zip(
            c_labels[WAVE].dropna().astype(str).str.strip(),
            c_labels.loc[c_labels[WAVE].notna(), "Preferred Label"].astype(str).str.strip(),
        )
    )
    sec9b = get_dataframe(str(root / "Data" / "partb" / "sec9b.dta"), convert_categoricals=False)
    sec9b["wave_j"] = sec9b["freqcd"].astype("int64").map(code9b)
    food9b = sec9b.loc[
        sec9b["wave_j"].apply(lambda x: isinstance(x, str) and x.strip() != "")
    ].copy()
    food9b["j"] = food9b["wave_j"].map(lambda x: w2c.get(x, x))
    food9b["i"] = food9b["hhid"].apply(format_id)
    return food9b


def load_ghanalss_2005_gss_oracle_frames() -> dict[str, pd.DataFrame]:
    """Load GSS GLSS5 official expenditure aggregate tables via sanctioned IO."""
    base = f"GhanaLSS/{WAVE}/Data/aggregates"
    return {
        "exp10": _read_zip_dta_sanctioned(f"{base}/GLSS5-exp.zip", "exp10.dta"),
        "e10": _read_zip_dta_sanctioned(f"{base}/GLSS5-e.zip", "e10.dta"),
        "e9": _read_zip_dta_sanctioned(f"{base}/GLSS5-e.zip", "e9.dta"),
        "agg7": _read_zip_dta_sanctioned(f"{base}/GLSS5-agg.zip", "agg7.dta"),
    }


def run_ghanalss_2005_value_unit_audit(
    food_acquired_2005: pd.DataFrame,
    *,
    raw_food9b: pd.DataFrame | None = None,
    oracle_frames: dict[str, pd.DataFrame] | None = None,
) -> dict[str, Any]:
    """Run the complete GH #1533 audit on GhanaLSS 2005-06 ``food_acquired``."""
    parity = verify_value_unit_parity(food_acquired_2005)
    flagged, reports = extract_near_zero_value_rows(food_acquired_2005, country="GhanaLSS")
    if raw_food9b is None:
        raw_food9b = load_ghanalss_2005_raw_food9b()
    if oracle_frames is None:
        oracle_frames = load_ghanalss_2005_gss_oracle_frames()

    trajectories = classify_multi_visit_trajectories(flagged, raw_food9b)
    hh_context = summarize_household_scale_context(trajectories, raw_food9b)
    gss_oracle = reconcile_with_gss_aggregates(
        raw_food9b,
        trajectories,
        oracle_frames["exp10"],
        oracle_frames["e10"],
        e9=oracle_frames.get("e9"),
        agg7=oracle_frames.get("agg7"),
    )
    verdict = discriminate_hypotheses(parity, trajectories, hh_context, gss_oracle)
    return {
        "parity": parity,
        "n_flagged_served_rows": int(len(flagged)),
        "n_traced_raw_cells": int(len(trajectories)),
        "n_exact_raw_matches": int(trajectories["exact_raw_match"].sum()),
        "flagged_value_median": float(flagged["Quantity"].median()) if len(flagged) else np.nan,
        "flagged_value_min": float(flagged["Quantity"].min()) if len(flagged) else np.nan,
        "flagged_value_max": float(flagged["Quantity"].max()) if len(flagged) else np.nan,
        "visit_counts_raw": {
            int(k): int(v) for k, v in trajectories["visit"].value_counts().sort_index().items()
        },
        "hh_context": hh_context,
        "gss_oracle": gss_oracle,
        "verdict": verdict,
        "reports": reports,
        "trajectories": trajectories,
    }
