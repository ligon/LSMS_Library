"""Read-only diagnostics for GH #1130: GhanaLSS 1991-92 (GLSS3) Section 8H ``u='All'``.

Provides offline pure functions and held-data loaders to audit GLSS3
(``1991-92``) Section 8H own-produced food consumption before a maintainer
ruling on extending ``GhanaLSS::food_acquired::8h-farmgate`` to ``1991-92``:

1. **Raw ``S8H.DTA`` & built ``food_acquired(waves=['1991-92'])`` anatomy**:
   Separates active consumption rows (``Quantity > 0``) from the ``wide_to_long``
   price-only replicated visit slots (``Quantity`` NaN, ``Price`` non-null),
   reporting counts and value shares by unit ``u`` (``u == 'All'`` vs countable
   non-``All`` units) plus ``Quantity`` and ``s8hq14`` price distributions on
   active ``u == 'All'`` rows compared with each food item's dominant countable
   unit.

2. **GSS ``EXP7.DTA`` / ``SUBAGG26.DTA`` / ``AGG10.DTA`` / ``POV_GH.DTA`` benchmark**:
   Tests GSS's published annualization formula
   ``sum(s8hq4..s8hq12) * s8hq14 * (365 / days) * (months / 12)`` (with
   ``days = 27`` urban / ``12`` rural, using either ``POV_GH.loc2`` or the
   actual ``S0B.DTA`` visit schedule) against ``EXP7.hp``, comparing ``Q * P``
   against ``1 * P`` per visit and ``1 * P`` once on ``s8hq13 == 25``
   (``'All'``) vs countable units, and aggregates to the household level across
   ``countable_only``, ``mixed``, and ``all_only`` households against
   ``SUBAGG26.homepro``, ``AGG10.impfoodc``, and ``POV_GH.impfoodc``.

3. **What each valuation would do, on the 1991-92 rows alone**:
   Quantifies ``1991-92`` ``food_acquired``, ``food_expenditures(basis='total')``,
   ``food_prices(units='kgvalue')``, ``food_prices(units='unitvalue')``, and
   ``diagnostics.is_this_feature_sane`` under:
   - ``none``: no own production valued;
   - ``countable_qp``: ``8h-farmgate`` (``Q * P``) on active countable non-``All``
     units only, leaving ``u == 'All'`` unvalued;
   - ``all_units_qp``: ``Q * P`` on all active produced rows, ``u == 'All'``
     included (optionally under a key of its own).  This is NOT the issue's Option B,
     which reads ``All`` as the whole harvest;
   - ``all_unit_price_per_visit``: a control valuing active ``u == 'All'`` rows at
     ``1 * P`` per visit, the whole-lot reading.

   The kilogram factors come from this one wave.  ``Country.food_prices`` estimates
   them from every wave (GH #1487), so these price rows and the sanity result are not
   what the API would serve.

No library module imports this file.
"""
from __future__ import annotations

from typing import Mapping

import numpy as np
import pandas as pd

from lsms_library import transformations as tr
from lsms_library.diagnostics import is_this_feature_sane
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

WAVE = "1991-92"
ALL_UNIT_CODE = 25
ALL_UNIT_LABEL = "All"
DERIVATION_8H = "GhanaLSS::food_acquired::8h-farmgate"
DERIVATION_8H_ALL_CANDIDATE = "GhanaLSS::food_acquired::8h-farmgate-all"

#: Scott & Amenuvegbe (1990) recall-duration correction factors applied by GSS
#: to map GLSS3 3-day urban / 2-day rural recalls onto GLSS4's 5-day recall
#: (``Aggregat.pdf`` p. 9: 2.9% decay per additional recall day).
GSS_RECALL_CORRECTION_URBAN = 1.0 / (1.029 ** 2)
GSS_RECALL_CORRECTION_RURAL = 1.0 / (1.029 ** 3)

_SENTINEL_THRESHOLD = 1e90
_VISIT_Q_COLS = tuple(f"s8hq{k}" for k in range(3, 13))
_BOUNDED_Q_COLS = tuple(f"s8hq{k}" for k in range(4, 13))


# ---------------------------------------------------------------------------
# 1. Raw S8H.DTA accounting & built food_acquired anatomy
# ---------------------------------------------------------------------------

def _clean_s8h_sentinels(s8h_df: pd.DataFrame) -> pd.DataFrame:
    """Return a copy of ``s8h_df`` with Stata ``>1e90`` missing sentinels as NaN."""
    out = s8h_df.copy()
    for col in out.columns:
        if col.lower().startswith("s8hq"):
            vals = pd.to_numeric(out[col], errors="coerce")
            out[col] = vals.mask(vals > _SENTINEL_THRESHOLD, np.nan)
    return out


def reconcile_raw_s8h_rows(s8h_df: pd.DataFrame) -> dict[str, object]:
    """Summarize raw ``S8H.DTA`` rows by screener, unit presence, quantity, and price."""
    clean = _clean_s8h_sentinels(s8h_df)
    qcols = [c for c in _VISIT_Q_COLS if c in clean.columns]
    any_q = (clean[qcols].fillna(0.0) > 0.0).any(axis=1) if qcols else pd.Series(False, index=clean.index)
    has_p = clean["s8hq14"].notna() & (clean["s8hq14"] > 0.0)
    has_u = clean["s8hq13"].notna()
    is_all = clean["s8hq13"] == ALL_UNIT_CODE
    screener = pd.to_numeric(clean["s8hq1"], errors="coerce")

    n_hh = (
        int(clean[["clust", "nh"]].drop_duplicates().shape[0])
        if {"clust", "nh"} <= set(clean.columns)
        else 0
    )

    return {
        "total_rows": len(clean),
        "unique_households": n_hh,
        "screener_yes": int((screener == 1).sum()),
        "screener_no": int((screener == 2).sum()),
        "screener_no_with_qty": int(((screener == 2) & any_q).sum()),
        "screener_no_with_u_q_p": int(((screener == 2) & has_u & any_q & has_p).sum()),
        "missing_unit_rows": int((~has_u).sum()),
        "missing_unit_with_qty": int((~has_u & any_q).sum()),
        "missing_unit_with_price": int((~has_u & has_p).sum()),
        "missing_unit_with_qty_and_price": int((~has_u & any_q & has_p).sum()),
        "seasonal_zero_qty_priced_rows": int((has_u & (~any_q) & has_p).sum()),
        "active_item_rows_with_unit": int((has_u & any_q).sum()),
        "active_item_rows_with_unit_and_price": int((has_u & any_q & has_p).sum()),
        "all_unit_item_rows": int(is_all.sum()),
        "all_unit_active_item_rows": int((is_all & any_q).sum()),
        "all_unit_seasonal_zero_qty_priced_rows": int((is_all & (~any_q) & has_p).sum()),
    }


def audit_produced_row_anatomy(fa_df: pd.DataFrame, *, top_items: int = 20) -> dict[str, object]:
    """Separate active consumption rows from ``wide_to_long`` price-only padding.

    Parameters
    ----------
    fa_df : pd.DataFrame
        Built ``food_acquired`` frame for ``1991-92`` (canonical MultiIndex
        including ``s``, ``u``, ``j`` and columns ``Quantity``, ``Expenditure``,
        ``Price``).
    top_items : int, default 20
        Number of top food items on active ``u == 'All'`` rows to compare
        against their dominant countable unit.
    """
    r = fa_df.reset_index()
    is_prod = r["s"].astype(str) == "produced"
    is_purch = r["s"].astype(str) == "purchased"

    prod = r.loc[is_prod].copy()
    purch = r.loc[is_purch].copy()

    q = pd.to_numeric(prod["Quantity"], errors="coerce")
    p = pd.to_numeric(prod["Price"], errors="coerce")
    e = pd.to_numeric(prod["Expenditure"], errors="coerce")
    u_str = prod["u"].astype(str)
    is_all = u_str == ALL_UNIT_LABEL

    q_pos = q.notna() & np.isfinite(q) & (q > 0)
    p_pos = p.notna() & np.isfinite(p) & (p > 0)
    both_qp = q_pos & p_pos
    price_only = q.isna() & p_pos
    q_only = q_pos & p.isna()

    prod["q_num"] = q
    prod["p_num"] = p
    prod["qp"] = np.where(both_qp, q * p, np.nan)
    prod["q_active"] = q_pos
    prod["both_qp"] = both_qp
    prod["price_only"] = price_only

    n_prod = len(prod)
    n_active = int(q_pos.sum())
    n_both = int(both_qp.sum())
    total_qp = float(prod["qp"].sum(skipna=True))

    by_u = (
        prod.groupby("u", dropna=False, observed=True)
        .agg(
            total_rows=("q_active", "size"),
            active_rows=("q_active", "sum"),
            both_qp_rows=("both_qp", "sum"),
            price_only_rows=("price_only", "sum"),
            q_median=("q_num", "median"),
            p_median=("p_num", "median"),
            qp_sum=("qp", "sum"),
        )
        .sort_values("total_rows", ascending=False)
    )
    by_u["share_total_rows"] = by_u["total_rows"] / n_prod if n_prod else 0.0
    by_u["share_active_rows"] = by_u["active_rows"] / n_active if n_active else 0.0
    by_u["share_both_qp_rows"] = by_u["both_qp_rows"] / n_both if n_both else 0.0
    by_u["share_qp_value"] = by_u["qp_sum"] / total_qp if total_qp else 0.0

    all_active = prod.loc[is_all & q_pos]
    nonall_active = prod.loc[(~is_all) & q_pos]

    def _qty_dist(frame: pd.DataFrame) -> dict[str, object]:
        qv = frame["q_num"].dropna()
        if len(qv) == 0:
            return {"n": 0}
        return {
            "n": len(qv),
            "n_with_price": int(frame["both_qp"].sum()),
            "min": float(qv.min()),
            "p10": float(qv.quantile(0.10)),
            "p25": float(qv.quantile(0.25)),
            "median": float(qv.median()),
            "p75": float(qv.quantile(0.75)),
            "p90": float(qv.quantile(0.90)),
            "p95": float(qv.quantile(0.95)),
            "p99": float(qv.quantile(0.99)),
            "max": float(qv.max()),
            "share_eq_1": float((qv == 1.0).mean()),
            "share_frac_lt_1": float(((qv > 0.0) & (qv < 1.0)).mean()),
            "share_2_to_10": float(((qv >= 2.0) & (qv <= 10.0)).mean()),
            "share_gt_10": float((qv > 10.0).mean()),
            "share_ge_100": float((qv >= 100.0).mean()),
            "share_integer": float((qv == qv.round()).mean()),
            "price_median": float(frame["p_num"].median()) if frame["p_num"].notna().any() else float("nan"),
        }

    item_rows = []
    for item in all_active["j"].value_counts().head(top_items).index.tolist():
        ga = all_active.loc[all_active["j"] == item]
        go = nonall_active.loc[nonall_active["j"] == item]
        if len(go):
            dom_u = str(go["u"].value_counts().index[0])
            gdom = go.loc[go["u"].astype(str) == dom_u]
            dom_n = len(gdom)
            dom_q_med = float(gdom["q_num"].median())
            dom_p_med = float(gdom["p_num"].median()) if gdom["p_num"].notna().any() else float("nan")
        else:
            dom_u, dom_n, dom_q_med, dom_p_med = None, 0, float("nan"), float("nan")
        all_p_med = float(ga["p_num"].median()) if ga["p_num"].notna().any() else float("nan")
        ratio = all_p_med / dom_p_med if (np.isfinite(all_p_med) and np.isfinite(dom_p_med) and dom_p_med > 0) else float("nan")
        item_rows.append({
            "j": str(item),
            "all_active_n": len(ga),
            "all_share_of_item_active": len(ga) / (len(ga) + len(go)),
            "all_q_eq1_share": float((ga["q_num"] == 1.0).mean()),
            "all_q_median": float(ga["q_num"].median()),
            "all_q_p90": float(ga["q_num"].quantile(0.90)),
            "all_p_median": all_p_med,
            "all_qp_median": float(ga["qp"].median()) if ga["qp"].notna().any() else float("nan"),
            "dominant_countable_u": dom_u,
            "dominant_countable_n": dom_n,
            "dominant_countable_q_median": dom_q_med,
            "dominant_countable_p_median": dom_p_med,
            "price_ratio_all_to_countable": ratio,
        })

    return {
        "total_food_acquired_rows": len(r),
        "purchased_rows": len(purch),
        "purchased_expenditure_sum": float(pd.to_numeric(purch["Expenditure"], errors="coerce").sum()),
        "produced_total_rows": n_prod,
        "produced_active_qty_rows": n_active,
        "produced_both_qp_rows": n_both,
        "produced_price_only_rows": int(price_only.sum()),
        "produced_qty_only_rows": int(q_only.sum()),
        "produced_expenditure_nonnull_rows": int(e.notna().sum()),
        "all_total_rows": int(is_all.sum()),
        "all_active_qty_rows": int((is_all & q_pos).sum()),
        "all_both_qp_rows": int((is_all & both_qp).sum()),
        "all_price_only_rows": int((is_all & price_only).sum()),
        "all_qty_only_rows": int((is_all & q_only).sum()),
        "countable_total_rows": int((~is_all).sum()),
        "countable_active_qty_rows": int(((~is_all) & q_pos).sum()),
        "countable_both_qp_rows": int(((~is_all) & both_qp).sum()),
        "countable_price_only_rows": int(((~is_all) & price_only).sum()),
        "countable_qty_only_rows": int(((~is_all) & q_only).sum()),
        "produced_qp_sum_total": total_qp,
        "produced_qp_sum_all": float(prod.loc[is_all, "qp"].sum(skipna=True)),
        "produced_qp_sum_countable": float(prod.loc[~is_all, "qp"].sum(skipna=True)),
        "all_qty_distribution": _qty_dist(all_active),
        "countable_qty_distribution": _qty_dist(nonall_active),
        "by_unit": by_u,
        "item_price_comparison": pd.DataFrame(item_rows),
    }


# ---------------------------------------------------------------------------
# 2. GSS EXP7 / SUBAGG26 / AGG10 / POV_GH benchmark
# ---------------------------------------------------------------------------

def benchmark_s8h_against_gss_aggregates(
    s8h_df: pd.DataFrame,
    exp7_df: pd.DataFrame,
    pov_df: pd.DataFrame,
    *,
    subagg26_df: pd.DataFrame | None = None,
    agg10_df: pd.DataFrame | None = None,
    s0b_df: pd.DataFrame | None = None,
    rel_tol: float = 1e-5,
) -> dict[str, object]:
    """Compare raw ``S8H.DTA`` valuations against GSS ``EXP7`` / ``POV_GH`` aggregates.

    Tests three item-level valuation rules on ``s8hq13 == 25`` (``'All'``) and
    countable units against GSS's own ``EXP7.hp`` (the item-level annualized
    own-produce value that sums identically to ``SUBAGG26.homepro`` and, after
    the Scott & Amenuvegbe recall-duration correction, to ``AGG10.impfoodc``
    and ``POV_GH.impfoodc``):

    * ``Q * P``: ``sum(s8hq4..s8hq12) * s8hq14 * (365 / days) * (months / 12)``;
    * ``1 * P per visit``: ``count(s8hq4..s8hq12 > 0) * s8hq14 * ...``;
    * ``1 * P once``: ``1 * s8hq14 * ...``.
    """
    clean = _clean_s8h_sentinels(s8h_df).reset_index(drop=True)
    exp7_r = exp7_df.reset_index(drop=True)

    same_order = (
        len(clean) == len(exp7_r)
        and (clean[["clust", "nh", "homagrcd"]].to_numpy() == exp7_r[["clust", "nh", "homagrcd"]].to_numpy()).all()
    )
    if same_order:
        df = pd.concat([clean, exp7_r[["months", "hp"]]], axis=1)
    else:
        df = clean.merge(exp7_r[["clust", "nh", "homagrcd", "months", "hp"]], on=["clust", "nh", "homagrcd"], how="left")

    pov_cols = [c for c in ("clust", "nh", "loc2", "impfoodc", "expfoodc") if c in pov_df.columns]
    df = df.merge(pov_df[pov_cols], on=["clust", "nh"], how="left")

    bcols = [c for c in _BOUNDED_Q_COLS if c in df.columns]
    df["q_bounded"] = df[bcols].fillna(0.0).sum(axis=1)
    df["n_pos_bounded"] = (df[bcols].fillna(0.0) > 0.0).sum(axis=1)
    df["is_all"] = df["s8hq13"] == ALL_UNIT_CODE

    # Schedule 1: POV_GH.loc2 (1=urban -> 27 bounded days, 2=rural -> 12 bounded days)
    df["days_loc2"] = np.where(df["loc2"] == 1, 27.0, 12.0)

    # Schedule 2: actual S0B visit count (27 days if visits 9..11 exist, else 12 days)
    if s0b_df is not None and {"clust", "nh"} <= set(s0b_df.columns):
        v9_11 = [c for c in ("vd9", "vd10", "vd11") if c in s0b_df.columns]
        s0b_sched = s0b_df[["clust", "nh"]].copy()
        s0b_sched["has_v9_11"] = s0b_df[v9_11].notna().any(axis=1) if v9_11 else False
        df = df.merge(s0b_sched, on=["clust", "nh"], how="left")
        use_27 = df["has_v9_11"].where(df["has_v9_11"].notna(), df["loc2"] == 1).astype(bool)
        df["days_actual"] = np.where(use_27, 27.0, 12.0)
    else:
        df["days_actual"] = df["days_loc2"]

    for suffix, dcol in (("loc2", "days_loc2"), ("actual", "days_actual")):
        scale = (365.0 / df[dcol]) * (df["months"] / 12.0)
        df[f"hp_qp_{suffix}"] = df["q_bounded"] * df["s8hq14"] * scale
        df[f"hp_1pv_{suffix}"] = df["n_pos_bounded"] * df["s8hq14"] * scale
        df[f"hp_1once_{suffix}"] = 1.0 * df["s8hq14"] * scale

    def _item_fit(suffix: str) -> dict[str, dict[str, float | int]]:
        out: dict[str, dict[str, float | int]] = {}
        valid = (df["hp"] > 0) & (df[f"hp_qp_{suffix}"] > 0)
        for label, mask in (("all_unit", valid & df["is_all"]), ("countable", valid & (~df["is_all"]))):
            g = df.loc[mask]
            exact_qp = (g["hp"] - g[f"hp_qp_{suffix}"]).abs() / g["hp"] < rel_tol
            disc = g.loc[g["q_bounded"] != g["n_pos_bounded"]]
            disc_qp = (disc["hp"] - disc[f"hp_qp_{suffix}"]).abs() / disc["hp"] < rel_tol if len(disc) else pd.Series(dtype=bool)
            disc_1pv = (disc["hp"] - disc[f"hp_1pv_{suffix}"]).abs() / disc["hp"] < rel_tol if len(disc) else pd.Series(dtype=bool)
            disc_1once = (disc["hp"] - disc[f"hp_1once_{suffix}"]).abs() / disc["hp"] < rel_tol if len(disc) else pd.Series(dtype=bool)
            out[label] = {
                "n_comparable": len(g),
                "exact_qp_n": int(exact_qp.sum()),
                "exact_qp_share": float(exact_qp.mean()) if len(g) else 0.0,
                "discriminating_n": len(disc),
                "discriminating_exact_qp_n": int(disc_qp.sum()),
                "discriminating_exact_qp_share": float(disc_qp.mean()) if len(disc) else 0.0,
                "discriminating_exact_1pv_n": int(disc_1pv.sum()),
                "discriminating_exact_1once_n": int(disc_1once.sum()),
            }
        return out

    # Household-level aggregation (using actual schedule when S0B is supplied, else loc2)
    df["hp_no_all_actual"] = np.where(df["is_all"], 0.0, df["hp_qp_actual"])
    hh = df.groupby(["clust", "nh"], as_index=False).agg(
        exp7_hp_sum=("hp", "sum"),
        calc_qp_sum=("hp_qp_actual", "sum"),
        calc_no_all_sum=("hp_no_all_actual", "sum"),
        calc_1pv_sum=("hp_1pv_actual", "sum"),
        calc_1once_sum=("hp_1once_actual", "sum"),
        n_items=("homagrcd", "size"),
        n_all_items=("is_all", "sum"),
    )

    if subagg26_df is not None:
        hh = hh.merge(subagg26_df[["clust", "nh", "homepro"]], on=["clust", "nh"], how="left")
    else:
        hh["homepro"] = hh["exp7_hp_sum"]

    if agg10_df is not None:
        hh = hh.merge(agg10_df[["clust", "nh", "impfood", "impfoodc"]], on=["clust", "nh"], how="left")

    hh = hh.merge(
        pov_df[[c for c in ("clust", "nh", "loc2", "impfoodc") if c in pov_df.columns]],
        on=["clust", "nh"],
        how="left",
        suffixes=("_agg10", "_pov"),
    )
    pov_col = "impfoodc_pov" if "impfoodc_pov" in hh.columns else "impfoodc"

    hh_pos = hh.loc[hh["homepro"] > 0].copy()
    hh_pos["group"] = np.where(
        hh_pos["n_all_items"] == 0,
        "countable_only",
        np.where(hh_pos["n_all_items"] == hh_pos["n_items"], "all_only", "mixed"),
    )

    group_stats: dict[str, dict[str, float | int]] = {}
    for grp in ("countable_only", "mixed", "all_only"):
        g = hh_pos.loc[hh_pos["group"] == grp]
        if len(g) == 0:
            group_stats[grp] = {"n_households": 0}
            continue
        r_qp = g["calc_qp_sum"] / g["homepro"]
        r_no_all = g["calc_no_all_sum"] / g["homepro"]
        r_1pv = g["calc_1pv_sum"] / g["homepro"]
        r_1once = g["calc_1once_sum"] / g["homepro"]
        r_pov = g[pov_col] / g["calc_qp_sum"].replace(0.0, np.nan)
        group_stats[grp] = {
            "n_households": len(g),
            "qp_to_homepro_p10": float(r_qp.quantile(0.10)),
            "qp_to_homepro_p25": float(r_qp.quantile(0.25)),
            "qp_to_homepro_median": float(r_qp.median()),
            "qp_to_homepro_p75": float(r_qp.quantile(0.75)),
            "qp_to_homepro_p90": float(r_qp.quantile(0.90)),
            "no_all_to_homepro_p10": float(r_no_all.quantile(0.10)),
            "no_all_to_homepro_median": float(r_no_all.median()),
            "one_p_per_visit_to_homepro_median": float(r_1pv.median()),
            "one_p_once_to_homepro_median": float(r_1once.median()),
            "pov_impfoodc_to_qp_median": float(r_pov.dropna().median()) if r_pov.notna().any() else float("nan"),
        }

    # Chain integrity checks
    chain: dict[str, float | int] = {
        "exp7_exact_key_order_match": bool(same_order),
        "n_households_homepro_gt_0": len(hh_pos),
        "homepro_to_exp7_sum_max_abs_diff": float((hh_pos["homepro"] - hh_pos["exp7_hp_sum"]).abs().max()) if len(hh_pos) else 0.0,
    }
    if "impfoodc_agg10" in hh_pos.columns and pov_col in hh_pos.columns:
        matched = hh_pos.loc[hh_pos[pov_col].notna() & hh_pos["impfoodc_agg10"].notna()]
        chain["pov_to_agg10_impfoodc_max_abs_diff"] = (
            float((matched[pov_col] - matched["impfoodc_agg10"]).abs().max()) if len(matched) else 0.0
        )
        pure = matched.loc[matched["impfood"] == matched["homepro"]]
        for loc_code, name in ((1, "urban_recall_factor_median"), (2, "rural_recall_factor_median")):
            sub = pure.loc[pure["loc2"] == loc_code]
            chain[name] = float((sub["impfoodc_agg10"] / sub["homepro"]).median()) if len(sub) else float("nan")

    screener_no = df.loc[pd.to_numeric(df["s8hq1"], errors="coerce") == 2]
    chain["screener_no_rows"] = len(screener_no)
    chain["screener_no_with_exp7_hp_gt_0"] = int((screener_no["hp"] > 0).sum())

    return {
        "item_fit_loc2_schedule": _item_fit("loc2"),
        "item_fit_actual_schedule": _item_fit("actual"),
        "household_groups": group_stats,
        "chain": chain,
    }


# ---------------------------------------------------------------------------
# 3. What each valuation would do, on one wave
# ---------------------------------------------------------------------------

def apply_valuation_option(
    fa_df: pd.DataFrame,
    option: str,
    *,
    countable_key: str = DERIVATION_8H,
    all_key: str = DERIVATION_8H_ALL_CANDIDATE,
) -> pd.DataFrame:
    """Return a copy of ``fa_df`` with produced ``Expenditure`` & ``Derivation`` stamped.

    Price-only replicated visit slots (``Quantity`` NaN, ``Price`` non-null) and
    purchased rows are NEVER valued or stamped under any option.

    Supported ``option`` values:
    Any value already on a produced row is removed first, so an action means the
    same whether or not the wave is wired.

    - ``'none'``: no produced valuation, no derivation stamp.
    - ``'countable_qp'``: ``Q * P`` on active countable non-``All`` rows only.
    - ``'all_units_qp'``: ``Q * P`` on all active produced rows (``countable_key``
      on non-``All``, ``all_key`` on ``u == 'All'``; pass ``all_key=countable_key``
      to simulate unified ``8h-farmgate``).
    - ``'all_unit_price_per_visit'``: negative control applying ``1 * P`` per active
      visit on ``u == 'All'`` and ``Q * P`` on countable units.
    """
    valid_options = ("none", "countable_qp", "all_units_qp", "all_unit_price_per_visit")
    if option not in valid_options:
        raise ValueError(f"unknown option {option!r}; expected one of {valid_options}")

    out = fa_df.copy()
    is_prod = out.index.get_level_values("s").astype(str) == "produced"
    is_all = out.index.get_level_values("u").astype(str) == ALL_UNIT_LABEL
    out.loc[is_prod, "Expenditure"] = np.nan
    qv = pd.to_numeric(out["Quantity"], errors="coerce")
    pv = pd.to_numeric(out["Price"], errors="coerce")
    both = is_prod & qv.notna() & np.isfinite(qv) & (qv > 0) & pv.notna() & np.isfinite(pv) & (pv > 0)

    deriv = pd.Series(pd.NA, index=out.index, dtype="object")
    if option == "countable_qp":
        mask = both & (~is_all)
        out.loc[mask, "Expenditure"] = qv.loc[mask] * pv.loc[mask]
        deriv.loc[mask] = countable_key
    elif option == "all_units_qp":
        mask_cnt = both & (~is_all)
        mask_all = both & is_all
        out.loc[both, "Expenditure"] = qv.loc[both] * pv.loc[both]
        deriv.loc[mask_cnt] = countable_key
        deriv.loc[mask_all] = all_key
    elif option == "all_unit_price_per_visit":
        mask_cnt = both & (~is_all)
        mask_all = both & is_all
        out.loc[mask_cnt, "Expenditure"] = qv.loc[mask_cnt] * pv.loc[mask_cnt]
        out.loc[mask_all, "Expenditure"] = 1.0 * pv.loc[mask_all]
        deriv.loc[mask_cnt] = countable_key
        deriv.loc[mask_all] = all_key

    out["Derivation"] = deriv
    return out


def simulate_8h_valuation_options(
    fa_df: pd.DataFrame,
    *,
    unit_kg: Mapping[str, float] | None = None,
    no_kg: Mapping[str, set[str]] | None = None,
    options: tuple[str, ...] = ("none", "countable_qp", "all_units_qp", "all_unit_price_per_visit"),
    run_sanity: bool = True,
) -> dict[str, dict[str, object]]:
    """Apply each action to ``fa_df`` and derive the food tables from that frame alone."""
    is_purch = fa_df.index.get_level_values("s").astype(str) == "purchased"
    is_prod = fa_df.index.get_level_values("s").astype(str) == "produced"
    n_prod = int(is_prod.sum())
    prod_q = pd.to_numeric(fa_df.loc[is_prod, "Quantity"], errors="coerce")
    n_active = int((prod_q.notna() & (prod_q > 0)).sum())
    purch_total = float(pd.to_numeric(fa_df.loc[is_purch, "Expenditure"], errors="coerce").sum())

    results: dict[str, dict[str, object]] = {}
    for opt in options:
        sim = apply_valuation_option(fa_df, opt)
        prod_e = pd.to_numeric(sim.loc[is_prod, "Expenditure"], errors="coerce")
        prod_d = sim.loc[is_prod, "Derivation"]
        purch_d = sim.loc[is_purch, "Derivation"]
        price_only_mask = is_prod & pd.to_numeric(sim["Quantity"], errors="coerce").isna()

        n_valued = int(prod_e.notna().sum())
        e_prod_sum = float(prod_e.sum(skipna=True))
        own_share = e_prod_sum / (e_prod_sum + purch_total) if (e_prod_sum + purch_total) > 0 else 0.0

        fe_tot = tr.food_expenditures_from_acquired(sim, basis="total")
        fe_pur = tr.food_expenditures_from_acquired(sim, basis="purchased")
        fp_kgv = tr.food_prices_from_acquired(sim, units="kgvalue", unit_kg=unit_kg, no_kg=no_kg)
        fp_uv = tr.food_prices_from_acquired(sim, units="unitvalue", unit_kg=unit_kg, no_kg=no_kg)

        sane_ok: bool | None = None
        if run_sanity:
            if len(fp_kgv) > 0:
                sr = is_this_feature_sane(fp_kgv, "GhanaLSS", "food_prices")
                sane_ok = bool(sr.ok)
            else:
                sane_ok = False

        results[opt] = {
            "valued_produced_rows": n_valued,
            "valued_share_of_all_produced": n_valued / n_prod if n_prod else 0.0,
            "valued_share_of_active_produced": n_valued / n_active if n_active else 0.0,
            "stamped_countable_rows": int((prod_d == DERIVATION_8H).sum()),
            "stamped_all_rows": int((prod_d == DERIVATION_8H_ALL_CANDIDATE).sum()),
            "stamped_purchased_rows": int(purch_d.notna().sum()),
            "stamped_price_only_rows": int(sim.loc[price_only_mask, "Derivation"].notna().sum()),
            "produced_expenditure_sum": e_prod_sum,
            "purchased_expenditure_sum": purch_total,
            "own_production_value_share": own_share,
            "food_expenditures_total_rows": len(fe_tot),
            "food_expenditures_total_sum": float(fe_tot["Expenditure"].sum()),
            "food_expenditures_purchased_rows": len(fe_pur),
            "food_expenditures_purchased_sum": float(fe_pur["Expenditure"].sum()),
            "food_prices_kgvalue_rows": len(fp_kgv),
            "food_prices_kgvalue_median": float(fp_kgv["Price"].median()) if len(fp_kgv) else float("nan"),
            "food_prices_kgvalue_sane": sane_ok,
            "food_prices_unitvalue_rows": len(fp_uv),
            "food_prices_unitvalue_median": float(fp_uv["Price"].median()) if len(fp_uv) else float("nan"),
            "kg_factor_sources": dict(fp_kgv.attrs.get("kg_factor_sources", {})),
        }

    return results


# ---------------------------------------------------------------------------
# 4. Held-data loader (GhanaLSS 1991-92 only; never builds non-1991-92 waves)
# ---------------------------------------------------------------------------

def load_ghanalss_1991_8h_all_unit_audit(*, include_simulation: bool = True) -> dict[str, object]:
    """Run the full GH #1130 read-only audit on held ``GhanaLSS`` ``1991-92`` data."""
    import lsms_library as ll

    w91 = countries_root() / "GhanaLSS" / WAVE / "Data"
    s8h = get_dataframe(str(w91 / "S8H.DTA"), convert_categoricals=False)
    exp7 = get_dataframe(str(w91 / "EXP7.DTA"), convert_categoricals=False)
    sub26 = get_dataframe(str(w91 / "SUBAGG26.DTA"), convert_categoricals=False)
    agg10 = get_dataframe(str(w91 / "AGG10.DTA"), convert_categoricals=False)
    pov = get_dataframe(str(w91 / "POV_GH.DTA"), convert_categoricals=False)
    s0b = get_dataframe(str(w91 / "S0B.DTA"), convert_categoricals=False)

    gh = ll.Country("GhanaLSS")
    fa = gh.food_acquired(waves=[WAVE])

    out: dict[str, object] = {
        "raw_s8h": reconcile_raw_s8h_rows(s8h),
        "anatomy": audit_produced_row_anatomy(fa),
        "gss_benchmark": benchmark_s8h_against_gss_aggregates(
            s8h, exp7, pov, subagg26_df=sub26, agg10_df=agg10, s0b_df=s0b
        ),
    }
    if include_simulation:
        out["simulation"] = simulate_8h_valuation_options(
            fa,
            unit_kg=gh._unit_kg_factors(),
            no_kg=gh._no_kg_factor_cells(),
            run_sanity=True,
        )
    return out
