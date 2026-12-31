"""Read-only diagnostic audit for Burkina Faso 2021-22 sub-1-XOF last purchases (GH #2135).

Investigates the 260 Section 7B last-purchase rows in the Burkina Faso 2021-22
Cross-Section (catalog 6277, ``Data/Cross_Section/s07b_me_bfa2021.dta``) whose
implied native unit value ``s07bq08 / s07bq07a <= 1 XOF`` — a pattern absent
from both the 2021-22 Panel (0 / 50,270 paid lines) and 2018-19 (0 / 97,966).

What it measures, and what it does not.  The rows are selected on the ratio of
the bill to the count, so a low ratio can come from the bill, from the count or
from neither being wrong.  The ratios, slopes and ``ehcvm_conso`` comparison below
describe the selected rows.  They can count against a reading that predicts
something else, but they do not say which field is affected, or how.

Two peer medians appear.  :func:`screen_sub1xof_hypotheses` uses the screen's
``cell_unit_value`` (recent paid reports above the cutoff in the same product,
unit and size).  :func:`compare_non25_bill_scaling` uses paid reports on the
25-FCFA grid, with no recency rule or cutoff.

Key design properties:
  * Read-only: never mutates served tables, cache files, or input DataFrames.
  * Build-isolated: imported by no wave/country builder and registered in no
    ``_BUILD_TRANSFORMS`` table, so Burkina Faso cache hashes are unaffected.
  * Reuse-first: builds directly on :func:`lsms_library.food_audit.last_purchase_screen`
    and :func:`lsms_library.food_audit.screen_last_purchases`, reading raw Stata
    files exclusively through :func:`lsms_library.local_tools.get_dataframe` and
    :func:`lsms_library.paths.countries_root`.

Row-level outputs retain the household keys (``grappe``, ``menage``).
"""
from __future__ import annotations

import warnings
from numbers import Integral, Real

import numpy as np
import pandas as pd

from lsms_library.food_audit import last_purchase_screen
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

COUNTRY = "Burkina_Faso"
WAVE = "2021-22"
CONTROL_WAVE = "2018-19"
DEFAULT_MAX_UNIT_VALUE: float = 1.0
CFA_COIN_GRID: float = 25.0
CFA_FIVE_GRID: float = 5.0
CONSO_RTOL: float = 1e-2
ANNUALIZATION_FACTOR: float = 365.0 / 7.0

_REQUIRED_SCREEN_COLS = (
    "s07bq01",
    "s07bq07a",
    "s07bq07b",
    "s07bq07c",
    "s07bq08",
    "purchased_remainder",
    "paid",
    "unit_value",
    "valued_876",
    "low_unit_value",
    "cell_unit_value",
    "cell_reports",
)

_QTY_BINS = (0.0, 0.99, 1.01, 2.01, 4.99, 9.99, 19.99, 49.99, np.inf)
_QTY_LABELS = ("<1", "1", "(1,2]", "(2,5)", "[5,10)", "[10,20)", "[20,50)", ">=50")


def _validate_positive_finite(value: Real, name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, Real) or not np.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be finite and positive; got {value!r}")
    return float(value)


def screen_sub1xof_hypotheses(
    screened_rows: pd.DataFrame,
    *,
    max_unit_value: float = DEFAULT_MAX_UNIT_VALUE,
    coin_grid: float = CFA_COIN_GRID,
    five_grid: float = CFA_FIVE_GRID,
) -> pd.DataFrame:
    """Annotate flagged ``<= max_unit_value`` rows with ratios for five arithmetic readings.

    Takes the ``rows`` DataFrame from :func:`lsms_library.food_audit.screen_last_purchases`
    (or :func:`lsms_library.food_audit.last_purchase_screen`) without mutating it,
    selects rows with ``paid`` and ``unit_value <= max_unit_value``, and attaches
    one ratio to ``cell_unit_value`` per reading.  A ratio near 1 says the reading
    lands on the peer median; it does not show that the reading is what happened:

    1. ``ratio_raw_uv_to_peer``: ``(s07bq08 / s07bq07a) / cell_unit_value`` (as recorded).
    2. ``ratio_bill_as_uv_to_peer``: ``s07bq08 / cell_unit_value`` (the bill read as
       a price per unit).
    3. ``ratio_100x_uv_to_peer``: ``(100 * unit_value) / cell_unit_value`` (the bill times 100).
    4. ``ratio_1000x_uv_to_peer``: ``(1000 * unit_value) / cell_unit_value`` (the bill times 1,000).
    5. ``ratio_swapped_to_peer``: ``(s07bq07a / s07bq08) / cell_unit_value`` (bill and count exchanged).
    """
    cutoff = _validate_positive_finite(max_unit_value, "max_unit_value")
    c_grid = _validate_positive_finite(coin_grid, "coin_grid")
    f_grid = _validate_positive_finite(five_grid, "five_grid")

    missing = [c for c in _REQUIRED_SCREEN_COLS if c not in screened_rows.columns]
    if missing:
        raise KeyError(f"screen_sub1xof_hypotheses: missing columns {missing}")

    paid = screened_rows["paid"].fillna(False).to_numpy(dtype=bool)
    uv = pd.to_numeric(screened_rows["unit_value"], errors="coerce").to_numpy(dtype=float)
    keep = paid & np.isfinite(uv) & (uv <= cutoff)
    out = screened_rows.loc[keep].copy()

    if out.empty:
        for col, dtype in (
            ("strictly_below_cutoff", "bool"),
            ("off_25_grid", "bool"),
            ("on_5_grid", "bool"),
            ("exp_876", "float64"),
            ("exp_if_bill_is_uv", "float64"),
            ("exp_if_peer_uv", "float64"),
            ("ratio_raw_uv_to_peer", "float64"),
            ("ratio_bill_as_uv_to_peer", "float64"),
            ("ratio_100x_uv_to_peer", "float64"),
            ("ratio_1000x_uv_to_peer", "float64"),
            ("ratio_swapped_to_peer", "float64"),
        ):
            out[col] = pd.Series(dtype=dtype)
        return out.reset_index(drop=True)

    bill = pd.to_numeric(out["s07bq08"], errors="coerce").to_numpy(dtype=float)
    qty = pd.to_numeric(out["s07bq07a"], errors="coerce").to_numpy(dtype=float)
    rem = pd.to_numeric(out["purchased_remainder"], errors="coerce").to_numpy(dtype=float)
    uv_sub = pd.to_numeric(out["unit_value"], errors="coerce").to_numpy(dtype=float)
    peer = pd.to_numeric(out["cell_unit_value"], errors="coerce").to_numpy(dtype=float)
    valued = out["valued_876"].fillna(False).to_numpy(dtype=bool)

    has_peer = np.isfinite(peer) & (peer > 0)
    safe_peer = np.where(has_peer, peer, np.nan)
    safe_bill = np.where(bill > 0, bill, np.nan)

    out["strictly_below_cutoff"] = uv_sub < cutoff
    out["off_25_grid"] = ~np.isclose(np.mod(bill, c_grid), 0.0) & ~np.isclose(np.mod(bill, c_grid), c_grid)
    out["on_5_grid"] = np.isclose(np.mod(bill, f_grid), 0.0) | np.isclose(np.mod(bill, f_grid), f_grid)
    out["exp_876"] = np.where(valued, rem * uv_sub, np.nan)
    out["exp_if_bill_is_uv"] = np.where(valued, rem * bill, np.nan)
    out["exp_if_peer_uv"] = np.where(valued & has_peer, rem * safe_peer, np.nan)

    with np.errstate(divide="ignore", invalid="ignore"):
        out["ratio_raw_uv_to_peer"] = uv_sub / safe_peer
        out["ratio_bill_as_uv_to_peer"] = bill / safe_peer
        out["ratio_100x_uv_to_peer"] = (100.0 * uv_sub) / safe_peer
        out["ratio_1000x_uv_to_peer"] = (1000.0 * uv_sub) / safe_peer
        out["ratio_swapped_to_peer"] = (qty / safe_bill) / safe_peer

    return out.reset_index(drop=True)


def summarize_hypotheses(flagged: pd.DataFrame) -> pd.DataFrame:
    """Summarize each reading's ratio to ``cell_unit_value``."""
    specs = (
        ("raw_uv", "ratio_raw_uv_to_peer"),
        ("bill_as_unit_price", "ratio_bill_as_uv_to_peer"),
        ("scale_100x", "ratio_100x_uv_to_peer"),
        ("scale_1000x", "ratio_1000x_uv_to_peer"),
        ("field_swap", "ratio_swapped_to_peer"),
    )
    rows = []
    for name, col in specs:
        if col not in flagged.columns:
            raise KeyError(f"summarize_hypotheses: missing column {col!r}")
        s = pd.to_numeric(flagged[col], errors="coerce").dropna()
        if s.empty:
            rows.append({
                "hypothesis": name,
                "evaluated": 0,
                "median_ratio": np.nan,
                "q25_ratio": np.nan,
                "q75_ratio": np.nan,
                "exact_1": 0,
                "within_25pct": 0,
                "within_2x": 0,
            })
        else:
            rows.append({
                "hypothesis": name,
                "evaluated": int(len(s)),
                "median_ratio": float(s.median()),
                "q25_ratio": float(s.quantile(0.25)),
                "q75_ratio": float(s.quantile(0.75)),
                "exact_1": int(np.isclose(s, 1.0).sum()),
                "within_25pct": int(s.between(0.8, 1.25).sum()),
                "within_2x": int(s.between(0.5, 2.0).sum()),
            })
    return pd.DataFrame(rows)


def bill_quantity_elasticity(
    paid_rows: pd.DataFrame,
    *,
    max_unit_value: float = DEFAULT_MAX_UNIT_VALUE,
    min_flagged: int = 10,
) -> pd.DataFrame:
    """Within-cell OLS elasticity of ``log(s07bq08)`` on ``log(s07bq07a)``.

    Dividing ordinary bills by one constant would leave their slope as it was, so a
    flat slope on the flagged rows counts against that reading in that cell.  It
    does not separate the readings that remain: bills that do not depend on the
    count and counts that are wrong beside ordinary bills give the same flat slope.
    The flagged rows are selected on ``bill / count``, so neither slope is a
    population elasticity.
    """
    cutoff = _validate_positive_finite(max_unit_value, "max_unit_value")
    if isinstance(min_flagged, bool) or not isinstance(min_flagged, Integral) or min_flagged < 2:
        raise ValueError("min_flagged must be an integer >= 2")

    required = ("s07bq01", "s07bq07a", "s07bq07b", "s07bq07c", "s07bq08")
    missing = [c for c in required if c not in paid_rows.columns]
    if missing:
        raise KeyError(f"bill_quantity_elasticity: missing columns {missing}")

    df = paid_rows.copy()
    q = pd.to_numeric(df["s07bq07a"], errors="coerce")
    b = pd.to_numeric(df["s07bq08"], errors="coerce")
    df = df.loc[(q > 0) & (b > 0)].copy()
    df["_q"] = q.loc[df.index].astype(float)
    df["_b"] = b.loc[df.index].astype(float)
    df["_uv"] = df["_b"] / df["_q"]

    def _ols(sub: pd.DataFrame) -> tuple[float, float]:
        if len(sub) < 2:
            return np.nan, np.nan
        lx = np.log(sub["_q"].to_numpy(dtype=float))
        ly = np.log(sub["_b"].to_numpy(dtype=float))
        vx = float(np.var(lx))
        vy = float(np.var(ly))
        if vx <= 0.0:
            return np.nan, np.nan
        cov = float(np.mean((lx - lx.mean()) * (ly - ly.mean())))
        slope = cov / vx
        corr = cov / np.sqrt(vx * vy) if vy > 0.0 else np.nan
        return slope, corr

    low = df.loc[df["_uv"] <= cutoff]
    records = []
    for (prod, u, sz), g_low in low.groupby(["s07bq01", "s07bq07b", "s07bq07c"], sort=True):
        if len(g_low) < min_flagged:
            continue
        g_norm = df.loc[
            (df["s07bq01"] == prod)
            & (df["s07bq07b"] == u)
            & (df["s07bq07c"] == sz)
            & (df["_uv"] > cutoff)
        ]
        sl_low, r_low = _ols(g_low)
        sl_norm, r_norm = _ols(g_norm)
        records.append({
            "s07bq01": int(prod),
            "s07bq07b": int(u),
            "s07bq07c": int(sz),
            "n_flagged": int(len(g_low)),
            "slope_flagged": sl_low,
            "corr_flagged": r_low,
            "n_normal": int(len(g_norm)),
            "slope_normal": sl_norm,
            "corr_normal": r_norm,
        })
    cols = [
        "s07bq01", "s07bq07b", "s07bq07c",
        "n_flagged", "slope_flagged", "corr_flagged",
        "n_normal", "slope_normal", "corr_normal",
    ]
    out = pd.DataFrame(records, columns=cols)
    return out.sort_values("n_flagged", ascending=False, ignore_index=True) if not out.empty else out


def compare_non25_bill_scaling(
    paid_rows: pd.DataFrame,
    *,
    coin_grid: float = CFA_COIN_GRID,
    max_unit_value: float = DEFAULT_MAX_UNIT_VALUE,
) -> pd.DataFrame:
    """Measure how off-25-FCFA-grid bills scale with purchase count ``s07bq07a``.

    The cell median here is over paid reports on the grid, with no recency rule.
    Medians by count bin: in the 2021-22 Panel the unit value of the off-grid bills
    (5.72% of paid rows) stays at 1.7-1.9 times the cell median up to a count of 50
    (four rows lie above that), so their bills rise with the count.  In the
    Cross-Section (10.97% of paid rows) the bill stays at 0.5-1.05 times the cell
    median from a count of 3 up, so the unit value falls; 238 of the 260 flagged
    rows are off the grid.  The table describes how the two files differ.  It does
    not identify the step that made them differ.
    """
    grid = _validate_positive_finite(coin_grid, "coin_grid")
    cutoff = _validate_positive_finite(max_unit_value, "max_unit_value")

    required = ("s07bq01", "s07bq07a", "s07bq07b", "s07bq07c", "s07bq08")
    missing = [c for c in required if c not in paid_rows.columns]
    if missing:
        raise KeyError(f"compare_non25_bill_scaling: missing columns {missing}")

    df = paid_rows.copy()
    q = pd.to_numeric(df["s07bq07a"], errors="coerce")
    b = pd.to_numeric(df["s07bq08"], errors="coerce")
    df = df.loc[(q > 0) & (b > 0)].copy()
    df["_q"] = q.loc[df.index].astype(float)
    df["_b"] = b.loc[df.index].astype(float)
    df["_uv"] = df["_b"] / df["_q"]
    on_grid = np.isclose(np.mod(df["_b"], grid), 0.0) | np.isclose(np.mod(df["_b"], grid), grid)

    cell_ref = (
        df.loc[on_grid]
        .groupby(["s07bq01", "s07bq07b", "s07bq07c"], dropna=False)["_uv"]
        .median()
        .rename("_cell_uv")
    )
    n25 = df.loc[~on_grid].merge(
        cell_ref, on=["s07bq01", "s07bq07b", "s07bq07c"], how="left"
    )
    n25["q_bin"] = pd.cut(n25["_q"], bins=_QTY_BINS, labels=_QTY_LABELS)
    n25["_uv_over_c"] = n25["_uv"] / n25["_cell_uv"]
    n25["_b_over_c"] = n25["_b"] / n25["_cell_uv"]

    records = []
    for label in _QTY_LABELS:
        g = n25.loc[n25["q_bin"] == label]
        records.append({
            "q_bin": label,
            "n": int(len(g)),
            "median_count": float(g["_q"].median()) if len(g) else np.nan,
            "median_bill": float(g["_b"].median()) if len(g) else np.nan,
            "median_uv_over_cell": float(g["_uv_over_c"].dropna().median()) if g["_uv_over_c"].notna().any() else np.nan,
            "median_bill_over_cell": float(g["_b_over_c"].dropna().median()) if g["_b_over_c"].notna().any() else np.nan,
            "n_uv_le_cutoff": int((g["_uv"] <= cutoff).sum()),
        })
    return pd.DataFrame(records)


def reconcile_with_conso(
    flagged: pd.DataFrame,
    conso_achat: pd.DataFrame,
    *,
    rtol: float = CONSO_RTOL,
    annualization: float = ANNUALIZATION_FACTOR,
) -> pd.DataFrame:
    """Reconcile flagged section 7B rows against ``ehcvm_conso`` (``modep == 1``).

    Matches on ``(grappe, menage, vague, s07bq01 == codpr)`` without mutating
    either input. If ``conso_achat`` contains a ``modep`` column, filters to
    ``modep == 1`` (Achat).  Keys must be unique and recorded on both sides.

    ``matches_876_raw`` means the annualised value is within ``rtol`` of the #876
    value; ``differs_from_876`` means it is not, in either direction.  Neither says
    how the consumption file was made.
    """
    tol = _validate_positive_finite(rtol, "rtol")
    ann = _validate_positive_finite(annualization, "annualization")

    req_f = ("grappe", "menage", "vague", "s07bq01", "purchased_remainder", "unit_value", "valued_876")
    miss_f = [c for c in req_f if c not in flagged.columns]
    if miss_f:
        raise KeyError(f"reconcile_with_conso: flagged missing columns {miss_f}")

    req_c = ("grappe", "menage", "vague", "codpr", "depan")
    miss_c = [c for c in req_c if c not in conso_achat.columns]
    if miss_c:
        raise KeyError(f"reconcile_with_conso: conso_achat missing columns {miss_c}")

    conso = conso_achat.copy()
    if "modep" in conso.columns:
        conso = conso.loc[pd.to_numeric(conso["modep"], errors="coerce").eq(1)].copy()

    keys_c = ["grappe", "menage", "vague", "codpr"]
    for col in keys_c:
        conso[col] = pd.to_numeric(conso[col], errors="coerce").astype("Int64")
    conso["depan"] = pd.to_numeric(conso["depan"], errors="coerce").astype(float)
    if conso.duplicated(subset=keys_c).any():
        raise ValueError("reconcile_with_conso: duplicate (grappe, menage, vague, codpr) in conso_achat")

    out = flagged.copy()
    if out.empty:
        for col, dtype in (
            ("depan", "float64"),
            ("exp_conso_weekly", "float64"),
            ("conso_implied_uv", "float64"),
            ("ratio_conso_to_876", "float64"),
            ("conso_matches_876", "bool"),
            ("conso_differs_876", "bool"),
            ("conso_status", "string"),
        ):
            out[col] = pd.Series(dtype=dtype)
        return out

    out["_grappe_k"] = pd.to_numeric(out["grappe"], errors="coerce").astype("Int64")
    out["_menage_k"] = pd.to_numeric(out["menage"], errors="coerce").astype("Int64")
    out["_vague_k"] = pd.to_numeric(out["vague"], errors="coerce").astype("Int64")
    out["_codpr_k"] = pd.to_numeric(out["s07bq01"], errors="coerce").astype("Int64")

    keys_f = ["_grappe_k", "_menage_k", "_vague_k", "_codpr_k"]
    if out[keys_f].isna().any().any():
        raise ValueError("reconcile_with_conso: missing (grappe, menage, vague, s07bq01) in flagged")
    if out.duplicated(subset=keys_f).any():
        raise ValueError("reconcile_with_conso: duplicate (grappe, menage, vague, s07bq01) in flagged")

    conso_ren = conso[keys_c + ["depan"]].rename(columns={
        "grappe": "_grappe_k",
        "menage": "_menage_k",
        "vague": "_vague_k",
        "codpr": "_codpr_k",
    })
    merged = out.merge(
        conso_ren,
        on=["_grappe_k", "_menage_k", "_vague_k", "_codpr_k"],
        how="left",
        validate="one_to_one",
    ).drop(columns=["_grappe_k", "_menage_k", "_vague_k", "_codpr_k"])

    rem = pd.to_numeric(merged["purchased_remainder"], errors="coerce").to_numpy(dtype=float)
    uv = pd.to_numeric(merged["unit_value"], errors="coerce").to_numpy(dtype=float)
    valued = merged["valued_876"].fillna(False).to_numpy(dtype=bool)
    exp_876 = (
        pd.to_numeric(merged["exp_876"], errors="coerce").to_numpy(dtype=float)
        if "exp_876" in merged.columns
        else np.where(valued, rem * uv, np.nan)
    )
    depan = merged["depan"].to_numpy(dtype=float)
    exp_wk = depan / ann
    has_depan = np.isfinite(exp_wk)
    pos_rem = np.isfinite(rem) & (rem > 0)

    with np.errstate(divide="ignore", invalid="ignore"):
        conso_uv = np.where(has_depan & pos_rem, exp_wk / np.where(pos_rem, rem, np.nan), np.nan)
        ratio = np.where(
            has_depan & valued & (exp_876 > 0),
            exp_wk / np.where(exp_876 > 0, exp_876, np.nan),
            np.nan,
        )

    matches = valued & has_depan & np.isclose(exp_wk, exp_876, rtol=tol, atol=0.0)
    differs = valued & has_depan & ~matches
    status = np.select(
        [
            ~pos_rem & ~has_depan,
            pos_rem & ~valued & has_depan,
            matches,
            differs,
            valued & ~has_depan,
        ],
        [
            "zero_remainder_no_achat",
            "unvalued_876_has_conso",
            "matches_876_raw",
            "differs_from_876",
            "missing_conso",
        ],
        default="other",
    )

    merged["exp_876"] = exp_876
    merged["exp_conso_weekly"] = exp_wk
    merged["conso_implied_uv"] = conso_uv
    merged["ratio_conso_to_876"] = ratio
    merged["conso_matches_876"] = matches
    merged["conso_differs_876"] = differs
    merged["conso_status"] = pd.Series(status, index=merged.index, dtype="string")
    return merged


def _sum_recorded(values: pd.Series) -> float:
    """Sum the recorded values; NaN, not 0, where none is recorded."""
    return values.sum(min_count=1)


def summarize_conso_status(reconciled: pd.DataFrame) -> pd.DataFrame:
    """Rows and weekly sums by ``conso_status``."""
    return (
        reconciled.groupby("conso_status", dropna=False)
        .agg(
            rows=("s07bq08", "size"),
            exp_876_sum=("exp_876", _sum_recorded),
            exp_conso_weekly_sum=("exp_conso_weekly", _sum_recorded),
            exp_if_bill_is_uv_sum=("exp_if_bill_is_uv", _sum_recorded),
            exp_if_peer_uv_sum=("exp_if_peer_uv", _sum_recorded),
        )
        .reset_index()
        .sort_values("rows", ascending=False, ignore_index=True)
    )


def summarize_by_product(reconciled: pd.DataFrame) -> pd.DataFrame:
    """Aggregate flagged rows to one row per product."""
    if reconciled.empty:
        return pd.DataFrame(columns=[
            "s07bq01", "prod_label", "n", "with_remainder", "valued_876",
            "unpriced_with_remainder", "strictly_below_cutoff", "equal_cutoff",
            "off_25_grid", "median_count", "median_bill", "median_uv",
            "exp_876_sum", "conso_matched", "conso_matches_876",
            "conso_differs_876", "exp_conso_weekly_sum",
        ])

    df = reconciled.copy()
    if "prod_label" not in df.columns:
        df["prod_label"] = df["s07bq01"].astype("Int64").astype("string")
    df["_s07bq01_int"] = pd.to_numeric(df["s07bq01"], errors="coerce").astype("Int64")
    df["_pos_rem"] = pd.to_numeric(df["purchased_remainder"], errors="coerce").gt(0)
    df["_unpriced_pos"] = df["_pos_rem"] & ~df["valued_876"].fillna(False)
    df["_eq_cut"] = ~df["strictly_below_cutoff"].fillna(False)

    grouped = (
        df.groupby(["_s07bq01_int", "prod_label"], dropna=False)
        .agg(
            n=("s07bq08", "size"),
            with_remainder=("_pos_rem", "sum"),
            valued_876=("valued_876", "sum"),
            unpriced_with_remainder=("_unpriced_pos", "sum"),
            strictly_below_cutoff=("strictly_below_cutoff", "sum"),
            equal_cutoff=("_eq_cut", "sum"),
            off_25_grid=("off_25_grid", "sum"),
            median_count=("s07bq07a", "median"),
            median_bill=("s07bq08", "median"),
            median_uv=("unit_value", "median"),
            exp_876_sum=("exp_876", _sum_recorded),
            conso_matched=("depan", "count"),
            conso_matches_876=("conso_matches_876", "sum"),
            conso_differs_876=("conso_differs_876", "sum"),
            exp_conso_weekly_sum=("exp_conso_weekly", _sum_recorded),
        )
        .reset_index()
        .rename(columns={"_s07bq01_int": "s07bq01"})
        .sort_values(["n", "s07bq01"], ascending=[False, True], ignore_index=True)
    )
    for col in (
        "n", "with_remainder", "valued_876", "unpriced_with_remainder",
        "strictly_below_cutoff", "equal_cutoff", "off_25_grid",
        "conso_matched", "conso_matches_876", "conso_differs_876",
    ):
        grouped[col] = grouped[col].astype(int)
    return grouped


def audit_burkina_three_files(
    *,
    max_unit_value: float = DEFAULT_MAX_UNIT_VALUE,
) -> dict[str, pd.DataFrame]:
    """Run the full read-only GH #2135 audit on Burkina Faso 2018-19 & 2021-22.

    Reads only sanctioned L1 sources via :func:`lsms_library.food_audit.last_purchase_screen`
    and :func:`lsms_library.local_tools.get_dataframe` under :func:`countries_root`.
    Never writes parquets or mutates served tables.

    Returns a dict with keys:
      * ``three_file_table`` — counts for the three files
      * ``by_product`` — 17-product breakdown with ``ehcvm_conso`` counts
      * ``hypotheses`` — ratio to the peer median under each of the 5 readings
      * ``elasticity`` — within-cell ``log(bill)`` vs ``log(count)`` slopes
      * ``panel_non25_scaling`` / ``cs_non25_scaling`` — off-25-FCFA scaling tables
      * ``conso_summary`` — breakdown of ``ehcvm_conso`` ``conso_status`` counts & sums
      * ``flagged_reconciled`` — row-level reconciled frame
    """
    cutoff = _validate_positive_finite(max_unit_value, "max_unit_value")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        scr = last_purchase_screen(
            COUNTRY,
            waves=[CONTROL_WAVE, WAVE],
            max_unit_value=cutoff,
        )

    rows = scr.rows
    root_21 = countries_root() / COUNTRY / WAVE / "Data"

    # Build the 3-file summary table.
    file_specs = (
        ("2018-19", ""),
        ("2021-22", "Panel"),
        ("2021-22", "Cross_Section"),
    )
    three_rows = []
    for t_val, comp in file_specs:
        sub = rows.loc[(rows["t"] == t_val) & (rows["component"] == comp)]
        paid = sub.loc[sub["paid"].fillna(False)]
        hit = sub.loc[sub["low_unit_value"].fillna(False)]
        pos_rem = hit.loc[hit["purchased_remainder"] > 0]
        val = pos_rem.loc[pos_rem["valued_876"].fillna(False)]
        b = pd.to_numeric(paid["s07bq08"], errors="coerce")
        off_25 = int((~np.isclose(np.mod(b, CFA_COIN_GRID), 0.0) & ~np.isclose(np.mod(b, CFA_COIN_GRID), CFA_COIN_GRID)).sum())
        off_5 = int((~np.isclose(np.mod(b, CFA_FIVE_GRID), 0.0) & ~np.isclose(np.mod(b, CFA_FIVE_GRID), CFA_FIVE_GRID)).sum())
        three_rows.append({
            "t": t_val,
            "component": comp or "All",
            "total_lines": int(len(sub)),
            "paid_lines": int(len(paid)),
            "low_unit_value": int(len(hit)),
            "households": int(hit[["grappe", "menage"]].drop_duplicates().shape[0]) if len(hit) else 0,
            "clusters": int(hit["grappe"].nunique()) if len(hit) else 0,
            "products": int(hit["s07bq01"].nunique()) if len(hit) else 0,
            "vague_1": int((hit["vague"] == 1).sum()),
            "vague_2": int((hit["vague"] == 2).sum()),
            "with_remainder": int(len(pos_rem)),
            "valued_876": int(len(val)),
            "unpriced_with_remainder": int(len(pos_rem) - len(val)),
            "zero_remainder": int(len(hit) - len(pos_rem)),
            "strictly_below_one_all": int((hit["unit_value"] < cutoff).sum()),
            "strictly_below_one_pos_rem": int((pos_rem["unit_value"] < cutoff).sum()),
            "exp_876_sum": float((val["purchased_remainder"] * val["unit_value"]).sum()) if len(val) else 0.0,
            "paid_off_25_grid": off_25,
            "paid_off_25_pct": float(off_25 / len(paid) * 100.0) if len(paid) else 0.0,
            "paid_off_5_grid": off_5,
        })
    three_file_table = pd.DataFrame(three_rows)

    # Cross-Section detailed screening + product labels + ehcvm_conso reconciliation.
    cs_rows = rows.loc[(rows["t"] == WAVE) & (rows["component"] == "Cross_Section")].copy()
    p_rows = rows.loc[(rows["t"] == WAVE) & (rows["component"] == "Panel")].copy()

    cs_lbl = get_dataframe(
        root_21 / "Cross_Section" / "s07b_me_bfa2021.dta",
        convert_categoricals=True,
        missing_codes=False,
    )
    cs_rows["prod_label"] = cs_lbl["s07bq01"].astype("string").to_numpy()

    flagged = screen_sub1xof_hypotheses(cs_rows, max_unit_value=cutoff)
    conso_cs = get_dataframe(
        root_21 / "Cross_Section" / "ehcvm_conso_bfa2021.dta",
        convert_categoricals=False,
        missing_codes=False,
    )
    reconciled = reconcile_with_conso(flagged, conso_cs)

    return {
        "three_file_table": three_file_table,
        "by_product": summarize_by_product(reconciled),
        "hypotheses": summarize_hypotheses(flagged),
        "elasticity": bill_quantity_elasticity(cs_rows.loc[cs_rows["paid"].fillna(False)], max_unit_value=cutoff),
        "panel_non25_scaling": compare_non25_bill_scaling(p_rows.loc[p_rows["paid"].fillna(False)], max_unit_value=cutoff),
        "cs_non25_scaling": compare_non25_bill_scaling(cs_rows.loc[cs_rows["paid"].fillna(False)], max_unit_value=cutoff),
        "conso_summary": summarize_conso_status(reconciled),
        "flagged_reconciled": reconciled,
    }
