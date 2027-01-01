"""Read-only pre-wiring & construction audit of EHCVM 2021-22 NSU food weights
for Togo (``ehcvm_nsu_tgo2021.dta``) and Côte d'Ivoire (``ehcvm_nsu_civ2021.dta``)
(GH #1598).

This module is strictly diagnostic and unimported by any runtime module,
country builder, or ``_BUILD_TRANSFORMS`` entry point (0 cache hashes moved).
All data reads use the sanctioned ``get_dataframe`` / ``get_categorical_mapping`` /
``df_data_grabber`` path rooted at ``countries_root()``.
"""
from __future__ import annotations

import importlib.util
import warnings
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from . import ehcvm
from .country import Country, _categorical_key_column, _enforce_canonical_spellings
from .local_tools import IdWalkError, df_data_grabber, get_categorical_mapping, get_dataframe, id_walk
from .paths import countries_root
from .transformations import food_kg_factors

#: Togo 2018 -> 2021-22 size codes are aligned on 0..6 (98 is unweighed in NSU).
TOGO_GRADED_SIZES = (1, 2, 3)

#: Côte d'Ivoire 2021-22 size codes shifted vs 2018-19:
#: 1=Très petit, 2=Petit, 3=Moyen, 4=Grand, 5=Très grand, 7=Quart, 8=Demi, 9=Entier.
CIV_GRADED_PMG_SIZES = (2, 3, 4)
CIV_GRADED_5LVL_SIZES = (1, 2, 3, 4, 5)
CIV_SIZE_CODE_2018_TO_2021: dict[int, int] = {
    0: 0,  # Taille unique -> 0. Unité de taille unique
    1: 2,  # Petit -> 2. Petit
    2: 3,  # Moyen -> 3. Moyen
    3: 4,  # Grand -> 4. Grand
    4: 7,  # Quart -> 7. Quart
    5: 8,  # Demi -> 8. Demi
    6: 9,  # Entier -> 9. Entier
}


# ---------------------------------------------------------------------------
# Pure, offline-testable diagnostic primitives
# ---------------------------------------------------------------------------


def detect_mean_median_swap(
    table: pd.DataFrame,
    *,
    keys: tuple[str, ...] = ("produitID", "uniteID", "tailleID"),
    summary_col: str = "poids_moyen",
    raw_col: str | None = "poids",
    median_col: str | None = None,
    sd_col: str | None = None,
    summary_to_grams: float = 1000.0,
    half_int_tol: float = 1e-2,
) -> dict[str, Any]:
    """Detect whether a published weight summary column is a mean or a swapped median.

    Works in two modes:
    1. **Raw market-weighing table** (Togo: ``raw_col`` given, ``sd_col`` None):
       groups by ``keys``, computes each key's empirical ``sd``, arithmetic ``mean``,
       and 1-stage ``median`` from ``raw_col``, checks whether ``summary_col`` matches
       the arithmetic mean, and measures half-integer gram parity on ``sd > 0`` keys.
    2. **Pre-aggregated stratum table** (Burkina Faso style: ``sd_col`` and
       ``median_col`` given, ``raw_col`` None): compares half-integer gram parity
       of ``summary_col`` vs ``median_col`` on ``sd > 0`` rows.

    A median of integer-gram weighings is an integer or half-integer (>95%), whereas
    an arithmetic mean over spread rows rarely is (<50%).
    """
    def _half_int_share(series: pd.Series) -> float:
        x = pd.to_numeric(series, errors="coerce").dropna().to_numpy(dtype=float)
        if not len(x):
            return float("nan")
        return float((np.abs(2.0 * x - np.round(2.0 * x)) < half_int_tol).mean())

    has_median_col = bool(median_col and median_col in table.columns)
    has_sd_col = bool(sd_col and sd_col in table.columns)

    if raw_col is not None and raw_col in table.columns:
        g = table.groupby(list(keys))
        key_mean = g[raw_col].mean().astype(float)
        key_med = g[raw_col].median().astype(float)
        key_sd = g[raw_col].std().fillna(0.0).astype(float)
        key_sum = g[summary_col].first().astype(float)
        spread = key_sd > 0
        summary_hi = _half_int_share(key_sum[spread] * summary_to_grams)
        median_hi = _half_int_share(key_med[spread] * summary_to_grams)
        max_rel_mean = float(
            ((key_sum - key_mean).abs() / key_mean.replace(0.0, np.nan)).max()
        )
        max_rel_med = float(
            ((key_sum - key_med).abs() / key_med.replace(0.0, np.nan)).max()
        )
        is_swapped = bool(summary_hi > 0.90 and max_rel_med < 1e-4 and max_rel_mean > 1e-3)
        return {
            "mode": "raw_weighings",
            "has_poids_median_col": has_median_col,
            "has_poids_sd_col": has_sd_col,
            "n_keys": int(len(key_mean)),
            "n_spread_keys": int(spread.sum()),
            "summary_nunique_per_key_max": int(g[summary_col].nunique().max()),
            "summary_half_int_share": summary_hi,
            "empirical_median_half_int_share": median_hi,
            "max_rel_diff_vs_mean": max_rel_mean,
            "max_rel_diff_vs_median": max_rel_med,
            "summary_matches_mean": bool(max_rel_mean < 1e-5),
            "labels_swapped": is_swapped,
        }

    if not (has_sd_col and has_median_col):
        raise ValueError(
            "Pre-aggregated swap check requires sd_col and median_col present in table"
        )
    spread = pd.to_numeric(table[sd_col], errors="coerce").fillna(0.0) > 0
    summary_hi = _half_int_share(table.loc[spread, summary_col] * summary_to_grams)
    median_hi = _half_int_share(table.loc[spread, median_col] * summary_to_grams)
    return {
        "mode": "pre_aggregated",
        "has_poids_median_col": True,
        "has_poids_sd_col": True,
        "n_rows": int(len(table)),
        "n_spread_rows": int(spread.sum()),
        "summary_half_int_share": summary_hi,
        "median_col_half_int_share": median_hi,
        "labels_swapped": bool(summary_hi > 0.90 and median_hi < 0.50),
    }


def aggregate_nsu_weighings(
    table: pd.DataFrame,
    *,
    product: str = "produitID",
    unit: str = "uniteID",
    size: str = "tailleID",
    weight: str = "poids",
    strata: tuple[str, ...] | None = None,
    unit_corr: str | None = None,
    size_corr: str | None = None,
    per_kg: float = 1000.0,
    two_stage: bool = True,
    source_col: str | None = None,
    exclude_sources: tuple[str, ...] = (),
) -> pd.Series:
    """Aggregate market weighings to national ``(product, unit, size) -> kg_per_unit``.

    When ``two_stage=True`` (requires ``strata``), takes the median within each
    ``(product, unit, size, *strata)`` cell first, then the national median of
    stratum medians — matching how sibling pre-aggregated ``ehcvm_nsu_*`` tables
    are reduced by ``ehcvm.nsu_unit_weights``. When ``two_stage=False``, takes
    the 1-stage pooled median of all positive weighings directly.
    """
    df = table
    if source_col and exclude_sources:
        df = df[~df[source_col].isin(exclude_sources)]

    u_ser = (
        df[unit_corr].fillna(df[unit])
        if unit_corr and unit_corr in df.columns
        else df[unit]
    )
    z_ser = (
        df[size_corr].fillna(df[size])
        if size_corr and size_corr in df.columns
        else df[size]
    )
    w_ser = pd.to_numeric(df[weight], errors="coerce")
    keep = (w_ser > 0) & df[product].notna() & u_ser.notna() & z_ser.notna()
    if two_stage:
        if not strata:
            raise ValueError("two_stage=True requires non-empty strata column names")
        keep = keep & df[list(strata)].notna().all(axis=1)

    work = pd.DataFrame(
        {
            "product": df.loc[keep, product].astype(float).astype("int64"),
            "unit": u_ser.loc[keep].astype(float).astype("int64"),
            "size": z_ser.loc[keep].astype(float).astype("int64"),
            "w": w_ser.loc[keep].astype(float),
        }
    )
    if two_stage and strata:
        for col in strata:
            work[col] = df.loc[keep, col].to_numpy()
        stage1 = work.groupby(["product", "unit", "size", *strata])["w"].median()
        out = stage1.groupby(level=[0, 1, 2]).median() / per_kg
    else:
        out = work.groupby(["product", "unit", "size"])["w"].median() / per_kg
    out.index.names = ["product", "unit", "size"]
    return out.rename("kg_per_unit")


def compare_weight_series(a: pd.Series, b: pd.Series) -> dict[str, Any]:
    """Compare two ``(product, unit, size) -> kg_per_unit`` Series."""
    shared = a.index.intersection(b.index)
    if len(shared) == 0:
        return {
            "shared_keys": 0,
            "a_only_keys": int(len(a.index.difference(b.index))),
            "b_only_keys": int(len(b.index.difference(a.index))),
            "exact_equal": 0,
            "within_1pct": 0,
            "within_5pct": 0,
            "within_10pct": 0,
            "diff_gt_1pct": 0,
            "median_ratio": float("nan"),
            "p05_ratio": float("nan"),
            "p95_ratio": float("nan"),
            "min_ratio": float("nan"),
            "max_ratio": float("nan"),
        }
    ratio = (a.loc[shared].astype(float) / b.loc[shared].astype(float)).dropna()
    rel = (ratio - 1.0).abs()
    return {
        "shared_keys": int(len(shared)),
        "a_only_keys": int(len(a.index.difference(b.index))),
        "b_only_keys": int(len(b.index.difference(a.index))),
        "exact_equal": int((rel <= 1e-12).sum()),
        "within_1pct": int((rel <= 0.01).sum()),
        "within_5pct": int((rel <= 0.05).sum()),
        "within_10pct": int((rel <= 0.10).sum()),
        "diff_gt_1pct": int((rel > 0.01).sum()),
        "median_ratio": float(ratio.median()),
        "p05_ratio": float(ratio.quantile(0.05)),
        "p95_ratio": float(ratio.quantile(0.95)),
        "min_ratio": float(ratio.min()),
        "max_ratio": float(ratio.max()),
    }


def compute_nsu_spread_and_inversions(
    table: pd.DataFrame,
    *,
    product: str = "produitID",
    unit: str = "uniteID",
    size: str = "tailleID",
    weight_g: str = "q110a",
    graded_sizes: tuple[int, ...] = (1, 2, 3),
    min_ratio: float = 10.0,
) -> dict[str, Any]:
    """Compute multi-scale (``max/min >= min_ratio``) and graded size-inversion counts."""
    w = pd.to_numeric(table[weight_g], errors="coerce")
    keep = (w > 0) & table[[product, unit, size]].notna().all(axis=1)
    work = pd.DataFrame(
        {
            "product": table.loc[keep, product].astype(float).astype("int64"),
            "unit": table.loc[keep, unit].astype(float).astype("int64"),
            "size": table.loc[keep, size].astype(float).astype("int64"),
            "w": w.loc[keep].astype(float),
        }
    )
    g = work.groupby(["product", "unit", "size"])["w"]
    cells = pd.DataFrame(
        {
            "rows": g.size(),
            "min_g": g.min(),
            "median_g": g.median(),
            "max_g": g.max(),
        }
    )
    cells["scale_ratio"] = cells["max_g"] / cells["min_g"]
    cells["several_scales"] = cells["scale_ratio"] >= min_ratio

    unstacked = cells["median_g"].unstack("size")
    inv_mask = pd.Series(False, index=unstacked.index)
    for idx_a in range(len(graded_sizes)):
        for idx_b in range(idx_a + 1, len(graded_sizes)):
            sa, sb = graded_sizes[idx_a], graded_sizes[idx_b]
            if sa in unstacked.columns and sb in unstacked.columns:
                inv_mask |= (unstacked[sa] > unstacked[sb]).fillna(False)

    return {
        "n_cells": int(len(cells)),
        "several_scales_cells": int(cells["several_scales"].sum()),
        "max_scale_ratio": float(cells["scale_ratio"].max()) if len(cells) else float("nan"),
        "p99_scale_ratio": float(cells["scale_ratio"].quantile(0.99)) if len(cells) else float("nan"),
        "inverted_pairs": int(inv_mask.sum()),
        "inverted_pair_keys": sorted(unstacked.index[inv_mask].tolist()),
        "cells": cells,
    }


def audit_stated_mass_units(
    table: pd.DataFrame,
    *,
    unit_col: str = "uniteID",
    unit_labels: dict[int, str],
    weight_col: str = "poids",
    per_kg: float = 1000.0,
    tolerance: float = 2.0,
) -> pd.DataFrame:
    """Compare stated-mass unit labels (e.g. ``Sac (25 Kg)``) against NSU medians."""
    w = pd.to_numeric(table[weight_col], errors="coerce") / per_kg
    u = pd.to_numeric(table[unit_col], errors="coerce")
    rows = []
    for code in sorted(int(c) for c in u.dropna().unique()):
        raw_lab = unit_labels.get(code, "")
        clean_lab = ehcvm._label_text(raw_lab) or str(raw_lab)
        stated = ehcvm._stated_kg(clean_lab)
        if pd.isna(stated):
            continue
        sub = w[(u == code) & (w > 0)]
        if sub.empty:
            continue
        med = float(sub.median())
        ratio = med / float(stated)
        rows.append(
            {
                "unit_code": code,
                "label": clean_lab,
                "stated_kg": float(stated),
                "rows": int(len(sub)),
                "median_kg": med,
                "ratio": ratio,
                "overruled": bool(ratio > tolerance or ratio < 1.0 / tolerance),
            }
        )
    return pd.DataFrame(rows)


def reconcile_corr_keys(
    table: pd.DataFrame,
    s21_keys: set[tuple[int, int, int]],
    *,
    product: str = "produitID",
    unit: str = "uniteID",
    size: str = "tailleID",
    unit_corr: str = "unite_corr",
    size_corr: str = "taille_corr",
) -> dict[str, Any]:
    """Compare raw ``(uniteID, tailleID)`` vs corrected ``(unite_corr, taille_corr)``."""
    p = pd.to_numeric(table[product], errors="coerce").astype("Int64")
    u_raw = pd.to_numeric(table[unit], errors="coerce").astype("Int64")
    z_raw = pd.to_numeric(table[size], errors="coerce").astype("Int64")
    u_c_raw = pd.to_numeric(table[unit_corr], errors="coerce").astype("Int64")
    z_c_raw = pd.to_numeric(table[size_corr], errors="coerce").astype("Int64")

    u_cor = u_c_raw.fillna(u_raw)
    z_cor = z_c_raw.fillna(z_raw)

    u_diff = u_c_raw.notna() & (u_c_raw != u_raw)
    z_diff = z_c_raw.notna() & (z_c_raw != z_raw)
    either_diff = u_diff | z_diff

    valid = p.notna() & u_raw.notna() & z_raw.notna() & u_cor.notna() & z_cor.notna()
    raw_tuples = [
        (int(a), int(b), int(c))
        for a, b, c in zip(p[valid], u_raw[valid], z_raw[valid])
    ]
    cor_tuples = [
        (int(a), int(b), int(c))
        for a, b, c in zip(p[valid], u_cor[valid], z_cor[valid])
    ]
    raw_set = set(raw_tuples)
    cor_set = set(cor_tuples)

    moved_mask = either_diff[valid].to_numpy(dtype=bool)
    moved_raw_in_s21 = sum(
        t in s21_keys for t, m in zip(raw_tuples, moved_mask) if m
    )
    moved_cor_in_s21 = sum(
        t in s21_keys for t, m in zip(cor_tuples, moved_mask) if m
    )

    return {
        "unite_corr_nonnull": int(u_c_raw.notna().sum()),
        "unite_corr_differs": int(u_diff.sum()),
        "taille_corr_nonnull": int(z_c_raw.notna().sum()),
        "taille_corr_differs": int(z_diff.sum()),
        "either_corr_differs": int(either_diff.sum()),
        "raw_distinct_keys": int(len(raw_set)),
        "corr_distinct_keys": int(len(cor_set)),
        "s21_keys_matched_raw": int(len(s21_keys & raw_set)),
        "s21_keys_matched_corr": int(len(s21_keys & cor_set)),
        "s21_keys_gained_by_corr": sorted((s21_keys & cor_set) - raw_set),
        "s21_keys_lost_by_corr": sorted((s21_keys & raw_set) - cor_set),
        "all_keys_gained_by_corr": sorted(cor_set - raw_set),
        "all_keys_lost_by_corr": sorted(raw_set - cor_set),
        "moved_rows_raw_in_s21": int(moved_raw_in_s21),
        "moved_rows_corr_in_s21": int(moved_cor_in_s21),
    }


def compare_id2018_vs_label_join(
    table: pd.DataFrame,
    s18_triplets: set[tuple[int, int, int]],
    *,
    walk: pd.DataFrame,
    unit_map_18_to_21: dict[int, int],
    size_map_18_to_21: dict[int, int],
    id_col: str = "id_2018",
    product: str = "produitID",
    unit: str = "uniteID",
    size: str = "tailleID",
) -> dict[str, Any]:
    """Compare ``id_2018`` donor keys inside ``ehcvm_nsu_civ2021`` against label join."""
    concat_to_t18: dict[str, list[tuple[int, int, int]]] = {}
    for p18, u18, z18 in sorted(s18_triplets):
        concat_to_t18.setdefault(f"{p18}{u18}{z18}", []).append((p18, u18, z18))
    ambiguous = {k: v for k, v in concat_to_t18.items() if len(v) > 1}

    id18_clean = table[id_col].astype(str).str.strip()
    c18 = table[id18_clean.ne("")].copy()
    c18["_id18"] = id18_clean[id18_clean.ne("")]

    pairs = c18[["_id18", product, unit, size]].drop_duplicates()
    walk_map = walk.groupby("wave_code")["table_code"].apply(set).to_dict() if len(walk) else {}

    parsed_pairs = 0
    unparsed_pairs = 0
    agree_p = diverge_p = 0
    agree_u = diverge_u = 0
    agree_z = diverge_z = 0
    agree_all = 0
    code_eq_label_diff_p = 0

    for id_str, p21, u21, z21 in pairs.itertuples(index=False, name=None):
        hits = concat_to_t18.get(str(id_str))
        if not hits or len(hits) != 1:
            unparsed_pairs += 1
            continue
        parsed_pairs += 1
        p18, u18, z18 = hits[0]
        p21_i, u21_i, z21_i = int(p21), int(u21), int(z21)
        p_ok = p21_i in walk_map.get(p18, set())
        u_ok = unit_map_18_to_21.get(u18) == u21_i
        z_ok = size_map_18_to_21.get(z18) == z21_i
        agree_p += int(p_ok)
        diverge_p += int(not p_ok)
        if not p_ok and p18 == p21_i:
            code_eq_label_diff_p += 1
        agree_u += int(u_ok)
        diverge_u += int(not u_ok)
        agree_z += int(z_ok)
        diverge_z += int(not z_ok)
        agree_all += int(p_ok and u_ok and z_ok)

    distinct_id18 = set(c18["_id18"].unique())
    matched_id18 = distinct_id18 & set(concat_to_t18)
    return {
        "rows_with_id_2018": int(len(c18)),
        "distinct_id_2018": int(len(distinct_id18)),
        "distinct_id_2018_in_s18": int(len(matched_id18)),
        "ambiguous_concat_keys": int(len(ambiguous)),
        "unique_id2018_to_2021_pairs": int(len(pairs)),
        "parsed_pairs": int(parsed_pairs),
        "unparsed_pairs": int(unparsed_pairs),
        "product_agree": int(agree_p),
        "product_diverge": int(diverge_p),
        "product_diverge_same_code": int(code_eq_label_diff_p),
        "unit_agree": int(agree_u),
        "unit_diverge": int(diverge_u),
        "size_agree": int(agree_z),
        "size_diverge": int(diverge_z),
        "all_three_agree": int(agree_all),
    }


def audit_poids_vs_ipoids(table: pd.DataFrame) -> dict[str, Any]:
    """Empirically compare ``poids`` vs ``ipoids`` on Côte d'Ivoire market weighings."""
    p = pd.to_numeric(table["poids"], errors="coerce")
    ip = pd.to_numeric(table["ipoids"], errors="coerce")
    both = p.notna() & ip.notna()
    differ = both & ((p - ip).abs() > 1e-6)
    same = both & ~differ

    ref_med = (
        table.loc[same]
        .groupby(["produitID", "uniteID", "tailleID"])["poids"]
        .median()
    )
    diff_df = table.loc[differ, ["produitID", "uniteID", "tailleID"]].copy()
    diff_df["p"] = p.loc[differ].to_numpy(dtype=float)
    diff_df["ip"] = ip.loc[differ].to_numpy(dtype=float)
    diff_df["ref"] = diff_df.set_index(["produitID", "uniteID", "tailleID"]).index.map(ref_med)
    has_ref = diff_df["ref"].notna() & (diff_df["ref"] > 0)

    if has_ref.any():
        ep = np.abs(np.log(diff_df.loc[has_ref, "p"] / diff_df.loc[has_ref, "ref"]))
        eip = np.abs(np.log(diff_df.loc[has_ref, "ip"] / diff_df.loc[has_ref, "ref"]))
        p_closer = int((ep < eip).sum())
        ip_closer = int((eip < ep).sum())
        p_med_err = float(ep.median())
        ip_med_err = float(eip.median())
        p_p90_err = float(ep.quantile(0.90))
        ip_p90_err = float(eip.quantile(0.90))
        p_gt3x = int((ep > np.log(3.0)).sum())
        ip_gt3x = int((eip > np.log(3.0)).sum())
    else:
        p_closer = ip_closer = p_gt3x = ip_gt3x = 0
        p_med_err = ip_med_err = p_p90_err = ip_p90_err = float("nan")

    rat = (ip[differ] / p[differ]).dropna()
    pow10 = {
        str(f): int(np.isclose(rat, f, rtol=1e-3).sum())
        for f in (0.001, 0.01, 0.1, 10.0, 100.0, 1000.0)
    }

    return {
        "n_rows": int(len(table)),
        "poids_nonnull": int(p.notna().sum()),
        "poids_positive": int((p > 0).sum()),
        "poids_min_g": float(p.min()) if p.notna().any() else float("nan"),
        "poids_max_g": float(p.max()) if p.notna().any() else float("nan"),
        "poids_gt_100kg": int((p > 100_000.0).sum()),
        "ipoids_nonnull": int(ip.notna().sum()),
        "ipoids_null": int(ip.isna().sum()),
        "ipoids_positive": int((ip > 0).sum()),
        "ipoids_min_g": float(ip.min()) if ip.notna().any() else float("nan"),
        "ipoids_max_g": float(ip.max()) if ip.notna().any() else float("nan"),
        "ipoids_gt_100kg": int((ip > 100_000.0).sum()),
        "both_nonnull": int(both.sum()),
        "exact_equal": int(same.sum()),
        "differ": int(differ.sum()),
        "differ_with_peer_ref": int(has_ref.sum()),
        "poids_closer_to_peer": p_closer,
        "ipoids_closer_to_peer": ip_closer,
        "poids_closer_share": float(p_closer / has_ref.sum()) if has_ref.any() else float("nan"),
        "poids_med_abs_log_err": p_med_err,
        "ipoids_med_abs_log_err": ip_med_err,
        "poids_p90_abs_log_err": p_p90_err,
        "ipoids_p90_abs_log_err": ip_p90_err,
        "poids_off_gt3x": p_gt3x,
        "ipoids_off_gt3x": ip_gt3x,
        "power_of_10_counts": pow10,
    }


# ---------------------------------------------------------------------------
# Held-data loaders & exact food_acquired simulation helpers
# ---------------------------------------------------------------------------


def _load_wave_mapping_module(path: Path, mod_name: str):
    spec = importlib.util.spec_from_file_location(mod_name, path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Cannot load mapping module from {path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _grab_wide_food_acquired(country_name: str, wave: str) -> pd.DataFrame:
    wobj = Country(country_name)[wave]
    spec = dict(wobj.resources["food_acquired"])
    mapping = wobj.column_mapping("food_acquired", spec)
    mapping.pop("df_edit", None)
    (filename, cols), = mapping.items()
    frame = df_data_grabber(
        str(wobj.file_path / "Data" / filename), cols["idxvars"], **cols["myvars"]
    )
    frame["t"] = wave
    return frame.set_index("t", append=True).reorder_levels(["t"] + list(frame.index.names))


def _harmonize_food_dict(country_name: str) -> dict[str, str]:
    co = Country(country_name)
    food_map = co.categorical_mapping.get("harmonize_food")
    if food_map is None:
        return {}
    key_col = _categorical_key_column(food_map)
    return {
        ehcvm._label_key(a): b
        for a, b in zip(food_map[key_col], food_map["Preferred Label"])
        if ehcvm._label_key(a) and isinstance(b, str) and b.strip()
    }


def _apply_served_u_level(df: pd.DataFrame, country_name: str) -> pd.DataFrame:
    """Apply the country's ``u`` categorical mapping to the ``u`` index level,
    mirroring ``Country._apply_categorical_mappings`` on ``food_acquired``."""
    u_vals = df.index.get_level_values("u").unique()
    renames: dict[Any, Any] = {}
    bare = [v for v in u_vals if isinstance(v, str)]
    if bare:
        served = ehcvm.served_unit_labels(country_name, bare)
        for old, new in zip(bare, served):
            if old != new:
                renames[old] = new
    return df.rename(index=renames, level="u") if renames else df


def _summarize_kg_scenario(
    fa: pd.DataFrame,
    fac: pd.DataFrame,
    base_fac: pd.DataFrame,
    waves: tuple[str, ...],
    scenario_name: str,
) -> list[dict[str, Any]]:
    t_vals = fa.index.get_level_values("t").astype(str)
    rows = []
    for wave in waves:
        m = t_vals == wave
        q = pd.to_numeric(fa.loc[m, "Quantity"], errors="coerce")
        f = pd.to_numeric(fac.loc[m, "kg_per_unit"], errors="coerce")
        bf = pd.to_numeric(base_fac.loc[m, "kg_per_unit"], errors="coerce")
        src = fac.loc[m, "KgFactorSource"].value_counts().to_dict()
        tot_kg = float((q * f).sum())
        base_kg = float((q * bf).sum())
        nsu_mask = fac.loc[m, "KgFactorSource"] == "survey_kg"
        rat = (f[nsu_mask] / bf[nsu_mask]).dropna()
        n_rows = int(m.sum())
        n_survey = int(src.get("survey_kg", 0))
        n_metric = int(src.get("metric", 0))
        n_none = int(src.get("none", 0))
        n_none_with_qty = int(
            ((fac.loc[m, "KgFactorSource"] == "none") & q.notna()).sum()
        )
        rows.append(
            {
                "scenario": scenario_name,
                "wave": wave,
                "n_rows": n_rows,
                "survey_kg_rows": n_survey,
                "survey_kg_pct": float(100.0 * n_survey / n_rows) if n_rows else 0.0,
                "metric_rows": n_metric,
                "item_unit_rows": int(src.get("item_unit", 0)),
                "item_unit_tight_rows": int(src.get("item_unit_tight", 0)),
                "unit_rows": int(src.get("unit", 0)),
                "none_rows": n_none,
                "none_with_qty_rows": n_none_with_qty,
                "total_kg": tot_kg,
                "delta_kg_vs_baseline": tot_kg - base_kg,
                "delta_pct_vs_baseline": float(100.0 * (tot_kg / base_kg - 1.0)) if base_kg else 0.0,
                "nsu_over_ladder_median_ratio": float(rat.median()) if len(rat) else float("nan"),
            }
        )
    return rows


# ---------------------------------------------------------------------------
# Part A — Togo audit & simulation
# ---------------------------------------------------------------------------


def audit_togo_nsu_inventory(
    tgo_nsu: pd.DataFrame,
    *,
    nsu_labels: dict[str, dict[int, str]] | None = None,
    s21_labels: dict[str, dict[int, str]] | None = None,
) -> dict[str, Any]:
    """Inventory Togo's ``ehcvm_nsu_tgo2021.dta`` schema, strata, swap check, spread & stated mass."""
    keys = ("produitID", "uniteID", "tailleID")
    poids = pd.to_numeric(tgo_nsu["poids"], errors="coerce")
    q110a = pd.to_numeric(tgo_nsu["q110a"], errors="coerce")
    poids_vs_q110a_max_diff = float((poids - q110a / 1000.0).abs().max())

    swap = detect_mean_median_swap(
        tgo_nsu,
        keys=keys,
        summary_col="poids_moyen",
        raw_col="poids",
        median_col="poids_median",
        sd_col="poids_sd",
        summary_to_grams=1000.0,
    )

    w_pm = (
        tgo_nsu.groupby(list(keys))["poids_moyen"]
        .first()
        .astype(float)
        .rename_axis(["product", "unit", "size"])
        .rename("kg_per_unit")
    )
    w_med1 = aggregate_nsu_weighings(
        tgo_nsu, weight="q110a", per_kg=1000.0, two_stage=False
    )
    w_med2_rm = aggregate_nsu_weighings(
        tgo_nsu,
        weight="q110a",
        strata=("region", "milieu"),
        per_kg=1000.0,
        two_stage=True,
    )
    w_med2_s6 = aggregate_nsu_weighings(
        tgo_nsu,
        weight="q110a",
        strata=("s00q06",),
        per_kg=1000.0,
        two_stage=True,
    )

    sp1 = compute_nsu_spread_and_inversions(
        tgo_nsu, weight_g="q110a", graded_sizes=TOGO_GRADED_SIZES
    )
    stratum_tab = tgo_nsu.groupby([*keys, "s00q06"], as_index=False)["q110a"].median()
    sp2 = compute_nsu_spread_and_inversions(
        stratum_tab, weight_g="q110a", graded_sizes=TOGO_GRADED_SIZES
    )

    unit_label_map: dict[int, str] = {}
    if "uniteNom" in tgo_nsu.columns:
        for code, nom in (
            tgo_nsu[["uniteID", "uniteNom"]].drop_duplicates().itertuples(index=False, name=None)
        ):
            if pd.notna(code) and isinstance(nom, str):
                unit_label_map[int(code)] = nom
    if nsu_labels and "uniteID" in nsu_labels:
        for code, nom in nsu_labels["uniteID"].items():
            unit_label_map.setdefault(int(code), str(nom))

    stated_df = audit_stated_mass_units(
        tgo_nsu,
        unit_col="uniteID",
        unit_labels=unit_label_map,
        weight_col="poids",
        per_kg=1.0,
    )

    # Lomé s00q06 split: 61 vs 62
    lome_strata = (
        tgo_nsu.loc[tgo_nsu["s00q06"].isin([61, 62]), "s00q06"]
        .value_counts()
        .sort_index()
        .to_dict()
        if "s00q06" in tgo_nsu.columns
        else {}
    )
    lome_strata = {int(k): int(v) for k, v in lome_strata.items()}

    code_114_nsu = (
        nsu_labels.get("uniteID", {}).get(114) if nsu_labels else None
    )
    code_114_s21 = (
        s21_labels.get("s07bq03b", {}).get(114) if s21_labels else None
    )

    return {
        "n_rows": int(len(tgo_nsu)),
        "n_columns": int(tgo_nsu.shape[1]),
        "columns": list(tgo_nsu.columns),
        "n_interviews": int(tgo_nsu["entretienID"].nunique()) if "entretienID" in tgo_nsu.columns else 0,
        "n_unique_keys": int(len(w_med1)),
        "n_products": int(tgo_nsu["produitID"].nunique()),
        "n_units": int(tgo_nsu["uniteID"].nunique()),
        "n_sizes": int(tgo_nsu["tailleID"].nunique()),
        "n_regions": int(tgo_nsu["region"].nunique()) if "region" in tgo_nsu.columns else 0,
        "n_milieux": int(tgo_nsu["milieu"].nunique()) if "milieu" in tgo_nsu.columns else 0,
        "n_region_milieu_strata": int(tgo_nsu.groupby(["region", "milieu"]).ngroups)
        if {"region", "milieu"} <= set(tgo_nsu.columns)
        else 0,
        "n_s00q06_strata": int(tgo_nsu["s00q06"].nunique()) if "s00q06" in tgo_nsu.columns else 0,
        "lome_s00q06_counts": lome_strata,
        "poids_nonpositive": int((poids <= 0).sum()),
        "q110a_nonpositive": int((q110a <= 0).sum()),
        "poids_min_kg": float(poids.min()),
        "poids_max_kg": float(poids.max()),
        "poids_vs_q110a_div1000_max_diff": poids_vs_q110a_max_diff,
        "kg_unit100_rows": int((tgo_nsu["uniteID"] == 100).sum()),
        "kg_unit100_median_kg": float(poids[tgo_nsu["uniteID"] == 100].median())
        if (tgo_nsu["uniteID"] == 100).any()
        else float("nan"),
        "litre_unit101_rows": int((tgo_nsu["uniteID"] == 101).sum()),
        "litre_unit101_median_kg": float(poids[tgo_nsu["uniteID"] == 101].median())
        if (tgo_nsu["uniteID"] == 101).any()
        else float("nan"),
        "mean_median_swap_check": swap,
        "comparisons": {
            "med1_vs_med2_reg_mil": compare_weight_series(w_med1, w_med2_rm),
            "med1_vs_med2_s00q06": compare_weight_series(w_med1, w_med2_s6),
            "med1_vs_poids_moyen": compare_weight_series(w_med1, w_pm),
            "med2_reg_mil_vs_poids_moyen": compare_weight_series(w_med2_rm, w_pm),
        },
        "spread_raw": {k: v for k, v in sp1.items() if k != "cells"},
        "spread_2stage_s00q06": {k: v for k, v in sp2.items() if k != "cells"},
        "stated_mass": stated_df,
        "code_114_labels": {"nsu_uniteID": code_114_nsu, "s21_s07bq03b": code_114_s21},
        "weights": {
            "poids_moyen": w_pm,
            "med1_raw": w_med1,
            "med2_reg_mil": w_med2_rm,
            "med2_s00q06": w_med2_s6,
        },
    }


def _without_walk_examples(operation, *args, **kwargs):
    """Both the served read and the raw simulation can raise with example IDs."""
    try:
        return operation(*args, **kwargs)
    except IdWalkError:
        pass
    raise IdWalkError("Cannot align Togo household keys for the food simulation")


def audit_togo_crosswalk_and_simulation() -> dict[str, Any]:
    """Run full Part A (Togo) inventory, 2018 crosswalk, raw coverage & served simulation."""
    root = countries_root()
    nsu_path = root / "Togo/2021-22/Data/ehcvm_nsu_tgo2021.dta"
    s18_path = root / "Togo/2018/Data1/s07b_me_tgo2018.dta"
    s21_path = root / "Togo/2021-22/Data/s07b_me_tgo2021.dta"

    tgo_nsu = get_dataframe(nsu_path, convert_categoricals=False, missing_codes=False)
    s18 = get_dataframe(s18_path, convert_categoricals=False, missing_codes=False)
    s21 = get_dataframe(s21_path, convert_categoricals=False, missing_codes=False)
    mnsu = get_categorical_mapping(str(nsu_path))
    m18 = get_categorical_mapping(str(s18_path))
    m21 = get_categorical_mapping(str(s21_path))

    inv = audit_togo_nsu_inventory(tgo_nsu, nsu_labels=mnsu, s21_labels=m21)

    # 2018 product crosswalk
    harmonize = _harmonize_food_dict("Togo")
    wave_labels = {int(c): lab for c, lab in m18["s07bq01"].items()}
    own_labels = {int(c): lab for c, lab in m21["s07bq01"].items()}
    nsu_p_labels = {int(c): lab for c, lab in mnsu.get("produitID", {}).items()}
    table_labels: dict[int, list[str]] = {}
    for code in tgo_nsu["produitID"].dropna().astype(int).unique():
        labs = [own_labels.get(int(code)), nsu_p_labels.get(int(code))]
        labs.extend(
            tgo_nsu.loc[tgo_nsu["produitID"] == code, "produitNom"]
            .dropna()
            .unique()
            .tolist()
        )
        table_labels[int(code)] = [x for x in labs if isinstance(x, str) and x.strip()]
    walk = ehcvm.nsu_product_crosswalk(wave_labels, table_labels, harmonize)

    s18_pos = s18[pd.to_numeric(s18["s07bq03a"], errors="coerce") > 0]
    obs_p18 = set(pd.to_numeric(s18_pos["s07bq01"], errors="coerce").dropna().astype(int))
    matched_p18 = set(walk["wave_code"].astype(int))
    unmatched_p18 = sorted(obs_p18 - matched_p18)
    non_label_walk = {
        int(code): (
            str(grp["tier"].iloc[0]),
            tuple(sorted(int(v) for v in grp["table_code"])),
        )
        for code, grp in walk[walk["tier"] != "label"].groupby("wave_code")
    }

    # Check Fromage local (49) -> Fromage (57) vs Fromage à base de soja (119)
    fromage_57 = inv["weights"]["med1_raw"].xs(57, level="product")
    fromage_119 = inv["weights"]["med1_raw"].xs(119, level="product")
    shared_fromage = fromage_57.index.intersection(fromage_119.index)
    fromage_ratios = (fromage_57.loc[shared_fromage] / fromage_119.loc[shared_fromage]).to_dict()

    def _translate(w21: pd.Series) -> pd.Series:
        frame = w21.rename("value").reset_index().merge(
            walk, left_on="product", right_on="table_code"
        )
        out = frame.groupby(["wave_code", "unit", "size"])["value"].median()
        out.index.names = ["product", "unit", "size"]
        return out.rename("kg_per_unit")

    # Raw s07b coverage
    raw_cov: dict[str, dict[str, Any]] = {}
    for wlabel, df_s, w_tab in (
        ("2021-22", s21, inv["weights"]["med1_raw"]),
        ("2018", s18, _translate(inv["weights"]["med1_raw"])),
    ):
        pos = df_s[pd.to_numeric(df_s["s07bq03a"], errors="coerce") > 0]
        non_metric = ~pd.to_numeric(pos["s07bq03b"], errors="coerce").isin([100, 101])
        idx = pd.MultiIndex.from_arrays(
            [
                pd.to_numeric(pos[c], errors="coerce").fillna(-1).astype("int64")
                for c in ("s07bq01", "s07bq03b", "s07bq03c")
            ]
        )
        hit = w_tab.reindex(idx).notna().to_numpy()
        raw_cov[wlabel] = {
            "positive_rows": int(len(pos)),
            "metric_rows": int((~non_metric).sum()),
            "non_metric_rows": int(non_metric.sum()),
            "non_metric_matched": int((non_metric & hit).sum()),
            "non_metric_match_pct": float(100.0 * (non_metric & hit).sum() / non_metric.sum()),
            "all_matched": int(hit.sum()),
        }

    # Exact served food_acquired simulation via single-pass row_pos alignment
    tgo_co = Country("Togo")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fa = _without_walk_examples(tgo_co.food_acquired)
        base_fac = food_kg_factors(fa)

    m18_mod = _load_wave_mapping_module(root / "Togo/2018/_/mapping.py", "_tgo_m18_audit")
    m21_mod = _load_wave_mapping_module(root / "Togo/2021-22/_/mapping.py", "_tgo_m21_audit")
    wide18 = _grab_wide_food_acquired("Togo", "2018")
    wide21 = _grab_wide_food_acquired("Togo", "2021-22")

    pos18 = np.arange(len(wide18), dtype=float) + 1.0
    o18 = ehcvm.food_acquired_ehcvm(
        wide18.rename(index=m18_mod._decode_unit, level="u").assign(kg_factor=pos18),
        m18_mod.FOOD_ACQUIRED_DERIVATION,
    )
    q18 = pd.to_numeric(o18["Quantity"], errors="coerce")
    o18["row_pos"] = np.where(
        o18.index.duplicated(keep=False) | q18.isna(),
        np.nan,
        o18["Quantity_kg"] / q18 - 1.0,
    )

    pos21 = np.arange(len(wide21), dtype=float) + 1.0
    regions = m21_mod._cover_regions()
    region = pd.Series(wide21.index.get_level_values("v")).map(regions).to_numpy()
    filed = pd.to_numeric(wide21["Quantity"], errors="coerce").to_numpy(dtype=float)
    value, branch = m21_mod._recover(
        filed,
        wide21["ConsumptionUnitCode"],
        region,
        wide21["Produced"],
        wide21["GiftQuantity"],
    )
    df21 = wide21.assign(Quantity=value, kg_factor=pos21)
    parts = []
    for bname, bkey in (
        (m21_mod.BRANCH_DIVIDED, m21_mod.KEY_DIVIDED),
        (m21_mod.BRANCH_COUNT_RECOVERED, m21_mod.KEY_COUNT_RECOVERED),
    ):
        part = df21[branch == bname]
        if len(part):
            o = ehcvm.food_acquired_ehcvm(part, m21_mod.FOOD_ACQUIRED_DERIVATION)
            parts.append(m21_mod._add_key(o, bkey, m21_mod._purchased(o)))
    if pd.isna(branch).any():
        parts.append(
            ehcvm.food_acquired_ehcvm(df21[pd.isna(branch)], m21_mod.FOOD_ACQUIRED_DERIVATION)
        )
    held = branch == m21_mod.BRANCH_WITHHELD
    if held.any():
        parts.append(ehcvm.food_acquired_ehcvm(df21[held], m21_mod.FOOD_ACQUIRED_DERIVATION))
        q4 = df21["Produced"].fillna(0).to_numpy()
        q5 = df21["GiftQuantity"].fillna(0).to_numpy()
        implied = held & m21_mod._purchase_implied(q4, q5, filed - q4 - q5)
        if implied.any():
            o = ehcvm.food_acquired_ehcvm(
                df21[implied].assign(
                    Quantity=1.0, Produced=0.0, GiftQuantity=0.0, kg_factor=np.nan
                ),
                m21_mod.FOOD_ACQUIRED_DERIVATION,
            )
            o = o[m21_mod._purchased(o)].copy()
            o["Quantity"] = np.nan
            o["Expenditure"] = np.nan
            o["Quantity_kg"] = np.nan
            parts.append(
                m21_mod._add_key(o, m21_mod.KEY_COUNT_WITHHELD, np.ones(len(o), dtype=bool))
            )
    o21 = m21_mod._withhold_collisions(pd.concat(parts), m21_mod.KEY_COUNT_WITHHELD)
    q21 = pd.to_numeric(o21["Quantity"], errors="coerce")
    o21["row_pos"] = np.where(
        o21.index.duplicated(keep=False) | q21.isna(),
        np.nan,
        o21["Quantity_kg"] / q21 - 1.0,
    )

    sim = pd.concat([o18[["Quantity", "row_pos"]], o21[["Quantity", "row_pos"]]]).reorder_levels(
        fa.index.names
    )
    sim = _apply_served_u_level(_enforce_canonical_spellings(sim, "food_acquired"), "Togo")
    # The wide inputs have raw wave keys. Match the served household axis
    # before reindexing the source positions (GH #2748, ledger §2).
    sim = _without_walk_examples(id_walk, sim, tgo_co.updated_ids, state="raw")
    sim.index = pd.MultiIndex.from_arrays(
        [sim.index.get_level_values(lvl).astype(str) for lvl in sim.index.names],
        names=sim.index.names,
    )
    fa_str_idx = pd.MultiIndex.from_arrays(
        [fa.index.get_level_values(lvl).astype(str) for lvl in fa.index.names],
        names=fa.index.names,
    )
    sim_uniq = sim[~sim.index.duplicated(keep=False)]
    row_pos = sim_uniq["row_pos"].reindex(fa_str_idx).to_numpy(dtype=float)

    served18 = ehcvm._served_labels(
        "Togo", wide18.index.get_level_values("u").map(m18_mod._decode_unit)
    )
    served21 = ehcvm._served_labels("Togo", wide21.index.get_level_values("u"))
    t_vals = fa.index.get_level_values("t").astype(str)
    m18_mask = t_vals == "2018"
    m21_mask = t_vals == "2021-22"
    q_fa = pd.to_numeric(fa["Quantity"], errors="coerce").to_numpy(dtype=float)

    sim_rows = _summarize_kg_scenario(fa, base_fac, base_fac, ("2018", "2021-22"), "baseline_ladder")
    for name, w21_series in inv["weights"].items():
        w18_series = _translate(w21_series)
        f18 = ehcvm.derive_nsu_kg_factor(
            s18["s07bq01"], s18["s07bq03b"], s18["s07bq03c"], served18, w18_series
        )
        f21 = ehcvm.derive_nsu_kg_factor(
            s21["s07bq01"], s21["s07bq03b"], s21["s07bq03c"], served21, w21_series
        )
        kg = np.full(len(fa), np.nan)
        ok18 = m18_mask & np.isfinite(row_pos) & np.isfinite(q_fa)
        kg[ok18] = q_fa[ok18] * f18[np.rint(row_pos[ok18]).astype(int)]
        ok21 = m21_mask & np.isfinite(row_pos) & np.isfinite(q_fa)
        kg[ok21] = q_fa[ok21] * f21[np.rint(row_pos[ok21]).astype(int)]
        fa_sim = fa.copy()
        fa_sim["Quantity_kg"] = kg
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fac = food_kg_factors(fa_sim)
        sim_rows.extend(
            _summarize_kg_scenario(fa_sim, fac, base_fac, ("2018", "2021-22"), name)
        )

    return {
        "inventory": {k: v for k, v in inv.items() if k != "weights"},
        "crosswalk_2018": {
            "defined_products_2018": int(len(wave_labels)),
            "observed_products_2018": int(len(obs_p18)),
            "matched_products_2018": int(len(obs_p18 & matched_p18)),
            "unmatched_products_2018": unmatched_p18,
            "tier_counts": {
                str(k): int(v)
                for k, v in walk.drop_duplicates("wave_code")["tier"].value_counts().items()
            },
            "non_label_entries": non_label_walk,
            "fromage_57_over_119_ratios": fromage_ratios,
        },
        "raw_s07b_coverage": raw_cov,
        "row_alignment": {
            "fa_rows": int(len(fa)),
            "fa_nonnull_qty": int(np.isfinite(q_fa).sum()),
            "sim_uniq_aligned": int(sim_uniq["row_pos"].notna().sum()),
            "fa_matched_row_pos": int(np.isfinite(row_pos).sum()),
            "sim_duplicated_rows": int(sim.index.duplicated(keep=False).sum()),
        },
        "simulation": pd.DataFrame(sim_rows),
    }


# ---------------------------------------------------------------------------
# Part B — Côte d'Ivoire audit & 4-dimension construction comparison
# ---------------------------------------------------------------------------


def audit_civ_nsu_inventory(
    civ_nsu: pd.DataFrame,
    *,
    nsu_labels: dict[str, dict[int, str]] | None = None,
    s21_labels: dict[str, dict[int, str]] | None = None,
) -> dict[str, Any]:
    """Inventory Côte d'Ivoire's 53,078-row ``ehcvm_nsu_civ2021.dta`` market weighings."""
    poids_vs_ipoids = audit_poids_vs_ipoids(civ_nsu)
    source_counts = (
        civ_nsu["source"].value_counts(dropna=False).to_dict()
        if "source" in civ_nsu.columns
        else {}
    )
    source_counts = {str(k): int(v) for k, v in source_counts.items()}

    sp_poids = compute_nsu_spread_and_inversions(
        civ_nsu, weight_g="poids", graded_sizes=CIV_GRADED_PMG_SIZES
    )
    sp_poids_5 = compute_nsu_spread_and_inversions(
        civ_nsu, weight_g="poids", graded_sizes=CIV_GRADED_5LVL_SIZES
    )
    sp_ipoids = compute_nsu_spread_and_inversions(
        civ_nsu, weight_g="ipoids", graded_sizes=CIV_GRADED_PMG_SIZES
    )

    # Attribute PMG inversions to nsu_complement_2018
    inv_comp18 = 0
    if "source" in civ_nsu.columns:
        src_by_key = civ_nsu.groupby(["produitID", "uniteID", "tailleID"])["source"].agg(
            lambda s: set(s.dropna().astype(str))
        )
        for p_c, u_c in sp_poids["inverted_pair_keys"]:
            if any(
                "nsu_complement_2018" in src_by_key.get((p_c, u_c, z), set())
                for z in CIV_GRADED_PMG_SIZES
            ):
                inv_comp18 += 1

    unit_label_map: dict[int, str] = {}
    if nsu_labels and "uniteID" in nsu_labels:
        unit_label_map.update({int(k): str(v) for k, v in nsu_labels["uniteID"].items()})
    if s21_labels and "s07bq03b" in s21_labels:
        for k, v in s21_labels["s07bq03b"].items():
            unit_label_map.setdefault(int(k), str(v))
    stated_df = audit_stated_mass_units(
        civ_nsu,
        unit_col="uniteID",
        unit_labels=unit_label_map,
        weight_col="poids",
        per_kg=1000.0,
    )

    # Candidate 2021-22 weight tables across Dimensions 1–3
    w_p_raw_2s = aggregate_nsu_weighings(
        civ_nsu, weight="poids", strata=("s00q01", "s00q04"), per_kg=1000.0, two_stage=True
    )
    w_p_raw_1s = aggregate_nsu_weighings(
        civ_nsu, weight="poids", per_kg=1000.0, two_stage=False
    )
    w_p_cor_2s = aggregate_nsu_weighings(
        civ_nsu,
        weight="poids",
        strata=("s00q01", "s00q04"),
        unit_corr="unite_corr",
        size_corr="taille_corr",
        per_kg=1000.0,
        two_stage=True,
    )
    w_p_cor_1s = aggregate_nsu_weighings(
        civ_nsu,
        weight="poids",
        unit_corr="unite_corr",
        size_corr="taille_corr",
        per_kg=1000.0,
        two_stage=False,
    )
    w_ip_raw_2s = aggregate_nsu_weighings(
        civ_nsu, weight="ipoids", strata=("s00q01", "s00q04"), per_kg=1000.0, two_stage=True
    )
    w_ip_raw_1s = aggregate_nsu_weighings(
        civ_nsu, weight="ipoids", per_kg=1000.0, two_stage=False
    )
    w_ip_cor_2s = aggregate_nsu_weighings(
        civ_nsu,
        weight="ipoids",
        strata=("s00q01", "s00q04"),
        unit_corr="unite_corr",
        size_corr="taille_corr",
        per_kg=1000.0,
        two_stage=True,
    )
    w_p_no18_2s = aggregate_nsu_weighings(
        civ_nsu,
        weight="poids",
        strata=("s00q01", "s00q04"),
        per_kg=1000.0,
        two_stage=True,
        source_col="source",
        exclude_sources=("nsu_complement_2018",),
    )

    sup_matched = int((pd.to_numeric(civ_nsu["sup"], errors="coerce") == 3).sum()) if "sup" in civ_nsu.columns else 0
    releve_non = int((pd.to_numeric(civ_nsu["releve_effectue"], errors="coerce") == 2).sum()) if "releve_effectue" in civ_nsu.columns else 0
    poids_input_new_imp = int((civ_nsu["poids_input_new"].astype(str) == "imputer").sum()) if "poids_input_new" in civ_nsu.columns else 0

    return {
        "n_rows": int(len(civ_nsu)),
        "n_columns": int(civ_nsu.shape[1]),
        "columns": list(civ_nsu.columns),
        "source_counts": source_counts,
        "n_regions": int(civ_nsu["s00q01"].nunique()),
        "n_milieux": int(civ_nsu["s00q04"].nunique()),
        "n_strata_reg_mil": int(civ_nsu.groupby(["s00q01", "s00q04"]).ngroups),
        "n_products": int(civ_nsu["produitID"].nunique()),
        "n_units": int(civ_nsu["uniteID"].nunique()),
        "n_sizes": int(civ_nsu["tailleID"].nunique()),
        "sup_matched_rows": sup_matched,
        "releve_effectue_non_rows": releve_non,
        "poids_input_new_imputer_rows": poids_input_new_imp,
        "poids_vs_ipoids": poids_vs_ipoids,
        "spread_poids_pmg": {
            **{k: v for k, v in sp_poids.items() if k != "cells"},
            "inverted_pairs_involving_comp18": int(inv_comp18),
        },
        "spread_poids_5lvl": {k: v for k, v in sp_poids_5.items() if k != "cells"},
        "spread_ipoids_pmg": {k: v for k, v in sp_ipoids.items() if k != "cells"},
        "stated_mass": stated_df,
        "comparisons": {
            "poids_1stage_vs_2stage": compare_weight_series(w_p_raw_1s, w_p_raw_2s),
            "poids_2stage_corr_vs_raw": compare_weight_series(w_p_cor_2s, w_p_raw_2s),
            "ipoids_vs_poids_raw_2stage": compare_weight_series(w_ip_raw_2s, w_p_raw_2s),
        },
        "weights": {
            "poids_raw_2stage": w_p_raw_2s,
            "poids_raw_1stage": w_p_raw_1s,
            "poids_corr_2stage": w_p_cor_2s,
            "poids_corr_1stage": w_p_cor_1s,
            "ipoids_raw_2stage": w_ip_raw_2s,
            "ipoids_raw_1stage": w_ip_raw_1s,
            "ipoids_corr_2stage": w_ip_cor_2s,
            "poids_no_comp18_2stage": w_p_no18_2s,
        },
    }


def audit_civ_crosswalk_and_simulation() -> dict[str, Any]:
    """Run full Part B (Côte d'Ivoire) inventory, 4-dimension comparison & simulation."""
    root = countries_root()
    nsu_path = root / "CotedIvoire/2021-22/Data/ehcvm_nsu_civ2021.dta"
    s18_path = root / "CotedIvoire/2018-19/Data/Menage/s07b_me_CIV2018.dta"
    s21_path = root / "CotedIvoire/2021-22/Data/s07b_me_civ2021.dta"

    civ_nsu = get_dataframe(nsu_path, convert_categoricals=False, missing_codes=False)
    s18 = get_dataframe(s18_path, convert_categoricals=False, missing_codes=False)
    s21 = get_dataframe(s21_path, convert_categoricals=False, missing_codes=False)
    mnsu = get_categorical_mapping(str(nsu_path))
    m18 = get_categorical_mapping(str(s18_path))
    m21 = get_categorical_mapping(str(s21_path))

    inv = audit_civ_nsu_inventory(civ_nsu, nsu_labels=mnsu, s21_labels=m21)

    # Dimension 2: unite_corr / taille_corr vs s07b_me_civ2021
    s21_pos = s21[pd.to_numeric(s21["s07bq03a"], errors="coerce") > 0].dropna(
        subset=["s07bq01", "s07bq03b", "s07bq03c"]
    )
    s21_keys = set(
        zip(
            s21_pos["s07bq01"].astype(int),
            s21_pos["s07bq03b"].astype(int),
            s21_pos["s07bq03c"].astype(int),
        )
    )
    corr_rec = reconcile_corr_keys(civ_nsu, s21_keys)

    # Dimension 4: 2018-19 product crosswalk + served unit-label mapping + size-code shift
    s18_pos = s18[pd.to_numeric(s18["s07bq03a"], errors="coerce") > 0].dropna(
        subset=["s07bq01", "s07bq03b", "s07bq03c"]
    )
    u18_raw = {int(k): ehcvm._label_text(v) for k, v in m18["s07bq03b"].items()}
    u21_raw = {int(k): ehcvm._label_text(v) for k, v in m21["s07bq03b"].items()}
    u18_srv = dict(
        zip(u18_raw.keys(), ehcvm.served_unit_labels("CotedIvoire", list(u18_raw.values())))
    )
    u21_srv = dict(
        zip(
            u21_raw.keys(),
            ehcvm.served_unit_labels(
                "CotedIvoire",
                ["Cuillère" if v == "Cueillère" else v for v in u21_raw.values()],
            ),
        )
    )
    u21_by_key: dict[str, list[int]] = {}
    for code, lab in u21_srv.items():
        k = ehcvm._label_key(lab)
        if k:
            u21_by_key.setdefault(k, []).append(code)

    u18_carried: dict[int, int] = {}
    u18_moved: dict[int, int] = {}
    u18_unmatched: dict[int, tuple[str | None, int]] = {}
    for code in sorted(set(s18_pos["s07bq03b"].astype(int))):
        lab = u18_srv.get(code)
        hits = u21_by_key.get(ehcvm._label_key(lab), [])
        if code in hits:
            u18_carried[code] = code
        elif len(hits) == 1:
            u18_moved[code] = hits[0]
        else:
            u18_unmatched[code] = (lab, int((s18_pos["s07bq03b"] == code).sum()))
    u18_to_u21_all = {**u18_carried, **u18_moved}

    harmonize = _harmonize_food_dict("CotedIvoire")
    wave_labels = {int(c): lab for c, lab in m18["s07bq01"].items()}
    own_labels = {int(c): lab for c, lab in m21["s07bq01"].items()}
    nsu_p_labels = {int(c): lab for c, lab in mnsu.get("produitID", {}).items()}
    table_labels: dict[int, list[str]] = {}
    for code in civ_nsu["produitID"].dropna().astype(int).unique():
        labs = [own_labels.get(int(code)), nsu_p_labels.get(int(code))]
        labs.extend(
            civ_nsu.loc[civ_nsu["produitID"] == code, "produitID_label"]
            .dropna()
            .unique()
            .tolist()
        )
        table_labels[int(code)] = [x for x in labs if isinstance(x, str) and x.strip()]
    walk = ehcvm.nsu_product_crosswalk(wave_labels, table_labels, harmonize)

    obs_p18 = set(s18_pos["s07bq01"].astype(int))
    matched_p18 = set(walk["wave_code"].astype(int))

    s18_triplets = set(
        zip(
            s18_pos["s07bq01"].astype(int),
            s18_pos["s07bq03b"].astype(int),
            s18_pos["s07bq03c"].astype(int),
        )
    )
    id2018_cmp = compare_id2018_vs_label_join(
        civ_nsu,
        s18_triplets,
        walk=walk,
        unit_map_18_to_21=u18_to_u21_all,
        size_map_18_to_21=CIV_SIZE_CODE_2018_TO_2021,
    )

    def _translate_by_label(w21: pd.Series, *, include_moved: bool = True) -> pd.Series:
        u_map = u18_to_u21_all if include_moved else u18_carried
        inv_u = {v: k for k, v in u_map.items()}
        inv_z = {v: k for k, v in CIV_SIZE_CODE_2018_TO_2021.items()}
        df = w21.rename("value").reset_index()
        df["u18"] = df["unit"].map(inv_u)
        df["z18"] = df["size"].map(inv_z)
        df = df.dropna(subset=["u18", "z18"]).merge(walk, left_on="product", right_on="table_code")
        out = df.groupby(["wave_code", "u18", "z18"])["value"].median()
        out.index = pd.MultiIndex.from_arrays(
            [
                out.index.get_level_values(0).astype("int64"),
                out.index.get_level_values(1).astype("int64"),
                out.index.get_level_values(2).astype("int64"),
            ],
            names=["product", "unit", "size"],
        )
        return out.rename("kg_per_unit")

    def _translate_by_id2018(*, two_stage: bool = True) -> pd.Series:
        concat_map = {f"{p}{u}{z}": (p, u, z) for p, u, z in s18_triplets}
        id18_clean = civ_nsu["id_2018"].astype(str).str.strip()
        c18 = civ_nsu[id18_clean.ne("")].copy()
        c18["key18"] = id18_clean[id18_clean.ne("")].map(concat_map)
        c18 = c18[c18["key18"].notna()].copy()
        c18["product"] = [k[0] for k in c18["key18"]]
        c18["unit"] = [k[1] for k in c18["key18"]]
        c18["size"] = [k[2] for k in c18["key18"]]
        if two_stage:
            out = (
                c18.groupby(["product", "unit", "size", "s00q01", "s00q04"])["poids"]
                .median()
                .groupby(level=[0, 1, 2])
                .median()
                / 1000.0
            )
        else:
            out = c18.groupby(["product", "unit", "size"])["poids"].median() / 1000.0
        return out.rename("kg_per_unit")

    # Exact served food_acquired simulation via single-pass row_pos alignment
    civ_co = Country("CotedIvoire")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        fa = civ_co.food_acquired()
        base_fac = food_kg_factors(fa)

    m18_mod = _load_wave_mapping_module(
        root / "CotedIvoire/2018-19/_/mapping.py", "_civ_m18_audit"
    )
    m21_mod = _load_wave_mapping_module(
        root / "CotedIvoire/2021-22/_/mapping.py", "_civ_m21_audit"
    )
    wide18 = _grab_wide_food_acquired("CotedIvoire", "2018-19")
    wide21 = _grab_wide_food_acquired("CotedIvoire", "2021-22")

    pos18 = np.arange(len(wide18), dtype=float) + 1.0
    o18 = ehcvm.food_acquired_ehcvm(
        wide18.assign(kg_factor=pos18),
        m18_mod.FOOD_ACQUIRED_DERIVATION,
        decode=m18_mod._decode_mojibake,
    )
    o18 = m18_mod._decode_mojibake_in_df(o18)
    q18 = pd.to_numeric(o18["Quantity"], errors="coerce")
    o18["row_pos"] = np.where(
        o18.index.duplicated(keep=False) | q18.isna(),
        np.nan,
        o18["Quantity_kg"] / q18 - 1.0,
    )

    pos21 = np.arange(len(wide21), dtype=float) + 1.0
    df21 = wide21.rename(index=m21_mod._unit_label, level="u").assign(kg_factor=pos21)
    kind = m21_mod.classify_s07bq03a(df21["Quantity"])
    parts = []
    rest = pd.isna(kind)
    if rest.any():
        parts.append(m21_mod._shared(df21[rest]))
    conv = kind == m21_mod.CLASS_CONVERTED
    if conv.any():
        parts.append(m21_mod._add_key(m21_mod._shared(df21[conv]), m21_mod.KEY_CONVERTED))
    repl = kind == m21_mod.CLASS_REPLACED
    if repl.any():
        o = m21_mod._shared(df21[repl])
        o["Quantity"] = np.nan
        o["Expenditure"] = np.nan
        o["Quantity_kg"] = np.nan
        parts.append(m21_mod._add_key(o, m21_mod.KEY_REPLACED))
    o21 = m21_mod._withhold_collisions(pd.concat(parts), m21_mod.KEY_REPLACED)
    q21 = pd.to_numeric(o21["Quantity"], errors="coerce")
    o21["row_pos"] = np.where(
        o21.index.duplicated(keep=False) | q21.isna(),
        np.nan,
        o21["Quantity_kg"] / q21 - 1.0,
    )

    sim = pd.concat([o18[["Quantity", "row_pos"]], o21[["Quantity", "row_pos"]]]).reorder_levels(
        fa.index.names
    )
    sim = _apply_served_u_level(
        _enforce_canonical_spellings(sim, "food_acquired"), "CotedIvoire"
    )
    sim.index = pd.MultiIndex.from_arrays(
        [sim.index.get_level_values(lvl).astype(str) for lvl in sim.index.names],
        names=sim.index.names,
    )
    fa_str_idx = pd.MultiIndex.from_arrays(
        [fa.index.get_level_values(lvl).astype(str) for lvl in fa.index.names],
        names=fa.index.names,
    )
    sim_uniq = sim[~sim.index.duplicated(keep=False)]
    row_pos = sim_uniq["row_pos"].reindex(fa_str_idx).to_numpy(dtype=float)

    served18 = ehcvm._served_labels(
        "CotedIvoire",
        wide18.index.get_level_values("u"),
        decode=m18_mod._decode_mojibake,
    )
    served21 = ehcvm._served_labels(
        "CotedIvoire",
        wide21.index.get_level_values("u").map(m21_mod._unit_label),
    )
    t_vals = fa.index.get_level_values("t").astype(str)
    m18_mask = t_vals == "2018-19"
    m21_mask = t_vals == "2021-22"
    q_fa = pd.to_numeric(fa["Quantity"], errors="coerce").to_numpy(dtype=float)

    w = inv["weights"]
    scenarios = [
        ("poids_raw_2stage_label_moved", _translate_by_label(w["poids_raw_2stage"], include_moved=True), w["poids_raw_2stage"]),
        ("poids_raw_2stage_label_carried", _translate_by_label(w["poids_raw_2stage"], include_moved=False), w["poids_raw_2stage"]),
        ("poids_raw_1stage_label_moved", _translate_by_label(w["poids_raw_1stage"], include_moved=True), w["poids_raw_1stage"]),
        ("poids_corr_2stage_label_moved", _translate_by_label(w["poids_corr_2stage"], include_moved=True), w["poids_corr_2stage"]),
        ("poids_corr_1stage_label_moved", _translate_by_label(w["poids_corr_1stage"], include_moved=True), w["poids_corr_1stage"]),
        ("ipoids_raw_2stage_label_moved", _translate_by_label(w["ipoids_raw_2stage"], include_moved=True), w["ipoids_raw_2stage"]),
        ("ipoids_raw_1stage_label_moved", _translate_by_label(w["ipoids_raw_1stage"], include_moved=True), w["ipoids_raw_1stage"]),
        ("ipoids_corr_2stage_label_moved", _translate_by_label(w["ipoids_corr_2stage"], include_moved=True), w["ipoids_corr_2stage"]),
        ("poids_raw_2stage_id2018_only", _translate_by_id2018(two_stage=True), w["poids_raw_2stage"]),
        ("poids_no_comp18_2stage_label_moved", _translate_by_label(w["poids_no_comp18_2stage"], include_moved=True), w["poids_no_comp18_2stage"]),
    ]

    sim_rows = _summarize_kg_scenario(
        fa, base_fac, base_fac, ("2018-19", "2021-22"), "baseline_ladder"
    )
    for name, w18s, w21s in scenarios:
        f18 = ehcvm.derive_nsu_kg_factor(
            s18["s07bq01"], s18["s07bq03b"], s18["s07bq03c"], served18, w18s
        )
        f21 = ehcvm.derive_nsu_kg_factor(
            s21["s07bq01"], s21["s07bq03b"], s21["s07bq03c"], served21, w21s
        )
        kg = np.full(len(fa), np.nan)
        ok18 = m18_mask & np.isfinite(row_pos) & np.isfinite(q_fa)
        kg[ok18] = q_fa[ok18] * f18[np.rint(row_pos[ok18]).astype(int)]
        ok21 = m21_mask & np.isfinite(row_pos) & np.isfinite(q_fa)
        kg[ok21] = q_fa[ok21] * f21[np.rint(row_pos[ok21]).astype(int)]
        fa_sim = fa.copy()
        fa_sim["Quantity_kg"] = kg
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            fac = food_kg_factors(fa_sim)
        sim_rows.extend(
            _summarize_kg_scenario(fa_sim, fac, base_fac, ("2018-19", "2021-22"), name)
        )

    return {
        "inventory": {k: v for k, v in inv.items() if k != "weights"},
        "corr_reconciliation": corr_rec,
        "crosswalk_2018": {
            "defined_products_2018": int(len(wave_labels)),
            "observed_products_2018": int(len(obs_p18)),
            "matched_products_2018": int(len(obs_p18 & matched_p18)),
            "unmatched_products_2018": sorted(obs_p18 - matched_p18),
            "tier_counts": {
                str(k): int(v)
                for k, v in walk.drop_duplicates("wave_code")["tier"].value_counts().items()
            },
            "carried_units_count": int(len(u18_carried)),
            "moved_units": dict(u18_moved),
            "unmatched_units": dict(u18_unmatched),
            "size_shift_2018_to_2021": dict(CIV_SIZE_CODE_2018_TO_2021),
        },
        "id2018_vs_label_join": id2018_cmp,
        "row_alignment": {
            "fa_rows": int(len(fa)),
            "fa_nonnull_qty": int(np.isfinite(q_fa).sum()),
            "sim_uniq_aligned": int(sim_uniq["row_pos"].notna().sum()),
            "fa_matched_row_pos": int(np.isfinite(row_pos).sum()),
            "sim_duplicated_rows": int(sim.index.duplicated(keep=False).sum()),
        },
        "simulation": pd.DataFrame(sim_rows),
    }


def run_full_audit() -> dict[str, Any]:
    """Run the complete read-only GH #1598 pre-wiring audit for Togo and Côte d'Ivoire."""
    return {
        "Togo": audit_togo_crosswalk_and_simulation(),
        "CotedIvoire": audit_civ_crosswalk_and_simulation(),
    }
