"""Read-only diagnostic audit of EHCVM GPS plot areas in Guinea-Bissau, Benin, and Togo (GH #1531).

Audits all six EHCVM waves across the three countries held off ``yield_kg``'s
literal land-key route (:data:`lsms_library.transformations._YIELD_LAND_ROUTE_HELD`):

- ``Guinea-Bissau`` ``2018-19`` (``s16a_me_gnb2018.dta`` — carries both unitless
  ``s16aq47`` and explicit-m² ``s16aq47a``) and ``2021-22`` (``s16a_me_gnb2021.dta``,
  registered but ``plot_features`` unwired).
- ``Benin`` ``2018-19`` (``s16a_me_ben2018.dta``) and ``2021-22`` (``s16a_me_ben2021.dta``).
- ``Togo`` ``2018`` (``Data1/s16a_me_tgo2018.dta``) and ``2021-22`` (``s16a_me_tgo2021.dta``).

**The two policies are historical.**  They predate the 2026-12-31 ruling on #1531 and
are not it.  The ruling corroborates a rescaled reading within [0.25, 4] of the
farmer's area, uses ``s16aq47a`` where Guinea-Bissau has it, and leaves ``Area``
missing for an uncorroborated ``s16aq47`` over 100, with the farmer's estimate kept
separately.  Policy 1 here uses [0.1, 10] and a 500 cutoff; both policies fill ``Area``
with the farmer's estimate.  Do not read their numbers as the effect of the ruling.

The released ``s16aq47`` states no unit in any of the six files.  The magnitude and
latitude summaries describe it; they do not say what unit a record is in or how a
value came to be.

No library module or country script imports this file (ledger
``.coder/ledger/1531-ehcvm-gps-plot-area-tgo-ben-gnb.md``).
"""
from __future__ import annotations

from dataclasses import dataclass
from functools import lru_cache
import importlib.util
from typing import Any
import warnings

import numpy as np
import pandas as pd

import lsms_library as ll
from lsms_library import quantity_audit as qa
from lsms_library import transformations as tr
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


M2_PER_HECTARE: float = 10_000.0
DEFAULT_UPPER_CLAMP_HA: float = 1_000.0
POLICY1_UNVERIFIED_WITHHOLD_HA: float = 500.0
POLICY2_WITHHOLD_HA: float = 100.0
POLICY2_LOG10_SCREEN: float = 2.5
LOG10_HA_BAND: tuple[float, float] = (-1.0, 1.0)
LOG10_M2_BAND: tuple[float, float] = (3.0, 5.0)
GNB_GEO_BAND_WEST: tuple[float, float] = (20_000.0, 30_000.0)
GNB_GEO_BAND_EAST: tuple[float, float] = (50_000.0, 70_000.0)

COUNTRIES: tuple[str, ...] = ("Guinea-Bissau", "Benin", "Togo")


@dataclass(frozen=True)
class WaveSourceSpec:
    """Descriptor for one EHCVM s16a parcel file and its paired household cover."""

    country: str
    wave: str
    s16a_relpath: str
    s00_relpath: str
    country_module_relpath: str
    id_prefix: str
    has_q47a: bool
    is_plot_features_wired: bool

    @property
    def label(self) -> str:
        return f"{self.country} {self.wave}"


WAVE_SPECS: tuple[WaveSourceSpec, ...] = (
    WaveSourceSpec(
        country="Guinea-Bissau",
        wave="2018-19",
        s16a_relpath="Guinea-Bissau/2018-19/Data/s16a_me_gnb2018.dta",
        s00_relpath="Guinea-Bissau/2018-19/Data/s00_me_gnb2018.dta",
        country_module_relpath="Guinea-Bissau/_/guinea_bissau.py",
        id_prefix="",
        has_q47a=True,
        is_plot_features_wired=True,
    ),
    WaveSourceSpec(
        country="Guinea-Bissau",
        wave="2021-22",
        s16a_relpath="Guinea-Bissau/2021-22/Data/s16a_me_gnb2021.dta",
        s00_relpath="Guinea-Bissau/2021-22/Data/s00_me_gnb2021.dta",
        country_module_relpath="Guinea-Bissau/_/guinea_bissau.py",
        id_prefix="E2_",
        has_q47a=False,
        is_plot_features_wired=False,
    ),
    WaveSourceSpec(
        country="Benin",
        wave="2018-19",
        s16a_relpath="Benin/2018-19/Data/s16a_me_ben2018.dta",
        s00_relpath="Benin/2018-19/Data/s00_me_ben2018.dta",
        country_module_relpath="Benin/_/benin.py",
        id_prefix="",
        has_q47a=False,
        is_plot_features_wired=True,
    ),
    WaveSourceSpec(
        country="Benin",
        wave="2021-22",
        s16a_relpath="Benin/2021-22/Data/s16a_me_ben2021.dta",
        s00_relpath="Benin/2021-22/Data/s00_me_ben2021.dta",
        country_module_relpath="Benin/_/benin.py",
        id_prefix="E2_",
        has_q47a=False,
        is_plot_features_wired=True,
    ),
    WaveSourceSpec(
        country="Togo",
        wave="2018",
        s16a_relpath="Togo/2018/Data1/s16a_me_tgo2018.dta",
        s00_relpath="Togo/2018/Data1/s00_me_tgo2018.dta",
        country_module_relpath="Togo/_/togo.py",
        id_prefix="",
        has_q47a=False,
        is_plot_features_wired=True,
    ),
    WaveSourceSpec(
        country="Togo",
        wave="2021-22",
        s16a_relpath="Togo/2021-22/Data/s16a_me_tgo2021.dta",
        s00_relpath="Togo/2021-22/Data/s00_me_tgo2021.dta",
        country_module_relpath="Togo/_/togo.py",
        id_prefix="E2_",
        has_q47a=False,
        is_plot_features_wired=True,
    ),
)

SPECS_BY_COUNTRY: dict[str, tuple[WaveSourceSpec, ...]] = {
    country: tuple(s for s in WAVE_SPECS if s.country == country)
    for country in COUNTRIES
}


def _safe_quantiles(series: pd.Series) -> dict[str, float | int]:
    """Return count and standard quantiles for finite values."""
    vals = pd.to_numeric(series, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    n = int(len(vals))
    if n == 0:
        return {
            "n": 0,
            "min": float("nan"),
            "p05": float("nan"),
            "p10": float("nan"),
            "p25": float("nan"),
            "median": float("nan"),
            "mean": float("nan"),
            "p75": float("nan"),
            "p90": float("nan"),
            "p95": float("nan"),
            "p99": float("nan"),
            "max": float("nan"),
        }
    q = vals.quantile([0.0, 0.05, 0.10, 0.25, 0.50, 0.75, 0.90, 0.95, 0.99, 1.0]).tolist()
    return {
        "n": n,
        "min": float(q[0]),
        "p05": float(q[1]),
        "p10": float(q[2]),
        "p25": float(q[3]),
        "median": float(q[4]),
        "mean": float(vals.mean()),
        "p75": float(q[5]),
        "p90": float(q[6]),
        "p95": float(q[7]),
        "p99": float(q[8]),
        "max": float(q[9]),
    }


def _log10_ratio_bins(lr: pd.Series) -> dict[str, int]:
    """Bin ``log10(GPS / farmer_ha)`` across diagnostic scale clusters."""
    vals = pd.to_numeric(lr, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    return {
        "lt_neg1": int((vals < -1.0).sum()),
        "ha_band_neg1_to_1": int(vals.between(-1.0, 1.0, inclusive="both").sum()),
        "mid_1_to_2": int(((vals > 1.0) & (vals < 2.0)).sum()),
        "mid_2_to_3": int(((vals >= 2.0) & (vals < 3.0)).sum()),
        "m2_band_3_to_5": int(vals.between(3.0, 5.0, inclusive="both").sum()),
        "m2_core_3_5_to_4_5": int(vals.between(3.5, 4.5, inclusive="both").sum()),
        "gt_5": int((vals > 5.0).sum()),
        "ge_2_5": int((vals >= 2.5).sum()),
    }


def compute_farmer_area_ha(
    area_est: pd.Series,
    area_est_unit: pd.Series,
    *,
    strict_unit_codes: bool = True,
) -> pd.Series:
    """Convert farmer-reported plot area (``s16aq09a``/``s16aq09b``) to hectares.

    Code 1 is Hectare (x1), code 2 is square metres (/10,000).
    When ``strict_unit_codes=True`` (default, used for ratio diagnostics and
    candidate policies), only rows with explicit unit code in ``{1, 2}`` and
    positive finite area return a value. When ``strict_unit_codes=False``,
    reproduces the exact nullable-``Int64`` ``est_unit != 2`` semantics of the
    existing ``plot_features_for_wave`` builders (where ``NA != 2`` falls into
    the ``/ 10000`` branch).
    """
    est_raw = pd.to_numeric(area_est, errors="coerce").astype("Float64")
    est_unit = pd.to_numeric(area_est_unit, errors="coerce").astype("Int64")
    if strict_unit_codes:
        ha = est_raw.where(est_unit == 1, est_raw / M2_PER_HECTARE)
        valid = est_unit.isin([1, 2]).fillna(False) & est_raw.gt(0).fillna(False)
        return ha.where(valid, pd.NA).astype("float64")
    ha = est_raw.where(est_unit != 2, est_raw / M2_PER_HECTARE)
    return ha.astype("float64")


def audit_gnb_q47_vs_q47a(df: pd.DataFrame) -> dict[str, Any]:
    """Audit Guinea-Bissau 2018-19 ``s16aq47`` vs ``s16aq47a`` and farmer area.

    Pure DataFrame function (does not mutate ``df``). Requires columns
    ``s16aq45``, ``s16aq47``, ``s16aq47a``, ``s16aq09a``, ``s16aq09b``; uses
    ``vague``, ``s16aq02``, ``s16aq03`` when present.
    """
    required = {"s16aq45", "s16aq47", "s16aq47a", "s16aq09a", "s16aq09b"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"audit_gnb_q47_vs_q47a: missing required columns {sorted(missing)}")

    q47 = pd.to_numeric(df["s16aq47"], errors="coerce").astype("float64")
    q47a = pd.to_numeric(df["s16aq47a"], errors="coerce").astype("float64")
    flag = pd.to_numeric(df["s16aq45"], errors="coerce")
    est_raw = pd.to_numeric(df["s16aq09a"], errors="coerce").astype("float64")
    est_u = pd.to_numeric(df["s16aq09b"], errors="coerce")
    est_ha = compute_farmer_area_ha(df["s16aq09a"], df["s16aq09b"], strict_unit_codes=True)
    vague = pd.to_numeric(df["vague"], errors="coerce") if "vague" in df.columns else pd.Series(np.nan, index=df.index)

    valid_plot = (
        df["s16aq02"].notna() & df["s16aq03"].notna()
        if {"s16aq02", "s16aq03"}.issubset(df.columns)
        else pd.Series(True, index=df.index)
    )

    dual = q47.notna() & q47a.notna()
    q47_only = q47.notna() & q47a.isna()
    q47a_only = q47.isna() & q47a.notna()
    neither = q47.isna() & q47a.isna()

    dual_both_pos = dual & (q47 > 0) & (q47a > 0)
    ratio_47_to_47a = (q47[dual_both_pos] / q47a[dual_both_pos]).replace([np.inf, -np.inf], np.nan).dropna()
    exact_equal = dual & (q47 == q47a)
    near_1e4_ratio = dual_both_pos & np.isclose(q47, q47a / M2_PER_HECTARE, rtol=0.01, atol=0.0)
    within_10pct_equal = dual_both_pos & (q47 / q47a).between(0.9, 1.1)

    def _subgroup_vs_farmer(mask: pd.Series, gps_series: pd.Series) -> dict[str, Any]:
        sub_gps = gps_series[mask]
        pos_mask = mask & (gps_series > 0)
        both_mask = pos_mask & est_ha.notna() & (est_ha > 0)
        lr = np.log10(gps_series[both_mask] / est_ha[both_mask]) if both_mask.any() else pd.Series(dtype="float64")
        by_farmer_unit: dict[str, Any] = {}
        for ucode, uname in ((1, "hectare"), (2, "square_meters")):
            um = both_mask & (est_u == ucode)
            if um.any():
                lru = np.log10(gps_series[um] / est_ha[um])
                by_farmer_unit[uname] = {
                    "n": int(um.sum()),
                    "gps_median": float(gps_series[um].median()),
                    "est_ha_median": float(est_ha[um].median()),
                    "log10_ratio_median": float(lru.median()),
                    "log10_ratio_p25": float(lru.quantile(0.25)),
                    "log10_ratio_p75": float(lru.quantile(0.75)),
                    "n_exact_eq_est_raw": int((gps_series[um] == est_raw[um]).sum()),
                    "bins": _log10_ratio_bins(lru),
                }
            else:
                by_farmer_unit[uname] = {"n": 0}
        return {
            "n_total": int(mask.sum()),
            "n_zero": int((sub_gps == 0).sum()),
            "n_neg": int((sub_gps < 0).sum()),
            "n_pos": int(pos_mask.sum()),
            "n_gt_100": int((gps_series[pos_mask] > 100.0).sum()),
            "n_gt_500": int((gps_series[pos_mask] > 500.0).sum()),
            "n_gt_1000": int((gps_series[pos_mask] > 1000.0).sum()),
            "gps_quantiles": _safe_quantiles(gps_series[pos_mask]),
            "n_both_pos_with_farmer": int(both_mask.sum()),
            "log10_ratio_quantiles": _safe_quantiles(lr),
            "log10_ratio_bins": _log10_ratio_bins(lr),
            "by_farmer_unit": by_farmer_unit,
        }

    # Disjoint, and together every dual row.
    dual_bands = {
        "q47_negative": int((dual & (q47 < 0)).sum()),
        "q47_zero": int((dual & (q47 == 0)).sum()),
        "q47_0_to_10": int((dual & (q47 > 0) & (q47 <= 10.0)).sum()),
        "q47_10_to_1000": int((dual & (q47 > 10.0) & (q47 <= 1000.0)).sum()),
        "q47_1000_to_35000": int((dual & (q47 > 1000.0) & (q47 <= 35_000.0)).sum()),
        "q47_35000_to_50000": int((dual & (q47 > 35_000.0) & (q47 < 50_000.0)).sum()),
        "q47_50000_to_70000": int((dual & (q47 >= 50_000.0) & (q47 <= 70_000.0)).sum()),
        "q47_gt_70000": int((dual & (q47 > 70_000.0)).sum()),
    }

    return {
        "partition": {
            "n_total": int(len(df)),
            "n_valid_plots": int(valid_plot.sum()),
            "n_dual_q47_q47a": int(dual.sum()),
            "n_q47_only": int(q47_only.sum()),
            "n_q47a_only": int(q47a_only.sum()),
            "n_neither": int(neither.sum()),
            "n_flag_1": int((flag == 1).sum()),
            "n_flag_2": int((flag == 2).sum()),
            "n_flag_missing": int(flag.isna().sum()),
            "n_dual_vague_2": int((dual & (vague == 2)).sum()),
            "n_dual_flag_1": int((dual & (flag == 1)).sum()),
            "n_dual_farmer_unit_1": int((dual & (est_u == 1)).sum()),
            "n_dual_farmer_unit_2": int((dual & (est_u == 2)).sum()),
        },
        "dual_reconciliation": {
            "n_dual": int(dual.sum()),
            "n_q47_zero_q47a_pos": int((dual & (q47 == 0) & (q47a > 0)).sum()),
            "n_q47_pos_q47a_zero": int((dual & (q47 > 0) & (q47a == 0)).sum()),
            "n_both_zero": int((dual & (q47 == 0) & (q47a == 0)).sum()),
            "n_both_pos": int(dual_both_pos.sum()),
            "n_exact_q47_eq_q47a": int(exact_equal.sum()),
            "n_within_10pct_q47_eq_q47a": int(within_10pct_equal.sum()),
            "n_within_1pct_q47_eq_q47a_div_10000": int(near_1e4_ratio.sum()),
            "ratio_q47_over_q47a_quantiles": _safe_quantiles(ratio_47_to_47a),
            "q47_magnitude_bands": dual_bands,
        },
        "dual_q47a_vs_farmer": _subgroup_vs_farmer(dual, q47a),
        "dual_q47_vs_farmer": _subgroup_vs_farmer(dual, q47),
        "q47_only_all": _subgroup_vs_farmer(q47_only, q47),
        "q47_only_vague_1": _subgroup_vs_farmer(q47_only & (vague == 1), q47),
        "q47_only_vague_2": _subgroup_vs_farmer(q47_only & (vague == 2), q47),
    }


def _geographic_band_stats(
    gps: pd.Series,
    grappe: pd.Series,
    lat: pd.Series | None,
    lon: pd.Series | None,
) -> dict[str, Any]:
    """Spread of GPS values within clusters, and their correlation with coordinates, by band.

    A band that barely varies within a cluster and rises with latitude is unlike a
    plot area.  This does not show what the values are.
    """
    out: dict[str, Any] = {}
    bands = {
        "band_100_to_1000_control": (100.0, 1_000.0),
        "band_20k_to_30k": GNB_GEO_BAND_WEST,
        "band_50k_to_70k": GNB_GEO_BAND_EAST,
    }
    for name, (lo, hi) in bands.items():
        m = gps.between(lo, hi, inclusive="both")
        n = int(m.sum())
        if n == 0:
            out[name] = {"n": 0}
            continue
        sub = pd.DataFrame({"gps": gps[m], "grappe": grappe[m]})
        g = sub.groupby("grappe")["gps"].agg(["count", "mean", "std"])
        g3 = g[g["count"] >= 3]
        med_cv = float((g3["std"] / g3["mean"]).median()) if len(g3) else float("nan")
        entry: dict[str, Any] = {
            "n": n,
            "n_clusters": int(sub["grappe"].nunique()),
            "n_clusters_ge3": int(len(g3)),
            "within_cluster_median_cv": med_cv,
            "median": float(gps[m].median()),
        }
        if lat is not None and lon is not None:
            geo = pd.DataFrame({"gps": gps[m], "lat": lat[m], "lon": lon[m]}).dropna()
            entry["n_with_coords"] = int(len(geo))
            if len(geo) >= 3 and geo["gps"].std() > 0:
                entry["corr_latitude"] = (
                    float(np.corrcoef(geo["gps"], geo["lat"])[0, 1])
                    if geo["lat"].std() > 0
                    else float("nan")
                )
                entry["corr_longitude"] = (
                    float(np.corrcoef(geo["gps"], geo["lon"])[0, 1])
                    if geo["lon"].std() > 0
                    else float("nan")
                )
            else:
                entry["corr_latitude"] = float("nan")
                entry["corr_longitude"] = float("nan")
        out[name] = entry
    return out


def audit_wave_gps_scale(
    df: pd.DataFrame,
    *,
    region_series: pd.Series | None = None,
    lat_series: pd.Series | None = None,
    lon_series: pd.Series | None = None,
    country: str = "",
    wave: str = "",
) -> dict[str, Any]:
    """Audit GPS area columns, magnitude quantiles, and ``log10(GPS / farmer_ha)`` clusters.

    Pure DataFrame function (does not mutate ``df``). Returns aggregate counts,
    quantiles, passage/region/farmer-unit breakdowns, and anonymized cluster
    purity summaries (never raw cluster or household IDs).
    """
    required = {"s16aq45", "s16aq47", "s16aq09a", "s16aq09b"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"audit_wave_gps_scale: missing required columns {sorted(missing)}")

    valid_plot = (
        df["s16aq02"].notna() & df["s16aq03"].notna()
        if {"s16aq02", "s16aq03"}.issubset(df.columns)
        else pd.Series(True, index=df.index)
    )
    work = df.loc[valid_plot].copy()
    n_placeholder = int((~valid_plot).sum())

    gps = pd.to_numeric(work["s16aq47"], errors="coerce").astype("float64")
    flag = pd.to_numeric(work["s16aq45"], errors="coerce")
    est_u = pd.to_numeric(work["s16aq09b"], errors="coerce")
    est_ha = compute_farmer_area_ha(work["s16aq09a"], work["s16aq09b"], strict_unit_codes=True)
    vague = (
        pd.to_numeric(work["vague"], errors="coerce")
        if "vague" in work.columns
        else pd.Series(np.nan, index=work.index)
    )

    is_meas = (flag == 1).fillna(False)
    meas_nonnull = is_meas & gps.notna()
    meas_pos = is_meas & (gps > 0)
    meas_nonpos = meas_nonnull & (gps <= 0)
    both_pos = meas_pos & est_ha.notna() & (est_ha > 0)

    lr = pd.Series(np.nan, index=work.index, dtype="float64")
    lr.loc[both_pos] = np.log10(gps.loc[both_pos] / est_ha.loc[both_pos])

    # Unmeasured pre-fill check (e.g. Togo 2021-22 pre-fills s16aq47 with est_ha on flag==2)
    flag2_nonnull = (flag == 2).fillna(False) & gps.notna()
    flag2_with_est = flag2_nonnull & est_ha.notna()
    flag2_matches_est = int(
        (np.abs(gps.loc[flag2_with_est] - est_ha.loc[flag2_with_est]) < 1e-4).sum()
    ) if flag2_with_est.any() else 0

    # Magnitude counts on positive GPS-measured rows
    pos_vals = gps.loc[meas_pos]
    magnitude_counts = {
        "le_10": int((pos_vals <= 10.0).sum()),
        "gt_10_le_100": int(((pos_vals > 10.0) & (pos_vals <= 100.0)).sum()),
        "gt_100_le_500": int(((pos_vals > 100.0) & (pos_vals <= 500.0)).sum()),
        "gt_500_le_1000": int(((pos_vals > 500.0) & (pos_vals <= 1000.0)).sum()),
        "gt_100_le_1000": int(((pos_vals > 100.0) & (pos_vals <= 1000.0)).sum()),
        "gt_100": int((pos_vals > 100.0).sum()),
        "gt_500": int((pos_vals > 500.0).sum()),
        "gt_1000": int((pos_vals > 1000.0).sum()),
    }

    # Breakdown by passage (vague)
    by_vague: dict[str, Any] = {}
    for v_val in sorted(vague.dropna().unique()):
        vm = both_pos & (vague == v_val)
        by_vague[str(int(v_val))] = {
            "n_both_pos": int(vm.sum()),
            "gps_median": float(gps.loc[vm].median()) if vm.any() else float("nan"),
            "est_ha_median": float(est_ha.loc[vm].median()) if vm.any() else float("nan"),
            "log10_ratio_median": float(lr.loc[vm].median()) if vm.any() else float("nan"),
            "n_gt_100": int((gps.loc[vm] > 100.0).sum()),
            "n_gt_1000": int((gps.loc[vm] > 1000.0).sum()),
            "bins": _log10_ratio_bins(lr.loc[vm]),
        }

    # Breakdown by farmer unit (1=ha, 2=m2)
    by_farmer_unit: dict[str, Any] = {}
    for ucode, uname in ((1, "hectare"), (2, "square_meters")):
        um = both_pos & (est_u == ucode)
        by_farmer_unit[uname] = {
            "n_both_pos": int(um.sum()),
            "gps_median": float(gps.loc[um].median()) if um.any() else float("nan"),
            "est_ha_median": float(est_ha.loc[um].median()) if um.any() else float("nan"),
            "log10_ratio_median": float(lr.loc[um].median()) if um.any() else float("nan"),
            "bins": _log10_ratio_bins(lr.loc[um]),
        }

    # Breakdown by region (if supplied)
    by_region: dict[str, Any] = {}
    if region_series is not None:
        reg = region_series.reindex(work.index).astype("string").str.strip()
        for rname, idx in work.loc[both_pos].groupby(reg.loc[both_pos], observed=True).groups.items():
            sub_gps = gps.loc[idx]
            sub_lr = lr.loc[idx]
            by_region[str(rname)] = {
                "n_both_pos": int(len(idx)),
                "gps_median": float(sub_gps.median()),
                "log10_ratio_median": float(sub_lr.median()),
                "n_gt_100": int((sub_gps > 100.0).sum()),
                "n_gt_1000": int((sub_gps > 1000.0).sum()),
                "bins": _log10_ratio_bins(sub_lr),
            }

    # Anonymized cluster (grappe) purity: share of clusters pure-ha vs mixed vs pure-m2
    cluster_purity: dict[str, int] = {
        "n_clusters_total": 0,
        "n_clusters_ge5": 0,
        "n_pure_ha_lt10pct_m2": 0,
        "n_mixed_10_to_90pct_m2": 0,
        "n_pure_m2_gt90pct_m2": 0,
    }
    if "grappe" in work.columns and both_pos.any():
        cl_df = pd.DataFrame({
            "grappe": work.loc[both_pos, "grappe"],
            "is_m2_like": (lr.loc[both_pos] >= POLICY2_LOG10_SCREEN).astype(float),
        })
        g_stats = cl_df.groupby("grappe")["is_m2_like"].agg(["count", "mean"])
        g5 = g_stats[g_stats["count"] >= 5]
        cluster_purity = {
            "n_clusters_total": int(len(g_stats)),
            "n_clusters_ge5": int(len(g5)),
            "n_pure_ha_lt10pct_m2": int((g5["mean"] < 0.1).sum()),
            "n_mixed_10_to_90pct_m2": int(((g5["mean"] >= 0.1) & (g5["mean"] <= 0.9)).sum()),
            "n_pure_m2_gt90pct_m2": int((g5["mean"] > 0.9).sum()),
        }

    # Value bands against location
    geo_bands: dict[str, Any] = {}
    if "grappe" in work.columns:
        lat_aligned = lat_series.reindex(work.index) if lat_series is not None else None
        lon_aligned = lon_series.reindex(work.index) if lon_series is not None else None
        geo_bands = _geographic_band_stats(
            gps.where(meas_pos),
            work["grappe"],
            lat_aligned,
            lon_aligned,
        )

    gps_columns = sorted(
        c for c in df.columns
        if any(tok in c.lower() for tok in ("q45", "q46", "q47", "q48"))
    )

    return {
        "country": country,
        "wave": wave,
        "gps_columns": gps_columns,
        "has_q47a": "s16aq47a" in df.columns,
        "counts": {
            "n_source_rows": int(len(df)),
            "n_valid_plots": int(len(work)),
            "n_placeholder_rows": n_placeholder,
            "n_flag_1": int(is_meas.sum()),
            "n_flag_2": int((flag == 2).sum()),
            "n_flag_missing": int(flag.isna().sum()),
            "n_meas_nonnull": int(meas_nonnull.sum()),
            "n_meas_nonpos": int(meas_nonpos.sum()),
            "n_meas_pos": int(meas_pos.sum()),
            "n_both_pos_with_farmer": int(both_pos.sum()),
            "n_flag2_q47_nonnull": int(flag2_nonnull.sum()),
            "n_flag2_q47_matches_est_ha": flag2_matches_est,
        },
        "gps_pos_quantiles": _safe_quantiles(pos_vals),
        "magnitude_counts": magnitude_counts,
        "log10_ratio_quantiles": _safe_quantiles(lr.loc[both_pos]),
        "log10_ratio_bins": _log10_ratio_bins(lr.loc[both_pos]),
        "by_vague": by_vague,
        "by_farmer_unit": by_farmer_unit,
        "by_region": by_region,
        "cluster_purity": cluster_purity,
        "geographic_bands": geo_bands,
    }


def apply_gps_area_policies(
    df: pd.DataFrame,
    *,
    has_q47a: bool = False,
    upper_clamp_ha: float = DEFAULT_UPPER_CLAMP_HA,
    policy1_unverified_withhold_ha: float = POLICY1_UNVERIFIED_WITHHOLD_HA,
    policy2_withhold_ha: float = POLICY2_WITHHOLD_HA,
    policy2_log10_screen: float = POLICY2_LOG10_SCREEN,
    m2_log10_band: tuple[float, float] = LOG10_M2_BAND,
) -> dict[str, pd.DataFrame]:
    """Compute per-plot ``MeasuredArea``, ``Area``, and ``Action`` under candidate policies.

    Pure DataFrame function (does not mutate ``df``). Returns a dict keyed by:

    - ``baseline``: Current ``development`` ``plot_features_for_wave`` rule.
      ``Area`` takes ``s16aq47`` where ``s16aq45 == 1`` and ``s16aq47`` is
      present, else ``est_ha`` (using the builders' nullable ``Int64``
      ``est_unit != 2`` semantics), THEN clamps ``Area`` to ``(0, 1000]`` ha
      (so a clamped GPS reading leaves ``Area`` NA rather than falling back to
      farmer area). ``MeasuredArea`` is ``s16aq47`` where ``s16aq45 == 1``
      under the same ``(0, 1000]`` clamp (matching Niger's GH #2187 rule;
      currently absent from served Togo/Benin/Guinea-Bissau tables).
    - ``policy_1``: Stated-field dimensional route + ratio-corroborated
      ``m² -> ha`` conversion + withhold unverified ``> 500 ha`` with farmer
      fallback in ``Area``.
      (1) Where ``has_q47a`` and ``s16aq45 == 1`` and ``s16aq47a > 0``:
          ``MeasuredArea = s16aq47a / 10000`` (clamped to ``(0, 1000]``).
      (2) Else where ``s16aq45 == 1`` and ``s16aq47 > 0`` and
          ``log10(s16aq47 / est_ha)`` lies in ``m2_log10_band`` (default
          ``[3.0, 5.0]``) and ``s16aq47 / 10000 <= 1000``:
          ``MeasuredArea = s16aq47 / 10000``.
      (3) Else where ``s16aq45 == 1`` and ``0 < s16aq47 <= 500``:
          ``MeasuredArea = s16aq47``.
      (4) Otherwise (unverified ``> 500 ha`` or ``<= 0``): ``MeasuredArea = NA``.
      ``Area = MeasuredArea.fillna(est_valid)``.
    - ``policy_2``: GH #327-style conservative withholding of ``m²``-contaminated
      and extreme ``MeasuredArea`` WITHOUT guessing ``1/10000`` on unitless
      ``s16aq47``. Keeps ``MeasuredArea = s16aq47`` only where ``s16aq45 == 1``,
      ``0 < s16aq47 <= 100``, and NOT ``log10(s16aq47 / est_ha) >= 2.5``;
      withholds all other GPS readings to NA; ``Area = MeasuredArea.fillna(est_valid)``.
    - ``policy_2_thresh100``: Pure threshold-only sub-variant of Policy 2 that
      withholds ``s16aq47 > 100 ha`` (or ``<= 0``) to NA without consulting
      farmer estimates, with ``Area = MeasuredArea.fillna(est_valid)``.
    """
    required = {"s16aq45", "s16aq47", "s16aq09a", "s16aq09b"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"apply_gps_area_policies: missing required columns {sorted(missing)}")

    gps = pd.to_numeric(df["s16aq47"], errors="coerce").astype("float64")
    flag = pd.to_numeric(df["s16aq45"], errors="coerce")
    q47a = (
        pd.to_numeric(df["s16aq47a"], errors="coerce").astype("float64")
        if (has_q47a and "s16aq47a" in df.columns)
        else pd.Series(np.nan, index=df.index, dtype="float64")
    )
    est_ha_builder = compute_farmer_area_ha(df["s16aq09a"], df["s16aq09b"], strict_unit_codes=False)
    est_ha_strict = compute_farmer_area_ha(df["s16aq09a"], df["s16aq09b"], strict_unit_codes=True)
    est_valid = est_ha_strict.where((est_ha_strict > 0) & (est_ha_strict <= upper_clamp_ha))

    is_meas = (flag == 1).fillna(False)
    gps_pos = is_meas & (gps > 0)
    both_pos = gps_pos & est_valid.notna()
    lr = pd.Series(np.nan, index=df.index, dtype="float64")
    lr.loc[both_pos] = np.log10(gps.loc[both_pos] / est_valid.loc[both_pos])

    # Baseline (exact parity with current development plot_features_for_wave)
    base_use_gps = is_meas & gps.notna()
    base_area = gps.where(base_use_gps, est_ha_builder)
    base_area = base_area.where((base_area > 0) & (base_area <= upper_clamp_ha))
    base_meas = gps.where(is_meas)
    base_meas = base_meas.where((base_meas > 0) & (base_meas <= upper_clamp_ha))
    base_act = pd.Series("farmer_est", index=df.index, dtype="string")
    base_act = base_act.mask(base_use_gps & base_meas.notna(), "gps_kept")
    base_act = base_act.mask(base_use_gps & base_meas.isna(), "gps_clamped_no_fallback")
    base_act = base_act.mask(~base_use_gps & base_area.isna(), "no_valid_area")

    # Policy 1
    p1_meas = pd.Series(np.nan, index=df.index, dtype="float64")
    p1_act = pd.Series("no_gps", index=df.index, dtype="string")

    has_47a_pos = is_meas & (q47a > 0)
    q47a_ha = q47a / M2_PER_HECTARE
    q47a_ok = has_47a_pos & (q47a_ha > 0) & (q47a_ha <= upper_clamp_ha)
    p1_meas = p1_meas.where(~q47a_ok, q47a_ha)
    p1_act = p1_act.mask(q47a_ok, "q47a_m2_to_ha")
    p1_act = p1_act.mask(has_47a_pos & ~q47a_ok, "q47a_withheld")

    rem = is_meas & ~has_47a_pos
    lo_lr, hi_lr = m2_log10_band
    m2_corrob = (
        rem
        & gps_pos
        & lr.between(lo_lr, hi_lr, inclusive="both").fillna(False)
        & ((gps / M2_PER_HECTARE) <= upper_clamp_ha)
    )
    p1_meas = p1_meas.where(~m2_corrob, gps / M2_PER_HECTARE)
    p1_act = p1_act.mask(m2_corrob, "q47_m2_corroborated")

    rem2 = rem & ~m2_corrob
    keep_ha = rem2 & gps_pos & (gps <= policy1_unverified_withhold_ha)
    p1_meas = p1_meas.where(~keep_ha, gps)
    p1_act = p1_act.mask(keep_ha, "q47_kept_ha")
    p1_act = p1_act.mask(rem2 & ~keep_ha, "q47_withheld")
    p1_area = p1_meas.fillna(est_valid)

    # Policy 2 (conservative withholding with ratio screen, no /10000 guessing)
    p2_keep = (
        is_meas
        & gps_pos
        & (gps <= policy2_withhold_ha)
        & ~(lr >= policy2_log10_screen).fillna(False)
    )
    p2_meas = gps.where(p2_keep)
    p2_act = pd.Series("no_gps", index=df.index, dtype="string")
    p2_act = p2_act.mask(p2_keep, "q47_kept_ha")
    p2_act = p2_act.mask(is_meas & ~p2_keep, "q47_withheld")
    p2_area = p2_meas.fillna(est_valid)

    # Policy 2b (threshold-only > 100 ha withholding, no ratio test, no /10000 guessing)
    p2t_keep = is_meas & gps_pos & (gps <= policy2_withhold_ha)
    p2t_meas = gps.where(p2t_keep)
    p2t_act = pd.Series("no_gps", index=df.index, dtype="string")
    p2t_act = p2t_act.mask(p2t_keep, "q47_kept_ha")
    p2t_act = p2t_act.mask(is_meas & ~p2t_keep, "q47_withheld")
    p2t_area = p2t_meas.fillna(est_valid)

    return {
        "baseline": pd.DataFrame(
            {"MeasuredArea": base_meas, "Area": base_area, "Action": base_act},
            index=df.index,
        ),
        "policy_1": pd.DataFrame(
            {"MeasuredArea": p1_meas, "Area": p1_area, "Action": p1_act},
            index=df.index,
        ),
        "policy_2": pd.DataFrame(
            {"MeasuredArea": p2_meas, "Area": p2_area, "Action": p2_act},
            index=df.index,
        ),
        "policy_2_thresh100": pd.DataFrame(
            {"MeasuredArea": p2t_meas, "Area": p2t_area, "Action": p2t_act},
            index=df.index,
        ),
    }


def policy_1_by_gps_band(df: pd.DataFrame, policy_1: pd.DataFrame) -> dict[str, dict[str, int]]:
    """What Policy 1 did with the measured readings in each value band."""
    gps = pd.to_numeric(df["s16aq47"], errors="coerce").astype("float64")
    gps = gps.where(pd.to_numeric(df["s16aq45"], errors="coerce").eq(1).fillna(False))
    bands = {
        "gt_100_le_500": (gps > 100.0) & (gps <= 500.0),
        "band_20k_to_30k": gps.between(*GNB_GEO_BAND_WEST),
        "band_50k_to_70k": gps.between(*GNB_GEO_BAND_EAST),
    }
    return {
        name: {str(k): int(v) for k, v in policy_1.loc[m, "Action"].value_counts().items()}
        for name, m in bands.items()
    }


def summarize_policy_impacts(
    pf_base: pd.DataFrame,
    cp: pd.DataFrame,
    policy_frames: dict[str, pd.DataFrame],
    *,
    country: str = "",
) -> dict[str, Any]:
    """Quantify Area, MeasuredArea, farm_size, Site Q, and #1460 yield_kg shifts.

    Each frame in ``policy_frames`` must align on ``pf_base``'s index (or on its
    ``(i, t, plot_id)`` key tuple) and contain ``Area``, ``MeasuredArea``, and
    ``Action`` columns.
    """
    pf_keys = pd.MultiIndex.from_arrays(
        [
            pf_base.index.get_level_values("i"),
            pf_base.index.get_level_values("t"),
            pf_base.index.get_level_values("plot_id"),
        ],
        names=["i", "t", "plot_id"],
    )
    base_area_actual = pd.to_numeric(pf_base["Area"], errors="coerce").to_numpy(dtype="float64")

    # Reindexing hides a missing or extra key, so count both.
    coverage: dict[str, dict[str, int]] = {}
    for pname, p_frame in policy_frames.items():
        if not p_frame.index.is_unique:
            raise ValueError(f"{pname}: repeated plot keys")
        coverage[pname] = {
            "served_not_in_source": int((~pf_keys.isin(p_frame.index)).sum()),
            "source_not_in_served": int((~p_frame.index.isin(pf_keys)).sum()),
        }

    # The policies are compared with the historical rule computed from the source, so
    # the comparison does not move when the served Area does.  Whether the served Area
    # still equals that rule is reported separately.
    parity: dict[str, Any] = {}
    reference_area = base_area_actual
    if "baseline" in policy_frames:
        b_aligned = policy_frames["baseline"].reindex(pf_keys)["Area"].to_numpy(dtype="float64")
        reference_area = b_aligned
        both_valid = ~np.isnan(b_aligned) & ~np.isnan(base_area_actual)
        parity = {
            "na_pattern_exact": bool((np.isnan(b_aligned) == np.isnan(base_area_actual)).all()),
            "max_abs_diff": float(np.max(np.abs(b_aligned[both_valid] - base_area_actual[both_valid])))
            if both_valid.any()
            else 0.0,
        }

    # Current default yield_kg(on='parcel') behaviour (documents #1460 hold)
    with warnings.catch_warnings(record=True) as w_held:
        warnings.simplefilter("always")
        yk_default_held = tr.yield_kg(cp, pf_base, on="parcel")
    default_yield_held = {
        "rows_returned": int(len(yk_default_held)),
        "warnings_count": int(len(w_held)),
        "plot_grain_mismatch_warnings": sum(
            issubclass(w.category, tr.PlotGrainMismatchWarning) for w in w_held
        ),
    }

    t_vals = pf_base.index.get_level_values("t")
    waves = sorted(t_vals.unique())

    policies_out: dict[str, Any] = {}
    for pname, p_frame in policy_frames.items():
        aligned = p_frame.reindex(pf_keys)
        pf_sim = pf_base.copy()
        sim_area = aligned["Area"].to_numpy(dtype="float64")
        sim_meas = aligned["MeasuredArea"].to_numpy(dtype="float64")
        pf_sim["Area"] = sim_area
        pf_sim["MeasuredArea"] = sim_meas

        fs = tr.farm_size(pf_sim)
        hi_mask = qa.implausible_quantities(pf_sim, "Area", table="plot_features", tail="high")
        lo_mask = qa.implausible_quantities(pf_sim, "Area", table="plot_features", tail="low")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            yk = tr.yield_kg(cp, pf_sim, on="plot")

        per_wave: dict[str, Any] = {}
        for w in waves:
            wm = t_vals == w
            w_area = pd.Series(sim_area[wm])
            w_meas = pd.Series(sim_meas[wm])
            w_base = pd.Series(reference_area[wm])
            changed = (
                (w_area.isna() != w_base.isna())
                | (w_area.notna() & w_base.notna() & ~np.isclose(w_area, w_base, rtol=1e-9, atol=1e-12))
            )
            gained_nonnull = w_area.notna() & w_base.isna()
            lost_nonnull = w_area.isna() & w_base.notna()

            fs_w = (
                fs.xs(w, level="t")["Farm_size"]
                if (len(fs) and w in fs.index.get_level_values("t"))
                else pd.Series(dtype="float64")
            )
            yk_w = (
                yk.xs(w, level="t")["Yield_kg"].dropna()
                if (len(yk) and w in yk.index.get_level_values("t"))
                else pd.Series(dtype="float64")
            )
            act_counts = (
                aligned["Action"].iloc[np.flatnonzero(wm)].value_counts(dropna=False).to_dict()
                if "Action" in aligned.columns
                else {}
            )
            per_wave[str(w)] = {
                "n_plots": int(wm.sum()),
                "n_area_changed_vs_baseline": int(changed.sum()),
                "n_area_gained_vs_baseline": int(gained_nonnull.sum()),
                "n_area_lost_vs_baseline": int(lost_nonnull.sum()),
                "actions": {str(k): int(v) for k, v in act_counts.items()},
                "area": _safe_quantiles(w_area),
                "measured_area": _safe_quantiles(w_meas),
                "farm_size": {
                    **_safe_quantiles(fs_w),
                    "total_ha": float(fs_w.sum()) if len(fs_w) else 0.0,
                },
                "site_q": {
                    "high_flags": int(hi_mask[wm].sum()),
                    "low_flags": int(lo_mask[wm].sum()),
                },
                "yield_kg_literal": {
                    **_safe_quantiles(yk_w),
                    "n_lt_10": int((yk_w < 10.0).sum()),
                    "n_gt_50000": int((yk_w > 50_000.0).sum()),
                },
            }
        policies_out[pname] = per_wave

    return {
        "country": country,
        "served_columns": list(pf_base.columns),
        "has_served_measured_area": "MeasuredArea" in pf_base.columns,
        "baseline_parity": parity,
        "key_coverage": coverage,
        "default_yield_kg_on_parcel_held": default_yield_held,
        "policies": policies_out,
    }


def _load_country_id_formatter(module_relpath: str):
    """Load the country's own ``i()`` household-ID formatter without mutating sys.modules."""
    path = countries_root() / module_relpath
    mod_name = f"_ehcvm_gps_audit_idfmt_{path.stem}"
    spec = importlib.util.spec_from_file_location(mod_name, str(path))
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load country module from {path}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.i


@lru_cache(maxsize=4)
def load_country_audit_inputs(country: str) -> dict[str, Any]:
    """Load and cache Country tables and raw s16a/s00 DataFrames ONCE per country."""
    if country not in SPECS_BY_COUNTRY:
        raise ValueError(f"Unsupported country {country!r}; expected one of {COUNTRIES}")

    root = countries_root()
    c = ll.Country(country)
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        pf = c.plot_features()
        cp = c.crop_production()
        cf = c.cluster_features()

    updated_ids = c.updated_ids or {}
    wave_inputs: dict[str, dict[str, Any]] = {}
    for spec in SPECS_BY_COUNTRY[country]:
        s16a = get_dataframe(str(root / spec.s16a_relpath), convert_categoricals=False)
        s00 = get_dataframe(str(root / spec.s00_relpath), convert_categoricals=True)
        wave_inputs[spec.wave] = {
            "spec": spec,
            "s16a": s16a,
            "s00": s00,
        }

    return {
        "country": country,
        "waves_declared": list(c.waves),
        "plot_features": pf,
        "crop_production": cp,
        "cluster_features": cf,
        "updated_ids": updated_ids,
        "wave_inputs": wave_inputs,
    }


def _align_cover_and_coords(
    s16a: pd.DataFrame,
    s00: pd.DataFrame,
    cf: pd.DataFrame,
    wave: str,
) -> tuple[pd.Series, pd.Series | None, pd.Series | None]:
    """Join cover region ``s00q01`` and cluster coordinates onto ``s16a`` index."""
    s00_key = s00[["grappe", "menage", "s00q01"]].drop_duplicates(["grappe", "menage"])
    merged = s16a[["grappe", "menage"]].merge(s00_key, on=["grappe", "menage"], how="left")
    region = pd.Series(merged["s00q01"].to_numpy(), index=s16a.index, name="region")

    lat_s: pd.Series | None = None
    lon_s: pd.Series | None = None
    if wave in cf.index.get_level_values("t"):
        cf_w = cf.xs(wave, level="t").reset_index()
        if {"v", "Latitude", "Longitude"}.issubset(cf_w.columns):
            cf_w["grappe"] = pd.to_numeric(cf_w["v"], errors="coerce")
            cf_key = cf_w[["grappe", "Latitude", "Longitude"]].drop_duplicates("grappe")
            mg = s16a[["grappe"]].merge(cf_key, on="grappe", how="left")
            lat_s = pd.Series(pd.to_numeric(mg["Latitude"], errors="coerce").to_numpy(), index=s16a.index)
            lon_s = pd.Series(pd.to_numeric(mg["Longitude"], errors="coerce").to_numpy(), index=s16a.index)
    return region, lat_s, lon_s


@lru_cache(maxsize=4)
def audit_country(country: str) -> dict[str, Any]:
    """Run complete GPS scale, export-field, and policy counterfactual audit for one country."""
    bundle = load_country_audit_inputs(country)
    pf_base = bundle["plot_features"]
    cp = bundle["crop_production"]
    cf = bundle["cluster_features"]
    updated_ids = bundle["updated_ids"]

    wave_audits: dict[str, Any] = {}
    gnb_q47a_audit: dict[str, Any] | None = None
    sim_by_policy: dict[str, list[pd.DataFrame]] = {
        "baseline": [],
        "policy_1": [],
        "policy_2": [],
        "policy_2_thresh100": [],
    }
    unwired_policy_actions: dict[str, Any] = {}
    policy_1_bands: dict[str, Any] = {}

    for spec in SPECS_BY_COUNTRY[country]:
        winfo = bundle["wave_inputs"][spec.wave]
        s16a = winfo["s16a"]
        s00 = winfo["s00"]
        region_s, lat_s, lon_s = _align_cover_and_coords(s16a, s00, cf, spec.wave)

        wave_audits[spec.wave] = audit_wave_gps_scale(
            s16a,
            region_series=region_s,
            lat_series=lat_s,
            lon_series=lon_s,
            country=country,
            wave=spec.wave,
        )
        if spec.has_q47a:
            gnb_q47a_audit = audit_gnb_q47_vs_q47a(s16a)

        valid_src = s16a[s16a["s16aq02"].notna() & s16a["s16aq03"].notna()].copy()
        pols = apply_gps_area_policies(valid_src, has_q47a=spec.has_q47a)
        policy_1_bands[spec.wave] = policy_1_by_gps_band(valid_src, pols["policy_1"])

        if spec.is_plot_features_wired:
            id_fn = _load_country_id_formatter(spec.country_module_relpath)
            raw_i = valid_src.apply(
                lambda r: spec.id_prefix + id_fn(pd.Series([r["grappe"], r["menage"]])),
                axis=1,
            )
            upd_map = updated_ids.get(spec.wave, {})
            if upd_map:
                raw_i = raw_i.map(lambda x: upd_map.get(x, x))
            plot_id = (
                valid_src["s16aq02"].apply(format_id).astype(str)
                + "_"
                + valid_src["s16aq03"].apply(format_id).astype(str)
            )
            idx = pd.MultiIndex.from_arrays(
                [raw_i.to_numpy(), np.full(len(valid_src), spec.wave, dtype=object), plot_id.to_numpy()],
                names=["i", "t", "plot_id"],
            )
            for pname, p_df in pols.items():
                p_copy = p_df.copy()
                p_copy.index = idx
                sim_by_policy[pname].append(p_copy)
        else:
            unwired_policy_actions[spec.wave] = {
                pname: {
                    "n_valid_plots": int(len(p_df)),
                    "actions": {str(k): int(v) for k, v in p_df["Action"].value_counts(dropna=False).items()},
                    "area": _safe_quantiles(p_df["Area"]),
                    "measured_area": _safe_quantiles(p_df["MeasuredArea"]),
                }
                for pname, p_df in pols.items()
            }

    combined_policies = {
        pname: pd.concat(frames) for pname, frames in sim_by_policy.items() if frames
    }
    impacts = summarize_policy_impacts(pf_base, cp, combined_policies, country=country)

    result: dict[str, Any] = {
        "country": country,
        "waves_declared": bundle["waves_declared"],
        "wave_audits": wave_audits,
        "policy_impacts": impacts,
        "policy_1_by_gps_band": policy_1_bands,
    }
    if gnb_q47a_audit is not None:
        result["gnb_2018_19_q47_vs_q47a"] = gnb_q47a_audit
    if unwired_policy_actions:
        result["unwired_wave_policy_summary"] = unwired_policy_actions
    return result


@lru_cache(maxsize=1)
def run_full_nonisa_gps_audit() -> dict[str, Any]:
    """Run the full 3-country / 6-wave GH #1531 audit in memory (cached)."""
    return {country: audit_country(country) for country in COUNTRIES}
