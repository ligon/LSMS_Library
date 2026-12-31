"""Diagnostic audit for Niger EHCVM ``s16aq47`` GPS parcel area scale (GH #2282).

Lives at package top level (NOT inside ``lsms_library/countries/Niger/_/``) and
is never imported by any Niger build script, so adding or editing this module
moves **0 of 33** Niger table cache hashes.

Design and empirical basis (``.coder/ledger/2282-niger-2018-s16aq47-gps-scale.md``):
- Niger's own EHCVM household questionnaires (2018-19 ``S16a_Agri!EO5/EO6`` in
  both vague workbooks; 2021-22 p. 79 in both vague PDFs) explicitly ask
  ``(16A.47)`` GPS parcel area **in hectares**, whereas the released Stata
  variable label of ``s16aq47`` states no unit and carries no sibling
  ``s16aq47a`` column.
- Against the farmer's own area estimate converted to hectares (``s16aq09a``
  with ``s16aq09b``: 1 = Hectare, 2 = m^2 -> /10,000), 2018-19 shows a clean
  bimodal split in ``log10(s16aq47 / farmer_ha)`` with an empty ``[2.5, 3.0)``
  gap and 34 rows in ``[10^3, 10^5]`` (2021-22: 1 row).
- Those high-ratio rows split cleanly into distinct mechanisms:
  1. ``gps_in_m2``: genuine square-metre readings stored unscaled in ``s16aq47``
     (``s16aq47 >= 10.0`` and ``ratio in [10^3, 10^5]``; 23 rows in 2018-19,
     0 in 2021-22 — 8 above 1,000 ha clamped by GH #327, 14 in (100, 1,000],
     and 1 at 16.4026 beside a sibling 222.098 m^2 parcel in Agadez grappe 51).
  2. ``farmer_unit_miscode``: ``s16aq47`` is already in hectares
     (``< 10.0`` ha), while ``s16aq09b == 2`` (m^2) was entered with a
     hectare-scale number ``s16aq09a <= 10.0`` (11 rows in 2018-19, 0 in
     2021-22).
  3. ``farmer_est_dissonant``: ``s16aq47`` is already in hectares
     (``< 10.0`` ha) with a tiny ``m^2`` farmer estimate ``s16aq09a > 10.0``
     (0 rows in 2018-19, 1 row in 2021-22: 5.3783 ha vs 50 m^2, confirmed as
     hectares by 1,512 kg harvest -> 281.1 kg/ha).

Nothing here mutates served ``Country('Niger').plot_features()`` values or any
cache file.
"""
from __future__ import annotations

from collections.abc import Iterable

import numpy as np
import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.transformations import harvest_kg, yield_kg

#: Relative paths of Niger EHCVM ``s16a`` and cover ``s00`` files per wave.
NIGER_EHCVM_S16A_FILES: dict[str, tuple[str, str]] = {
    "2018-19": ("Data/s16a_me_ner2018.dta", "Data/s00_me_ner2018.dta"),
    "2021-22": ("Data/s16a_me_ner2021.dta", "Data/s00_me_ner2021.dta"),
}

DEFAULT_RATIO_LOW = 1_000.0
DEFAULT_RATIO_HIGH = 100_000.0
DEFAULT_GREY_LOW = 100.0
DEFAULT_CLAMP_MAX_HA = 1_000.0
DEFAULT_MIN_M2_GPS_READING = 10.0
DEFAULT_MAX_FARMER_MISCODE_RAW_M2 = 10.0

LOG10_RATIO_BINS = (
    -np.inf, -2.0, -1.0, -0.5, 0.5, 1.0, 2.0, 2.5, 3.0, 3.5, 4.5, 5.0, np.inf,
)
LOG10_RATIO_LABELS = (
    "<-2", "[-2,-1)", "[-1,-0.5)", "[-0.5,0.5)", "[0.5,1)", "[1,2)",
    "[2,2.5)", "[2.5,3)", "[3,3.5)", "[3.5,4.5)", "[4.5,5)", ">=5",
)

_QUANTILE_LEVELS = (0.001, 0.01, 0.05, 0.25, 0.50, 0.75, 0.95, 0.99, 0.995, 0.999)


def _format_ehcvm_i(grappe: pd.Series, menage: pd.Series) -> pd.Series:
    """Format Niger EHCVM household id ``E_<grappe>0<menage:02d>``."""
    g = grappe.map(format_id)
    m = menage.map(lambda v: format_id(v, zeropadding=2))
    valid = g.notna() & m.notna()
    out = pd.Series(pd.NA, index=grappe.index, dtype="string")
    out.loc[valid] = "E_" + g.loc[valid].astype(str) + "0" + m.loc[valid].astype(str)
    return out


def _format_plot_id(field_no: pd.Series, parcel_no: pd.Series) -> pd.Series:
    """Format EHCVM ``plot_id = '<field>_<parcel>'``."""
    f = field_no.map(format_id)
    p = parcel_no.map(format_id)
    valid = f.notna() & p.notna()
    out = pd.Series(pd.NA, index=field_no.index, dtype="string")
    out.loc[valid] = f.loc[valid].astype(str) + "_" + p.loc[valid].astype(str)
    return out


def _group_breakdown(df: pd.DataFrame, group_cols: list[str]) -> pd.DataFrame:
    """Aggregate diagnostic counts over ``flagged_positive`` rows."""
    pos = df.loc[df["flagged_positive"]]
    if pos.empty:
        return pd.DataFrame(
            columns=[
                "n_flagged_positive", "n_gt_100ha", "n_clamped_gt_1000ha",
                "n_gt_1000x", "n_in_m2_ratio_band", "n_gps_in_m2",
                "n_farmer_unit_miscode", "n_farmer_est_dissonant", "n_grey_zone",
            ]
        )
    work = pd.DataFrame({
        **{col: pos[col] for col in group_cols},
        "flagged_positive": pos["flagged_positive"].astype(int),
        "flagged_gt_100ha": pos["flagged_gt_100ha"].astype(int),
        "flagged_clamped_gt_1000ha": pos["flagged_clamped_gt_1000ha"].astype(int),
        "gt_1000x_ratio": pos["gt_1000x_ratio"].astype(int),
        "in_m2_ratio_band": pos["in_m2_ratio_band"].astype(int),
        "is_gps_in_m2": (pos["scale_class"] == "gps_in_m2").astype(int),
        "is_farmer_unit_miscode": (pos["scale_class"] == "farmer_unit_miscode").astype(int),
        "is_farmer_est_dissonant": (pos["scale_class"] == "farmer_est_dissonant").astype(int),
        "in_grey_zone": pos["in_grey_zone"].astype(int),
    }, index=pos.index)
    return work.groupby(group_cols, dropna=False, observed=False).agg(
        n_flagged_positive=("flagged_positive", "sum"),
        n_gt_100ha=("flagged_gt_100ha", "sum"),
        n_clamped_gt_1000ha=("flagged_clamped_gt_1000ha", "sum"),
        n_gt_1000x=("gt_1000x_ratio", "sum"),
        n_in_m2_ratio_band=("in_m2_ratio_band", "sum"),
        n_gps_in_m2=("is_gps_in_m2", "sum"),
        n_farmer_unit_miscode=("is_farmer_unit_miscode", "sum"),
        n_farmer_est_dissonant=("is_farmer_est_dissonant", "sum"),
        n_grey_zone=("in_grey_zone", "sum"),
    )


def audit_s16a_gps_scale_frame(
    df: pd.DataFrame,
    *,
    wave: str | None = None,
    region_col: str | None = None,
    ratio_low: float = DEFAULT_RATIO_LOW,
    ratio_high: float = DEFAULT_RATIO_HIGH,
    grey_low: float = DEFAULT_GREY_LOW,
    clamp_max_ha: float = DEFAULT_CLAMP_MAX_HA,
    min_m2_gps_reading: float = DEFAULT_MIN_M2_GPS_READING,
    max_farmer_miscode_raw_m2: float = DEFAULT_MAX_FARMER_MISCODE_RAW_M2,
) -> dict:
    """Audit ``s16aq47`` GPS parcel area scale on a pure ``s16a`` DataFrame.

    Parameters
    ----------
    df : pd.DataFrame
        Raw (or synthetic) EHCVM section 16A parcel frame containing at least
        ``s16aq45``, ``s16aq47``, ``s16aq09a``, and ``s16aq09b`` (integer
        codes, ``convert_categoricals=False``).  Optional columns ``vague``,
        ``grappe``, ``menage``, ``s16aq02``, ``s16aq03``, and *region_col* are
        used for key construction and cluster/fieldwork breakdowns.
    wave : str, optional
        Wave label (e.g. ``'2018-19'``) recorded in the summary and ``t``
        column when present.
    region_col : str, optional
        Name of a region column on *df* for geographic breakdown.
    ratio_low, ratio_high : float
        Bounds of the ``10,000x`` square-metre ratio band
        ``[ratio_low, ratio_high]`` (default ``[1_000, 100_000]``).
    grey_low : float
        Lower bound of the grey zone ``[grey_low, ratio_low)`` (default 100).
    clamp_max_ha : float
        GH #327 upper plausibility clamp in hectares (default 1,000).
    min_m2_gps_reading : float
        Minimum raw ``s16aq47`` value required to classify a high-ratio row as
        ``gps_in_m2`` (default 10.0, i.e. ``>= 0.001 ha = 10 m^2`` once
        divided by 10,000), separating genuine ``m^2`` GPS entries from
        hectare-scale GPS readings paired with miscoded or tiny ``m^2`` farmer
        estimates.
    max_farmer_miscode_raw_m2 : float
        Maximum raw ``s16aq09a`` value with ``s16aq09b == 2`` (``m^2``) on a
        high-ratio ``s16aq47 < min_m2_gps_reading`` row classified as
        ``farmer_unit_miscode`` (default 10.0).

    Returns
    -------
    dict
        Keys: ``'wave'``, ``'rows'``, ``'summary'``, ``'by_vague'``,
        ``'by_farmer_unit'``, ``'by_region'``, ``'by_grappe'``.
    """
    required = ("s16aq45", "s16aq47", "s16aq09a", "s16aq09b")
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise KeyError(f"audit_s16a_gps_scale_frame: missing required column(s): {missing}")

    if "s16aq02" in df.columns and "s16aq03" in df.columns:
        valid_parcel = df["s16aq02"].notna() & df["s16aq03"].notna()
        src = df.loc[valid_parcel]
    else:
        src = df

    gps_flag = pd.to_numeric(src["s16aq45"], errors="coerce").astype("Int64")
    gps_raw = pd.to_numeric(src["s16aq47"], errors="coerce").astype("float64")
    est_raw = pd.to_numeric(src["s16aq09a"], errors="coerce").astype("float64")
    est_unit = pd.to_numeric(src["s16aq09b"], errors="coerce").astype("Int64")

    est_is_m2 = (est_unit == 2).fillna(False).to_numpy(dtype=bool)
    farmer_ha = np.where(est_is_m2, est_raw.to_numpy() / 10_000.0, est_raw.to_numpy())
    farmer_ha_s = pd.Series(farmer_ha, index=src.index, dtype="float64")

    flagged = (gps_flag == 1).fillna(False).to_numpy(dtype=bool)
    gps_vals = gps_raw.to_numpy()
    gps_not_na = ~np.isnan(gps_vals)
    gps_pos = gps_not_na & (gps_vals > 0.0)
    gps_zero_or_neg = gps_not_na & (gps_vals <= 0.0)
    est_pos = (~np.isnan(farmer_ha)) & (farmer_ha > 0.0)

    unflagged_with_gps = (~flagged) & gps_not_na
    flagged_with_reading = flagged & gps_not_na
    flagged_positive = flagged & gps_pos
    flagged_zero_or_neg = flagged & gps_zero_or_neg
    flagged_gt_100ha = flagged & gps_not_na & (gps_vals > 100.0)
    flagged_clamped_gt_1000ha = flagged & gps_not_na & (gps_vals > clamp_max_ha)
    flagged_served_measured = flagged_positive & (gps_vals <= clamp_max_ha)

    comparable = flagged_positive & est_pos
    ratio_vals = np.full(len(src), np.nan, dtype="float64")
    with np.errstate(divide="ignore", invalid="ignore"):
        ratio_vals[comparable] = gps_vals[comparable] / farmer_ha[comparable]
    log10_vals = np.full(len(src), np.nan, dtype="float64")
    log10_vals[comparable] = np.log10(ratio_vals[comparable])

    gps_div_1e4 = gps_vals / 10_000.0
    div_ratio = np.full(len(src), np.nan, dtype="float64")
    div_ratio[comparable] = gps_div_1e4[comparable] / farmer_ha[comparable]

    in_m2_band = comparable & (ratio_vals >= ratio_low) & (ratio_vals <= ratio_high)
    gt_1000x = comparable & (ratio_vals > ratio_low)
    gt_1000x_survives = gt_1000x & (gps_vals <= clamp_max_ha)
    gt_1000x_clamped = gt_1000x & (gps_vals > clamp_max_ha)
    gt_1e5 = comparable & (ratio_vals > ratio_high)
    in_grey = comparable & (ratio_vals >= grey_low) & (ratio_vals < ratio_low)

    is_gps_in_m2 = in_m2_band & (gps_vals >= min_m2_gps_reading)
    est_raw_vals = est_raw.to_numpy()
    is_farmer_miscode = (
        in_m2_band
        & (~is_gps_in_m2)
        & est_is_m2
        & (~np.isnan(est_raw_vals))
        & (est_raw_vals <= max_farmer_miscode_raw_m2)
    )
    is_farmer_dissonant = in_m2_band & (~is_gps_in_m2) & (~is_farmer_miscode)

    scale_class = np.full(len(src), "unflagged", dtype=object)
    scale_class[flagged & (~gps_not_na)] = "missing_gps"
    scale_class[flagged_zero_or_neg] = "zero_or_neg_gps"
    scale_class[flagged_positive & (~est_pos)] = "no_positive_farmer_est"
    scale_class[comparable] = "hectares_consistent"
    scale_class[in_grey] = "grey_zone"
    scale_class[gt_1e5] = "high_ratio_gt_1e5"
    scale_class[is_farmer_dissonant] = "farmer_est_dissonant"
    scale_class[is_farmer_miscode] = "farmer_unit_miscode"
    scale_class[is_gps_in_m2] = "gps_in_m2"

    exact_10000x = is_gps_in_m2 & np.isclose(ratio_vals, 10_000.0, rtol=1e-6, atol=0.0)

    cols: dict[str, object] = {}
    if wave is not None:
        cols["t"] = pd.Series(wave, index=src.index, dtype="string")
    for passthrough in ("vague", "grappe", "menage", "s16aq02", "s16aq03"):
        if passthrough in src.columns:
            cols[passthrough] = src[passthrough]
    if region_col is not None and region_col in src.columns:
        cols[region_col] = src[region_col]
    if "milieu" in src.columns and region_col != "milieu":
        cols["milieu"] = src["milieu"]
    if "grappe" in src.columns and "menage" in src.columns:
        cols["i"] = _format_ehcvm_i(src["grappe"], src["menage"])
    if "s16aq02" in src.columns and "s16aq03" in src.columns:
        cols["plot_id"] = _format_plot_id(src["s16aq02"], src["s16aq03"])

    cols.update({
        "gps_flag": gps_flag,
        "gps_raw": gps_raw,
        "est_raw": est_raw,
        "est_unit": est_unit,
        "farmer_ha": farmer_ha_s,
        "ratio": pd.Series(ratio_vals, index=src.index, dtype="float64"),
        "log10_ratio": pd.Series(log10_vals, index=src.index, dtype="float64"),
        "gps_div_1e4": pd.Series(gps_div_1e4, index=src.index, dtype="float64"),
        "div_ratio": pd.Series(div_ratio, index=src.index, dtype="float64"),
        "flagged_measured": pd.Series(flagged, index=src.index, dtype=bool),
        "unflagged_with_gps": pd.Series(unflagged_with_gps, index=src.index, dtype=bool),
        "flagged_with_reading": pd.Series(flagged_with_reading, index=src.index, dtype=bool),
        "flagged_positive": pd.Series(flagged_positive, index=src.index, dtype=bool),
        "flagged_zero_or_neg": pd.Series(flagged_zero_or_neg, index=src.index, dtype=bool),
        "flagged_gt_100ha": pd.Series(flagged_gt_100ha, index=src.index, dtype=bool),
        "flagged_clamped_gt_1000ha": pd.Series(flagged_clamped_gt_1000ha, index=src.index, dtype=bool),
        "in_m2_ratio_band": pd.Series(in_m2_band, index=src.index, dtype=bool),
        "gt_1000x_ratio": pd.Series(gt_1000x, index=src.index, dtype=bool),
        "gt_1000x_survives_clamp": pd.Series(gt_1000x_survives, index=src.index, dtype=bool),
        "in_grey_zone": pd.Series(in_grey, index=src.index, dtype=bool),
        "exact_10000x_copy": pd.Series(exact_10000x, index=src.index, dtype=bool),
        "scale_class": pd.Series(scale_class, index=src.index, dtype="string"),
    })
    rows = pd.DataFrame(cols, index=src.index)

    comp_log10 = rows.loc[comparable, "log10_ratio"]
    if len(comp_log10):
        cuts = pd.cut(
            comp_log10, bins=LOG10_RATIO_BINS, labels=LOG10_RATIO_LABELS, right=False,
        )
        bin_counts = {str(k): int(v) for k, v in cuts.value_counts(sort=False).items()}
        quantiles = {
            f"q{int(round(q * 1000)):03d}": float(comp_log10.quantile(q))
            for q in _QUANTILE_LEVELS
        }
    else:
        bin_counts = {lbl: 0 for lbl in LOG10_RATIO_LABELS}
        quantiles = {f"q{int(round(q * 1000)):03d}": float("nan") for q in _QUANTILE_LEVELS}

    main_ratios = rows.loc[comparable & (ratio_vals < ratio_low), "ratio"]
    m2_rows = rows.loc[is_gps_in_m2]
    class_counts = {
        str(k): int(v)
        for k, v in rows["scale_class"].value_counts(dropna=False).items()
    }

    summary = {
        "wave": wave,
        "n_rows": int(len(rows)),
        "n_flagged_measured": int(flagged.sum()),
        "n_unflagged_with_gps": int(unflagged_with_gps.sum()),
        "n_flagged_with_reading": int(flagged_with_reading.sum()),
        "n_flagged_null_reading": int((flagged & (~gps_not_na)).sum()),
        "n_flagged_zero_or_neg": int(flagged_zero_or_neg.sum()),
        "n_flagged_positive": int(flagged_positive.sum()),
        "n_flagged_served_measured_area": int(flagged_served_measured.sum()),
        "n_flagged_gt_100ha": int(flagged_gt_100ha.sum()),
        "n_flagged_clamped_gt_1000ha": int(flagged_clamped_gt_1000ha.sum()),
        "n_positive_with_farmer_ha": int(comparable.sum()),
        "n_positive_without_farmer_ha": int((flagged_positive & (~est_pos)).sum()),
        "n_gt_1000x_all": int(gt_1000x.sum()),
        "n_gt_1000x_survives_clamp": int(gt_1000x_survives.sum()),
        "n_gt_1000x_clamped": int(gt_1000x_clamped.sum()),
        "n_in_m2_ratio_band": int(in_m2_band.sum()),
        "n_in_m2_ratio_band_survives_clamp": int((in_m2_band & (gps_vals <= clamp_max_ha)).sum()),
        "n_in_m2_ratio_band_clamped": int((in_m2_band & (gps_vals > clamp_max_ha)).sum()),
        "n_gt_1e5_ratio": int(gt_1e5.sum()),
        "n_grey_zone": int(in_grey.sum()),
        "n_gps_in_m2": int(is_gps_in_m2.sum()),
        "n_gps_in_m2_survives_clamp": int((is_gps_in_m2 & (gps_vals <= clamp_max_ha)).sum()),
        "n_gps_in_m2_clamped": int((is_gps_in_m2 & (gps_vals > clamp_max_ha)).sum()),
        "n_gps_in_m2_gt_100ha": int((is_gps_in_m2 & (gps_vals > 100.0)).sum()),
        "n_farmer_unit_miscode": int(is_farmer_miscode.sum()),
        "n_farmer_est_dissonant": int(is_farmer_dissonant.sum()),
        "n_exact_10000x_copy": int(exact_10000x.sum()),
        "log10_ratio_bins": bin_counts,
        "log10_ratio_quantiles": quantiles,
        "scale_class_counts": class_counts,
        "main_mode_median_ratio": float(main_ratios.median()) if len(main_ratios) else float("nan"),
        "gps_in_m2_median_ratio": float(m2_rows["ratio"].median()) if len(m2_rows) else float("nan"),
        "gps_in_m2_min_gps": float(m2_rows["gps_raw"].min()) if len(m2_rows) else float("nan"),
        "gps_in_m2_max_gps": float(m2_rows["gps_raw"].max()) if len(m2_rows) else float("nan"),
    }

    by_vague = _group_breakdown(rows, ["vague"]) if "vague" in rows.columns else None
    by_farmer_unit = _group_breakdown(rows, ["est_unit"])
    by_region = (
        _group_breakdown(rows, [region_col])
        if (region_col is not None and region_col in rows.columns)
        else None
    )
    if "grappe" in rows.columns:
        g_cols = [c for c in ("vague", region_col, "grappe") if c is not None and c in rows.columns]
        g_all = _group_breakdown(rows, g_cols)
        by_grappe = g_all.loc[(g_all["n_in_m2_ratio_band"] > 0) | (g_all["n_gt_100ha"] > 0)]
    else:
        by_grappe = None

    return {
        "wave": wave,
        "rows": rows,
        "summary": summary,
        "by_vague": by_vague,
        "by_farmer_unit": by_farmer_unit,
        "by_region": by_region,
        "by_grappe": by_grappe,
    }


def audit_niger_s16a_gps_waves(
    waves: Iterable[str] = ("2018-19", "2021-22"),
    **audit_kwargs,
) -> dict[str, dict]:
    """Run :func:`audit_s16a_gps_scale_frame` on held Niger EHCVM waves.

    Reads ``s16a_me_ner{year}.dta`` and ``s00_me_ner{year}.dta`` through the
    sanctioned :func:`lsms_library.local_tools.get_dataframe` loader under
    :func:`lsms_library.paths.countries_root`.
    """
    root = countries_root() / "Niger"
    results: dict[str, dict] = {}
    for wave in waves:
        if wave not in NIGER_EHCVM_S16A_FILES:
            raise ValueError(
                f"audit_niger_s16a_gps_waves: unsupported wave {wave!r}; "
                f"expected subset of {tuple(NIGER_EHCVM_S16A_FILES)}"
            )
        s16a_rel, s00_rel = NIGER_EHCVM_S16A_FILES[wave]
        s16a_path = str(root / wave / s16a_rel)
        s00_path = str(root / wave / s00_rel)

        src = get_dataframe(s16a_path, convert_categoricals=False)
        cov_lbl = get_dataframe(s00_path, convert_categoricals=True)
        cov_num = get_dataframe(s00_path, convert_categoricals=False)

        cov = pd.DataFrame({
            "grappe": cov_num["grappe"],
            "menage": cov_num["menage"],
            "region": cov_lbl["s00q01"].astype("string"),
            "milieu": cov_lbl["s00q04"].astype("string"),
        }).drop_duplicates(subset=["grappe", "menage"])

        merged = src.merge(cov, on=["grappe", "menage"], how="left")
        results[wave] = audit_s16a_gps_scale_frame(
            merged, wave=wave, region_col="region", **audit_kwargs,
        )
    return results


def _align_audit_to_plot_features(
    plot_features: pd.DataFrame, audit_rows: pd.DataFrame,
) -> pd.DataFrame:
    """Align *audit_rows* onto *plot_features*'s ``(t, i, plot_id)`` index."""
    pf_names = list(plot_features.index.names)
    key_cols = [c for c in ("t", "i", "plot_id") if c in pf_names]
    if len(key_cols) < 2:
        raise ValueError(
            "simulate_niger_area_yield_policies: plot_features must be indexed "
            f"by at least ('i', 'plot_id'), got {pf_names}"
        )
    if list(audit_rows.index.names) == pf_names:
        aligned = audit_rows.reindex(plot_features.index)
    else:
        missing = [c for c in key_cols if c not in audit_rows.columns]
        if missing:
            raise KeyError(
                f"simulate_niger_area_yield_policies: audit_rows missing key column(s) {missing}"
            )
        keyed = audit_rows.set_index(key_cols)
        if not keyed.index.is_unique:
            raise ValueError("simulate_niger_area_yield_policies: audit_rows keys are not unique")
        if key_cols == pf_names:
            aligned = keyed.reindex(plot_features.index)
        else:
            pf_keys = pd.MultiIndex.from_arrays(
                [plot_features.index.get_level_values(k) for k in key_cols],
                names=key_cols,
            )
            aligned = keyed.reindex(pf_keys)
            aligned.index = plot_features.index
    return aligned


def _count_series_diffs(old: pd.Series, new: pd.Series) -> int:
    old_f = pd.to_numeric(old, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
    new_f = pd.to_numeric(new, errors="coerce").to_numpy(dtype="float64", na_value=np.nan)
    both_na = np.isnan(old_f) & np.isnan(new_f)
    both_val = (~np.isnan(old_f)) & (~np.isnan(new_f))
    equal = both_na | (both_val & np.isclose(old_f, new_f, rtol=1e-9, atol=1e-12))
    return int((~equal).sum())


def simulate_niger_area_yield_policies(
    plot_features: pd.DataFrame,
    crop_production: pd.DataFrame,
    audit_rows: pd.DataFrame,
    *,
    clamp_max_ha: float = DEFAULT_CLAMP_MAX_HA,
    price_implied: bool = False,
) -> dict:
    """Compare candidate GH #2282 Tier-C policies on ``Area``, ``MeasuredArea``, and ``yield_kg``.

    Pure-DataFrame comparison; does NOT mutate *plot_features*, *crop_production*,
    or *audit_rows*.

    Policies evaluated
    ------------------
    ``native`` (Option c)
        Current served ``Area`` and ``MeasuredArea`` untouched.
    ``divide_verified_m2`` (Option a — recommended)
        Divide ``scale_class == 'gps_in_m2'`` readings by ``10,000`` on both
        ``Area`` and ``MeasuredArea`` (after applying the ``(0, clamp_max_ha]``
        clamp, recovering the GH #327-clamped ``> 1,000`` m^2 rows).
    ``divide_ratio_only`` (Option a without mechanism guard — cautionary)
        Divide all ``in_m2_ratio_band`` rows by ``10,000``, showing the damage
        caused by misclassifying ``farmer_unit_miscode`` and
        ``farmer_est_dissonant`` rows.
    ``withhold_m2_fallback_est`` (Option b1)
        Set ``MeasuredArea`` to NA on ``scale_class == 'gps_in_m2'`` rows and
        fall back to clamped ``farmer_ha`` on ``Area``.
    ``withhold_m2_to_na`` (Option b2)
        Set both ``MeasuredArea`` and ``Area`` to NA on
        ``scale_class == 'gps_in_m2'`` rows.
    """
    aligned = _align_audit_to_plot_features(plot_features, audit_rows)

    pf_base = plot_features.copy()
    cp_base = crop_production.copy()
    if "country" not in pf_base.attrs:
        pf_base.attrs["country"] = "Niger"
    if "country" not in cp_base.attrs:
        cp_base.attrs["country"] = "Niger"

    base_area = pd.to_numeric(pf_base["Area"], errors="coerce").astype("float64")
    base_meas = pd.to_numeric(pf_base["MeasuredArea"], errors="coerce").astype("float64")

    gps_raw = pd.to_numeric(aligned["gps_raw"], errors="coerce").astype("float64")
    farmer_ha = pd.to_numeric(aligned["farmer_ha"], errors="coerce").astype("float64")

    def _clamp(s: pd.Series) -> pd.Series:
        return s.where((s > 0.0) & (s <= clamp_max_ha), np.nan)

    scaled_gps = _clamp(gps_raw / 10_000.0)
    clamped_est = _clamp(farmer_ha)

    m_verified = (aligned["scale_class"] == "gps_in_m2").fillna(False).to_numpy(dtype=bool)
    m_ratio_all = aligned["in_m2_ratio_band"].fillna(False).to_numpy(dtype=bool)

    candidates: dict[str, tuple[pd.Series, pd.Series]] = {
        "native": (base_area, base_meas),
        "divide_verified_m2": (
            base_area.where(~m_verified, scaled_gps),
            base_meas.where(~m_verified, scaled_gps),
        ),
        "divide_ratio_only": (
            base_area.where(~m_ratio_all, scaled_gps),
            base_meas.where(~m_ratio_all, scaled_gps),
        ),
        "withhold_m2_fallback_est": (
            base_area.where(~m_verified, clamped_est),
            base_meas.where(~m_verified, np.nan),
        ),
        "withhold_m2_to_na": (
            base_area.where(~m_verified, np.nan),
            base_meas.where(~m_verified, np.nan),
        ),
    }

    records = []
    for name, (cand_area, cand_meas) in candidates.items():
        pf_mod = pf_base.copy()
        pf_mod["Area"] = cand_area
        pf_mod["MeasuredArea"] = cand_meas
        pf_mod.attrs = dict(pf_base.attrs)

        yk = yield_kg(cp_base, pf_mod, price_implied=price_implied)
        y_vals = pd.to_numeric(yk["Yield_kg"], errors="coerce").dropna() if len(yk) else pd.Series(dtype="float64")
        a_vals = cand_area.dropna()
        m_vals = cand_meas.dropna()

        records.append({
            "policy": name,
            "area_n": int(len(a_vals)),
            "area_median": float(a_vals.median()) if len(a_vals) else float("nan"),
            "area_mean": float(a_vals.mean()) if len(a_vals) else float("nan"),
            "area_max": float(a_vals.max()) if len(a_vals) else float("nan"),
            "area_sum": float(a_vals.sum()) if len(a_vals) else 0.0,
            "measured_n": int(len(m_vals)),
            "measured_median": float(m_vals.median()) if len(m_vals) else float("nan"),
            "measured_max": float(m_vals.max()) if len(m_vals) else float("nan"),
            "changed_area_rows": _count_series_diffs(base_area, cand_area),
            "changed_measured_rows": _count_series_diffs(base_meas, cand_meas),
            "yield_rows": int(len(y_vals)),
            "yield_min": float(y_vals.min()) if len(y_vals) else float("nan"),
            "yield_median": float(y_vals.median()) if len(y_vals) else float("nan"),
            "yield_max": float(y_vals.max()) if len(y_vals) else float("nan"),
        })

    policies_df = pd.DataFrame(records).set_index("policy")

    # Per-parcel yield validation table for high-ratio / grey-zone rows carrying Harvest_kg
    hk = harvest_kg(cp_base, price_implied=price_implied).reset_index()
    join_keys = [c for c in ("t", "i", "plot_id") if c in hk.columns and c in pf_base.index.names]
    plot_hk = hk.groupby(join_keys, as_index=False)["Harvest_kg"].sum()

    interesting = aligned.loc[
        aligned["in_m2_ratio_band"].fillna(False) | aligned["in_grey_zone"].fillna(False)
    ].copy()
    interesting_reset = interesting.reset_index()
    detail = interesting_reset.merge(plot_hk, on=join_keys, how="inner")
    if len(detail):
        detail["yield_raw_gps"] = detail["Harvest_kg"] / detail["gps_raw"]
        detail["yield_gps_div_1e4"] = detail["Harvest_kg"] / detail["gps_div_1e4"]
        detail["yield_farmer_ha"] = detail["Harvest_kg"] / detail["farmer_ha"]
        keep_cols = [
            c for c in (
                "t", "i", "plot_id", "vague", "grappe", "menage", "region",
                "scale_class", "gps_raw", "est_raw", "est_unit", "farmer_ha",
                "ratio", "Harvest_kg", "yield_raw_gps", "yield_gps_div_1e4",
                "yield_farmer_ha",
            )
            if c in detail.columns
        ]
        detail = detail.loc[:, keep_cols].sort_values(
            ["scale_class", "gps_raw"], ascending=[True, False],
        ).reset_index(drop=True)
    else:
        detail = pd.DataFrame(
            columns=[
                "t", "i", "plot_id", "scale_class", "gps_raw", "farmer_ha",
                "ratio", "Harvest_kg", "yield_raw_gps", "yield_gps_div_1e4",
                "yield_farmer_ha",
            ]
        )

    return {"policies": policies_df, "parcel_yields": detail}


__all__ = [
    "NIGER_EHCVM_S16A_FILES",
    "DEFAULT_RATIO_LOW",
    "DEFAULT_RATIO_HIGH",
    "DEFAULT_GREY_LOW",
    "DEFAULT_CLAMP_MAX_HA",
    "DEFAULT_MIN_M2_GPS_READING",
    "DEFAULT_MAX_FARMER_MISCODE_RAW_M2",
    "LOG10_RATIO_BINS",
    "LOG10_RATIO_LABELS",
    "audit_s16a_gps_scale_frame",
    "audit_niger_s16a_gps_waves",
    "simulate_niger_area_yield_policies",
]
