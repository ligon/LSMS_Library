"""Read-only audit of Malawi Module C self-reported plot area units (GH #1977).

Measures Malawi ``plot_features`` farmer-estimated plot areas (``ag_c04a``) and
unit codes (``ag_c04b``: 1=Acre, 2=Hectare, 3=Square Meters, 4=Other) against
GPS-measured areas (``ag_c04c``, acres) across all eight Module C wave/component
files covering the five built IHS/IHPS waves (2010-11, 2013-14, 2016-17 CS &
Panel, 2019-20 CS & Panel, 2024-25 CS & Panel).

Intentionally UNIMPORTED by runtime builders (``lsms_library/__init__.py``,
``country.py``, ``transformations.py``, ``malawi.py``, and wave scripts) so
importing or calling this module moves zero Malawi cache hashes and mutates no
served ``plot_features`` values (GH #1977 Tier-C pre-ruling audit; ledger
``.coder/ledger/1977-malawi-plot-area-units.md``).

Privacy: summary functions return aggregate counts, quantiles, and anonymized
rankings only — never household IDs or enumerator IDs.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd

from lsms_library.countries.Malawi._ import malawi as _mw
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


ACRES_TO_HECTARES: float = _mw.ACRES_TO_HECTARES  # 0.404686
ACRES_TO_SQUARE_METERS: float = 4046.8564224
MAX_GPS_ACRES: float = 2500.0
MAX_EST_HECTARES: float = 1000.0

TYPICAL_ACRE_FRACTIONS: tuple[float, ...] = (0.25, 0.5, 0.75, 1.0, 1.5, 2.0)

WAVES: tuple[str, ...] = ("2010-11", "2013-14", "2016-17", "2019-20", "2024-25")


@dataclass(frozen=True)
class ModuleCSource:
    """Descriptor for one Malawi Module C file and its paired HH cover."""

    wave: str
    component: str
    c_relpath: str
    id_col: str
    hh_cover_relpath: str
    district_col: str
    ea_col: str
    enum_col: str
    i_prefix: str

    @property
    def file_label(self) -> str:
        return f"{self.wave} {self.component}"


MODULE_C_SOURCES: tuple[ModuleCSource, ...] = (
    ModuleCSource(
        wave="2010-11",
        component="Full",
        c_relpath="Full_Sample/Agriculture/ag_mod_c.dta",
        id_col="case_id",
        hh_cover_relpath="Full_Sample/Household/hh_mod_a_filt.dta",
        district_col="hh_a01",
        ea_col="ea_id",
        enum_col="hh_a22_1",
        i_prefix="",
    ),
    ModuleCSource(
        wave="2013-14",
        component="Panel",
        c_relpath="AG_MOD_C_13.dta",
        id_col="y2_hhid",
        hh_cover_relpath="HH_MOD_A_FILT_13.dta",
        district_col="district",
        ea_col="ea_id",
        enum_col="hh_a21",
        i_prefix="",
    ),
    ModuleCSource(
        wave="2016-17",
        component="CS",
        c_relpath="Cross_Sectional/ag_mod_c.dta",
        id_col="case_id",
        hh_cover_relpath="Cross_Sectional/hh_mod_a_filt.dta",
        district_col="district",
        ea_col="ea_id",
        enum_col="hh_a23",
        i_prefix="cs-17-",
    ),
    ModuleCSource(
        wave="2016-17",
        component="Panel",
        c_relpath="Panel/ag_mod_c_16.dta",
        id_col="y3_hhid",
        hh_cover_relpath="Panel/hh_mod_a_filt_16.dta",
        district_col="district",
        ea_col="ea_id",
        enum_col="hh_a23",
        i_prefix="",
    ),
    ModuleCSource(
        wave="2019-20",
        component="CS",
        c_relpath="Cross_Sectional/ag_mod_c.dta",
        id_col="case_id",
        hh_cover_relpath="Cross_Sectional/hh_mod_a_filt.dta",
        district_col="district",
        ea_col="ea_id",
        enum_col="hh_a23",
        i_prefix="cs-19-",
    ),
    ModuleCSource(
        wave="2019-20",
        component="Panel",
        c_relpath="Panel/ag_mod_c_19.dta",
        id_col="y4_hhid",
        hh_cover_relpath="Panel/hh_mod_a_filt_19.dta",
        district_col="district",
        ea_col="ea_id",
        enum_col="hh_a23",
        i_prefix="",
    ),
    ModuleCSource(
        wave="2024-25",
        component="CS",
        c_relpath="Cross_Sectional/ag_mod_c.dta",
        id_col="case_id",
        hh_cover_relpath="Cross_Sectional/hh_mod_a_filt.dta",
        district_col="district",
        ea_col="ea_id",
        enum_col="hh_a23",
        i_prefix="cs-24-",
    ),
    ModuleCSource(
        wave="2024-25",
        component="Panel",
        c_relpath="Panel/ag_mod_c_24.dta",
        id_col="y5_hhid",
        hh_cover_relpath="Panel/hh_mod_a_filt_24.dta",
        district_col="district",
        ea_col="ea_id",
        enum_col="hh_a23",
        i_prefix="",
    ),
)

_UNIT_GROUP_ORDER: tuple[str, ...] = (
    "acre",
    "hectare",
    "square_meters",
    "other",
    "unlabelled_zero",
    "blank_with_est",
    "blank_no_est",
    "unrecognized",
)


def _ratio_stats(ratios: pd.Series) -> dict[str, float | int]:
    """Return distribution summary for positive finite ratios."""
    vals = pd.to_numeric(ratios, errors="coerce").replace([np.inf, -np.inf], np.nan).dropna()
    n = int(len(vals))
    if n == 0:
        return {
            "n": 0,
            "median": float("nan"),
            "p10": float("nan"),
            "p25": float("nan"),
            "p75": float("nan"),
            "p90": float("nan"),
            "iqr_ratio": float("nan"),
            "n_within_2x": 0,
            "share_within_2x": float("nan"),
            "n_within_1_5x": 0,
            "share_within_1_5x": float("nan"),
        }
    p10, p25, p50, p75, p90 = vals.quantile([0.10, 0.25, 0.50, 0.75, 0.90]).tolist()
    within_2x = vals.between(0.5, 2.0)
    within_15x = vals.between(2.0 / 3.0, 1.5)
    iqr_ratio = float(p75 / p25) if p25 > 0 else float("nan")
    return {
        "n": n,
        "median": float(p50),
        "p10": float(p10),
        "p25": float(p25),
        "p75": float(p75),
        "p90": float(p90),
        "iqr_ratio": iqr_ratio,
        "n_within_2x": int(within_2x.sum()),
        "share_within_2x": float(within_2x.mean()),
        "n_within_1_5x": int(within_15x.sum()),
        "share_within_1_5x": float(within_15x.mean()),
    }


def classify_module_c_units(df: pd.DataFrame) -> pd.DataFrame:
    """Attach standardized numeric area columns and unit categories to Module C rows.

    Does not mutate ``df``. Required columns: ``ag_c04a``, ``ag_c04b``, ``ag_c04c``.
    Reuses ``malawi._plot_area_estimate`` for exact parity with served
    ``plot_features`` (including the 1,000 ha clamp and GH #1967 B blank-unit
    acre assumption).
    """
    required = {"ag_c04a", "ag_c04b", "ag_c04c"}
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"classify_module_c_units: missing required columns {sorted(missing)}")

    out = df.copy()
    est = pd.to_numeric(out["ag_c04a"], errors="coerce").astype("Float64")
    unit = pd.to_numeric(out["ag_c04b"], errors="coerce").astype("Float64")
    gps = pd.to_numeric(out["ag_c04c"], errors="coerce").astype("Float64")

    gps_usable = gps.notna() & gps.le(MAX_GPS_ACRES).fillna(False)
    gps_pos = gps.gt(0).fillna(False) & gps.le(MAX_GPS_ACRES).fillna(False)
    gps_ha = (gps * ACRES_TO_HECTARES).where(gps_usable)
    gps_m2 = (gps * ACRES_TO_SQUARE_METERS).where(gps_usable)

    est_ha_served, est_unit_label, est_blank_assumed = _mw._plot_area_estimate(
        out["ag_c04a"], out["ag_c04b"]
    )
    served_area_ha = gps_ha.fillna(est_ha_served)
    served_area_unit = (
        pd.Series("acres", index=out.index, dtype="string")
        .where(gps_ha.notna())
        .fillna(est_unit_label)
    )

    unit_group = pd.Series("unrecognized", index=out.index, dtype="string")
    unit_group = unit_group.mask(unit.eq(1).fillna(False), "acre")
    unit_group = unit_group.mask(unit.eq(2).fillna(False), "hectare")
    unit_group = unit_group.mask(unit.eq(3).fillna(False), "square_meters")
    unit_group = unit_group.mask(unit.eq(4).fillna(False), "other")
    unit_group = unit_group.mask(unit.eq(0).fillna(False), "unlabelled_zero")
    unit_group = unit_group.mask(unit.isna() & est.notna(), "blank_with_est")
    unit_group = unit_group.mask(unit.isna() & est.isna(), "blank_no_est")

    out["est"] = est
    out["unit"] = unit
    out["gps_acres"] = gps
    out["gps_usable"] = gps_usable.astype(bool)
    out["gps_pos"] = gps_pos.astype(bool)
    out["gps_ha"] = gps_ha
    out["gps_m2"] = gps_m2
    out["est_ha_served"] = est_ha_served
    out["est_unit_label"] = est_unit_label
    out["est_blank_assumed"] = est_blank_assumed.astype(bool)
    out["served_area_ha"] = served_area_ha
    out["served_area_unit"] = served_area_unit
    out["unit_group"] = unit_group
    return out


def _select_scope(df: pd.DataFrame, *, include_refresh_copies: bool) -> pd.DataFrame:
    work = classify_module_c_units(df) if "unit_group" not in df.columns else df
    if not include_refresh_copies and "is_refresh_copy" in work.columns:
        work = work.loc[~work["is_refresh_copy"].fillna(False)].copy()
    return work


def summarize_units_by_file(
    df: pd.DataFrame,
    *,
    include_refresh_copies: bool = True,
) -> pd.DataFrame:
    """Summarize unit counts, GPS coverage, and labelled est/GPS medians per file."""
    work = _select_scope(df, include_refresh_copies=include_refresh_copies)
    if "file_label" not in work.columns:
        work = work.assign(file_label="all")

    rows = []
    for fl, grp in work.groupby("file_label", sort=False):
        for ug in _UNIT_GROUP_ORDER:
            sub = grp.loc[grp["unit_group"].eq(ug)]
            if sub.empty:
                continue
            both = sub.loc[sub["est"].gt(0).fillna(False) & sub["gps_pos"]]
            no_gps_est = sub.loc[sub["est"].notna() & ~sub["gps_usable"]]
            no_gps_usable_est = sub.loc[sub["est_ha_served"].notna() & ~sub["gps_usable"]]
            gps_zero = int(sub["gps_acres"].eq(0).fillna(False).sum())
            gps_over = int(sub["gps_acres"].gt(MAX_GPS_ACRES).fillna(False).sum())

            if ug in ("acre", "blank_with_est"):
                ratio = (both["est"] * ACRES_TO_HECTARES) / both["gps_ha"]
            elif ug == "hectare":
                ratio = both["est"] / both["gps_ha"]
            elif ug == "square_meters":
                ratio = (both["est"] / 10000.0) / both["gps_ha"]
            else:
                ratio = pd.Series(dtype=float)

            rows.append({
                "file_label": fl,
                "unit_group": ug,
                "n_total": int(len(sub)),
                "n_est_pos_gps_pos": int(len(both)),
                "n_gps_zero": gps_zero,
                "n_gps_over_2500": gps_over,
                "n_no_gps_with_est": int(len(no_gps_est)),
                "n_no_gps_affects_area": int(len(no_gps_usable_est)),
                "median_est": float(both["est"].median()) if len(both) else float("nan"),
                "median_gps_acres": float(both["gps_acres"].median()) if len(both) else float("nan"),
                "median_labelled_ratio": float(ratio.median()) if len(ratio) else float("nan"),
            })
    return pd.DataFrame(rows)


def _log_log_fit(x: pd.Series, y: pd.Series) -> dict[str, float | int]:
    """OLS slope and Pearson correlation of log(y) on log(x)."""
    xv = pd.to_numeric(x, errors="coerce").to_numpy(dtype=float)
    yv = pd.to_numeric(y, errors="coerce").to_numpy(dtype=float)
    ok = np.isfinite(xv) & np.isfinite(yv) & (xv > 0) & (yv > 0)
    n = int(ok.sum())
    if n < 3:
        return {"n": n, "slope": float("nan"), "r": float("nan")}
    lx, ly = np.log(xv[ok]), np.log(yv[ok])
    if np.std(lx) == 0 or np.std(ly) == 0:
        return {"n": n, "slope": 0.0, "r": float("nan")}
    slope = float(np.polyfit(lx, ly, 1)[0])
    r = float(np.corrcoef(lx, ly)[0, 1])
    return {"n": n, "slope": slope, "r": r}


def evaluate_code3_hypotheses(
    df: pd.DataFrame,
    *,
    include_refresh_copies: bool = False,
) -> dict[str, object]:
    """Test competing physical interpretations of Code 3 (Square Meters) against GPS."""
    work = _select_scope(df, include_refresh_copies=include_refresh_copies)
    c3 = work.loc[work["unit"].eq(3).fillna(False)]
    c3_est_pos = c3.loc[c3["est"].gt(0).fillna(False)]
    c3_gps = c3.loc[c3["est"].gt(0).fillna(False) & c3["gps_pos"]]

    est_vals = c3_est_pos["est"].astype(float)
    n_est_pos = int(len(est_vals))
    if n_est_pos > 0:
        is_int = np.isclose(est_vals, np.round(est_vals), atol=1e-9)
        int_vals = np.round(est_vals[is_int]).astype(np.int64)
        n_int = int(len(int_vals))
        n_mult5 = int((int_vals % 5 == 0).sum())
        n_mult10 = int((int_vals % 10 == 0).sum())
        roots = np.round(np.sqrt(np.maximum(int_vals, 0))).astype(np.int64)
        n_perf_sq = int((roots * roots == int_vals).sum())
        n_perf_sq_gt1 = int(((roots * roots == int_vals) & (int_vals > 1)).sum())
        value_shape = {
            "n_est_pos": n_est_pos,
            "est_min": float(est_vals.min()),
            "est_median": float(est_vals.median()),
            "est_max": float(est_vals.max()),
            "n_over_500": int((est_vals > 500).sum()),
            "n_integer": n_int,
            "share_integer": float(n_int / n_est_pos),
            "n_mult_5": n_mult5,
            "share_mult_5": float(n_mult5 / n_est_pos),
            "n_mult_10": n_mult10,
            "share_mult_10": float(n_mult10 / n_est_pos),
            "n_perfect_square": n_perf_sq,
            "share_perfect_square": float(n_perf_sq / n_est_pos),
            "n_perfect_square_gt1": n_perf_sq_gt1,
            "share_perfect_square_gt1": float(n_perf_sq_gt1 / n_est_pos),
        }
    else:
        value_shape = {
            "n_est_pos": 0,
            "est_min": float("nan"),
            "est_median": float("nan"),
            "est_max": float("nan"),
            "n_over_500": 0,
            "n_integer": 0,
            "share_integer": float("nan"),
            "n_mult_5": 0,
            "share_mult_5": float("nan"),
            "n_mult_10": 0,
            "share_mult_10": float("nan"),
            "n_perfect_square": 0,
            "share_perfect_square": float("nan"),
            "n_perfect_square_gt1": 0,
            "share_perfect_square_gt1": float("nan"),
        }

    est_g = c3_gps["est"].astype(float)
    gps_m2 = c3_gps["gps_m2"].astype(float)
    gps_ac = c3_gps["gps_acres"].astype(float)
    gps_ha = c3_gps["gps_ha"].astype(float)

    hypotheses = {
        "literal_m2": _ratio_stats(est_g / gps_m2),
        "square_side_m": _ratio_stats((est_g ** 2) / gps_m2),
        "perimeter_4s": _ratio_stats(((est_g / 4.0) ** 2) / gps_m2),
        "semi_perimeter_2s": _ratio_stats(((est_g / 2.0) ** 2) / gps_m2),
        "miskeyed_acres": _ratio_stats(est_g / gps_ac),
        "miskeyed_hectares": _ratio_stats(est_g / gps_ha),
        "square_side_yd": _ratio_stats(((est_g * 0.9144) ** 2) / gps_m2),
    }

    subgroups = {}
    for name, mask in (
        ("all", pd.Series(True, index=c3_gps.index)),
        ("est_le_10", est_g.le(10.0)),
        ("est_gt_10", est_g.gt(10.0)),
    ):
        sub = c3_gps.loc[mask]
        subgroups[name] = {
            "log_log": _log_log_fit(sub["gps_m2"], sub["est"]),
            "literal_m2": _ratio_stats(sub["est"].astype(float) / sub["gps_m2"].astype(float)),
            "square_side_m": _ratio_stats(
                (sub["est"].astype(float) ** 2) / sub["gps_m2"].astype(float)
            ),
        }

    counts = {
        "n_total": int(len(c3)),
        "n_est_notna": int(c3["est"].notna().sum()),
        "n_est_pos_gps_pos": int(len(c3_gps)),
        "n_gps_zero": int(c3["gps_acres"].eq(0).fillna(False).sum()),
        "n_gps_over_2500": int(c3["gps_acres"].gt(MAX_GPS_ACRES).fillna(False).sum()),
        "n_gps_blank": int(c3["gps_acres"].isna().sum()),
        "n_no_usable_gps_with_est": int((c3["est"].notna() & ~c3["gps_usable"]).sum()),
        "n_no_usable_gps_affects_area": int(
            (c3["est_ha_served"].notna() & ~c3["gps_usable"]).sum()
        ),
        "n_nonpos_or_missing_gps": int((~c3["gps_pos"]).sum()),
    }

    return {
        "counts": counts,
        "value_shape": value_shape,
        "hypotheses": hypotheses,
        "subgroups": subgroups,
    }


def evaluate_code2_mixture(
    df: pd.DataFrame,
    *,
    include_refresh_copies: bool = False,
) -> dict[str, object]:
    """Evaluate Code 2 (Hectare) mixture structure against GPS hectares vs acres."""
    work = _select_scope(df, include_refresh_copies=include_refresh_copies)
    c2 = work.loc[work["unit"].eq(2).fillna(False)]
    c2_gps = c2.loc[c2["est"].gt(0).fillna(False) & c2["gps_pos"]]

    est_g = c2_gps["est"].astype(float)
    r_ha = est_g / c2_gps["gps_ha"].astype(float)
    r_ac = est_g / c2_gps["gps_acres"].astype(float)

    n_gps = int(len(c2_gps))
    in_ha_15 = r_ha.between(2.0 / 3.0, 1.5)
    in_ac_15 = r_ac.between(2.0 / 3.0, 1.5)
    in_ha_2 = r_ha.between(0.5, 2.0)
    in_ac_2 = r_ac.between(0.5, 2.0)
    if n_gps > 0:
        closer_ha = np.abs(np.log(r_ha)) < np.abs(np.log(r_ac))
        mixture = {
            "n_gps_pos": n_gps,
            "n_near_ha_1_5x": int(in_ha_15.sum()),
            "share_near_ha_1_5x": float(in_ha_15.mean()),
            "n_near_acres_1_5x": int(in_ac_15.sum()),
            "share_near_acres_1_5x": float(in_ac_15.mean()),
            "n_overlap_1_5x": int((in_ha_15 & in_ac_15).sum()),
            "n_near_ha_2x": int(in_ha_2.sum()),
            "share_near_ha_2x": float(in_ha_2.mean()),
            "n_near_acres_2x": int(in_ac_2.sum()),
            "share_near_acres_2x": float(in_ac_2.mean()),
            "n_overlap_2x": int((in_ha_2 & in_ac_2).sum()),
            "n_log_closer_ha": int(closer_ha.sum()),
            "share_log_closer_ha": float(closer_ha.mean()),
            "n_log_closer_acres": int((~closer_ha).sum()),
            "share_log_closer_acres": float((~closer_ha).mean()),
        }
    else:
        mixture = {
            "n_gps_pos": 0,
            "n_near_ha_1_5x": 0,
            "share_near_ha_1_5x": float("nan"),
            "n_near_acres_1_5x": 0,
            "share_near_acres_1_5x": float("nan"),
            "n_overlap_1_5x": 0,
            "n_near_ha_2x": 0,
            "share_near_ha_2x": float("nan"),
            "n_near_acres_2x": 0,
            "share_near_acres_2x": float("nan"),
            "n_overlap_2x": 0,
            "n_log_closer_ha": 0,
            "share_log_closer_ha": float("nan"),
            "n_log_closer_acres": 0,
            "share_log_closer_acres": float("nan"),
        }

    # Size-stratified mixture (also report Code 1 Acre baseline in same bins)
    c1_gps = work.loc[
        work["unit"].eq(1).fillna(False) & work["est"].gt(0).fillna(False) & work["gps_pos"]
    ]
    size_strata = {}
    for label, lo, hi in (
        ("gps_lt_1_0_ac", 0.0, 1.0),
        ("gps_1_0_to_2_5_ac", 1.0, 2.5),
        ("gps_ge_2_5_ac", 2.5, float("inf")),
    ):
        m2 = c2_gps["gps_acres"].ge(lo) & c2_gps["gps_acres"].lt(hi)
        s2 = c2_gps.loc[m2]
        m1 = c1_gps["gps_acres"].ge(lo) & c1_gps["gps_acres"].lt(hi)
        s1 = c1_gps.loc[m1]
        size_strata[label] = {
            "code2_vs_gps_ha": _ratio_stats(s2["est"].astype(float) / s2["gps_ha"].astype(float)),
            "code2_vs_gps_acres": _ratio_stats(
                s2["est"].astype(float) / s2["gps_acres"].astype(float)
            ),
            "code1_vs_gps_acres": _ratio_stats(
                s1["est"].astype(float) / s1["gps_acres"].astype(float)
            ),
        }

    c2_est = c2["est"].dropna().astype(float)
    c1_est = work.loc[work["unit"].eq(1).fillna(False), "est"].dropna().astype(float)
    frac_set = set(TYPICAL_ACRE_FRACTIONS)
    c2_in_frac = c2_est.isin(frac_set)
    c1_in_frac = c1_est.isin(frac_set)

    counts = {
        "n_total": int(len(c2)),
        "n_est_notna": int(c2["est"].notna().sum()),
        "n_est_over_1000ha": int(c2["est"].gt(MAX_EST_HECTARES).fillna(False).sum()),
        "n_est_pos_gps_pos": n_gps,
        "n_gps_zero": int(c2["gps_acres"].eq(0).fillna(False).sum()),
        "n_gps_over_2500": int(c2["gps_acres"].gt(MAX_GPS_ACRES).fillna(False).sum()),
        "n_gps_blank": int(c2["gps_acres"].isna().sum()),
        "n_no_usable_gps_with_est": int((c2["est"].notna() & ~c2["gps_usable"]).sum()),
        "n_no_usable_gps_affects_area": int(
            (c2["est_ha_served"].notna() & ~c2["gps_usable"]).sum()
        ),
    }

    return {
        "counts": counts,
        "vs_gps_ha": _ratio_stats(r_ha),
        "vs_gps_acres": _ratio_stats(r_ac),
        "mixture": mixture,
        "size_strata": size_strata,
        "acre_fraction_clustering": {
            "fractions": TYPICAL_ACRE_FRACTIONS,
            "code2_n_in_fractions": int(c2_in_frac.sum()),
            "code2_n_est": int(len(c2_est)),
            "code2_share_in_fractions": (
                float(c2_in_frac.mean()) if len(c2_est) else float("nan")
            ),
            "code1_n_in_fractions": int(c1_in_frac.sum()),
            "code1_n_est": int(len(c1_est)),
            "code1_share_in_fractions": (
                float(c1_in_frac.mean()) if len(c1_est) else float("nan")
            ),
        },
    }


def summarize_clustering(
    df: pd.DataFrame,
    unit_code: int,
    *,
    include_refresh_copies: bool = False,
    min_enumerator_gps_rows: int = 5,
) -> dict[str, object]:
    """Measure district and enumerator concentration for a given unit code (2 or 3).

    Returns aggregate concentration metrics and anonymized enumerator-consistency
    counts only (never raw enumerator or household IDs).
    """
    if unit_code not in (2, 3):
        raise ValueError(f"summarize_clustering expects unit_code in (2, 3), got {unit_code!r}")
    work = _select_scope(df, include_refresh_copies=include_refresh_copies)
    sub = work.loc[work["unit"].eq(unit_code).fillna(False)]

    # District concentration
    district_summary: dict[str, object] = {}
    if "district_name" in work.columns:
        valid_dist_all = work["district_name"].dropna().astype("string").str.strip()
        valid_dist_sub = sub["district_name"].dropna().astype("string").str.strip()
        dist_counts = valid_dist_sub.value_counts()
        n_d = int(len(valid_dist_sub))
        district_summary = {
            "n_rows_with_district": n_d,
            "n_districts_total": int(valid_dist_all.nunique()),
            "n_districts_with_code": int(len(dist_counts)),
            "top3_count": int(dist_counts.head(3).sum()),
            "top3_share": float(dist_counts.head(3).sum() / n_d) if n_d else float("nan"),
            "top5_count": int(dist_counts.head(5).sum()),
            "top5_share": float(dist_counts.head(5).sum() / n_d) if n_d else float("nan"),
            "top_districts": [
                {"district": str(d), "count": int(cnt), "share": float(cnt / n_d)}
                for d, cnt in dist_counts.head(10).items()
            ],
        }

    # Enumerator concentration (file-scoped enumerator keys avoid cross-wave ID collision)
    enum_summary: dict[str, object] = {}
    if "enum_id" in work.columns:
        fl_all = (
            work["file_label"].astype("string")
            if "file_label" in work.columns
            else pd.Series("all", index=work.index, dtype="string")
        )
        enum_key_all = (fl_all + "::" + work["enum_id"].astype("string")).where(
            work["enum_id"].notna()
        )
        work_e = work.assign(_enum_key=enum_key_all)
        sub_e = work_e.loc[work_e["unit"].eq(unit_code).fillna(False) & work_e["_enum_key"].notna()]
        all_enum_counts = work_e.loc[work_e["_enum_key"].notna()].groupby("_enum_key").size()
        sub_enum_counts = sub_e.groupby("_enum_key").size().sort_values(ascending=False)
        n_e = int(len(sub_e))
        n_ge10 = int((sub_enum_counts >= 10).sum())
        rows_ge10 = int(sub_enum_counts.loc[sub_enum_counts >= 10].sum())

        # Within-enumerator consistency among enumerators with >= min_enumerator_gps_rows GPS rows
        sub_gps = sub_e.loc[sub_e["est"].gt(0).fillna(False) & sub_e["gps_pos"]]
        heavy_stats = []
        for ek, grp in sub_gps.groupby("_enum_key", sort=False):
            if len(grp) < min_enumerator_gps_rows:
                continue
            est_g = grp["est"].astype(float)
            if unit_code == 3:
                heavy_stats.append({
                    "n_gps": int(len(grp)),
                    "med_literal_m2": float((est_g / grp["gps_m2"].astype(float)).median()),
                    "med_square_side": float(((est_g ** 2) / grp["gps_m2"].astype(float)).median()),
                })
            else:
                heavy_stats.append({
                    "n_gps": int(len(grp)),
                    "med_vs_ha": float((est_g / grp["gps_ha"].astype(float)).median()),
                    "med_vs_acres": float((est_g / grp["gps_acres"].astype(float)).median()),
                })

        consistency: dict[str, object] = {
            "min_gps_rows": int(min_enumerator_gps_rows),
            "n_enumerators": int(len(heavy_stats)),
            "n_plots": int(sum(r["n_gps"] for r in heavy_stats)),
        }
        if heavy_stats and unit_code == 3:
            hdf = pd.DataFrame(heavy_stats)
            consistency.update({
                "n_med_literal_m2_within_2x": int(hdf["med_literal_m2"].between(0.5, 2.0).sum()),
                "max_med_literal_m2": float(hdf["med_literal_m2"].max()),
                "n_med_square_side_within_2x": int(hdf["med_square_side"].between(0.5, 2.0).sum()),
                "min_med_square_side": float(hdf["med_square_side"].min()),
                "max_med_square_side": float(hdf["med_square_side"].max()),
            })
        elif heavy_stats and unit_code == 2:
            hdf = pd.DataFrame(heavy_stats)
            consistency.update({
                "n_med_vs_ha_within_1_5x": int(hdf["med_vs_ha"].between(2.0 / 3.0, 1.5).sum()),
                "n_med_vs_acres_within_1_5x": int(
                    hdf["med_vs_acres"].between(2.0 / 3.0, 1.5).sum()
                ),
            })

        enum_summary = {
            "n_rows_with_enum": n_e,
            "n_enumerators_total": int(len(all_enum_counts)),
            "n_enumerators_with_code": int(len(sub_enum_counts)),
            "share_enumerators_with_code": (
                float(len(sub_enum_counts) / len(all_enum_counts))
                if len(all_enum_counts)
                else float("nan")
            ),
            "top5_count": int(sub_enum_counts.head(5).sum()),
            "top5_share": float(sub_enum_counts.head(5).sum() / n_e) if n_e else float("nan"),
            "top10_count": int(sub_enum_counts.head(10).sum()),
            "top10_share": float(sub_enum_counts.head(10).sum() / n_e) if n_e else float("nan"),
            "top20_count": int(sub_enum_counts.head(20).sum()),
            "top20_share": float(sub_enum_counts.head(20).sum() / n_e) if n_e else float("nan"),
            "n_enumerators_ge10": n_ge10,
            "rows_enumerators_ge10": rows_ge10,
            "share_enumerators_ge10": float(rows_ge10 / n_e) if n_e else float("nan"),
            "consistency": consistency,
        }

    return {"unit_code": unit_code, "district": district_summary, "enumerator": enum_summary}


def evaluate_downstream_exposure(
    df: pd.DataFrame,
    *,
    include_refresh_copies: bool = False,
) -> dict[str, dict[str, float | int]]:
    """Quantify AreaSelfReported and Area exposure under candidate GH #1977 rulings."""
    work = _select_scope(df, include_refresh_copies=include_refresh_copies)
    est = work["est"]
    unit = work["unit"]
    gps_ha = work["gps_ha"]
    base_asr = work["est_ha_served"]
    base_area = work["served_area_ha"]

    is_c2 = unit.eq(2).fillna(False)
    is_c3 = unit.eq(3).fillna(False)

    def _pack(asr: pd.Series, area: pd.Series) -> dict[str, float | int]:
        asr_changed = int(
            (
                (asr.notna() != base_asr.notna())
                | (asr.notna() & base_asr.notna() & (asr - base_asr).abs().gt(1e-12))
            ).sum()
        )
        area_changed = int(
            (
                (area.notna() != base_area.notna())
                | (area.notna() & base_area.notna() & (area - base_area).abs().gt(1e-12))
            ).sum()
        )
        return {
            "n_asr_nonnull": int(asr.notna().sum()),
            "sum_asr_ha": float(asr.sum(min_count=0)),
            "n_asr_changed": asr_changed,
            "n_area_nonnull": int(area.notna().sum()),
            "sum_area_ha": float(area.sum(min_count=0)),
            "n_area_changed": area_changed,
        }

    # (a) Current: served as labelled
    scenarios: dict[str, dict[str, float | int]] = {
        "served_as_labelled": _pack(base_asr, base_area),
    }

    # (b) Withhold Code 3 to NA on AreaSelfReported (and Area when GPS missing)
    asr_no_c3 = base_asr.mask(is_c3, pd.NA)
    scenarios["withhold_code3"] = _pack(asr_no_c3, gps_ha.fillna(asr_no_c3))

    # (c) Withhold both Code 2 and Code 3 to NA
    asr_no_c23 = base_asr.mask(is_c2 | is_c3, pd.NA)
    scenarios["withhold_code2_and_3"] = _pack(asr_no_c23, gps_ha.fillna(asr_no_c23))

    # (d) Counterfactual derivation: Code 3 as square side (est^2 / 10000 ha, <= 1000 ha)
    c3_sq = ((est ** 2) / 10000.0).where(((est ** 2) / 10000.0).le(MAX_EST_HECTARES))
    asr_c3_sq = base_asr.mask(is_c3, c3_sq)
    scenarios["derive_code3_square_side"] = _pack(asr_c3_sq, gps_ha.fillna(asr_c3_sq))

    # (e) Counterfactual derivation: Code 2 as acres (est * 0.404686 ha, <= 1000 ha)
    c2_ac = (est * ACRES_TO_HECTARES).where((est * ACRES_TO_HECTARES).le(MAX_EST_HECTARES))
    asr_c2_ac = base_asr.mask(is_c2, c2_ac)
    scenarios["derive_code2_as_acres"] = _pack(asr_c2_ac, gps_ha.fillna(asr_c2_ac))

    return scenarios


def load_malawi_module_c(*, include_refresh_copies: bool = True) -> pd.DataFrame:
    """Load all eight Malawi Module C files joined to their HH cover metadata.

    Reuses ``malawi._crop_2024_covers`` so ``is_refresh_copy`` marks the exact
    1,306 Panel copy rows of the 815 shared 2024-25 refreshment interviews.
    Drops empty Module C stubs with null ``plot_id`` (matching
    ``malawi.plot_features_for_wave``).
    """
    root = countries_root() / "Malawi"
    xs24 = get_dataframe(
        root / "2024-25/Data/Cross_Sectional/hh_mod_a_filt.dta",
        convert_categoricals=False,
    )
    pn24 = get_dataframe(
        root / "2024-25/Data/Panel/hh_mod_a_filt_24.dta",
        convert_categoricals=False,
    )
    _, _, refresh24 = _mw._crop_2024_covers(xs24, pn24, table="plot_features")

    pieces = []
    for spec in MODULE_C_SOURCES:
        base = root / spec.wave / "Data"
        c = get_dataframe(base / spec.c_relpath, convert_categoricals=False)
        h_num = get_dataframe(base / spec.hh_cover_relpath, convert_categoricals=False)
        h_lbl = get_dataframe(base / spec.hh_cover_relpath, convert_categoricals=True)

        c_hh = c[spec.id_col].map(format_id)
        h_meta = pd.DataFrame({
            "_hh_key": h_num[spec.id_col].map(format_id),
            "district_code": h_num[spec.district_col],
            "district_name": h_lbl[spec.district_col].astype("string").str.strip(),
            "cover_ea_id": h_num[spec.ea_col].map(format_id),
            "enum_id": (
                h_num[spec.enum_col].map(format_id) if spec.enum_col in h_num.columns else pd.NA
            ),
        }).drop_duplicates("_hh_key")

        merged = c.assign(_hh_key=c_hh).merge(h_meta, on="_hh_key", how="left")
        if spec.wave in ("2010-11", "2013-14"):
            plot_id = merged["ag_c00"].map(format_id)
        else:
            plot_id = merged["gardenid"].map(format_id) + "_" + merged["plotid"].map(format_id)

        is_refresh = (spec.wave == "2024-25" and spec.component == "Panel") & merged[
            "_hh_key"
        ].isin(refresh24)

        frame = pd.DataFrame({
            "wave": spec.wave,
            "component": spec.component,
            "file_label": spec.file_label,
            "i_native": spec.i_prefix + merged["_hh_key"].astype("string"),
            "plot_id": plot_id.astype("string"),
            "is_refresh_copy": is_refresh.to_numpy(dtype=bool),
            "ag_c04a": merged["ag_c04a"],
            "ag_c04b": merged["ag_c04b"],
            "ag_c04b_oth": merged["ag_c04b_oth"] if "ag_c04b_oth" in merged.columns else pd.NA,
            "ag_c04c": merged["ag_c04c"],
            "district_code": merged["district_code"],
            "district_name": merged["district_name"],
            "cover_ea_id": merged["cover_ea_id"],
            "enum_id": merged["enum_id"],
        })
        frame = frame.loc[frame["plot_id"].notna()].copy()
        pieces.append(frame)

    combined = pd.concat(pieces, ignore_index=True)
    classified = classify_module_c_units(combined)
    if not include_refresh_copies:
        classified = classified.loc[~classified["is_refresh_copy"]].reset_index(drop=True)
    return classified


def audit_malawi_plot_area_units(*, include_refresh_copies: bool = False) -> dict[str, object]:
    """Run the full GH #1977 pre-ruling audit on held Malawi Module C files."""
    raw = load_malawi_module_c(include_refresh_copies=True)
    return {
        "include_refresh_copies": include_refresh_copies,
        "n_rows_raw_8file": int(len(raw)),
        "n_refresh_copies_omitted": int(raw["is_refresh_copy"].sum()),
        "n_rows_served_owned": int((~raw["is_refresh_copy"]).sum()),
        "by_file_raw": summarize_units_by_file(raw, include_refresh_copies=True),
        "by_file_served": summarize_units_by_file(raw, include_refresh_copies=False),
        "code3": evaluate_code3_hypotheses(raw, include_refresh_copies=include_refresh_copies),
        "code2": evaluate_code2_mixture(raw, include_refresh_copies=include_refresh_copies),
        "clustering_code3": summarize_clustering(
            raw, 3, include_refresh_copies=include_refresh_copies
        ),
        "clustering_code2": summarize_clustering(
            raw, 2, include_refresh_copies=include_refresh_copies
        ),
        "exposure": evaluate_downstream_exposure(
            raw, include_refresh_copies=include_refresh_copies
        ),
    }
