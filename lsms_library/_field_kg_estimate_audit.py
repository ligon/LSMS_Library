"""Read-only audit and counterfactual measurement for field kilogram estimates (GH #2255).

Compares recorded field-team harvest kilogram columns across Niger (``2011-12``
``as02eq07c`` / ``as03eq09c``, ``2014-15`` ``AS02EQ07C``, ``2021-22`` ``s16cq16c``,
plus ``2018-19`` derived ``tia-grain-nsu``), Mali (``2021-22`` ``s16cq16c``, plus
absence in ``2014-15`` / ``2017-18`` / ``2018-19``), and Ethiopia (``2013-14`` to
``2021-22`` section 9 ``Quantity_kg_estimate`` from ``ph_s9q05`` / ``s9q06``).

This module is strictly read-only and unimported by any runtime builder or wave
script so ``0`` cache hashes move across Niger, Mali, or Ethiopia.
"""
from __future__ import annotations

from typing import Mapping, Sequence

import numpy as np
import pandas as pd

from lsms_library.data_access import get_data_file
from lsms_library.transformations import (
    KG_FACTOR_LAYERS,
    harvest_kg,
    harvest_kg_factors,
    yield_kg,
)

#: Canonical nominal kilogram weights for explicitly mass-labelled units
#: across Niger, Mali, and Ethiopia (used for agreement diagnostics only;
#: ``harvest_kg_factors`` remains authoritative for ladder resolution).
SIZED_UNIT_NOMINAL_KG: dict[str, float] = {
    "Kg": 1.0,
    "Gram": 0.001,
    "Gramme": 0.001,
    "Quintal": 100.0,
    "Tonne": 1000.0,
    "Ton": 1000.0,
    "Sac de 100 kg": 100.0,
    "Sac (100 Kg)": 100.0,
    "Sac de 100kg": 100.0,
    "Sac de 50 kg": 50.0,
    "Sac (50 Kg)": 50.0,
    "Sac de 50kg": 50.0,
    "Sac (25 Kg)": 25.0,
    "Sac de 25 kg": 25.0,
}

#: Held raw Stata files and harvest / kilogram variables audited for GH #2255.
STATA_KG_LABEL_SPECS: tuple[tuple[str, str, str, tuple[str, ...]], ...] = (
    ("Niger", "2011-12", "NER_2011_ECVMA_v01_M_Stata8/ecvmaas2e_p2.dta",
     ("as02eq07a", "as02eq07b", "as02eq07c")),
    ("Niger", "2011-12", "NER_2011_ECVMA_v01_M_Stata8/ecvmaas3e_p1.dta",
     ("as03eq06", "as03eq09a", "as03eq09b", "as03eq09c")),
    ("Niger", "2014-15", "NER_2014_ECVMA-II_v02_M_STATA8/ECVMA2_AS2E1P2.dta",
     ("AS02EQ07A", "AS02EQ07B", "AS02EQ07C")),
    ("Niger", "2018-19", "s16c_me_ner2018.dta",
     ("s16cq12a", "s16cq12b", "s16cq12c", "s16cq16c")),
    ("Niger", "2021-22", "s16c_me_ner2021.dta",
     ("s16cq16a", "s16cq16b", "s16cq16c", "s16cq16d")),
    ("Mali", "2014-15", "EACIS3A_p2.dta",
     ("s3aq08a", "s3aq08b", "s3aq08c")),
    ("Mali", "2014-15", "EACIS3B_p2.dta",
     ("s3bq09", "s3bq10a", "s3bq10b", "s3bq10c")),
    ("Mali", "2017-18", "eaci17_s7fp2.dta",
     ("s7fq13a", "s7fq13b", "s7fq13c", "s7fq13d")),
    ("Mali", "2017-18", "eaci17_s11fp1.dta",
     ("s11fq10", "s11fq11a", "s11fq11b", "s11fq11c")),
    ("Mali", "2018-19", "s16c_me_mli2018.dta",
     ("s16cq12a", "s16cq12b", "s16cq12c", "s16cq16c")),
    ("Mali", "2021-22", "s16c_me_mli2021.dta",
     ("s16cq16a", "s16cq16b", "s16cq16c", "s16cq16d")),
    ("Mali", "2021-22", "s16d_me_mli2021.dta",
     ("s16dq02c", "s16dq05a", "s16dq05b", "s16dq05c", "s16dq05d")),
    ("Ethiopia", "2011-12", "sect9_ph_w1.dta",
     ("ph_s9q12_a", "ph_s9q12_b")),
    ("Ethiopia", "2013-14", "sect9_ph_w2.dta",
     ("ph_s9q04_a", "ph_s9q04_b", "ph_s9q04_b_cf", "ph_s9q05")),
    ("Ethiopia", "2015-16", "sect9_ph_w3.dta",
     ("ph_s9q04_a", "ph_s9q04_b", "ph_s9q05")),
    ("Ethiopia", "2018-19", "sect9_ph_w4.dta",
     ("s9q05a", "s9q05b", "s9q06")),
    ("Ethiopia", "2021-22", "sect9_ph_w5.dta",
     ("s9q05a", "s9q05b", "s9q06")),
)


def _axis_series(df: pd.DataFrame, candidates: Sequence[str]) -> pd.Series:
    for name in candidates:
        if name in df.columns:
            return df[name].astype("string")
        if name in df.index.names:
            return pd.Series(df.index.get_level_values(name), index=df.index, dtype="string")
    raise KeyError(f"None of {candidates!r} found in columns or index")


def _detect_kg_column(df: pd.DataFrame, kg_column: str | None) -> str | None:
    if kg_column is not None:
        if kg_column not in df.columns:
            raise KeyError(f"Column {kg_column!r} not in crop_production")
        return kg_column
    for candidate in ("Quantity_kg", "Quantity_kg_estimate"):
        if candidate in df.columns:
            return candidate
    return None


def _row_harvest_mass(cp: pd.DataFrame, factors: pd.DataFrame) -> pd.Series:
    qty = pd.to_numeric(cp["Quantity"], errors="coerce").astype("float64").to_numpy()
    kpu = pd.to_numeric(factors["kg_per_unit"], errors="coerce").astype("float64").to_numpy()
    src = factors["KgFactorSource"].astype("string").to_numpy()
    if "Quantity_kg" in cp.columns:
        qkg = pd.to_numeric(cp["Quantity_kg"], errors="coerce").astype("float64").to_numpy()
    else:
        qkg = np.full(len(cp), np.nan, dtype="float64")
    mass = np.where(src == "survey_kg", qkg, qty * kpu)
    out = pd.Series(mass, index=cp.index, dtype="float64")
    return out.where(out > 0)


def _yield_value_col(yk: pd.DataFrame) -> str | None:
    for name in ("Yield_kg", "yield_kg", "Yield_kg_per_ha"):
        if name in yk.columns:
            return name
    return str(yk.columns[0]) if len(yk.columns) else None


def extract_stata_kg_labels(
    countries: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Return verbatim Stata variable labels for the audited raw ``.dta`` files.

    Reads only the Stata file headers via :func:`lsms_library.data_access.get_data_file`
    and :class:`pandas.io.stata.StataReader` (no network/DVC CLI calls).
    """
    keep = set(countries) if countries is not None else None
    rows: list[dict[str, str]] = []
    for country, wave, rel_path, variables in STATA_KG_LABEL_SPECS:
        if keep is not None and country not in keep:
            continue
        path = get_data_file(f"{country}/{wave}/Data/{rel_path}")
        with pd.io.stata.StataReader(str(path)) as reader:
            vlabels = reader.variable_labels()
        for var in variables:
            rows.append({
                "country": country,
                "wave": wave,
                "file": rel_path,
                "variable": var,
                "label": vlabels.get(var, ""),
            })
    return pd.DataFrame(rows)


def wave_harvest_kg_summary(
    crop_production: pd.DataFrame,
    plot_features: pd.DataFrame | None = None,
    *,
    shipped_factors: pd.DataFrame | None = None,
    price_implied: bool = False,
    kg_column: str | None = None,
    yield_on: str = "plot",
) -> pd.DataFrame:
    """Compute per-wave ``crop_production``, ``harvest_kg``, and ``yield_kg`` metrics.

    Returns one row per wave ``t`` with:
    - ``cp_rows``, ``qty_pos_rows``, ``kg_col_name``, ``kg_col_notna_rows``,
      ``kg_col_pos_rows``, ``kg_col_zero_rows``, ``kg_col_sum``
    - ``harvest_kg_rows`` (plot-crop rows), ``harvest_kg_total``, ``harvest_kg_median``
    - ``input_resolved_rows`` (``KgFactorSource != 'none'``), ``input_pos_mass_rows``
    - Per-rung row counts (``rung_rows_<layer>``) and mass (``rung_mass_<layer>``)
      for every layer in :data:`KG_FACTOR_LAYERS`
    - ``survey_kg_row_share_all``, ``survey_kg_row_share_resolved``,
      ``survey_kg_mass_share``
    - ``yield_kg_rows``, ``yield_kg_median`` (when ``plot_features`` is given)
    """
    cp = crop_production
    t_vals = _axis_series(cp, ("t",))
    qty = pd.to_numeric(cp["Quantity"], errors="coerce").astype("float64")
    kcol = _detect_kg_column(cp, kg_column)
    kvals = (
        pd.to_numeric(cp[kcol], errors="coerce").astype("float64")
        if kcol is not None
        else pd.Series(np.nan, index=cp.index, dtype="float64")
    )

    factors = harvest_kg_factors(
        cp, shipped_factors=shipped_factors, price_implied=price_implied
    )
    hk = harvest_kg(
        cp, shipped_factors=shipped_factors, price_implied=price_implied
    )
    yk = (
        yield_kg(
            cp,
            plot_features,
            on=yield_on,
            shipped_factors=shipped_factors,
            price_implied=price_implied,
        )
        if plot_features is not None
        else None
    )
    ycol = _yield_value_col(yk) if yk is not None else None

    src = factors["KgFactorSource"].astype("string")
    rmass = _row_harvest_mass(cp, factors)
    hk_waves = (
        set(hk.index.get_level_values("t").astype(str))
        if len(hk) and "t" in hk.index.names
        else set()
    )
    yk_waves = (
        set(yk.index.get_level_values("t").astype(str))
        if yk is not None and len(yk) and "t" in yk.index.names
        else set()
    )

    records: list[dict[str, object]] = []
    for wave in sorted(t_vals.dropna().unique().tolist()):
        m = (t_vals == wave).to_numpy(dtype=bool)
        q_w = qty.loc[m]
        k_w = kvals.loc[m]
        s_w = src.loc[m]
        rm_w = rmass.loc[m]

        hk_w = hk.xs(wave, level="t") if wave in hk_waves else pd.DataFrame(columns=["Harvest_kg"])
        tot_hk = float(hk_w["Harvest_kg"].sum()) if len(hk_w) else 0.0
        med_hk = float(hk_w["Harvest_kg"].median()) if len(hk_w) else float("nan")

        if yk is not None and wave in yk_waves and ycol is not None:
            yk_w = yk.xs(wave, level="t")
            yk_rows = int(len(yk_w))
            yk_med = float(yk_w[ycol].median()) if yk_rows else float("nan")
        else:
            yk_rows = 0
            yk_med = float("nan")

        n_all = int(m.sum())
        n_res = int((s_w != "none").sum())
        n_pos_mass = int(rm_w.notna().sum())
        sv_rows = int((s_w == "survey_kg").sum())
        sv_mass = float(rm_w[s_w == "survey_kg"].sum())

        row: dict[str, object] = {
            "wave": wave,
            "cp_rows": n_all,
            "qty_pos_rows": int((q_w > 0).sum()),
            "kg_col_name": kcol or "",
            "kg_col_notna_rows": int(k_w.notna().sum()),
            "kg_col_pos_rows": int((k_w > 0).sum()),
            "kg_col_zero_rows": int((k_w == 0).sum()),
            "kg_col_sum": float(k_w.sum()) if k_w.notna().any() else 0.0,
            "harvest_kg_rows": int(len(hk_w)),
            "harvest_kg_total": tot_hk,
            "harvest_kg_median": med_hk,
            "input_resolved_rows": n_res,
            "input_pos_mass_rows": n_pos_mass,
            "survey_kg_row_share_all": sv_rows / n_all if n_all else 0.0,
            "survey_kg_row_share_resolved": sv_rows / n_res if n_res else 0.0,
            "survey_kg_mass_share": sv_mass / tot_hk if tot_hk > 0 else 0.0,
            "yield_kg_rows": yk_rows,
            "yield_kg_median": yk_med,
        }
        for layer in KG_FACTOR_LAYERS:
            ml = s_w == layer
            row[f"rung_rows_{layer}"] = int(ml.sum())
            row[f"rung_mass_{layer}"] = float(rm_w[ml].sum())
        records.append(row)
    return pd.DataFrame(records).set_index("wave")


def instrument_agreement_summary(
    crop_production: pd.DataFrame,
    *,
    kg_column: str | None = None,
    waves: Sequence[str] | None = None,
    min_cell_rows: int = 5,
    min_unit_rows: int = 10,
    split_farm_level_waves: Sequence[str] = (),
) -> dict[str, pd.DataFrame]:
    """Measure agreement on ``u == 'Kg'`` & sized units and implied-weight consistency.

    Returns a dict with three DataFrames:
    - ``kg_unit``: per-wave agreement on ``u == 'Kg'`` (both ``Quantity > 0`` and
      ``kg_column > 0``): exact ``ratio == 1.0``, within 10%, > 2x apart, off-label
      (< 0.1x or > 10x), net/abs kg delta.
    - ``sized_units``: per-(wave, unit) agreement against nominal weight for mass-labelled
      non-Kg containers (e.g. ``Sac de 100 kg``, ``Sac de 50 kg``, ``Quintal``, ``Gram``).
    - ``container_consistency``: per-wave summary of implied container weights
      ``kg / Quantity`` across non-Kg ``(crop, u)`` cells with ``>= min_cell_rows`` rows,
      plus ``per_unit`` (top non-Kg units with ``>= min_unit_rows`` rows).
    """
    cp = crop_production
    kcol = _detect_kg_column(cp, kg_column)
    if kcol is None:
        raise KeyError("crop_production has neither 'Quantity_kg' nor 'Quantity_kg_estimate'")

    t_vals = _axis_series(cp, ("t",))
    u_vals = _axis_series(cp, ("u",))
    j_vals = _axis_series(cp, ("j", "crop"))
    p_vals = _axis_series(cp, ("plot_id", "plot"))
    q_vals = pd.to_numeric(cp["Quantity"], errors="coerce").astype("float64")
    k_vals = pd.to_numeric(cp[kcol], errors="coerce").astype("float64")

    target_waves = (
        list(waves) if waves is not None else sorted(t_vals.dropna().unique().tolist())
    )
    split_set = set(split_farm_level_waves)

    kg_rows: list[dict[str, object]] = []
    sized_rows: list[dict[str, object]] = []
    cons_rows: list[dict[str, object]] = []
    unit_rows: list[dict[str, object]] = []

    for wave in target_waves:
        slices: list[tuple[str, np.ndarray]] = [(wave, (t_vals == wave).to_numpy(dtype=bool))]
        if wave in split_set:
            slices.append((
                f"{wave} (plot)",
                ((t_vals == wave) & (p_vals != "Farm-level")).to_numpy(dtype=bool),
            ))
            slices.append((
                f"{wave} (Farm-level)",
                ((t_vals == wave) & (p_vals == "Farm-level")).to_numpy(dtype=bool),
            ))

        for label, m in slices:
            q = q_vals.loc[m]
            k = k_vals.loc[m]
            u = u_vals.loc[m]
            j = j_vals.loc[m]
            both = (q > 0) & (k > 0)

            m_kg = both & (u == "Kg")
            n_kg = int(m_kg.sum())
            if n_kg:
                r = k[m_kg] / q[m_kg]
                eq1 = int(np.isclose(r, 1.0, rtol=1e-9, atol=1e-9).sum())
                w10 = int(((r >= 0.9) & (r <= 1.1)).sum())
                gt2 = int(((r < 0.5) | (r > 2.0)).sum())
                off10 = int(((r < 0.1) | (r > 10.0)).sum())
                sum_q = float(q[m_kg].sum())
                sum_k = float(k[m_kg].sum())
                net_d = float((k[m_kg] - q[m_kg]).sum())
                abs_d = float((k[m_kg] - q[m_kg]).abs().sum())
                rmin, rmed, rmax = float(r.min()), float(r.median()), float(r.max())
            else:
                eq1 = w10 = gt2 = off10 = 0
                sum_q = sum_k = net_d = abs_d = 0.0
                rmin = rmed = rmax = float("nan")
            kg_rows.append({
                "slice": label,
                "both_pos_rows": int(both.sum()),
                "kg_pos_only_rows": int(((k > 0) & ~(q > 0)).sum()),
                "kg_zero_on_qty_pos": int(((k == 0) & (q > 0)).sum()),
                "kg_unit_rows": n_kg,
                "exact_eq_1": eq1,
                "exact_eq_1_share": eq1 / n_kg if n_kg else float("nan"),
                "within_10pct": w10,
                "gt_2x_apart": gt2,
                "gt_2x_share": gt2 / n_kg if n_kg else float("nan"),
                "off_0p1_to_10x": off10,
                "sum_quantity": sum_q,
                "sum_kg_col": sum_k,
                "net_delta_kg": net_d,
                "abs_delta_kg": abs_d,
                "ratio_min": rmin,
                "ratio_median": rmed,
                "ratio_max": rmax,
            })

            for uname, nominal in SIZED_UNIT_NOMINAL_KG.items():
                if uname == "Kg":
                    continue
                mu = both & (u == uname)
                n_u = int(mu.sum())
                if not n_u:
                    continue
                r = (k[mu] / q[mu]) / nominal
                eq = int(np.isclose(r, 1.0, rtol=1e-6).sum())
                w10 = int(((r >= 0.9) & (r <= 1.1)).sum())
                gt2 = int(((r < 0.5) | (r > 2.0)).sum())
                off10 = int(((r < 0.1) | (r > 10.0)).sum())
                sized_rows.append({
                    "slice": label,
                    "u": uname,
                    "nominal_kg": nominal,
                    "rows": n_u,
                    "exact_nominal": eq,
                    "exact_nominal_share": eq / n_u,
                    "within_10pct": w10,
                    "gt_2x_apart": gt2,
                    "gt_2x_share": gt2 / n_u,
                    "off_0p1_to_10x": off10,
                    "sum_nominal_kg": float((q[mu] * nominal).sum()),
                    "sum_kg_col": float(k[mu].sum()),
                })

            m_nonkg = both & (u != "Kg")
            if m_nonkg.any():
                tmp = pd.DataFrame({
                    "u": u[m_nonkg].to_numpy(),
                    "j": j[m_nonkg].to_numpy(),
                    "q": q[m_nonkg].to_numpy(),
                    "k": k[m_nonkg].to_numpy(),
                })
                tmp["implied"] = np.round(tmp["k"] / tmp["q"], 4)
                for u_name, grp in tmp.groupby("u"):
                    if len(grp) < min_unit_rows:
                        continue
                    vc = grp["implied"].value_counts()
                    p10, p25, med, p75, p90 = np.percentile(
                        grp["implied"], [10, 25, 50, 75, 90]
                    )
                    unit_rows.append({
                        "slice": label,
                        "u": str(u_name),
                        "rows": int(len(grp)),
                        "total_kg": float(grp["k"].sum()),
                        "median_kg_per_unit": float(med),
                        "mode_kg_per_unit": float(vc.index[0]),
                        "mode_share": int(vc.iloc[0]) / len(grp),
                        "p10": float(p10),
                        "p90": float(p90),
                        "iqr_over_median": float((p75 - p25) / med) if med > 0 else float("nan"),
                    })

                cells = []
                for (_, _), grp in tmp.groupby(["j", "u"]):
                    if len(grp) < min_cell_rows:
                        continue
                    vc = grp["implied"].value_counts()
                    p25, med, p75 = np.percentile(grp["implied"], [25, 50, 75])
                    cells.append({
                        "n": int(len(grp)),
                        "nunique": int(grp["implied"].nunique()),
                        "mode_share": int(vc.iloc[0]) / len(grp),
                        "iqr_over_median": float((p75 - p25) / med) if med > 0 else float("nan"),
                    })
                if cells:
                    cdf = pd.DataFrame(cells)
                    cons_rows.append({
                        "slice": label,
                        "cells_ge_min": int(len(cdf)),
                        "rows_in_cells": int(cdf["n"].sum()),
                        "exact_constant_cells": int((cdf["nunique"] == 1).sum()),
                        "exact_constant_share": float((cdf["nunique"] == 1).mean()),
                        "mode_ge_80pct_cells": int((cdf["mode_share"] >= 0.8).sum()),
                        "mode_ge_80pct_share": float((cdf["mode_share"] >= 0.8).mean()),
                        "mode_ge_50pct_cells": int((cdf["mode_share"] >= 0.5).sum()),
                        "mode_ge_50pct_share": float((cdf["mode_share"] >= 0.5).mean()),
                        "median_mode_share": float(cdf["mode_share"].median()),
                        "median_iqr_over_median": float(cdf["iqr_over_median"].median()),
                    })

    return {
        "kg_unit": pd.DataFrame(kg_rows).set_index("slice") if kg_rows else pd.DataFrame(),
        "sized_units": pd.DataFrame(sized_rows),
        "container_consistency": (
            pd.DataFrame(cons_rows).set_index("slice") if cons_rows else pd.DataFrame()
        ),
        "per_unit": pd.DataFrame(unit_rows),
    }


def counterfactual_move_to_estimate(
    crop_production: pd.DataFrame,
    waves: Sequence[str],
    *,
    plot_features: pd.DataFrame | None = None,
    source_col: str = "Quantity_kg",
    target_col: str = "Quantity_kg_estimate",
    shipped_factors: pd.DataFrame | None = None,
    price_implied: bool = False,
    yield_on: str = "plot",
) -> dict[str, pd.DataFrame]:
    """Simulate moving ``source_col`` to ``target_col`` on *waves* without mutating inputs.

    Preserves ``crop_production.attrs`` (including ``unit_kg`` and ``country``) so
    fallthrough to ``reported``, ``shipped``, ``survey_median``, ``metric``
    (declared + label-parsed), ``inferred``, opt-in ``price_implied``, or ``none``
    matches what the production ladder would produce if those waves no longer
    populated ``Quantity_kg``.

    Returns a dict with:
    - ``per_wave``: before/after ``harvest_kg`` rows, total kg, median kg, deltas,
      and (when ``plot_features`` is passed) before/after ``yield_kg`` rows & median.
    - ``transitions``: rows originally on ``survey_kg`` broken down by
      ``(wave, after_source, u)`` with ``rows``, ``mass_before``, ``mass_after``,
      and ``mass_delta``.
    - ``by_rung``: before/after ``KgFactorSource`` row counts and mass per wave.
    """
    if source_col not in crop_production.columns:
        raise KeyError(f"Column {source_col!r} not in crop_production")
    target_waves = list(waves)

    cp_cf = crop_production.copy(deep=True)
    cp_cf.attrs = dict(crop_production.attrs)
    t_vals = _axis_series(cp_cf, ("t",))
    u_vals = _axis_series(cp_cf, ("u",))
    mask = t_vals.isin(target_waves).to_numpy(dtype=bool)
    if target_col not in cp_cf.columns:
        cp_cf[target_col] = pd.Series(pd.NA, index=cp_cf.index, dtype="Float64")
    cp_cf.loc[mask, target_col] = cp_cf.loc[mask, source_col]
    cp_cf.loc[mask, source_col] = pd.NA

    f_before = harvest_kg_factors(
        crop_production, shipped_factors=shipped_factors, price_implied=price_implied
    )
    f_after = harvest_kg_factors(
        cp_cf, shipped_factors=shipped_factors, price_implied=price_implied
    )
    hk_before = harvest_kg(
        crop_production, shipped_factors=shipped_factors, price_implied=price_implied
    )
    hk_after = harvest_kg(
        cp_cf, shipped_factors=shipped_factors, price_implied=price_implied
    )
    yk_before = (
        yield_kg(
            crop_production,
            plot_features,
            on=yield_on,
            shipped_factors=shipped_factors,
            price_implied=price_implied,
        )
        if plot_features is not None
        else None
    )
    yk_after = (
        yield_kg(
            cp_cf,
            plot_features,
            on=yield_on,
            shipped_factors=shipped_factors,
            price_implied=price_implied,
        )
        if plot_features is not None
        else None
    )
    ycol = _yield_value_col(yk_before) if yk_before is not None else None

    rm_before = _row_harvest_mass(crop_production, f_before).fillna(0.0)
    rm_after = _row_harvest_mass(cp_cf, f_after).fillna(0.0)
    sb = f_before["KgFactorSource"].astype("string")
    sa = f_after["KgFactorSource"].astype("string")

    hkb_waves = (
        set(hk_before.index.get_level_values("t").astype(str))
        if len(hk_before) and "t" in hk_before.index.names
        else set()
    )
    hka_waves = (
        set(hk_after.index.get_level_values("t").astype(str))
        if len(hk_after) and "t" in hk_after.index.names
        else set()
    )
    ykb_waves = (
        set(yk_before.index.get_level_values("t").astype(str))
        if yk_before is not None and len(yk_before) and "t" in yk_before.index.names
        else set()
    )
    yka_waves = (
        set(yk_after.index.get_level_values("t").astype(str))
        if yk_after is not None and len(yk_after) and "t" in yk_after.index.names
        else set()
    )

    per_wave_rows: list[dict[str, object]] = []
    trans_rows: list[dict[str, object]] = []
    rung_rows: list[dict[str, object]] = []

    for wave in target_waves:
        mw = (t_vals == wave).to_numpy(dtype=bool)
        sb_w = sb.loc[mw]
        sa_w = sa.loc[mw]
        rb_w = rm_before.loc[mw]
        ra_w = rm_after.loc[mw]
        u_w = u_vals.loc[mw]

        orig_sv = sb_w == "survey_kg"
        for dst in KG_FACTOR_LAYERS:
            md = orig_sv & (sa_w == dst)
            if not md.any():
                continue
            for u_name, grp_idx in u_w[md].groupby(u_w[md]).groups.items():
                mb = float(rb_w.loc[grp_idx].sum())
                ma = float(ra_w.loc[grp_idx].sum())
                trans_rows.append({
                    "wave": wave,
                    "after_source": dst,
                    "u": str(u_name),
                    "rows": int(len(grp_idx)),
                    "mass_before": mb,
                    "mass_after": ma,
                    "mass_delta": ma - mb,
                })

        for layer in KG_FACTOR_LAYERS:
            nb = int((sb_w == layer).sum())
            na = int((sa_w == layer).sum())
            if nb or na:
                rung_rows.append({
                    "wave": wave,
                    "layer": layer,
                    "rows_before": nb,
                    "rows_after": na,
                    "rows_delta": na - nb,
                    "mass_before": float(rb_w[sb_w == layer].sum()),
                    "mass_after": float(ra_w[sa_w == layer].sum()),
                })

        hkb = hk_before.xs(wave, level="t") if wave in hkb_waves else pd.DataFrame(columns=["Harvest_kg"])
        hka = hk_after.xs(wave, level="t") if wave in hka_waves else pd.DataFrame(columns=["Harvest_kg"])
        hk_rb, hk_ra = int(len(hkb)), int(len(hka))
        hk_tb = float(hkb["Harvest_kg"].sum()) if hk_rb else 0.0
        hk_ta = float(hka["Harvest_kg"].sum()) if hk_ra else 0.0
        hk_mb = float(hkb["Harvest_kg"].median()) if hk_rb else float("nan")
        hk_ma = float(hka["Harvest_kg"].median()) if hk_ra else float("nan")

        if yk_before is not None and yk_after is not None and ycol is not None:
            ykb = yk_before.xs(wave, level="t") if wave in ykb_waves else pd.DataFrame(columns=[ycol])
            yka = yk_after.xs(wave, level="t") if wave in yka_waves else pd.DataFrame(columns=[ycol])
            yk_rb, yk_ra = int(len(ykb)), int(len(yka))
            yk_mb = float(ykb[ycol].median()) if yk_rb else float("nan")
            yk_ma = float(yka[ycol].median()) if yk_ra else float("nan")
        else:
            yk_rb = yk_ra = 0
            yk_mb = yk_ma = float("nan")

        per_wave_rows.append({
            "wave": wave,
            "survey_kg_rows_removed": int(orig_sv.sum()),
            "survey_kg_mass_removed": float(rb_w[orig_sv].sum()),
            "fell_to_metric_rows": int((orig_sv & (sa_w == "metric")).sum()),
            "fell_to_metric_kg_delta": float(
                (ra_w[orig_sv & (sa_w == "metric")] - rb_w[orig_sv & (sa_w == "metric")]).sum()
            ),
            "fell_to_none_rows": int((orig_sv & (sa_w == "none")).sum()),
            "fell_to_none_kg_lost": float(rb_w[orig_sv & (sa_w == "none")].sum()),
            "harvest_kg_rows_before": hk_rb,
            "harvest_kg_rows_after": hk_ra,
            "harvest_kg_rows_delta": hk_ra - hk_rb,
            "harvest_kg_rows_pct_delta": (hk_ra - hk_rb) / hk_rb if hk_rb else 0.0,
            "harvest_kg_total_before": hk_tb,
            "harvest_kg_total_after": hk_ta,
            "harvest_kg_total_delta": hk_ta - hk_tb,
            "harvest_kg_total_pct_delta": (hk_ta - hk_tb) / hk_tb if hk_tb > 0 else 0.0,
            "harvest_kg_median_before": hk_mb,
            "harvest_kg_median_after": hk_ma,
            "yield_kg_rows_before": yk_rb,
            "yield_kg_rows_after": yk_ra,
            "yield_kg_rows_delta": yk_ra - yk_rb,
            "yield_kg_rows_pct_delta": (yk_ra - yk_rb) / yk_rb if yk_rb else 0.0,
            "yield_kg_median_before": yk_mb,
            "yield_kg_median_after": yk_ma,
        })

    return {
        "per_wave": pd.DataFrame(per_wave_rows).set_index("wave"),
        "transitions": pd.DataFrame(trans_rows),
        "by_rung": pd.DataFrame(rung_rows),
    }


def counterfactual_promote_estimate_to_survey_kg(
    crop_production: pd.DataFrame,
    *,
    waves: Sequence[str] | None = None,
    plot_features: pd.DataFrame | None = None,
    shipped_factors: pd.DataFrame | None = None,
    estimate_col: str = "Quantity_kg_estimate",
    yield_on: str = "plot",
) -> pd.DataFrame:
    """Reverse counterfactual: treat ``Quantity_kg_estimate`` as ``Quantity_kg``.

    Applies the ``Quantity_kg`` zero-masking rule (0 beside positive ``Quantity``
    -> NA) before running :func:`harvest_kg` and (optionally) :func:`yield_kg`.
    Does not mutate *crop_production*.
    """
    if estimate_col not in crop_production.columns:
        raise KeyError(f"Column {estimate_col!r} not in crop_production")
    t_vals = _axis_series(crop_production, ("t",))
    target_waves = (
        list(waves) if waves is not None else sorted(t_vals.dropna().unique().tolist())
    )

    cp_cf = crop_production.copy(deep=True)
    cp_cf.attrs = dict(crop_production.attrs)
    est = pd.to_numeric(cp_cf[estimate_col], errors="coerce").astype("float64")
    qty = pd.to_numeric(cp_cf["Quantity"], errors="coerce").astype("float64")
    promoted = est.where(~((est == 0) & (qty > 0)))
    mask = t_vals.isin(target_waves).to_numpy(dtype=bool)
    if "Quantity_kg" not in cp_cf.columns:
        cp_cf["Quantity_kg"] = pd.Series(pd.NA, index=cp_cf.index, dtype="Float64")
    cp_cf.loc[mask, "Quantity_kg"] = promoted.loc[mask]

    hk_b = harvest_kg(crop_production, shipped_factors=shipped_factors)
    hk_a = harvest_kg(cp_cf, shipped_factors=shipped_factors)
    yk_b = (
        yield_kg(crop_production, plot_features, on=yield_on, shipped_factors=shipped_factors)
        if plot_features is not None
        else None
    )
    yk_a = (
        yield_kg(cp_cf, plot_features, on=yield_on, shipped_factors=shipped_factors)
        if plot_features is not None
        else None
    )
    ycol = _yield_value_col(yk_b) if yk_b is not None else None

    hkb_waves = set(hk_b.index.get_level_values("t").astype(str)) if len(hk_b) else set()
    hka_waves = set(hk_a.index.get_level_values("t").astype(str)) if len(hk_a) else set()
    ykb_waves = set(yk_b.index.get_level_values("t").astype(str)) if (yk_b is not None and len(yk_b)) else set()
    yka_waves = set(yk_a.index.get_level_values("t").astype(str)) if (yk_a is not None and len(yk_a)) else set()

    rows: list[dict[str, object]] = []
    for wave in target_waves:
        hb = hk_b.xs(wave, level="t") if wave in hkb_waves else pd.DataFrame(columns=["Harvest_kg"])
        ha = hk_a.xs(wave, level="t") if wave in hka_waves else pd.DataFrame(columns=["Harvest_kg"])
        yb = yk_b.xs(wave, level="t") if (yk_b is not None and wave in ykb_waves) else pd.DataFrame()
        ya = yk_a.xs(wave, level="t") if (yk_a is not None and wave in yka_waves) else pd.DataFrame()
        rows.append({
            "wave": wave,
            "harvest_kg_rows_before": int(len(hb)),
            "harvest_kg_rows_after": int(len(ha)),
            "harvest_kg_total_before": float(hb["Harvest_kg"].sum()) if len(hb) else 0.0,
            "harvest_kg_total_after": float(ha["Harvest_kg"].sum()) if len(ha) else 0.0,
            "yield_kg_rows_before": int(len(yb)),
            "yield_kg_rows_after": int(len(ya)),
            "yield_kg_median_before": float(yb[ycol].median()) if (len(yb) and ycol) else float("nan"),
            "yield_kg_median_after": float(ya[ycol].median()) if (len(ya) and ycol) else float("nan"),
        })
    return pd.DataFrame(rows).set_index("wave")


def cache_hash_snapshot(
    countries: Sequence[str] = ("Niger", "Mali", "Ethiopia"),
    *,
    table: str = "crop_production",
) -> dict[str, dict[str, object]]:
    """Return ``_table_cache_hash`` and per-wave ``_input_hash`` for *countries*."""
    from lsms_library.country import Country

    out: dict[str, dict[str, object]] = {}
    for cname in countries:
        c = Country(cname, preload_panel_ids=False)
        out[cname] = {
            "table_hash": c._table_cache_hash(table, c.waves),
            "wave_hashes": {w: c[w]._input_hash(table) for w in c.waves},
        }
    return out


def verify_zero_cache_hash_movement(
    expected: Mapping[str, Mapping[str, object]] | None = None,
    *,
    countries: Sequence[str] = ("Niger", "Mali", "Ethiopia"),
    table: str = "crop_production",
) -> dict[str, dict[str, object]]:
    """Verify build-closure isolation (or compare against an explicit *expected* snapshot)."""
    import ast
    from lsms_library._build_registry import _BUILD_TRANSFORMS
    from lsms_library.paths import countries_root

    target_countries = list(expected.keys()) if expected is not None else list(countries)
    diffs: dict[str, dict[str, object]] = {}

    # 1. Verify _field_kg_estimate_audit registers no @build_transform and is unimported by builders
    reg_mods = {getattr(fn, "__module__", "") for fn, _ in _BUILD_TRANSFORMS.values()}
    if "lsms_library._field_kg_estimate_audit" in reg_mods:
        diffs["_build_registry"] = {"registered": True}

    pkg_root = countries_root().parent
    scan_files = [
        pkg_root / "__init__.py",
        pkg_root / "country.py",
        pkg_root / "transformations.py",
        pkg_root / "feature.py",
    ]
    for cname in target_countries:
        scan_files.extend(sorted((countries_root() / cname).rglob("*.py")))
    importers = []
    for py_file in scan_files:
        if not py_file.exists():
            continue
        tree = ast.parse(py_file.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and "_field_kg_estimate_audit" in (node.module or ""):
                importers.append(str(py_file))
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    if "_field_kg_estimate_audit" in alias.name:
                        importers.append(str(py_file))
    if importers:
        diffs["_importers"] = {"files": importers}

    # 2. Verify live cache hashes are deterministic 64-hex digests (and match *expected* if supplied)
    live = cache_hash_snapshot(target_countries, table=table)
    again = cache_hash_snapshot(target_countries, table=table)
    for cname in target_countries:
        got = live[cname]
        th = got["table_hash"]
        if not (isinstance(th, str) and len(th) == 64) or got != again[cname]:
            diffs[cname] = {"invalid_or_nondeterministic": got}
            continue
        for w, wh in got["wave_hashes"].items():
            if not (isinstance(wh, str) and len(wh) == 64):
                diffs[cname] = {"invalid_wave_hash": {w: wh}}
        if expected is not None and cname in expected:
            want = expected[cname]
            wave_diffs = {
                w: {"expected": wh, "actual": got["wave_hashes"].get(w)}
                for w, wh in want["wave_hashes"].items()
                if got["wave_hashes"].get(w) != wh
            }
            if got["table_hash"] != want["table_hash"] or wave_diffs:
                diffs[cname] = {
                    "table_hash_expected": want["table_hash"],
                    "table_hash_actual": got["table_hash"],
                    "wave_diffs": wave_diffs,
                }
    return diffs
