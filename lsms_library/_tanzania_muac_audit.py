"""Diagnostic audit helpers for Tanzania anthropometry MUAC/Weight/Height (GH #2272).

Pure reporting module: NEVER mutates served ``Tanzania.anthropometry()`` frames
and NEVER alters any build or cache hash.  Provides deterministic pure-DataFrame
classifiers and held-wave verification helpers covering:

1. Whole-wave millimetre (10x) scale shifts in ``MUAC`` (e.g. Tanzania ``2010-11``
   in ``upd4_hh_v.dta``, where 2,775 of 2,776 values exceed 30 cm, 100% are
   integers, and 1 single row sits at ``20.0``).
2. Longitudinal same-individual (``pid`` / ``UPI``) growth verification across
   adjacent rounds (proving ``2010-11`` ``hv_10 / 10.0`` tracks ``2012-13`` child
   arm growth in centimetres, while ``20.0 / 10.0 = 2.0 cm`` is impossible).
3. Cell-level classification of tail rows in centimetre waves (``height_copy``,
   ``sentinel_code``, ``multi_column_omitted_decimal``,
   ``single_column_omitted_decimal``, ``impossible_high_ambiguous``,
   ``impossible_low``) plus companion ``Weight`` and ``Height`` plausibility
   screens.
4. Exact Site Q (``lsms_library.quantity_audit``) per-wave ``(t)`` ``p90+`` /
   ``p10+`` ratio arithmetic, demonstrating why ``QUANTITY_OUTLIER_K = 100``
   does not fire on 10x or 100x anthropometry scale/decimal slips.
"""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd

from lsms_library.quantity_audit import (
    QUANTITY_LOW_REFERENCE_QUANTILE,
    QUANTITY_MIN_CELL,
    QUANTITY_OUTLIER_K,
    QUANTITY_REFERENCE_FLOOR,
    QUANTITY_REFERENCE_QUANTILE,
)

__all__ = [
    "HEIGHT_HIGH_CM",
    "HEIGHT_LOW_CM",
    "MUAC_HIGH_CM",
    "MUAC_LOW_CM",
    "MUAC_MM_BAND",
    "MUAC_SENTINEL_CODES",
    "WAVE_MILLIMETRE_MEDIAN_THRESHOLD",
    "WEIGHT_HIGH_KG",
    "WEIGHT_LOW_KG",
    "audit_longitudinal_muac_growth",
    "audit_tanzania_anthropometry_frame",
    "audit_tanzania_anthropometry_waves",
    "classify_muac_tail_rows",
    "site_q_column_ratios",
]

#: Upper physiological diagnostic bound for child MUAC in centimetres.
MUAC_HIGH_CM = 30.0
#: Lower physiological diagnostic bound for human MUAC in centimetres.
MUAC_LOW_CM = 5.0
#: Range in which an integer MUAC divided by 10 lies in plausible child cm (9–22 cm).
MUAC_MM_BAND = (90.0, 220.0)
#: Code-shaped missing-value sentinel candidates in a 2-digit cm entry field.
MUAC_SENTINEL_CODES = (77.0, 88.0, 98.0, 99.0)
#: Wave-level median MUAC (and >90% > MUAC_HIGH_CM) indicating millimetre scale.
WAVE_MILLIMETRE_MEDIAN_THRESHOLD = 80.0

#: Companion physiological diagnostic bounds for Weight (kg) and Height (cm).
WEIGHT_HIGH_KG = 200.0
WEIGHT_LOW_KG = 1.5
HEIGHT_HIGH_CM = 220.0
HEIGHT_LOW_CM = 30.0

#: Child (age <= 5) companion bounds used to flag multi-column omitted decimals
#: when a 10x weight/height on an infant falls below adult-wide bounds (e.g.
#: 8.5 kg -> 85.0 kg, 81.0 cm -> 181.0 cm on a 1-year-old).
_CHILD_MAX_AGE = 5.0
_CHILD_WEIGHT_HIGH_KG = 40.0
_CHILD_HEIGHT_HIGH_CM = 140.0


def _to_flat_frame(df: pd.DataFrame) -> pd.DataFrame:
    """Return a shallow flat copy with index levels materialized as columns."""
    if isinstance(df.index, pd.MultiIndex) or df.index.name is not None:
        flat = df.reset_index()
    else:
        flat = df.copy()
    return flat


def _coerce_numeric(series: pd.Series) -> pd.Series:
    return pd.to_numeric(series, errors="coerce").astype("float64")


def _is_exact_integer(values: pd.Series) -> pd.Series:
    finite = values.notna() & np.isfinite(values)
    out = pd.Series(False, index=values.index, dtype=bool)
    if finite.any():
        vals = values.loc[finite].to_numpy(dtype="float64")
        out.loc[finite] = np.isclose(vals, np.round(vals), atol=1e-9, rtol=0.0)
    return out


def site_q_column_ratios(
    df: pd.DataFrame,
    *,
    columns: tuple[str, ...] = ("MUAC", "Weight", "Height"),
    k: float = QUANTITY_OUTLIER_K,
    quantile: float = QUANTITY_REFERENCE_QUANTILE,
    low_quantile: float = QUANTITY_LOW_REFERENCE_QUANTILE,
    floor: float = QUANTITY_REFERENCE_FLOOR,
    min_cell: int = QUANTITY_MIN_CELL,
) -> pd.DataFrame:
    """Compute exact per-wave ``(t)`` Site Q ratios for anthropometry columns.

    Reuses ``lsms_library.quantity_audit``'s exact cell-reference arithmetic
    (strictly positive values only, ``min_cell`` support floor, ``max(p90+, floor)``
    upper reference, ``p10+`` lower reference, tolerance ``k``).  Does not
    mutate ``df``.
    """
    flat = _to_flat_frame(df)
    if "t" not in flat.columns:
        raise ValueError("Input frame must carry wave column/index level 't'.")

    rows: list[dict[str, Any]] = []
    waves = list(dict.fromkeys(flat["t"].dropna().tolist()))
    for col in columns:
        if col not in flat.columns:
            continue
        vals_all = _coerce_numeric(flat[col])
        for wave in waves:
            mask = flat["t"] == wave
            s = vals_all.loc[mask]
            nonnull = s.dropna()
            pos = nonnull.loc[nonnull > 0.0]
            n_pos = int(len(pos))
            judged = n_pos >= min_cell
            if judged:
                p50 = float(nonnull.median())
                p90_pos = float(pos.quantile(quantile))
                ref_high = max(p90_pos, float(floor))
                max_val = float(pos.max())
                max_over_ref = max_val / ref_high
                n_high_fired = int((pos > k * ref_high).sum())
                p10_pos = float(pos.quantile(low_quantile))
                min_pos = float(pos.min())
                p10_over_min_pos = p10_pos / min_pos
                n_low_fired = int((pos < p10_pos / k).sum())
            else:
                p50 = float(nonnull.median()) if len(nonnull) else np.nan
                p90_pos = np.nan
                ref_high = np.nan
                max_val = float(pos.max()) if n_pos else np.nan
                max_over_ref = np.nan
                n_high_fired = 0
                p10_pos = np.nan
                min_pos = float(pos.min()) if n_pos else np.nan
                p10_over_min_pos = np.nan
                n_low_fired = 0
            rows.append(
                {
                    "column": col,
                    "t": str(wave),
                    "n_total": int(mask.sum()),
                    "n_nonnull": int(len(nonnull)),
                    "n_positive": n_pos,
                    "judged": judged,
                    "p50": p50,
                    "p90_pos": p90_pos,
                    "ref_high": ref_high,
                    "max_val": max_val,
                    "max_over_ref": max_over_ref,
                    "n_high_fired": n_high_fired,
                    "p10_pos": p10_pos,
                    "min_pos": min_pos,
                    "p10_over_min_pos": p10_over_min_pos,
                    "n_low_fired": n_low_fired,
                }
            )
    return pd.DataFrame(rows)


def _summarize_waves(
    flat: pd.DataFrame,
    *,
    muac_high_cm: float = MUAC_HIGH_CM,
    muac_low_cm: float = MUAC_LOW_CM,
    weight_high_kg: float = WEIGHT_HIGH_KG,
    weight_low_kg: float = WEIGHT_LOW_KG,
    height_high_cm: float = HEIGHT_HIGH_CM,
    height_low_cm: float = HEIGHT_LOW_CM,
) -> pd.DataFrame:
    muac_all = _coerce_numeric(flat["MUAC"]) if "MUAC" in flat.columns else pd.Series(np.nan, index=flat.index)
    weight_all = _coerce_numeric(flat["Weight"]) if "Weight" in flat.columns else pd.Series(np.nan, index=flat.index)
    height_all = _coerce_numeric(flat["Height"]) if "Height" in flat.columns else pd.Series(np.nan, index=flat.index)

    rows: list[dict[str, Any]] = []
    for wave in dict.fromkeys(flat["t"].dropna().tolist()):
        mask = flat["t"] == wave
        m = muac_all.loc[mask].dropna()
        w = weight_all.loc[mask].dropna()
        h = height_all.loc[mask].dropna()
        m_pos = m.loc[m > 0.0]

        n_m = int(len(m))
        if n_m == 0:
            wave_scale = "absent"
            m_min = m_p50 = m_p90_pos = m_p99 = m_max = m_int_share = np.nan
            n_gt30 = n_le30 = n_le5 = 0
        else:
            m_min = float(m.min())
            m_p50 = float(m.median())
            m_p90_pos = float(m_pos.quantile(QUANTITY_REFERENCE_QUANTILE)) if len(m_pos) else np.nan
            m_p99 = float(m.quantile(0.99))
            m_max = float(m.max())
            n_gt30 = int((m > muac_high_cm).sum())
            n_le30 = int((m <= muac_high_cm).sum())
            n_le5 = int((m <= muac_low_cm).sum())
            m_int_share = float(_is_exact_integer(m).mean())
            if m_p50 >= WAVE_MILLIMETRE_MEDIAN_THRESHOLD and (n_gt30 / n_m) >= 0.90:
                wave_scale = "millimetres"
            else:
                wave_scale = "centimetres"

        rows.append(
            {
                "t": str(wave),
                "n_rows": int(mask.sum()),
                "muac_n": n_m,
                "muac_min": m_min,
                "muac_p50": m_p50,
                "muac_p90_pos": m_p90_pos,
                "muac_p99": m_p99,
                "muac_max": m_max,
                "muac_gt30": n_gt30,
                "muac_le30": n_le30,
                "muac_le5": n_le5,
                "muac_integer_share": m_int_share,
                "wave_scale": wave_scale,
                "weight_n": int(len(w)),
                "weight_gt200": int((w > weight_high_kg).sum()),
                "weight_lt1_5": int((w < weight_low_kg).sum()),
                "height_n": int(len(h)),
                "height_gt220": int((h > height_high_cm).sum()),
                "height_eq0": int((h == 0.0).sum()),
                "height_in_0_30": int(((h > 0.0) & (h < height_low_cm)).sum()),
            }
        )
    return pd.DataFrame(rows)


def classify_muac_tail_rows(
    df: pd.DataFrame,
    *,
    wave_scale_summary: pd.DataFrame | None = None,
    muac_high_cm: float = MUAC_HIGH_CM,
    muac_low_cm: float = MUAC_LOW_CM,
    weight_high_kg: float = WEIGHT_HIGH_KG,
    height_high_cm: float = HEIGHT_HIGH_CM,
) -> pd.DataFrame:
    """Classify anomalous MUAC cells deterministically without mutating ``df``.

    Classification classes:
      * ``mm_wave_low_exception`` -- ``MUAC <= muac_high_cm`` inside a wave
        detected as whole-wave millimetres (e.g. ``20.0`` in ``2010-11``).
      * ``height_copy`` -- ``MUAC > muac_high_cm`` and ``MUAC == Height``
        (e.g. ``94.9 == 94.9`` in ``2019-20``; ``77.0 == 77.0`` in raw ``2014-15``).
      * ``sentinel_code`` -- ``MUAC`` equals a 2-digit missing-code sentinel
        candidate (``77``, ``88``, ``98``, ``99``; e.g. ``99.0`` in ``2020-21``).
      * ``multi_column_omitted_decimal`` -- integer ``MUAC`` in ``[90, 220]``
        paired with a scaled/anomalous companion ``Weight`` or ``Height`` on the
        same row (or same household).
      * ``single_column_omitted_decimal`` -- integer ``MUAC`` in ``[90, 220]``
        with normal companion ``Weight`` and ``Height``.
      * ``impossible_high_ambiguous`` -- remaining ``MUAC > muac_high_cm`` rows
        with no unambiguous 10x/copy/sentinel signature.
      * ``impossible_low`` -- ``MUAC <= muac_low_cm`` inside a centimetre wave.
    """
    flat = _to_flat_frame(df)
    if wave_scale_summary is None:
        wave_scale_summary = _summarize_waves(
            flat,
            muac_high_cm=muac_high_cm,
            muac_low_cm=muac_low_cm,
            weight_high_kg=weight_high_kg,
            height_high_cm=height_high_cm,
        )
    scale_by_wave = dict(zip(wave_scale_summary["t"].astype(str), wave_scale_summary["wave_scale"]))

    muac = _coerce_numeric(flat["MUAC"])
    weight = _coerce_numeric(flat["Weight"]) if "Weight" in flat.columns else pd.Series(np.nan, index=flat.index)
    height = _coerce_numeric(flat["Height"]) if "Height" in flat.columns else pd.Series(np.nan, index=flat.index)
    age = _coerce_numeric(flat["Age"]) if "Age" in flat.columns else pd.Series(np.nan, index=flat.index)
    is_int_muac = _is_exact_integer(muac)

    # Pre-compute household-level companion Weight/Height extreme counts per (t, i)
    hh_extreme_counts: dict[tuple[str, str], int] = {}
    if "i" in flat.columns:
        extreme_mask = (weight > weight_high_kg) | (height > height_high_cm)
        if extreme_mask.any():
            grouped = (
                pd.DataFrame(
                    {
                        "t": flat.loc[extreme_mask, "t"].astype(str),
                        "i": flat.loc[extreme_mask, "i"].astype(str),
                    }
                )
                .groupby(["t", "i"], observed=True)
                .size()
            )
            hh_extreme_counts = {(str(t_val), str(i_val)): int(cnt) for (t_val, i_val), cnt in grouped.items()}

    out_rows: list[dict[str, Any]] = []
    lo_mm, hi_mm = MUAC_MM_BAND
    sentinel_set = set(MUAC_SENTINEL_CODES)

    for idx in flat.index:
        m_val = muac.at[idx]
        if pd.isna(m_val):
            continue
        wave = str(flat.at[idx, "t"])
        wave_scale = scale_by_wave.get(wave, "centimetres")
        w_val = weight.at[idx]
        h_val = height.at[idx]
        a_val = age.at[idx]
        i_val = str(flat.at[idx, "i"]) if "i" in flat.columns else ""
        pid_val = str(flat.at[idx, "pid"]) if "pid" in flat.columns else ""
        sex_val = flat.at[idx, "Sex"] if "Sex" in flat.columns else pd.NA
        hh_comp = hh_extreme_counts.get((wave, i_val), 0)

        cls: str | None = None
        if wave_scale == "millimetres":
            if m_val <= muac_high_cm:
                cls = "mm_wave_low_exception"
        else:
            if m_val > muac_high_cm:
                if pd.notna(h_val) and np.isclose(m_val, h_val, atol=1e-6, rtol=0.0):
                    cls = "height_copy"
                elif any(np.isclose(m_val, code, atol=1e-6, rtol=0.0) for code in sentinel_set):
                    cls = "sentinel_code"
                elif bool(is_int_muac.at[idx]) and lo_mm <= m_val <= hi_mm:
                    row_companion_extreme = (
                        (pd.notna(w_val) and w_val > weight_high_kg)
                        or (pd.notna(h_val) and h_val > height_high_cm)
                        or (
                            pd.notna(a_val)
                            and a_val <= _CHILD_MAX_AGE
                            and (
                                (pd.notna(w_val) and w_val > _CHILD_WEIGHT_HIGH_KG)
                                or (pd.notna(h_val) and h_val > _CHILD_HEIGHT_HIGH_CM)
                            )
                        )
                    )
                    if row_companion_extreme or hh_comp > 0:
                        cls = "multi_column_omitted_decimal"
                    else:
                        cls = "single_column_omitted_decimal"
                else:
                    cls = "impossible_high_ambiguous"
            elif m_val <= muac_low_cm:
                cls = "impossible_low"

        if cls is not None:
            out_rows.append(
                {
                    "t": wave,
                    "i": i_val,
                    "pid": pid_val,
                    "Sex": sex_val,
                    "Age": a_val,
                    "Weight": w_val,
                    "Height": h_val,
                    "MUAC": m_val,
                    "wave_scale": wave_scale,
                    "classification": cls,
                    "hh_companion_anomalies": hh_comp,
                    "divided_by_10": float(m_val / 10.0),
                }
            )

    cols = [
        "t",
        "i",
        "pid",
        "Sex",
        "Age",
        "Weight",
        "Height",
        "MUAC",
        "wave_scale",
        "classification",
        "hh_companion_anomalies",
        "divided_by_10",
    ]
    if not out_rows:
        return pd.DataFrame(columns=cols)
    return pd.DataFrame(out_rows, columns=cols).sort_values(
        ["t", "MUAC", "i", "pid"], ascending=[True, True, True, True]
    ).reset_index(drop=True)


def _extract_weight_height_anomalies(
    flat: pd.DataFrame,
    *,
    weight_high_kg: float = WEIGHT_HIGH_KG,
    weight_low_kg: float = WEIGHT_LOW_KG,
    height_high_cm: float = HEIGHT_HIGH_CM,
) -> pd.DataFrame:
    weight = _coerce_numeric(flat["Weight"]) if "Weight" in flat.columns else pd.Series(np.nan, index=flat.index)
    height = _coerce_numeric(flat["Height"]) if "Height" in flat.columns else pd.Series(np.nan, index=flat.index)
    muac = _coerce_numeric(flat["MUAC"]) if "MUAC" in flat.columns else pd.Series(np.nan, index=flat.index)

    w_hi = weight > weight_high_kg
    w_lo = weight < weight_low_kg
    h_hi = height > height_high_cm
    h_zero = height == 0.0
    any_anom = w_hi | w_lo | h_hi | h_zero
    if not any_anom.any():
        return pd.DataFrame(
            columns=[
                "t",
                "i",
                "pid",
                "Sex",
                "Age",
                "Weight",
                "Height",
                "MUAC",
                "weight_high",
                "weight_low",
                "height_high",
                "height_zero",
            ]
        )

    sub = flat.loc[any_anom].copy()
    result = pd.DataFrame(
        {
            "t": sub["t"].astype(str),
            "i": sub["i"].astype(str) if "i" in sub.columns else "",
            "pid": sub["pid"].astype(str) if "pid" in sub.columns else "",
            "Sex": sub["Sex"] if "Sex" in sub.columns else pd.NA,
            "Age": _coerce_numeric(sub["Age"]) if "Age" in sub.columns else np.nan,
            "Weight": weight.loc[any_anom],
            "Height": height.loc[any_anom],
            "MUAC": muac.loc[any_anom],
            "weight_high": w_hi.loc[any_anom].to_numpy(dtype=bool),
            "weight_low": w_lo.loc[any_anom].to_numpy(dtype=bool),
            "height_high": h_hi.loc[any_anom].to_numpy(dtype=bool),
            "height_zero": h_zero.loc[any_anom].to_numpy(dtype=bool),
        }
    )
    return result.sort_values(["t", "i", "pid"]).reset_index(drop=True)


def audit_longitudinal_muac_growth(
    df: pd.DataFrame,
    *,
    from_wave: str = "2010-11",
    to_wave: str = "2012-13",
    from_scale_divisor: float = 10.0,
    min_from_value: float | None = MUAC_HIGH_CM,
) -> dict[str, Any]:
    """Compare same-individual (``pid``) MUAC across two waves.

    In Tanzania's ``2008-15`` UPD4 anthropometry table, ``pid`` is the panel
    ``UPI`` (Uniform Panel Identifier), so joining on ``pid`` tracks the exact
    same child from Round 2 (``2010-11``) to Round 3 (``2012-13``) and from
    Round 3 to Round 4 (``2014-15``).
    """
    flat = _to_flat_frame(df)
    for req in ("t", "pid", "MUAC"):
        if req not in flat.columns:
            raise ValueError(f"Input frame must carry column/index level {req!r}.")

    work = flat[["t", "pid", "MUAC"]].copy()
    work["t"] = work["t"].astype(str)
    work["pid"] = work["pid"].astype(str)
    work["MUAC"] = _coerce_numeric(work["MUAC"])
    work = work.dropna(subset=["MUAC"])

    left = work.loc[work["t"] == from_wave, ["pid", "MUAC"]].rename(columns={"MUAC": "muac_from"})
    right = work.loc[work["t"] == to_wave, ["pid", "MUAC"]].rename(columns={"MUAC": "muac_to"})
    matched = left.merge(right, on="pid", how="inner")

    if min_from_value is not None:
        main = matched.loc[matched["muac_from"] > min_from_value].copy()
        exceptions = matched.loc[matched["muac_from"] <= min_from_value].copy()
    else:
        main = matched.copy()
        exceptions = matched.iloc[0:0].copy()

    if len(main) == 0:
        return {
            "from_wave": from_wave,
            "to_wave": to_wave,
            "from_scale_divisor": from_scale_divisor,
            "n_matched_total": int(len(matched)),
            "n_matched_main": 0,
            "n_matched_exceptions": int(len(exceptions)),
            "median_raw_ratio": np.nan,
            "iqr_raw_ratio": (np.nan, np.nan),
            "median_delta_rescaled_cm": np.nan,
            "mean_delta_rescaled_cm": np.nan,
            "pct_positive_rescaled": np.nan,
            "pct_positive_raw": np.nan,
            "corr_rescaled": np.nan,
            "exceptions": exceptions.reset_index(drop=True),
        }

    raw_ratio = main["muac_from"] / main["muac_to"]
    rescaled_from = main["muac_from"] / float(from_scale_divisor)
    delta_rescaled = main["muac_to"] - rescaled_from
    delta_raw = main["muac_to"] - main["muac_from"]
    corr = float(rescaled_from.corr(main["muac_to"])) if len(main) >= 2 else np.nan

    return {
        "from_wave": from_wave,
        "to_wave": to_wave,
        "from_scale_divisor": float(from_scale_divisor),
        "n_matched_total": int(len(matched)),
        "n_matched_main": int(len(main)),
        "n_matched_exceptions": int(len(exceptions)),
        "median_raw_ratio": float(raw_ratio.median()),
        "iqr_raw_ratio": (float(raw_ratio.quantile(0.25)), float(raw_ratio.quantile(0.75))),
        "median_delta_rescaled_cm": float(delta_rescaled.median()),
        "mean_delta_rescaled_cm": float(delta_rescaled.mean()),
        "pct_positive_rescaled": float((delta_rescaled > 0.0).mean()),
        "pct_positive_raw": float((delta_raw > 0.0).mean()),
        "corr_rescaled": corr,
        "exceptions": exceptions.reset_index(drop=True),
    }


def audit_tanzania_anthropometry_frame(
    df: pd.DataFrame,
    *,
    roster: pd.DataFrame | None = None,
) -> dict[str, Any]:
    """Run the complete pure-DataFrame GH #2272 anthropometry audit.

    Returns a dictionary with keys:
      * ``wave_summary`` -- per-wave MUAC/Weight/Height distribution & scale table
      * ``muac_anomalies`` -- classified MUAC anomaly rows (mm exceptions + cm tails)
      * ``weight_height_anomalies`` -- extreme/zero Weight and Height rows
      * ``site_q_ratios`` -- exact Site Q ``(t)`` ``p90+`` / ``p10+`` ratios

    Never mutates ``df`` or ``roster``.
    """
    flat = _to_flat_frame(df)
    if roster is not None:
        r_flat = _to_flat_frame(roster)
        join_keys = [k for k in ("t", "i", "pid") if k in flat.columns and k in r_flat.columns]
        extra_cols = [c for c in ("Sex", "Age") if c in r_flat.columns and c not in flat.columns]
        if join_keys and extra_cols:
            r_sub = r_flat[join_keys + extra_cols].drop_duplicates(subset=join_keys)
            flat = flat.merge(r_sub, on=join_keys, how="left")

    wave_summary = _summarize_waves(flat)
    muac_anomalies = classify_muac_tail_rows(flat, wave_scale_summary=wave_summary)
    weight_height_anomalies = _extract_weight_height_anomalies(flat)
    site_q_ratios = site_q_column_ratios(flat)

    return {
        "wave_summary": wave_summary,
        "muac_anomalies": muac_anomalies,
        "weight_height_anomalies": weight_height_anomalies,
        "site_q_ratios": site_q_ratios,
    }


def audit_tanzania_anthropometry_waves(country: Any | None = None) -> dict[str, Any]:
    """Run the held-wave GH #2272 audit on ``Country('Tanzania')``.

    Reads ``anthropometry()`` and ``household_roster()`` read-only, runs
    :func:`audit_tanzania_anthropometry_frame`, and attaches longitudinal
    same-``UPI`` MUAC checks for ``2010-11 -> 2012-13`` (under ``/ 10.0``) and
    the ``2012-13 -> 2014-15`` control (under ``/ 1.0``).
    """
    if country is None:
        import lsms_library as ll

        country = ll.Country("Tanzania")

    anthro = country.anthropometry()
    roster = country.household_roster()
    report = audit_tanzania_anthropometry_frame(anthro, roster=roster)
    report["longitudinal_r2_r3"] = audit_longitudinal_muac_growth(
        anthro,
        from_wave="2010-11",
        to_wave="2012-13",
        from_scale_divisor=10.0,
        min_from_value=MUAC_HIGH_CM,
    )
    report["longitudinal_r3_r4_control"] = audit_longitudinal_muac_growth(
        anthro,
        from_wave="2012-13",
        to_wave="2014-15",
        from_scale_divisor=1.0,
        min_from_value=None,
    )
    return report
