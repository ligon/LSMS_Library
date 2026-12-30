"""Read-only pre-ruling diagnostics for GH #1108: ``GhanaLSS`` ``plot_inputs``
``'Fertilizer'`` (1,091 rows) — kind verification, unit/unit-value breakdown,
mass-conversion bottlenecks, and ``nitrogen_kg`` Option A vs Option B
simulations.

Lives at package top level (outside ``lsms_library/countries/GhanaLSS/_/``) and
is NEVER imported at runtime by ``lsms_library/__init__.py``, ``country.py``,
``transformations.py``, or any country builder, so importing or editing this
module moves zero build closures and zero cache hashes.

Primary survey findings audited here (GLSS1 ``1987-88`` and GLSS2 ``1988-89``,
Section 9 Part D, form block ``9D1``, printed p. 33 / PDF p. 47):

1. **Kind & questionnaire separation (``Y09D1B.DAT`` vs ``Y09D1C.DAT``)**:
   - Q7–13 (``Y09D1B.DAT``, ``input='Fertilizer'``) asks *"Has your household
     used fertilizer during the past 12 months?"* with source channel Q12
     (``FERTOB``: ``1`` Private source, ``4`` Agric Ministry Depot, ``5``
     URADEP, ``6`` VORADEP, ``7`` GAFA Co-op, ``8`` FASCOM, ``9`` Other public
     agency) and credit flag Q13 (``FERTOBC``). No chemical product or grade
     (NPK / Ammonium Sulphate / Urea / SSP) is asked.
   - Q14–19 (``Y09D1C.DAT``, ``input='Manure'``) separately asks *"Has your
     household used organic manure during the past 12 months?"* with organic
     sources Q19 (``MANUOB``: ``1`` Privately, ``2`` Accra Compost, ``3``
     Livestock Station, ``9`` Other public agency).
   - ``Fertilizer`` is therefore chemical/inorganic fertilizer without product
     disaggregation, distinct from organic ``Manure``.

2. **Mass-conversion bottleneck & unit-value verification**:
   - Across the 1,091 served ``Fertilizer`` rows, ``Mini Bag`` (728 rows,
     66.7% of rows, 88.8% of spend) and ``Maxi Bag`` (61 rows, 5.6% of rows,
     5.8% of spend) account for 94.6% of fertilizer expenditure.
   - Under current ``KNOWN_METRIC`` + ``GhanaLSS`` ``u_kg`` (only global
     ``Quintal=100``), only 202/1,091 rows (18.5%; 198 ``Kg`` + 4 ``Litre``;
     4.4% of spend; 103/706 fertilizer household-waves) resolve to kilograms.
   - ``Cost / Quantity`` unit values against ``Kg``-coded rows confirm that
     ``Mini Bag`` is the 50 kg bag documented in the GLSS1 Interviewer's
     Instruction Manual (printed p. 58 / PDF p. 64: *"mini-bag of 50
     kilogram"*) and that fertilizer ``Maxi Bag`` prices identically to a 50 kg
     bag (NOT 100 kg).
   - ``Pounds`` (13 rows) misses ``KNOWN_METRIC``'s singular ``'pound'``, and
     the single ``Ton`` row (1987-88, ``Quantity=20``, ``Cost=1,000`` cedis =
     ``50 cedis/unit``) is priced like 20 kg miscoded as code 3 ``Ton``;
     mapping ``Ton -> 1,000 kg`` blindly would fabricate 20,000 kg of product.

3. **Decision-branch simulations**:
   - **Option A** (:func:`simulate_option_a_documented_refusal`): keeps
     ``nitrogen_kg`` empty (0 served rows) and explicitly separates
     unproducted inorganic class refusal (``'Fertilizer'``) from organic
     refusal (``'Manure'``, GH #867) and unmapped typos/gaps.
   - **Option B** (:func:`simulate_option_b_nominal_share`): applies a nominal
     inorganic class N share (default ``0.20``, analogous to Uganda's
     ``'Inorganic Fertilizer'`` entry in ``_NITROGEN_CONTENT``) across mass-
     route and share-sensitivity scenarios, reporting served households,
     ``Nitrogen_kg`` totals, and ``nitrogen_partial_plots`` omissions.

All returned summaries contain aggregate counts and statistics only — never
real household identifiers.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from types import MappingProxyType
from typing import Any
import warnings

import numpy as np
import pandas as pd

from lsms_library import Country, transformations
from lsms_library.local_tools import df_from_orgfile, format_id, get_dataframe
from lsms_library.paths import countries_root

GHANALSS_PLOT_INPUTS_WAVES: tuple[str, ...] = ("1987-88", "1988-89")

#: Section 9 Part D Q12 (``FERTOB``), GLSS1/GLSS2 Questionnaire p. 47 (printed p. 33).
FERTOB_SOURCE_LABELS: Mapping[int, str] = MappingProxyType({
    1: "Private source",
    4: "Agric Ministry Depot",
    5: "URADEP",
    6: "VORADEP",
    7: "GAFA Co-op",
    8: "FASCOM",
    9: "Other public agency",
})
PUBLIC_AGENCY_FERTOB_CODES: frozenset[int] = frozenset({4, 5, 6, 7, 8, 9})

#: Section 9 Part D Q19 (``MANUOB``), GLSS1/GLSS2 Questionnaire p. 47 (printed p. 33).
MANUOB_SOURCE_LABELS: Mapping[int, str] = MappingProxyType({
    1: "Privately",
    2: "Accra Compost",
    3: "Livestock Station",
    9: "Other public agency",
})

YES_NO_LABELS: Mapping[int, str] = MappingProxyType({
    1: "Yes",
    2: "No",
})

#: Uganda class-level nominal inorganic share in ``transformations._NITROGEN_CONTENT``.
NOMINAL_INORGANIC_SHARE: float = 0.20

#: Standard bag mass documented in GLSS1 Interviewer's Instruction Manual
#: (August 1987, printed p. 58 / PDF p. 64: "mini-bag of 50 kilogram").
MOFA_STANDARD_BAG_KG: float = 50.0

#: Default Option B simulation matrix: ``(scenario_name, n_share, volume_as_mass, unit_kg_override)``.
#: ``unit_kg_override=None`` preserves ``plot_inputs.attrs['unit_kg']`` unchanged.
DEFAULT_OPTION_B_SCENARIOS: tuple[tuple[str, float, bool, Mapping[str, float] | None], ...] = (
    ("nominal_020_current_u_kg", 0.20, True, None),
    ("nominal_020_current_u_kg_mass_only", 0.20, False, None),
    ("nominal_020_plus_pounds_only", 0.20, True, MappingProxyType({"Pounds": 0.453592})),
    (
        "nominal_020_plus_pounds_and_ton_naive",
        0.20,
        True,
        MappingProxyType({"Pounds": 0.453592, "Ton": 1000.0}),
    ),
    ("nominal_020_plus_minibag_50kg", 0.20, True, MappingProxyType({"Mini Bag": 50.0})),
    (
        "nominal_020_plus_minibag_50kg_maxibag_50kg",
        0.20,
        True,
        MappingProxyType({"Mini Bag": 50.0, "Maxi Bag": 50.0}),
    ),
    (
        "nominal_020_plus_minibag_50kg_maxibag_100kg",
        0.20,
        True,
        MappingProxyType({"Mini Bag": 50.0, "Maxi Bag": 100.0}),
    ),
    (
        "nominal_020_plus_minibag_50kg_maxibag_50kg_pounds",
        0.20,
        True,
        MappingProxyType({"Mini Bag": 50.0, "Maxi Bag": 50.0, "Pounds": 0.453592}),
    ),
    (
        "sensitivity_015_npk15_minibag_50kg_maxibag_50kg",
        0.15,
        True,
        MappingProxyType({"Mini Bag": 50.0, "Maxi Bag": 50.0}),
    ),
    (
        "sensitivity_021_sa_minibag_50kg_maxibag_50kg",
        0.21,
        True,
        MappingProxyType({"Mini Bag": 50.0, "Maxi Bag": 50.0}),
    ),
    (
        "sensitivity_046_urea_minibag_50kg_maxibag_50kg",
        0.46,
        True,
        MappingProxyType({"Mini Bag": 50.0, "Maxi Bag": 50.0}),
    ),
)


def _load_agric_code_maps() -> tuple[dict[int, str], dict[int, str]]:
    """Read ``agric_unit`` and ``agric_crop`` from ``GhanaLSS/_/categorical_mapping.org``."""
    cm = countries_root() / "GhanaLSS" / "_" / "categorical_mapping.org"
    units_df = df_from_orgfile(cm, name="agric_unit", encoding="ISO-8859-1")
    crops_df = df_from_orgfile(cm, name="agric_crop", encoding="ISO-8859-1")
    unit_map = {int(c): str(lbl) for c, lbl in zip(units_df["Code"], units_df["Label"])}
    crop_map = {int(c): str(lbl) for c, lbl in zip(crops_df["Code"], crops_df["Label"])}
    return unit_map, crop_map


def _index_or_col(df: pd.DataFrame, name: str) -> pd.Series:
    """Return index level or column ``name`` aligned to a 0..n-1 RangeIndex."""
    if name in (df.index.names or []):
        return pd.Series(df.index.get_level_values(name)).reset_index(drop=True)
    if name in df.columns:
        return df[name].reset_index(drop=True)
    raise ValueError(f"Expected index level or column {name!r}")


def _sorted_counts(series: pd.Series, *, include_na: bool = False) -> dict[str, int]:
    """Deterministic {label: int_count} sorted by descending count then label."""
    if include_na:
        s = series.astype("string").fillna("<NA>")
    else:
        s = series.dropna().astype("string")
    vc = s.value_counts()
    return {str(k): int(v) for k, v in sorted(vc.items(), key=lambda kv: (-int(kv[1]), str(kv[0])))}


def _float_or_none(value: Any) -> float | None:
    if value is None or pd.isna(value):
        return None
    fval = float(value)
    return fval if np.isfinite(fval) else None


def _is_kg_label(u_str: str) -> bool:
    return u_str.strip().lower() in ("kg", "kilogram", "kilogramme", "kgs", "kilograms")


def _extract_country_key(plot_inputs: pd.DataFrame) -> str | None:
    if "country" in (plot_inputs.index.names or []):
        vals = pd.unique(plot_inputs.index.get_level_values("country").dropna())
        if len(vals) == 1:
            return str(vals[0])
    if "country" in plot_inputs.columns:
        vals = pd.unique(plot_inputs["country"].dropna())
        if len(vals) == 1:
            return str(vals[0])
    country_attr = plot_inputs.attrs.get("country")
    return str(country_attr) if country_attr else None


def _merge_unit_kg_override(
    plot_inputs: pd.DataFrame,
    override: Mapping[str, float] | None,
) -> dict[str, Any] | None:
    """Overlay ``override`` onto ``plot_inputs.attrs['unit_kg']`` without mutating it."""
    if override is None:
        return None
    existing = plot_inputs.attrs.get("unit_kg")
    country_key = _extract_country_key(plot_inputs)
    if country_key is not None:
        base: dict[str, float] = {}
        if isinstance(existing, Mapping):
            existing_country = existing.get(country_key)
            if isinstance(existing_country, Mapping):
                base.update({str(k): float(v) for k, v in existing_country.items()})
            elif all(not isinstance(v, Mapping) for v in existing.values()):
                base.update({str(k): float(v) for k, v in existing.items()})
        base.update({str(k): float(v) for k, v in override.items()})
        return {country_key: base}
    base_flat: dict[str, float] = {}
    if isinstance(existing, Mapping) and all(not isinstance(v, Mapping) for v in existing.values()):
        base_flat.update({str(k): float(v) for k, v in existing.items()})
    base_flat.update({str(k): float(v) for k, v in override.items()})
    return base_flat


def audit_raw_y09d1b_y09d1c(
    fert_raw_by_wave: Mapping[str, pd.DataFrame],
    manure_raw_by_wave: Mapping[str, pd.DataFrame],
    *,
    unit_map: Mapping[int, str] | None = None,
    crop_map: Mapping[int, str] | None = None,
) -> dict[str, Any]:
    """Audit raw ``Y09D1B.DAT`` (Fertilizer) and ``Y09D1C.DAT`` (Manure) frames.

    Verifies questionnaire separation between Q7–13 chemical/inorganic
    fertilizer and Q14–19 organic manure, summarizes ``FERTOB`` / ``FERTOBC`` /
    ``FERTHAR`` and ``MANUOB`` distributions, counts dropped missing-crop rows
    and duplicate ``(HID, crop)`` pairs, and reports household overlap without
    exposing real household identifiers.
    """
    required_fert = {"HID", "FERTCR", "FERTQNT", "FERTQNTU", "FERTAMT", "FERTHAR", "FERTOB", "FERTOBC"}
    required_manure = {"HID", "MANUCR", "MANUQNT", "MANUQNTU", "MANUAMT", "MANUHAR", "MANUOB"}

    waves = sorted(set(fert_raw_by_wave) | set(manure_raw_by_wave))
    by_wave: dict[str, dict[str, Any]] = {}
    totals = {
        "fert_raw_rows": 0,
        "fert_dropped_missing_crop": 0,
        "fert_served_rows": 0,
        "fert_duplicate_hid_crop": 0,
        "fert_public_agency_rows": 0,
        "fert_private_source_rows": 0,
        "fert_credit_yes_rows": 0,
        "fert_credit_no_rows": 0,
        "fert_credit_missing_rows": 0,
        "fert_harvested_yes_rows": 0,
        "fert_harvested_no_rows": 0,
        "fert_zero_cost_rows": 0,
        "fert_positive_cost_rows": 0,
        "fert_zero_quantity_rows": 0,
        "manure_raw_rows": 0,
        "manure_dropped_missing_crop": 0,
        "manure_served_rows": 0,
        "manure_duplicate_hid_crop": 0,
        "manure_zero_cost_rows": 0,
        "manure_positive_cost_rows": 0,
        "fertilizer_households_wave_sum": 0,
        "manure_households_wave_sum": 0,
        "both_households_wave_sum": 0,
        "union_households_wave_sum": 0,
    }
    pooled_fertob: dict[str, int] = {}
    pooled_manuob: dict[str, int] = {}

    for wave in waves:
        fdf = fert_raw_by_wave[wave].copy()
        mdf = manure_raw_by_wave[wave].copy()

        missing_f = required_fert - set(fdf.columns)
        if missing_f:
            raise ValueError(f"Wave {wave} Y09D1B missing required columns: {sorted(missing_f)}")
        missing_m = required_manure - set(mdf.columns)
        if missing_m:
            raise ValueError(f"Wave {wave} Y09D1C missing required columns: {sorted(missing_m)}")

        f_crop_num = pd.to_numeric(fdf["FERTCR"], errors="coerce")
        f_valid_mask = f_crop_num.notna()
        f_dropped = fdf.loc[~f_valid_mask].copy()
        f_served = fdf.loc[f_valid_mask].copy()

        f_qty = pd.to_numeric(f_served["FERTQNT"], errors="coerce")
        f_amt = pd.to_numeric(f_served["FERTAMT"], errors="coerce")
        f_unit_code = pd.to_numeric(f_served["FERTQNTU"], errors="coerce")
        f_src_code = pd.to_numeric(f_served["FERTOB"], errors="coerce")
        f_cred_code = pd.to_numeric(f_served["FERTOBC"], errors="coerce")
        f_har_code = pd.to_numeric(f_served["FERTHAR"], errors="coerce")

        f_src = f_src_code.map(FERTOB_SOURCE_LABELS).astype("string")
        f_cred = f_cred_code.map(YES_NO_LABELS).astype("string")
        f_har = f_har_code.map(YES_NO_LABELS).astype("string")

        f_dup = int(f_served.assign(_hid=f_served["HID"].map(format_id), _crop=f_crop_num.loc[f_valid_mask])
                    .duplicated(subset=["_hid", "_crop"]).sum())
        f_pub = int(f_src_code.isin(PUBLIC_AGENCY_FERTOB_CODES).sum())
        f_priv = int(f_src_code.eq(1).sum())

        dropped_records = []
        for idx in f_dropped.index:
            u_code = pd.to_numeric(f_dropped.at[idx, "FERTQNTU"], errors="coerce")
            s_code = pd.to_numeric(f_dropped.at[idx, "FERTOB"], errors="coerce")
            dropped_records.append({
                "unit_code": int(u_code) if pd.notna(u_code) else None,
                "unit_label": unit_map.get(int(u_code)) if (unit_map and pd.notna(u_code)) else None,
                "quantity": _float_or_none(pd.to_numeric(f_dropped.at[idx, "FERTQNT"], errors="coerce")),
                "cost": _float_or_none(pd.to_numeric(f_dropped.at[idx, "FERTAMT"], errors="coerce")),
                "source": FERTOB_SOURCE_LABELS.get(int(s_code)) if pd.notna(s_code) else None,
            })

        zero_qty_records = []
        for idx in f_served.index[f_qty.eq(0).fillna(False)]:
            u_code = pd.to_numeric(f_served.at[idx, "FERTQNTU"], errors="coerce")
            c_code = pd.to_numeric(f_served.at[idx, "FERTCR"], errors="coerce")
            s_code = pd.to_numeric(f_served.at[idx, "FERTOB"], errors="coerce")
            zero_qty_records.append({
                "unit_code": int(u_code) if pd.notna(u_code) else None,
                "unit_label": unit_map.get(int(u_code)) if (unit_map and pd.notna(u_code)) else None,
                "crop_code": int(c_code) if pd.notna(c_code) else None,
                "crop_label": crop_map.get(int(c_code)) if (crop_map and pd.notna(c_code)) else None,
                "quantity": _float_or_none(pd.to_numeric(f_served.at[idx, "FERTQNT"], errors="coerce")),
                "cost": _float_or_none(pd.to_numeric(f_served.at[idx, "FERTAMT"], errors="coerce")),
                "source": FERTOB_SOURCE_LABELS.get(int(s_code)) if pd.notna(s_code) else None,
            })

        m_crop_num = pd.to_numeric(mdf["MANUCR"], errors="coerce")
        m_valid_mask = m_crop_num.notna()
        m_served = mdf.loc[m_valid_mask].copy()
        m_amt = pd.to_numeric(m_served["MANUAMT"], errors="coerce")
        m_src_code = pd.to_numeric(m_served["MANUOB"], errors="coerce")
        m_src = m_src_code.map(MANUOB_SOURCE_LABELS).astype("string")
        m_dup = int(m_served.assign(_hid=m_served["HID"].map(format_id), _crop=m_crop_num.loc[m_valid_mask])
                    .duplicated(subset=["_hid", "_crop"]).sum())

        f_hhs = set(f_served["HID"].map(format_id).dropna().astype(str))
        m_hhs = set(m_served["HID"].map(format_id).dropna().astype(str))
        f_pos_hhs = set(f_served.loc[f_qty.gt(0).fillna(False), "HID"].map(format_id).dropna().astype(str))
        f_zero_only_hhs = (f_hhs - f_pos_hhs) - m_hhs

        fertob_counts = _sorted_counts(f_src, include_na=False)
        manuob_counts = _sorted_counts(m_src, include_na=False)
        for k, v in fertob_counts.items():
            pooled_fertob[k] = pooled_fertob.get(k, 0) + v
        for k, v in manuob_counts.items():
            pooled_manuob[k] = pooled_manuob.get(k, 0) + v

        # Source-level Mini Bag / Maxi Bag / Kg median unit values
        f_uv = pd.Series(
            np.where((f_qty > 0) & (f_amt > 0), f_amt / f_qty, np.nan),
            index=f_served.index,
            dtype="float64",
        )
        source_breakdown: dict[str, dict[str, Any]] = {}
        for src_lbl in sorted(fertob_counts, key=lambda k: (-fertob_counts[k], k)):
            smask = f_src.eq(src_lbl).fillna(False)
            mb_uv = f_uv.loc[smask & f_unit_code.eq(4).fillna(False)].dropna()
            xb_uv = f_uv.loc[smask & f_unit_code.eq(5).fillna(False)].dropna()
            kg_uv = f_uv.loc[smask & f_unit_code.eq(2).fillna(False)].dropna()
            source_breakdown[src_lbl] = {
                "rows": int(smask.sum()),
                "row_share_pct": round(100.0 * int(smask.sum()) / len(f_served), 2) if len(f_served) else 0.0,
                "zero_cost_rows": int((smask & f_amt.eq(0).fillna(False)).sum()),
                "credit_yes_rows": int((smask & f_cred_code.eq(1).fillna(False)).sum()),
                "minibag_n_uv": int(len(mb_uv)),
                "minibag_median_uv": _float_or_none(mb_uv.median()) if len(mb_uv) else None,
                "maxibag_n_uv": int(len(xb_uv)),
                "maxibag_median_uv": _float_or_none(xb_uv.median()) if len(xb_uv) else None,
                "kg_n_uv": int(len(kg_uv)),
                "kg_median_uv": _float_or_none(kg_uv.median()) if len(kg_uv) else None,
            }

        wave_rec = {
            "fert_columns": list(fdf.columns),
            "manure_columns": list(mdf.columns),
            "fert_raw_rows": int(len(fdf)),
            "fert_dropped_missing_crop": int(len(f_dropped)),
            "fert_dropped_records": dropped_records,
            "fert_served_rows": int(len(f_served)),
            "fert_duplicate_hid_crop": f_dup,
            "fert_source_counts": fertob_counts,
            "fert_source_breakdown": source_breakdown,
            "fert_public_agency_rows": f_pub,
            "fert_public_agency_pct": round(100.0 * f_pub / len(f_served), 2) if len(f_served) else 0.0,
            "fert_private_source_rows": f_priv,
            "fert_credit_counts": _sorted_counts(f_cred, include_na=True),
            "fert_harvested_counts": _sorted_counts(f_har, include_na=True),
            "fert_zero_cost_rows": int(f_amt.eq(0).fillna(False).sum()),
            "fert_positive_cost_rows": int(f_amt.gt(0).fillna(False).sum()),
            "fert_zero_quantity_rows": int(f_qty.eq(0).fillna(False).sum()),
            "fert_zero_quantity_records": zero_qty_records,
            "manure_raw_rows": int(len(mdf)),
            "manure_dropped_missing_crop": int((~m_valid_mask).sum()),
            "manure_served_rows": int(len(m_served)),
            "manure_duplicate_hid_crop": m_dup,
            "manure_source_counts": manuob_counts,
            "manure_zero_cost_rows": int(m_amt.eq(0).fillna(False).sum()),
            "manure_positive_cost_rows": int(m_amt.gt(0).fillna(False).sum()),
            "manure_zero_cost_pct": round(100.0 * int(m_amt.eq(0).fillna(False).sum()) / len(m_served), 2) if len(m_served) else 0.0,
            "fertilizer_households": int(len(f_hhs)),
            "manure_households": int(len(m_hhs)),
            "both_households": int(len(f_hhs & m_hhs)),
            "union_households": int(len(f_hhs | m_hhs)),
            "fertilizer_zero_qty_only_households": int(len(f_zero_only_hhs)),
        }
        by_wave[wave] = wave_rec

        totals["fert_raw_rows"] += wave_rec["fert_raw_rows"]
        totals["fert_dropped_missing_crop"] += wave_rec["fert_dropped_missing_crop"]
        totals["fert_served_rows"] += wave_rec["fert_served_rows"]
        totals["fert_duplicate_hid_crop"] += wave_rec["fert_duplicate_hid_crop"]
        totals["fert_public_agency_rows"] += f_pub
        totals["fert_private_source_rows"] += f_priv
        totals["fert_credit_yes_rows"] += int(f_cred_code.eq(1).fillna(False).sum())
        totals["fert_credit_no_rows"] += int(f_cred_code.eq(2).fillna(False).sum())
        totals["fert_credit_missing_rows"] += int(f_cred_code.isna().sum())
        totals["fert_harvested_yes_rows"] += int(f_har_code.eq(1).fillna(False).sum())
        totals["fert_harvested_no_rows"] += int(f_har_code.eq(2).fillna(False).sum())
        totals["fert_zero_cost_rows"] += wave_rec["fert_zero_cost_rows"]
        totals["fert_positive_cost_rows"] += wave_rec["fert_positive_cost_rows"]
        totals["fert_zero_quantity_rows"] += wave_rec["fert_zero_quantity_rows"]
        totals["manure_raw_rows"] += wave_rec["manure_raw_rows"]
        totals["manure_dropped_missing_crop"] += wave_rec["manure_dropped_missing_crop"]
        totals["manure_served_rows"] += wave_rec["manure_served_rows"]
        totals["manure_duplicate_hid_crop"] += wave_rec["manure_duplicate_hid_crop"]
        totals["manure_zero_cost_rows"] += wave_rec["manure_zero_cost_rows"]
        totals["manure_positive_cost_rows"] += wave_rec["manure_positive_cost_rows"]
        totals["fertilizer_households_wave_sum"] += wave_rec["fertilizer_households"]
        totals["manure_households_wave_sum"] += wave_rec["manure_households"]
        totals["both_households_wave_sum"] += wave_rec["both_households"]
        totals["union_households_wave_sum"] += wave_rec["union_households"]

    totals["fert_public_agency_pct"] = (
        round(100.0 * totals["fert_public_agency_rows"] / totals["fert_served_rows"], 2)
        if totals["fert_served_rows"]
        else 0.0
    )
    totals["fert_positive_cost_pct"] = (
        round(100.0 * totals["fert_positive_cost_rows"] / totals["fert_served_rows"], 2)
        if totals["fert_served_rows"]
        else 0.0
    )
    totals["manure_zero_cost_pct"] = (
        round(100.0 * totals["manure_zero_cost_rows"] / totals["manure_served_rows"], 2)
        if totals["manure_served_rows"]
        else 0.0
    )
    totals["fert_source_counts"] = dict(sorted(pooled_fertob.items(), key=lambda kv: (-kv[1], kv[0])))
    totals["manure_source_counts"] = dict(sorted(pooled_manuob.items(), key=lambda kv: (-kv[1], kv[0])))

    return {
        "by_wave": by_wave,
        "totals": totals,
    }


def audit_fertilizer_units_and_unit_values(
    plot_inputs: pd.DataFrame,
    *,
    fertilizer_label: str = "Fertilizer",
    unit_kg: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Audit ``Fertilizer`` units, expenditure shares, unit values, and mass routes.

    Does not mutate ``plot_inputs``. Uses
    :func:`lsms_library.transformations._kg_factor_series_with_declared` for
    exact consistency with ``nitrogen_kg``.
    """
    if "Quantity" not in plot_inputs.columns or "Cost" not in plot_inputs.columns:
        raise ValueError("plot_inputs must carry 'Quantity' and 'Cost' columns")

    t_all = _index_or_col(plot_inputs, "t").astype("string")
    inp_all = _index_or_col(plot_inputs, "input").astype("string")
    j_all = _index_or_col(plot_inputs, "j").astype("string")
    i_all = _index_or_col(plot_inputs, "i").astype("string")
    u_all = _index_or_col(plot_inputs, "u").astype("string").fillna("<NA>")

    input_counts_total = _sorted_counts(inp_all)
    input_counts_by_wave = {
        str(w): _sorted_counts(inp_all.loc[t_all.eq(w)])
        for w in sorted(pd.unique(t_all.dropna()))
    }

    fert_mask = inp_all.eq(fertilizer_label).to_numpy(dtype=bool)
    fert_df = plot_inputs.iloc[fert_mask].copy()
    fert_df.attrs = dict(plot_inputs.attrs)

    qty = pd.to_numeric(fert_df["Quantity"], errors="coerce").reset_index(drop=True)
    cost = pd.to_numeric(fert_df["Cost"], errors="coerce").reset_index(drop=True)
    t_f = t_all.iloc[fert_mask].reset_index(drop=True)
    i_f = i_all.iloc[fert_mask].reset_index(drop=True)
    j_f = j_all.iloc[fert_mask].reset_index(drop=True)
    u_f = u_all.iloc[fert_mask].reset_index(drop=True)

    kgf_vam_true = transformations._kg_factor_series_with_declared(
        fert_df, volume_as_mass=True, unit_kg=unit_kg
    ).reset_index(drop=True)
    kgf_vam_false = transformations._kg_factor_series_with_declared(
        fert_df, volume_as_mass=False, unit_kg=unit_kg
    ).reset_index(drop=True)

    uv = pd.Series(
        np.where((qty > 0) & (cost > 0), cost / qty, np.nan),
        index=qty.index,
        dtype="float64",
    )

    waves = sorted(pd.unique(t_f.dropna()))
    kg_baseline_by_wave: dict[str, dict[str, Any]] = {}
    by_wave_unit_rows: list[dict[str, Any]] = []
    anomalies: dict[str, Any] = {
        "pounds_plural_missing_known_metric_rows": int(u_f.eq("Pounds").sum()),
        "ton_missing_known_metric_rows": int(u_f.eq("Ton").sum()),
        "ton_suspicious_low_unit_value_rows": 0,
        "maxibag_vs_minibag_uv_ratio_by_wave": {},
        "zero_quantity_positive_cost_rows": int((qty.eq(0) & cost.gt(0)).fillna(False).sum()),
    }

    for wave in waves:
        wmask = t_f.eq(wave)
        w_cost_total = float(cost.loc[wmask].sum(min_count=1)) if cost.loc[wmask].notna().any() else 0.0
        w_rows_total = int(wmask.sum())

        kg_mask = wmask & u_f.map(_is_kg_label)
        kg_uv = uv.loc[kg_mask].dropna()
        kg_med = float(kg_uv.median()) if len(kg_uv) else np.nan
        kg_baseline_by_wave[str(wave)] = {
            "n_rows": int(kg_mask.sum()),
            "n_uv": int(len(kg_uv)),
            "median_cedis_per_kg": _float_or_none(kg_med),
            "p25_cedis_per_kg": _float_or_none(kg_uv.quantile(0.25)) if len(kg_uv) else None,
            "p75_cedis_per_kg": _float_or_none(kg_uv.quantile(0.75)) if len(kg_uv) else None,
        }

        mb_med: float | None = None
        xb_med: float | None = None
        for u_lbl in sorted(pd.unique(u_f.loc[wmask])):
            um = wmask & u_f.eq(u_lbl)
            u_qty = qty.loc[um]
            u_cost = cost.loc[um]
            u_uv = uv.loc[um].dropna()
            f_true = kgf_vam_true.loc[um].dropna()
            f_false = kgf_vam_false.loc[um].dropna()
            u_med = float(u_uv.median()) if len(u_uv) else np.nan
            u_p25 = float(u_uv.quantile(0.25)) if len(u_uv) else np.nan
            u_p75 = float(u_uv.quantile(0.75)) if len(u_uv) else np.nan
            implied_med = (u_med / kg_med) if (np.isfinite(u_med) and np.isfinite(kg_med) and kg_med > 0) else np.nan
            implied_p25 = (u_p25 / kg_med) if (np.isfinite(u_p25) and np.isfinite(kg_med) and kg_med > 0) else np.nan
            implied_p75 = (u_p75 / kg_med) if (np.isfinite(u_p75) and np.isfinite(kg_med) and kg_med > 0) else np.nan

            if u_lbl == "Mini Bag" and np.isfinite(u_med):
                mb_med = u_med
            if u_lbl == "Maxi Bag" and np.isfinite(u_med):
                xb_med = u_med
            if u_lbl == "Ton" and np.isfinite(kg_med) and kg_med > 0:
                # A real 1,000 kg tonne would price near ~1000 * kg_med; flag < 100 * kg_med (<10% of tonne)
                anomalies["ton_suspicious_low_unit_value_rows"] += int((u_uv < 100.0 * kg_med).sum())

            cost_sum = float(u_cost.sum(min_count=1)) if u_cost.notna().any() else 0.0
            by_wave_unit_rows.append({
                "t": str(wave),
                "u": str(u_lbl),
                "rows": int(um.sum()),
                "row_pct": round(100.0 * int(um.sum()) / w_rows_total, 2) if w_rows_total else 0.0,
                "qty_nonnull": int(u_qty.notna().sum()),
                "qty_positive": int(u_qty.gt(0).fillna(False).sum()),
                "qty_zero": int(u_qty.eq(0).fillna(False).sum()),
                "qty_median": _float_or_none(u_qty.median()),
                "qty_sum": _float_or_none(u_qty.sum(min_count=1)),
                "cost_nonnull": int(u_cost.notna().sum()),
                "cost_positive": int(u_cost.gt(0).fillna(False).sum()),
                "cost_zero": int(u_cost.eq(0).fillna(False).sum()),
                "cost_sum": cost_sum,
                "cost_pct": round(100.0 * cost_sum / w_cost_total, 2) if w_cost_total > 0 else 0.0,
                "n_uv": int(len(u_uv)),
                "uv_p10": _float_or_none(u_uv.quantile(0.10)) if len(u_uv) else None,
                "uv_p25": _float_or_none(u_p25) if len(u_uv) else None,
                "uv_median": _float_or_none(u_med) if len(u_uv) else None,
                "uv_p75": _float_or_none(u_p75) if len(u_uv) else None,
                "uv_p90": _float_or_none(u_uv.quantile(0.90)) if len(u_uv) else None,
                "uv_mean": _float_or_none(u_uv.mean()) if len(u_uv) else None,
                "implied_kg_median": _float_or_none(implied_med),
                "implied_kg_p25": _float_or_none(implied_p25),
                "implied_kg_p75": _float_or_none(implied_p75),
                "kg_factor_vam_true": _float_or_none(f_true.iloc[0]) if len(f_true) else None,
                "kg_factor_vam_false": _float_or_none(f_false.iloc[0]) if len(f_false) else None,
            })

        if mb_med is not None and xb_med is not None and mb_med > 0:
            anomalies["maxibag_vs_minibag_uv_ratio_by_wave"][str(wave)] = round(xb_med / mb_med, 4)

    by_wave_unit_df = (
        pd.DataFrame(by_wave_unit_rows)
        .sort_values(["t", "rows", "u"], ascending=[True, False, True])
        .reset_index(drop=True)
    )

    total_fert_rows = int(len(fert_df))
    total_fert_cost = float(cost.sum(min_count=1)) if cost.notna().any() else 0.0
    pooled_unit_rows: list[dict[str, Any]] = []
    for u_lbl in sorted(pd.unique(u_f)):
        um = u_f.eq(u_lbl)
        u_cost_sum = float(cost.loc[um].sum(min_count=1)) if cost.loc[um].notna().any() else 0.0
        f_true = kgf_vam_true.loc[um].dropna()
        f_false = kgf_vam_false.loc[um].dropna()
        pooled_unit_rows.append({
            "u": str(u_lbl),
            "rows": int(um.sum()),
            "row_pct": round(100.0 * int(um.sum()) / total_fert_rows, 2) if total_fert_rows else 0.0,
            "qty_positive": int(qty.loc[um].gt(0).fillna(False).sum()),
            "qty_zero": int(qty.loc[um].eq(0).fillna(False).sum()),
            "cost_sum": u_cost_sum,
            "cost_pct": round(100.0 * u_cost_sum / total_fert_cost, 2) if total_fert_cost > 0 else 0.0,
            "converts_vam_true": bool(len(f_true) > 0),
            "converts_vam_false": bool(len(f_false) > 0),
            "kg_factor_vam_true": _float_or_none(f_true.iloc[0]) if len(f_true) else None,
            "kg_factor_vam_false": _float_or_none(f_false.iloc[0]) if len(f_false) else None,
        })
    pooled_unit_df = (
        pd.DataFrame(pooled_unit_rows)
        .sort_values(["rows", "u"], ascending=[False, True])
        .reset_index(drop=True)
    )

    direct_vam_true_mask = kgf_vam_true.notna() & qty.gt(0).fillna(False)
    direct_vam_false_mask = kgf_vam_false.notna() & qty.gt(0).fillna(False)
    minibag_mask = u_f.eq("Mini Bag")
    maxibag_mask = u_f.eq("Maxi Bag")
    bags_mask = minibag_mask | maxibag_mask

    hh_waves_all = set(zip(t_f.astype(str), i_f.astype(str)))
    hh_waves_direct_true = set(zip(t_f.loc[direct_vam_true_mask].astype(str), i_f.loc[direct_vam_true_mask].astype(str)))
    hh_waves_direct_false = set(zip(t_f.loc[direct_vam_false_mask].astype(str), i_f.loc[direct_vam_false_mask].astype(str)))

    # Crops breakdown
    crop_counts_total = _sorted_counts(j_f)
    crop_counts_by_wave = {
        str(w): _sorted_counts(j_f.loc[t_f.eq(w)])
        for w in waves
    }

    summary = {
        "total_plot_inputs_rows": int(len(plot_inputs)),
        "input_counts_total": input_counts_total,
        "input_counts_by_wave": input_counts_by_wave,
        "fertilizer_rows_total": total_fert_rows,
        "fertilizer_rows_by_wave": {str(w): int(t_f.eq(w).sum()) for w in waves},
        "fertilizer_hh_waves_total": int(len(hh_waves_all)),
        "fertilizer_hh_waves_by_wave": {
            str(w): int(i_f.loc[t_f.eq(w)].nunique()) for w in waves
        },
        "fertilizer_qty_nonnull": int(qty.notna().sum()),
        "fertilizer_qty_positive": int(qty.gt(0).fillna(False).sum()),
        "fertilizer_qty_zero": int(qty.eq(0).fillna(False).sum()),
        "fertilizer_cost_nonnull": int(cost.notna().sum()),
        "fertilizer_cost_positive": int(cost.gt(0).fillna(False).sum()),
        "fertilizer_cost_zero": int(cost.eq(0).fillna(False).sum()),
        "fertilizer_cost_total": total_fert_cost,
        "fertilizer_unit_counts": _sorted_counts(u_f),
        "direct_metric_rows_vam_true": int(direct_vam_true_mask.sum()),
        "direct_metric_rows_vam_false": int(direct_vam_false_mask.sum()),
        "direct_metric_hh_waves_vam_true": int(len(hh_waves_direct_true)),
        "direct_metric_hh_waves_vam_false": int(len(hh_waves_direct_false)),
        "direct_metric_cost_pct_vam_true": (
            round(100.0 * float(cost.loc[direct_vam_true_mask].sum()) / total_fert_cost, 2)
            if total_fert_cost > 0
            else 0.0
        ),
        "direct_metric_cost_pct_vam_false": (
            round(100.0 * float(cost.loc[direct_vam_false_mask].sum()) / total_fert_cost, 2)
            if total_fert_cost > 0
            else 0.0
        ),
        "minibag_rows": int(minibag_mask.sum()),
        "minibag_row_pct": round(100.0 * int(minibag_mask.sum()) / total_fert_rows, 2) if total_fert_rows else 0.0,
        "minibag_cost_pct": (
            round(100.0 * float(cost.loc[minibag_mask].sum()) / total_fert_cost, 2)
            if total_fert_cost > 0
            else 0.0
        ),
        "maxibag_rows": int(maxibag_mask.sum()),
        "maxibag_row_pct": round(100.0 * int(maxibag_mask.sum()) / total_fert_rows, 2) if total_fert_rows else 0.0,
        "maxibag_cost_pct": (
            round(100.0 * float(cost.loc[maxibag_mask].sum()) / total_fert_cost, 2)
            if total_fert_cost > 0
            else 0.0
        ),
        "bags_combined_rows": int(bags_mask.sum()),
        "bags_combined_row_pct": round(100.0 * int(bags_mask.sum()) / total_fert_rows, 2) if total_fert_rows else 0.0,
        "bags_combined_cost_pct": (
            round(100.0 * float(cost.loc[bags_mask].sum()) / total_fert_cost, 2)
            if total_fert_cost > 0
            else 0.0
        ),
        "kg_baseline_by_wave": kg_baseline_by_wave,
        "anomalies": anomalies,
    }

    return {
        "summary": summary,
        "by_wave_unit": by_wave_unit_df,
        "pooled_unit": pooled_unit_df,
        "crop_counts_total": crop_counts_total,
        "crop_counts_by_wave": crop_counts_by_wave,
    }


def simulate_option_a_documented_refusal(
    plot_inputs: pd.DataFrame,
    *,
    refused_unproducted_labels: Sequence[str] = ("Fertilizer",),
    unit_kg: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Simulate GH #1108 Option A: documented loud refusal for unproducted
    inorganic class labels, distinct from both organic refusals (GH #867) and
    unmapped gaps/typos.

    Runs the unmodified current :func:`transformations.nitrogen_kg` to capture
    baseline behavior and partitions the unmatched fertilizer-shaped labels into
    three disjoint disclosure buckets:

    - ``refused_organic_labels`` (GH #867, e.g. ``'Manure'``)
    - ``refused_unproducted_inorganic_labels`` (Option A, e.g. ``'Fertilizer'``)
    - ``unmapped_gap_labels`` (genuine unkeyed products / spelling gaps)
    """
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        nkg = transformations.nitrogen_kg(plot_inputs, unit_kg=unit_kg)

    cov_warnings = [
        str(w.message)
        for w in caught
        if issubclass(w.category, transformations.NutrientCoverageWarning)
    ]
    tally = dict(nkg.attrs["nitrogen_input_match"])
    partial_plots = nkg.attrs["nitrogen_partial_plots"]

    refused_organic = dict(tally.get("refused_organic_labels", {}))
    unproducted_norm = {lbl.strip().lower() for lbl in refused_unproducted_labels}

    fertilizer_shaped_unmatched = {
        k: v
        for k, v in tally.get("unmatched_labels", {}).items()
        if k in refused_organic
        or any(h in k.lower() for h in transformations._FERTILIZER_LABEL_HINTS)
    }

    refused_unproducted = {
        k: v
        for k, v in fertilizer_shaped_unmatched.items()
        if k not in refused_organic and k.strip().lower() in unproducted_norm
    }
    unmapped_gaps = {
        k: v
        for k, v in fertilizer_shaped_unmatched.items()
        if k not in refused_organic and k not in refused_unproducted
    }

    def _fmt(d: Mapping[str, int]) -> str:
        return ", ".join(f"{k!r} ({v:,} rows)" for k, v in d.items()) or "none"

    proposed_warning = (
        f"nitrogen_kg resolved a nitrogen share for {tally['matched_rows']:,} row(s) "
        f"and served {len(nkg):,} plot(s). Unmatched fertilizer-shaped labels -- "
        f"no share keyed (a gap): {_fmt(unmapped_gaps)}; "
        f"unproducted inorganic class, refused a share by policy (GH #1108): {_fmt(refused_unproducted)}; "
        f"organic, refused a share by policy (GH #867): {_fmt(refused_organic)}."
    )

    return {
        "served_plots": int(len(nkg)),
        "total_nitrogen_kg": float(nkg["Nitrogen_kg"].sum()) if len(nkg) else 0.0,
        "current_warning_count": len(cov_warnings),
        "current_warnings": cov_warnings,
        "matched_rows": int(tally["matched_rows"]),
        "unmatched_rows": int(tally["unmatched_rows"]),
        "refused_organic_rows": int(sum(refused_organic.values())),
        "refused_organic_labels": refused_organic,
        "refused_unproducted_inorganic_rows": int(sum(refused_unproducted.values())),
        "refused_unproducted_inorganic_labels": refused_unproducted,
        "unmapped_gap_rows": int(sum(unmapped_gaps.values())),
        "unmapped_gap_labels": unmapped_gaps,
        "proposed_option_a_warning": proposed_warning,
        "partial_plots_summary": {
            "lines": int(partial_plots["lines"]),
            "lines_used": int(partial_plots["lines_used"]),
            "lines_nil": dict(partial_plots["lines_nil"]),
            "lines_omitted": dict(partial_plots["lines_omitted"]),
            "plots_served": int(partial_plots["plots_served"]),
            "plots_partial": int(partial_plots["plots_partial"]),
            "plots_none": int(partial_plots["plots_none"]),
            "households_partial": int(partial_plots["households_partial"]),
            "households_none": int(partial_plots["households_none"]),
            "by_wave": {
                str(w): {
                    "plots_partial": int(rec["plots_partial"]),
                    "plots_none": int(rec["plots_none"]),
                    "households_partial": int(rec["households_partial"]),
                    "households_none": int(rec["households_none"]),
                    "lines_omitted": dict(rec["lines_omitted"]),
                }
                for w, rec in partial_plots.get("by_wave", {}).items()
            },
        },
    }


def simulate_option_b_nominal_share(
    plot_inputs: pd.DataFrame,
    *,
    fertilizer_label: str = "Fertilizer",
    scenarios: Sequence[tuple[str, float, bool, Mapping[str, float] | None]] | None = None,
) -> dict[str, Any]:
    """Simulate GH #1108 Option B: assigning a nominal inorganic class N share
    to ``fertilizer_label`` across mass-conversion and share-sensitivity
    scenarios using unmodified :func:`transformations.nitrogen_kg`.
    """
    active_scenarios = DEFAULT_OPTION_B_SCENARIOS if scenarios is None else scenarios

    inp_all = _index_or_col(plot_inputs, "input").astype("string")
    fert_mask = inp_all.eq(fertilizer_label).to_numpy(dtype=bool)
    fert_df = plot_inputs.iloc[fert_mask].copy()
    fert_df.attrs = dict(plot_inputs.attrs)
    fert_qty = pd.to_numeric(fert_df["Quantity"], errors="coerce").reset_index(drop=True)
    fert_cost = (
        pd.to_numeric(fert_df["Cost"], errors="coerce").reset_index(drop=True)
        if "Cost" in fert_df.columns
        else pd.Series(np.nan, index=fert_qty.index, dtype="float64")
    )
    total_fert_rows = int(len(fert_df))
    total_fert_pos_rows = int(fert_qty.gt(0).fillna(False).sum())
    total_fert_cost = float(fert_cost.sum(min_count=1)) if fert_cost.notna().any() else 0.0

    key_norm = fertilizer_label.strip().lower()
    scenario_results: dict[str, dict[str, Any]] = {}
    summary_rows: list[dict[str, Any]] = []

    for name, share, volume_as_mass, uk_override in active_scenarios:
        content = dict(transformations._NITROGEN_CONTENT)
        content[key_norm] = float(share)
        uk_arg = _merge_unit_kg_override(plot_inputs, uk_override)

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            nkg = transformations.nitrogen_kg(
                plot_inputs,
                nitrogen_content=content,
                volume_as_mass=volume_as_mass,
                unit_kg=uk_arg,
            )

        cov_warnings = [
            str(w.message)
            for w in caught
            if issubclass(w.category, transformations.NutrientCoverageWarning)
        ]
        tally = nkg.attrs["nitrogen_input_match"]
        pp = nkg.attrs["nitrogen_partial_plots"]

        # Exact expenditure share on Fertilizer rows that actually convert to kg
        fert_kgf = transformations._kg_factor_series_with_declared(
            fert_df, volume_as_mass=volume_as_mass, unit_kg=uk_arg
        ).reset_index(drop=True)
        converted_mask = fert_kgf.notna() & fert_qty.notna()
        converted_pos_mask = fert_kgf.notna() & fert_qty.gt(0).fillna(False)
        converted_cost = float(fert_cost.loc[converted_pos_mask].sum(min_count=1)) if fert_cost.loc[converted_pos_mask].notna().any() else 0.0
        spend_cov_pct = round(100.0 * converted_cost / total_fert_cost, 2) if total_fert_cost > 0 else 0.0
        row_cov_pct = round(100.0 * int(converted_mask.sum()) / total_fert_rows, 2) if total_fert_rows else 0.0
        pos_row_cov_pct = round(100.0 * int(converted_pos_mask.sum()) / total_fert_pos_rows, 2) if total_fert_pos_rows else 0.0

        by_wave: dict[str, dict[str, Any]] = {}
        if len(nkg) and "t" in (nkg.index.names or []):
            for w, grp in nkg.groupby(level="t"):
                by_wave[str(w)] = {
                    "served_plots": int(len(grp)),
                    "total_nitrogen_kg": float(grp["Nitrogen_kg"].sum()),
                    "median_nitrogen_kg": _float_or_none(grp["Nitrogen_kg"].median()),
                    "mean_nitrogen_kg": _float_or_none(grp["Nitrogen_kg"].mean()),
                }

        rec = {
            "scenario": name,
            "nominal_share": float(share),
            "volume_as_mass": bool(volume_as_mass),
            "unit_kg_override": dict(uk_override) if uk_override is not None else {},
            "matched_rows": int(tally["matched_rows"]),
            "served_plots": int(len(nkg)),
            "total_nitrogen_kg": float(nkg["Nitrogen_kg"].sum()) if len(nkg) else 0.0,
            "median_nitrogen_kg": _float_or_none(nkg["Nitrogen_kg"].median()) if len(nkg) else None,
            "mean_nitrogen_kg": _float_or_none(nkg["Nitrogen_kg"].mean()) if len(nkg) else None,
            "lines_in_scope": int(pp["lines"]),
            "lines_used": int(pp["lines_used"]),
            "lines_nil": dict(pp["lines_nil"]),
            "lines_omitted": dict(pp["lines_omitted"]),
            "plots_partial": int(pp["plots_partial"]),
            "plots_none": int(pp["plots_none"]),
            "households_partial": int(pp["households_partial"]),
            "households_none": int(pp["households_none"]),
            "fertilizer_row_coverage_pct": row_cov_pct,
            "fertilizer_positive_row_coverage_pct": pos_row_cov_pct,
            "fertilizer_spend_coverage_pct": spend_cov_pct,
            "by_wave": by_wave,
            "warning_count": len(cov_warnings),
            "warnings": cov_warnings,
        }
        scenario_results[name] = rec
        summary_rows.append({
            "scenario": name,
            "share": float(share),
            "volume_as_mass": bool(volume_as_mass),
            "served_plots": rec["served_plots"],
            "lines_used": rec["lines_used"],
            "no_unit_factor": int(pp["lines_omitted"]["no_unit_factor"]),
            "refused_organic": int(pp["lines_omitted"]["refused_organic"]),
            "plots_partial": rec["plots_partial"],
            "plots_none": rec["plots_none"],
            "row_cov_pct": row_cov_pct,
            "spend_cov_pct": spend_cov_pct,
            "total_nitrogen_kg": round(rec["total_nitrogen_kg"], 4),
            "median_nitrogen_kg": round(rec["median_nitrogen_kg"], 4) if rec["median_nitrogen_kg"] is not None else None,
        })

    return {
        "scenarios": scenario_results,
        "summary_table": pd.DataFrame(summary_rows),
    }


def audit_ghanalss_fertilizer_nshare_held(
    *,
    plot_inputs: pd.DataFrame | None = None,
    use_country_api: bool = True,
) -> dict[str, Any]:
    """Run the complete GH #1108 pre-ruling diagnostic audit on held GhanaLSS
    ``1987-88`` and ``1988-89`` data via sanctioned IO.

    Parameters
    ----------
    plot_inputs : pd.DataFrame, optional
        Pre-loaded ``Country('GhanaLSS').plot_inputs()`` frame. When omitted,
        loads via ``Country('GhanaLSS').plot_inputs()`` (if ``use_country_api``
        is True) or concatenates the two wave frames with ``unit_kg`` attached.
    use_country_api : bool, default True
        When ``plot_inputs`` is None, True calls ``Country('GhanaLSS').plot_inputs()``
        (applying global ``u.org`` ``Kilogram -> Kg`` and panel IDs); False loads
        the two waves directly.
    """
    unit_map, crop_map = _load_agric_code_maps()
    root = countries_root() / "GhanaLSS"

    fert_raw_by_wave = {
        w: get_dataframe(root / w / "Data" / "Y09D1B.DAT")
        for w in GHANALSS_PLOT_INPUTS_WAVES
    }
    manure_raw_by_wave = {
        w: get_dataframe(root / w / "Data" / "Y09D1C.DAT")
        for w in GHANALSS_PLOT_INPUTS_WAVES
    }
    raw_audit = audit_raw_y09d1b_y09d1c(
        fert_raw_by_wave,
        manure_raw_by_wave,
        unit_map=unit_map,
        crop_map=crop_map,
    )

    if plot_inputs is None:
        c = Country("GhanaLSS", preload_panel_ids=use_country_api)
        if use_country_api:
            pi = c.plot_inputs()
        else:
            frames = [c[w].plot_inputs() for w in GHANALSS_PLOT_INPUTS_WAVES]
            pi = pd.concat(frames)
            pi.attrs["country"] = "GhanaLSS"
            pi.attrs["unit_kg"] = {"GhanaLSS": c._unit_kg_factors()}
    else:
        pi = plot_inputs

    units_audit = audit_fertilizer_units_and_unit_values(pi)
    option_a = simulate_option_a_documented_refusal(pi)
    option_b = simulate_option_b_nominal_share(pi)

    return {
        "raw": raw_audit,
        "units": units_audit,
        "option_a": option_a,
        "option_b": option_b,
    }
