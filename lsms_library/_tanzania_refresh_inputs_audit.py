"""Read-only diagnostics for GH #2118: Tanzania 2014-15 Refresh (WB 2862)
Section 3B chemical label conflicts and Sections 4A/4B seed unit & price
eligibility.

Lives at package top level (outside ``lsms_library/countries/Tanzania/_/``) so
that importing or modifying this module moves zero Tanzania build closures or
cache hashes.

Two survey-instrument audit surfaces are covered:

1. **Section 3B short-rains chemicals** (:func:`audit_refresh_3b_chemicals`):
   In Tanzania NPS Wave 4 (WB 2862 Refresh and WB 3455 Extended), Stata variable
   labels on ``ag3b_60`` / ``ag3b_62_1`` / ``ag3b_62_2`` / ``ag3b_63`` retain
   legacy ``"pesticide/ herbicide"`` and ``"long rainy season 2014"`` wording,
   ``ag3b_61`` exists in the file but is 100% blank, and ``ag3b_65a`` also
   copies ``"long rainy season 2014"`` into short-rains Section 3B. Both the
   English and Swahili Wave 4 agriculture questionnaires (p. 12) ask two
   independent short-rains questions: Q60/62/63 for **herbicide** and
   Q65a/b/c for **pesticide**. The audit keeps both blocks separate under the
   module's season, counts the overlapping plots that answer Yes to both,
   records ``Q61`` blankness, and flags any off-gate responses.

2. **Sections 4A & 4B seed quantity-unit pairs & price eligibility**
   (:func:`audit_refresh_4ab_seed_units`):
   Wave 4 records three distinct seed quantity-unit pairs plus payment on each
   crop row: total seed used (``Q10_1``/``Q10_2``), saved/prior-season seed
   (``Q10a_1``/``Q10a_2``), purchased seed (``Q10c_1``/``Q10c_2``), and seed
   payment (``Q12``). The audit preserves all three pairs and ``Q12`` verbatim,
   separates unasked fields (``NA``) from reported zeros (``0``), counts
   missing purchase units, ``OTHER (SPECIFY)`` (``Unknown``) purchase units,
   and purchase-vs-total unit disagreements separately, and flags any unit-price
   attempt lacking a positive purchased quantity, positive payment, and
   identifiable purchase unit (``Q10c_2`` in ``{1, 2, 3, 4}``) without ever
   substituting ``Q10_2`` (total-use unit) as the denominator.

Returned ``rows`` DataFrames may carry local household/plot/crop keys when
present in the input; keep row-level frames private and share aggregate
``summary`` counts only.
"""
from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any

import numpy as np
import pandas as pd

from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root

LIQUID_UNIT_LABELS: Mapping[int, str] = MappingProxyType({
    1: "Kg",
    2: "Litre",
    3: "Millilitre",
    4: "Unknown",
})
IDENTIFIABLE_LIQUID_UNIT_CODES: frozenset[int] = frozenset({1, 2, 3})
OTHER_LIQUID_UNIT_CODE: int = 4

SEED_UNIT_LABELS: Mapping[int, str] = MappingProxyType({
    1: "Kg",
    2: "20l Bucket",
    3: "Small Cup",
    4: "Large Cup",
    5: "Unknown",
})
IDENTIFIABLE_SEED_UNIT_CODES: frozenset[int] = frozenset({1, 2, 3, 4})
OTHER_SEED_UNIT_CODE: int = 5

_SERVED_U_TO_CANONICAL: Mapping[str, str] = MappingProxyType({
    "kg": "Kg",
    "Kg": "Kg",
    "20 liter bucket": "20l Bucket",
    "20l bucket": "20l Bucket",
    "20l Bucket": "20l Bucket",
    "small cup": "Small Cup",
    "Small Cup": "Small Cup",
    "large cup": "Large Cup",
    "Large Cup": "Large Cup",
    "litre": "Litre",
    "Litre": "Litre",
    "millilitre": "Millilitre",
    "Millilitre": "Millilitre",
    "Unknown": "Unknown",
})


def _to_float_series(df: pd.DataFrame, col: str) -> pd.Series:
    """Parse a raw Stata numeric or YES/NO string column to nullable Float64."""
    raw = df[col]
    if not pd.api.types.is_numeric_dtype(raw):
        cleaned = (
            raw.astype("string")
            .str.strip()
            .str.upper()
            .replace({"": pd.NA, "YES": "1", "NO": "2"})
        )
        parsed = pd.to_numeric(cleaned, errors="coerce")
        if (parsed.isna() & cleaned.notna()).any():
            raise ValueError(f"Non-numeric value encountered in column {col!r}")
        return parsed.astype("Float64")
    parsed = pd.to_numeric(raw, errors="coerce")
    return parsed.astype("Float64")


def _to_int_code(series: pd.Series) -> pd.Series:
    """Convert whole-number Float64 codes to nullable Int64, leaving NA as NA."""
    nonnull = series.dropna()
    if len(nonnull) and not np.all(np.isclose(nonnull.to_numpy(dtype=float) % 1.0, 0.0)):
        raise ValueError("Unit or gate code column contains non-integer values")
    return series.round().astype("Int64")


def _map_unit_codes(codes: pd.Series, labels: Mapping[int, str]) -> pd.Series:
    """Map integer unit codes to canonical labels, keeping missing as <NA>."""
    mapped = codes.map(labels).astype("string")
    unmapped = codes.notna() & mapped.isna()
    if unmapped.any():
        mapped = mapped.mask(unmapped, "Unrecognized(" + codes.astype("string") + ")")
    return mapped


def _value_counts_dict(series: pd.Series) -> dict[str, int]:
    """Deterministic {label: int_count} summary excluding missing values."""
    vc = series.dropna().value_counts()
    return {str(k): int(v) for k, v in sorted(vc.items(), key=lambda kv: (-int(kv[1]), str(kv[0])))}


def _pair_counts_dict(left: pd.Series, right: pd.Series, mask: pd.Series) -> dict[tuple[str, str], int]:
    """Deterministic {(left_label, right_label): int_count} over masked rows."""
    if not bool(mask.any()):
        return {}
    pairs = pd.DataFrame({"left": left.loc[mask].astype("string"), "right": right.loc[mask].astype("string")})
    grouped = pairs.groupby(["left", "right"], dropna=False).size()
    return {
        (str(k[0]), str(k[1])): int(v)
        for k, v in sorted(grouped.items(), key=lambda kv: (str(kv[0][0]), str(kv[0][1])))
    }


def audit_refresh_3b_chemicals(
    df: pd.DataFrame,
    *,
    prefix: str = "ag3b_",
    hhid_col: str = "y4_hhid",
    plot_col: str = "plotnum",
    season: str = "short rains",
) -> dict[str, Any]:
    """Audit Section 3B (or 3A) herbicide vs pesticide responses without mutating ``df``.

    Treats ``{prefix}60/62_1/62_2/63`` as herbicide and
    ``{prefix}65a/65b_1/65b_2/65c`` as pesticide under ``season``, ignoring
    stale Stata variable-label wording and checking optional ``{prefix}61``
    separately.

    Parameters
    ----------
    df : pd.DataFrame
        Raw Section 3B (or 3A) DataFrame. Not mutated.
    prefix : str, default 'ag3b_'
        Question prefix (``'ag3b_'`` for short rains, ``'ag3a_'`` for long rains).
    hhid_col : str, default 'y4_hhid'
        Optional household identifier column to retain on row output.
    plot_col : str, default 'plotnum'
        Optional plot identifier column to retain on row output.
    season : str, default 'short rains'
        Season established by the questionnaire section, not variable labels.

    Returns
    -------
    dict[str, Any]
        ``{"rows": DataFrame, "summary": dict}`` with per-row chemical blocks
        preserved independently and aggregate counts/totals.
    """
    required = {
        f"{prefix}60",
        f"{prefix}62_1",
        f"{prefix}62_2",
        f"{prefix}63",
        f"{prefix}65a",
        f"{prefix}65b_1",
        f"{prefix}65b_2",
        f"{prefix}65c",
    }
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"audit_refresh_3b_chemicals: missing required columns {sorted(missing)}")

    q61_col = f"{prefix}61"
    q61_present = q61_col in df.columns
    q61_nonnull = int(df[q61_col].notna().sum()) if q61_present else 0

    h_gate = _to_int_code(_to_float_series(df, f"{prefix}60"))
    h_qty = _to_float_series(df, f"{prefix}62_1")
    h_unit_code = _to_int_code(_to_float_series(df, f"{prefix}62_2"))
    h_unit = _map_unit_codes(h_unit_code, LIQUID_UNIT_LABELS)
    h_val = _to_float_series(df, f"{prefix}63")

    p_gate = _to_int_code(_to_float_series(df, f"{prefix}65a"))
    p_qty = _to_float_series(df, f"{prefix}65b_1")
    p_unit_code = _to_int_code(_to_float_series(df, f"{prefix}65b_2"))
    p_unit = _map_unit_codes(p_unit_code, LIQUID_UNIT_LABELS)
    p_val = _to_float_series(df, f"{prefix}65c")

    for name, gate in ((f"{prefix}60", h_gate), (f"{prefix}65a", p_gate)):
        invalid = gate.notna() & ~gate.isin([1, 2])
        if invalid.any():
            raise ValueError(f"audit_refresh_3b_chemicals: unknown yes/no code in {name}")

    h_yes = h_gate.eq(1).fillna(False)
    h_no = h_gate.eq(2).fillna(False)
    p_yes = p_gate.eq(1).fillna(False)
    p_no = p_gate.eq(2).fillna(False)

    both = h_yes & p_yes
    h_only = h_yes & ~p_yes
    p_only = ~h_yes & p_yes
    neither = h_no & p_no
    unasked_both = h_gate.isna() & p_gate.isna()

    overlap_status = pd.Series("partial_gate", index=df.index, dtype="string")
    overlap_status = overlap_status.mask(unasked_both, "unasked")
    overlap_status = overlap_status.mask(neither, "neither")
    overlap_status = overlap_status.mask(h_only, "herbicide_only")
    overlap_status = overlap_status.mask(p_only, "pesticide_only")
    overlap_status = overlap_status.mask(both, "both")

    h_off_gate = (~h_yes) & (h_qty.notna() | h_unit_code.notna() | h_val.notna())
    p_off_gate = (~p_yes) & (p_qty.notna() | p_unit_code.notna() | p_val.notna())

    cols: dict[str, Any] = {}
    if hhid_col in df.columns:
        cols[hhid_col] = df[hhid_col].copy()
    if plot_col in df.columns:
        cols[plot_col] = df[plot_col].copy()
    cols.update({
        "season": pd.Series(season, index=df.index, dtype="string"),
        "herbicide_gate": h_gate,
        "herbicide_yes": h_gate.map({1: True, 2: False}).astype("boolean"),
        "herbicide_qty": h_qty,
        "herbicide_unit_code": h_unit_code,
        "herbicide_unit": h_unit,
        "herbicide_value": h_val,
        "pesticide_gate": p_gate,
        "pesticide_yes": p_gate.map({1: True, 2: False}).astype("boolean"),
        "pesticide_qty": p_qty,
        "pesticide_unit_code": p_unit_code,
        "pesticide_unit": p_unit,
        "pesticide_value": p_val,
        "overlap_status": overlap_status,
        "herbicide_off_gate": h_off_gate.astype(bool),
        "pesticide_off_gate": p_off_gate.astype(bool),
    })
    if q61_present:
        cols["q61_raw"] = df[q61_col].copy()
    rows = pd.DataFrame(cols, index=df.index)

    h_val_yes = h_val.loc[h_yes]
    p_val_yes = p_val.loc[p_yes]
    both_same_qty = int((h_qty.loc[both].notna() & p_qty.loc[both].notna() & h_qty.loc[both].eq(p_qty.loc[both])).sum())
    both_same_unit = int((h_unit_code.loc[both].notna() & p_unit_code.loc[both].notna() & h_unit_code.loc[both].eq(p_unit_code.loc[both])).sum())
    both_same_val = int((h_val.loc[both].notna() & p_val.loc[both].notna() & h_val.loc[both].eq(p_val.loc[both])).sum())

    summary = {
        "season": season,
        "prefix": prefix,
        "total_rows": int(len(df)),
        "q61_present": q61_present,
        "q61_nonnull": q61_nonnull,
        "herbicide_answered": int(h_gate.notna().sum()),
        "herbicide_yes": int(h_yes.sum()),
        "herbicide_no": int(h_no.sum()),
        "herbicide_unasked": int(h_gate.isna().sum()),
        "pesticide_answered": int(p_gate.notna().sum()),
        "pesticide_yes": int(p_yes.sum()),
        "pesticide_no": int(p_no.sum()),
        "pesticide_unasked": int(p_gate.isna().sum()),
        "both_yes": int(both.sum()),
        "herbicide_only": int(h_only.sum()),
        "pesticide_only": int(p_only.sum()),
        "neither_yes": int(neither.sum()),
        "unasked_both": int(unasked_both.sum()),
        "herbicide_off_gate": int(h_off_gate.sum()),
        "pesticide_off_gate": int(p_off_gate.sum()),
        "herbicide_qty_positive": int(h_qty.loc[h_yes].gt(0).fillna(False).sum()),
        "herbicide_value_positive": int(h_val_yes.gt(0).fillna(False).sum()),
        "herbicide_value_zero": int(h_val_yes.eq(0).fillna(False).sum()),
        "herbicide_value_missing": int(h_val_yes.isna().sum()),
        "herbicide_value_sum": float(h_val_yes.sum(min_count=1)) if h_val_yes.notna().any() else 0.0,
        "herbicide_unit_counts": _value_counts_dict(h_unit.loc[h_yes]),
        "pesticide_qty_positive": int(p_qty.loc[p_yes].gt(0).fillna(False).sum()),
        "pesticide_value_positive": int(p_val_yes.gt(0).fillna(False).sum()),
        "pesticide_value_zero": int(p_val_yes.eq(0).fillna(False).sum()),
        "pesticide_value_missing": int(p_val_yes.isna().sum()),
        "pesticide_value_sum": float(p_val_yes.sum(min_count=1)) if p_val_yes.notna().any() else 0.0,
        "pesticide_unit_counts": _value_counts_dict(p_unit.loc[p_yes]),
        "both_herbicide_value_sum": float(h_val.loc[both].sum(min_count=1)) if h_val.loc[both].notna().any() else 0.0,
        "both_pesticide_value_sum": float(p_val.loc[both].sum(min_count=1)) if p_val.loc[both].notna().any() else 0.0,
        "both_herbicide_unit_counts": _value_counts_dict(h_unit.loc[both]),
        "both_pesticide_unit_counts": _value_counts_dict(p_unit.loc[both]),
        "both_same_qty": both_same_qty,
        "both_same_unit": both_same_unit,
        "both_same_value": both_same_val,
    }
    return {"rows": rows, "summary": summary}


def audit_refresh_4ab_seed_units(
    df: pd.DataFrame,
    *,
    prefix: str = "ag4a_",
    hhid_col: str = "y4_hhid",
    plot_col: str = "plotnum",
    crop_col: str = "zaocode",
    season: str = "long rains",
) -> dict[str, Any]:
    """Audit Section 4A/4B seed quantity-unit pairs and purchase price eligibility.

    Preserves all three seed quantity-unit pairs (total ``Q10``, saved/prior-season
    ``Q10a``, purchased ``Q10c``) and payment ``Q12`` verbatim without mutating
    ``df``. Counts missing purchase units, ``OTHER (SPECIFY)`` (``Unknown``)
    purchase units, and unit disagreements against ``Q10_2`` separately, and
    computes ``purchase_unit_price`` only when ``Q10c_1 > 0``, ``Q12 > 0``, and
    ``Q10c_2`` names an identifiable physical unit (codes ``1..4``). Never
    substitutes ``Q10_2`` for a missing or ``OTHER`` purchase unit.

    Parameters
    ----------
    df : pd.DataFrame
        Raw Section 4A or 4B DataFrame. Not mutated.
    prefix : str, default 'ag4a_'
        Question prefix (``'ag4a_'`` for long rains, ``'ag4b_'`` for short rains).
    hhid_col : str, default 'y4_hhid'
        Optional household identifier column to retain on row output.
    plot_col : str, default 'plotnum'
        Optional plot identifier column to retain on row output.
    crop_col : str, default 'zaocode'
        Optional crop code column used to distinguish coded crop rows from
        uncoded roster slots.
    season : str, default 'long rains'
        Season established by the questionnaire section.

    Returns
    -------
    dict[str, Any]
        ``{"rows": DataFrame, "summary": dict}`` with all three seed pairs,
        unit-disagreement and missing-unit flags, and purchase price eligibility.
    """
    required = {
        f"{prefix}10_1",
        f"{prefix}10_2",
        f"{prefix}10a_1",
        f"{prefix}10a_2",
        f"{prefix}10c_1",
        f"{prefix}10c_2",
        f"{prefix}12",
    }
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"audit_refresh_4ab_seed_units: missing required columns {sorted(missing)}")

    total_qty = _to_float_series(df, f"{prefix}10_1")
    total_unit_code = _to_int_code(_to_float_series(df, f"{prefix}10_2"))
    total_unit = _map_unit_codes(total_unit_code, SEED_UNIT_LABELS)

    saved_qty = _to_float_series(df, f"{prefix}10a_1")
    saved_unit_code = _to_int_code(_to_float_series(df, f"{prefix}10a_2"))
    saved_unit = _map_unit_codes(saved_unit_code, SEED_UNIT_LABELS)

    purch_qty = _to_float_series(df, f"{prefix}10c_1")
    purch_unit_code = _to_int_code(_to_float_series(df, f"{prefix}10c_2"))
    purch_unit = _map_unit_codes(purch_unit_code, SEED_UNIT_LABELS)

    payment = _to_float_series(df, f"{prefix}12")

    if crop_col in df.columns:
        has_crop_code = df[crop_col].notna()
    else:
        has_crop_code = pd.Series(True, index=df.index, dtype=bool)

    any_seed_answer = (
        total_qty.notna()
        | total_unit_code.notna()
        | saved_qty.notna()
        | saved_unit_code.notna()
        | purch_qty.notna()
        | purch_unit_code.notna()
        | payment.notna()
    )

    total_pos = total_qty.gt(0).fillna(False)
    total_zero = total_qty.eq(0).fillna(False)
    total_unasked = total_qty.isna()

    saved_pos = saved_qty.gt(0).fillna(False)
    saved_zero = saved_qty.eq(0).fillna(False)
    saved_unasked = saved_qty.isna()

    purch_pos = purch_qty.gt(0).fillna(False)
    purch_zero = purch_qty.eq(0).fillna(False)
    purch_unasked = purch_qty.isna()

    pay_pos = payment.gt(0).fillna(False)
    pay_zero = payment.eq(0).fillna(False)
    pay_unasked = payment.isna()

    purch_u_missing = purch_pos & purch_unit_code.isna()
    purch_u_other = purch_pos & purch_unit_code.eq(OTHER_SEED_UNIT_CODE).fillna(False)
    purch_u_identifiable = purch_pos & purch_unit_code.isin(IDENTIFIABLE_SEED_UNIT_CODES).fillna(False)
    purch_u_agrees_total = (
        purch_pos
        & purch_unit_code.notna()
        & total_unit_code.notna()
        & purch_unit_code.eq(total_unit_code).fillna(False)
    )
    purch_u_disagrees_total = (
        purch_pos
        & purch_unit_code.notna()
        & total_unit_code.notna()
        & purch_unit_code.ne(total_unit_code).fillna(False)
    )

    saved_u_missing = saved_pos & saved_unit_code.isna()
    saved_u_other = saved_pos & saved_unit_code.eq(OTHER_SEED_UNIT_CODE).fillna(False)
    saved_u_disagrees_total = (
        saved_pos
        & saved_unit_code.notna()
        & total_unit_code.notna()
        & saved_unit_code.ne(total_unit_code).fillna(False)
    )

    price_attempted = purch_pos | pay_pos
    price_eligible = purch_pos & pay_pos & purch_u_identifiable
    price_attempt_lacks_purchase_unit = price_attempted & ~purch_u_identifiable

    reason = pd.Series("no_purchase", index=df.index, dtype="string")
    reason = reason.mask(pay_pos & ~purch_pos, "missing_purchase_qty")
    reason = reason.mask(purch_pos & purch_unit_code.isna() & pay_pos, "missing_purchase_unit")
    reason = reason.mask(purch_pos & purch_unit_code.isna() & ~pay_pos, "missing_purchase_unit_and_payment")
    reason = reason.mask(purch_pos & purch_u_other & pay_pos, "other_unspecified_purchase_unit")
    reason = reason.mask(
        purch_pos & purch_u_other & ~pay_pos,
        "other_unspecified_purchase_unit_and_no_positive_payment",
    )
    reason = reason.mask(
        purch_pos & purch_unit_code.notna() & ~purch_u_identifiable & ~purch_u_other,
        "unrecognized_purchase_unit",
    )
    reason = reason.mask(purch_pos & purch_u_identifiable & pay_zero, "zero_payment")
    reason = reason.mask(purch_pos & purch_u_identifiable & pay_unasked, "missing_payment")
    reason = reason.mask(price_eligible, "eligible")

    unit_price = pd.Series(pd.NA, index=df.index, dtype="Float64")
    unit_price = unit_price.mask(price_eligible, payment / purch_qty)
    price_unit = pd.Series(pd.NA, index=df.index, dtype="string").mask(price_eligible, purch_unit)

    cols: dict[str, Any] = {}
    if hhid_col in df.columns:
        cols[hhid_col] = df[hhid_col].copy()
    if plot_col in df.columns:
        cols[plot_col] = df[plot_col].copy()
    if crop_col in df.columns:
        cols[crop_col] = df[crop_col].copy()
    cols.update({
        "season": pd.Series(season, index=df.index, dtype="string"),
        "has_crop_code": has_crop_code.astype(bool),
        "total_qty": total_qty,
        "total_unit_code": total_unit_code,
        "total_unit": total_unit,
        "saved_qty": saved_qty,
        "saved_unit_code": saved_unit_code,
        "saved_unit": saved_unit,
        "purchased_qty": purch_qty,
        "purchased_unit_code": purch_unit_code,
        "purchased_unit": purch_unit,
        "payment": payment,
        "purchased_positive": purch_pos.astype(bool),
        "purchased_zero": purch_zero.astype(bool),
        "purchased_unasked": purch_unasked.astype(bool),
        "purchase_unit_agrees_total": purch_u_agrees_total.astype(bool),
        "purchase_unit_disagrees_total": purch_u_disagrees_total.astype(bool),
        "purchase_unit_missing": purch_u_missing.astype(bool),
        "purchase_unit_other": purch_u_other.astype(bool),
        "purchase_unit_identifiable": purch_u_identifiable.astype(bool),
        "saved_unit_disagrees_total": saved_u_disagrees_total.astype(bool),
        "saved_unit_missing": saved_u_missing.astype(bool),
        "saved_unit_other": saved_u_other.astype(bool),
        "price_attempted": price_attempted.astype(bool),
        "price_eligible": price_eligible.astype(bool),
        "price_attempt_lacks_purchase_unit": price_attempt_lacks_purchase_unit.astype(bool),
        "price_ineligible_reason": reason,
        "purchase_unit_price": unit_price,
        "purchase_price_unit": price_unit,
    })
    rows = pd.DataFrame(cols, index=df.index)

    coded = has_crop_code.astype(bool)
    summary = {
        "season": season,
        "prefix": prefix,
        "total_rows": int(len(df)),
        "coded_crop_rows": int(coded.sum()),
        "uncoded_rows": int((~coded).sum()),
        "uncoded_rows_with_seed_answer": int((~coded & any_seed_answer).sum()),
        "total_qty_positive": int(total_pos.sum()),
        "total_qty_zero": int(total_zero.sum()),
        "total_qty_unasked_coded": int((coded & total_unasked).sum()),
        "total_unit_other_coded": int((coded & total_unit_code.eq(OTHER_SEED_UNIT_CODE).fillna(False)).sum()),
        "saved_qty_positive": int(saved_pos.sum()),
        "saved_qty_positive_coded": int((coded & saved_pos).sum()),
        "saved_qty_zero": int(saved_zero.sum()),
        "saved_qty_unasked_coded": int((coded & saved_unasked).sum()),
        "saved_unit_disagrees_total": int(saved_u_disagrees_total.sum()),
        "saved_unit_missing_on_positive": int(saved_u_missing.sum()),
        "saved_unit_other_on_positive": int(saved_u_other.sum()),
        "saved_disagreement_pairs": _pair_counts_dict(total_unit, saved_unit, saved_u_disagrees_total),
        "purchased_qty_positive": int(purch_pos.sum()),
        "purchased_qty_zero": int(purch_zero.sum()),
        "purchased_qty_zero_coded": int((coded & purch_zero).sum()),
        "purchased_qty_unasked_coded": int((coded & purch_unasked).sum()),
        "purchase_unit_agrees_total": int(purch_u_agrees_total.sum()),
        "purchase_unit_disagrees_total": int(purch_u_disagrees_total.sum()),
        "purchase_unit_missing_on_positive": int(purch_u_missing.sum()),
        "purchase_unit_other_on_positive": int(purch_u_other.sum()),
        "purchase_unit_identifiable_on_positive": int(purch_u_identifiable.sum()),
        "purchase_disagreement_pairs": _pair_counts_dict(total_unit, purch_unit, purch_u_disagrees_total),
        "payment_positive": int(pay_pos.sum()),
        "payment_zero": int(pay_zero.sum()),
        "payment_unasked_on_positive_purchase": int((purch_pos & pay_unasked).sum()),
        "payment_positive_without_positive_purchase": int((pay_pos & ~purch_pos).sum()),
        "payment_sum": float(payment.sum(min_count=1)) if payment.notna().any() else 0.0,
        "price_attempted": int(price_attempted.sum()),
        "price_eligible": int(price_eligible.sum()),
        "price_attempt_lacks_purchase_unit": int(price_attempt_lacks_purchase_unit.sum()),
        "price_reason_counts": _value_counts_dict(reason),
    }
    return {"rows": rows, "summary": summary}


def verify_served_2014_15_plot_inputs(served: pd.DataFrame) -> dict[str, Any]:
    """Verify GH #2118 invariants on a served Tanzania 2014-15 ``plot_inputs`` frame.

    Accepts either a wave-level frame (``Country('Tanzania')['2014-15'].plot_inputs()``)
    or a country-level frame filtered to ``t == '2014-15'``. Does not mutate ``served``.
    """
    data = served.reset_index()
    if "t" in data.columns:
        data = data[data["t"].astype("string").eq("2014-15")].copy()

    required = {
        "i",
        "plot_id",
        "input",
        "u",
        "season",
        "Quantity",
        "Quantity_purchased",
        "Unit_purchased",
        "Value_purchased",
        "SourceMember",
    }
    missing = required - set(data.columns)
    if missing:
        raise ValueError(f"verify_served_2014_15_plot_inputs: missing required columns {sorted(missing)}")

    u_canon = data["u"].astype("string").map(lambda x: _SERVED_U_TO_CANONICAL.get(str(x), str(x)) if pd.notna(x) else pd.NA).astype("string")
    up_canon = data["Unit_purchased"].astype("string").map(
        lambda x: _SERVED_U_TO_CANONICAL.get(str(x), str(x)) if pd.notna(x) else pd.NA
    ).astype("string")
    data = data.assign(_u_canon=u_canon, _up_canon=up_canon)

    out: dict[str, Any] = {"chemicals_3b": {}, "seed_4ab": {}}
    for catalog, label in (("2862", "refresh"), ("3455", "extended")):
        sub = data[data["SourceMember"].astype("string").str.startswith(f"{catalog}/")]

        short = sub[sub["season"].astype("string").eq("short rains")]
        herb = short[short["input"].astype("string").eq("Herbicide")]
        pest = short[short["input"].astype("string").eq("Pesticide")]
        both = herb.merge(pest, on=["i", "plot_id"], suffixes=("_herb", "_pest"), validate="one_to_one")
        out["chemicals_3b"][label] = {
            "catalog": catalog,
            "herbicide_rows": int(len(herb)),
            "herbicide_value_sum": float(herb["Value_purchased"].sum(min_count=1)) if len(herb) else 0.0,
            "herbicide_units": _value_counts_dict(herb["_u_canon"]),
            "pesticide_rows": int(len(pest)),
            "pesticide_value_sum": float(pest["Value_purchased"].sum(min_count=1)) if len(pest) else 0.0,
            "pesticide_units": _value_counts_dict(pest["_u_canon"]),
            "both_overlap_plots": int(len(both)),
            "both_herbicide_value_sum": float(both["Value_purchased_herb"].sum(min_count=1)) if len(both) else 0.0,
            "both_pesticide_value_sum": float(both["Value_purchased_pest"].sum(min_count=1)) if len(both) else 0.0,
        }

        for seas_key, seas_val in (("4a_long", "long rains"), ("4b_short", "short rains")):
            seed = sub[sub["input"].astype("string").eq("Seed") & sub["season"].astype("string").eq(seas_val)]
            qty_p = pd.to_numeric(seed["Quantity_purchased"], errors="coerce")
            val_p = pd.to_numeric(seed["Value_purchased"], errors="coerce")
            pos_p = qty_p.gt(0).fillna(False)
            pos_v = val_p.gt(0).fillna(False)
            up = seed["_up_canon"]
            uc = seed["_u_canon"]
            diff = pos_p & up.notna() & uc.notna() & up.ne(uc).fillna(False)
            miss_u = pos_p & up.isna()
            other_u = pos_p & up.eq("Unknown").fillna(False)
            identifiable_u = pos_p & up.notna() & up.ne("Unknown").fillna(False)
            eligible = pos_p & pos_v & identifiable_u
            out["seed_4ab"][f"{label}_{seas_key}"] = {
                "catalog": catalog,
                "season": seas_val,
                "seed_rows": int(len(seed)),
                "purchased_qty_positive": int(pos_p.sum()),
                "unit_disagrees_u": int(diff.sum()),
                "unit_purchased_missing_on_positive": int(miss_u.sum()),
                "unit_purchased_unknown_on_positive": int(other_u.sum()),
                "payment_positive_without_positive_purchase": int((pos_v & ~pos_p).sum()),
                "price_eligible": int(eligible.sum()),
                "disagreement_pairs": _pair_counts_dict(uc, up, diff),
            }
    return out


def audit_tanzania_refresh_inputs_held(
    *,
    include_extended: bool = True,
    include_served: bool = True,
) -> dict[str, Any]:
    """Run the full GH #2118 audit against held Tanzania 2014-15 source files.

    Reads raw Stata files via ``get_dataframe(..., convert_categoricals=False)``
    through ``countries_root()`` (no direct ``pd.read_stata`` or DVC CLI calls).
    When ``include_served=True``, verifies ``Country('Tanzania')['2014-15'].plot_inputs()``
    (staying strictly within the ``2008-15`` + ``2014-15-EXT`` L1 cache scope).
    """
    tza_root = countries_root() / "Tanzania"
    ext_dir = "TZA_2014_NPS-R4_v03_M_v03_A_EXT_STATA11"

    def _read(wave_folder: str, rel: str) -> pd.DataFrame:
        return get_dataframe(str(tza_root / wave_folder / "Data" / rel), convert_categoricals=False)

    raw_results: dict[str, Any] = {
        "refresh_3a": audit_refresh_3b_chemicals(
            _read("2008-15", "NPS-R4/ag_sec_3a.dta"), prefix="ag3a_", season="long rains"
        ),
        "refresh_3b": audit_refresh_3b_chemicals(
            _read("2008-15", "NPS-R4/ag_sec_3b.dta"), prefix="ag3b_", season="short rains"
        ),
        "refresh_4a": audit_refresh_4ab_seed_units(
            _read("2008-15", "NPS-R4/ag_sec_4a.dta"), prefix="ag4a_", season="long rains"
        ),
        "refresh_4b": audit_refresh_4ab_seed_units(
            _read("2008-15", "NPS-R4/ag_sec_4b.dta"), prefix="ag4b_", season="short rains"
        ),
    }

    if include_extended:
        raw_results["extended_3a"] = audit_refresh_3b_chemicals(
            _read("2014-15-EXT", f"{ext_dir}/ag_sec_3a.DTA"), prefix="ag3a_", season="long rains"
        )
        raw_results["extended_3b"] = audit_refresh_3b_chemicals(
            _read("2014-15-EXT", f"{ext_dir}/ag_sec_3b.DTA"), prefix="ag3b_", season="short rains"
        )
        raw_results["extended_4a"] = audit_refresh_4ab_seed_units(
            _read("2014-15-EXT", f"{ext_dir}/ag_sec_4a.DTA"), prefix="ag4a_", season="long rains"
        )
        raw_results["extended_4b"] = audit_refresh_4ab_seed_units(
            _read("2014-15-EXT", f"{ext_dir}/ag_sec_4b.DTA"), prefix="ag4b_", season="short rains"
        )

    result: dict[str, Any] = {"raw": raw_results}
    if include_served:
        from lsms_library.country import Country

        tza = Country("Tanzania", preload_panel_ids=False)
        served_2014 = tza["2014-15"].plot_inputs()
        result["served"] = verify_served_2014_15_plot_inputs(served_2014)
    return result
