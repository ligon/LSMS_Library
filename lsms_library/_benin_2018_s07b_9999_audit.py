"""Read-only audit helpers for GH #2066 (Benin 2018-19 Section 7B ``9,999`` bill).

Audits the single ``s07bq08 == 9999`` last-purchase bill in Benin ``2018-19``
Section 7B (``s07b_me_ben2018.dta``) and the restricted product cross-check
against ``ehcvm_conso_ben2018.dta``, without mutating ``s07bq08`` or any served
``Benin`` ``food_acquired`` table.

This module sits at top-level ``lsms_library/`` and is NOT imported by any
country or wave builder, so adding it moves zero ``Benin`` cache hashes.

Privacy rule: all returned audit summaries and candidate records report
anonymized product/unit/aggregate statistics only — never ``grappe``,
``menage``, or ``hhid`` identifiers.
"""
from __future__ import annotations

from collections.abc import Iterable, Mapping
import re
import unicodedata

import numpy as np
import pandas as pd

from lsms_library.ehcvm import (
    _keys as _ehcvm_unit_keys,
    derive_ehcvm_purchase_value,
    unit_match,
)
from lsms_library.local_tools import get_dataframe
from lsms_library.paths import countries_root


COUNTRY = "Benin"
WAVE = "2018-19"
S07B_FILE = "2018-19/Data/s07b_me_ben2018.dta"
CONSO_FILE = "2018-19/Data/ehcvm_conso_ben2018.dta"
DERIVATION_KEY = "Benin::food_acquired::7day-purchase-at-last-purchase-unit-value"
TARGET_BILL = 9999

DEFAULT_NEIGHBORS: tuple[int, ...] = (
    99,
    998,
    999,
    1000,
    9995,
    9996,
    9997,
    9998,
    9999,
    10000,
    10001,
    10002,
    10003,
    10004,
    10005,
    99998,
    99999,
)

_GENERIC_SLOT_RE = re.compile(r"\b(?:type\s+\d+|locales\s+\d+|importe\s+\d+)\b")
_STOPWORDS = frozenset({"de", "du", "des", "d", "et", "en", "au", "aux", "a", "la", "le", "les", "ou", "etc", "n"})


def normalize_product_label(label: object) -> str:
    """Normalize an EHCVM French product label for exact same-code comparison.

    Repairs UTF-8-as-Latin-1 mojibake (including the Stata-115 broken ``œ``
    ligature in ``'Viande de bÅ__uf'``), expands ``œ``/``æ`` ligatures, folds
    diacritics via NFKD, lowercases, and collapses non-alphanumeric runs to
    single spaces.
    """
    if label is None or (not isinstance(label, str) and pd.isna(label)):
        return ""
    s = str(label).strip()
    if not s:
        return ""
    try:
        s = s.encode("latin-1").decode("utf-8")
    except (UnicodeEncodeError, UnicodeDecodeError):
        pass
    # Stata-115 value label for code 23 stores the cp1252/UTF-8 oe ligature as 'Å__'.
    s = s.replace("\u00c5\u0093", "oe").replace("\u00c5__", "oe")
    s = (
        s.replace("\u0153", "oe")
        .replace("\u0152", "oe")
        .replace("\u00e6", "ae")
        .replace("\u00c6", "ae")
    )
    s = unicodedata.normalize("NFKD", s)
    s = "".join(ch for ch in s if not unicodedata.combining(ch))
    return re.sub(r"[^a-z0-9]+", " ", s.lower()).strip()


def _classify_unmatched(
    s07b_norm: str,
    conso_raw: str | None,
    conso_norm: str,
    conso_codes_for_s07b_norm: list[int],
) -> str:
    if conso_raw is None:
        return "missing_code_in_conso"
    if conso_norm == s07b_norm and len(conso_codes_for_s07b_norm) > 1:
        return "non_unique_conso_label"
    if conso_codes_for_s07b_norm:
        return "shifted_code"
    if _GENERIC_SLOT_RE.search(conso_norm):
        return "genericized_slot_label"
    s_tokens = {t for t in s07b_norm.split() if t not in _STOPWORDS}
    c_tokens = {t for t in conso_norm.split() if t not in _STOPWORDS}
    if c_tokens and (c_tokens <= s_tokens or s_tokens <= c_tokens):
        return "shortened_or_reworded"
    # Check meaningful shared content tokens (excluding generic 'huile' alone
    # so 'Huile de soja' vs 'Huile de palme raffinee' classifies as distinct).
    shared = (s_tokens & c_tokens) - {"huile", "autres", "autre"}
    if shared:
        return "shortened_or_reworded"
    return "distinct_label"


def align_s07b_conso_labels(
    s07b_labels: Mapping[int, str],
    conso_labels: Mapping[int, str],
) -> dict[str, object]:
    """Compare Section 7B (``s07bq01``) and ``ehcvm_conso`` (``codpr``) labels.

    A code is admitted as a verified same-code match only when:
    1. Its normalized ``s07bq01`` label is non-empty;
    2. ``codpr`` carries the exact same integer code with the identical
       normalized label; and
    3. That normalized label is unique across all ``ehcvm_conso`` ``codpr``
       entries.
    """
    s07b_map = {int(k): str(v) for k, v in s07b_labels.items()}
    conso_map = {int(k): str(v) for k, v in conso_labels.items()}

    conso_norm_to_codes: dict[str, list[int]] = {}
    for code, raw_lbl in sorted(conso_map.items()):
        nl = normalize_product_label(raw_lbl)
        if nl:
            conso_norm_to_codes.setdefault(nl, []).append(code)

    rows = []
    matched_codes: list[int] = []
    unmatched_codes: list[int] = []
    reason_counts: dict[str, int] = {}

    for code in sorted(s07b_map):
        s_raw = s07b_map[code]
        s_norm = normalize_product_label(s_raw)
        c_raw = conso_map.get(code)
        c_norm = normalize_product_label(c_raw) if c_raw is not None else ""
        conso_hits = conso_norm_to_codes.get(s_norm, [])
        is_match = bool(s_norm) and (c_norm == s_norm) and (len(conso_hits) == 1)
        if is_match:
            matched_codes.append(code)
            reason = "matched_same_code_unique"
        else:
            unmatched_codes.append(code)
            reason = _classify_unmatched(s_norm, c_raw, c_norm, conso_hits)
        reason_counts[reason] = reason_counts.get(reason, 0) + 1
        rows.append(
            {
                "code": code,
                "s07b_label": s_raw,
                "conso_label": c_raw,
                "s07b_norm": s_norm,
                "conso_norm": c_norm,
                "matched_same_code_unique": is_match,
                "reason": reason,
                "conso_codes_for_s07b_norm": tuple(conso_hits),
            }
        )

    table = pd.DataFrame(rows).set_index("code") if rows else pd.DataFrame(
        columns=[
            "s07b_label",
            "conso_label",
            "s07b_norm",
            "conso_norm",
            "matched_same_code_unique",
            "reason",
            "conso_codes_for_s07b_norm",
        ]
    )
    return {
        "total_s07b_codes": len(s07b_map),
        "matched_count": len(matched_codes),
        "unmatched_count": len(unmatched_codes),
        "matched_codes": tuple(matched_codes),
        "unmatched_codes": tuple(unmatched_codes),
        "reason_counts": reason_counts,
        "table": table,
    }


def _opt_float(val: object) -> float | None:
    if val is None or pd.isna(val):
        return None
    return float(val)


def _opt_int(val: object) -> int | None:
    if val is None or pd.isna(val):
        return None
    return int(val)


def screen_s07bq08_candidates(
    df: pd.DataFrame,
    *,
    target: int = TARGET_BILL,
    neighbors: Iterable[int] = DEFAULT_NEIGHBORS,
    value_labels: Mapping[object, object] | None = None,
    labeled_df: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Screen ``s07bq08`` for sentinel-shaped bills, neighbor digits, and peer ratios.

    Pure and non-mutating: ``df`` and ``labeled_df`` are never modified, and no
    household identifier column (``grappe``, ``menage``, ``hhid``) is included
    in the returned summary.
    """
    if "s07bq08" not in df.columns:
        raise ValueError("screen_s07bq08_candidates: missing required column 's07bq08'")

    s8 = pd.to_numeric(df["s07bq08"], errors="coerce")
    pos = s8[s8 > 0]
    neighbor_list = tuple(int(n) for n in neighbors)
    neighbor_counts = {n: int((s8 == n).sum()) for n in neighbor_list}

    off5 = pos[(pos % 5) != 0]
    non_int = pos[(pos % 1) != 0]
    pos_int = pos[(pos % 1) == 0]
    int_off5 = pos_int[(pos_int % 5) != 0]
    int_off5_counts = {int(k): int(v) for k, v in int_off5.value_counts().sort_index().items()}

    has_target_label = bool(value_labels) and any(
        _opt_int(k) == target for k in value_labels
    )

    candidates: list[dict[str, object]] = []
    hit_indices = df.index[s8 == target].tolist()
    has_detail_cols = {
        "s07bq01",
        "s07bq03a",
        "s07bq03b",
        "s07bq03c",
        "s07bq04",
        "s07bq05",
        "s07bq07a",
        "s07bq07b",
        "s07bq07c",
    } <= set(df.columns)

    if hit_indices and has_detail_cols:
        unit_src = labeled_df if labeled_df is not None else df
        for idx in hit_indices:
            row = df.loc[idx]
            lrow = unit_src.loc[idx]
            q03a = float(row["s07bq03a"]) if pd.notna(row["s07bq03a"]) else 0.0
            q04 = float(row["s07bq04"]) if pd.notna(row["s07bq04"]) else 0.0
            q05 = float(row["s07bq05"]) if pd.notna(row["s07bq05"]) else 0.0
            pqty = max(q03a - q04 - q05, 0.0)
            q07a = _opt_float(row["s07bq07a"])
            q08 = float(row["s07bq08"])
            implied_uv = (q08 / q07a) if (q07a is not None and q07a > 0) else None

            ku_cons = _ehcvm_unit_keys([lrow["s07bq03b"]]).iloc[0]
            ku_purch = _ehcvm_unit_keys([lrow["s07bq07b"]]).iloc[0]
            ks_cons = _ehcvm_unit_keys([lrow["s07bq03c"]]).iloc[0]
            ks_purch = _ehcvm_unit_keys([lrow["s07bq07c"]]).iloc[0]
            unit_code_matches = (ku_cons is not None) and (ku_cons == ku_purch)
            unit_size_matches = (ks_cons is not None) and (ks_cons == ks_purch)
            units_compatible = bool(
                unit_match(
                    [lrow["s07bq03b"]],
                    [lrow["s07bq03c"]],
                    [lrow["s07bq07b"]],
                    [lrow["s07bq07c"]],
                ).iloc[0]
            )
            derived_exp = derive_ehcvm_purchase_value(
                pqty,
                lrow["s07bq03b"],
                lrow["s07bq03c"],
                row["s07bq07a"],
                lrow["s07bq07b"],
                lrow["s07bq07c"],
                q08,
            )

            peer_mask = (
                df["s07bq01"].eq(row["s07bq01"])
                & df["s07bq07b"].eq(row["s07bq07b"])
                & df["s07bq07c"].eq(row["s07bq07c"])
                & pd.to_numeric(df["s07bq08"], errors="coerce").gt(0)
                & pd.to_numeric(df["s07bq07a"], errors="coerce").gt(0)
            )
            peers = df.loc[peer_mask].drop(index=idx, errors="ignore")
            peer_count = int(len(peers))
            if peer_count > 0:
                peer_bills = pd.to_numeric(peers["s07bq08"], errors="coerce")
                peer_qtys = pd.to_numeric(peers["s07bq07a"], errors="coerce")
                peer_uvs = peer_bills / peer_qtys
                peer_median_bill = float(peer_bills.median())
                peer_median_uv = float(peer_uvs.median())
                bill_ratio = q08 / peer_median_bill if peer_median_bill > 0 else None
                uv_ratio = (
                    implied_uv / peer_median_uv
                    if (implied_uv is not None and peer_median_uv > 0)
                    else None
                )
            else:
                peer_median_bill = None
                peer_median_uv = None
                bill_ratio = None
                uv_ratio = None

            candidates.append(
                {
                    "product_code": _opt_int(row["s07bq01"]),
                    "product_label": (
                        str(labeled_df.loc[idx, "s07bq01"])
                        if (labeled_df is not None and "s07bq01" in labeled_df.columns)
                        else None
                    ),
                    "vague": _opt_int(row["vague"]) if "vague" in df.columns else None,
                    "consumption_qty": _opt_float(row["s07bq03a"]),
                    "consumption_unit_code": _opt_int(row["s07bq03b"]),
                    "consumption_unit_label": (
                        str(labeled_df.loc[idx, "s07bq03b"])
                        if (labeled_df is not None and "s07bq03b" in labeled_df.columns)
                        else None
                    ),
                    "consumption_size_code": _opt_int(row["s07bq03c"]),
                    "consumption_size_label": (
                        str(labeled_df.loc[idx, "s07bq03c"])
                        if (labeled_df is not None and "s07bq03c" in labeled_df.columns)
                        else None
                    ),
                    "own_production_qty": _opt_float(row["s07bq04"]),
                    "gift_qty": _opt_float(row["s07bq05"]),
                    "purchased_qty_7d": float(pqty),
                    "last_purchase_qty": q07a,
                    "last_purchase_unit_code": _opt_int(row["s07bq07b"]),
                    "last_purchase_unit_label": (
                        str(labeled_df.loc[idx, "s07bq07b"])
                        if (labeled_df is not None and "s07bq07b" in labeled_df.columns)
                        else None
                    ),
                    "last_purchase_size_code": _opt_int(row["s07bq07c"]),
                    "last_purchase_size_label": (
                        str(labeled_df.loc[idx, "s07bq07c"])
                        if (labeled_df is not None and "s07bq07c" in labeled_df.columns)
                        else None
                    ),
                    "last_purchase_value": q08,
                    "implied_last_purchase_unit_value": implied_uv,
                    "unit_code_matches": bool(unit_code_matches),
                    "unit_size_matches": bool(unit_size_matches),
                    "units_compatible": units_compatible,
                    "derived_7d_expenditure": None if pd.isna(derived_exp) else float(derived_exp),
                    "derived_7d_expenditure_is_na": bool(pd.isna(derived_exp)),
                    "peer_count": peer_count,
                    "peer_median_bill": peer_median_bill,
                    "bill_ratio_to_peer_median": bill_ratio,
                    "peer_median_unit_value": peer_median_uv,
                    "unit_value_ratio_to_peer_median": uv_ratio,
                    "peer_count_lt_10": peer_count < 10,
                    "unit_value_ratio_gt_10x": bool(uv_ratio is not None and uv_ratio > 10.0),
                }
            )

    return {
        "target": int(target),
        "total_rows": int(len(df)),
        "non_null_count": int(s8.notna().sum()),
        "positive_count": int(len(pos)),
        "zero_count": int((s8 == 0).sum()),
        "negative_count": int((s8 < 0).sum()),
        "min_positive": float(pos.min()) if len(pos) else None,
        "max_positive": float(pos.max()) if len(pos) else None,
        "dtype": str(df["s07bq08"].dtype),
        "has_target_value_label": has_target_label,
        "target_count": int(len(hit_indices)),
        "neighbor_counts": neighbor_counts,
        "positive_off_5_grid_count": int(len(off5)),
        "positive_non_integer_count": int(len(non_int)),
        "positive_integer_off_5_grid_counts": int_off5_counts,
        "candidates": candidates,
    }


def audit_restricted_conso_crosscheck(
    s07b_num: pd.DataFrame,
    s07b_cat: pd.DataFrame,
    conso_num: pd.DataFrame,
    matched_codes: Iterable[int],
    *,
    target: int = TARGET_BILL,
) -> dict[str, object]:
    """Cross-check ``s07b`` against ``ehcvm_conso`` on verified same-code products.

    Restricts all joins strictly to ``matched_codes``.  Measures:
    1. Agreement on compatible-unit positive 7-day purchase valuations
       (annualized by ``365 / 7``) against ``ehcvm_conso`` ``modep == 1``;
    2. For each ``s07bq08 == target`` row, whether ``ehcvm_conso`` holds a
       positive ``modep == 1`` entry and whether mismatched-unit peers in the
       same ``(region, milieu, vague, product, consumption unit, consumption
       size)`` cell share a single constant imputed consumption-unit rate
       (proving ``depan`` cannot invert or validate ``s07bq08``).

    Returns anonymized aggregate metrics only (zero household IDs).
    """
    req_s07b = {
        "grappe",
        "menage",
        "s07bq01",
        "s07bq03a",
        "s07bq03b",
        "s07bq03c",
        "s07bq04",
        "s07bq05",
        "s07bq07a",
        "s07bq07b",
        "s07bq07c",
        "s07bq08",
    }
    req_conso = {"grappe", "menage", "codpr", "modep", "depan"}
    if not (req_s07b <= set(s07b_num.columns)):
        raise ValueError(f"s07b_num missing columns: {sorted(req_s07b - set(s07b_num.columns))}")
    if not (req_conso <= set(conso_num.columns)):
        raise ValueError(f"conso_num missing columns: {sorted(req_conso - set(conso_num.columns))}")

    code_set = {int(c) for c in matched_codes}
    in_matched = s07b_num[s07b_num["s07bq01"].isin(code_set)].copy()
    in_matched_cat = s07b_cat.loc[in_matched.index]

    pqty = (
        pd.to_numeric(in_matched["s07bq03a"], errors="coerce").fillna(0.0)
        - pd.to_numeric(in_matched["s07bq04"], errors="coerce").fillna(0.0)
        - pd.to_numeric(in_matched["s07bq05"], errors="coerce").fillna(0.0)
    ).clip(lower=0.0)
    derived = derive_ehcvm_purchase_value(
        pqty,
        in_matched_cat["s07bq03b"],
        in_matched_cat["s07bq03c"],
        in_matched["s07bq07a"],
        in_matched_cat["s07bq07b"],
        in_matched_cat["s07bq07c"],
        in_matched["s07bq08"],
    )
    pos_mask = pd.notna(derived) & (derived > 0)
    pos_comp = in_matched.loc[pos_mask, ["grappe", "menage", "s07bq01"]].copy()
    pos_comp["ann_val"] = derived[pos_mask] * (365.0 / 7.0)

    conso_ach = conso_num.loc[conso_num["modep"] == 1, ["grappe", "menage", "codpr", "depan"]].copy()
    merged = pos_comp.merge(
        conso_ach,
        left_on=["grappe", "menage", "s07bq01"],
        right_on=["grappe", "menage", "codpr"],
        how="left",
    )
    joined_mask = merged["depan"].notna() & (merged["depan"] > 0)
    ratios = merged.loc[joined_mask, "ann_val"] / merged.loc[joined_mask, "depan"]

    has_geo = {"region", "milieu"} <= set(conso_num.columns)
    hh_geo = (
        conso_num[["grappe", "menage", "region", "milieu"]].drop_duplicates()
        if has_geo
        else None
    )

    target_checks: list[dict[str, object]] = []
    hit_indices = s07b_num.index[pd.to_numeric(s07b_num["s07bq08"], errors="coerce") == target].tolist()
    for idx in hit_indices:
        row = s07b_num.loc[idx]
        g, m, prod = int(row["grappe"]), int(row["menage"]), int(row["s07bq01"])
        in_codes = prod in code_set
        sub = conso_ach[
            (conso_ach["grappe"] == g)
            & (conso_ach["menage"] == m)
            & (conso_ach["codpr"] == prod)
        ]
        depan = float(sub["depan"].iloc[0]) if len(sub) else None
        weekly_depan = (depan * 7.0 / 365.0) if depan is not None else None
        row_pqty = max(
            float(row["s07bq03a"] or 0.0)
            - float(row["s07bq04"] or 0.0)
            - float(row["s07bq05"] or 0.0),
            0.0,
        )
        implied_cons_rate = (
            weekly_depan / row_pqty
            if (weekly_depan is not None and row_pqty > 0)
            else None
        )

        cell_rows = 0
        distinct_rates: list[float] = []
        distinct_bills = 0
        rate_invariant = False
        if hh_geo is not None and "vague" in s07b_num.columns:
            hh_row = hh_geo[(hh_geo["grappe"] == g) & (hh_geo["menage"] == m)]
            if len(hh_row):
                reg = int(hh_row["region"].iloc[0])
                mil = int(hh_row["milieu"].iloc[0])
                vague = int(row["vague"])
                prod_df = s07b_num[
                    (s07b_num["s07bq01"] == prod)
                    & (s07b_num["vague"] == vague)
                    & (s07b_num["s07bq03b"] == row["s07bq03b"])
                    & (s07b_num["s07bq03c"] == row["s07bq03c"])
                    & (
                        (s07b_num["s07bq07b"] != row["s07bq03b"])
                        | (s07b_num["s07bq07c"] != row["s07bq03c"])
                    )
                ].merge(hh_geo, on=["grappe", "menage"]).merge(
                    conso_ach[conso_ach["codpr"] == prod],
                    on=["grappe", "menage"],
                    how="inner",
                )
                prod_df = prod_df[(prod_df["region"] == reg) & (prod_df["milieu"] == mil)].copy()
                prod_df["pqty"] = (
                    pd.to_numeric(prod_df["s07bq03a"], errors="coerce").fillna(0.0)
                    - pd.to_numeric(prod_df["s07bq04"], errors="coerce").fillna(0.0)
                    - pd.to_numeric(prod_df["s07bq05"], errors="coerce").fillna(0.0)
                ).clip(lower=0.0)
                prod_df = prod_df[(prod_df["pqty"] > 0) & (prod_df["depan"] > 0)]
                cell_rows = int(len(prod_df))
                if cell_rows > 0:
                    rates = (prod_df["depan"] * 7.0 / 365.0) / prod_df["pqty"]
                    distinct_rates = sorted(
                        {round(float(x), 4) for x in rates.dropna().tolist()}
                    )
                    distinct_bills = int(
                        pd.to_numeric(prod_df["s07bq08"], errors="coerce").dropna().nunique()
                    )
                    rate_invariant = (len(distinct_rates) == 1) and (cell_rows >= 2)

        target_checks.append(
            {
                "product_code": prod,
                "product_in_matched_codes": in_codes,
                "has_conso_modep1_purchase": bool(depan is not None and depan > 0),
                "conso_depan": depan,
                "implied_weekly_depan": weekly_depan,
                "implied_consumption_unit_rate": implied_cons_rate,
                "same_cell_mismatched_rows": cell_rows,
                "same_cell_distinct_rates": distinct_rates,
                "same_cell_distinct_s07bq08": distinct_bills,
                "rate_invariant_to_s07bq08": rate_invariant,
            }
        )

    return {
        "matched_code_count": len(code_set),
        "compatible_positive_rows": int(len(pos_comp)),
        "joined_modep1_rows": int(joined_mask.sum()),
        "join_rate": float(joined_mask.mean()) if len(pos_comp) else None,
        "median_ratio_ann_to_depan": float(ratios.median()) if len(ratios) else None,
        "share_within_1pct": float(((ratios - 1.0).abs() <= 0.01).mean()) if len(ratios) else None,
        "share_within_1e5": float(((ratios - 1.0).abs() <= 1e-5).mean()) if len(ratios) else None,
        "target_checks": target_checks,
    }


def audit_benin_2018_s07b_9999() -> dict[str, object]:
    """Run the full read-only GH #2066 audit on held Benin 2018-19 source files."""
    country_dir = countries_root() / COUNTRY
    s07b_path = country_dir / S07B_FILE
    conso_path = country_dir / CONSO_FILE

    raw_native = get_dataframe(s07b_path, convert_categoricals=False, missing_codes=False)
    raw_decoded = get_dataframe(s07b_path, convert_categoricals=False, missing_codes=True)
    cat_native = get_dataframe(s07b_path, convert_categoricals=True, missing_codes=False)
    s07b_cats = get_dataframe(s07b_path, categories_only=True)

    conso_num = get_dataframe(conso_path, convert_categoricals=False, missing_codes=False)
    conso_cats = get_dataframe(conso_path, categories_only=True)

    screen = screen_s07bq08_candidates(
        raw_native,
        target=TARGET_BILL,
        value_labels=s07b_cats.get("s07bq08"),
        labeled_df=cat_native,
    )
    alignment = align_s07b_conso_labels(s07b_cats["s07bq01"], conso_cats["codpr"])
    crosscheck = audit_restricted_conso_crosscheck(
        raw_native,
        cat_native,
        conso_num,
        alignment["matched_codes"],
        target=TARGET_BILL,
    )

    return {
        "country": COUNTRY,
        "wave": WAVE,
        "s07b_file": S07B_FILE,
        "conso_file": CONSO_FILE,
        "missing_codes_invariant": bool(raw_native.equals(raw_decoded)),
        "s07bq08_missing_codes_invariant": bool(
            raw_native["s07bq08"].equals(raw_decoded["s07bq08"])
        ),
        "screen": screen,
        "alignment": alignment,
        "crosscheck": crosscheck,
    }


def benin_cache_hashes() -> dict[str, dict[str, str]]:
    """Compute all Benin country-level and wave-level cache hashes."""
    import lsms_library as ll

    ben = ll.Country(COUNTRY)
    derived = {"food_expenditures", "food_prices", "food_quantities", "household_characteristics"}
    country_hashes = {
        t: ben._table_cache_hash(t, ben.waves)
        for t in ben.data_scheme
        if t not in derived
    }
    wave_hashes: dict[str, str] = {}
    for w in ben.waves:
        wo = ben[w]
        for t in country_hashes:
            if t in wo.resources or (countries_root() / COUNTRY / w / "_" / f"{t}.py").exists():
                wave_hashes[f"{w}/{t}"] = wo._input_hash(t)
    return {"country": country_hashes, "wave": wave_hashes}
