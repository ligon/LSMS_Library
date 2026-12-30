"""Diagnostic-only 7-wave GhanaLSS visit-status inventory and food-row audit (GH #1951).

Split from GH #1148 (Burkina Faso EMC 2014 interview-status audit).  Before any
household-level recall exposure could ever be designed for GhanaLSS beyond the
wave-level ``period=`` conversion (#851) and GLSS3's stratum-varying protocol
(#1083), this module provides read-only diagnostics to:

1. Inventory visit-status and visit-date cover evidence across all seven held
   GhanaLSS waves (``1987-88`` through ``2016-17``), reading ``.DCT`` / Stata
   sources exclusively through sanctioned ``get_dataframe`` / ``get_data_file``.
2. Cross-tabulate cover visit status and visit dates *independently* against
   (a) purchase food rows (Section 12A / Section 9B) and (b) own-production
   food rows (Section 12B / Section 8H), explicitly quantifying both ``#1148``
   failure directions:
   - Direction 1: accepted / dated cover visit with zero food rows (legitimate
     zero consumption/purchase vs. skipped module);
   - Direction 2: positive purchase expenditure or positive own-production
     quantity/value beside a missing, blank, undated, duplicated, or
     non-accepted cover status (or cover-absent household).
3. Respect GLSS3 (``1991-92``) urban (11 visits / 10 asks) vs. rural (8 visits
   / 7 asks, slots 9..11 structurally absent) stratification — including the
   11 ``loc2``-urban clusters that executed the 8-visit rural fieldwork
   schedule — and keep purchase vs. own-production exposure strictly separate.
4. Classify candidate pre-ruling refusal / degrade dispositions without
   selecting any household-specific denominator and leaving ``period=None``
   completely untouched.

This module is intentionally unimported by all production builders and
unregistered in ``_BUILD_TRANSFORMS`` (zero cache-hash coupling).
"""
from __future__ import annotations

from typing import Any, Mapping, Sequence

import numpy as np
import pandas as pd

from lsms_library.data_access import get_data_file
from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root
from lsms_library.recall import recall_records

GHANALSS_WAVES: tuple[str, ...] = (
    "1987-88",
    "1988-89",
    "1991-92",
    "1998-99",
    "2005-06",
    "2012-13",
    "2016-17",
)

# Canonical cover-evidence taxonomy across the 7 held GhanaLSS releases.
WAVE_COVER_SCHEMA_INVENTORY: tuple[dict[str, Any], ...] = (
    {
        "wave": "1987-88",
        "round_label": "GLSS1",
        "evidence_tier": "round_dates_only_no_visit_result",
        "cover_files": ("Data/Y00A.DAT",),
        "dct_files": ("Data/Y00A.DCT",),
        "has_per_visit_result": False,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 2,
        "scheduled_consumption_asks": 1,
        "own_prod_separate_recall": True,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Y00A carries Round-1 (DAY1/MO1/YR1) and Round-2 (DAY2/MO2/YR2) "
            "dates plus dwelling-found (LOC), supervisor reinterview, and "
            "replacement reason (REPRES). Section 0B is printed on the form "
            "but ships for 1988-89 only. 12A purchases use Round-1->Round-2 "
            "recall (2-week fallback if <7d or >21d); 12B own production has "
            "no visit recall window (12-month derived fortnight)."
        ),
    },
    {
        "wave": "1988-89",
        "round_label": "GLSS2",
        "evidence_tier": "section_result_only",
        "cover_files": ("Data/Y00A.DAT", "Data/Y00B.DAT", "Data/Y00C.DAT"),
        "dct_files": ("Data/Y00A.DCT", "Data/Y00B.DCT", "Data/Y00C.DCT"),
        "has_per_visit_result": False,
        "has_per_visit_date": True,
        "has_section_result": True,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 2,
        "scheduled_consumption_asks": 1,
        "own_prod_separate_recall": True,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Y00A carries Round-1/Round-2 dates; Y00B carries per-section "
            "first/check-up dates and RESULT1/RESULT2 (1=complete, 2=partial, "
            "3=not applicable), including SECTION==12 for 3,186 HHs. 12B own "
            "production still has no visit recall window."
        ),
    },
    {
        "wave": "1991-92",
        "round_label": "GLSS3",
        "evidence_tier": "per_visit_wide_partial_result_stratified",
        "cover_files": ("Data/S0A.DTA", "Data/S0B.DTA", "Data/POV_GH.DTA"),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": True,
        "scheduled_contacts": None,
        "scheduled_consumption_asks": None,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Stratified (#1083): 8 visits (7 asks x 2d = 14d) rural vs. 11 "
            "visits (10 asks x 3d = 30d) urban; 11 loc2-urban clusters ran "
            "the 8-visit rural schedule. S0B carries wide vd/vm/vy/vr 1..11, "
            "but vr is blank on ~31% of HHs (especially urban), S0A exceeds "
            "POV_GH by 29 HHs and S0B by 30 HHs, and S8H is price-padded "
            "across visits in food_acquired."
        ),
    },
    {
        "wave": "1998-99",
        "round_label": "GLSS4",
        "evidence_tier": "per_visit_long_shifted_dual_grid",
        "cover_files": ("Data/SEC0A.DTA", "Data/SEC0B.DTA", "Data/SEC0C.DTA"),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 7,
        "scheduled_consumption_asks": 6,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "config-comment",
        "notes": (
            "SEC0C holds Part A summary rows 1..3; SEC0B holds Part B summary "
            "rows 1..7 with s0result (1=complete, 2=partial, 3=not applicable) "
            "but mixes calendar numbering (2..7) with 1-row shifted numbering "
            "(1..6) plus 627 calendar HHs missing row 7, 148 duplicate-visitcd "
            "HHs, 8 null visitcd rows, and 10 HH key mismatches vs. SEC0A."
        ),
    },
    {
        "wave": "2005-06",
        "round_label": "GLSS5",
        "evidence_tier": "per_visit_long_partb_grid",
        "cover_files": (
            "Data/parta/sec0.dta",
            "Data/partb/secb0.dta",
            "Data/partb/secb1.dta",
            "Data/partb/secb2.dta",
        ),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 11,
        "scheduled_consumption_asks": 10,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "Unstratified 11 visits (10 asks x 3d = 30d). partb/secb2 carries "
            "visitcd 2..11 dates, duration, vres (1=complete, 2=partial, "
            "3=discontinued), and cres; 48 of 8,687 sec0 HHs have no Part B "
            "record (and 0 food rows); 78 duplicate (i, visitcd) pairs in secb2."
        ),
    },
    {
        "wave": "2012-13",
        "round_label": "GLSS6",
        "evidence_tier": "per_visit_long_partb_and_parta_grid",
        "cover_files": (
            "Data/PARTA/SEC0.dta",
            "Data/PARTA/SECA01.dta",
            "Data/PARTA/SECA04.dta",
            "Data/PARTA/g6loc_edt.dta",
            "Data/PARTB/secb0.dta",
            "Data/PARTB/secb1.dta",
            "Data/PARTB/secb2.dta",
        ),
        "dct_files": (),
        "has_per_visit_result": True,
        "has_per_visit_date": True,
        "has_section_result": False,
        "has_hh_final_status": False,
        "stratified_schedule": False,
        "scheduled_contacts": 7,
        "scheduled_consumption_asks": 6,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "config-comment",
        "notes": (
            "Cleanest per-visit cover file: PARTB/secb2 covers all 16,772 HHs "
            "over visitcd 1..7 with dates, duration, and vres (1=complete, "
            "2=partial, 3=discontinued). Discontinued concentrates at visits "
            "4-5 (Sections 8/10 non-applicability) and still carries positive "
            "food rows. PARTA/SECA04 and SECA01 have mis-keyed visit numbers."
        ),
    },
    {
        "wave": "2016-17",
        "round_label": "GLSS7",
        "evidence_tier": "hh_binary_summary_only",
        "cover_files": ("Data/g7sec0.dta",),
        "dct_files": (),
        "has_per_visit_result": False,
        "has_per_visit_date": False,
        "has_section_result": False,
        "has_hh_final_status": True,
        "stratified_schedule": False,
        "scheduled_contacts": 7,
        "scheduled_consumption_asks": 6,
        "own_prod_separate_recall": False,
        "recall_basis_expected": "questionnaire",
        "notes": (
            "CAPI release distributes intake date (ddate/mdate/ydate) and "
            "household-level binary hhstatus (1='All 7 visits completed', "
            "0='Not all visits completed') in g7sec0.dta only. Per-visit "
            "dates, durations, and per-visit result codes (A0.2) are absent."
        ),
    },
)

# Pre-ruling refusal / degrade verdict constants (never select a denominator).
VERDICT_ELIGIBLE_FULL_COMPLETE = "eligible_full_schedule_complete"
VERDICT_REFUSE_NO_VISIT_STATUS = "refuse_wave_lacks_visit_status"
VERDICT_REFUSE_SEPARATE_RECALL = "refuse_separate_module_recall_structure"
VERDICT_REFUSE_STRATIFIED_UNESTABLISHED = "refuse_stratified_schedule_unestablished"
VERDICT_REFUSE_COVER_ABSENT_HH = "refuse_cover_absent_hh"
VERDICT_REFUSE_MISSING_OR_BLANK_SLOT = "refuse_missing_or_blank_visit_slot"
VERDICT_REFUSE_DUPLICATE_OR_AMBIGUOUS = "refuse_duplicate_or_ambiguous_visit_slot"
VERDICT_REFUSE_NON_ACCEPTED_WITH_FOOD = "refuse_non_accepted_status_with_positive_food"
VERDICT_DEGRADE_NON_ACCEPTED_ZERO_FOOD = "degrade_needs_ruling_non_accepted_zero_food"

VALID_RESULT_CODES = {
    1: "complete",
    2: "partial",
    3: "discontinued_or_na",
}


def wave_cover_schema_inventory() -> pd.DataFrame:
    """Return the static 7-wave cover-evidence schema inventory as a DataFrame."""
    return pd.DataFrame(WAVE_COVER_SCHEMA_INVENTORY)


# ---------------------------------------------------------------------------
# Pure offline helpers (no S3 / L1 access; never mutate inputs)
# ---------------------------------------------------------------------------


def _require_columns(df: pd.DataFrame, required: Sequence[str], name: str) -> None:
    missing = [col for col in required if col not in df.columns]
    if missing:
        raise ValueError(f"{name} missing required columns: {missing}")


def normalize_per_visit_cover(
    cover_rows: pd.DataFrame,
    *,
    households: Sequence[str],
    visit_range: Sequence[int],
    id_col: str = "i",
    visit_col: str = "visit",
    result_col: str = "result",
    dated_col: str = "dated",
) -> pd.DataFrame:
    """Normalize raw long-form per-visit cover records onto a complete ``(i, visit)`` grid.

    Never mutates ``cover_rows``.  Vectorized aggregation preserves duplicate
    ``(i, visit)`` slots, blank result codes, undated records, out-of-vocabulary
    codes, missing slots within covered households, and households absent from
    the cover file altogether.
    """
    _require_columns(
        cover_rows, [id_col, visit_col, result_col, dated_col], "cover_rows"
    )
    visits = [int(v) for v in visit_range]
    hh_index = pd.Index(sorted(set(str(h) for h in households)), dtype="string")
    grid = pd.MultiIndex.from_product([hh_index, visits], names=["i", "visit"]).to_frame(
        index=False
    )

    covered_hhs = set(cover_rows[id_col].dropna().astype(str))
    sub = cover_rows.loc[
        cover_rows[id_col].notna() & cover_rows[visit_col].isin(visits),
        [id_col, visit_col, result_col, dated_col],
    ].copy()
    sub["i"] = sub[id_col].astype("string")
    sub["visit"] = pd.to_numeric(sub[visit_col], errors="coerce").astype("Int64")
    sub["res_num"] = pd.to_numeric(sub[result_col], errors="coerce")
    sub["dated_bool"] = sub[dated_col].fillna(False).astype(bool)

    if sub.empty:
        grid["n_cover_rows"] = 0
        grid["n_dated_rows"] = 0
        grid["status_cat"] = np.where(
            grid["i"].isin(covered_hhs), "missing_slot", "no_cover_hh"
        )
        return grid

    # Vectorized per-(i, visit) summary without slow Python lambdas.
    agg = sub.groupby(["i", "visit"], sort=False, observed=True).agg(
        n_cover_rows=("visit", "size"),
        n_dated_rows=("dated_bool", "sum"),
        n_res_nonnull=("res_num", "count"),
        res_min=("res_num", "min"),
        res_max=("res_num", "max"),
    ).reset_index()

    merged = grid.merge(agg, on=["i", "visit"], how="left")
    n_rows = merged["n_cover_rows"].fillna(0).astype(int)
    n_dated = merged["n_dated_rows"].fillna(0).astype(int)
    n_nonnull = merged["n_res_nonnull"].fillna(0).astype(int)
    rmin = merged["res_min"]
    rmax = merged["res_max"]
    in_cov = merged["i"].isin(covered_hhs)

    cats = np.full(len(merged), "missing_slot", dtype=object)
    cats[~in_cov.to_numpy()] = "no_cover_hh"

    has_one = (n_rows == 1).to_numpy()
    has_dup = (n_rows > 1).to_numpy()
    dated_any = (n_dated > 0).to_numpy()
    all_blank = (n_nonnull == 0).to_numpy()
    uniform_res = (n_nonnull == n_rows).to_numpy() & (rmin == rmax).fillna(False).to_numpy()

    # Single-row slots
    cats[has_one & all_blank & dated_any] = "blank_dated"
    cats[has_one & all_blank & ~dated_any] = "blank_undated"

    is_r1 = (rmin == 1).fillna(False).to_numpy()
    is_r2 = (rmin == 2).fillna(False).to_numpy()
    is_r3 = (rmin == 3).fillna(False).to_numpy()
    is_other = has_one & ~all_blank & ~(is_r1 | is_r2 | is_r3)

    cats[has_one & is_r1 & dated_any] = "complete_dated"
    cats[has_one & is_r1 & ~dated_any] = "complete_undated"
    cats[has_one & is_r2 & dated_any] = "partial_dated"
    cats[has_one & is_r2 & ~dated_any] = "partial_undated"
    cats[has_one & is_r3] = "discontinued_or_na"
    cats[is_other] = "out_of_vocab"

    # Duplicate-row slots
    cats[has_dup] = "dup_conflict"
    cats[has_dup & uniform_res & is_r1] = "dup_complete"
    cats[has_dup & uniform_res & is_r2] = "dup_partial"
    cats[has_dup & uniform_res & is_r3] = "dup_discontinued_or_na"

    merged["n_cover_rows"] = n_rows
    merged["n_dated_rows"] = n_dated
    merged["status_cat"] = pd.Series(cats, index=merged.index, dtype="string")
    return merged[["i", "visit", "n_cover_rows", "n_dated_rows", "status_cat"]]


def cross_tabulate_visit_status_vs_food(
    cover_grid: pd.DataFrame,
    purchase_visits: pd.DataFrame,
    own_production_visits: pd.DataFrame,
    *,
    strata: Mapping[str, str] | None = None,
    slot_split_visit: int | None = None,
) -> dict[str, Any]:
    """Cross-tabulate normalized ``(i, visit)`` cover status separately against
    purchase rows and own-production rows (GH #1148 / #1951 independence test).

    Inputs are never mutated.  ``purchase_visits`` and ``own_production_visits``
    carry columns ``["i", "visit"]`` identifying slots with finite positive
    expenditure/quantity.
    """
    _require_columns(cover_grid, ["i", "visit", "status_cat"], "cover_grid")
    _require_columns(purchase_visits, ["i", "visit"], "purchase_visits")
    _require_columns(own_production_visits, ["i", "visit"], "own_production_visits")

    work = cover_grid[["i", "visit", "status_cat"]].copy()
    work["i"] = work["i"].astype("string")
    work["visit"] = pd.to_numeric(work["visit"], errors="coerce").astype(int)

    pur_keys = purchase_visits[["i", "visit"]].dropna().drop_duplicates().copy()
    pur_keys["i"] = pur_keys["i"].astype("string")
    pur_keys["visit"] = pd.to_numeric(pur_keys["visit"], errors="coerce").astype(int)
    pur_keys["pur_pos"] = True

    own_keys = own_production_visits[["i", "visit"]].dropna().drop_duplicates().copy()
    own_keys["i"] = own_keys["i"].astype("string")
    own_keys["visit"] = pd.to_numeric(own_keys["visit"], errors="coerce").astype(int)
    own_keys["own_pos"] = True

    work = work.merge(pur_keys, on=["i", "visit"], how="left")
    work = work.merge(own_keys, on=["i", "visit"], how="left")
    work["pur_pos"] = work["pur_pos"].fillna(False).astype(bool)
    work["own_pos"] = work["own_pos"].fillna(False).astype(bool)
    work["either_pos"] = work["pur_pos"] | work["own_pos"]
    work["pur_zero"] = ~work["pur_pos"]
    work["own_zero"] = ~work["own_pos"]
    work["neither_pos"] = ~work["either_pos"]

    group_cols: list[str] = []
    if strata is not None:
        work["stratum"] = work["i"].map(strata).fillna("Unmatched").astype("string")
        group_cols.append("stratum")
    if slot_split_visit is not None:
        lo_hi = f"v_le_{slot_split_visit}"
        gt_hi = f"v_gt_{slot_split_visit}"
        work["slot_group"] = np.where(work["visit"] <= slot_split_visit, lo_hi, gt_hi)
        group_cols.append("slot_group")
    group_cols.append("status_cat")

    ct = (
        work.groupby(group_cols, sort=True, observed=True)
        .agg(
            n_slots=("visit", "size"),
            pur_pos=("pur_pos", "sum"),
            pur_zero=("pur_zero", "sum"),
            own_pos=("own_pos", "sum"),
            own_zero=("own_zero", "sum"),
            either_pos=("either_pos", "sum"),
            neither_pos=("neither_pos", "sum"),
        )
        .astype(int)
    )

    # Direction 1: accepted & dated cover visit with zero food rows
    acc_dated = work["status_cat"] == "complete_dated"
    dir1 = {
        "accepted_dated_slots": int(acc_dated.sum()),
        "pur_zero_on_accepted_dated": int((acc_dated & work["pur_zero"]).sum()),
        "own_zero_on_accepted_dated": int((acc_dated & work["own_zero"]).sum()),
        "either_zero_on_accepted_dated": int((acc_dated & work["neither_pos"]).sum()),
    }

    # Direction 2: positive food sitting beside non-accepted / missing / blank / dup / undated
    non_acc = ~acc_dated
    is_missing = work["status_cat"].isin(["no_cover_hh", "missing_slot"])
    is_blank = work["status_cat"].isin(["blank_dated", "blank_undated"])
    is_partial = work["status_cat"].isin(["partial_dated", "partial_undated"])
    is_discont = work["status_cat"] == "discontinued_or_na"
    is_undated_comp = work["status_cat"] == "complete_undated"
    is_dup = work["status_cat"].str.startswith("dup_")
    is_oov = work["status_cat"] == "out_of_vocab"

    dir2 = {
        "pur_pos_without_accepted_dated": int((non_acc & work["pur_pos"]).sum()),
        "own_pos_without_accepted_dated": int((non_acc & work["own_pos"]).sum()),
        "either_pos_without_accepted_dated": int((non_acc & work["either_pos"]).sum()),
        "pur_pos_on_missing_cover_or_slot": int((is_missing & work["pur_pos"]).sum()),
        "own_pos_on_missing_cover_or_slot": int((is_missing & work["own_pos"]).sum()),
        "pur_pos_on_blank_status": int((is_blank & work["pur_pos"]).sum()),
        "own_pos_on_blank_status": int((is_blank & work["own_pos"]).sum()),
        "pur_pos_on_partial": int((is_partial & work["pur_pos"]).sum()),
        "own_pos_on_partial": int((is_partial & work["own_pos"]).sum()),
        "pur_pos_on_discontinued_or_na": int((is_discont & work["pur_pos"]).sum()),
        "own_pos_on_discontinued_or_na": int((is_discont & work["own_pos"]).sum()),
        "pur_pos_on_undated_complete": int((is_undated_comp & work["pur_pos"]).sum()),
        "own_pos_on_undated_complete": int((is_undated_comp & work["own_pos"]).sum()),
        "pur_pos_on_dup_slot": int((is_dup & work["pur_pos"]).sum()),
        "own_pos_on_dup_slot": int((is_dup & work["own_pos"]).sum()),
        "pur_pos_on_out_of_vocab": int((is_oov & work["pur_pos"]).sum()),
        "own_pos_on_out_of_vocab": int((is_oov & work["own_pos"]).sum()),
    }

    return {
        "crosstab": ct,
        "direction_1_accepted_zero_food": dir1,
        "direction_2_food_without_accepted": dir2,
        "slot_frame": work,
    }


def cross_tabulate_hh_summary_vs_food(
    cover_hh: pd.DataFrame,
    purchase_visit_counts: Mapping[str, int] | pd.Series,
    own_production_visit_counts: Mapping[str, int] | pd.Series,
    *,
    scheduled_asks: int,
    id_col: str = "i",
    status_col: str = "cover_status",
    accepted_statuses: Sequence[str] = ("all_completed",),
) -> dict[str, Any]:
    """Cross-tabulate household-level cover status against per-household visit counts.

    Used for waves lacking per-visit cover status grids (e.g., ``2016-17``
    ``hhstatus`` over 0..6 visits, ``1987-88`` Round-1/2 dates, ``1988-89``
    ``Y00B`` Section-12 status).  Never mutates inputs.
    """
    _require_columns(cover_hh, [id_col, status_col], "cover_hh")
    pur_s = pd.Series(purchase_visit_counts, dtype="int64")
    own_s = pd.Series(own_production_visit_counts, dtype="int64")
    pur_s.index = pur_s.index.astype("string")
    own_s.index = own_s.index.astype("string")

    cov_ids = set(cover_hh[id_col].dropna().astype(str))
    all_ids = sorted(cov_ids | set(pur_s.index.astype(str)) | set(own_s.index.astype(str)))

    base = pd.DataFrame({"i": pd.Series(all_ids, dtype="string")})
    cov_map = cover_hh.drop_duplicates(subset=[id_col]).set_index(
        cover_hh[id_col].astype("string")
    )[status_col]
    base["cover_status"] = base["i"].map(cov_map).fillna("missing_cover_row").astype("string")
    base["n_pur_visits"] = base["i"].map(pur_s).fillna(0).astype(int)
    base["n_own_visits"] = base["i"].map(own_s).fillna(0).astype(int)
    base["pur_pos"] = base["n_pur_visits"] > 0
    base["own_pos"] = base["n_own_visits"] > 0
    base["either_pos"] = base["pur_pos"] | base["own_pos"]

    ct_pur = pd.crosstab(base["cover_status"], base["n_pur_visits"])
    ct_own = pd.crosstab(base["cover_status"], base["n_own_visits"])
    summary = (
        base.groupby("cover_status", sort=True, observed=True)
        .agg(
            n_households=("i", "size"),
            pur_pos=("pur_pos", "sum"),
            pur_zero=("pur_pos", lambda s: int((~s).sum())),
            pur_full_schedule=("n_pur_visits", lambda s: int((s >= scheduled_asks).sum())),
            pur_short_schedule=("n_pur_visits", lambda s: int((s < scheduled_asks).sum())),
            own_pos=("own_pos", "sum"),
            own_zero=("own_pos", lambda s: int((~s).sum())),
            own_full_schedule=("n_own_visits", lambda s: int((s >= scheduled_asks).sum())),
            either_pos=("either_pos", "sum"),
            neither_pos=("either_pos", lambda s: int((~s).sum())),
        )
        .astype(int)
    )

    acc_mask = base["cover_status"].isin(list(accepted_statuses))
    non_acc = ~acc_mask
    dir1 = {
        "accepted_households": int(acc_mask.sum()),
        "pur_zero_on_accepted": int((acc_mask & ~base["pur_pos"]).sum()),
        "pur_short_on_accepted": int((acc_mask & (base["n_pur_visits"] < scheduled_asks)).sum()),
        "own_zero_on_accepted": int((acc_mask & ~base["own_pos"]).sum()),
        "either_zero_on_accepted": int((acc_mask & ~base["either_pos"]).sum()),
    }
    dir2 = {
        "non_accepted_households": int(non_acc.sum()),
        "pur_pos_on_non_accepted": int((non_acc & base["pur_pos"]).sum()),
        "pur_full_schedule_on_non_accepted": int(
            (non_acc & (base["n_pur_visits"] >= scheduled_asks)).sum()
        ),
        "own_pos_on_non_accepted": int((non_acc & base["own_pos"]).sum()),
        "own_full_schedule_on_non_accepted": int(
            (non_acc & (base["n_own_visits"] >= scheduled_asks)).sum()
        ),
        "either_pos_on_non_accepted": int((non_acc & base["either_pos"]).sum()),
    }

    return {
        "summary": summary,
        "crosstab_pur_visits": ct_pur,
        "crosstab_own_visits": ct_own,
        "direction_1_accepted_zero_or_short_food": dir1,
        "direction_2_food_on_non_accepted": dir2,
    }


def evaluate_pre_ruling_exposure_eligibility(
    slot_frame: pd.DataFrame | None,
    *,
    wave_evidence_tier: str,
    stratified_schedule: bool = False,
    own_prod_separate_recall: bool = False,
    households: Sequence[str] | None = None,
    require_dated: bool = True,
) -> dict[str, dict[str, int]]:
    """Classify candidate pre-ruling household exposure refusal / degrade verdicts.

    Evaluates ``purchased`` (Section 9B / 12A) and ``produced`` (Section 8H /
    12B) **strictly separately**.  Does NOT compute or apply any household-
    specific denominator (that requires an explicit maintainer ruling under
    GH #1148 / #1951, and ``period=None`` is always preserved).
    """
    tiers_without_visit_status = {
        "round_dates_only_no_visit_result",
        "hh_binary_summary_only",
        "section_result_only",
    }

    if slot_frame is None or wave_evidence_tier in tiers_without_visit_status:
        n_hh = len(set(households)) if households is not None else 0
        pur_counts = {VERDICT_REFUSE_NO_VISIT_STATUS: n_hh} if n_hh else {}
        own_verdict = (
            VERDICT_REFUSE_SEPARATE_RECALL
            if own_prod_separate_recall
            else VERDICT_REFUSE_NO_VISIT_STATUS
        )
        own_counts = {own_verdict: n_hh} if n_hh else {}
        return {"purchased": pur_counts, "produced": own_counts}

    _require_columns(
        slot_frame, ["i", "visit", "status_cat", "pur_pos", "own_pos"], "slot_frame"
    )
    if stratified_schedule:
        n_hh = int(slot_frame["i"].nunique())
        return {
            "purchased": {VERDICT_REFUSE_STRATIFIED_UNESTABLISHED: n_hh},
            "produced": {VERDICT_REFUSE_STRATIFIED_UNESTABLISHED: n_hh},
        }

    # Vectorized per-household flags across all scheduled slots.
    accepted_cats = (
        {"complete_dated"}
        if require_dated
        else {"complete_dated", "complete_undated"}
    )
    sc = slot_frame["status_cat"].astype(str)
    flags = pd.DataFrame(
        {
            "i": slot_frame["i"].astype("string"),
            "is_no_cover": sc == "no_cover_hh",
            "is_dup_or_oov": sc.str.startswith("dup_") | (sc == "out_of_vocab"),
            "is_missing_or_blank": sc.isin(
                ["missing_slot", "blank_dated", "blank_undated"]
            ),
            "is_non_accepted": ~sc.isin(accepted_cats),
            "pur_pos": slot_frame["pur_pos"].astype(bool),
            "own_pos": slot_frame["own_pos"].astype(bool),
        }
    )
    flags["pur_conflict"] = flags["is_non_accepted"] & flags["pur_pos"]
    flags["own_conflict"] = flags["is_non_accepted"] & flags["own_pos"]

    hh_agg = flags.groupby("i", sort=False, observed=True).any()

    def _classify_side(conflict_col: str) -> dict[str, int]:
        v = np.full(len(hh_agg), VERDICT_ELIGIBLE_FULL_COMPLETE, dtype=object)
        # Precedence: cover-absent > non-accepted-with-positive-food > dup/oov >
        # missing/blank > non-accepted-zero-food (needs ruling).
        non_acc = hh_agg["is_non_accepted"].to_numpy()
        v[non_acc] = VERDICT_DEGRADE_NON_ACCEPTED_ZERO_FOOD
        v[hh_agg["is_missing_or_blank"].to_numpy()] = VERDICT_REFUSE_MISSING_OR_BLANK_SLOT
        v[hh_agg["is_dup_or_oov"].to_numpy()] = VERDICT_REFUSE_DUPLICATE_OR_AMBIGUOUS
        v[hh_agg[conflict_col].to_numpy()] = VERDICT_REFUSE_NON_ACCEPTED_WITH_FOOD
        v[hh_agg["is_no_cover"].to_numpy()] = VERDICT_REFUSE_COVER_ABSENT_HH
        vc = pd.Series(v).value_counts().sort_index()
        return {str(k): int(val) for k, val in vc.items()}

    return {
        "purchased": _classify_side("pur_conflict"),
        "produced": _classify_side("own_conflict"),
    }


# ---------------------------------------------------------------------------
# Held-data L1 helpers (sanctioned IO only; zero real household IDs returned)
# ---------------------------------------------------------------------------


def _fmt_clust_nh(df: pd.DataFrame, *, sep: str = "") -> pd.Series:
    c = df["clust"].map(lambda x: format_id(x, zeropadding=0))
    n = df["nh"].map(lambda x: format_id(x, zeropadding=2))
    out = pd.Series(pd.NA, index=df.index, dtype="string")
    ok = c.notna() & n.notna()
    out.loc[ok] = c.loc[ok].astype(str) + sep + n.loc[ok].astype(str)
    return out


def _fmt_id_col(series: pd.Series) -> pd.Series:
    return series.map(lambda x: format_id(x, zeropadding=0)).astype("string")


def _parse_dmy(
    df: pd.DataFrame,
    day_col: str,
    month_col: str,
    year_col: str,
    *,
    add_century: int | None = None,
) -> pd.Series:
    d = pd.to_numeric(df[day_col], errors="coerce")
    m = pd.to_numeric(df[month_col], errors="coerce")
    y = pd.to_numeric(df[year_col], errors="coerce")
    if add_century is not None:
        y = y.where(y.isna() | (y >= 100), y + add_century)
    return pd.to_datetime({"year": y, "month": m, "day": d}, errors="coerce")


def _positive_wide_visits(
    df: pd.DataFrame,
    id_col: str,
    col_to_visit: Mapping[str, int],
) -> pd.DataFrame:
    sub = df.loc[df[id_col].notna(), [id_col] + list(col_to_visit.keys())]
    parts = []
    for col, vis in col_to_visit.items():
        vals = pd.to_numeric(sub[col], errors="coerce")
        mask = np.isfinite(vals) & (vals > 0)
        hhs = sub.loc[mask, id_col].astype("string").dropna().unique()
        if len(hhs):
            parts.append(pd.DataFrame({"i": hhs, "visit": int(vis)}))
    if not parts:
        return pd.DataFrame(columns=["i", "visit"])
    return pd.concat(parts, ignore_index=True).drop_duplicates()


def _read_dct_variable_names(wave: str, rel_path: str) -> list[str]:
    """Read variable names from an ASCII ``.DCT`` file using sanctioned ``get_data_file``."""
    path = get_data_file(str(countries_root() / "GhanaLSS" / wave / rel_path))
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    names: list[str] = []
    in_vars = False
    for line in lines:
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.lower() == "variables":
            in_vars = True
            continue
        if in_vars:
            tokens = stripped.split()
            if len(tokens) >= 4:
                names.append(tokens[3])
    return names


def audit_wave_1987_88() -> dict[str, Any]:
    """Audit 1987-88 (GLSS1) cover dates vs. Y12A purchases and Y12B own production."""
    wdir = countries_root() / "GhanaLSS" / "1987-88"
    dct_vars = _read_dct_variable_names("1987-88", "Data/Y00A.DCT")

    y00a = get_dataframe(str(wdir / "Data/Y00A.DAT"))
    y00a_i = _fmt_id_col(y00a["HID"])
    d1 = _parse_dmy(y00a, "DAY1", "MO1", "YR1", add_century=1900)
    d2 = _parse_dmy(y00a, "DAY2", "MO2", "YR2", add_century=1900)
    gap = (d2 - d1).dt.days

    cover_status = np.where(
        d1.notna() & d2.notna() & (gap == 0),
        "d1_and_d2_same_day",
        np.where(
            d1.notna() & d2.notna(),
            "d1_and_d2_distinct",
            np.where(d1.notna() & d2.isna(), "d1_only_missing_d2", "other_missing_date"),
        ),
    )
    cover_hh = pd.DataFrame({"i": y00a_i, "cover_status": cover_status})

    y12a = get_dataframe(str(wdir / "Data/Y12A.DAT"))
    y12a_i = _fmt_id_col(y12a["HID"])
    v12a = pd.to_numeric(y12a["CFOODBLV"], errors="coerce")
    pur_hhs = y12a_i.loc[np.isfinite(v12a) & (v12a > 0)].dropna().unique()
    pur_counts = pd.Series(1, index=pd.Index(pur_hhs, dtype="string"), dtype="int64")

    y12b = get_dataframe(str(wdir / "Data/Y12B.DAT"))
    y12b_i = _fmt_id_col(y12b["HID"])
    v12b = pd.to_numeric(y12b["VFOODCPD"], errors="coerce")
    own_hhs = y12b_i.loc[np.isfinite(v12b) & (v12b > 0)].dropna().unique()
    own_counts = pd.Series(1, index=pd.Index(own_hhs, dtype="string"), dtype="int64")

    res = cross_tabulate_hh_summary_vs_food(
        cover_hh,
        pur_counts,
        own_counts,
        scheduled_asks=1,
        accepted_statuses=("d1_and_d2_distinct", "d1_and_d2_same_day"),
    )
    all_hhs = set(y00a_i.dropna().astype(str)) | set(pur_hhs.astype(str)) | set(own_hhs.astype(str))
    eligibility = evaluate_pre_ruling_exposure_eligibility(
        None,
        wave_evidence_tier="round_dates_only_no_visit_result",
        own_prod_separate_recall=True,
        households=sorted(all_hhs),
    )
    valid_gap = gap.loc[d1.notna() & d2.notna()]
    return {
        "wave": "1987-88",
        "evidence_tier": "round_dates_only_no_visit_result",
        "dct_var_count": len(dct_vars),
        "n_cover_hh": int(y00a_i.nunique()),
        "n_pur_pos_hh": int(len(pur_hhs)),
        "n_own_pos_hh": int(len(own_hhs)),
        "n_food_hh_missing_cover": int(len((set(pur_hhs) | set(own_hhs)) - set(y00a_i.dropna()))),
        "gap_median_days": float(valid_gap.median()),
        "gap_outside_7_21_count": int(((valid_gap < 7) | (valid_gap > 21)).sum()),
        "gap_same_day_count": int((valid_gap == 0).sum()),
        "gap_negative_count": int((valid_gap < 0).sum()),
        "hh_crosstab": res,
        "pre_ruling_eligibility": eligibility,
    }


def audit_wave_1988_89() -> dict[str, Any]:
    """Audit 1988-89 (GLSS2) Y00A + Y00B (SECTION==12) vs. Y12A and Y12B."""
    wdir = countries_root() / "GhanaLSS" / "1988-89"
    dct_a = _read_dct_variable_names("1988-89", "Data/Y00A.DCT")
    dct_b = _read_dct_variable_names("1988-89", "Data/Y00B.DCT")

    y00a = get_dataframe(str(wdir / "Data/Y00A.DAT"))
    y00a["i"] = _fmt_id_col(y00a["HID"])
    d1 = _parse_dmy(y00a, "DAY1", "MO1", "YR1", add_century=1900)
    d2 = _parse_dmy(y00a, "DAY2", "MO2", "YR2", add_century=1900)
    gap = (d2 - d1).dt.days

    y00b = get_dataframe(str(wdir / "Data/Y00B.DAT"))
    y00b["i"] = _fmt_id_col(y00b["HID"])
    y00b_12 = y00b.loc[y00b["SECTION"] == 12].copy()
    s12_res1 = y00b_12.set_index("i")["RESULT1"]
    s12_res2 = y00b_12.set_index("i")["RESULT2"]

    y12a = get_dataframe(str(wdir / "Data/Y12A.DAT"))
    y12a_i = _fmt_id_col(y12a["HID"])
    v12a = pd.to_numeric(y12a["CFOODBLV"], errors="coerce")
    pur_hhs = y12a_i.loc[np.isfinite(v12a) & (v12a > 0)].dropna().unique()
    pur_counts = pd.Series(1, index=pd.Index(pur_hhs, dtype="string"), dtype="int64")

    y12b = get_dataframe(str(wdir / "Data/Y12B.DAT"))
    y12b_i = _fmt_id_col(y12b["HID"])
    v12b = pd.to_numeric(y12b["VFOODCPD"], errors="coerce")
    own_hhs = y12b_i.loc[np.isfinite(v12b) & (v12b > 0)].dropna().unique()
    own_counts = pd.Series(1, index=pd.Index(own_hhs, dtype="string"), dtype="int64")

    cov_ids = sorted(set(y00a["i"].dropna().astype(str)) | set(y00b_12["i"].dropna().astype(str)))
    cov_df = pd.DataFrame({"i": pd.Series(cov_ids, dtype="string")})
    d2_map = pd.Series(d2.notna().to_numpy(), index=y00a["i"])
    has_d2 = cov_df["i"].map(d2_map).fillna(False).astype(bool)
    r1 = cov_df["i"].map(s12_res1)
    r2 = cov_df["i"].map(s12_res2)
    cov_df["cover_status"] = np.where(
        ~has_d2,
        "y00a_missing_d2_no_s12",
        np.where(
            r1.isna(),
            "y00a_d2_present_no_s12",
            np.where(
                r1 == 1,
                np.where(r2 == 1, "s12_res1_complete_checkup_complete", "s12_res1_complete"),
                np.where(
                    (r1 == 2) & (r2 == 1),
                    "s12_res1_partial_checkup_complete",
                    "s12_other",
                ),
            ),
        ),
    )

    res = cross_tabulate_hh_summary_vs_food(
        cov_df,
        pur_counts,
        own_counts,
        scheduled_asks=1,
        accepted_statuses=("s12_res1_complete", "s12_res1_complete_checkup_complete"),
    )
    all_hhs = set(cov_ids) | set(pur_hhs.astype(str)) | set(own_hhs.astype(str))
    eligibility = evaluate_pre_ruling_exposure_eligibility(
        None,
        wave_evidence_tier="section_result_only",
        own_prod_separate_recall=True,
        households=sorted(all_hhs),
    )
    valid_gap = gap.loc[d1.notna() & d2.notna()]
    return {
        "wave": "1988-89",
        "evidence_tier": "section_result_only",
        "dct_y00a_var_count": len(dct_a),
        "dct_y00b_var_count": len(dct_b),
        "n_y00a_hh": int(y00a["i"].nunique()),
        "n_y00b_s12_hh": int(y00b_12["i"].nunique()),
        "n_pur_pos_hh": int(len(pur_hhs)),
        "n_own_pos_hh": int(len(own_hhs)),
        "n_food_hh_missing_y00a": int(len((set(pur_hhs) | set(own_hhs)) - set(y00a["i"].dropna()))),
        "n_food_hh_missing_y00b_s12": int(len((set(pur_hhs) | set(own_hhs)) - set(y00b_12["i"].dropna()))),
        "gap_median_days": float(valid_gap.median()),
        "hh_crosstab": res,
        "pre_ruling_eligibility": eligibility,
    }


def audit_wave_1991_92() -> dict[str, Any]:
    """Audit 1991-92 (GLSS3) S0A/S0B vs. S9B/S8H, stratified Urban vs. Rural (#1083)."""
    wdir = countries_root() / "GhanaLSS" / "1991-92"
    s0a = get_dataframe(str(wdir / "Data/S0A.DTA"), convert_categoricals=False)
    s0a_i = _fmt_clust_nh(s0a)

    s0b = get_dataframe(str(wdir / "Data/S0B.DTA"), convert_categoricals=False)
    s0b_i = _fmt_clust_nh(s0b)

    pov = get_dataframe(str(wdir / "Data/POV_GH.DTA"), convert_categoricals=False)
    pov_i = _fmt_clust_nh(pov)
    loc2_map = dict(
        zip(
            pov_i.astype(str),
            pov["loc2"].map({1.0: "Urban", 2.0: "Rural"}).fillna("No_POV_GH"),
        )
    )

    s9b = get_dataframe(str(wdir / "Data/S9B.DTA"), convert_categoricals=False)
    s9b["i"] = _fmt_clust_nh(s9b)
    pur = _positive_wide_visits(s9b, "i", {f"s9bq{k}": k + 1 for k in range(1, 11)})

    s8h = get_dataframe(str(wdir / "Data/S8H.DTA"), convert_categoricals=False)
    s8h["i"] = _fmt_clust_nh(s8h)
    own = _positive_wide_visits(s8h, "i", {f"s8hq{k}": k - 1 for k in range(3, 13)})

    # Melt S0B wide slots 2..11 into long cover_rows.
    long_parts = []
    for v in range(2, 12):
        dv = _parse_dmy(s0b, f"vd{v}", f"vm{v}", f"vy{v}", add_century=1900)
        long_parts.append(
            pd.DataFrame(
                {
                    "i": s0b_i,
                    "visit": v,
                    "result": pd.to_numeric(s0b[f"vr{v}"], errors="coerce"),
                    "dated": dv.notna(),
                }
            )
        )
    cover_long = pd.concat(long_parts, ignore_index=True)

    all_hhs = sorted(
        set(s0a_i.dropna().astype(str))
        | set(s0b_i.dropna().astype(str))
        | set(pov_i.dropna().astype(str))
        | set(pur["i"].dropna().astype(str))
        | set(own["i"].dropna().astype(str))
    )
    grid = normalize_per_visit_cover(
        cover_long, households=all_hhs, visit_range=range(2, 12)
    )
    ct = cross_tabulate_visit_status_vs_food(
        grid, pur, own, strata=loc2_map, slot_split_visit=8
    )

    # Identify the 11 loc2-Urban clusters that ran the 8-visit rural schedule.
    d9_11 = pd.concat(
        [
            _parse_dmy(s0b, f"vd{v}", f"vm{v}", f"vy{v}", add_century=1900).notna()
            for v in (9, 10, 11)
        ],
        axis=1,
    ).any(axis=1)
    s0b_urb = pd.DataFrame(
        {
            "i": s0b_i.astype(str),
            "clust": s0b_i.astype(str).str[:4],
            "stratum": s0b_i.astype(str).map(loc2_map).fillna("No_POV_GH"),
            "any_d9_11": d9_11,
        }
    )
    urb_only = s0b_urb.loc[s0b_urb["stratum"] == "Urban"]
    urb_cl_d9 = urb_only.groupby("clust")["any_d9_11"].sum()
    urb_8v_clusters = set(urb_cl_d9.loc[urb_cl_d9 == 0].index)
    urb_8v_hhs = set(
        pov_i.loc[(pov["loc2"] == 1) & (pov_i.astype(str).str[:4].isin(urb_8v_clusters))].astype(str)
    )
    urb_11v_hhs = set(
        pov_i.loc[(pov["loc2"] == 1) & (~pov_i.astype(str).str[:4].isin(urb_8v_clusters))].astype(str)
    )

    # Step-gap median check on v1..v8 across Urban_11v, Urban_8v, Rural.
    gap_by_group: dict[str, dict[str, Any]] = {}
    for label, hhset in (
        ("Urban_11v", urb_11v_hhs),
        ("Urban_8v", urb_8v_hhs),
        ("Rural", set(pov_i.loc[pov["loc2"] == 2].astype(str))),
    ):
        sub_b = s0b.loc[s0b_i.astype(str).isin(hhset)]
        ds = [_parse_dmy(sub_b, f"vd{v}", f"vm{v}", f"vy{v}", add_century=1900) for v in range(1, 9)]
        gaps = pd.concat([(ds[k] - ds[k - 1]).dt.days for k in range(1, 8)], ignore_index=True).dropna()
        gap_by_group[label] = {
            "n_hh": len(hhset),
            "median_step_days": float(gaps.median()) if len(gaps) else np.nan,
            "n_gaps": int(len(gaps)),
        }

    # Rural structural slots 9..11 leakage check
    sf = ct["slot_frame"]
    rural_9_11 = sf.loc[(sf["stratum"] == "Rural") & (sf["visit"] >= 9)]

    eligibility = evaluate_pre_ruling_exposure_eligibility(
        sf,
        wave_evidence_tier="per_visit_wide_partial_result_stratified",
        stratified_schedule=True,
    )
    return {
        "wave": "1991-92",
        "evidence_tier": "per_visit_wide_partial_result_stratified",
        "n_s0a_hh": int(s0a_i.nunique()),
        "n_s0b_hh": int(s0b_i.nunique()),
        "n_pov_gh_hh": int(pov_i.nunique()),
        "n_s0a_absent_from_pov_gh": int(len(set(s0a_i.dropna()) - set(pov_i.dropna()))),
        "n_s0a_absent_from_s0b": int(len(set(s0a_i.dropna()) - set(s0b_i.dropna()))),
        "n_pur_pos_hh": int(pur["i"].nunique()),
        "n_own_pos_hh": int(own["i"].nunique()),
        "n_food_hh_absent_from_s0b": int(
            len((set(pur["i"]) | set(own["i"])) - set(s0b_i.dropna()))
        ),
        "n_urban_clusters_total": int(len(urb_cl_d9)),
        "n_urban_clusters_on_8v_rural_schedule": int(len(urb_8v_clusters)),
        "n_urban_hh_on_8v_rural_schedule": int(len(urb_8v_hhs)),
        "rural_slots_9_11_pur_pos": int(rural_9_11["pur_pos"].sum()),
        "rural_slots_9_11_own_pos": int(rural_9_11["own_pos"].sum()),
        "step_gaps_by_schedule_group": gap_by_group,
        "visit_crosstab": {k: v for k, v in ct.items() if k != "slot_frame"},
        "pre_ruling_eligibility": eligibility,
    }


def audit_wave_1998_99() -> dict[str, Any]:
    """Audit 1998-99 (GLSS4) SEC0A/SEC0B/SEC0C vs. SEC9B/SEC8H and verify recall.yml."""
    wdir = countries_root() / "GhanaLSS" / "1998-99"
    sec0a = get_dataframe(str(wdir / "Data/SEC0A.DTA"), convert_categoricals=False)
    sec0a_i = _fmt_clust_nh(sec0a)

    sec0b = get_dataframe(str(wdir / "Data/SEC0B.DTA"), convert_categoricals=False)
    sec0b["i"] = _fmt_clust_nh(sec0b)
    sec0b["vdate"] = _parse_dmy(sec0b, "s0dy_sum", "s0mt_sum", "s0yr_sum", add_century=1900)

    sec0c = get_dataframe(str(wdir / "Data/SEC0C.DTA"), convert_categoricals=False)
    sec0c["i"] = _fmt_clust_nh(sec0c)
    sec0c["vdate"] = _parse_dmy(sec0c, "s0vday", "s0vmonth", "s0vyear", add_century=1900)

    sec9b = get_dataframe(str(wdir / "Data/SEC9B.DTA"), convert_categoricals=False)
    sec9b["i"] = _fmt_clust_nh(sec9b)
    pur = _positive_wide_visits(sec9b, "i", {f"s9bq{k}": k + 1 for k in range(1, 7)})

    sec8h = get_dataframe(str(wdir / "Data/SEC8H.DTA"), convert_categoricals=False)
    sec8h["i"] = _fmt_clust_nh(sec8h)
    own = _positive_wide_visits(
        sec8h.loc[sec8h["s8hq1"] == 1], "i", {f"s8hq{k}": k - 1 for k in range(3, 9)}
    )

    all_hhs = sorted(
        set(sec0a_i.dropna().astype(str))
        | set(sec0b["i"].dropna().astype(str))
        | set(pur["i"].dropna().astype(str))
        | set(own["i"].dropna().astype(str))
    )
    cover_rows = pd.DataFrame(
        {
            "i": sec0b["i"],
            "visit": sec0b["visitcd"],
            "result": sec0b["s0result"],
            "dated": sec0b["vdate"].notna(),
        }
    )
    grid = normalize_per_visit_cover(
        cover_rows, households=all_hhs, visit_range=range(2, 8)
    )
    ct = cross_tabulate_visit_status_vs_food(grid, pur, own)
    sf = ct["slot_frame"]

    # SEC0B household numbering pattern (shifted 1..6 vs calendar 2..7) at visit 7
    b_valid = sec0b.loc[sec0b["visitcd"].notna()]
    in_b = set(sec0b["i"].dropna().astype(str))
    has_v1 = set(b_valid.loc[b_valid["visitcd"] == 1, "i"].astype(str))
    has_v7 = set(b_valid.loc[b_valid["visitcd"] == 7, "i"].astype(str))
    v7 = sf.loc[sf["visit"] == 7].copy()
    v7["hh_pattern"] = np.where(
        ~v7["i"].isin(in_b),
        "no_sec0b",
        np.where(
            v7["i"].isin(has_v7) & ~v7["i"].isin(has_v1),
            "v2_to_7_calendar",
            np.where(
                v7["i"].isin(has_v1) & ~v7["i"].isin(has_v7),
                "v1_to_6_only",
                np.where(
                    v7["i"].isin(has_v1) & v7["i"].isin(has_v7),
                    "v1_and_v7_both",
                    "neither_v1_nor_v7",
                ),
            ),
        ),
    )
    v7_pattern_ct = (
        v7.groupby("hh_pattern", sort=True)
        .agg(
            n_hh=("i", "size"),
            pur_pos=("pur_pos", "sum"),
            own_pos=("own_pos", "sum"),
            either_pos=("either_pos", "sum"),
        )
        .astype(int)
    )

    # Verify consecutive visit gaps (recall.yml config-comment verification)
    b_u = (
        sec0b.loc[sec0b["visitcd"].notna() & sec0b["vdate"].notna()]
        .drop_duplicates(["i", "visitcd"])
        .sort_values(["i", "visitcd"])
    )
    b_dv = b_u.groupby("i")["visitcd"].diff()
    b_dd = b_u.groupby("i")["vdate"].diff().dt.days
    step_b = b_dd.loc[b_dv == 1]

    c_u = (
        sec0c.loc[sec0c["visitcd"].notna() & sec0c["vdate"].notna()]
        .sort_values(["i", "visitcd"])
    )
    c_dv = c_u.groupby("i")["visitcd"].diff()
    c_dd = c_u.groupby("i")["vdate"].diff().dt.days
    step_c = c_dd.loc[c_dv == 1]

    # SEC0C vs SEC0B overlap on visitcd 2, 3
    c23 = sec0c.loc[sec0c["visitcd"].isin([2, 3])].set_index(["i", "visitcd"])[
        ["s0result", "vdate"]
    ]
    b23 = (
        sec0b.loc[sec0b["visitcd"].isin([2, 3])]
        .drop_duplicates(["i", "visitcd"])
        .set_index(["i", "visitcd"])[["s0result", "vdate"]]
    )
    ov = c23.join(b23, lsuffix="_c", rsuffix="_b", how="inner")

    dups = b_valid.groupby(["i", "visitcd"]).size()
    eligibility = evaluate_pre_ruling_exposure_eligibility(
        sf, wave_evidence_tier="per_visit_long_shifted_dual_grid"
    )
    return {
        "wave": "1998-99",
        "evidence_tier": "per_visit_long_shifted_dual_grid",
        "n_sec0a_hh": int(sec0a_i.nunique()),
        "n_sec0b_hh": int(sec0b["i"].nunique()),
        "n_sec0c_hh": int(sec0c["i"].nunique()),
        "n_sec0a_minus_sec0b": int(len(set(sec0a_i.dropna()) - set(sec0b["i"].dropna()))),
        "n_sec0b_minus_sec0a": int(len(set(sec0b["i"].dropna()) - set(sec0a_i.dropna()))),
        "n_sec0b_null_visitcd": int(sec0b["visitcd"].isna().sum()),
        "n_sec0b_dup_pairs": int((dups > 1).sum()),
        "n_sec0b_dup_hh": int(dups.loc[dups > 1].index.get_level_values("i").nunique()),
        "n_pur_pos_hh": int(pur["i"].nunique()),
        "n_own_pos_hh": int(own["i"].nunique()),
        "sec0c_vs_sec0b_overlap": {
            "n_pairs": int(len(ov)),
            "date_exact_agree": int((ov["vdate_c"] == ov["vdate_b"]).sum()),
            "date_shifted_plus_5d": int(((ov["vdate_b"] - ov["vdate_c"]).dt.days == 5).sum()),
            "result_disagree": int(
                (
                    ov["s0result_c"].notna()
                    & ov["s0result_b"].notna()
                    & (ov["s0result_c"] != ov["s0result_b"])
                ).sum()
            ),
        },
        "gap_verification": {
            "sec0b_n_steps": int(len(step_b)),
            "sec0b_median_days": float(step_b.median()),
            "sec0b_exact_5d_share": float((step_b == 5).mean()),
            "sec0c_n_steps": int(len(step_c)),
            "sec0c_median_days": float(step_c.median()),
            "sec0c_exact_5d_share": float((step_c == 5).mean()),
        },
        "visit7_pattern_crosstab": v7_pattern_ct,
        "visit_crosstab": {k: v for k, v in ct.items() if k != "slot_frame"},
        "pre_ruling_eligibility": eligibility,
    }


def audit_wave_2005_06() -> dict[str, Any]:
    """Audit 2005-06 (GLSS5) parta/sec0 + partb/secb2 vs. sec9b and sec8h."""
    wdir = countries_root() / "GhanaLSS" / "2005-06"
    s0 = get_dataframe(str(wdir / "Data/parta/sec0.dta"), convert_categoricals=False)
    s0_i = _fmt_id_col(s0["hhid"])

    b1 = get_dataframe(str(wdir / "Data/partb/secb1.dta"), convert_categoricals=False)
    b1_i = _fmt_id_col(b1["hhid"])
    b1_dups = int((b1.groupby([b1_i, b1["visitno"]]).size() > 1).sum())

    b2 = get_dataframe(str(wdir / "Data/partb/secb2.dta"), convert_categoricals=False)
    b2["i"] = _fmt_id_col(b2["hhid"])
    b2["vdate"] = _parse_dmy(b2, "vday", "vmon", "vyr")
    b2_dups = int((b2.groupby(["i", "visitcd"]).size() > 1).sum())

    s9b = get_dataframe(str(wdir / "Data/partb/sec9b.dta"), convert_categoricals=False)
    s9b["i"] = _fmt_id_col(s9b["hhid"])
    pur = _positive_wide_visits(s9b, "i", {f"s9bq{k}": k + 1 for k in range(1, 11)})

    s8h = get_dataframe(str(wdir / "Data/partb/sec8h.dta"), convert_categoricals=False)
    s8h["i"] = _fmt_id_col(s8h["hhid"])
    own = _positive_wide_visits(
        s8h.loc[s8h["s8hq1"] == 1], "i", {f"s8hq{k}": k - 1 for k in range(3, 13)}
    )

    all_hhs = sorted(
        set(s0_i.dropna().astype(str))
        | set(b2["i"].dropna().astype(str))
        | set(pur["i"].dropna().astype(str))
        | set(own["i"].dropna().astype(str))
    )
    cover_rows = pd.DataFrame(
        {
            "i": b2["i"],
            "visit": b2["visitcd"],
            "result": b2["vres"],
            "dated": b2["vdate"].notna(),
        }
    )
    grid = normalize_per_visit_cover(
        cover_rows, households=all_hhs, visit_range=range(2, 12)
    )
    ct = cross_tabulate_visit_status_vs_food(grid, pur, own)
    sf = ct["slot_frame"]
    eligibility = evaluate_pre_ruling_exposure_eligibility(
        sf, wave_evidence_tier="per_visit_long_partb_grid"
    )
    return {
        "wave": "2005-06",
        "evidence_tier": "per_visit_long_partb_grid",
        "n_sec0_hh": int(s0_i.nunique()),
        "n_secb2_hh": int(b2["i"].nunique()),
        "n_sec0_minus_secb2": int(len(set(s0_i.dropna()) - set(b2["i"].dropna()))),
        "n_secb2_dup_pairs": b2_dups,
        "n_secb1_dup_pairs": b1_dups,
        "n_pur_pos_hh": int(pur["i"].nunique()),
        "n_own_pos_hh": int(own["i"].nunique()),
        "n_food_hh_absent_from_secb2": int(
            len((set(pur["i"]) | set(own["i"])) - set(b2["i"].dropna()))
        ),
        "visit_crosstab": {k: v for k, v in ct.items() if k != "slot_frame"},
        "pre_ruling_eligibility": eligibility,
    }


def audit_wave_2012_13() -> dict[str, Any]:
    """Audit 2012-13 (GLSS6) PARTB/secb2 vs. sec9b/sec8h and verify recall.yml."""
    wdir = countries_root() / "GhanaLSS" / "2012-13"
    loc = get_dataframe(str(wdir / "Data/PARTA/g6loc_edt.dta"), convert_categoricals=False)
    loc_i = loc["HID"].astype("string").str.strip()

    b2 = get_dataframe(str(wdir / "Data/PARTB/secb2.dta"), convert_categoricals=False)
    b2["i"] = b2["hid"].astype("string").str.strip()
    b2["vdate"] = _parse_dmy(b2, "vday", "vmon", "vyr")
    b2_dups = int((b2.groupby(["i", "visitcd"]).size() > 1).sum())

    s9b = get_dataframe(str(wdir / "Data/PARTB/sec9b.dta"), convert_categoricals=False)
    s9b["i"] = s9b["hid"].astype("string").str.strip()
    pur = _positive_wide_visits(s9b, "i", {f"s9bq{k}": k + 1 for k in range(1, 7)})

    s8h = get_dataframe(str(wdir / "Data/PARTB/sec8h.dta"), convert_categoricals=False)
    s8h["i"] = s8h["hid"].astype("string").str.strip()
    own = _positive_wide_visits(
        s8h.loc[s8h["s8hq1"] == 1], "i", {f"s8hq{k}": k - 1 for k in range(3, 9)}
    )

    all_hhs = sorted(
        set(loc_i.dropna().astype(str))
        | set(b2["i"].dropna().astype(str))
        | set(pur["i"].dropna().astype(str))
        | set(own["i"].dropna().astype(str))
    )
    cover_rows = pd.DataFrame(
        {
            "i": b2["i"],
            "visit": b2["visitcd"],
            "result": b2["vres"],
            "dated": b2["vdate"].notna(),
        }
    )
    grid = normalize_per_visit_cover(
        cover_rows, households=all_hhs, visit_range=range(2, 8)
    )
    ct = cross_tabulate_visit_status_vs_food(grid, pur, own)
    sf = ct["slot_frame"]

    # Verify consecutive visit gaps (recall.yml config-comment verification)
    b_u = (
        b2.loc[b2["visitcd"].notna() & b2["vdate"].notna()]
        .drop_duplicates(["i", "visitcd"])
        .sort_values(["i", "visitcd"])
    )
    b_dv = b_u.groupby("i")["visitcd"].diff()
    b_dd = b_u.groupby("i")["vdate"].diff().dt.days
    step_6 = b_dd.loc[b_dv == 1]

    vres_by_visit = pd.crosstab(b2["visitcd"], b2["vres"], dropna=False)
    eligibility = evaluate_pre_ruling_exposure_eligibility(
        sf, wave_evidence_tier="per_visit_long_partb_and_parta_grid"
    )
    return {
        "wave": "2012-13",
        "evidence_tier": "per_visit_long_partb_and_parta_grid",
        "n_g6loc_hh": int(loc_i.nunique()),
        "n_secb2_hh": int(b2["i"].nunique()),
        "n_secb2_dup_pairs": b2_dups,
        "n_pur_pos_hh": int(pur["i"].nunique()),
        "n_own_pos_hh": int(own["i"].nunique()),
        "n_food_hh_absent_from_secb2": int(
            len((set(pur["i"]) | set(own["i"])) - set(b2["i"].dropna()))
        ),
        "vres_by_visit": vres_by_visit,
        "gap_verification": {
            "secb2_n_steps": int(len(step_6)),
            "secb2_median_days": float(step_6.median()),
            "secb2_exact_5d_share": float((step_6 == 5).mean()),
        },
        "visit_crosstab": {k: v for k, v in ct.items() if k != "slot_frame"},
        "pre_ruling_eligibility": eligibility,
    }


def audit_wave_2016_17() -> dict[str, Any]:
    """Audit 2016-17 (GLSS7) g7sec0.hhstatus vs. g7sec9b_small and g7sec8h (!= 2)."""
    wdir = countries_root() / "GhanaLSS" / "2016-17"
    s0 = get_dataframe(str(wdir / "Data/g7sec0.dta"), convert_categoricals=False)
    s0["i"] = _fmt_clust_nh(s0, sep="/")
    d_intake = _parse_dmy(s0, "ddate", "mdate", "ydate")

    s9b = get_dataframe(str(wdir / "Data/g7sec9b_small.dta"), convert_categoricals=False)
    s9b["i"] = _fmt_clust_nh(s9b, sep="/")
    pur = _positive_wide_visits(s9b, "i", {f"s9bq{k}a": k + 1 for k in range(1, 7)})
    pur_counts = pur.groupby("i")["visit"].nunique()

    s8h = get_dataframe(str(wdir / "Data/g7sec8h.dta"), convert_categoricals=False)
    s8h["i"] = _fmt_clust_nh(s8h, sep="/")
    own = _positive_wide_visits(
        s8h.loc[s8h["s8hq1"] != 2], "i", {f"s8hq{k}q": k - 1 for k in range(3, 9)}
    )
    own_counts = own.groupby("i")["visit"].nunique()

    cover_hh = pd.DataFrame(
        {
            "i": s0["i"],
            "cover_status": s0["hhstatus"].map(
                {1: "all_7_visits_completed", 0: "not_all_visits_completed"}
            ),
        }
    )
    res = cross_tabulate_hh_summary_vs_food(
        cover_hh,
        pur_counts,
        own_counts,
        scheduled_asks=6,
        accepted_statuses=("all_7_visits_completed",),
    )
    all_hhs = sorted(
        set(s0["i"].dropna().astype(str))
        | set(pur_counts.index.astype(str))
        | set(own_counts.index.astype(str))
    )
    eligibility = evaluate_pre_ruling_exposure_eligibility(
        None,
        wave_evidence_tier="hh_binary_summary_only",
        households=all_hhs,
    )
    return {
        "wave": "2016-17",
        "evidence_tier": "hh_binary_summary_only",
        "n_g7sec0_hh": int(s0["i"].nunique()),
        "n_intake_undated_hh": int(d_intake.isna().sum()),
        "n_hhstatus_all_7": int((s0["hhstatus"] == 1).sum()),
        "n_hhstatus_not_all_7": int((s0["hhstatus"] == 0).sum()),
        "n_pur_pos_hh": int(len(pur_counts)),
        "n_own_pos_hh": int(len(own_counts)),
        "n_food_hh_absent_from_g7sec0": int(
            len((set(pur_counts.index) | set(own_counts.index)) - set(s0["i"].dropna()))
        ),
        "hh_crosstab": res,
        "pre_ruling_eligibility": eligibility,
    }


def audit_ghanalss_visit_status_all_waves() -> dict[str, Any]:
    """Run the complete 7-wave GhanaLSS visit-status & food-row audit (GH #1951)."""
    waves = {
        "1987-88": audit_wave_1987_88(),
        "1988-89": audit_wave_1988_89(),
        "1991-92": audit_wave_1991_92(),
        "1998-99": audit_wave_1998_99(),
        "2005-06": audit_wave_2005_06(),
        "2012-13": audit_wave_2012_13(),
        "2016-17": audit_wave_2016_17(),
    }
    recs = recall_records("GhanaLSS")
    recall_check = {}
    for w in ("1998-99", "2012-13"):
        rec = recs.get(w)
        recall_check[w] = {
            "recall_yml_basis": rec.basis if rec else None,
            "recall_yml_days": rec.recall_days if rec else None,
            "recall_yml_n_asks": rec.n_asks if rec else None,
            "measured_gaps": waves[w]["gap_verification"],
        }

    return {
        "schema_inventory": wave_cover_schema_inventory(),
        "waves": waves,
        "recall_config_comment_verification": recall_check,
    }
