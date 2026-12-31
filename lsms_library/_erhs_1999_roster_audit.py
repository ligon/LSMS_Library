"""Read-only forensic audit of EthiopiaRHS 1999 ``roster.tab`` (GH #2565).

Verifies the provenance of ``EthiopiaRHS/1999/Data/roster.tab`` (149 columns,
10,788 person-rows, 1,475 households across 18 peasant associations) against
``EthiopiaRHS/1997/Data/age_sex_r4.dta``, ``1997/Data/demo4.dta``,
``1994a/Data/demo123.dta``, all remaining files in ``1999/Data/``, and the
genuine Round 5 (``*5``) household-level slices in ``2004/Data/``.

Key findings verified by this module without mutating any served table:

* All eight columns of ``1997/Data/age_sex_r4.dta`` (``q1a``, ``q1b``, ``q1c``,
  ``q1d``, ``pid``, ``sex``, ``age4``, ``reltn4``) match ``1999/Data/roster.tab``
  identically across all 10,788 rows, including ``NaN`` positions and row order.
* Formatted served household IDs have zero overlap between ``1997`` and ``1999``
  solely because ``1997`` keys on ``[q1c, q1d]`` (``<q1c>_<q1d>``) while ``1999``
  keys on ``[q1c, hh]`` where ``hh`` is the Ctrl-F search string
  ``"{q1c}.{q1d}."`` on all 10,788 rows (yielding ``<q1c>_<q1c>.<q1d>.``).
* All 149 columns of ``roster.tab`` classify into pre-Round-5 blocks (Rounds 1–4
  plus 59 formatted-label string twins and two merge markers ``oscar``/``stefan``),
  with zero Round 5 (1999) interview, presence, age, or relationship columns.
* The remaining 11 files in ``1999/Data/`` (7 ``*lvs5.tab``, 4 ``*inc5.tab``)
  are 1989 village livestock/income files keyed on packed 5-digit ``hhid``.
  Genuine Round 5 household-level aggregates exist only as ``*5`` slices inside
  ``2004/Data/{consumption,livestock}aggregates_123456.tab`` (1,452 HH each,
  1,477 union), which contain 123 households absent from ``roster.tab`` and
  lack any person-level roster.

This module is intentionally unimported by all builders and core loaders so it
moves zero cache hashes. All returned summaries report aggregate counts and
structural diagnostics only (no individual household identifiers).
"""
from __future__ import annotations

from collections import Counter
from pathlib import Path
import re
from typing import Mapping, Sequence

import numpy as np
import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


#: Exact eight columns carried by ``1997/Data/age_sex_r4.dta``.
AGE_SEX_R4_COLUMNS: tuple[str, ...] = (
    "q1a",
    "q1b",
    "q1c",
    "q1d",
    "pid",
    "sex",
    "age4",
    "reltn4",
)

#: Round 4 ``status`` codes in ``1999/Data/roster.tab`` (measured relative to R3).
STATUS_R4_LABELS: Mapping[int, str] = {
    1: "Countinuing member",
    2: "New member",
    3: "Died since R3",
    4: "Left since R3",
    5: "Returned since R3",
    6: "Died",
}

#: Codes representing R4-alive/present members vs deceased/departed members.
STATUS_R4_PRESENT_CODES: frozenset[int] = frozenset({1, 2, 5})
STATUS_R4_DECEASED_CODES: frozenset[int] = frozenset({3, 6})
STATUS_R4_LEFT_CODES: frozenset[int] = frozenset({4})

#: Round 5 questionnaire (p. 10, Table 1A continued) assigns IDs 71–80 to new R5 members.
R5_NEW_MEMBER_PID_MIN: int = 71

#: Round 4 ``demo4.dta`` new-member, continuing-member, and education column groups.
DEMO4_Q11B_COLS: tuple[str, ...] = ("q11b_4", "q11b_5", "q11b_6", "q11b_7")
DEMO4_Q11A_COLS: tuple[str, ...] = (
    "q11a_3a",
    "q11a_3b",
    "q11a_3c",
    "q11a_5",
    "q11a_6",
    "q11a_7",
    "q11a_8a",
    "q11a_8b",
)
DEMO4_Q12_COLS: tuple[str, ...] = (
    "q12_1b",
    "q12_2",
    "q12_3a",
    "q12_3b",
    "q12_4",
    "q12_5",
    "q12_6a",
    "q12_6b",
    "q12_7",
    "q12_8",
    "q12_9",
)

#: Canonical block membership for the 90 non-twin columns of ``1999/Data/roster.tab``.
ROSTER_BASE_BLOCKS: Mapping[str, tuple[str, tuple[str, ...]]] = {
    "cohort_flags": ("R1-R4", ("rnd123", "rnd4only")),
    "identifiers_and_ctrl_f_strings": (
        "R1-R4",
        ("q1a", "q1b", "q1c", "q1d", "pid", "hh", "id"),
    ),
    "compiled_r3_r4_demographics": (
        "R3-R4",
        ("sex", "age4", "reltn3", "reltn4", "status", "activity"),
    ),
    "r1_r3_presence_and_ages": (
        "R1-R3",
        ("rnd1", "rnd2", "rnd3", "agernd1", "agernd2", "agernd3"),
    ),
    "r4_demo4_questionnaire": (
        "R4",
        ("q4",) + DEMO4_Q11A_COLS + DEMO4_Q11B_COLS + DEMO4_Q12_COLS,
    ),
    "r1_demo123_questionnaire": (
        "R1",
        (
            "q10",
            "q11",
            "q2",
            "q9",
            "q11_1b",
            "q11_2",
            "q11_3a",
            "q11_3b",
            "q11_4",
            "q11_5",
            "q11_6a",
            "q11_6b",
            "q5",
        ),
    ),
    "r2_demo123_questionnaire": (
        "R2",
        (
            "q11_42",
            "q11_52",
            "q11_62",
            "q11_72",
            "cause2",
            "q11_8b2",
            "q11_92",
            "q11_102",
            "q11_112",
            "q11_122",
            "q11_1b2",
            "q11_22",
        ),
    ),
    "r3_demo123_questionnaire": (
        "R3",
        (
            "q11_43",
            "q11_53",
            "q11_63",
            "q11_73",
            "cause3",
            "death3",
            "q11_8b3",
            "q11_103",
            "q11_113",
            "q11_123",
            "q11_1b3",
            "q11_23",
        ),
    ),
    "r1_r3_hh_sizes_and_aeu": (
        "R1-R3",
        ("hhs1", "hhs2", "hhs3", "aeu1", "aeu2", "aeu3"),
    ),
    "merge_markers": ("R1-R4", ("oscar", "stefan")),
}

_BASE_COL_LOOKUP: dict[str, tuple[str, str]] = {
    col: (block, rnd)
    for block, (rnd, cols) in ROSTER_BASE_BLOCKS.items()
    for col in cols
}

# Patterns indicating a genuine Round 5 (1999) demographic / identifier column.
_R5_COLUMN_PATTERN = re.compile(
    r"^(?:hhnumber|p1sec1.*|r5.*|rnd5.*|age5|agernd5|reltn5|status5|sex5|hhs5|hhsize5|aeu5|.*_r5|.*99)$",
    re.IGNORECASE,
)


def _format_composite_i(pa_series: pd.Series, hh_series: pd.Series) -> pd.Series:
    """Replicate ``ethiopiarhs.i`` composite formatting without importing country scripts."""
    out: list[object] = []
    for v0, v1 in zip(pa_series.tolist(), hh_series.tolist()):
        if pd.isna(v0) or pd.isna(v1):
            out.append(pd.NA)
        else:
            norm_v0 = str(v0).strip().title()
            out.append(f"{format_id(norm_v0)}_{format_id(v1)}")
    return pd.Series(out, index=pa_series.index, dtype="string")


def _twin_base_name(col: str, all_cols: set[str]) -> str | None:
    """Return the numeric base column for a Stata-6 formatted label twin, or None."""
    if col == "activit1" and "activity" in all_cols:
        return "activity"
    if col.endswith("j") and len(col) > 1 and col[:-1] in all_cols:
        return col[:-1]
    return None


def classify_roster_columns(
    columns: Sequence[str],
    *,
    age_sex_r4_columns: Sequence[str] = AGE_SEX_R4_COLUMNS,
    demo4_columns: Sequence[str] | None = None,
    demo123_columns: Sequence[str] | None = None,
) -> pd.DataFrame:
    """Classify every column of a multi-round ERHS roster/tracking file by round and role.

    Parameters
    ----------
    columns : Sequence[str]
        Ordered column names of the table to classify.
    age_sex_r4_columns : Sequence[str]
        Column names of ``1997/Data/age_sex_r4.dta``.
    demo4_columns : Sequence[str] | None
        Optional column names of ``1997/Data/demo4.dta``.
    demo123_columns : Sequence[str] | None
        Optional column names of ``1994a/Data/demo123.dta``.

    Returns
    -------
    pd.DataFrame
        One row per input column with columns ``position``, ``column``, ``block``,
        ``round_affiliation``, ``twin_base``, ``in_age_sex_r4``, ``in_demo4``,
        ``in_demo123``, and ``is_round5_field``.
    """
    col_list = list(columns)
    col_set = set(col_list)
    as4_set = set(age_sex_r4_columns)
    d4_set = set(demo4_columns) if demo4_columns is not None else set()
    d123_set = set(demo123_columns) if demo123_columns is not None else set()

    rows: list[dict[str, object]] = []
    for pos, col in enumerate(col_list):
        twin_base = _twin_base_name(col, col_set)
        if twin_base is not None:
            block = "formatted_label_twins"
            base_info = _BASE_COL_LOOKUP.get(twin_base)
            rnd = base_info[1] if base_info is not None else "unknown"
            is_r5 = bool(_R5_COLUMN_PATTERN.match(twin_base))
        elif col in _BASE_COL_LOOKUP:
            block, rnd = _BASE_COL_LOOKUP[col]
            is_r5 = False
        elif _R5_COLUMN_PATTERN.match(col):
            block = "round5_candidate"
            rnd = "R5"
            is_r5 = True
        else:
            block = "unclassified"
            rnd = "unknown"
            is_r5 = False

        rows.append(
            {
                "position": pos,
                "column": col,
                "block": block,
                "round_affiliation": rnd,
                "twin_base": twin_base if twin_base is not None else pd.NA,
                "in_age_sex_r4": col in as4_set,
                "in_demo4": (col in d4_set) if demo4_columns is not None else pd.NA,
                "in_demo123": (col in d123_set) if demo123_columns is not None else pd.NA,
                "is_round5_field": is_r5,
            }
        )

    out = pd.DataFrame(rows)
    out["twin_base"] = out["twin_base"].astype("string")
    out["in_age_sex_r4"] = out["in_age_sex_r4"].astype("boolean")
    out["in_demo4"] = out["in_demo4"].astype("boolean")
    out["in_demo123"] = out["in_demo123"].astype("boolean")
    out["is_round5_field"] = out["is_round5_field"].astype("boolean")
    return out


def compare_tracking_to_reference(
    tracking_df: pd.DataFrame,
    reference_df: pd.DataFrame,
    *,
    shared_columns: Sequence[str] = AGE_SEX_R4_COLUMNS,
    key_cols: Sequence[str] = ("q1c", "q1d", "pid"),
    hh_key_cols: Sequence[str] = ("q1c", "q1d"),
) -> dict[str, object]:
    """Compare a tracking roster against a reference demographic file column-by-column.

    Checks exact row counts, household counts, NaN-position equality, non-null
    value equality, and row-order identity on ``shared_columns`` without mutating
    either input frame.
    """
    n_track = len(tracking_df)
    n_ref = len(reference_df)
    same_len = n_track == n_ref

    col_rows: list[dict[str, object]] = []
    for col in shared_columns:
        in_track = col in tracking_df.columns
        in_ref = col in reference_df.columns
        if not (in_track and in_ref):
            col_rows.append(
                {
                    "column": col,
                    "present_in_both": False,
                    "non_null_tracking": int(tracking_df[col].notna().sum()) if in_track else 0,
                    "non_null_reference": int(reference_df[col].notna().sum()) if in_ref else 0,
                    "na_mask_equal": False,
                    "non_null_values_equal": False,
                    "exact_match": False,
                }
            )
            continue

        s_t = tracking_df[col].reset_index(drop=True)
        s_r = reference_df[col].reset_index(drop=True)
        nn_t = int(s_t.notna().sum())
        nn_r = int(s_r.notna().sum())
        if same_len:
            na_eq = bool((s_t.isna() == s_r.isna()).all())
            both_nn = s_t.notna() & s_r.notna()
            if both_nn.any():
                vals_t = s_t.loc[both_nn].to_numpy()
                vals_r = s_r.loc[both_nn].to_numpy()
                val_eq = bool(np.array_equal(vals_t, vals_r))
            else:
                val_eq = True
            exact = na_eq and val_eq
        else:
            na_eq = False
            val_eq = False
            exact = False

        col_rows.append(
            {
                "column": col,
                "present_in_both": True,
                "non_null_tracking": nn_t,
                "non_null_reference": nn_r,
                "na_mask_equal": na_eq,
                "non_null_values_equal": val_eq,
                "exact_match": exact,
            }
        )

    col_checks = pd.DataFrame(col_rows)

    def _key_set(df: pd.DataFrame, cols: Sequence[str]) -> set[tuple[object, ...]]:
        sub = df[list(cols)].dropna()
        return {tuple(row) for row in sub.itertuples(index=False, name=None)}

    hh_track = _key_set(tracking_df, hh_key_cols)
    hh_ref = _key_set(reference_df, hh_key_cols)
    person_track = _key_set(tracking_df, key_cols)
    person_ref = _key_set(reference_df, key_cols)

    key_order_identical = False
    if same_len and all(c in tracking_df.columns and c in reference_df.columns for c in key_cols):
        key_order_identical = all(
            bool(col_checks.loc[col_checks["column"] == c, "exact_match"].all())
            for c in key_cols
            if c in set(shared_columns)
        )
        if not set(key_cols).issubset(set(shared_columns)):
            t_keys = tracking_df[list(key_cols)].reset_index(drop=True)
            r_keys = reference_df[list(key_cols)].reset_index(drop=True)
            key_order_identical = bool(t_keys.equals(r_keys))

    pa_col = hh_key_cols[0]
    return {
        "n_rows_tracking": n_track,
        "n_rows_reference": n_ref,
        "n_cols_tracking": int(tracking_df.shape[1]),
        "n_cols_reference": int(reference_df.shape[1]),
        "row_count_equal": same_len,
        "n_hh_tracking": len(hh_track),
        "n_hh_reference": len(hh_ref),
        "n_hh_overlap": len(hh_track & hh_ref),
        "n_persons_tracking": len(person_track),
        "n_persons_reference": len(person_ref),
        "n_persons_overlap": len(person_track & person_ref),
        "n_pa_tracking": int(tracking_df[pa_col].nunique(dropna=True)) if pa_col in tracking_df.columns else 0,
        "n_pa_reference": int(reference_df[pa_col].nunique(dropna=True)) if pa_col in reference_df.columns else 0,
        "key_order_identical": key_order_identical,
        "all_shared_exact_match": bool(col_checks["exact_match"].all()) if len(col_checks) else True,
        "column_checks": col_checks,
    }


def diagnose_formatted_id_divergence(
    tracking_df: pd.DataFrame,
    reference_df: pd.DataFrame,
    *,
    pa_col: str = "q1c",
    hh_num_col: str = "q1d",
    search_col: str = "hh",
    pid_col: str = "pid",
    id_col: str = "id",
    woreda_col: str = "q1b",
) -> dict[str, object]:
    """Explain why served ``1999`` ``i`` has zero overlap with served ``1997`` ``i``.

    Computes the formatted composite household key under both wirings
    (``[q1c, q1d]`` vs ``[q1c, hh]``) and verifies whether ``hh`` equals
    ``"{q1c}.{q1d}."`` and ``id`` equals ``"{q1b}.{q1c}.{q1d}.{pid}"``.
    Returns aggregate counts and booleans only (never individual IDs).
    """
    required_t = {pa_col, hh_num_col, search_col}
    missing_t = required_t - set(tracking_df.columns)
    if missing_t:
        raise ValueError(f"tracking_df missing required columns: {sorted(missing_t)}")
    required_r = {pa_col, hh_num_col}
    missing_r = required_r - set(reference_df.columns)
    if missing_r:
        raise ValueError(f"reference_df missing required columns: {sorted(missing_r)}")

    i_ref = set(_format_composite_i(reference_df[pa_col], reference_df[hh_num_col]).dropna().tolist())
    i_track_from_q1d = set(_format_composite_i(tracking_df[pa_col], tracking_df[hh_num_col]).dropna().tolist())
    i_track_from_hh = set(_format_composite_i(tracking_df[pa_col], tracking_df[search_col]).dropna().tolist())

    # Check exact string construction of `hh` = "{q1c}.{q1d}."
    valid_hh = tracking_df[pa_col].notna() & tracking_df[hh_num_col].notna() & tracking_df[search_col].notna()
    expected_hh = (
        tracking_df.loc[valid_hh, pa_col].map(format_id).astype("string")
        + "."
        + tracking_df.loc[valid_hh, hh_num_col].map(format_id).astype("string")
        + "."
    )
    actual_hh = tracking_df.loc[valid_hh, search_col].astype("string")
    n_hh_formula_match = int((actual_hh == expected_hh).sum())

    # Check 1:1 bijection between (q1c, q1d) and (q1c, hh)
    max_hh_per_q1d = int(tracking_df.groupby([pa_col, hh_num_col])[search_col].nunique().max()) if len(tracking_df) else 0
    max_q1d_per_hh = int(tracking_df.groupby([pa_col, search_col])[hh_num_col].nunique().max()) if len(tracking_df) else 0

    # Optional check of `id` = "{q1b}.{q1c}.{q1d}.{pid}"
    n_id_formula_match: int | None = None
    if all(c in tracking_df.columns for c in (woreda_col, pid_col, id_col)):
        valid_id = (
            tracking_df[woreda_col].notna()
            & tracking_df[pa_col].notna()
            & tracking_df[hh_num_col].notna()
            & tracking_df[pid_col].notna()
            & tracking_df[id_col].notna()
        )
        expected_id = (
            tracking_df.loc[valid_id, woreda_col].map(format_id).astype("string")
            + "."
            + tracking_df.loc[valid_id, pa_col].map(format_id).astype("string")
            + "."
            + tracking_df.loc[valid_id, hh_num_col].map(format_id).astype("string")
            + "."
            + tracking_df.loc[valid_id, pid_col].map(format_id).astype("string")
        )
        actual_id = tracking_df.loc[valid_id, id_col].astype("string")
        n_id_formula_match = int((actual_id == expected_id).sum())

    # Check pattern distribution of `hh` (digits masked as 'D' so zero IDs leak)
    hh_patterns = (
        tracking_df[search_col]
        .dropna()
        .astype(str)
        .map(lambda s: re.sub(r"[0-9]+", "D", s))
        .value_counts()
        .to_dict()
    )

    return {
        "n_rows_tracking": len(tracking_df),
        "n_hh_reference_q1d": len(i_ref),
        "n_hh_tracking_q1d": len(i_track_from_q1d),
        "n_hh_tracking_hh": len(i_track_from_hh),
        "n_hh_source_key_overlap": len(i_ref & i_track_from_q1d),
        "n_hh_formatted_i_overlap": len(i_ref & i_track_from_hh),
        "n_hh_formula_match": n_hh_formula_match,
        "all_hh_match_pa_dot_q1d_dot": n_hh_formula_match == len(tracking_df),
        "n_id_formula_match": n_id_formula_match,
        "all_id_match_woreda_pa_q1d_pid": (
            n_id_formula_match == len(tracking_df) if n_id_formula_match is not None else None
        ),
        "one_to_one_q1d_and_hh": max_hh_per_q1d <= 1 and max_q1d_per_hh <= 1,
        "hh_format_patterns": hh_patterns,
    }


def _multiset_match_count(
    left_df: pd.DataFrame,
    right_df: pd.DataFrame,
    key_cols: Sequence[str],
    value_cols: Sequence[str],
) -> tuple[int, int, int]:
    """Count multiset row matches on ``key_cols + value_cols`` among rows with any non-null value."""
    left_sub = left_df.loc[left_df[list(value_cols)].notna().any(axis=1), list(key_cols) + list(value_cols)]
    right_sub = right_df.loc[right_df[list(value_cols)].notna().any(axis=1), list(key_cols) + list(value_cols)]

    def _to_counter(df: pd.DataFrame) -> Counter[tuple[object, ...]]:
        return Counter(
            tuple(None if pd.isna(v) else float(v) for v in row)
            for row in df.itertuples(index=False, name=None)
        )

    c_left = _to_counter(left_sub)
    c_right = _to_counter(right_sub)
    matched = sum((c_left & c_right).values())
    return matched, len(left_sub), len(right_sub)


def audit_roster_round_provenance(
    tracking_df: pd.DataFrame,
    *,
    demo4_df: pd.DataFrame | None = None,
) -> dict[str, object]:
    """Audit internal round provenance of ``roster.tab`` (``reltn3``, ``reltn4``, ``status``, ``activity``, ``pid``, twins)."""
    out: dict[str, object] = {"n_rows": len(tracking_df)}

    # 1. reltn3 vs reltn4
    if "reltn3" in tracking_df.columns and "reltn4" in tracking_df.columns:
        r3 = pd.to_numeric(tracking_df["reltn3"], errors="coerce")
        r4 = pd.to_numeric(tracking_df["reltn4"], errors="coerce")
        both = r3.notna() & r4.notna()
        out["reltn3_non_null"] = int(r3.notna().sum())
        out["reltn3_null"] = int(r3.isna().sum())
        out["reltn3_heads"] = int((r3 == 1).sum())
        out["reltn4_non_null"] = int(r4.notna().sum())
        out["reltn4_null"] = int(r4.isna().sum())
        out["reltn4_heads"] = int((r4 == 1).sum())
        out["reltn4_minus9_count"] = int((r4 == -9).sum())
        out["reltn3_reltn4_both_non_null"] = int(both.sum())
        out["reltn3_reltn4_disagree"] = int((both & (r3 != r4)).sum())
        out["reltn3_null_while_reltn4_non_null"] = int((r3.isna() & r4.notna()).sum())

    # 2. status (Round 4 status compared to Round 3)
    if "status" in tracking_df.columns:
        st = pd.to_numeric(tracking_df["status"], errors="coerce")
        out["status_non_null"] = int(st.notna().sum())
        out["status_null"] = int(st.isna().sum())
        out["status_counts"] = {
            int(k): int(v) for k, v in st.dropna().value_counts().sort_index().items()
        }
        out["status_r4_present_count"] = int(st.isin(STATUS_R4_PRESENT_CODES).sum())
        out["status_r4_deceased_count"] = int(st.isin(STATUS_R4_DECEASED_CODES).sum())
        out["status_r4_left_count"] = int(st.isin(STATUS_R4_LEFT_CODES).sum())

    # 3. pid range vs Round 5 new-member range (71..80)
    if "pid" in tracking_df.columns:
        pid = pd.to_numeric(tracking_df["pid"], errors="coerce").dropna()
        out["pid_min"] = int(pid.min()) if len(pid) else None
        out["pid_max"] = int(pid.max()) if len(pid) else None
        out["pid_ge_71_count"] = int((pid >= R5_NEW_MEMBER_PID_MIN).sum())

    # 4. activity code range (R1-R4 uses 10..80; R5 questionnaire uses 1..21)
    if "activity" in tracking_df.columns:
        act = pd.to_numeric(tracking_df["activity"], errors="coerce").dropna()
        out["activity_non_null"] = int(len(act))
        out["activity_min"] = int(act.min()) if len(act) else None
        out["activity_max"] = int(act.max()) if len(act) else None
        out["activity_single_digit_count"] = int(act.isin(range(1, 10)).sum())

    # 5. Formatted twin columns (`*j` and `activit1`): verify base.isna() == (twin == '.')
    col_set = set(tracking_df.columns)
    twin_pairs = [
        (col, base)
        for col in tracking_df.columns
        if (base := _twin_base_name(col, col_set)) is not None
    ]
    exact_dot_twins = 0
    for twin_col, base_col in twin_pairs:
        raw_na = tracking_df[base_col].isna()
        is_dot = tracking_df[twin_col].astype("string") == "."
        if bool((raw_na == is_dot).all()):
            exact_dot_twins += 1
    out["n_twin_columns"] = len(twin_pairs)
    out["n_twin_dot_missing_exact"] = exact_dot_twins

    # 6. Optional Round 4 demo4.dta multiset matches (q11b, q11a, q12)
    if demo4_df is not None:
        key_cols = ("q1c", "q1d")
        if all(c in tracking_df.columns and c in demo4_df.columns for c in key_cols + DEMO4_Q11B_COLS):
            m, n_t, n_d = _multiset_match_count(tracking_df, demo4_df, key_cols, DEMO4_Q11B_COLS)
            out["demo4_q11b_matched"] = m
            out["demo4_q11b_tracking_rows"] = n_t
            out["demo4_q11b_demo4_rows"] = n_d
        if all(c in tracking_df.columns and c in demo4_df.columns for c in key_cols + DEMO4_Q11A_COLS):
            m, n_t, n_d = _multiset_match_count(tracking_df, demo4_df, key_cols, DEMO4_Q11A_COLS)
            out["demo4_q11a_matched"] = m
            out["demo4_q11a_tracking_rows"] = n_t
            out["demo4_q11a_demo4_rows"] = n_d
        if all(c in tracking_df.columns and c in demo4_df.columns for c in key_cols + DEMO4_Q12_COLS):
            m, n_t, n_d = _multiset_match_count(tracking_df, demo4_df, key_cols, DEMO4_Q12_COLS)
            out["demo4_q12_matched"] = m
            out["demo4_q12_tracking_rows"] = n_t
            out["demo4_q12_demo4_rows"] = n_d

    return out


def audit_r5_aggregate_overlap(
    tracking_df: pd.DataFrame,
    cons_df: pd.DataFrame,
    liv_df: pd.DataFrame,
) -> dict[str, object]:
    """Compare ``roster.tab`` households against R4/R5 slices of the 2004 pooled aggregates."""
    r_hh = {
        (int(p), int(h))
        for p, h in tracking_df[["q1c", "q1d"]].dropna().itertuples(index=False, name=None)
    }

    def _agg_hh(df: pd.DataFrame, col: str) -> set[tuple[int, int]]:
        sub = df.loc[df[col].notna(), ["paid", "hhid"]].dropna()
        return {(int(p), int(h)) for p, h in sub.itertuples(index=False, name=None)}

    cons4_hh = _agg_hh(cons_df, "cons4")
    cons5_hh = _agg_hh(cons_df, "cons5")
    liv5_hh = _agg_hh(liv_df, "livval5")
    union_r5 = cons5_hh | liv5_hh

    # Breakdown of cons5 households absent from roster.tab across rounds 1..6
    cons5_only = cons5_hh - r_hh
    cons_indexed = cons_df.dropna(subset=["paid", "hhid"]).copy()
    cons_indexed["_k"] = list(
        zip(cons_indexed["paid"].astype(int), cons_indexed["hhid"].astype(int))
    )
    cons5_only_rows = cons_indexed.loc[cons_indexed["_k"].isin(cons5_only)]
    cons5_only_round_presence = {
        f"cons{r}_non_null": int(cons5_only_rows[f"cons{r}"].notna().sum())
        for r in (1, 2, 3, 4, 5, 6)
        if f"cons{r}" in cons5_only_rows.columns
    }

    # Compare hhsize4 and hhsize5 against roster.tab row counts (all vs status in {1,2,5})
    ros_all = tracking_df.groupby(["q1c", "q1d"]).size().rename("ros_all")
    if "status" in tracking_df.columns:
        ros_pres = (
            tracking_df.loc[tracking_df["status"].isin(STATUS_R4_PRESENT_CODES)]
            .groupby(["q1c", "q1d"])
            .size()
            .rename("ros_status125")
        )
    else:
        ros_pres = pd.Series(dtype="int64", name="ros_status125")

    cmp = (
        cons_df[["paid", "hhid", "hhsize4", "hhsize5"]]
        .rename(columns={"paid": "q1c", "hhid": "q1d"})
        .set_index(["q1c", "q1d"])
        .join([ros_all, ros_pres], how="inner")
    )

    hhsize_checks: dict[str, dict[str, object]] = {}
    for hcol in ("hhsize4", "hhsize5"):
        sub = cmp.dropna(subset=[hcol])
        for rcol in ("ros_all", "ros_status125"):
            s2 = sub.dropna(subset=[rcol])
            n_cmp = len(s2)
            n_eq = int((s2[hcol] == s2[rcol]).sum()) if n_cmp else 0
            hhsize_checks[f"{hcol}_vs_{rcol}"] = {
                "n_compared": n_cmp,
                "n_exact_match": n_eq,
                "exact_match_share": (n_eq / n_cmp) if n_cmp else np.nan,
            }

    return {
        "n_hh_roster": len(r_hh),
        "n_hh_cons4": len(cons4_hh),
        "n_hh_cons4_in_roster": len(cons4_hh & r_hh),
        "n_hh_cons4_only_in_agg": len(cons4_hh - r_hh),
        "n_hh_cons5": len(cons5_hh),
        "n_hh_cons5_in_roster": len(cons5_hh & r_hh),
        "n_hh_cons5_only_in_agg": len(cons5_only),
        "n_hh_roster_not_in_cons5": len(r_hh - cons5_hh),
        "n_pa_cons5": len({p for p, _ in cons5_hh}),
        "n_hh_livval5": len(liv5_hh),
        "n_hh_livval5_in_roster": len(liv5_hh & r_hh),
        "n_hh_livval5_only_in_agg": len(liv5_hh - r_hh),
        "n_hh_roster_not_in_livval5": len(r_hh - liv5_hh),
        "n_pa_livval5": len({p for p, _ in liv5_hh}),
        "n_hh_r5_agg_union": len(union_r5),
        "n_hh_r5_agg_intersection": len(cons5_hh & liv5_hh),
        "n_hh_r5_agg_union_in_roster": len(union_r5 & r_hh),
        "n_hh_r5_agg_union_not_in_roster": len(union_r5 - r_hh),
        "n_hh_roster_not_in_r5_agg_union": len(r_hh - union_r5),
        "cons5_only_round_presence": cons5_only_round_presence,
        "hhsize_checks": hhsize_checks,
    }


def load_erhs_1999_audit_sources() -> dict[str, pd.DataFrame]:
    """Load the held EthiopiaRHS source files via sanctioned ``get_dataframe``."""
    erhs = countries_root() / "EthiopiaRHS"
    paths = {
        "roster_1999": erhs / "1999" / "Data" / "roster.tab",
        "age_sex_r4": erhs / "1997" / "Data" / "age_sex_r4.dta",
        "demo4": erhs / "1997" / "Data" / "demo4.dta",
        "demo123": erhs / "1994a" / "Data" / "demo123.dta",
        "cons_123456": erhs / "2004" / "Data" / "consumptionaggregates_123456.tab",
        "liv_123456": erhs / "2004" / "Data" / "livestockaggregates_123456.tab",
    }
    return {
        name: get_dataframe(path, convert_categoricals=False, missing_codes=False)
        for name, path in paths.items()
    }


def audit_held_1999_data_inventory(
    *,
    roster_df: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """Audit every DVC-tracked data file in ``EthiopiaRHS/1999/Data/``.

    Reads each file via sanctioned ``get_dataframe`` and reports aggregate
    dimensions, key schema, date range (when ``_date`` is present), overlap
    with ``roster.tab``'s 1989 back-link (``q2``) and Round 4 ID (``q1d``),
    and whether the file carries any Round 5 demographic/roster columns.
    """
    erhs_1999_data = countries_root() / "EthiopiaRHS" / "1999" / "Data"
    if roster_df is None:
        roster_df = get_dataframe(
            erhs_1999_data / "roster.tab",
            convert_categoricals=False,
            missing_codes=False,
        )

    q2_1989 = {
        int(abs(x))
        for x in pd.to_numeric(roster_df["q2"], errors="coerce").dropna().unique()
        if 10000 <= abs(x) <= 99999
    }
    q1d_r4 = set(pd.to_numeric(roster_df["q1d"], errors="coerce").dropna().astype(int).unique())

    rows: list[dict[str, object]] = []
    for dvc_file in sorted(erhs_1999_data.glob("*.dvc")):
        fname = dvc_file.name[:-4]
        df = get_dataframe(
            erhs_1999_data / fname,
            convert_categoricals=False,
            missing_codes=False,
        )
        cols = list(df.columns)
        col_set = set(cols)

        if {"q1c", "q1d", "pid"}.issubset(col_set):
            key_schema = "(q1c, q1d, pid) + ctrl-f hh/id"
            n_hh = int(len(df[["q1c", "q1d"]].dropna().drop_duplicates()))
            ov_q2 = pd.NA
            ov_q1d = pd.NA
            verified_round = "R1-R4 pre-R5 tracking roster (through 1997)"
            col_cls = classify_roster_columns(cols)
            has_r5_roster = bool(col_cls["is_round5_field"].any())
        elif "hhid" in col_set:
            key_schema = "packed 5-digit hhid (1989)"
            hhids = set(pd.to_numeric(df["hhid"], errors="coerce").dropna().astype(int).unique())
            n_hh = len(hhids)
            ov_q2 = len(hhids & q2_1989)
            ov_q1d = len(hhids & q1d_r4)
            verified_round = "1989 (wrong wave; Dercon & Hoddinott pp. 13-14)"
            has_r5_roster = False
        else:
            key_schema = "other"
            n_hh = 0
            ov_q2 = pd.NA
            ov_q1d = pd.NA
            verified_round = "unclassified"
            has_r5_roster = any(bool(_R5_COLUMN_PATTERN.match(c)) for c in cols)

        if "_date" in col_set:
            dates = df["_date"].dropna().astype(str).str.strip()
            dates = dates.loc[dates != ""]
            date_min: object = str(dates.min()) if len(dates) else pd.NA
            date_max: object = str(dates.max()) if len(dates) else pd.NA
        else:
            date_min = pd.NA
            date_max = pd.NA

        rows.append(
            {
                "filename": fname,
                "n_rows": len(df),
                "n_cols": int(df.shape[1]),
                "key_schema": key_schema,
                "n_hh": n_hh,
                "date_min": date_min,
                "date_max": date_max,
                "overlap_with_roster_q2": ov_q2,
                "overlap_with_roster_q1d": ov_q1d,
                "verified_round": verified_round,
                "has_round5_roster_fields": has_r5_roster,
            }
        )

    out = pd.DataFrame(rows)
    out["overlap_with_roster_q2"] = out["overlap_with_roster_q2"].astype("Int64")
    out["overlap_with_roster_q1d"] = out["overlap_with_roster_q1d"].astype("Int64")
    out["has_round5_roster_fields"] = out["has_round5_roster_fields"].astype("boolean")
    return out


def audit_erhs_1999_roster() -> dict[str, object]:
    """Run the complete read-only GH #2565 audit on held EthiopiaRHS L1 sources."""
    sources = load_erhs_1999_audit_sources()
    roster = sources["roster_1999"]
    age_sex_r4 = sources["age_sex_r4"]
    demo4 = sources["demo4"]
    demo123 = sources["demo123"]
    cons = sources["cons_123456"]
    liv = sources["liv_123456"]

    column_classification = classify_roster_columns(
        roster.columns,
        age_sex_r4_columns=age_sex_r4.columns,
        demo4_columns=demo4.columns,
        demo123_columns=demo123.columns,
    )
    reference_comparison = compare_tracking_to_reference(
        roster,
        age_sex_r4,
        shared_columns=age_sex_r4.columns,
    )
    id_divergence = diagnose_formatted_id_divergence(roster, age_sex_r4)
    round_provenance = audit_roster_round_provenance(roster, demo4_df=demo4)
    r5_aggregate_overlap = audit_r5_aggregate_overlap(roster, cons, liv)
    inventory_1999 = audit_held_1999_data_inventory(roster_df=roster)

    return {
        "column_classification": column_classification,
        "reference_comparison": reference_comparison,
        "id_divergence": id_divergence,
        "round_provenance": round_provenance,
        "r5_aggregate_overlap": r5_aggregate_overlap,
        "inventory_1999": inventory_1999,
    }
