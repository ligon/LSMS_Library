"""Read-only forensic audit of Niger ECVMA 2014-15 Section 2A repeated parcel labour lines (GH #2249).

This module is strictly read-only, opt-in, and unimported by any Niger or core
table builder, so adding or calling it moves zero ``Country._table_cache_hash``
or ``Wave._input_hash`` values and never alters served ``plot_labor`` rows,
sums, keys, or native codes.

Background (GH #2249, PR #2196 F4):
  In ``ECVMA2_AS2AP2.dta`` (2014-15 post-harvest agriculture Section 2A), all
  5,139 lines are uniquely keyed within household by ``AS02AQA`` (CSPro
  sequential order number), yet 405 ``(GRAPPE, MENAGE, EXTENSION, AS02AQ01,
  AS02AQ03)`` parcel keys repeat across 912 lines (507 excess lines beyond the
  first) in 273 households.  By contrast, 2011-12 ``ecvmaas1_p2.dta`` repeats
  zero of its 6,662 complete ``(hid, as01q03, as01q05)`` keys.

Capabilities:
  - ``audit_as2ap2_repeated_keys``: reproduces the 5,139 / 405 / 912 / 507
    baseline counts, sub-page key agreement, multiplicity distribution, and
    cross-roster alignment against post-planting labour (``AS2AP1``), parcel
    rosters (``AS1P1``, ``AS1P2``), Pass-2 Section 1 parcel-crop continuation
    (``AS1AP2``), and Pass-2 harvest crop roster (``AS2E1P2``).
  - ``audit_stage_block_repetitions``: counts exact stage-block repetitions
    beyond the first for non-family 5-column blocks (2A.34, 2A.35, 2A.42,
    2A.43 -> 36 / 88 / 10 / 14 lines; 1,576 person-days and 1,403,795 FCFA
    hired wages) and family 12-column blocks (2A.28-33 sowing/upkeep,
    2A.36-41 harvest), and classifies each repeated key by identical vs
    distinct stage answers.
  - ``parcel_labour_intensity_table`` & ``compare_intensity_sum_vs_mean``:
    discriminates crop-split vs repeated-parcel-total hypotheses using
    per-hectare labour intensity (``days/ha`` and ``wage_FCFA/ha``) under
    ``sum`` (#2196), ``mean``, and ``first`` against same-wave single-line
    intercropped and monocropped controls, with controlled ``log(days/ha)``
    OLS, cluster (``GRAPPE``) fixed effects, within-household fixed effects,
    Pass-1 (``AS2AP1``) placebo checks, and identical-block vs distinct-block
    subgroup splits.
  - ``compare_2011_12_longitudinal``: verifies 2011-12 key uniqueness and runs
    the same-panel-household longitudinal benchmark and Difference-in-Differences
    (2014-15 vs 2011-12) under ``sum`` vs ``mean``.
  - ``run_niger_2014_2a_audit``: end-to-end read-only driver over held local
    ECVMA 2011-12 / 2014-15 files via ``get_dataframe`` and ``countries_root``.

Keep returned key-level frames private when run on held microdata; report
aggregate counts and statistics only.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from lsms_library.local_tools import format_id, get_dataframe
from lsms_library.paths import countries_root


DAY_SENTINELS: tuple[int, ...] = (99, 999)
WAGE_SENTINEL: int = 999999

#: Non-family 5-column stage blocks (gate, men, women, children, outlay/wage).
NONFAMILY_STAGE_BLOCKS: dict[str, tuple[str, str, str, str, str]] = {
    "2A.34": ("AS02AQ34A", "AS02AQ34B", "AS02AQ34C", "AS02AQ34D", "AS02AQ34E"),
    "2A.35": ("AS02AQ35A", "AS02AQ35B", "AS02AQ35C", "AS02AQ35D", "AS02AQ35E"),
    "2A.42": ("AS02AQ42A", "AS02AQ42B", "AS02AQ42C", "AS02AQ42D", "AS02AQ42E"),
    "2A.43": ("AS02AQ43A", "AS02AQ43B", "AS02AQ43C", "AS02AQ43D", "AS02AQ43E"),
}

#: Blocks whose column E is cash hired wage (2A.34E/2A.42E are mutual-aid outlays).
HIRED_STAGE_BLOCKS: frozenset[str] = frozenset({"2A.35", "2A.43"})

#: Family 12-column stage blocks (6 member ID + day pairs per stage).
FAMILY_STAGE_BLOCKS: dict[str, tuple[str, ...]] = {
    "2A.28-33": tuple(f"AS02AQ{q}{x}" for q in range(28, 34) for x in ("A", "B")),
    "2A.36-41": tuple(f"AS02AQ{q}{x}" for q in range(36, 42) for x in ("A", "B")),
}

_DATA_REL_2014 = Path("Niger") / "2014-15" / "Data" / "NER_2014_ECVMA-II_v02_M_STATA8"
_DATA_REL_2011 = Path("Niger") / "2011-12" / "Data" / "NER_2011_ECVMA_v01_M_Stata8"


def _coerce_numeric(series: pd.Series, sentinels: tuple[int, ...]) -> pd.Series:
    """Coerce a raw Stata column to float64 with exact sentinel codes mapped to NaN."""
    vals = pd.to_numeric(series, errors="coerce").astype("float64")
    for sv in sentinels:
        vals = vals.where(vals != sv, np.nan)
    return vals


def _sum_day_cols(df: pd.DataFrame, cols: tuple[str, ...] | list[str]) -> pd.Series:
    """Row-wise sum of person-day columns with DAY_SENTINELS mapped to NaN."""
    present = [c for c in cols if c in df.columns]
    if not present:
        return pd.Series(np.nan, index=df.index, dtype="float64")
    parts = pd.concat([_coerce_numeric(df[c], DAY_SENTINELS) for c in present], axis=1)
    return parts.sum(axis=1, min_count=1)


def _nonfamily_days(
    df: pd.DataFrame,
    gate_col: str,
    day_cols: tuple[str, ...] | list[str],
) -> pd.Series:
    """Compute rule-(c) non-family person-days (gate==2 fills 0 only over blank cells)."""
    s = _sum_day_cols(df, day_cols)
    if gate_col in df.columns:
        gate = pd.to_numeric(df[gate_col], errors="coerce")
        s = s.mask(gate.eq(2) & s.isna(), 0.0)
    return s


def _make_raw_i_2014(df: pd.DataFrame) -> pd.Series:
    """Construct Niger 2014-15 household id ``GRAPPE + '0' + zero-padded MENAGE + EXTENSION``."""
    g = df["GRAPPE"].apply(format_id).astype("string")
    m = df["MENAGE"].apply(lambda x: format_id(x, zeropadding=2)).astype("string")
    e = df["EXTENSION"].apply(lambda x: str(int(x)) if pd.notna(x) else "0").astype("string")
    return (g + "0" + m + e).where(g.notna() & m.notna(), pd.NA)


def _make_plot_id(df: pd.DataFrame, field_col: str, parcel_col: str) -> pd.Series:
    """Construct canonical ``"{field}_{parcel}"`` plot identifier."""
    f = df[field_col].apply(format_id).astype("string")
    p = df[parcel_col].apply(format_id).astype("string")
    return (f + "_" + p).where(f.notna() & p.notna(), pd.NA)


def _int_tuple_key(df: pd.DataFrame, cols: tuple[str, ...]) -> list[tuple[int | None, ...]]:
    """Build exact nullable-integer tuple keys without mutating *df*."""
    arrays = []
    for col in cols:
        num = pd.to_numeric(df[col], errors="coerce")
        arrays.append([None if pd.isna(v) else int(v) for v in num.to_numpy()])
    return list(zip(*arrays))


def _row_signature(arr: np.ndarray) -> list[tuple[float | None, ...]]:
    """Canonical hashable signature for a numeric block matrix."""
    return [tuple(None if pd.isna(v) else float(v) for v in row) for row in arr]


def _load_2014_updated_ids() -> dict[str, str]:
    """Load Niger 2014-15 panel-walk household id map from committed JSON."""
    path = countries_root() / "Niger" / "_" / "updated_ids.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    return {str(k): str(v) for k, v in data.get("2014-15", {}).items()}


def audit_as2ap2_repeated_keys(
    as2ap2: pd.DataFrame,
    *,
    as2ap1: pd.DataFrame | None = None,
    as1p1: pd.DataFrame | None = None,
    as1p2: pd.DataFrame | None = None,
    as1ap2: pd.DataFrame | None = None,
    as2e1p2: pd.DataFrame | None = None,
) -> dict[str, Any]:
    """Audit repeated ``(field, parcel)`` keys and cross-roster alignment in Section 2A Pass 2.

    Parameters
    ----------
    as2ap2 : pd.DataFrame
        Raw ``ECVMA2_AS2AP2.dta`` (or synthetic equivalent) with columns
        ``GRAPPE``, ``MENAGE``, ``EXTENSION``, ``AS02AQA``, ``AS02AQ01``,
        ``AS02AQ03``. Not mutated.
    as2ap1, as1p1, as1p2, as1ap2, as2e1p2 : pd.DataFrame, optional
        Sibling 2014-15 agricultural rosters for cross-roster alignment checks.

    Returns
    -------
    dict
        Aggregate baseline counts, multiplicity distribution, sub-page
        consistency checks, cross-roster alignment summaries, and a key-level
        ``repeated_keys`` DataFrame.
    """
    required = {"GRAPPE", "MENAGE", "EXTENSION", "AS02AQA", "AS02AQ01", "AS02AQ03"}
    missing = required - set(as2ap2.columns)
    if missing:
        raise ValueError(f"audit_as2ap2_repeated_keys: missing columns {sorted(missing)}")

    work = pd.DataFrame(index=as2ap2.index)
    work["_hh"] = _int_tuple_key(as2ap2, ("GRAPPE", "MENAGE", "EXTENSION"))
    work["_fp"] = _int_tuple_key(as2ap2, ("GRAPPE", "MENAGE", "EXTENSION", "AS02AQ01", "AS02AQ03"))
    work["_hho"] = _int_tuple_key(as2ap2, ("GRAPPE", "MENAGE", "EXTENSION", "AS02AQA"))
    work["_fpo"] = _int_tuple_key(
        as2ap2, ("GRAPPE", "MENAGE", "EXTENSION", "AS02AQ01", "AS02AQ03", "AS02AQA")
    )
    work["order"] = pd.to_numeric(as2ap2["AS02AQA"], errors="coerce")

    subpage_disagreements: dict[str, int] = {}
    for suf in ("05", "06", "07"):
        fc, pc = f"AS02AQ01_{suf}", f"AS02AQ03_{suf}"
        if fc in as2ap2.columns:
            a, b = pd.to_numeric(as2ap2["AS02AQ01"], errors="coerce"), pd.to_numeric(as2ap2[fc], errors="coerce")
            subpage_disagreements[fc] = int(((a != b) & ~(a.isna() & b.isna())).sum())
        if pc in as2ap2.columns:
            a, b = pd.to_numeric(as2ap2["AS02AQ03"], errors="coerce"), pd.to_numeric(as2ap2[pc], errors="coerce")
            subpage_disagreements[pc] = int(((a != b) & ~(a.isna() & b.isna())).sum())
    for ocol in ("AS02AQE", "AS02AQF", "AS02AQG"):
        if ocol in as2ap2.columns:
            a, b = work["order"], pd.to_numeric(as2ap2[ocol], errors="coerce")
            subpage_disagreements[ocol] = int(((a != b) & ~(a.isna() & b.isna())).sum())

    fp_counts = work.groupby("_fp", sort=False).size()
    rep_fps = set(fp_counts[fp_counts > 1].index)
    rep_mask = work["_fp"].isin(rep_fps)
    rep_work = work.loc[rep_mask]

    mult_dist = {int(k): int(v) for k, v in fp_counts[fp_counts > 1].value_counts().sort_index().items()}

    out: dict[str, Any] = {
        "n_rows": int(len(as2ap2)),
        "n_unique_hh_order": int(work["_hho"].nunique()),
        "order_key_unique": bool(work["_hho"].is_unique),
        "n_distinct_parcels": int(len(fp_counts)),
        "n_repeated_keys": int(len(rep_fps)),
        "n_repeated_rows": int(len(rep_work)),
        "n_excess_rows": int(len(rep_work) - len(rep_fps)),
        "n_repeated_households": int(rep_work["_hh"].nunique()),
        "multiplicity_counts": mult_dist,
        "subpage_disagreements": subpage_disagreements,
    }

    a2_orders_by_fp = (
        rep_work.groupby("_fp", sort=False)["order"]
        .apply(lambda s: frozenset(int(v) for v in s.dropna()))
        .to_dict()
    )

    def _roster_occurrence(df_other: pd.DataFrame, fc: str, pc: str) -> dict[int, int]:
        other_fp = pd.Series(_int_tuple_key(df_other, ("GRAPPE", "MENAGE", "EXTENSION", fc, pc)))
        counts = other_fp.value_counts()
        dist = pd.Series([int(counts.get(k, 0)) for k in rep_fps]).value_counts().sort_index()
        return {int(k): int(v) for k, v in dist.items()}

    alignment: dict[str, Any] = {}
    if as2ap1 is not None:
        occ = _roster_occurrence(as2ap1, "AS01Q01", "AS01Q03")
        fpo_set = set(_int_tuple_key(as2ap1, ("GRAPPE", "MENAGE", "EXTENSION", "AS01Q01", "AS01Q03", "AS02AQA"))) if "AS02AQA" in as2ap1.columns else set()
        alignment["as2ap1"] = {
            "parcel_occurrence_counts": occ,
            "once": int(occ.get(1, 0)),
            "omitted": int(occ.get(0, 0)),
            "repeated_rows_matching_parcel_order": int(rep_work["_fpo"].isin(fpo_set).sum()) if fpo_set else None,
        }

    if as1p1 is not None:
        occ = _roster_occurrence(as1p1, "AS01Q01", "AS01Q03")
        fpo_set = set(_int_tuple_key(as1p1, ("GRAPPE", "MENAGE", "EXTENSION", "AS01Q01", "AS01Q03", "AS01QA"))) if "AS01QA" in as1p1.columns else set()
        alignment["as1p1"] = {
            "parcel_occurrence_counts": occ,
            "once": int(occ.get(1, 0)),
            "omitted": int(occ.get(0, 0)),
            "repeated_rows_matching_parcel_order": int(rep_work["_fpo"].isin(fpo_set).sum()) if fpo_set else None,
        }

    if as1p2 is not None:
        occ = _roster_occurrence(as1p2, "AS01Q01", "AS01Q03")
        fpo_set = set(_int_tuple_key(as1p2, ("GRAPPE", "MENAGE", "EXTENSION", "AS01Q01", "AS01Q03", "AS01QA"))) if "AS01QA" in as1p2.columns else set()
        alignment["as1p2"] = {
            "parcel_occurrence_counts": occ,
            "once": int(occ.get(1, 0)),
            "twice": int(occ.get(2, 0)),
            "omitted": int(occ.get(0, 0)),
            "repeated_rows_matching_parcel_order": int(rep_work["_fpo"].isin(fpo_set).sum()) if fpo_set else None,
            "all_rows_matching_parcel_order": int(work["_fpo"].isin(fpo_set).sum()) if fpo_set else None,
        }

    if as1ap2 is not None:
        occ = _roster_occurrence(as1ap2, "AS01Q01", "AS01Q03")
        fpo_set = set(_int_tuple_key(as1ap2, ("GRAPPE", "MENAGE", "EXTENSION", "AS01Q01", "AS01Q03", "AS01QB"))) if "AS01QB" in as1ap2.columns else set()
        as1ap2_orders_by_fp: dict[tuple, frozenset[int]] = {}
        if "AS01QB" in as1ap2.columns:
            tmp = pd.DataFrame({
                "_fp": _int_tuple_key(as1ap2, ("GRAPPE", "MENAGE", "EXTENSION", "AS01Q01", "AS01Q03")),
                "ord": pd.to_numeric(as1ap2["AS01QB"], errors="coerce"),
            })
            as1ap2_orders_by_fp = (
                tmp.groupby("_fp", sort=False)["ord"]
                .apply(lambda s: frozenset(int(v) for v in s.dropna()))
                .to_dict()
            )
        alignment["as1ap2"] = {
            "parcel_occurrence_counts": occ,
            "repeated_rows_matching_parcel_order": int(rep_work["_fpo"].isin(fpo_set).sum()) if fpo_set else None,
            "exact_order_set_keys": int(sum(a2_orders_by_fp[k] == as1ap2_orders_by_fp.get(k, frozenset()) for k in rep_fps)),
        }

    exact_e1_map: dict[tuple, bool] = {}
    distinct_crops_all_map: dict[tuple, bool] = {}
    if as2e1p2 is not None:
        occ = _roster_occurrence(as2e1p2, "AS02EQ01", "AS02EQ03")
        e1_fpo = _int_tuple_key(as2e1p2, ("GRAPPE", "MENAGE", "EXTENSION", "AS02EQ01", "AS02EQ03", "AS02EQ0"))
        e1_fp = _int_tuple_key(as2e1p2, ("GRAPPE", "MENAGE", "EXTENSION", "AS02EQ01", "AS02EQ03"))
        e1_tmp = pd.DataFrame({
            "_fp": e1_fp,
            "_fpo": e1_fpo,
            "ord": pd.to_numeric(as2e1p2["AS02EQ0"], errors="coerce"),
            "crop": pd.to_numeric(as2e1p2["CULTURE"], errors="coerce") if "CULTURE" in as2e1p2.columns else np.nan,
        })
        fpo_set = set(e1_fpo)
        e1_orders_by_fp = (
            e1_tmp.groupby("_fp", sort=False)["ord"]
            .apply(lambda s: frozenset(int(v) for v in s.dropna()))
            .to_dict()
        )
        e1_crops_by_fpo = (
            e1_tmp.groupby("_fpo", sort=False)["crop"]
            .apply(lambda s: [int(v) for v in s.dropna()])
            .to_dict()
        )
        exact_sets = 0
        all_distinct_crops = 0
        at_least_two_distinct = 0
        same_crop_collisions = 0
        for k in rep_fps:
            orders = a2_orders_by_fp[k]
            is_exact = orders == e1_orders_by_fp.get(k, frozenset())
            exact_e1_map[k] = is_exact
            if is_exact:
                exact_sets += 1
            matched_crops: list[int] = []
            for o in sorted(orders):
                matched_crops.extend(e1_crops_by_fpo.get(k + (o,), []))
            if len(set(matched_crops)) >= 2:
                at_least_two_distinct += 1
            is_all_distinct = len(matched_crops) == len(orders) and len(set(matched_crops)) == len(orders)
            distinct_crops_all_map[k] = is_all_distinct
            if is_all_distinct:
                all_distinct_crops += 1
            elif len(matched_crops) >= 2 and len(set(matched_crops)) == 1:
                same_crop_collisions += 1
        alignment["as2e1p2"] = {
            "parcel_occurrence_counts": occ,
            "repeated_rows_matching_parcel_order": int(rep_work["_fpo"].isin(fpo_set).sum()),
            "all_rows_matching_parcel_order": int(work["_fpo"].isin(fpo_set).sum()),
            "exact_order_set_keys": int(exact_sets),
            "all_lines_distinct_crops_keys": int(all_distinct_crops),
            "ge2_distinct_crops_keys": int(at_least_two_distinct),
            "same_crop_collision_keys": int(same_crop_collisions),
        }

    out["cross_roster_alignment"] = alignment
    key_rows = []
    for k in sorted(rep_fps):
        g, m, e, f, p = k
        key_rows.append({
            "GRAPPE": g,
            "MENAGE": m,
            "EXTENSION": e,
            "field": f,
            "parcel": p,
            "k_lines": int(fp_counts[k]),
            "exact_e1_order_set": exact_e1_map.get(k, pd.NA),
            "all_lines_distinct_crops": distinct_crops_all_map.get(k, pd.NA),
        })
    out["repeated_keys"] = pd.DataFrame(key_rows)
    return out


def audit_stage_block_repetitions(as2ap2: pd.DataFrame) -> dict[str, Any]:
    """Count exact stage-block repetitions beyond the first on repeated Section 2A parcel keys.

    Measures:
      - Non-family 5-answer blocks (``2A.34``, ``2A.35``, ``2A.42``, ``2A.43``):
        positive-day rows on repeated keys, rows sharing a repeated key with
        another positive-day row, exact 5-column duplicate lines beyond the
        first, excess person-days, excess column-E outlays, and excess hired
        wages (``2A.35E + 2A.43E``).
      - Family 12-answer blocks (``2A.28-33`` sowing/upkeep, ``2A.36-41``
        harvest): positive-day rows, shared positive rows, exact 12-column
        duplicate lines beyond the first, and excess person-days.
      - Per-repeated-key classification DataFrame separating identical-block
        keys from distinct-answer keys.
    """
    required = {"GRAPPE", "MENAGE", "EXTENSION", "AS02AQ01", "AS02AQ03"}
    missing = required - set(as2ap2.columns)
    if missing:
        raise ValueError(f"audit_stage_block_repetitions: missing columns {sorted(missing)}")

    fp = pd.Series(
        _int_tuple_key(as2ap2, ("GRAPPE", "MENAGE", "EXTENSION", "AS02AQ01", "AS02AQ03")),
        index=as2ap2.index,
    )
    fp_counts = fp.value_counts()
    rep_fps = set(fp_counts[fp_counts > 1].index)
    rep_df = as2ap2.loc[fp.isin(rep_fps)].copy()
    rep_fp = fp.loc[rep_df.index]

    nf_summary: dict[str, dict[str, Any]] = {}
    total_nf_excess_rows = 0
    total_nf_excess_days = 0.0
    total_hired_excess_wage = 0.0

    nf_ident_keys_by_block: dict[str, set[tuple]] = {}
    nf_shared_keys_by_block: dict[str, set[tuple]] = {}

    for bname, cols in NONFAMILY_STAGE_BLOCKS.items():
        if not set(cols).issubset(rep_df.columns):
            continue
        _gcol, d1, d2, d3, ecol = cols
        days = _sum_day_cols(rep_df, (d1, d2, d3))
        wage = _coerce_numeric(rep_df[ecol], (WAGE_SENTINEL,))
        pos_mask = days.gt(0).fillna(False)
        pos = rep_df.loc[pos_mask]
        pos_fp = rep_fp.loc[pos.index]
        pos_days = days.loc[pos.index]
        pos_wage = wage.loc[pos.index]

        sigs = _row_signature(pos[list(cols)].to_numpy())
        sig_df = pd.DataFrame({"_fp": pos_fp.to_numpy(), "_sig": sigs}, index=pos.index)
        dup_mask = sig_df.duplicated(subset=["_fp", "_sig"], keep="first")

        fp_pos_cnt = pos_fp.value_counts()
        shared_fps = set(fp_pos_cnt[fp_pos_cnt > 1].index)
        shared_rows = int(pos_fp.isin(shared_fps).sum())

        excess_rows = int(dup_mask.sum())
        excess_days = float(pos_days.loc[dup_mask].sum())
        excess_col_e = float(pos_wage.loc[dup_mask].sum())
        excess_hired_wage = excess_col_e if bname in HIRED_STAGE_BLOCKS else 0.0

        ident_keys = set(pos_fp.loc[dup_mask])
        nf_ident_keys_by_block[bname] = ident_keys
        nf_shared_keys_by_block[bname] = shared_fps

        nf_summary[bname] = {
            "pos_rows_on_repeated": int(len(pos)),
            "shared_pos_rows": shared_rows,
            "exact_5col_excess_rows": excess_rows,
            "exact_5col_keys": int(len(ident_keys)),
            "exact_5col_excess_days": excess_days,
            "exact_5col_excess_col_e": excess_col_e,
            "exact_5col_excess_hired_wage": excess_hired_wage,
        }
        total_nf_excess_rows += excess_rows
        total_nf_excess_days += excess_days
        total_hired_excess_wage += excess_hired_wage

    fam_summary: dict[str, dict[str, Any]] = {}
    fam_ident_keys_by_block: dict[str, set[tuple]] = {}
    for bname, cols in FAMILY_STAGE_BLOCKS.items():
        if not set(cols).issubset(rep_df.columns):
            continue
        dcols = [c for c in cols if c.endswith("B")]
        days = _sum_day_cols(rep_df, dcols)
        pos_mask = days.gt(0).fillna(False)
        pos = rep_df.loc[pos_mask]
        pos_fp = rep_fp.loc[pos.index]
        pos_days = days.loc[pos.index]

        sigs = _row_signature(pos[list(cols)].to_numpy())
        sig_df = pd.DataFrame({"_fp": pos_fp.to_numpy(), "_sig": sigs}, index=pos.index)
        dup_mask = sig_df.duplicated(subset=["_fp", "_sig"], keep="first")

        fp_pos_cnt = pos_fp.value_counts()
        shared_fps = set(fp_pos_cnt[fp_pos_cnt > 1].index)
        ident_keys = set(pos_fp.loc[dup_mask])
        fam_ident_keys_by_block[bname] = ident_keys

        fam_summary[bname] = {
            "pos_rows_on_repeated": int(len(pos)),
            "shared_pos_rows": int(pos_fp.isin(shared_fps).sum()),
            "exact_block_excess_rows": int(dup_mask.sum()),
            "exact_block_keys": int(len(ident_keys)),
            "exact_block_excess_days": float(pos_days.loc[dup_mask].sum()),
        }

    any_nf_ident_set = set().union(*nf_ident_keys_by_block.values()) if nf_ident_keys_by_block else set()
    any_nf_shared_set = set().union(*nf_shared_keys_by_block.values()) if nf_shared_keys_by_block else set()
    fam_sow_ident_set = fam_ident_keys_by_block.get("2A.28-33", set())
    fam_harv_ident_set = fam_ident_keys_by_block.get("2A.36-41", set())

    key_records = []
    for k in sorted(rep_fps):
        g, m, e, f, p = k
        nf_id = k in any_nf_ident_set
        fs_id = k in fam_sow_ident_set
        fh_id = k in fam_harv_ident_set
        key_records.append({
            "GRAPPE": g,
            "MENAGE": m,
            "EXTENSION": e,
            "field": f,
            "parcel": p,
            "k_lines": int(fp_counts[k]),
            "any_nonfamily_identical": nf_id,
            "any_nonfamily_shared_pos": k in any_nf_shared_set,
            "family_sow_identical": fs_id,
            "family_harv_identical": fh_id,
            "any_stage_identical": nf_id or fs_id or fh_id,
        })

    return {
        "nonfamily_blocks": nf_summary,
        "family_blocks": fam_summary,
        "total_nonfamily_exact_excess_rows": int(total_nf_excess_rows),
        "total_nonfamily_exact_excess_days": float(total_nf_excess_days),
        "total_hired_exact_excess_wage": float(total_hired_excess_wage),
        "key_classification": pd.DataFrame(key_records),
    }


def parcel_labour_intensity_table(
    as2ap2: pd.DataFrame,
    parcel_areas: pd.DataFrame,
    *,
    as2ap1: pd.DataFrame | None = None,
    as2e1p2: pd.DataFrame | None = None,
    id_map: dict[str, str] | None = None,
) -> pd.DataFrame:
    """Build parcel-level ``(i, plot_id)`` table for SUM vs MEAN vs FIRST intensity checks.

    Parameters
    ----------
    as2ap2 : pd.DataFrame
        Raw Section 2A Pass 2 frame (not mutated).
    parcel_areas : pd.DataFrame
        Parcel areas indexed by ``(i, plot_id)`` (or carrying columns ``i``,
        ``plot_id``, ``Area``) with ``Area`` in hectares.
    as2ap1 : pd.DataFrame, optional
        Pass-1 Section 2A labour frame for the single-line post-planting placebo.
    as2e1p2 : pd.DataFrame, optional
        Pass-2 harvest crop roster for ``n_crops_harv`` (intercropped vs monocropped).
    id_map : dict[str, str], optional
        Optional 2014-15 -> 2011-12 ``updated_ids`` mapping applied to ``i``.
    """
    work = pd.DataFrame(index=as2ap2.index)
    raw_i = _make_raw_i_2014(as2ap2)
    work["i"] = raw_i.map(lambda v: id_map.get(v, v) if pd.notna(v) else pd.NA) if id_map else raw_i
    work["plot_id"] = _make_plot_id(as2ap2, "AS02AQ01", "AS02AQ03")
    work["GRAPPE"] = pd.to_numeric(as2ap2["GRAPPE"], errors="coerce")
    work["order"] = pd.to_numeric(as2ap2["AS02AQA"], errors="coerce")

    work["fam_sow"] = _sum_day_cols(as2ap2, [f"AS02AQ{q}B" for q in range(28, 34)])
    work["fam_harv"] = _sum_day_cols(as2ap2, [f"AS02AQ{q}B" for q in range(36, 42)])
    work["fam_ph"] = work[["fam_sow", "fam_harv"]].sum(axis=1, min_count=1)

    work["hir_sow"] = _nonfamily_days(as2ap2, "AS02AQ35A", ("AS02AQ35B", "AS02AQ35C", "AS02AQ35D"))
    work["hir_harv"] = _nonfamily_days(as2ap2, "AS02AQ43A", ("AS02AQ43B", "AS02AQ43C", "AS02AQ43D"))
    work["hir_ph"] = work[["hir_sow", "hir_harv"]].sum(axis=1, min_count=1)

    work["oth_sow"] = _nonfamily_days(as2ap2, "AS02AQ34A", ("AS02AQ34B", "AS02AQ34C", "AS02AQ34D"))
    work["oth_harv"] = _nonfamily_days(as2ap2, "AS02AQ42A", ("AS02AQ42B", "AS02AQ42C", "AS02AQ42D"))
    work["oth_ph"] = work[["oth_sow", "oth_harv"]].sum(axis=1, min_count=1)

    work["wage_sow"] = (
        _coerce_numeric(as2ap2["AS02AQ35E"], (WAGE_SENTINEL,))
        if "AS02AQ35E" in as2ap2.columns
        else pd.Series(np.nan, index=as2ap2.index)
    )
    work["wage_harv"] = (
        _coerce_numeric(as2ap2["AS02AQ43E"], (WAGE_SENTINEL,))
        if "AS02AQ43E" in as2ap2.columns
        else pd.Series(np.nan, index=as2ap2.index)
    )
    work["wage_ph"] = work[["wage_sow", "wage_harv"]].sum(axis=1, min_count=1)

    work["tot_sow"] = work[["fam_sow", "hir_sow", "oth_sow"]].sum(axis=1, min_count=1)
    work["tot_harv"] = work[["fam_harv", "hir_harv", "oth_harv"]].sum(axis=1, min_count=1)
    work["tot_ph"] = work[["fam_ph", "hir_ph", "oth_ph"]].sum(axis=1, min_count=1)

    work = work.loc[work["i"].notna() & work["plot_id"].notna()].sort_values(["i", "plot_id", "order"])
    metrics = [
        "fam_sow", "fam_harv", "fam_ph",
        "hir_sow", "hir_harv", "hir_ph",
        "oth_sow", "oth_harv", "oth_ph",
        "wage_sow", "wage_harv", "wage_ph",
        "tot_sow", "tot_harv", "tot_ph",
    ]
    grp = work.groupby(["i", "plot_id"], sort=True)
    agg_sum = grp[metrics].sum(min_count=1)
    agg_mean = grp[metrics].mean()
    agg_first = grp[metrics].first()

    out = pd.DataFrame({
        "k_lines": grp.size().astype("Int64"),
        "GRAPPE": grp["GRAPPE"].first(),
    })
    out["is_repeated"] = out["k_lines"] > 1
    for m in metrics:
        out[f"{m}_sum"] = agg_sum[m]
        out[f"{m}_mean"] = agg_mean[m]
        out[f"{m}_first"] = agg_first[m]

    # Attach Area from parcel_areas
    area_df = parcel_areas.reset_index() if isinstance(parcel_areas.index, pd.MultiIndex) else parcel_areas.copy()
    if not {"i", "plot_id", "Area"}.issubset(area_df.columns):
        raise ValueError("parcel_areas must contain i, plot_id, and Area")
    area_ser = (
        area_df.assign(i=area_df["i"].astype("string"), plot_id=area_df["plot_id"].astype("string"))
        .drop_duplicates(subset=["i", "plot_id"])
        .set_index(["i", "plot_id"])["Area"]
        .astype("float64")
    )
    out = out.join(area_ser, how="left")

    # Attach stage-block identical classification for repeated keys
    stage_audit = audit_stage_block_repetitions(as2ap2)
    kc = stage_audit["key_classification"]
    if not kc.empty:
        kc_raw_i = _make_raw_i_2014(kc)
        kc_i = kc_raw_i.map(lambda v: id_map.get(v, v) if pd.notna(v) else pd.NA) if id_map else kc_raw_i
        kc_pid = _make_plot_id(kc, "field", "parcel")
        kc_idx = kc.assign(i=kc_i, plot_id=kc_pid).set_index(["i", "plot_id"])[
            [
                "any_nonfamily_identical",
                "any_nonfamily_shared_pos",
                "family_sow_identical",
                "family_harv_identical",
                "any_stage_identical",
            ]
        ]
        out = out.join(kc_idx, how="left")
    else:
        for col in (
            "any_nonfamily_identical",
            "any_nonfamily_shared_pos",
            "family_sow_identical",
            "family_harv_identical",
            "any_stage_identical",
        ):
            out[col] = pd.NA

    # Attach Pass-1 post-planting placebo if provided
    if as2ap1 is not None:
        pp = pd.DataFrame(index=as2ap1.index)
        pp_raw_i = _make_raw_i_2014(as2ap1)
        pp["i"] = pp_raw_i.map(lambda v: id_map.get(v, v) if pd.notna(v) else pd.NA) if id_map else pp_raw_i
        pp["plot_id"] = _make_plot_id(as2ap1, "AS01Q01", "AS01Q03")
        pp["fam_pp"] = _sum_day_cols(as2ap1, [f"AS02AQ{q}B" for q in range(17, 23)])
        pp["hir_pp"] = _nonfamily_days(as2ap1, "AS02AQ24A", ("AS02AQ24B", "AS02AQ24C", "AS02AQ24D"))
        pp["oth_pp"] = _nonfamily_days(as2ap1, "AS02AQ23A", ("AS02AQ23B", "AS02AQ23C", "AS02AQ23D"))
        pp["tot_pp"] = pp[["fam_pp", "hir_pp", "oth_pp"]].sum(axis=1, min_count=1)
        pp_plot = pp.dropna(subset=["i", "plot_id"]).groupby(["i", "plot_id"])["tot_pp"].sum(min_count=1)
        out = out.join(pp_plot, how="left")

    # Attach harvest crop count if provided
    if as2e1p2 is not None and "CULTURE" in as2e1p2.columns:
        e1 = pd.DataFrame(index=as2e1p2.index)
        e1_raw_i = _make_raw_i_2014(as2e1p2)
        e1["i"] = e1_raw_i.map(lambda v: id_map.get(v, v) if pd.notna(v) else pd.NA) if id_map else e1_raw_i
        e1["plot_id"] = _make_plot_id(as2e1p2, "AS02EQ01", "AS02EQ03")
        e1["crop"] = pd.to_numeric(as2e1p2["CULTURE"], errors="coerce")
        crops_per = e1.dropna(subset=["i", "plot_id"]).groupby(["i", "plot_id"])["crop"].nunique().rename("n_crops_harv")
        out = out.join(crops_per, how="left")

    return out


def _intensity_stats(df: pd.DataFrame, col: str) -> dict[str, Any]:
    """Summary statistics of ``df[col] / df['Area']``."""
    if col not in df.columns or df.empty:
        return {"n": 0, "n_pos": 0, "median": np.nan, "iqr": (np.nan, np.nan), "median_pos": np.nan, "total_ratio": np.nan}
    x = (df[col] / df["Area"]).astype("float64")
    x = x[x.notna() & np.isfinite(x)]
    if x.empty:
        return {"n": 0, "n_pos": 0, "median": np.nan, "iqr": (np.nan, np.nan), "median_pos": np.nan, "total_ratio": np.nan}
    x_pos = x[x > 0]
    area_sum = float(df.loc[x.index, "Area"].sum())
    return {
        "n": int(len(x)),
        "n_pos": int(len(x_pos)),
        "median": float(x.median()),
        "iqr": (float(x.quantile(0.25)), float(x.quantile(0.75))),
        "median_pos": float(x_pos.median()) if len(x_pos) else np.nan,
        "total_ratio": float(df.loc[x.index, col].sum() / area_sum) if area_sum > 0 else np.nan,
    }


def _log_intensity_fe_regression(
    df: pd.DataFrame,
    y_col: str,
    *,
    treat_col: str = "is_repeated",
    fe_col: str | None = None,
    controls: tuple[str, ...] = ("log_area", "n_crops"),
) -> dict[str, Any]:
    """OLS or within-FE regression of ``log(y_col / Area)`` on ``treat_col`` + controls."""
    use_controls = [c for c in controls if c in df.columns]
    cols = [y_col, treat_col, "Area"] + use_controls + ([fe_col] if fe_col and fe_col in df.columns else [])
    sub = df[cols].copy()
    sub = sub[sub[y_col].gt(0) & sub[y_col].notna() & sub["Area"].gt(0) & sub[treat_col].notna()].copy()
    if use_controls:
        sub = sub.dropna(subset=use_controls)
    n_obs = len(sub)
    n_rep = int(sub[treat_col].astype(bool).sum()) if n_obs else 0
    if n_obs < 4 or n_rep == 0 or n_rep == n_obs:
        return {"n": n_obs, "n_rep": n_rep, "beta": np.nan, "se": np.nan, "multiplier": np.nan, "t_stat": np.nan}

    sub["y"] = np.log(sub[y_col].astype("float64") / sub["Area"].astype("float64"))
    X = sub[[treat_col] + use_controls].astype("float64")

    if fe_col and fe_col in sub.columns:
        y = (sub["y"] - sub.groupby(fe_col)["y"].transform("mean")).to_numpy()
        X_dm = X.sub(X.groupby(sub[fe_col]).transform("mean")).to_numpy()
        k_fe = int(sub[fe_col].nunique())
        idx = 0
    else:
        y = sub["y"].to_numpy()
        X_dm = np.column_stack([np.ones(n_obs), X.to_numpy()])
        k_fe = 1
        idx = 1

    # Guard against rank deficiency in small synthetic fixtures
    if np.allclose(X_dm[:, idx], 0.0):
        return {"n": n_obs, "n_rep": n_rep, "beta": np.nan, "se": np.nan, "multiplier": np.nan, "t_stat": np.nan}

    beta, _, _, _ = np.linalg.lstsq(X_dm, y, rcond=None)
    resid = y - X_dm @ beta
    dof = n_obs - X_dm.shape[1] - (k_fe - 1 if (fe_col and fe_col in sub.columns) else 0)
    s2 = float(np.sum(resid ** 2) / max(dof, 1))
    cov = s2 * np.linalg.pinv(X_dm.T @ X_dm)
    b = float(beta[idx])
    se = float(np.sqrt(max(cov[idx, idx], 0.0)))
    t_stat = float(b / se) if se > 0 else np.nan
    return {
        "n": int(n_obs),
        "n_rep": int(n_rep),
        "beta": b,
        "se": se,
        "multiplier": float(np.exp(b)),
        "t_stat": t_stat,
    }


def compare_intensity_sum_vs_mean(
    parcel_table: pd.DataFrame,
    *,
    min_area: float = 0.0,
) -> dict[str, Any]:
    """Discriminate crop-split vs repeated-parcel-total using per-hectare labour intensity.

    Compares repeated-key parcels under ``sum`` (#2196), ``mean``, and ``first``
    against single-line intercropped (``n_crops_harv >= 2``) and monocropped
    (``n_crops_harv == 1``) controls, including:
      - unconditional medians (``days/ha`` and ``wage_FCFA/ha``),
      - controlled OLS (``log_area``, ``n_crops``) and cluster (``GRAPPE``) FE,
      - Pass-1 (``tot_pp``) placebo,
      - identical-stage-block vs distinct-stage-block subgroup regressions,
      - within-household FE on households holding both repeated and single-line parcels.
    """
    valid = parcel_table.loc[parcel_table["Area"].gt(min_area) & parcel_table["Area"].notna()].copy()
    valid["log_area"] = np.log(valid["Area"].astype("float64"))
    if "n_crops_harv" in valid.columns:
        valid["n_crops"] = valid["n_crops_harv"].fillna(valid["k_lines"].astype("float64")).clip(upper=6)
    else:
        valid["n_crops"] = valid["k_lines"].astype("float64").clip(upper=6)

    rep = valid.loc[valid["is_repeated"]]
    sng_all = valid.loc[~valid["is_repeated"]]
    has_crops = "n_crops_harv" in valid.columns and valid["n_crops_harv"].notna().any()
    sng_inter = valid.loc[(~valid["is_repeated"]) & valid["n_crops_harv"].ge(2)] if has_crops else sng_all
    sng_mono = valid.loc[(~valid["is_repeated"]) & valid["n_crops_harv"].eq(1)] if has_crops else valid.iloc[0:0]

    unconditional: dict[str, dict[str, Any]] = {}
    for base in ("tot_ph", "tot_sow", "tot_harv", "fam_sow", "fam_harv", "hir_ph", "hir_sow", "hir_harv", "wage_ph"):
        unconditional[base] = {
            "repeated_sum": _intensity_stats(rep, f"{base}_sum"),
            "repeated_mean": _intensity_stats(rep, f"{base}_mean"),
            "repeated_first": _intensity_stats(rep, f"{base}_first"),
            "single_intercropped": _intensity_stats(sng_inter, f"{base}_sum"),
            "single_monocropped": _intensity_stats(sng_mono, f"{base}_sum"),
            "single_all": _intensity_stats(sng_all, f"{base}_sum"),
        }
    if "tot_pp" in valid.columns:
        unconditional["tot_pp_placebo"] = {
            "repeated": _intensity_stats(rep, "tot_pp"),
            "single_intercropped": _intensity_stats(sng_inter, "tot_pp"),
            "single_monocropped": _intensity_stats(sng_mono, "tot_pp"),
            "single_all": _intensity_stats(sng_all, "tot_pp"),
        }

    # Controlled comparisons against single-line intercropped controls (or all single-line if no crop roster)
    comp = valid.loc[valid["is_repeated"] | (valid["n_crops_harv"].ge(2) if has_crops else True)].copy()
    use_fe = "GRAPPE" in comp.columns and comp["GRAPPE"].nunique() > 1

    controlled: dict[str, dict[str, Any]] = {}
    for base in ("tot_ph", "tot_sow", "tot_harv", "fam_sow", "fam_harv", "hir_ph", "hir_sow", "hir_harv", "wage_ph"):
        controlled[base] = {
            "sum_ols": _log_intensity_fe_regression(comp, f"{base}_sum", fe_col=None),
            "mean_ols": _log_intensity_fe_regression(comp, f"{base}_mean", fe_col=None),
            "sum_grappe_fe": _log_intensity_fe_regression(comp, f"{base}_sum", fe_col="GRAPPE") if use_fe else None,
            "mean_grappe_fe": _log_intensity_fe_regression(comp, f"{base}_mean", fe_col="GRAPPE") if use_fe else None,
        }
    if "tot_pp" in comp.columns:
        controlled["tot_pp_placebo"] = {
            "ols": _log_intensity_fe_regression(comp, "tot_pp", fe_col=None),
            "grappe_fe": _log_intensity_fe_regression(comp, "tot_pp", fe_col="GRAPPE") if use_fe else None,
        }

    # Subgroup splits: identical-stage-block vs distinct-stage-block
    subgroups: dict[str, dict[str, Any]] = {}
    ctrl_mask = ~comp["is_repeated"]
    subgroup_specs = [
        ("any_stage_identical", comp["any_stage_identical"].eq(True).fillna(False), "tot_ph"),
        ("all_stages_distinct", comp["any_stage_identical"].eq(False).fillna(False), "tot_ph"),
        ("family_sow_identical", comp["family_sow_identical"].eq(True).fillna(False), "fam_sow"),
        ("family_sow_distinct", comp["family_sow_identical"].eq(False).fillna(False), "fam_sow"),
        ("family_harv_identical", comp["family_harv_identical"].eq(True).fillna(False), "fam_harv"),
        ("family_harv_distinct", comp["family_harv_identical"].eq(False).fillna(False), "fam_harv"),
        ("nonfamily_5col_identical_hired", comp["any_nonfamily_identical"].eq(True).fillna(False), "hir_ph"),
        (
            "nonfamily_shared_distinct_hired",
            comp["any_nonfamily_shared_pos"].eq(True).fillna(False)
            & comp["any_nonfamily_identical"].eq(False).fillna(False),
            "hir_ph",
        ),
        ("nonfamily_5col_identical_wage", comp["any_nonfamily_identical"].eq(True).fillna(False), "wage_ph"),
        (
            "nonfamily_shared_distinct_wage",
            comp["any_nonfamily_shared_pos"].eq(True).fillna(False)
            & comp["any_nonfamily_identical"].eq(False).fillna(False),
            "wage_ph",
        ),
    ]
    for name, mask, y_base in subgroup_specs:
        sub_rep = comp.loc[mask]
        sub_pair = comp.loc[ctrl_mask | mask]
        subgroups[name] = {
            "n_parcels": int(len(sub_rep)),
            "sum_stats": _intensity_stats(sub_rep, f"{y_base}_sum"),
            "mean_stats": _intensity_stats(sub_rep, f"{y_base}_mean"),
            "sum_grappe_fe": _log_intensity_fe_regression(sub_pair, f"{y_base}_sum", fe_col="GRAPPE" if use_fe else None),
            "mean_grappe_fe": _log_intensity_fe_regression(sub_pair, f"{y_base}_mean", fe_col="GRAPPE" if use_fe else None),
        }

    # Within-household fixed effects on households holding both repeated and single-line parcels
    valid_reset = valid.reset_index()
    hh_types = valid_reset.groupby("i")["is_repeated"].nunique()
    dual_hhs = set(hh_types[hh_types == 2].index)
    dual_df = valid_reset.loc[valid_reset["i"].isin(dual_hhs)]
    within_hh: dict[str, Any] = {
        "n_dual_households": int(len(dual_hhs)),
        "n_parcels": int(len(dual_df)),
    }
    if len(dual_hhs) >= 2:
        for base in ("tot_ph", "tot_sow", "tot_harv"):
            within_hh[f"{base}_sum"] = _log_intensity_fe_regression(dual_df, f"{base}_sum", fe_col="i")
            within_hh[f"{base}_mean"] = _log_intensity_fe_regression(dual_df, f"{base}_mean", fe_col="i")
        if "tot_pp" in dual_df.columns:
            within_hh["tot_pp_placebo"] = _log_intensity_fe_regression(dual_df, "tot_pp", fe_col="i")

    return {
        "n_valid_parcels": int(len(valid)),
        "n_repeated_valid": int(len(rep)),
        "n_single_valid": int(len(sng_all)),
        "n_single_intercropped_valid": int(len(sng_inter)),
        "n_single_monocropped_valid": int(len(sng_mono)),
        "mean_k_lines_repeated": float(rep["k_lines"].mean()) if len(rep) else np.nan,
        "median_area_repeated_ha": float(rep["Area"].median()) if len(rep) else np.nan,
        "median_area_single_intercropped_ha": float(sng_inter["Area"].median()) if len(sng_inter) else np.nan,
        "unconditional": unconditional,
        "controlled": controlled,
        "subgroups": subgroups,
        "within_household_fe": within_hh,
    }


def compare_2011_12_longitudinal(
    parcel_table_2014: pd.DataFrame,
    as1_p2_2011: pd.DataFrame,
    areas_2011: pd.DataFrame,
    *,
    as2e_2011: pd.DataFrame | None = None,
) -> dict[str, Any]:
    """Compare 2014-15 repeated-key panel households against their 2011-12 parcels.

    Also verifies 2011-12 ``ecvmaas1_p2`` key uniqueness (6,662 complete keys,
    0 duplicates on held data) and estimates the household-level
    Difference-in-Differences (2014-15 vs 2011-12) for repeated-key panel
    households vs single-line intercropped control households under ``sum``
    and ``mean``.
    """
    complete = as1_p2_2011.dropna(subset=["hid", "as01q03", "as01q05"]).copy()
    k11 = list(
        zip(
            pd.to_numeric(complete["hid"], errors="coerce").astype("Int64"),
            pd.to_numeric(complete["as01q03"], errors="coerce").astype("Int64"),
            pd.to_numeric(complete["as01q05"], errors="coerce").astype("Int64"),
        )
    )
    n_complete = len(k11)
    n_unique = len(set(k11))

    work = pd.DataFrame(index=complete.index)
    work["i"] = pd.to_numeric(complete["hid"], errors="coerce").astype("Int64").astype("string")
    work["plot_id"] = _make_plot_id(complete, "as01q03", "as01q05")
    work["fam_sow"] = _sum_day_cols(complete, [f"as02aq{q}b" for q in range(28, 34)])
    work["fam_harv"] = _sum_day_cols(complete, [f"as02aq{q}b" for q in range(36, 42)])
    work["hir_sow"] = _nonfamily_days(complete, "as02aq35a", ("as02aq35b", "as02aq35c", "as02aq35d"))
    work["hir_harv"] = _nonfamily_days(complete, "as02aq43a", ("as02aq43b", "as02aq43c", "as02aq43d"))
    work["oth_sow"] = _nonfamily_days(complete, "as02aq34a", ("as02aq34b", "as02aq34c", "as02aq34d"))
    work["oth_harv"] = _nonfamily_days(complete, "as02aq42a", ("as02aq42b", "as02aq42c", "as02aq42d"))
    work["wage_sow"] = (
        _coerce_numeric(complete["as02aq35e"], (WAGE_SENTINEL,))
        if "as02aq35e" in complete.columns
        else pd.Series(np.nan, index=complete.index)
    )
    work["wage_harv"] = (
        _coerce_numeric(complete["as02aq43e"], (WAGE_SENTINEL,))
        if "as02aq43e" in complete.columns
        else pd.Series(np.nan, index=complete.index)
    )
    work["tot_sow"] = work[["fam_sow", "hir_sow", "oth_sow"]].sum(axis=1, min_count=1)
    work["tot_harv"] = work[["fam_harv", "hir_harv", "oth_harv"]].sum(axis=1, min_count=1)
    work["tot_ph"] = work[["tot_sow", "tot_harv"]].sum(axis=1, min_count=1)
    work["hir_ph"] = work[["hir_sow", "hir_harv"]].sum(axis=1, min_count=1)
    work["wage_ph"] = work[["wage_sow", "wage_harv"]].sum(axis=1, min_count=1)

    area_df = areas_2011.reset_index() if isinstance(areas_2011.index, pd.MultiIndex) else areas_2011.copy()
    area_ser = (
        area_df.assign(i=area_df["i"].astype("string"), plot_id=area_df["plot_id"].astype("string"))
        .drop_duplicates(subset=["i", "plot_id"])
        .set_index(["i", "plot_id"])["Area"]
        .astype("float64")
    )
    p11 = work.drop_duplicates(subset=["i", "plot_id"]).set_index(["i", "plot_id"]).join(area_ser, how="left")

    if as2e_2011 is not None and {"hid", "as02eq01", "as02eq03", "as02eq05"}.issubset(as2e_2011.columns):
        e11 = as2e_2011.dropna(subset=["hid", "as02eq01", "as02eq03"]).copy()
        e11["i"] = pd.to_numeric(e11["hid"], errors="coerce").astype("Int64").astype("string")
        e11["plot_id"] = _make_plot_id(e11, "as02eq01", "as02eq03")
        c11 = e11.groupby(["i", "plot_id"])["as02eq05"].nunique().rename("n_crops_harv")
        p11 = p11.join(c11, how="left")

    v11 = p11.loc[p11["Area"].gt(0) & p11["Area"].notna()].copy()
    v14 = parcel_table_2014.loc[parcel_table_2014["Area"].gt(0) & parcel_table_2014["Area"].notna()].copy()
    rep_v14 = v14.loc[v14["is_repeated"]]
    has_crops14 = "n_crops_harv" in v14.columns and v14["n_crops_harv"].notna().any()
    ctrl_v14 = v14.loc[(~v14["is_repeated"]) & (v14["n_crops_harv"].ge(2) if has_crops14 else True)]

    rep_hhs = set(rep_v14.index.get_level_values("i"))
    ctrl_hhs = set(ctrl_v14.index.get_level_values("i")) - rep_hhs

    v11_same = v11.loc[v11.index.get_level_values("i").isin(rep_hhs)]
    v11_same_inter = (
        v11_same.loc[v11_same["n_crops_harv"].ge(2)]
        if "n_crops_harv" in v11_same.columns
        else v11_same
    )

    benchmarks: dict[str, dict[str, Any]] = {}
    for col in ("tot_ph", "tot_sow", "tot_harv", "fam_sow", "fam_harv", "hir_ph", "wage_ph"):
        benchmarks[col] = {
            "same_hh_intercropped": _intensity_stats(v11_same_inter, col),
            "same_hh_all": _intensity_stats(v11_same, col),
            "all_2011_parcels": _intensity_stats(v11, col),
        }

    # Household-level log Difference-in-Differences (2014-15 vs 2011-12)
    v11_reset = v11.reset_index()
    for m in ("tot_ph", "tot_sow", "tot_harv"):
        v11_reset[f"{m}_per_ha"] = v11_reset[m] / v11_reset["Area"]
    hh11 = v11_reset.groupby("i")[["tot_ph_per_ha", "tot_sow_per_ha", "tot_harv_per_ha"]].median()

    rep_reset = rep_v14.reset_index()
    ctrl_reset = ctrl_v14.reset_index()
    ctrl_reset = ctrl_reset.loc[ctrl_reset["i"].isin(ctrl_hhs)]

    did: dict[str, dict[str, Any]] = {}
    for m in ("tot_ph", "tot_sow", "tot_harv"):
        col = f"{m}_per_ha"
        hh14_sum = rep_reset.assign(**{col: rep_reset[f"{m}_sum"] / rep_reset["Area"]}).groupby("i")[[col]].median()
        hh14_mean = rep_reset.assign(**{col: rep_reset[f"{m}_mean"] / rep_reset["Area"]}).groupby("i")[[col]].median()
        hh14_ctrl = ctrl_reset.assign(**{col: ctrl_reset[f"{m}_sum"] / ctrl_reset["Area"]}).groupby("i")[[col]].median()

        j_sum = hh14_sum.join(hh11[[col]], lsuffix="_14", rsuffix="_11", how="inner").dropna()
        j_sum = j_sum[(j_sum[f"{col}_14"] > 0) & (j_sum[f"{col}_11"] > 0)]
        j_mean = hh14_mean.join(hh11[[col]], lsuffix="_14", rsuffix="_11", how="inner").dropna()
        j_mean = j_mean[(j_mean[f"{col}_14"] > 0) & (j_mean[f"{col}_11"] > 0)]
        j_ctrl = hh14_ctrl.join(hh11[[col]], lsuffix="_14", rsuffix="_11", how="inner").dropna()
        j_ctrl = j_ctrl[(j_ctrl[f"{col}_14"] > 0) & (j_ctrl[f"{col}_11"] > 0)]

        if len(j_sum) >= 2 and len(j_ctrl) >= 2:
            d_sum = np.log(j_sum[f"{col}_14"] / j_sum[f"{col}_11"])
            d_mean = np.log(j_mean[f"{col}_14"] / j_mean[f"{col}_11"])
            d_ctrl = np.log(j_ctrl[f"{col}_14"] / j_ctrl[f"{col}_11"])
            se_sum = float(np.sqrt(d_sum.var(ddof=1) / len(d_sum) + d_ctrl.var(ddof=1) / len(d_ctrl)))
            se_mean = float(np.sqrt(d_mean.var(ddof=1) / len(d_mean) + d_ctrl.var(ddof=1) / len(d_ctrl)))
            diff_sum = float(d_sum.mean() - d_ctrl.mean())
            diff_mean = float(d_mean.mean() - d_ctrl.mean())
            did[m] = {
                "n_rep_hh": int(len(j_sum)),
                "n_ctrl_hh": int(len(j_ctrl)),
                "did_sum_multiplier": float(np.exp(diff_sum)),
                "did_sum_t_stat": float(diff_sum / se_sum) if se_sum > 0 else np.nan,
                "did_mean_multiplier": float(np.exp(diff_mean)),
                "did_mean_t_stat": float(diff_mean / se_mean) if se_mean > 0 else np.nan,
            }
        else:
            did[m] = {
                "n_rep_hh": int(len(j_sum)),
                "n_ctrl_hh": int(len(j_ctrl)),
                "did_sum_multiplier": np.nan,
                "did_sum_t_stat": np.nan,
                "did_mean_multiplier": np.nan,
                "did_mean_t_stat": np.nan,
            }

    return {
        "n_2011_rows": int(len(as1_p2_2011)),
        "n_2011_complete_keys": int(n_complete),
        "n_2011_unique_keys": int(n_unique),
        "n_2011_duplicate_keys": int(n_complete - n_unique),
        "n_2014_rep_hhs_valid_area": int(len(rep_hhs)),
        "n_matched_panel_hhs": int(v11_same.index.get_level_values("i").nunique()),
        "n_matched_panel_parcels": int(len(v11_same)),
        "n_matched_panel_intercropped": int(len(v11_same_inter)),
        "benchmarks": benchmarks,
        "did": did,
    }


def load_niger_2014_2a_audit_inputs(*, include_2011: bool = True) -> dict[str, Any]:
    """Load held Niger 2014-15 (and optionally 2011-12) source tables via sanctioned IO."""
    from lsms_library.country import Country, Wave

    base = countries_root()
    d14 = base / _DATA_REL_2014
    niger = Country("Niger")
    id_map = _load_2014_updated_ids()

    pf14 = Wave("2014-15", "2014-15", niger).grab_data("plot_features").reset_index()
    pf14["i"] = pf14["i"].astype("string").map(lambda v: id_map.get(v, v))
    areas_14 = pf14[["i", "plot_id", "Area"]].copy()

    inputs: dict[str, Any] = {
        "as2ap2": get_dataframe(d14 / "ECVMA2_AS2AP2.dta", convert_categoricals=False),
        "as2ap1": get_dataframe(d14 / "ECVMA2_AS2AP1.dta", convert_categoricals=False),
        "as1p1": get_dataframe(d14 / "ECVMA2_AS1P1.dta", convert_categoricals=False),
        "as1p2": get_dataframe(d14 / "ECVMA2_AS1P2.dta", convert_categoricals=False),
        "as1ap2": get_dataframe(d14 / "ECVMA2_AS1AP2.dta", convert_categoricals=False),
        "as2e1p2": get_dataframe(d14 / "ECVMA2_AS2E1P2.dta", convert_categoricals=False),
        "areas_2014": areas_14,
        "id_map_2014": id_map,
    }
    if include_2011:
        d11 = base / _DATA_REL_2011
        pf11 = Wave("2011-12", "2011-12", niger).grab_data("plot_features").reset_index()
        inputs["as1_p2_2011"] = get_dataframe(d11 / "ecvmaas1_p2.dta", convert_categoricals=False)
        inputs["as2e_2011"] = get_dataframe(d11 / "ecvmaas2e_p2.dta", convert_categoricals=False)
        inputs["areas_2011"] = pf11[["i", "plot_id", "Area"]].copy()
    return inputs


def run_niger_2014_2a_audit(*, include_2011: bool = True) -> dict[str, Any]:
    """Run the complete read-only GH #2249 audit on held local Niger microdata."""
    inp = load_niger_2014_2a_audit_inputs(include_2011=include_2011)
    key_audit = audit_as2ap2_repeated_keys(
        inp["as2ap2"],
        as2ap1=inp["as2ap1"],
        as1p1=inp["as1p1"],
        as1p2=inp["as1p2"],
        as1ap2=inp["as1ap2"],
        as2e1p2=inp["as2e1p2"],
    )
    stage_audit = audit_stage_block_repetitions(inp["as2ap2"])
    parcel_tbl = parcel_labour_intensity_table(
        inp["as2ap2"],
        inp["areas_2014"],
        as2ap1=inp["as2ap1"],
        as2e1p2=inp["as2e1p2"],
        id_map=inp["id_map_2014"],
    )
    intensity = compare_intensity_sum_vs_mean(parcel_tbl)
    result: dict[str, Any] = {
        "key_audit": key_audit,
        "stage_audit": stage_audit,
        "parcel_table": parcel_tbl,
        "intensity": intensity,
    }
    if include_2011:
        result["longitudinal_2011_12"] = compare_2011_12_longitudinal(
            parcel_tbl,
            inp["as1_p2_2011"],
            inp["areas_2011"],
            as2e_2011=inp["as2e_2011"],
        )
    return result
